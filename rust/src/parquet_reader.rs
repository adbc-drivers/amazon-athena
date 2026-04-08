// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

use crate::backoff::Backoff;
use crate::error::ErrorHelper;
use adbc_core::error::Result;
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef, TimeUnit};
use driverbase::error::ErrorHelper as _;
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStore;
use object_store::path::Path;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::{ParquetObjectReader, ParquetRecordBatchStreamBuilder};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::runtime::Handle;
use tokio::task::JoinHandle;

/// Number of parallel download+parse workers. Hard-coded for now; wire to
/// `athena.parquet.download_concurrency` when exposing as an option.
const PARALLELISM: usize = 2;

/// A RecordBatchReader that reads Parquet files written by an Athena UNLOAD
/// query in parallel using object_store, feeding decoded batches into a
/// bounded channel. `next()` simply receives from that channel.
pub(crate) struct AthenaParquetReader {
    output_rx: tokio::sync::mpsc::Receiver<std::result::Result<RecordBatch, ArrowError>>,
    schema: SchemaRef,
    worker_handles: Vec<JoinHandle<()>>,
    cancelled: Arc<AtomicBool>,
    /// All paths — used for object store cleanup on drop.
    all_paths: Vec<Path>,
    store: Arc<dyn ObjectStore>,
    rt_handle: Handle,
    /// Worker count. Currently always PARALLELISM; kept as a field so a future
    /// option can wire directly to it.
    #[allow(dead_code)]
    parallelism: usize,
}

impl AthenaParquetReader {
    /// Create a new reader by listing Parquet files under the given prefix.
    /// Reads the schema from the first file's footer, then spawns worker tasks.
    pub(crate) fn try_new(
        store: Arc<dyn ObjectStore>,
        rt_handle: Handle,
        prefix: &str,
    ) -> Result<Self> {
        let object_metas = rt_handle.block_on(list_parquet_metas(Arc::clone(&store), prefix))?;

        if object_metas.is_empty() {
            return Err(ErrorHelper::io()
                .context("read UNLOAD output")
                .message(format!(
                    "no Parquet files found under UNLOAD prefix: {}",
                    prefix
                ))
                .to_adbc());
        }

        // Read the first file's footer to discover the schema, then coerce
        // timestamp fields to millisecond precision (Athena's actual precision).
        let schema = rt_handle.block_on(async {
            let first_meta = &object_metas[0];
            let first_reader =
                ParquetObjectReader::new(Arc::clone(&store), first_meta.location.clone())
                    .with_file_size(first_meta.size as u64);
            let builder: ParquetRecordBatchStreamBuilder<ParquetObjectReader> =
                ParquetRecordBatchStreamBuilder::new(first_reader)
                    .await
                    .map_err(|e| {
                        ErrorHelper::io()
                            .context("read Parquet schema")
                            .message(format!("{e}"))
                            .to_adbc()
                    })?;
            Ok::<_, adbc_core::error::Error>(coerce_schema(builder.schema()))
        })?;

        let parallelism = PARALLELISM;
        let cancelled = Arc::new(AtomicBool::new(false));

        let work_queue: Arc<Mutex<VecDeque<object_store::ObjectMeta>>> =
            Arc::new(Mutex::new(object_metas.iter().cloned().collect()));

        // Bounded output channel: allows each worker to stay ~1 file ahead
        // without unbounded memory growth.
        let (output_tx, output_rx) = tokio::sync::mpsc::channel(parallelism * 2);

        let all_paths: Vec<Path> = object_metas.into_iter().map(|m| m.location).collect();

        let mut worker_handles = Vec::with_capacity(parallelism);
        for _ in 0..parallelism {
            let worker = Worker {
                store: Arc::clone(&store),
                schema: Arc::clone(&schema),
                cancelled: Arc::clone(&cancelled),
                work_queue: Arc::clone(&work_queue),
                output_tx: output_tx.clone(),
            };
            worker_handles.push(rt_handle.spawn(worker.run()));
        }

        Ok(Self {
            output_rx,
            schema,
            worker_handles,
            cancelled,
            all_paths,
            store,
            rt_handle,
            parallelism,
        })
    }

    /// Best-effort cleanup: delete all UNLOAD output files via the object store.
    fn cleanup(&self) {
        if self.all_paths.is_empty() {
            return;
        }
        let store = Arc::clone(&self.store);
        let paths = self.all_paths.clone();
        let _ = self.rt_handle.block_on(async move {
            let path_stream = futures::stream::iter(paths.into_iter().map(Ok)).boxed();
            store
                .delete_stream(path_stream)
                .for_each(|result| async move {
                    if let Err(e) = result {
                        tracing::warn!(error = %e, "failed to delete UNLOAD output file");
                    }
                })
                .await;
        });
    }
}

impl Drop for AthenaParquetReader {
    fn drop(&mut self) {
        // Signal workers to stop, then abort their handles.
        self.cancelled.store(true, Ordering::Relaxed);
        for handle in &self.worker_handles {
            handle.abort();
        }

        // Wait for all workers to fully exit before deleting the files they
        // were reading.
        let handles = std::mem::take(&mut self.worker_handles);
        let _ = self.rt_handle.block_on(async {
            for handle in handles {
                let _ = handle.await;
            }
        });

        // Workers have exited; safe to delete now.
        self.cleanup();
    }
}

impl Iterator for AthenaParquetReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.rt_handle.block_on(self.output_rx.recv())
    }
}

impl RecordBatchReader for AthenaParquetReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

// ---------------------------------------------------------------------------
// Worker
// ---------------------------------------------------------------------------

struct Worker {
    store: Arc<dyn ObjectStore>,
    schema: SchemaRef,
    cancelled: Arc<AtomicBool>,
    work_queue: Arc<Mutex<VecDeque<object_store::ObjectMeta>>>,
    output_tx: tokio::sync::mpsc::Sender<std::result::Result<RecordBatch, ArrowError>>,
}

impl Worker {
    async fn run(self) {
        loop {
            // Pop the next entry under a brief lock — never held across .await.
            let meta = {
                let Ok(mut queue) = self.work_queue.lock() else {
                    self.cancelled.store(true, Ordering::Relaxed);
                    break;
                };
                queue.pop_front()
            };
            let Some(meta) = meta else { break };

            if self.cancelled.load(Ordering::Relaxed) {
                break;
            }

            if !self.process_file(meta).await {
                break;
            }
        }
    }

    /// Stream `meta` as Parquet and send all resulting batches to the output
    /// channel. Returns false if the worker should stop (error or cancellation).
    async fn process_file(&self, meta: object_store::ObjectMeta) -> bool {
        let options = ArrowReaderOptions::new().with_schema(Arc::clone(&self.schema));
        let reader = ParquetObjectReader::new(Arc::clone(&self.store), meta.location.clone())
            .with_file_size(meta.size as u64);
        let builder: ParquetRecordBatchStreamBuilder<ParquetObjectReader> =
            match ParquetRecordBatchStreamBuilder::new_with_options(reader, options).await {
                Ok(b) => b,
                Err(e) => {
                    let err = ArrowError::ExternalError(format!("{e:?}").into());
                    let _ = self.output_tx.send(Err(err)).await;
                    self.cancelled.store(true, Ordering::Relaxed);
                    return false;
                }
            };

        let mut stream = match builder.build() {
            Ok(s) => s,
            Err(e) => {
                let err = ArrowError::ExternalError(format!("{e:?}").into());
                let _ = self.output_tx.send(Err(err)).await;
                self.cancelled.store(true, Ordering::Relaxed);
                return false;
            }
        };

        loop {
            if self.cancelled.load(Ordering::Relaxed) {
                return false;
            }
            match stream.next().await {
                None => break,
                Some(Err(e)) => {
                    let err = ArrowError::ExternalError(format!("{e:?}").into());
                    let _ = self.output_tx.send(Err(err)).await;
                    self.cancelled.store(true, Ordering::Relaxed);
                    return false;
                }
                Some(Ok(batch)) => {
                    let mut backoff = Backoff::new(10, 500, 2.0);
                    let mut to_send = Ok(batch);
                    loop {
                        if self.cancelled.load(Ordering::Relaxed) {
                            return false;
                        }
                        match self.output_tx.try_send(to_send) {
                            Ok(()) => break,
                            Err(tokio::sync::mpsc::error::TrySendError::Full(val)) => {
                                to_send = val;
                                tokio::time::sleep(backoff.next_delay()).await;
                            }
                            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                                return false;
                            }
                        }
                    }
                }
            }
        }
        true
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Coerce any Timestamp fields with non-Millisecond resolution to Millisecond,
/// since Athena timestamps have millisecond precision regardless of what the
/// Parquet file metadata says.
fn coerce_schema(schema: &SchemaRef) -> SchemaRef {
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|f| match f.data_type() {
            DataType::Timestamp(unit, tz) if *unit != TimeUnit::Millisecond => Arc::new(
                Field::new(
                    f.name(),
                    DataType::Timestamp(TimeUnit::Millisecond, tz.clone()),
                    f.is_nullable(),
                )
                .with_metadata(f.metadata().clone()),
            ),
            _ => Arc::clone(f),
        })
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// List all Parquet object metadata under the given prefix.
async fn list_parquet_metas(
    store: Arc<dyn ObjectStore>,
    prefix: &str,
) -> Result<Vec<object_store::ObjectMeta>> {
    let prefix_path = Path::from(prefix);
    store
        .list(Some(&prefix_path))
        .try_filter(|m| futures::future::ready(m.location.extension() == Some("parquet")))
        .try_collect::<Vec<_>>()
        .await
        .map_err(|e| {
            ErrorHelper::io()
                .context("list UNLOAD output files")
                .message(format!("{e}"))
                .to_adbc()
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int32Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use bytes::Bytes;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use parquet::arrow::ArrowWriter;
    use std::sync::Arc;

    /// Serialize `batch` to Parquet bytes using default settings.
    fn to_parquet_bytes(batch: &RecordBatch) -> Bytes {
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        Bytes::from(buf)
    }

    fn make_batch(values: &[i32]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("val", DataType::Int32, false)]));
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(values.to_vec()))],
        )
        .unwrap()
    }

    #[test]
    fn test_single_file_roundtrip() {
        let store = Arc::new(InMemory::new());
        let batch = make_batch(&[1, 2, 3]);
        let parquet_bytes = to_parquet_bytes(&batch);

        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            store
                .put(&Path::from("prefix/part-0.parquet"), parquet_bytes.into())
                .await
                .unwrap();
        });

        let reader = AthenaParquetReader::try_new(store, rt.handle().clone(), "prefix/").unwrap();

        let batches: Vec<RecordBatch> = reader.map(|r| r.unwrap()).collect();
        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values(),
            &[1, 2, 3]
        );
    }

    #[test]
    fn test_multiple_files_all_read() {
        let store = Arc::new(InMemory::new());
        let batch_a = make_batch(&[10, 20]);
        let batch_b = make_batch(&[30, 40, 50]);

        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            store
                .put(
                    &Path::from("multi/part-0.parquet"),
                    to_parquet_bytes(&batch_a).into(),
                )
                .await
                .unwrap();
            store
                .put(
                    &Path::from("multi/part-1.parquet"),
                    to_parquet_bytes(&batch_b).into(),
                )
                .await
                .unwrap();
        });

        let reader = AthenaParquetReader::try_new(store, rt.handle().clone(), "multi/").unwrap();

        let batches: Vec<RecordBatch> = reader.map(|r| r.unwrap()).collect();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 5);
    }

    #[test]
    fn test_empty_prefix_returns_error() {
        let store = Arc::new(InMemory::new());
        let rt = tokio::runtime::Runtime::new().unwrap();

        let result = AthenaParquetReader::try_new(store, rt.handle().clone(), "empty/");

        assert!(result.is_err());
        let msg = format!("{:?}", result.err().unwrap());
        assert!(msg.contains("no Parquet files found"));
    }
}
