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
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::async_reader::{ParquetObjectReader, ParquetRecordBatchStreamBuilder};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::runtime::Handle;
use tokio::task::JoinHandle;
use tracing::Instrument;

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
    span: tracing::Span,
}

impl AthenaParquetReader {
    /// Create a new reader by listing Parquet files under the given prefix.
    /// Reads the schema from the first file's footer, then spawns worker tasks.
    pub(crate) fn try_new(
        store: Arc<dyn ObjectStore>,
        rt_handle: Handle,
        prefix: &str,
        parallelism: usize,
        batch_size: usize,
        enable_cleanup: bool,
    ) -> Result<Self> {
        let span = tracing::debug_span!(
            "athena.parquet_reader",
            parallelism,
            num_files = tracing::field::Empty,
        );
        let _guard = span.enter();

        let list_start = std::time::Instant::now();
        let object_metas = rt_handle.block_on(list_parquet_metas(Arc::clone(&store), prefix))?;
        span.record("num_files", object_metas.len());
        tracing::debug!(
            elapsed_ms = list_start.elapsed().as_millis(),
            num_files = object_metas.len(),
            "listed UNLOAD files",
        );

        if object_metas.is_empty() {
            return Err(ErrorHelper::io()
                .context("read UNLOAD output")
                .message(format!(
                    "no Parquet files found under UNLOAD prefix: {}",
                    prefix
                ))
                .to_adbc());
        }

        let (schema_tx, schema_rx) = tokio::sync::oneshot::channel::<SchemaRef>();
        let schema_tx = Arc::new(std::sync::Mutex::new(Some(schema_tx)));

        let cancelled = Arc::new(AtomicBool::new(false));

        let work_queue: Arc<Mutex<VecDeque<object_store::ObjectMeta>>> =
            Arc::new(Mutex::new(object_metas.iter().cloned().collect()));

        let (output_tx, output_rx) = tokio::sync::mpsc::channel(parallelism * 2);

        let all_paths: Vec<Path> = object_metas.into_iter().map(|m| m.location).collect();

        let mut worker_handles = Vec::with_capacity(parallelism);
        for i in 0..parallelism {
            let worker = Worker {
                store: Arc::clone(&store),
                schema_tx: Arc::clone(&schema_tx),
                cancelled: Arc::clone(&cancelled),
                work_queue: Arc::clone(&work_queue),
                output_tx: output_tx.clone(),
                batch_size,
            };
            let worker_span = tracing::debug_span!(
                parent: &span,
                "athena.parquet_worker",
                worker_id = i,
            );
            worker_handles.push(rt_handle.spawn(worker.run().instrument(worker_span)));
        }

        drop(_guard);

        let schema = rt_handle.block_on(schema_rx).map_err(|_| {
            ErrorHelper::io()
                .context("read Parquet schema")
                .message("all workers failed before a schema could be read")
                .to_adbc()
        })?;

        Ok(Self {
            output_rx,
            schema,
            worker_handles,
            cancelled,
            all_paths: if enable_cleanup {
                all_paths
            } else {
                Vec::new()
            },
            store,
            rt_handle,
            span,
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
        let _guard = self.span.enter();
        let recv_start = std::time::Instant::now();
        let result = self.rt_handle.block_on(self.output_rx.recv());
        if result.is_some() {
            tracing::debug!(
                elapsed_ms = recv_start.elapsed().as_millis(),
                "received batch",
            );
        }
        result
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
    schema_tx: Arc<std::sync::Mutex<Option<tokio::sync::oneshot::Sender<SchemaRef>>>>,
    cancelled: Arc<AtomicBool>,
    work_queue: Arc<Mutex<VecDeque<object_store::ObjectMeta>>>,
    output_tx: tokio::sync::mpsc::Sender<std::result::Result<RecordBatch, ArrowError>>,
    batch_size: usize,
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
        let file_start = std::time::Instant::now();

        let mut reader = ParquetObjectReader::new(Arc::clone(&self.store), meta.location.clone())
            .with_file_size(meta.size as u64);

        // Step 1: load footer (one I/O).
        let arrow_meta =
            match ArrowReaderMetadata::load_async(&mut reader, Default::default()).await {
                Ok(m) => m,
                Err(e) => {
                    let err = ArrowError::ExternalError(format!("{e:?}").into());
                    let _ = self.output_tx.send(Err(err)).await;
                    self.cancelled.store(true, Ordering::Relaxed);
                    return false;
                }
            };

        // Step 2: coerce schema and send to try_new if we're the first worker to do so.
        let coerced = coerce_schema(arrow_meta.schema());
        if let Ok(mut guard) = self.schema_tx.lock() {
            if let Some(tx) = guard.take() {
                let _ = tx.send(Arc::clone(&coerced));
            }
        }

        // Step 3: rebuild metadata with the coerced schema (no second footer fetch).
        let options = ArrowReaderOptions::new().with_schema(coerced);
        let coerced_meta =
            match ArrowReaderMetadata::try_new(Arc::clone(arrow_meta.metadata()), options) {
                Ok(m) => m,
                Err(e) => {
                    let err = ArrowError::ExternalError(format!("{e:?}").into());
                    let _ = self.output_tx.send(Err(err)).await;
                    self.cancelled.store(true, Ordering::Relaxed);
                    return false;
                }
            };

        // Step 4: build stream from cached metadata — no second footer fetch.
        let builder = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, coerced_meta)
            .with_batch_size(self.batch_size);
        let mut stream = match builder.build() {
            Ok(s) => s,
            Err(e) => {
                let err = ArrowError::ExternalError(format!("{e:?}").into());
                let _ = self.output_tx.send(Err(err)).await;
                self.cancelled.store(true, Ordering::Relaxed);
                return false;
            }
        };

        tracing::debug!(
            elapsed_ms = file_start.elapsed().as_millis(),
            path = %meta.location,
            "ready to stream batches",
        );

        let mut first = true;
        loop {
            if self.cancelled.load(Ordering::Relaxed) {
                return false;
            }
            let batch_start = std::time::Instant::now();
            match stream.next().await {
                None => break,
                Some(Err(e)) => {
                    let err = ArrowError::ExternalError(format!("{e:?}").into());
                    let _ = self.output_tx.send(Err(err)).await;
                    self.cancelled.store(true, Ordering::Relaxed);
                    return false;
                }
                Some(Ok(batch)) => {
                    if first {
                        tracing::debug!(
                            elapsed_ms = batch_start.elapsed().as_millis(),
                            "decoded first batch",
                        );
                        first = false;
                    } else {
                        tracing::trace!(
                            elapsed_ms = batch_start.elapsed().as_millis(),
                            "decoded batch",
                        );
                    }
                    let mut backoff = Backoff::new(10, 500, 2.0);
                    let mut to_send = Ok(batch);
                    let send_start = std::time::Instant::now();
                    loop {
                        if self.cancelled.load(Ordering::Relaxed) {
                            return false;
                        }
                        match self.output_tx.try_send(to_send) {
                            Ok(()) => {
                                tracing::trace!(
                                    elapsed_ms = send_start.elapsed().as_millis(),
                                    "sent batch",
                                );
                                break;
                            }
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
    use object_store::ObjectStoreExt;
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

    fn make_ts_batch(values: &[i64]) -> RecordBatch {
        use arrow_array::TimestampMillisecondArray;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
            false,
        )]));
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(TimestampMillisecondArray::from(values.to_vec()))],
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

        let reader =
            AthenaParquetReader::try_new(store, rt.handle().clone(), "prefix/", 2, 8192, false)
                .unwrap();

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

        let reader =
            AthenaParquetReader::try_new(store, rt.handle().clone(), "multi/", 2, 8192, false)
                .unwrap();

        let batches: Vec<RecordBatch> = reader.map(|r| r.unwrap()).collect();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 5);
    }

    #[test]
    fn test_schema_coercion_parallel() {
        let store = Arc::new(InMemory::new());
        let batch_a = make_ts_batch(&[1_000_000, 2_000_000]);
        let batch_b = make_ts_batch(&[3_000_000, 4_000_000]);

        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            store
                .put(
                    &Path::from("ts/part-0.parquet"),
                    to_parquet_bytes(&batch_a).into(),
                )
                .await
                .unwrap();
            store
                .put(
                    &Path::from("ts/part-1.parquet"),
                    to_parquet_bytes(&batch_b).into(),
                )
                .await
                .unwrap();
        });

        let reader =
            AthenaParquetReader::try_new(store, rt.handle().clone(), "ts/", 2, 8192, false)
                .unwrap();

        assert_eq!(
            reader.schema().field(0).data_type(),
            &DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
        );

        let batches: Vec<RecordBatch> = reader.map(|r| r.unwrap()).collect();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 4);
    }

    #[test]
    fn test_empty_prefix_returns_error() {
        let store = Arc::new(InMemory::new());
        let rt = tokio::runtime::Runtime::new().unwrap();

        let result =
            AthenaParquetReader::try_new(store, rt.handle().clone(), "empty/", 2, 8192, false);

        assert!(result.is_err());
        let msg = format!("{:?}", result.err().unwrap());
        assert!(msg.contains("no Parquet files found"));
    }
}
