// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

use crate::backoff::Backoff;
use crate::error::ErrorHelper;
use adbc_core::error::Result;
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef, TimeUnit};
use aws_sdk_s3::types::{Delete, ObjectIdentifier};
use driverbase::error::ErrorHelper as _;
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::runtime::Handle;
use tokio::task::JoinHandle;

/// Number of parallel download+parse workers. Hard-coded for now; wire to
/// `athena.parquet.download_concurrency` when exposing as an option.
const PARALLELISM: usize = 2;

/// A RecordBatchReader that downloads and decodes Parquet files written by an
/// Athena UNLOAD query in parallel, feeding decoded batches into a bounded
/// channel. `next()` simply receives from that channel.
pub(crate) struct AthenaParquetReader {
    output_rx: tokio::sync::mpsc::Receiver<std::result::Result<RecordBatch, ArrowError>>,
    schema: SchemaRef,
    worker_handles: Vec<JoinHandle<()>>,
    cancelled: Arc<AtomicBool>,
    /// All keys — used for S3 cleanup on drop.
    all_keys: Vec<String>,
    bucket: String,
    s3_client: aws_sdk_s3::Client,
    rt_handle: Handle,
    /// Worker count. Currently always PARALLELISM; kept as a field so a future
    /// option can wire directly to it.
    #[allow(dead_code)]
    parallelism: usize,
}

impl AthenaParquetReader {
    /// Create a new reader by listing Parquet files under the given S3 prefix.
    /// Reads the schema from the first file, then spawns worker tasks.
    pub(crate) fn try_new(
        s3_client: aws_sdk_s3::Client,
        rt_handle: Handle,
        bucket: String,
        prefix: String,
    ) -> Result<Self> {
        let keys = rt_handle.block_on(list_parquet_keys(&s3_client, &bucket, &prefix))?;

        if keys.is_empty() {
            return Err(ErrorHelper::io()
                .context("read UNLOAD output")
                .message(format!(
                    "no Parquet files found under UNLOAD prefix (bucket={}, prefix={})",
                    bucket, prefix
                ))
                .to_adbc());
        }

        // Read the first file to discover the schema, then coerce timestamp
        // fields to millisecond precision (Athena's actual precision).
        // Convert to bytes::Bytes so .clone() is O(1) (reference-counted).
        let first_bytes = bytes::Bytes::from(
            rt_handle.block_on(download_s3_object(&s3_client, &bucket, &keys[0]))?,
        );
        let probe = ParquetRecordBatchReaderBuilder::try_new(first_bytes.clone()).map_err(|e| {
            ErrorHelper::io()
                .context("read Parquet schema")
                .message(format!("{e}"))
                .to_adbc()
        })?;
        let schema = coerce_schema(&probe.schema().clone());

        let parallelism = PARALLELISM;
        let cancelled = Arc::new(AtomicBool::new(false));

        // Seed the work queue with keys[1..] only — the first file's bytes are
        // handed directly to the first worker to avoid re-downloading it.
        let work_queue: Arc<Mutex<VecDeque<String>>> =
            Arc::new(Mutex::new(keys.iter().skip(1).cloned().collect()));

        // Bounded output channel: allows each worker to stay ~1 file ahead
        // without unbounded memory growth.
        let (output_tx, output_rx) = tokio::sync::mpsc::channel(parallelism * 2);

        let mut worker_handles = Vec::with_capacity(parallelism);
        for i in 0..parallelism {
            let worker = Worker {
                s3_client: s3_client.clone(),
                schema: Arc::clone(&schema),
                cancelled: Arc::clone(&cancelled),
                work_queue: Arc::clone(&work_queue),
                output_tx: output_tx.clone(),
                bucket: bucket.clone(),
                // Only the first worker gets the pre-downloaded bytes; .clone()
                // is O(1) for bytes::Bytes.
                first_file: if i == 0 {
                    Some(first_bytes.clone())
                } else {
                    None
                },
            };
            worker_handles.push(rt_handle.spawn(worker.run()));
        }

        Ok(Self {
            output_rx,
            schema,
            worker_handles,
            cancelled,
            all_keys: keys,
            bucket,
            s3_client,
            rt_handle,
            parallelism,
        })
    }

    /// Best-effort cleanup: delete all UNLOAD output files from S3.
    fn cleanup(&self) {
        if self.all_keys.is_empty() {
            return;
        }

        let _ = self.rt_handle.block_on(async {
            // S3 DeleteObjects accepts at most 1000 keys per request.
            for chunk in self.all_keys.chunks(1000) {
                let objects: Vec<ObjectIdentifier> = chunk
                    .iter()
                    .filter_map(|key| ObjectIdentifier::builder().key(key).build().ok())
                    .collect();
                if objects.is_empty() {
                    continue;
                }
                let delete = match Delete::builder()
                    .set_objects(Some(objects))
                    .quiet(true)
                    .build()
                {
                    Ok(d) => d,
                    Err(_) => continue,
                };
                let _ = self
                    .s3_client
                    .delete_objects()
                    .bucket(&self.bucket)
                    .delete(delete)
                    .send()
                    .await;
            }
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

        // Run S3 cleanup while workers are winding down.
        self.cleanup();

        // Wait for all workers to fully exit before returning.
        let handles = std::mem::take(&mut self.worker_handles);
        let _ = self.rt_handle.block_on(async {
            for handle in handles {
                let _ = handle.await;
            }
        });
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
    s3_client: aws_sdk_s3::Client,
    schema: SchemaRef,
    cancelled: Arc<AtomicBool>,
    work_queue: Arc<Mutex<VecDeque<String>>>,
    output_tx: tokio::sync::mpsc::Sender<std::result::Result<RecordBatch, ArrowError>>,
    bucket: String,
    /// Pre-downloaded bytes for the first file (only Some for the first worker).
    first_file: Option<bytes::Bytes>,
}

impl Worker {
    async fn run(mut self) {
        // Process the pre-downloaded first file (if this is worker 0).
        if let Some(bytes) = self.first_file.take() {
            if !self.process_bytes(bytes).await {
                return;
            }
        }

        loop {
            // Pop the next key under a brief lock — never held across .await.
            let key = {
                let Ok(mut queue) = self.work_queue.lock() else {
                    self.cancelled.store(true, Ordering::Relaxed);
                    break;
                };
                queue.pop_front()
            };
            let Some(key) = key else { break };

            if self.cancelled.load(Ordering::Relaxed) {
                break;
            }

            // S3 download (async I/O).
            let download_start = Instant::now();
            let file_bytes = match download_s3_object(&self.s3_client, &self.bucket, &key).await {
                Ok(b) => {
                    tracing::debug!(
                        key = %key,
                        bytes = b.len(),
                        elapsed_ms = download_start.elapsed().as_millis(),
                        "parquet file downloaded",
                    );
                    bytes::Bytes::from(b)
                }
                Err(e) => {
                    let err = ArrowError::ExternalError(format!("{e:?}").into());
                    let _ = self.output_tx.send(Err(err)).await;
                    self.cancelled.store(true, Ordering::Relaxed);
                    break;
                }
            };

            if !self.process_bytes(file_bytes).await {
                break;
            }
        }
    }

    /// Parse `bytes` as Parquet and send all resulting batches to the output channel.
    /// Returns false if the worker should stop (error or cancellation).
    async fn process_bytes(&self, bytes: bytes::Bytes) -> bool {
        let schema = Arc::clone(&self.schema);
        let batches = match tokio::task::spawn_blocking(move || {
            let reader = open_parquet_reader(bytes, &schema)
                .map_err(|e| ArrowError::ExternalError(format!("{e:?}").into()))?;
            reader.collect::<std::result::Result<Vec<_>, ArrowError>>()
        })
        .await
        {
            Ok(Ok(batches)) => batches,
            Ok(Err(e)) => {
                let _ = self.output_tx.send(Err(e)).await;
                self.cancelled.store(true, Ordering::Relaxed);
                return false;
            }
            Err(join_err) => {
                let err = ArrowError::ExternalError(format!("{join_err}").into());
                let _ = self.output_tx.send(Err(err)).await;
                self.cancelled.store(true, Ordering::Relaxed);
                return false;
            }
        };

        // Send each batch into the output channel with backoff-based
        // timeout so we can poll the cancellation flag while the channel
        // is full.
        for batch in batches {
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
                    Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => return false,
                }
            }
        }
        true
    }
}

// ---------------------------------------------------------------------------
// Helpers (unchanged from serial implementation)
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

/// Open a Parquet file with the given Arrow schema override.
fn open_parquet_reader(
    data: bytes::Bytes,
    schema: &SchemaRef,
) -> Result<parquet::arrow::arrow_reader::ParquetRecordBatchReader> {
    let options = ArrowReaderOptions::new().with_schema(Arc::clone(schema));
    let builder =
        ParquetRecordBatchReaderBuilder::try_new_with_options(data, options).map_err(|e| {
            ErrorHelper::io()
                .context("read Parquet file")
                .message(format!("{e}"))
                .to_adbc()
        })?;
    builder.build().map_err(|e| {
        ErrorHelper::io()
            .context("build Parquet reader")
            .message(format!("{e}"))
            .to_adbc()
    })
}

/// List all S3 keys under the given prefix.
async fn list_parquet_keys(
    s3_client: &aws_sdk_s3::Client,
    bucket: &str,
    prefix: &str,
) -> Result<Vec<String>> {
    let mut keys = Vec::new();
    let mut continuation_token: Option<String> = None;

    loop {
        let mut req = s3_client.list_objects_v2().bucket(bucket).prefix(prefix);

        if let Some(token) = &continuation_token {
            req = req.continuation_token(token);
        }

        let resp = req.send().await.map_err(|e| {
            ErrorHelper::io()
                .context("list UNLOAD output files")
                .message(format!("{e:?}"))
                .to_adbc()
        })?;

        for obj in resp.contents() {
            if let Some(key) = obj.key() {
                keys.push(key.to_string());
            }
        }

        if resp.is_truncated() == Some(true) {
            continuation_token = resp.next_continuation_token().map(|s| s.to_string());
        } else {
            break;
        }
    }

    Ok(keys)
}

/// Download an S3 object into memory.
async fn download_s3_object(
    s3_client: &aws_sdk_s3::Client,
    bucket: &str,
    key: &str,
) -> Result<Vec<u8>> {
    let resp = s3_client
        .get_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .map_err(|e| {
            ErrorHelper::io()
                .context("download UNLOAD Parquet file")
                .message(format!("{e:?}"))
                .to_adbc()
        })?;

    let body = resp.body.collect().await.map_err(|e| {
        ErrorHelper::io()
            .context("read UNLOAD Parquet file body")
            .message(format!("{e}"))
            .to_adbc()
    })?;

    Ok(body.into_bytes().to_vec())
}
