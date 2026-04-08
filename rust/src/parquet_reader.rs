// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

use crate::error::ErrorHelper;
use adbc_core::error::Result;
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef, TimeUnit};
use aws_sdk_s3::types::{Delete, ObjectIdentifier};
use driverbase::error::ErrorHelper as _;
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Instant;
use tokio::runtime::Handle;

/// A RecordBatchReader that lazily downloads and reads Parquet files written by
/// an Athena UNLOAD query.
pub(crate) struct AthenaParquetReader {
    s3_client: aws_sdk_s3::Client,
    rt_handle: Handle,
    schema: SchemaRef,
    bucket: String,
    /// S3 keys of Parquet files still to be read.
    pending_keys: VecDeque<String>,
    /// Batch reader for the currently open Parquet file.
    current_reader: Option<parquet::arrow::arrow_reader::ParquetRecordBatchReader>,
    /// All keys (for cleanup on drop).
    all_keys: Vec<String>,
}

impl AthenaParquetReader {
    /// Create a new reader by listing Parquet files under the given S3 prefix.
    /// Reads the schema from the first file.
    pub(crate) fn try_new(
        s3_client: aws_sdk_s3::Client,
        rt_handle: Handle,
        bucket: String,
        prefix: String,
    ) -> Result<Self> {
        let keys = rt_handle.block_on(list_parquet_keys(&s3_client, &bucket, &prefix))?;

        if keys.is_empty() {
            return Err(ErrorHelper::internal(driverbase::location!())
                .context("read UNLOAD output")
                .message(format!(
                    "no Parquet files found under UNLOAD prefix (bucket={}, prefix={})",
                    bucket, prefix
                ))
                .to_adbc());
        }

        // Read the first file to discover the schema, then coerce timestamp
        // fields to millisecond precision (Athena's actual precision).
        let first_bytes = rt_handle.block_on(download_s3_object(&s3_client, &bucket, &keys[0]))?;
        let probe =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(first_bytes.clone()))
                .map_err(|e| {
                    ErrorHelper::io()
                        .context("read Parquet schema")
                        .message(format!("{e}"))
                        .to_adbc()
                })?;
        let schema = coerce_schema(&probe.schema().clone());

        // Re-open the first file with the coerced schema so the reader
        // produces millisecond timestamps directly (avoids overflow for
        // extreme dates like 9999-12-31).
        let first_reader = open_parquet_reader(bytes::Bytes::from(first_bytes), &schema)?;

        let pending_keys: VecDeque<String> = keys.iter().skip(1).cloned().collect();

        Ok(Self {
            s3_client,
            rt_handle,
            schema,
            bucket,
            pending_keys,
            current_reader: Some(first_reader),
            all_keys: keys,
        })
    }

    /// Open the next pending Parquet file and return its batch reader.
    fn open_next_file(
        &mut self,
    ) -> std::result::Result<
        Option<parquet::arrow::arrow_reader::ParquetRecordBatchReader>,
        ArrowError,
    > {
        let key = match self.pending_keys.pop_front() {
            Some(k) => k,
            None => return Ok(None),
        };

        let span = tracing::debug_span!("athena.download_parquet", key = %key);
        let _guard = span.enter();

        let download_start = Instant::now();
        let file_bytes = self
            .rt_handle
            .block_on(download_s3_object(&self.s3_client, &self.bucket, &key))
            .map_err(|e| ArrowError::ExternalError(format!("{e:?}").into()))?;

        tracing::debug!(
            key = %key,
            bytes = file_bytes.len(),
            elapsed_ms = download_start.elapsed().as_millis(),
            "parquet file downloaded",
        );

        let reader = open_parquet_reader(bytes::Bytes::from(file_bytes), &self.schema)
            .map_err(|e| ArrowError::ExternalError(format!("{e:?}").into()))?;

        Ok(Some(reader))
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
        self.cleanup();
    }
}

impl Iterator for AthenaParquetReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            // Try to get a batch from the current reader.
            if let Some(reader) = &mut self.current_reader {
                match reader.next() {
                    Some(result) => return Some(result),
                    None => {
                        // Current file exhausted, try the next one.
                        self.current_reader = None;
                    }
                }
            }

            // Open the next file.
            match self.open_next_file() {
                Ok(Some(reader)) => {
                    self.current_reader = Some(reader);
                    // Loop back to read from the new reader.
                }
                Ok(None) => return None, // No more files.
                Err(e) => return Some(Err(e)),
            }
        }
    }
}

impl RecordBatchReader for AthenaParquetReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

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
