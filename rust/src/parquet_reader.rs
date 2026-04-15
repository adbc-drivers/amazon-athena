// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

use crate::error::ErrorHelper;
use adbc_core::error::Result;
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_catalog_listing::{ListingOptions, ListingTable, ListingTableConfig};
use datafusion_datasource_parquet::file_format::ParquetFormat;
use driverbase::error::ErrorHelper as _;
use futures::StreamExt;
use object_store::ObjectStore;
use object_store::path::Path;
use std::sync::Arc;
use tokio::runtime::Handle;
use tokio::task::JoinHandle;
use url::Url;

/// A RecordBatchReader that reads Parquet files written by an Athena UNLOAD
/// query in parallel using DataFusion, feeding decoded batches into a bounded
/// channel. `next()` simply receives from that channel.
pub(crate) struct AthenaParquetReader {
    output_rx: tokio::sync::mpsc::Receiver<std::result::Result<RecordBatch, ArrowError>>,
    schema: SchemaRef,
    execution_handle: Option<JoinHandle<()>>,
    /// All paths — used for object store cleanup on drop.
    all_paths: Vec<Path>,
    store: Arc<dyn ObjectStore>,
    rt_handle: Handle,
    span: tracing::Span,
}

impl AthenaParquetReader {
    /// Create a new reader for Parquet files at `prefix_url`.
    ///
    /// `prefix_url` must be a full URL, e.g. `"s3://bucket/path/to/prefix/"`.
    /// The caller-supplied `store` is registered with DataFusion under the
    /// scheme+host of `prefix_url`.
    pub(crate) fn try_new(
        store: Arc<dyn ObjectStore>,
        rt_handle: Handle,
        prefix_url: &str,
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

        let parsed = Url::parse(prefix_url).map_err(|e| {
            ErrorHelper::invalid_argument()
                .context("parse UNLOAD prefix URL")
                .message(format!("{e}"))
                .to_adbc()
        })?;

        let path_str = parsed.path().trim_start_matches('/').trim_end_matches('/');

        let mut base_url = parsed.clone();
        base_url.set_path("");

        let list_start = std::time::Instant::now();
        let object_metas = rt_handle.block_on(list_parquet_metas(Arc::clone(&store), path_str))?;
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
                    prefix_url
                ))
                .to_adbc());
        }

        let all_paths: Vec<Path> = object_metas.into_iter().map(|m| m.location).collect();

        let store_for_df = Arc::clone(&store);
        let prefix_url_owned = prefix_url.to_string();

        let (ctx, schema) = rt_handle
            .block_on(async move {
                let session_config = SessionConfig::new()
                    .with_target_partitions(parallelism)
                    .with_batch_size(batch_size);
                let ctx = SessionContext::new_with_config(session_config);
                ctx.register_object_store(&base_url, Arc::clone(&store_for_df));

                let root = ListingTableUrl::parse(&prefix_url_owned)
                    .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?;
                let opts = ListingOptions::new(Arc::new(
                    ParquetFormat::default()
                        .with_force_view_types(false)
                        .with_coerce_int96(Some("ms".to_string())),
                ))
                .with_file_extension("");
                let df_config = ListingTableConfig::new(root)
                    .with_listing_options(opts)
                    .infer_schema(&ctx.state())
                    .await?;

                let raw_schema = df_config.file_schema.as_ref().ok_or_else(|| {
                    datafusion::error::DataFusionError::Internal(
                        "infer_schema returned no file schema".into(),
                    )
                })?;
                let coerced = coerce_schema(raw_schema);
                let df_config = df_config.with_schema(Arc::clone(&coerced));

                let table = ListingTable::try_new(df_config)?;
                ctx.register_table("t", Arc::new(table))?;

                Ok::<_, datafusion::error::DataFusionError>((ctx, coerced))
            })
            .map_err(|e| {
                ErrorHelper::io()
                    .context("set up DataFusion Parquet reader")
                    .message(format!("{e}"))
                    .to_adbc()
            })?;

        let (output_tx, output_rx) = tokio::sync::mpsc::channel(parallelism * 2);

        let execution_handle = rt_handle.spawn(async move {
            let df = match ctx.table("t").await {
                Ok(df) => df,
                Err(e) => {
                    tracing::error!(error = %e, "DataFusion failed to resolve table");
                    return;
                }
            };
            let mut stream = match df.execute_stream().await {
                Ok(s) => s,
                Err(e) => {
                    let _ = output_tx
                        .send(Err(ArrowError::ExternalError(Box::new(e))))
                        .await;
                    return;
                }
            };
            while let Some(batch) = stream.next().await {
                let result = batch.map_err(|e| ArrowError::ExternalError(Box::new(e)));
                if output_tx.send(result).await.is_err() {
                    break;
                }
            }
        });

        drop(_guard);

        Ok(Self {
            output_rx,
            schema,
            execution_handle: Some(execution_handle),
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
        if let Some(handle) = self.execution_handle.take() {
            handle.abort();
            let _ = self.rt_handle.block_on(handle);
        }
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

/// List all Parquet object metadata under the given path prefix.
async fn list_parquet_metas(
    store: Arc<dyn ObjectStore>,
    prefix: &str,
) -> Result<Vec<object_store::ObjectMeta>> {
    use futures::TryStreamExt;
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
    use arrow_array::{Array, Int32Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use bytes::Bytes;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use parquet::arrow::ArrowWriter;
    use std::sync::Arc;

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

    fn make_test_store() -> (Arc<InMemory>, tokio::runtime::Runtime) {
        let store = Arc::new(InMemory::new());
        let rt = tokio::runtime::Runtime::new().unwrap();
        (store, rt)
    }

    #[test]
    fn test_single_file_roundtrip() {
        let (store, rt) = make_test_store();
        let batch = make_batch(&[1, 2, 3]);

        rt.block_on(async {
            store
                .put(
                    &Path::from("prefix/part-0.parquet"),
                    to_parquet_bytes(&batch).into(),
                )
                .await
                .unwrap();
        });

        let reader = AthenaParquetReader::try_new(
            store,
            rt.handle().clone(),
            "memory://test/prefix/",
            2,
            8192,
            false,
        )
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
        let (store, rt) = make_test_store();
        let batch_a = make_batch(&[10, 20]);
        let batch_b = make_batch(&[30, 40, 50]);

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

        let reader = AthenaParquetReader::try_new(
            store,
            rt.handle().clone(),
            "memory://test/multi/",
            2,
            8192,
            false,
        )
        .unwrap();

        let batches: Vec<RecordBatch> = reader.map(|r| r.unwrap()).collect();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 5);
    }

    #[test]
    fn test_schema_coercion_parallel() {
        let (store, rt) = make_test_store();
        let batch_a = make_ts_batch(&[1_000_000, 2_000_000]);
        let batch_b = make_ts_batch(&[3_000_000, 4_000_000]);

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

        let reader = AthenaParquetReader::try_new(
            store,
            rt.handle().clone(),
            "memory://test/ts/",
            2,
            8192,
            false,
        )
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
        let (store, rt) = make_test_store();

        let result = AthenaParquetReader::try_new(
            store,
            rt.handle().clone(),
            "memory://test/empty/",
            2,
            8192,
            false,
        );

        assert!(result.is_err());
        let msg = format!("{:?}", result.err().unwrap());
        assert!(msg.contains("no Parquet files found"));
    }

    fn make_string_binary_batch() -> RecordBatch {
        use arrow_array::{BinaryArray, StringArray};
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("data", DataType::Binary, false),
        ]));
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["hello", "world"])),
                Arc::new(BinaryArray::from_vec(vec![
                    b"abc".as_ref(),
                    b"def".as_ref(),
                ])),
            ],
        )
        .unwrap()
    }

    #[test]
    fn test_string_and_binary_not_view() {
        let (store, rt) = make_test_store();
        let batch = make_string_binary_batch();

        rt.block_on(async {
            store
                .put(
                    &Path::from("strbin/part-0.parquet"),
                    to_parquet_bytes(&batch).into(),
                )
                .await
                .unwrap();
        });

        let reader = AthenaParquetReader::try_new(
            store,
            rt.handle().clone(),
            "memory://test/strbin/",
            1,
            8192,
            false,
        )
        .unwrap();

        // Schema must expose Utf8 and Binary — not Utf8View / BinaryView
        assert_eq!(reader.schema().field(0).data_type(), &DataType::Utf8);
        assert_eq!(reader.schema().field(1).data_type(), &DataType::Binary);

        let batches: Vec<RecordBatch> = reader.map(|r| r.unwrap()).collect();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 2);
    }

    /// Write a Parquet file with INT96 timestamps (the legacy format used by
    /// Athena UNLOAD) for the given millisecond-since-epoch values.  `None`
    /// entries produce Parquet NULL rows.  The column is named "ts" and is
    /// optional (nullable).
    fn to_int96_parquet_bytes(timestamps_ms: &[Option<i64>]) -> Bytes {
        use parquet::data_type::{Int96, Int96Type};
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        const JULIAN_EPOCH: i64 = 2_440_588;
        const MS_PER_DAY: i64 = 86_400_000;
        const NANOS_PER_MS: i64 = 1_000_000;

        let schema = Arc::new(parse_message_type("message schema { OPTIONAL INT96 ts; }").unwrap());
        let props = Arc::new(WriterProperties::builder().build());
        let mut buf = Vec::new();
        let mut fw = SerializedFileWriter::new(&mut buf, schema, props).unwrap();
        let mut rg = fw.next_row_group().unwrap();
        let mut col = rg.next_column().unwrap().unwrap();
        {
            let w = col.typed::<Int96Type>();
            let values: Vec<Int96> = timestamps_ms
                .iter()
                .filter_map(|opt| {
                    opt.map(|ms| {
                        let days = ms.div_euclid(MS_PER_DAY);
                        let ms_in_day = ms.rem_euclid(MS_PER_DAY);
                        let julian_day = (JULIAN_EPOCH + days) as u32;
                        let nanos_in_day = ms_in_day * NANOS_PER_MS;
                        let lo = (nanos_in_day & 0xFFFF_FFFF) as u32;
                        let hi = ((nanos_in_day >> 32) & 0xFFFF_FFFF) as u32;
                        let mut v = Int96::new();
                        v.set_data(lo, hi, julian_day);
                        v
                    })
                })
                .collect();
            let def_levels: Vec<i16> = timestamps_ms
                .iter()
                .map(|opt| if opt.is_some() { 1 } else { 0 })
                .collect();
            w.write_batch(&values, Some(&def_levels), None).unwrap();
        }
        col.close().unwrap();
        rg.close().unwrap();
        fw.close().unwrap();
        Bytes::from(buf)
    }

    /// INT96 timestamps for `0001-01-01T00:00:00` and `9999-12-31T23:59:59`
    /// must be read back as the correct millisecond values.
    ///
    /// Without `with_coerce_int96(Some("ms"))`, DataFusion would first decode
    /// INT96 to `Timestamp(Nanosecond)`.  The `9999-12-31` nanosecond value
    /// (~2.53 × 10²⁰) overflows `i64`, producing a corrupted result.
    #[test]
    fn test_int96_extreme_timestamps() {
        let (store, rt) = make_test_store();

        // 0001-01-01T00:00:00 UTC in milliseconds since Unix epoch
        let year_1_ms: i64 = -62_135_596_800_000;
        // 9999-12-31T23:59:59 UTC in milliseconds since Unix epoch
        let year_9999_ms: i64 = 253_402_300_799_000;

        let parquet_bytes = to_int96_parquet_bytes(&[Some(year_1_ms), Some(year_9999_ms), None]);

        rt.block_on(async {
            store
                .put(&Path::from("int96/part-0.parquet"), parquet_bytes.into())
                .await
                .unwrap();
        });

        let reader = AthenaParquetReader::try_new(
            store,
            rt.handle().clone(),
            "memory://test/int96/",
            1,
            8192,
            false,
        )
        .unwrap();

        assert_eq!(
            reader.schema().field(0).data_type(),
            &DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
        );

        let batches: Vec<RecordBatch> = reader.map(|r| r.unwrap()).collect();
        assert_eq!(batches.len(), 1);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::TimestampMillisecondArray>()
            .unwrap();
        assert_eq!(col.len(), 3);
        assert_eq!(col.value(0), year_1_ms);
        assert_eq!(col.value(1), year_9999_ms);
        assert_eq!(col.null_count(), 1);
    }
}
