// Copyright (c) 2026 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::runtime::Handle;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use url::Url;

/// Map an Arrow `DataType` to the canonical Athena type name stored in
/// `ATHENA:type` field metadata on the UNLOAD/Parquet path.
fn arrow_type_to_athena_type_name(dt: &DataType) -> String {
    match dt {
        DataType::Boolean => "BOOLEAN".to_string(),
        DataType::Int8 => "TINYINT".to_string(),
        DataType::Int16 => "SMALLINT".to_string(),
        DataType::Int32 => "INTEGER".to_string(),
        DataType::Int64 => "BIGINT".to_string(),
        DataType::Float32 => "FLOAT".to_string(),
        DataType::Float64 => "DOUBLE".to_string(),
        DataType::Date32 => "DATE".to_string(),
        DataType::Timestamp(TimeUnit::Millisecond, None) => "TIMESTAMP".to_string(),
        DataType::Timestamp(TimeUnit::Millisecond, Some(tz)) if tz.as_ref() == "UTC" => {
            "TIMESTAMP WITH TIME ZONE".to_string()
        }
        DataType::Time64(TimeUnit::Microsecond) | DataType::Time32(TimeUnit::Millisecond) => {
            "TIME".to_string()
        }
        DataType::Binary | DataType::LargeBinary => "VARBINARY".to_string(),
        DataType::Utf8 | DataType::LargeUtf8 => "VARCHAR".to_string(),
        DataType::Decimal128(p, s) => format!("DECIMAL({p},{s})"),
        _ => "VARCHAR".to_string(),
    }
}

/// Rebuild `schema` so every field carries `"ATHENA:type"` metadata.
fn with_athena_type_metadata(schema: SchemaRef) -> SchemaRef {
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|f| {
            let type_name = arrow_type_to_athena_type_name(f.data_type());
            let mut meta = HashMap::new();
            meta.insert("ATHENA:type".to_string(), type_name);
            f.as_ref().clone().with_metadata(meta)
        })
        .collect();
    Arc::new(Schema::new(fields))
}

/// Restrict cleanup of UNLOAD artifacts to the given prefix. In theory
/// someone could try to manipulate the UNLOAD manifest to get us to
/// read/delete unintended objects; this limits the scope.
pub(crate) struct UnloadCleanupScope {
    pub(crate) bucket: String,
    pub(crate) prefix: String,
}

fn cleanup_bucket_matches(url: &Url, bucket: &str) -> bool {
    url.scheme() == "s3"
        && url.host_str() == Some(bucket)
        && url.username().is_empty()
        && url.password().is_none()
        && url.port().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
}

/// Select an individual object inside the query's UNLOAD destination.
/// Decode keys exactly as DataFusion's ListingTableUrl does when reading them.
fn filter_cleanup_path(file_url: &str, scope: &UnloadCleanupScope) -> Option<Path> {
    let url = Url::parse(file_url).ok()?;
    if !cleanup_bucket_matches(&url, &scope.bucket) || url.path().ends_with('/') {
        return None;
    }
    let path = Path::from_url_path(url.path()).ok()?;
    let prefix = Path::parse(&scope.prefix).ok()?;
    if prefix.as_ref().is_empty() || path == prefix || !path.prefix_matches(&prefix) {
        return None;
    }
    Some(path)
}

/// A RecordBatchReader that reads Parquet files written by an Athena UNLOAD
/// query in parallel using DataFusion, feeding decoded batches into a bounded
/// channel. `next()` simply receives from that channel.
pub(crate) struct AthenaParquetReader {
    output_rx: tokio::sync::mpsc::Receiver<std::result::Result<RecordBatch, ArrowError>>,
    schema: SchemaRef,
    execution_handle: Option<JoinHandle<()>>,
    /// Eligible paths from the original manifest snapshot, plus the manifest itself.
    all_paths: Vec<Path>,
    store: Arc<dyn ObjectStore>,
    rt_handle: Handle,
    span: tracing::Span,
}

impl AthenaParquetReader {
    /// Create a new reader from an UNLOAD manifest file.
    ///
    /// `manifest_url` must be a full URL to the manifest file, e.g.
    /// `"s3://bucket/path/to/manifest"`.  The manifest is a newline-delimited
    /// list of S3 URLs pointing to the Parquet files written by UNLOAD.
    ///
    /// The caller-supplied `store` is used to fetch the manifest and is also
    /// registered with DataFusion under the scheme+host of `manifest_url`.
    pub(crate) fn try_new(
        store: Arc<dyn ObjectStore>,
        rt_handle: Handle,
        manifest_url: &str,
        parallelism: usize,
        batch_size: usize,
        cleanup_scope: Option<UnloadCleanupScope>,
        cancel_token: CancellationToken,
    ) -> Result<Self> {
        let span = tracing::debug_span!(
            "athena.parquet_reader",
            parallelism,
            num_files = tracing::field::Empty,
        );
        let _guard = span.enter();

        let parsed_manifest = Url::parse(manifest_url).map_err(|e| {
            ErrorHelper::invalid_argument()
                .context("parse manifest URL")
                .message(format!("{e}"))
                .to_adbc()
        })?;

        let mut base_url = parsed_manifest.clone();
        base_url.set_path("");

        let manifest_path = Path::from(parsed_manifest.path().trim_start_matches('/'));

        // Download the manifest — one small HTTP GET, much faster than ListObjects.
        let manifest_start = std::time::Instant::now();
        let manifest_bytes = rt_handle
            .block_on(async { store.get(&manifest_path).await?.bytes().await })
            .map_err(|e| {
                ErrorHelper::io()
                    .context("read UNLOAD manifest")
                    .message(format!("{e}"))
                    .to_adbc()
            })?;

        let manifest_content = std::str::from_utf8(&manifest_bytes).map_err(|e| {
            ErrorHelper::io()
                .context("parse UNLOAD manifest")
                .message(format!("{e}"))
                .to_adbc()
        })?;

        let file_urls: Vec<String> = manifest_content
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(str::to_string)
            .collect();

        tracing::debug!(
            elapsed_ms = manifest_start.elapsed().as_millis(),
            num_files = file_urls.len(),
            "parsed UNLOAD manifest",
        );

        if file_urls.is_empty() {
            return Err(ErrorHelper::io()
                .context("read UNLOAD manifest")
                .message(format!("manifest is empty: {}", manifest_url))
                .to_adbc());
        }

        span.record("num_files", file_urls.len());

        let all_paths: Vec<Path> = if let Some(scope) = cleanup_scope {
            let mut paths: Vec<Path> = file_urls
                .iter()
                .filter_map(|url| {
                    let path = filter_cleanup_path(url, &scope);
                    if path.is_none() {
                        tracing::warn!("skipping UNLOAD cleanup entry outside the allowed scope or with an invalid object URL");
                    }
                    path
                })
                .collect();
            // Athena stores the manifest outside the UNLOAD data prefix. Allow
            // only the exact key fetched above, with its bucket checked too.
            if cleanup_bucket_matches(&parsed_manifest, &scope.bucket) {
                paths.push(manifest_path);
            } else {
                tracing::warn!(
                    "skipping UNLOAD manifest cleanup because its URL does not identify the expected bucket"
                );
            }
            paths
        } else {
            Vec::new()
        };

        // hardcoded buffer size for backpressure
        let (output_tx, output_rx) = tokio::sync::mpsc::channel(4);
        let (schema_tx, schema_rx) =
            tokio::sync::oneshot::channel::<std::result::Result<SchemaRef, String>>();

        let store_for_df = Arc::clone(&store);
        let file_urls_owned = file_urls;

        let execution_handle = rt_handle.spawn(async move {
            let session_config = SessionConfig::new()
                .with_target_partitions(parallelism)
                .with_batch_size(batch_size);
            let ctx = SessionContext::new_with_config(session_config);
            ctx.register_object_store(&base_url, Arc::clone(&store_for_df));

            let opts = ListingOptions::new(Arc::new(
                ParquetFormat::default()
                    .with_force_view_types(false)
                    .with_coerce_int96(Some("ms".to_string())),
            ))
            .with_file_extension("");

            // Build one ListingTableUrl per file from the manifest — DataFusion
            // will HEAD each file directly instead of doing a ListObjects scan.
            let roots = match file_urls_owned
                .iter()
                .map(|u| ListingTableUrl::parse(u).map_err(|e| format!("{e}")))
                .collect::<std::result::Result<Vec<_>, _>>()
            {
                Ok(r) => r,
                Err(e) => {
                    let _ = schema_tx.send(Err(e));
                    return;
                }
            };

            let df_config = match ListingTableConfig::new_with_multi_paths(roots)
                .with_listing_options(opts)
                .infer_schema(&ctx.state())
                .await
            {
                Ok(c) => c,
                Err(e) => {
                    let _ = schema_tx.send(Err(format!("{e}")));
                    return;
                }
            };

            let schema = match df_config.file_schema.clone() {
                Some(s) => s,
                None => {
                    let _ = schema_tx.send(Err("infer_schema returned no file schema".into()));
                    return;
                }
            };

            let df_config = df_config.with_schema(Arc::clone(&schema));

            if schema_tx.send(Ok(schema)).is_err() {
                // try_new has already given up; abort.
                return;
            }

            let table = match ListingTable::try_new(df_config) {
                Ok(t) => t,
                Err(e) => {
                    tracing::error!(error = %e, "DataFusion failed to create ListingTable");
                    let _ = output_tx
                        .send(Err(ArrowError::ExternalError(Box::new(e))))
                        .await;
                    return;
                }
            };

            if ctx.register_table("t", Arc::new(table)).is_err() {
                return;
            }

            let df = match ctx.table("t").await {
                Ok(df) => df,
                Err(e) => {
                    let _ = output_tx
                        .send(Err(ArrowError::ExternalError(Box::new(e))))
                        .await;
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

            loop {
                tokio::select! {
                    biased;
                    _ = cancel_token.cancelled() => {
                        let _ = output_tx
                            .send(Err(ArrowError::ExternalError(Box::new(
                                ErrorHelper::cancelled()
                                    .context("read UNLOAD results")
                                    .message("cancelled")
                                    .to_adbc(),
                            ))))
                            .await;
                        return;
                    }
                    batch = stream.next() => match batch {
                        Some(b) => {
                            let result = b.map_err(|e| ArrowError::ExternalError(Box::new(e)));
                            if output_tx.send(result).await.is_err() {
                                break;
                            }
                        }
                        None => break,
                    }
                }
            }
        });

        let schema = with_athena_type_metadata(
            rt_handle
                .block_on(schema_rx)
                .map_err(|e| {
                    ErrorHelper::io()
                        .context("set up DataFusion Parquet reader")
                        .format(format_args!("schema channel closed unexpectedly: {e}"))
                        .to_adbc()
                })?
                .map_err(|e| {
                    ErrorHelper::io()
                        .context("set up DataFusion Parquet reader")
                        .message(e)
                        .to_adbc()
                })?,
        );

        drop(_guard);

        Ok(Self {
            output_rx,
            schema,
            execution_handle: Some(execution_handle),
            all_paths,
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
        self.rt_handle.block_on(async move {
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
            if let Some(Ok(ref batch)) = result {
                tracing::trace!(
                    elapsed_ms = recv_start.elapsed().as_millis(),
                    num_rows = batch.num_rows(),
                    "received batch with rows"
                );
            } else {
                tracing::debug!(
                    elapsed_ms = recv_start.elapsed().as_millis(),
                    "received batch with error"
                );
            }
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
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, Int32Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use asserting::prelude::*;
    use bytes::Bytes;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use parquet::arrow::ArrowWriter;
    use rstest::rstest;
    use std::sync::Arc;

    #[rstest]
    #[case(
        "s3://test/results/unload_123/part.parquet",
        Some("results/unload_123/part.parquet")
    )]
    #[case(
        "s3://test/results/unload_123/nested/part.parquet",
        Some("results/unload_123/nested/part.parquet")
    )]
    #[case(
        "s3://test/results/unload_123/part%20one.parquet",
        Some("results/unload_123/part one.parquet")
    )]
    #[case(
        "s3://test/results/unload_123/nested%2Fpart.parquet",
        Some("results/unload_123/nested/part.parquet")
    )]
    #[case(
        "s3://test/results/unload_123/part%2520one.parquet",
        Some("results/unload_123/part%20one.parquet")
    )]
    #[case("s3://test/results/unload_123_other/part.parquet", None)]
    #[case("s3://test/results/unload_123", None)]
    #[case("s3://test/results/unload_123/", None)]
    #[case("s3://test/results/unload_123/nested/", None)]
    #[case("s3://test/results/other/part.parquet", None)]
    #[case("s3://other/results/unload_123/part.parquet", None)]
    #[case("https://test/results/unload_123/part.parquet", None)]
    #[case("not a URL", None)]
    #[case("s3://test/results/unload_123/../part.parquet", None)]
    #[case("s3://test/results/unload_123/%2e%2e/part.parquet", None)]
    #[case("s3://test/results/unload_123/nested%2F..%2F..%2Fpart.parquet", None)]
    #[case("s3://user@test/results/unload_123/part.parquet", None)]
    #[case("s3://test:9000/results/unload_123/part.parquet", None)]
    #[case("s3://test/results/unload_123/part.parquet?versionId=other", None)]
    #[case("s3://test/results/unload_123/part.parquet#fragment", None)]
    fn test_filter_cleanup_path(#[case] url: &str, #[case] expected: Option<&str>) {
        let scope = UnloadCleanupScope {
            bucket: "test".to_string(),
            prefix: "results/unload_123/".to_string(),
        };
        let actual = filter_cleanup_path(url, &scope);
        assert_that!(actual.as_ref().map(Path::as_ref)).is_equal_to(expected);
    }

    #[test]
    fn test_filter_cleanup_path_with_empty_scope() {
        let empty_scope = UnloadCleanupScope {
            bucket: "test".to_string(),
            prefix: String::new(),
        };
        assert_that!(filter_cleanup_path("s3://test/part.parquet", &empty_scope)).is_none();
    }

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

    /// Write `manifest_content` (newline-delimited URLs) to the store at
    /// `manifest_path`, then return the full `memory://test/<manifest_path>` URL.
    fn put_manifest(
        store: &Arc<InMemory>,
        rt: &tokio::runtime::Runtime,
        manifest_path: &str,
        file_urls: &[&str],
    ) -> String {
        let content: String = file_urls.join("\n") + "\n";
        rt.block_on(async {
            store
                .put(&Path::from(manifest_path), Bytes::from(content).into())
                .await
                .unwrap();
        });
        format!("memory://test/{}", manifest_path)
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
        let manifest_url = put_manifest(
            &store,
            &rt,
            "prefix/manifest",
            &["memory://test/prefix/part-0.parquet"],
        );

        let reader = AthenaParquetReader::try_new(
            store,
            rt.handle().clone(),
            &manifest_url,
            2,
            8192,
            None,
            CancellationToken::new(),
        )
        .unwrap();

        let batches: Vec<RecordBatch> = reader.map(|r| r.unwrap()).collect();
        assert_that!(batches)
            .has_length(1)
            .and()
            .nth_element(0)
            .extracting_ref("first column values", |b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .as_ref()
            })
            .contains_exactly([1, 2, 3]);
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
        let manifest_url = put_manifest(
            &store,
            &rt,
            "multi/manifest",
            &[
                "memory://test/multi/part-0.parquet",
                "memory://test/multi/part-1.parquet",
            ],
        );

        let reader = AthenaParquetReader::try_new(
            store,
            rt.handle().clone(),
            &manifest_url,
            2,
            8192,
            None,
            CancellationToken::new(),
        )
        .unwrap();

        let batches: Vec<RecordBatch> = reader.map(|r| r.unwrap()).collect();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_that!(total_rows).is_equal_to(5);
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
        let manifest_url = put_manifest(
            &store,
            &rt,
            "ts/manifest",
            &[
                "memory://test/ts/part-0.parquet",
                "memory://test/ts/part-1.parquet",
            ],
        );

        let reader = AthenaParquetReader::try_new(
            store,
            rt.handle().clone(),
            &manifest_url,
            2,
            8192,
            None,
            CancellationToken::new(),
        )
        .unwrap();

        assert_that!(reader.schema())
            .extracting_ref("the data type of the first field", |s| {
                s.field(0).data_type()
            })
            .is_equal_to(DataType::Timestamp(
                arrow_schema::TimeUnit::Millisecond,
                None,
            ));

        let batches: Vec<RecordBatch> = reader.map(|r| r.unwrap()).collect();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_that!(total_rows).is_equal_to(4);
    }

    #[test]
    fn test_empty_manifest_returns_error() {
        let (store, rt) = make_test_store();

        // Put an empty manifest (no file URLs).
        rt.block_on(async {
            store
                .put(&Path::from("empty/manifest"), Bytes::from("").into())
                .await
                .unwrap();
        });

        let result = AthenaParquetReader::try_new(
            store,
            rt.handle().clone(),
            "memory://test/empty/manifest",
            2,
            8192,
            None,
            CancellationToken::new(),
        );

        assert_that!(result.err().map(|e| e.message))
            .single_element()
            .contains("manifest is empty");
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
        let manifest_url = put_manifest(
            &store,
            &rt,
            "strbin/manifest",
            &["memory://test/strbin/part-0.parquet"],
        );

        let reader = AthenaParquetReader::try_new(
            store,
            rt.handle().clone(),
            &manifest_url,
            1,
            8192,
            None,
            CancellationToken::new(),
        )
        .unwrap();

        // Schema must expose Utf8 and Binary — not Utf8View / BinaryView
        assert_that!(reader.schema())
            .extracting_ref("data type of the first field", |s| s.field(0).data_type())
            .is_equal_to(DataType::Utf8);
        assert_that!(reader.schema())
            .extracting_ref("data type of the second field", |s| s.field(1).data_type())
            .is_equal_to(DataType::Binary);

        let batches: Vec<RecordBatch> = reader.map(|r| r.unwrap()).collect();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_that!(total_rows).is_equal_to(2);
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
        let manifest_url = put_manifest(
            &store,
            &rt,
            "int96/manifest",
            &["memory://test/int96/part-0.parquet"],
        );

        let reader = AthenaParquetReader::try_new(
            store,
            rt.handle().clone(),
            &manifest_url,
            1,
            8192,
            None,
            CancellationToken::new(),
        )
        .unwrap();

        assert_that!(reader.schema())
            .extracting_ref("data type of the first field", |s| s.field(0).data_type())
            .is_equal_to(DataType::Timestamp(
                arrow_schema::TimeUnit::Millisecond,
                None,
            ));

        let batches: Vec<RecordBatch> = reader.map(|r| r.unwrap()).collect();
        assert_that!(batches.len()).is_equal_to(1);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::TimestampMillisecondArray>()
            .unwrap();
        assert_that!(col.len()).is_equal_to(3);
        assert_that!(col.value(0)).is_equal_to(year_1_ms);
        assert_that!(col.value(1)).is_equal_to(year_9999_ms);
        assert_that!(col.null_count()).is_equal_to(1);
    }

    #[test]
    fn test_cancel_terminates_reader() {
        use tokio_util::sync::CancellationToken;

        let (store, rt) = make_test_store();

        // Write 10 small Parquet files so the channel buffer (4) fills before
        // cancellation fires, guaranteeing the cancel branch is exercised.
        for i in 0..10i32 {
            let batch = make_batch(&[i]);
            rt.block_on(async {
                store
                    .put(
                        &Path::from(format!("cancel10/part-{i}.parquet")),
                        to_parquet_bytes(&batch).into(),
                    )
                    .await
                    .unwrap();
            });
        }
        let file_urls: Vec<String> = (0..10)
            .map(|i| format!("memory://test/cancel10/part-{i}.parquet"))
            .collect();
        let file_url_refs: Vec<&str> = file_urls.iter().map(String::as_str).collect();
        let manifest_url = put_manifest(&store, &rt, "cancel10/manifest", &file_url_refs);

        let token = CancellationToken::new();
        let reader = AthenaParquetReader::try_new(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            rt.handle().clone(),
            &manifest_url,
            1,
            8192,
            None,
            token.clone(),
        )
        .unwrap();

        // Cancel before consuming any batches.
        token.cancel();

        // Collect everything the reader produces — it must terminate.
        let results: Vec<_> = reader.collect();

        // There must be at least one cancellation error in the output.
        assert_that!(results).any_satisfies(|r| match r {
            Err(e) => format!("{e:?}").to_lowercase().contains("cancel"),
            Ok(_) => false,
        });
    }
}
