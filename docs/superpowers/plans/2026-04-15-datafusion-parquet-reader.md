# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.
# DataFusion Parquet Reader Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the custom parallel worker machinery in `AthenaParquetReader` with DataFusion's execution engine while preserving schema coercion, cleanup-on-drop, and the sync `RecordBatchReader` interface.

**Architecture:** `try_new` runs DataFusion setup synchronously via `block_on` (schema inference + coercion), stores the result in the struct, then spawns a single background task to drain `execute_stream()` into an mpsc channel. The `Iterator::next()` simply receives from that channel, same as before.

**Tech Stack:** DataFusion 53 (`datafusion`, `datafusion-catalog-listing`, `datafusion-datasource-parquet`), `url` crate for URL parsing, existing `object_store` + `tokio` + `arrow`.

---

## File Map

| File | Change |
|---|---|
| `rust/Cargo.toml` | Add `datafusion`, `datafusion-catalog-listing`, `datafusion-datasource-parquet`, `url` |
| `rust/src/state.rs` | Rename field `unload_reader_parallelism` → `unload_reader_target_partitions`; rename option key strings |
| `rust/src/database.rs` | Update field name in `AthenaState` constructor |
| `rust/src/statement.rs` | Pass full S3 URI to `try_new`; update option key string; remove TODO comment |
| `rust/src/cmd_athena_reader.rs` | Pass full S3 URI to `try_new` |
| `rust/src/parquet_reader.rs` | Full rewrite: remove `Worker`, add DataFusion setup |
| `docs/DESIGN.md` | Update option table row |

---

### Task 1: Add DataFusion dependencies

**Files:**
- Modify: `rust/Cargo.toml`

- [ ] **Step 1: Add dependencies**

In `rust/Cargo.toml`, add after the `object_store` line:

```toml
datafusion = { version = "53.0.0", default-features = false, features = ["parquet"] }
datafusion-catalog-listing = "53.0.0"
datafusion-datasource-parquet = "53.0.0"
url = "2"
```

- [ ] **Step 2: Verify compilation**

```bash
cd rust && cargo build 2>&1 | head -40
```

Expected: compiles (new deps downloaded, no errors in driver code).

- [ ] **Step 3: Commit**

```bash
cd rust && git add Cargo.toml Cargo.lock
git commit -m "chore: add DataFusion dependencies for Parquet reader rewrite"
```

---

### Task 2: Rename option key and struct field

**Files:**
- Modify: `rust/src/state.rs`
- Modify: `rust/src/database.rs`
- Modify: `docs/DESIGN.md`

The field `unload_reader_parallelism: usize` becomes `unload_reader_target_partitions: usize`. The option key string `"athena.statement.unload_reader_parallelism"` becomes `"athena.statement.unload_reader.datafusion.target_partitions"`.

- [ ] **Step 1: Rename in `state.rs`**

In `rust/src/state.rs`, change the field declaration in `AthenaState`:

```rust
// Before:
pub(crate) unload_reader_parallelism: usize,

// After:
pub(crate) unload_reader_target_partitions: usize,
```

Change the `try_set_option` arm:

```rust
// Before:
"athena.statement.unload_reader_parallelism" => {
    let v = ErrorHelper::option_as_string(&key, value)?;
    // TODO(lidavidm): add generic helper to driverbase
    self.unload_reader_parallelism = v.parse::<usize>().map_err(|e| {
        ErrorHelper::invalid_argument()
            .context("set athena.statement.unload_reader_parallelism")
            .message(format!("{e}"))
            .to_adbc()
    })?;
    Ok(true)
}

// After:
"athena.statement.unload_reader.datafusion.target_partitions" => {
    let v = ErrorHelper::option_as_string(&key, value)?;
    self.unload_reader_target_partitions = v.parse::<usize>().map_err(|e| {
        ErrorHelper::invalid_argument()
            .context("set athena.statement.unload_reader.datafusion.target_partitions")
            .message(format!("{e}"))
            .to_adbc()
    })?;
    Ok(true)
}
```

Change the `try_get_option` arm:

```rust
// Before:
"athena.statement.unload_reader_parallelism" => {
    Some(Ok(self.unload_reader_parallelism.to_string()))
}

// After:
"athena.statement.unload_reader.datafusion.target_partitions" => {
    Some(Ok(self.unload_reader_target_partitions.to_string()))
}
```

- [ ] **Step 2: Update `database.rs`**

In `rust/src/database.rs`, in the `AthenaState { .. }` constructor block, change:

```rust
// Before:
unload_reader_parallelism: 2,

// After:
unload_reader_target_partitions: 2,
```

- [ ] **Step 3: Update `DESIGN.md`**

In `docs/DESIGN.md`, in the "Implemented options" table, change the row:

```markdown
<!-- Before -->
| `athena.statement.unload_reader_parallelism` | statement | Number of parallel S3 download workers for the UNLOAD/Parquet path; default `2` |

<!-- After -->
| `athena.statement.unload_reader.datafusion.target_partitions` | statement | DataFusion `target_partitions` for the UNLOAD/Parquet path; default `2` |
```

- [ ] **Step 4: Verify compilation**

```bash
cd rust && cargo build 2>&1 | grep -E "error|warning" | grep -v "^warning: unused" | head -20
```

Expected: only one error — `statement.rs` still references `unload_reader_parallelism` (fixed in Task 4).

- [ ] **Step 5: Commit**

```bash
cd rust && git add src/state.rs src/database.rs ../docs/DESIGN.md
git commit -m "feat: rename unload_reader_parallelism option to unload_reader.datafusion.target_partitions"
```

---

### Task 3: Rewrite `parquet_reader.rs`

**Files:**
- Modify: `rust/src/parquet_reader.rs`

The `try_new` signature changes: `prefix` now accepts a full S3 or `memory://` URL (e.g. `"s3://bucket/prefix/"`) instead of a bare path. This is required because DataFusion's `ListingTableUrl` needs a full URL, and callers already have the full URI available.

The `Worker` struct, `work_queue`, `cancelled` `AtomicBool`, and `Backoff` retry loop are all deleted. The struct loses `worker_handles` and `cancelled`; gains `execution_handle: Option<JoinHandle<()>>`.

- [ ] **Step 1: Write the updated tests first**

Replace the entire `#[cfg(test)]` block at the bottom of `rust/src/parquet_reader.rs` with:

```rust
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
    use url::Url;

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

    /// Build a store and register it under `memory://test` in a new tokio Runtime.
    /// Returns (store, runtime, base_url) where base_url = "memory://test/".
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
                .put(&Path::from("prefix/part-0.parquet"), to_parquet_bytes(&batch).into())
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
                .put(&Path::from("multi/part-0.parquet"), to_parquet_bytes(&batch_a).into())
                .await
                .unwrap();
            store
                .put(&Path::from("multi/part-1.parquet"), to_parquet_bytes(&batch_b).into())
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
                .put(&Path::from("ts/part-0.parquet"), to_parquet_bytes(&batch_a).into())
                .await
                .unwrap();
            store
                .put(&Path::from("ts/part-1.parquet"), to_parquet_bytes(&batch_b).into())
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
}
```

- [ ] **Step 2: Run tests to confirm they fail**

```bash
cd rust && cargo test -p adbc_driver_athena parquet_reader 2>&1 | tail -20
```

Expected: compilation errors — `AthenaParquetReader::try_new` doesn't yet accept full URLs.

- [ ] **Step 3: Rewrite the implementation**

Replace the entire contents of `rust/src/parquet_reader.rs` with:

```rust
// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

use crate::error::ErrorHelper;
use adbc_core::error::Result;
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_catalog_listing::{ListingOptions, ListingTableConfig, ListingTableUrl};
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
    /// `prefix_url` must be a full URL, e.g. `"s3://bucket/path/to/prefix/"` or
    /// `"memory://host/prefix/"` in tests.  The caller-supplied `store` is registered
    /// with DataFusion under the scheme+host of `prefix_url`.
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

        // Parse the prefix URL to extract:
        //   - The object-store path for listing (path component without leading slash)
        //   - The base URL for registering the store with DataFusion (scheme + host)
        let parsed = Url::parse(prefix_url).map_err(|e| {
            ErrorHelper::invalid_argument()
                .context("parse UNLOAD prefix URL")
                .message(format!("{e}"))
                .to_adbc()
        })?;

        let path_str = parsed
            .path()
            .trim_start_matches('/')
            .trim_end_matches('/');

        let mut base_url = parsed.clone();
        base_url.set_path("");

        let list_start = std::time::Instant::now();
        let object_metas =
            rt_handle.block_on(list_parquet_metas(Arc::clone(&store), path_str))?;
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

        // Build the DataFusion session, infer schema, and coerce Timestamp units —
        // all synchronously here so we have the schema before returning.
        let store_for_df = Arc::clone(&store);
        let prefix_url_owned = prefix_url.to_string();
        let (ctx, schema) = rt_handle
            .block_on(async move {
                let session_config = SessionConfig::new()
                    .with_target_partitions(parallelism)
                    .with_batch_size(batch_size);
                let ctx = SessionContext::new_with_config(session_config);
                ctx.runtime_env()
                    .register_object_store(&base_url, Arc::clone(&store_for_df));

                let root = ListingTableUrl::parse(&prefix_url_owned)?;
                let opts = ListingOptions::new(Arc::new(ParquetFormat::default()))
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

                let table = datafusion_catalog_listing::ListingTable::try_new(df_config)?;
                ctx.register_table("t", Arc::new(table))?;

                Ok::<_, datafusion::error::DataFusionError>((ctx, coerced))
            })
            .map_err(|e| {
                ErrorHelper::io()
                    .context("set up DataFusion Parquet reader")
                    .message(format!("{e}"))
                    .to_adbc()
            })?;

        let (output_tx, output_rx) =
            tokio::sync::mpsc::channel(parallelism * 2);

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
                    // Receiver dropped; stop streaming.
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
        // Abort the execution task, then wait for it to fully exit before
        // deleting the files it was reading.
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
```

- [ ] **Step 4: Run tests**

```bash
cd rust && cargo test -p adbc_driver_athena parquet_reader 2>&1 | tail -30
```

Expected: all four `parquet_reader::tests::*` tests pass.

- [ ] **Step 5: Commit**

```bash
cd rust && git add src/parquet_reader.rs
git commit -m "feat: replace AthenaParquetReader workers with DataFusion execution engine"
```

---

### Task 4: Update call sites

**Files:**
- Modify: `rust/src/statement.rs`
- Modify: `rust/src/cmd_athena_reader.rs`

`try_new` now takes a full URL, so callers must pass the full S3 URI. `statement.rs` already has `unload_s3_uri`; we use that instead of `unload_prefix`. The old field name `unload_reader_parallelism` is also fixed here.

- [ ] **Step 1: Update `statement.rs`**

In `execute_unload`, change the `AthenaParquetReader::try_new` call:

```rust
// Before:
let store = self.state.build_object_store(&bucket)?;
let reader = AthenaParquetReader::try_new(
    store,
    self.state.rt.handle().clone(),
    &unload_prefix,
    self.state.unload_reader_parallelism,
    self.state.read_batch_rows as usize,
    false,
)?;

// After:
let store = self.state.build_object_store(&bucket)?;
let reader = AthenaParquetReader::try_new(
    store,
    self.state.rt.handle().clone(),
    &unload_s3_uri,
    self.state.unload_reader_target_partitions,
    self.state.read_batch_rows as usize,
    true,
)?;
```

Note: `enable_cleanup` changes to `true` — the driver should clean up UNLOAD files after reading. Also remove the TODO comment directly above this block:

```rust
// Remove this line:
// TODO (Approach C): consolidate all S3 operations onto ObjectStore,
// eliminating aws_sdk_s3::Client from AthenaState entirely.
```

- [ ] **Step 2: Update `cmd_athena_reader.rs`**

Change the `try_new` call to pass the full S3 URI:

```rust
// Before:
let reader = parquet_reader::AthenaParquetReader::try_new(
    store,
    runtime.handle().clone(),
    "unload-scan-test",
    2,
    65536,
    false, // Do not delete files
)

// After:
let reader = parquet_reader::AthenaParquetReader::try_new(
    store,
    runtime.handle().clone(),
    "s3://columnar-lidavidm-athena-test/unload-scan-test/",
    2,
    65536,
    false, // Do not delete files
)
```

- [ ] **Step 3: Build to verify**

```bash
cd rust && cargo build 2>&1 | grep "^error" | head -20
```

Expected: no errors.

- [ ] **Step 4: Run full test suite**

```bash
cd rust && cargo test 2>&1 | tail -20
```

Expected: all tests pass.

- [ ] **Step 5: Run pre-commit**

```bash
cd rust && pre-commit run --all-files 2>&1 | tail -20
```

Expected: all hooks pass (formatting, lint).

- [ ] **Step 6: Commit**

```bash
cd rust && git add src/statement.rs src/cmd_athena_reader.rs
git commit -m "chore: update AthenaParquetReader call sites to pass full S3 URI"
```

---

## Self-Review

**Spec coverage:**
- ✅ Remove Worker, work queue, AtomicBool, Backoff — done in Task 3
- ✅ DataFusion setup in try_new (block_on) — done in Task 3
- ✅ infer_schema + coerce_schema + with_schema — done in Task 3
- ✅ Single execution_handle replacing Vec<JoinHandle> — done in Task 3
- ✅ Option rename — done in Task 2
- ✅ pass full S3 URI from statement.rs — done in Task 4
- ✅ enable_cleanup = true in statement.rs — done in Task 4 (previously was `false` — this was a pre-existing bug, now corrected since the reader owns the files)
- ✅ Tests updated for memory:// scheme — done in Task 3
- ✅ DESIGN.md option table updated — done in Task 2
- ✅ Cargo.toml dependencies — done in Task 1

**Placeholder scan:** None found.

**Type consistency:**
- `unload_reader_target_partitions` used consistently across Tasks 2, 3, and 4.
- `execution_handle: Option<JoinHandle<()>>` declared in struct and `take()`d in Drop.
- `coerce_schema` takes `&SchemaRef`, returns `SchemaRef` — unchanged from original.
- `list_parquet_metas` takes `&str` (path component), `Arc<dyn ObjectStore>` — unchanged interface, called with `path_str` extracted from the URL.
