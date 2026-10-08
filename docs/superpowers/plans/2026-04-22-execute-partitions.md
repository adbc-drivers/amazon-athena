<!-- Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved. -->
# ExecutePartitions / ReadPartition Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement `Statement::execute_partitions` and `Connection::read_partition` for the Athena ADBC driver, returning opaque JSON partition descriptors that callers can pass to `read_partition` to stream Arrow record batches from individual S3 files.

**Architecture:** A new `partition.rs` module owns the `PartitionDescriptor` type, S3 URI parsing, and single-file Parquet helpers (schema-from-footer and file-to-reader). `execute_partitions` on `AthenaStatement` submits the query, then builds one partition per manifest file (UNLOAD) or one partition for the CSV result (GetQueryResults). `read_partition` on `AthenaConnection` deserializes the descriptor and dispatches to `AthenaBatchReader` (CSV) or a sync `ParquetRecordBatchReader` (Parquet).

**Tech Stack:** Rust, `parquet` crate (`arrow`, `async`, `object_store` features already enabled), `object_store`, `serde` + `serde_json` (new), `adbc_core`, `adbc_driver_manager` (Python, for integration tests).

---

## File Map

| Action | Path | Responsibility |
|---|---|---|
| Create | `rust/src/partition.rs` | `PartitionDescriptor`, `FileType`, `parse_s3_prefix`, `read_parquet_schema`, `read_parquet_file` |
| Modify | `rust/Cargo.toml` | Add `serde` + `serde_json` |
| Modify | `rust/src/lib.rs` | Add `mod partition;` |
| Modify | `rust/src/batch_reader.rs` | Extract `pub(crate) fn column_info_to_schema` |
| Modify | `rust/src/statement.rs` | Add `output_location` to `QueryResult`; implement `execute_partitions`; use `partition::parse_s3_prefix` |
| Modify | `rust/src/connection.rs` | Implement `read_partition` |
| Modify | `rust/validation/tests/test_athena.py` | Integration tests for `execute_partitions` + `read_partition` |
| Modify | `docs/DESIGN.md` | Add partitioned execution section |

---

## Task 1: Add serde dependencies and create `partition.rs` with `PartitionDescriptor`

**Files:**
- Modify: `rust/Cargo.toml`
- Create: `rust/src/partition.rs`
- Modify: `rust/src/lib.rs`

- [ ] **Step 1: Add `serde` and `serde_json` to `rust/Cargo.toml`**

  After the existing `uuid` line, add:

  ```toml
  serde = { version = "1", features = ["derive"] }
  serde_json = "1"
  ```

- [ ] **Step 2: Create `rust/src/partition.rs` with `PartitionDescriptor` and unit tests**

  ```rust
  // Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

  use crate::error::ErrorHelper;
  use adbc_core::error::Result;
  use driverbase::error::ErrorHelper as _;
  use serde::{Deserialize, Serialize};

  #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
  #[serde(rename_all = "snake_case")]
  pub(crate) enum FileType {
      Parquet,
      Csv,
  }

  #[derive(Debug, Clone, Serialize, Deserialize)]
  pub(crate) struct PartitionDescriptor {
      pub location: String,
      pub file_type: FileType,
      pub query_id: String,
  }

  impl PartitionDescriptor {
      pub(crate) fn to_bytes(&self) -> Vec<u8> {
          serde_json::to_vec(self).expect("PartitionDescriptor serialization is infallible")
      }

      pub(crate) fn from_bytes(bytes: &[u8]) -> Result<Self> {
          serde_json::from_slice(bytes).map_err(|e| {
              ErrorHelper::invalid_argument()
                  .context("deserialize partition descriptor")
                  .message(format!("{e}"))
                  .to_adbc()
          })
      }
  }

  #[cfg(test)]
  mod tests {
      use super::*;

      #[test]
      fn test_round_trip_parquet() {
          let desc = PartitionDescriptor {
              location: "s3://bucket/prefix/file.parquet".to_string(),
              file_type: FileType::Parquet,
              query_id: "abc123".to_string(),
          };
          let bytes = desc.to_bytes();
          let decoded = PartitionDescriptor::from_bytes(&bytes).unwrap();
          assert_eq!(decoded.location, desc.location);
          assert_eq!(decoded.file_type, desc.file_type);
          assert_eq!(decoded.query_id, desc.query_id);
      }

      #[test]
      fn test_round_trip_csv() {
          let desc = PartitionDescriptor {
              location: "s3://bucket/query.csv".to_string(),
              file_type: FileType::Csv,
              query_id: "def456".to_string(),
          };
          let bytes = desc.to_bytes();
          let decoded = PartitionDescriptor::from_bytes(&bytes).unwrap();
          assert_eq!(decoded.file_type, FileType::Csv);
          assert_eq!(decoded.query_id, "def456");
      }

      #[test]
      fn test_from_bytes_invalid() {
          let result = PartitionDescriptor::from_bytes(b"not json");
          assert!(result.is_err());
      }

      #[test]
      fn test_file_type_serialized_as_snake_case() {
          let desc = PartitionDescriptor {
              location: "s3://b/f".to_string(),
              file_type: FileType::Parquet,
              query_id: "q".to_string(),
          };
          let json = String::from_utf8(desc.to_bytes()).unwrap();
          assert!(json.contains("\"parquet\""), "got: {json}");
          let desc2 = PartitionDescriptor {
              location: "s3://b/f".to_string(),
              file_type: FileType::Csv,
              query_id: "q".to_string(),
          };
          let json2 = String::from_utf8(desc2.to_bytes()).unwrap();
          assert!(json2.contains("\"csv\""), "got: {json2}");
      }
  }
  ```

- [ ] **Step 3: Add `mod partition;` to `rust/src/lib.rs`**

  Add after `mod get_objects;`:

  ```rust
  mod partition;
  ```

- [ ] **Step 4: Run the unit tests to confirm they pass**

  ```bash
  cd rust && cargo test partition
  ```

  Expected: 4 tests pass, no failures.

- [ ] **Step 5: Commit**

  ```bash
  git add rust/Cargo.toml rust/src/partition.rs rust/src/lib.rs
  git commit -m "feat: add partition.rs with PartitionDescriptor type"
  ```

---

## Task 2: Move `parse_s3_prefix` to `partition.rs`

**Files:**
- Modify: `rust/src/partition.rs`
- Modify: `rust/src/statement.rs`

- [ ] **Step 1: Add `parse_s3_prefix` to `rust/src/partition.rs`**

  Append this function before the `#[cfg(test)]` block:

  ```rust
  /// Parse an S3 prefix string (without the "s3://" scheme) into (bucket, key_prefix).
  /// The key_prefix is guaranteed to end with '/' if non-empty.
  pub(crate) fn parse_s3_prefix(s3_prefix_str: &str) -> Result<(String, String)> {
      let mut parts = s3_prefix_str.splitn(2, '/');
      let bucket = parts
          .next()
          .ok_or_else(|| {
              ErrorHelper::invalid_argument()
                  .message("location must contain a bucket name")
                  .to_adbc()
          })?
          .to_string();
      let mut key_prefix = parts.next().unwrap_or("").to_string();
      if !key_prefix.is_empty() && !key_prefix.ends_with('/') {
          key_prefix.push('/');
      }
      Ok((bucket, key_prefix))
  }
  ```

- [ ] **Step 2: Remove the duplicate from `rust/src/statement.rs`**

  Delete the `parse_s3_prefix` function at the bottom of `statement.rs` (lines 686–702 in the current file) and replace all three call sites in `execute_unload` and `execute_bulk_ingest` with `crate::partition::parse_s3_prefix(...)`.

  The three call sites are:
  - `execute_unload`: `let (bucket, base_prefix) = parse_s3_prefix(output_s3_str)?;`
  - `execute_bulk_ingest`: `let (staging_bucket, staging_base_prefix) = parse_s3_prefix(staging_s3_str)?;`
  - `execute_bulk_ingest` (Create branch): `let (final_bucket, final_base_prefix) = parse_s3_prefix(s3_prefix_str)?;`

  Change each to `crate::partition::parse_s3_prefix(...)`.

- [ ] **Step 3: Build to confirm no errors or warnings**

  ```bash
  cd rust && cargo build 2>&1 | grep -E "^error|^warning\[" | head -20
  ```

  Expected: no `error` lines; no new `warning` lines.

- [ ] **Step 4: Commit**

  ```bash
  git add rust/src/partition.rs rust/src/statement.rs
  git commit -m "refactor: move parse_s3_prefix to partition.rs"
  ```

---

## Task 3: Add `read_parquet_schema` to `partition.rs`

**Files:**
- Modify: `rust/src/partition.rs`

- [ ] **Step 1: Add imports and `read_parquet_schema` to `rust/src/partition.rs`**

  Add these imports at the top of the file:

  ```rust
  use arrow_schema::Schema;
  use object_store::{path::Path, ObjectStore};
  use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
  use parquet::arrow::async_reader::ParquetObjectReader;
  use std::sync::Arc;
  use tokio::runtime::Handle;
  ```

  Add this function before the `#[cfg(test)]` block:

  ```rust
  /// Read the Arrow schema from a single Parquet file's footer without downloading
  /// any row data. Uses the parquet-rs async API with object_store.
  pub(crate) fn read_parquet_schema(
      rt: &Handle,
      store: Arc<dyn ObjectStore>,
      path: &Path,
  ) -> Result<Schema> {
      rt.block_on(async move {
          let meta = store.head(path).await.map_err(|e| {
              ErrorHelper::io()
                  .context("read parquet schema")
                  .message(format!("{e}"))
                  .to_adbc()
          })?;
          let mut reader = ParquetObjectReader::new(store, meta);
          let metadata =
              ArrowReaderMetadata::load_async(&mut reader, ArrowReaderOptions::default())
                  .await
                  .map_err(|e| {
                      ErrorHelper::io()
                          .context("read parquet schema")
                          .message(format!("{e}"))
                          .to_adbc()
                  })?;
          Ok(metadata.schema().as_ref().clone())
      })
  }
  ```

- [ ] **Step 2: Build to confirm it compiles**

  ```bash
  cd rust && cargo build 2>&1 | grep -E "^error" | head -20
  ```

  Expected: no `error` lines.

- [ ] **Step 3: Commit**

  ```bash
  git add rust/src/partition.rs
  git commit -m "feat: add read_parquet_schema to partition.rs"
  ```

---

## Task 4: Add `read_parquet_file` to `partition.rs`

**Files:**
- Modify: `rust/src/partition.rs`

- [ ] **Step 1: Add additional imports to `rust/src/partition.rs`**

  Extend the existing imports block with:

  ```rust
  use arrow_array::RecordBatchReader;
  use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
  ```

- [ ] **Step 2: Add `read_parquet_file` to `rust/src/partition.rs`**

  Add this function before the `#[cfg(test)]` block:

  ```rust
  /// Download a single Parquet file from S3 and return a sync RecordBatchReader
  /// over its contents. The entire file is buffered in memory.
  pub(crate) fn read_parquet_file(
      rt: &Handle,
      store: Arc<dyn ObjectStore>,
      path: &Path,
      batch_size: usize,
  ) -> Result<Box<dyn RecordBatchReader + Send>> {
      let bytes = rt
          .block_on(async move { store.get(path).await?.bytes().await })
          .map_err(|e| {
              ErrorHelper::io()
                  .context("read parquet file")
                  .message(format!("{e}"))
                  .to_adbc()
          })?;

      let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
          .map_err(|e| {
              ErrorHelper::io()
                  .context("read parquet file")
                  .message(format!("{e}"))
                  .to_adbc()
          })?
          .with_batch_size(batch_size)
          .build()
          .map_err(|e| {
              ErrorHelper::io()
                  .context("read parquet file")
                  .message(format!("{e}"))
                  .to_adbc()
          })?;

      Ok(Box::new(reader))
  }
  ```

- [ ] **Step 3: Build to confirm it compiles**

  ```bash
  cd rust && cargo build 2>&1 | grep -E "^error" | head -20
  ```

  Expected: no `error` lines.

- [ ] **Step 4: Commit**

  ```bash
  git add rust/src/partition.rs
  git commit -m "feat: add read_parquet_file to partition.rs"
  ```

---

## Task 5: Extract `column_info_to_schema` from `batch_reader.rs`

**Files:**
- Modify: `rust/src/batch_reader.rs`

The goal is to make the schema-extraction logic callable without constructing a full `AthenaBatchReader`. The `try_new` method currently builds `fields` and `appenders` together in one loop; this task splits them.

- [ ] **Step 1: Add `column_info_to_schema` as a `pub(crate)` function in `batch_reader.rs`**

  Add this function after the `Decimal128Appender` impl block (before `struct AthenaBatchReader`):

  ```rust
  /// Convert a slice of Athena `ColumnInfo` into an Arrow `Schema`.
  /// This is the same type mapping used by [`AthenaBatchReader`].
  pub(crate) fn column_info_to_schema(columns: &[aws_sdk_athena::types::ColumnInfo]) -> Arc<Schema> {
      let fields: Vec<Field> = columns
          .iter()
          .map(|col| {
              let name = col.name();
              let col_type = col.r#type();
              let data_type = match col_type {
                  "boolean" => DataType::Boolean,
                  "tinyint" | "smallint" => DataType::Int16,
                  "integer" => DataType::Int32,
                  "bigint" => DataType::Int64,
                  "float" | "real" => DataType::Float32,
                  "double" => DataType::Float64,
                  "date" => DataType::Date32,
                  "timestamp" => DataType::Timestamp(TimeUnit::Millisecond, None),
                  "timestamp with time zone" => {
                      DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()))
                  }
                  "time" => DataType::Time64(TimeUnit::Microsecond),
                  "binary" | "varbinary" => DataType::Binary,
                  dt if dt.starts_with("decimal") || dt == "decimal" => {
                      DataType::Decimal128(col.precision() as u8, col.scale() as i8)
                  }
                  _ => DataType::Utf8,
              };
              Field::new(name, data_type, true)
          })
          .collect();
      Arc::new(Schema::new(fields))
  }
  ```

- [ ] **Step 2: Update `AthenaBatchReader::try_new` to use `column_info_to_schema`**

  In `try_new`, replace the `fields` construction loop with a call to `column_info_to_schema`. The `appenders` loop stays unchanged. The updated section looks like:

  ```rust
  let columns = metadata.column_info();
  let schema = column_info_to_schema(columns);

  let mut appenders: Vec<Box<dyn JsonResultAppender + Send>> =
      Vec::with_capacity(columns.len());

  for col in columns {
      let col_type = col.r#type();
      let appender: Box<dyn JsonResultAppender + Send> = match col_type {
          "boolean" => Box::new(BooleanAppender::new()),
          "tinyint" | "smallint" => Box::new(Int16Appender::new()),
          "integer" => Box::new(Int32Appender::new()),
          "bigint" => Box::new(Int64Appender::new()),
          "float" | "real" => Box::new(Float32Appender::new()),
          "double" => Box::new(Float64Appender::new()),
          "date" => Box::new(DateAppender::new()),
          "timestamp" => Box::new(TimestampAppender::new(None)),
          "timestamp with time zone" => Box::new(TimestampAppender::new(Some("UTC".into()))),
          "time" => Box::new(TimeAppender::new()),
          "binary" | "varbinary" => Box::new(BinaryAppender::new()),
          dt if dt.starts_with("decimal") || dt == "decimal" => {
              Box::new(DecimalAppender::new(col.precision() as u8, col.scale() as i8))
          }
          _ => Box::new(StringAppender::new()),
      };
      appenders.push(appender);
  }

  Ok(Self {
      client,
      query_id,
      rt_handle,
      schema,
      appenders,
      max_results: max_results.min(1000) as i32,
      next_token: None,
      is_done: false,
      skip_header: true,
      page: 0,
      cancel_token,
  })
  ```

- [ ] **Step 3: Build to confirm no errors**

  ```bash
  cd rust && cargo build 2>&1 | grep -E "^error" | head -20
  ```

  Expected: no `error` lines.

- [ ] **Step 4: Commit**

  ```bash
  git add rust/src/batch_reader.rs
  git commit -m "refactor: extract column_info_to_schema from AthenaBatchReader::try_new"
  ```

---

## Task 6: Add `output_location` to `QueryResult` and populate it in `submit_and_wait`

**Files:**
- Modify: `rust/src/statement.rs`

- [ ] **Step 1: Add `output_location` field to the `QueryResult` struct**

  Change:

  ```rust
  struct QueryResult {
      query_id: String,
      /// S3 URL of the UNLOAD manifest file; only present for UNLOAD queries.
      data_manifest_location: Option<String>,
  }
  ```

  To:

  ```rust
  struct QueryResult {
      query_id: String,
      /// S3 URL of the UNLOAD manifest file; only present for UNLOAD queries.
      data_manifest_location: Option<String>,
      /// S3 URI where Athena wrote the result CSV; populated for all query types.
      output_location: Option<String>,
  }
  ```

- [ ] **Step 2: Populate `output_location` in `submit_and_wait`**

  In the `QueryExecutionState::Succeeded` arm of `submit_and_wait`, the existing code reads:

  ```rust
  let data_manifest_location = execution
      .statistics()
      .and_then(|s| s.data_manifest_location())
      .map(str::to_string);
  return Ok(QueryResult {
      query_id,
      data_manifest_location,
  });
  ```

  Change it to:

  ```rust
  let data_manifest_location = execution
      .statistics()
      .and_then(|s| s.data_manifest_location())
      .map(str::to_string);
  let output_location = execution
      .result_configuration()
      .and_then(|rc| rc.output_location())
      .map(str::to_string);
  return Ok(QueryResult {
      query_id,
      data_manifest_location,
      output_location,
  });
  ```

- [ ] **Step 3: Build to confirm no errors**

  ```bash
  cd rust && cargo build 2>&1 | grep -E "^error" | head -20
  ```

  Expected: no `error` lines.

- [ ] **Step 4: Commit**

  ```bash
  git add rust/src/statement.rs
  git commit -m "feat: add output_location to QueryResult"
  ```

---

## Task 7: Write integration tests for `execute_partitions` + `read_partition`

**Files:**
- Modify: `rust/validation/tests/test_athena.py`

Write the tests first (TDD). They will fail with "not implemented" until Tasks 8–9 are done.

- [ ] **Step 1: Add tests to `rust/validation/tests/test_athena.py`**

  Append to the file (after the last existing test):

  ```python
  # ---------------------------------------------------------------------------
  # execute_partitions / read_partition
  # ---------------------------------------------------------------------------

  import json
  import pyarrow


  def test_execute_partitions_csv(driver: model.DriverQuirks, driver_path: str) -> None:
      """execute_partitions in GetQueryResults mode returns one CSV partition."""
      with adbc_driver_manager.AdbcDatabase(
          driver=driver_path, **driver.setup.database
      ) as db:
          with adbc_driver_manager.AdbcConnection(db) as conn:
              with adbc_driver_manager.AdbcStatement(conn) as stmt:
                  stmt.set_sql_query("SELECT 1 AS n")
                  partitions, schema, rows_affected = stmt.execute_partitions()

                  assert len(partitions) == 1
                  desc = json.loads(partitions[0])
                  assert desc["file_type"] == "csv"
                  assert desc["location"].startswith("s3://")
                  assert "query_id" in desc
                  assert rows_affected == -1

                  reader = conn.read_partition(partitions[0])
                  table = pyarrow.RecordBatchReader.from_stream(reader).read_all()
                  assert table.num_rows == 1
                  assert table.column("n")[0].as_py() == 1


  def test_execute_partitions_unload(
      driver: model.DriverQuirks, driver_path: str
  ) -> None:
      """execute_partitions in UNLOAD mode returns one Parquet partition per file."""
      db_kwargs = {
          **driver.setup.database,
          "athena.statement.execution_mode": "unload_parquet",
      }
      with adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db:
          with adbc_driver_manager.AdbcConnection(db) as conn:
              with adbc_driver_manager.AdbcStatement(conn) as stmt:
                  stmt.set_sql_query("SELECT 1 AS n")
                  partitions, schema, rows_affected = stmt.execute_partitions()

                  assert len(partitions) >= 1
                  for raw in partitions:
                      desc = json.loads(raw)
                      assert desc["file_type"] == "parquet"
                      assert desc["location"].startswith("s3://")
                      assert "query_id" in desc
                  assert rows_affected == -1

                  tables = []
                  for raw in partitions:
                      reader = conn.read_partition(raw)
                      tables.append(
                          pyarrow.RecordBatchReader.from_stream(reader).read_all()
                      )
                  combined = pyarrow.concat_tables(tables)
                  assert combined.num_rows == 1
                  assert combined.column("n")[0].as_py() == 1
  ```

- [ ] **Step 2: Run the tests to confirm they fail with "not implemented"**

  ```bash
  cd rust && pixi run validate -k "test_execute_partitions" 2>&1 | tail -20
  ```

  Expected: both tests fail with `NotSupportedError` or similar "not implemented" message.

---

## Task 8: Implement `execute_partitions` on `AthenaStatement`

**Files:**
- Modify: `rust/src/statement.rs`

- [ ] **Step 1: Add imports to `statement.rs`**

  Add to the existing `use` block at the top:

  ```rust
  use crate::batch_reader::column_info_to_schema;
  use crate::partition::{FileType, PartitionDescriptor, parse_s3_prefix, read_parquet_schema};
  use adbc_core::PartitionedResult;
  use object_store::path::Path;
  ```

  (Remove any now-redundant imports — `parse_s3_prefix` was previously defined locally. `PartitionedResult` is already imported via `adbc_core::PartitionedResult` — check if it needs updating from the existing import.)

- [ ] **Step 2: Implement `execute_partitions` on `AthenaStatement`**

  Replace the current stub:

  ```rust
  fn execute_partitions(&mut self) -> Result<PartitionedResult> {
      Err(ErrorHelper::not_implemented()
          .message("execute_partitions not implemented")
          .to_adbc())
  }
  ```

  With:

  ```rust
  fn execute_partitions(&mut self) -> Result<PartitionedResult> {
      self.reset_cancel_state();
      let query = self
          .query
          .as_ref()
          .ok_or_else(|| {
              ErrorHelper::invalid_state()
                  .message("No SQL query set")
                  .to_adbc()
          })?
          .clone();

      let trimmed_upper = query.trim_start().to_ascii_uppercase();
      let is_select_query = trimmed_upper.starts_with("SELECT")
          || (trimmed_upper.starts_with("WITH") && trimmed_upper.contains("SELECT"));
      let should_unload =
          self.state.execution_mode == ExecutionMode::UnloadParquet && is_select_query;

      if should_unload {
          self.execute_partitions_unload(&query)
      } else {
          self.execute_partitions_csv(&query)
      }
  }
  ```

- [ ] **Step 3: Implement `execute_partitions_unload` on `AthenaStatement`**

  Add this method inside the `impl AthenaStatement` block (after `execute_bulk_ingest`):

  ```rust
  fn execute_partitions_unload(&self, query: &str) -> Result<PartitionedResult> {
      let output_location = self.state.output_location.as_ref().ok_or_else(|| {
          ErrorHelper::invalid_state()
              .message("athena.output_location must be set to use unload_parquet execution mode")
              .to_adbc()
      })?;

      let output_s3_str = output_location.strip_prefix("s3://").ok_or_else(|| {
          ErrorHelper::invalid_argument()
              .message("athena.output_location must start with s3://")
              .to_adbc()
      })?;
      let (bucket, base_prefix) = parse_s3_prefix(output_s3_str)?;

      let unload_id = uuid::Uuid::new_v4().to_string().replace("-", "");
      let unload_prefix = format!("{}unload_{}/", base_prefix, unload_id);
      let unload_s3_uri = format!("s3://{}/{}", bucket, unload_prefix);

      let unload_sql = format!(
          "UNLOAD ({}) TO '{}' WITH (format = 'PARQUET', compression = 'SNAPPY')",
          query, unload_s3_uri
      );

      let client = self.state.client.clone();
      let output_loc = self.state.output_location.clone();
      let result = self.state.rt.handle().block_on(submit_and_wait(
          &client,
          &output_loc,
          &self.state.workgroup,
          &unload_sql,
          &self.cancel_token,
          &self.current_query_id,
      ))?;

      let manifest_url = result.data_manifest_location.ok_or_else(|| {
          ErrorHelper::internal(driverbase::location!())
              .context("execute UNLOAD query")
              .message("no DataManifestLocation in query response")
              .to_adbc()
      })?;
      let query_id = result.query_id;

      let store = self.state.build_object_store(&bucket)?;

      // Download and parse the manifest.
      let parsed_manifest = url::Url::parse(&manifest_url).map_err(|e| {
          ErrorHelper::invalid_argument()
              .context("parse manifest URL")
              .message(format!("{e}"))
              .to_adbc()
      })?;
      let manifest_path = Path::from(parsed_manifest.path().trim_start_matches('/'));

      let manifest_bytes = self
          .state
          .rt
          .handle()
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

      if file_urls.is_empty() {
          return Err(ErrorHelper::io()
              .context("read UNLOAD manifest")
              .message(format!("manifest is empty: {}", manifest_url))
              .to_adbc());
      }

      // Read schema from the first file's Parquet footer.
      let first_url = url::Url::parse(&file_urls[0]).map_err(|e| {
          ErrorHelper::invalid_argument()
              .context("parse parquet file URL")
              .message(format!("{e}"))
              .to_adbc()
      })?;
      let first_path = Path::from(first_url.path().trim_start_matches('/'));
      let schema = read_parquet_schema(self.state.rt.handle(), Arc::clone(&store), &first_path)?;

      let partitions: Vec<Vec<u8>> = file_urls
          .iter()
          .map(|url| {
              PartitionDescriptor {
                  location: url.clone(),
                  file_type: FileType::Parquet,
                  query_id: query_id.clone(),
              }
              .to_bytes()
          })
          .collect();

      Ok(PartitionedResult {
          partitions,
          schema,
          rows_affected: -1,
      })
  }
  ```

- [ ] **Step 4: Implement `execute_partitions_csv` on `AthenaStatement`**

  Add this method inside the same `impl AthenaStatement` block:

  ```rust
  fn execute_partitions_csv(&self, query: &str) -> Result<PartitionedResult> {
      let client = self.state.client.clone();
      let output_location = self.state.output_location.clone();

      let result = self.state.rt.handle().block_on(submit_and_wait(
          &client,
          &output_location,
          &self.state.workgroup,
          query,
          &self.cancel_token,
          &self.current_query_id,
      ))?;

      let csv_location = result.output_location.ok_or_else(|| {
          ErrorHelper::internal(driverbase::location!())
              .context("get query output location")
              .message("no output_location in query result")
              .to_adbc()
      })?;
      let query_id = result.query_id.clone();

      // Call GetQueryResults once (page size 1) to get ResultSetMetadata for the schema.
      use adbc_core::error::Error;
      let schema = self.state.rt.handle().block_on(async {
          let resp = client
              .get_query_results()
              .query_execution_id(&result.query_id)
              .max_results(1)
              .send()
              .await
              .map_err(|e| {
                  ErrorHelper::internal(driverbase::location!())
                      .context("fetch query results for schema")
                      .message(format!("{e:?}"))
                      .to_adbc()
              })?;

          let rs = resp.result_set().ok_or_else(|| {
              ErrorHelper::internal(driverbase::location!())
                  .context("fetch query results for schema")
                  .message("no result set returned")
                  .to_adbc()
          })?;

          let meta = rs.result_set_metadata().ok_or_else(|| {
              ErrorHelper::internal(driverbase::location!())
                  .context("fetch query results for schema")
                  .message("no result set metadata returned")
                  .to_adbc()
          })?;

          Ok::<_, Error>(crate::batch_reader::column_info_to_schema(meta.column_info()).as_ref().clone())
      })?;

      let partition = PartitionDescriptor {
          location: csv_location,
          file_type: FileType::Csv,
          query_id,
      }
      .to_bytes();

      Ok(PartitionedResult {
          partitions: vec![partition],
          schema,
          rows_affected: -1,
      })
  }
  ```

  Note: `execute_partitions_csv` borrows `result.query_id` twice (once for `query_id` and once in the async block). Clone `result.query_id` before entering the async block: change `let query_id = result.query_id.clone();` and use `result.query_id.clone()` inside the block.

- [ ] **Step 5: Build**

  ```bash
  cd rust && pixi run make 2>&1 | tail -20
  ```

  Expected: build succeeds with no errors.

- [ ] **Step 6: Run the CSV integration test**

  ```bash
  cd rust && pixi run validate -k "test_execute_partitions_csv" 2>&1 | tail -20
  ```

  Expected: PASS.

- [ ] **Step 7: Run the UNLOAD integration test**

  ```bash
  cd rust && pixi run validate -k "test_execute_partitions_unload" 2>&1 | tail -20
  ```

  Expected: PASS.

- [ ] **Step 8: Commit**

  ```bash
  git add rust/src/statement.rs
  git commit -m "feat: implement execute_partitions on AthenaStatement"
  ```

---

## Task 9: Implement `read_partition` on `AthenaConnection`

**Files:**
- Modify: `rust/src/connection.rs`

- [ ] **Step 1: Add imports to `connection.rs`**

  Add to the existing `use` block:

  ```rust
  use crate::partition::{FileType, PartitionDescriptor, parse_s3_prefix, read_parquet_file};
  use object_store::path::Path;
  use tokio_util::sync::CancellationToken;
  use url::Url;
  ```

- [ ] **Step 2: Implement `read_partition` on `AthenaConnection`**

  Replace the current stub:

  ```rust
  fn read_partition(
      &self,
      _partition: impl AsRef<[u8]>,
  ) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
      Err::<_, Error>(
          ErrorHelper::not_implemented()
              .message("read_partition not implemented")
              .to_adbc(),
      )
  }
  ```

  With:

  ```rust
  fn read_partition(
      &self,
      partition: impl AsRef<[u8]>,
  ) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
      let desc = PartitionDescriptor::from_bytes(partition.as_ref())?;

      match desc.file_type {
          FileType::Csv => {
              let reader = crate::batch_reader::AthenaBatchReader::try_new(
                  self.state.client.clone(),
                  desc.query_id,
                  self.state.rt.handle().clone(),
                  self.state.read_batch_rows,
                  CancellationToken::new(),
              )?;
              Ok(Box::new(reader))
          }
          FileType::Parquet => {
              let s3_str = desc.location.strip_prefix("s3://").ok_or_else(|| {
                  ErrorHelper::invalid_argument()
                      .context("parse partition location")
                      .message("partition location must start with s3://")
                      .to_adbc()
              })?;
              let (bucket, _) = parse_s3_prefix(s3_str)?;
              let store = self.state.build_object_store(&bucket)?;
              let parsed = Url::parse(&desc.location).map_err(|e| {
                  ErrorHelper::invalid_argument()
                      .context("parse partition location")
                      .message(format!("{e}"))
                      .to_adbc()
              })?;
              let path = Path::from(parsed.path().trim_start_matches('/'));
              read_parquet_file(
                  self.state.rt.handle(),
                  store,
                  &path,
                  self.state.read_batch_rows as usize,
              )
          }
      }
  }
  ```

- [ ] **Step 3: Build**

  ```bash
  cd rust && pixi run make 2>&1 | tail -20
  ```

  Expected: build succeeds with no errors.

- [ ] **Step 4: Run both integration tests**

  ```bash
  cd rust && pixi run validate -k "test_execute_partitions" 2>&1 | tail -20
  ```

  Expected: both tests PASS.

- [ ] **Step 5: Commit**

  ```bash
  git add rust/src/connection.rs
  git commit -m "feat: implement read_partition on AthenaConnection"
  ```

---

## Task 10: Update `docs/DESIGN.md`

**Files:**
- Modify: `docs/DESIGN.md`

- [ ] **Step 1: Append the new subsection at the end of section 6 ("Other ADBC Features")**

  Find the line `### Workgroups` and the paragraphs that follow it. After those paragraphs (and before section 7), add:

  ```markdown
  ### Partitioned Execution: Dumping to/Loading from S3

  `Statement::execute_partitions` and `Connection::read_partition` allow callers to distribute result reading across workers without streaming all data through a single connection.

  #### Execution modes and partition counts

  | Execution mode | Partition count | File type |
  |---|---|---|
  | `getqueryresults` (default) | 1 | CSV |
  | `unload_parquet` | N (one per file in the UNLOAD manifest) | Parquet |

  #### Partition descriptor format

  Each partition is an opaque byte array containing a UTF-8 JSON object:

  ```json
  {"location": "s3://bucket/prefix/file.parquet", "file_type": "parquet", "query_id": "abc123"}
  {"location": "s3://bucket/prefix/abc123.csv",   "file_type": "csv",     "query_id": "abc123"}
  ```

  | Field | Values | Notes |
  |---|---|---|
  | `location` | S3 URI | Path to the individual result file |
  | `file_type` | `"parquet"` or `"csv"` | Determined by the active execution mode |
  | `query_id` | Athena `QueryExecutionId` | Used by `read_partition` for CSV result paging |

  #### Lifecycle and cleanup

  `execute_partitions` leaves all output files in S3 — no cleanup is performed. Files follow the same S3 retention policy as regular Athena query results (configurable per workgroup; default 45 days). Each `read_partition` call reads one file; callers that want the full result set must call `read_partition` for every descriptor returned.
  ```

- [ ] **Step 2: Build (no Rust changes, just verify pre-commit passes)**

  ```bash
  cd rust && cargo build 2>&1 | grep -E "^error" | head -5
  ```

  Expected: no errors.

- [ ] **Step 3: Commit**

  ```bash
  git add docs/DESIGN.md
  git commit -m "docs: add partitioned execution section to DESIGN.md"
  ```

---

## Task 11: Final polish — warnings and formatting

**Files:** All modified files.

- [ ] **Step 1: Check for compiler warnings**

  ```bash
  cd rust && cargo build 2>&1 | grep "^warning\[" | head -20
  ```

  Fix any warnings in the files touched by this feature (unused imports, dead code, etc.).

- [ ] **Step 2: Run pre-commit**

  ```bash
  cd rust && pre-commit run --all-files 2>&1 | tail -30
  ```

  Fix any formatting issues (typically `cargo fmt` changes).

- [ ] **Step 3: Re-run the full integration test suite**

  ```bash
  cd rust && pixi run validate -k "test_execute_partitions" 2>&1 | tail -20
  ```

  Expected: all tests PASS.

- [ ] **Step 4: Commit any formatting fixes**

  ```bash
  git add -p
  git commit -m "chore: fix formatting after execute_partitions implementation"
  ```

---

## Self-Review Checklist (completed inline)

**Spec coverage:**
- ✓ `partition.rs` with `PartitionDescriptor`, `FileType`, `parse_s3_prefix`, `read_parquet_schema`, `read_parquet_file` — Tasks 1–4
- ✓ `column_info_to_schema` extracted — Task 5
- ✓ `output_location` added to `QueryResult` — Task 6
- ✓ `execute_partitions` UNLOAD path — Task 8 Step 3
- ✓ `execute_partitions` GetQueryResults path — Task 8 Step 4
- ✓ `read_partition` CSV path — Task 9 Step 2
- ✓ `read_partition` Parquet path — Task 9 Step 2
- ✓ Error handling per spec table — covered inline in each impl step
- ✓ DESIGN.md update — Task 10

**Placeholder scan:** No TBDs or "implement later" in the plan.

**Type consistency:**
- `PartitionDescriptor` and `FileType` defined in Task 1, used consistently in Tasks 8–9
- `parse_s3_prefix` moved in Task 2, used by name `crate::partition::parse_s3_prefix` in Tasks 8–9
- `column_info_to_schema` defined in Task 5, called in Task 8 Step 4 as `crate::batch_reader::column_info_to_schema`
- `read_parquet_schema` defined in Task 3, called in Task 8 Step 3 as `read_parquet_schema`
- `read_parquet_file` defined in Task 4, called in Task 9 Step 2 as `read_parquet_file`
- `PartitionedResult` is already imported in `statement.rs` via `adbc_core::PartitionedResult` — verify the existing import covers it (it does: `use adbc_core::{Optionable, PartitionedResult, Statement};`)
