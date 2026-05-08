<!-- Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved. -->
# ExecutePartitions / ReadPartition — Design Spec

**Date:** 2026-04-22

---

## Overview

Implement `Statement::execute_partitions` and `Connection::read_partition` for the Athena ADBC driver. The feature allows callers to distribute result reading across workers: `execute_partitions` submits a query and returns opaque partition descriptors (one per output file), and each descriptor can be independently passed to `read_partition` on any connection to stream back Arrow record batches.

---

## Partition Descriptor Format

Each partition is a UTF-8 JSON object serialized to `Vec<u8>`:

```json
{"location": "s3://bucket/prefix/file.parquet", "file_type": "parquet", "query_id": "abc123"}
{"location": "s3://bucket/prefix/abc123.csv",   "file_type": "csv",     "query_id": "abc123"}
```

| Field | Values | Notes |
|---|---|---|
| `location` | S3 URI | Path to the result file |
| `file_type` | `"parquet"` or `"csv"` | UNLOAD produces Parquet; GetQueryResults produces CSV |
| `query_id` | Athena `QueryExecutionId` | Present in all cases; used by `read_partition` for CSV |

For UNLOAD queries there are N partitions (one per file in the manifest). For GetQueryResults there is exactly one partition.

---

## New Module: `src/partition.rs`

Three responsibilities, no other logic:

### `PartitionDescriptor`

```rust
#[derive(Serialize, Deserialize)]
pub(crate) struct PartitionDescriptor {
    pub location: String,
    pub file_type: FileType,
    pub query_id: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum FileType { Parquet, Csv }
```

`to_bytes() -> Vec<u8>` serializes to JSON bytes.
`from_bytes(b: &[u8]) -> Result<Self>` deserializes; returns `ErrorHelper::invalid_argument()` with context `"deserialize partition descriptor"` on failure.

### `read_parquet_schema`

```
read_parquet_schema(rt: &Handle, store: Arc<dyn ObjectStore>, path: Path) -> Result<Schema>
```

Uses `ParquetObjectReader` + `ArrowReaderMetadata::load_async` (parquet-rs async API) to read only the file footer. No data is downloaded. Used by `execute_partitions` (UNLOAD path) to obtain the result schema from the first file.

Errors use `ErrorHelper::io()` with context `"read parquet schema"`.

### `read_parquet_file`

```
read_parquet_file(rt: &Handle, store: Arc<dyn ObjectStore>, path: Path, batch_size: usize)
    -> Result<Box<dyn RecordBatchReader + Send>>
```

Downloads the full file bytes via `store.get(path).await?.bytes().await`, then constructs a sync `ParquetRecordBatchReader` over the in-memory bytes. Returns as a boxed `RecordBatchReader`. Used by `read_partition` (Parquet path).

Errors use `ErrorHelper::io()` with context `"read parquet file"`.

---

## `execute_partitions` on `AthenaStatement`

### `QueryResult` extension

Add `output_location: Option<String>` to `QueryResult`, populated from `execution.result_configuration().and_then(|rc| rc.output_location())` in the `GetQueryExecution` poll loop inside `submit_and_wait`.

### UNLOAD path

1. Submit the UNLOAD-wrapped query via `submit_and_wait` (same as `execute_unload`).
2. Download and parse the manifest (same logic as `AthenaParquetReader::try_new`): one S3 GET, split on newlines.
3. Call `partition::read_parquet_schema` on the first file to get the Arrow schema.
4. Build one `PartitionDescriptor` per file URL (`file_type: Parquet`), serialize each to bytes.
5. Return `PartitionedResult { partitions, schema, rows_affected: -1 }`.

No cleanup: files stay in S3 for subsequent `read_partition` calls.

### GetQueryResults path

1. Submit the query as-is via `submit_and_wait`.
2. Get the CSV S3 URI from `query_result.output_location`; error with `ErrorHelper::internal()` context `"get query output location"` if absent.
3. Call `GetQueryResults` with page size 1 to obtain `ResultSetMetadata`; extract the Arrow schema using the existing schema-extraction logic from `AthenaBatchReader`.
4. Build a single `PartitionDescriptor` (`file_type: Csv`), serialize to bytes.
5. Return `PartitionedResult { partitions, schema, rows_affected: -1 }`.

---

## `read_partition` on `AthenaConnection`

1. Deserialize the partition bytes as `PartitionDescriptor` via `partition::from_bytes`.
2. Branch on `file_type`:
   - **`Csv`** — construct `AthenaBatchReader::try_new(client, query_id, rt_handle, read_batch_rows, cancel_token)`. The `location` field is informational.
   - **`Parquet`** — parse the `location` S3 URI to extract bucket and key prefix via `parse_s3_prefix` (moved or re-exported from `statement.rs`), build the object store, call `partition::read_parquet_file`.

---

## Error Handling Summary

| Situation | Error category | Context string |
|---|---|---|
| Malformed partition JSON | `invalid_argument` | `"deserialize partition descriptor"` |
| Missing `output_location` in CSV path | `internal` | `"get query output location"` |
| Empty UNLOAD manifest | `io` | `"read UNLOAD manifest"` |
| Parquet footer read failure | `io` | `"read parquet schema"` |
| Parquet file download failure | `io` | `"read parquet file"` |

---

## Docs Update

Add `### Partitioned Execution: Dumping to/Loading from S3` at the end of section 6 ("Other ADBC Features") in `docs/DESIGN.md`. Content: execution modes and partition counts, the partition descriptor JSON schema, and the note that `execute_partitions` leaves files in S3 — callers are responsible for reading them via `read_partition`.

---

## Out of Scope

- CSV parsing from S3 bytes (use `query_id` + GetQueryResults API for now; file a follow-up to add direct S3 CSV parsing)
- Cleanup of UNLOAD files after `read_partition`
- Cancellation support within `read_partition`
