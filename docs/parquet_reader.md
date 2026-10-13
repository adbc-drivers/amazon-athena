<!-- Copyright (c) 2026 ADBC Drivers Contributors

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

          http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License. -->
# UNLOAD to Parquet — Design Document

## Overview

This document describes the implementation of **Method B** (UNLOAD to Parquet)
for fetching query results, as outlined in [DESIGN.md](DESIGN.md) §2. When
enabled, the driver wraps user `SELECT` queries in an Athena `UNLOAD` statement
that writes Parquet files to S3, then downloads and reads them using the
`parquet` crate to produce Arrow `RecordBatch`es — bypassing the
string-to-Arrow conversion required by Method A (`GetQueryResults`).

## Activation

The feature is controlled by a **statement option**:

| Option | Type | Default | Description |
|---|---|---|---|
| `athena.unload_select` | string | `"false"` | Set to `"true"` to wrap SELECT queries in UNLOAD |

When `athena.unload_select` is `"true"`, the driver wraps the query **if and
only if** it begins with `SELECT` (case-insensitive, after trimming leading
whitespace). All other queries (DDL, DML, `EXPLAIN`, `SHOW`, etc.) execute
normally via the existing `GetQueryResults` path (Method A).

The detection is intentionally naive — the driver does not parse SQL. A query
like `WITH cte AS (...) SELECT ...` will **not** be wrapped.

### Prerequisites

UNLOAD requires `athena.output_location` to be set on the database (it is
already used for the query results S3 location). The UNLOAD output is written
to a unique subdirectory under this location, separate from the normal query
result CSV.

Required IAM permissions (in addition to existing ones):

- `s3:GetObject` on the output location (to download Parquet files)
- `s3:ListBucket` on the output location bucket (to enumerate output files)
- `s3:DeleteObject` on the output location (for cleanup)

## SQL Wrapping

Given a user query:

```sql
SELECT col1, col2 FROM my_table WHERE col1 > 10
```

The driver rewrites it as:

```sql
UNLOAD (SELECT col1, col2 FROM my_table WHERE col1 > 10)
TO 's3://<output_bucket>/<output_prefix>/unload_<query_execution_id>/'
WITH (format = 'PARQUET', compression = 'SNAPPY')
```

Key details:

- The `TO` path uses a subdirectory under `output_location` namespaced by
  `query_execution_id` to ensure uniqueness.
- SNAPPY compression is chosen for consistency with the bulk ingest path and
  for its balance of speed vs. compression ratio.
- The query is submitted via `StartQueryExecution` and polled via
  `GetQueryExecution` using the same `submit_and_wait` function.

### Two-phase execution

Because UNLOAD changes the query text, we cannot inspect the original query's
`UpdateCount` to detect non-SELECT statements as DESIGN.md §2 suggests. Instead
we use the simpler approach: check the query prefix before submission.

1. Trim leading whitespace from the query.
2. If the query starts with `SELECT` (case-insensitive), wrap in UNLOAD and
   execute. On success, proceed to the Parquet download path.
3. Otherwise, execute the original query unchanged via Method A.

## S3 Output Structure

Athena UNLOAD writes multiple files in parallel to the specified S3 location:

```
s3://<output_bucket>/<output_prefix>/unload_<query_execution_id>/
├── <file_1>.parquet
├── <file_2>.parquet
├── ...
```

Additionally, Athena writes a **data manifest file** to the query results
location (the normal `output_location` path, not the UNLOAD `TO` path). The
manifest location is available in the `GetQueryExecution` response at
`Statistics.DataManifestLocation`.

### Enumerating output files

The driver uses **`s3:ListObjectsV2`** on the UNLOAD `TO` prefix to discover
output files, rather than parsing the manifest. This is simpler and avoids an
extra S3 GetObject call for the manifest.

```
s3_client.list_objects_v2()
    .bucket(&output_bucket)
    .prefix(&unload_prefix)
```

All objects with a `.parquet` suffix under the prefix are downloaded and read.

## Reading Parquet Files

Each Parquet file is downloaded via `s3_client.get_object()` into an in-memory
buffer, then read using the `parquet` crate's Arrow reader:

```rust
let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?
    .build()?;
```

The `parquet` crate's Arrow integration automatically maps Parquet logical
types to Arrow types. For most types, this produces the same Arrow schema as
the Method A path. Differences are documented below.

### Concatenation

Because UNLOAD produces multiple files, the driver must concatenate their
record batches into a single stream. The implementation returns a custom
`RecordBatchReader` that:

1. Lists all Parquet files under the UNLOAD prefix.
2. Downloads and opens each file lazily (one at a time to bound memory).
3. Yields `RecordBatch`es from each file in sequence.

**Note:** Global row ordering is **not preserved** across files. If the user's
`SELECT` includes `ORDER BY`, each file is internally sorted, but the
cross-file order is undefined. This is an inherent UNLOAD limitation.

## Type Mapping: Parquet vs. GetQueryResults

The `parquet` crate automatically maps Parquet types to Arrow types. Most
mappings align with the Method A (`GetQueryResults`) path, but there are
notable differences:

| Athena Type | Method A (GetQueryResults) | Method B (Parquet) | Notes |
|---|---|---|---|
| `TINYINT` | `Int16` | `Int8` | Parquet preserves the INT(8) annotation; Method A currently widens to Int16 |
| `SMALLINT` | `Int16` | `Int16` | Consistent |
| `TIME` | `Time64(Microsecond)` | `Time32(Millisecond)` | Athena TIME has ms precision; Parquet uses TIME(MILLIS). Method A over-reports precision as microseconds |
| `ARRAY<T>` | `Utf8` (JSON string) | `List<T>` | Major improvement: proper nested Arrow types |
| `MAP<K,V>` | `Utf8` (JSON string) | `Map<K,V>` | Major improvement |
| `STRUCT<...>` | `Utf8` (JSON string) | `Struct` | Major improvement |
| `INTERVAL DAY TO SECOND` | N/A | `Duration(Millisecond)` (if supported) | May need schema override |
| `INTERVAL YEAR TO MONTH` | `Utf8` | `Utf8` | Both paths use string representation |

### Schema override strategy

To ensure the returned Arrow schema is consistent regardless of which method
is used, the driver applies a **schema override** after reading Parquet. The
override adjusts the Parquet-derived schema to match the canonical Athena →
Arrow mapping from DESIGN.md §6:

1. **TINYINT**: Cast `Int8` → keep as `Int8`. This is actually the *correct*
   mapping per DESIGN.md. Method A's `Int16` for tinyint is a simplification.
   We do **not** widen the Parquet result — users who enable UNLOAD get the
   more precise type. Document this as a known behavioral difference.

2. **TIME**: The Parquet crate maps TIME(MILLIS) to `Time32(Millisecond)`,
   which matches Athena's actual millisecond precision. Method A maps to
   `Time64(Microsecond)`, which over-reports precision. The Parquet path is
   more accurate. Again, document as a known difference rather than
   introducing a lossy cast.

3. **TIMESTAMP**: Parquet `TIMESTAMP(MILLIS, false)` maps to
   `Timestamp(Millisecond, None)` — matches Method A. Parquet
   `TIMESTAMP(MILLIS, true)` maps to `Timestamp(Millisecond, Some("UTC"))` —
   matches Method A.

4. **DECIMAL**: The `parquet` crate preserves precision and scale from Parquet
   metadata. No override needed.

5. **Complex types** (`ARRAY`, `MAP`, `STRUCT`): Parquet produces proper
   nested Arrow types. This is a strict improvement over Method A's JSON
   strings and does not require any override.

In summary: the Parquet path produces **more accurate** types in all cases
where it diverges from Method A. No lossy casts are applied.

## Cleanup

After all record batches have been consumed (or on error), the driver performs
best-effort cleanup:

1. List all objects under the UNLOAD S3 prefix.
2. Delete them via `s3_client.delete_objects()` (batch delete).
3. Errors during cleanup are logged but do not propagate to the caller.

Cleanup runs when the `RecordBatchReader` is dropped (via a `Drop` impl on
the Parquet batch reader struct).

If the process crashes before cleanup, orphaned Parquet files remain in S3.
Users should configure S3 lifecycle rules on the output bucket to
automatically expire old files.

## Error Handling

| Scenario | Behavior |
|---|---|
| `athena.unload_select` is `"true"` but `output_location` is not set | Return `INVALID_STATE` error |
| UNLOAD query fails (e.g., Athena service error) | Return the Athena error as-is |
| S3 ListObjects or GetObject fails | Return `IO` error with context |
| Parquet file is corrupt or unreadable | Return `IO` error with context |
| Zero Parquet files found after UNLOAD | Return empty `RecordBatchReader` with schema from first file (or error if no schema available) |
| Non-SELECT query with `athena.unload_select = "true"` | Execute via Method A (no UNLOAD wrapping) |

## Implementation Outline

### New files

- `rust/src/parquet_reader.rs` — `AthenaParquetReader` implementing
  `RecordBatchReader`, plus S3 download and cleanup logic.

### Modified files

- `rust/src/statement.rs`:
  - Add `unload_select: bool` field to `AdbcStatement`.
  - Handle `athena.unload_select` in `set_option`.
  - In `execute()`, check `unload_select` and query prefix to decide between
    UNLOAD wrapping and the existing `AthenaBatchReader` path.
  - Generate the UNLOAD S3 prefix using the `query_execution_id`.

- `rust/src/lib.rs`: Add `mod parquet_reader`.

### `AthenaParquetReader`

```rust
pub struct AthenaParquetReader {
    s3_client: aws_sdk_s3::Client,
    rt_handle: Handle,
    schema: SchemaRef,
    /// S3 keys of Parquet files still to be read.
    pending_keys: VecDeque<String>,
    /// Current file's batch reader.
    current_reader: Option<ParquetRecordBatchReader>,
    /// S3 bucket and prefix for cleanup.
    bucket: String,
    prefix: String,
}
```

The reader:

1. On construction, calls `list_objects_v2` to populate `pending_keys`.
2. Reads the first Parquet file's schema to determine the Arrow schema.
3. On each `next()` call, yields batches from `current_reader`. When
   exhausted, downloads the next file and creates a new
   `ParquetRecordBatchReader`.
4. On `Drop`, deletes all objects under `prefix`.

### Execute flow (pseudocode)

```rust
fn execute(&mut self) -> Result<impl RecordBatchReader + Send> {
    let query = self.query.as_ref().ok_or(/* ... */)?;

    if self.unload_select && query.trim_start().to_ascii_uppercase().starts_with("SELECT") {
        let output_location = self.output_location.as_ref().ok_or(/* ... */)?;
        let (bucket, base_prefix) = parse_s3_prefix(/* ... */)?;

        // Build UNLOAD query with a placeholder path; we need the
        // query_execution_id for the real path, but we don't have it yet.
        // Solution: generate a UUID for the unload prefix up front.
        let unload_id = Uuid::new_v4().to_string().replace("-", "");
        let unload_prefix = format!("{}unload_{}/", base_prefix, unload_id);
        let unload_s3 = format!("s3://{}/{}", bucket, unload_prefix);

        let unload_sql = format!(
            "UNLOAD ({}) TO '{}' WITH (format = 'PARQUET', compression = 'SNAPPY')",
            query, unload_s3
        );

        self.rt_handle.block_on(
            submit_and_wait(&self.client, &self.output_location, &unload_sql)
        )?;

        AthenaParquetReader::try_new(
            self.s3_client.clone(),
            self.rt_handle.clone(),
            bucket,
            unload_prefix,
        )
    } else {
        // Existing Method A path
        let query_id = self.rt_handle.block_on(
            submit_and_wait(&self.client, &self.output_location, &query)
        )?;
        AthenaBatchReader::try_new(self.client.clone(), query_id, self.rt_handle.clone())
    }
}
```

### UNLOAD path limitations

- **Maximum 100 partitions per UNLOAD.** This is an Athena-side limit. For
  queries that produce more than 100 partitioned output files, Athena will
  fail the query. This is not configurable.
- **No global ordering.** Even with `ORDER BY`, cross-file order is undefined.
- **S3 destination must be empty.** Using a UUID prefix per query ensures this.
- **Only `SELECT` queries.** The naive prefix check means `WITH ... SELECT`
  (CTEs) will not be wrapped. Users can rewrite CTEs as subqueries or disable
  the option for those queries.

## Testing

1. **Unit tests**: Mock S3 responses to verify UNLOAD SQL generation, file
   enumeration, and schema extraction.
2. **Integration tests**: Execute SELECT queries with `athena.unload_select =
   "true"` against real Athena and verify:
   - Correct Arrow types for all scalar types.
   - Correct nested types for ARRAY, MAP, STRUCT columns.
   - Cleanup of S3 files after reader is consumed/dropped.
   - Non-SELECT queries still use Method A.
   - Queries without `output_location` return an appropriate error.
3. **Validation suite**: Override relevant test expectations for the UNLOAD
   path (e.g., TINYINT maps to Int8 instead of Int16).
