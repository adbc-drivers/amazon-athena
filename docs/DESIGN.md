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
# ADBC Driver for Amazon Athena — Design Document

## Current Implementation (read this first)

### Module layout (`rust/src/`)

| File | Purpose |
|---|---|
| `lib.rs` | Crate root; declares all private modules; calls `export_driver!` |
| `driver.rs` | `AthenaDriver` — implements `adbc_core::Driver` |
| `database.rs` | `AthenaDatabase` — implements `adbc_core::Database` |
| `connection.rs` | `AthenaConnection` — implements `adbc_core::Connection` |
| `statement.rs` | `AthenaStatement` — implements `adbc_core::Statement` |
| `state.rs` | `AthenaState` — shared state cloned from connection into each statement |
| `batch_reader.rs` | `AthenaBatchReader` (JSON API path) and `SingleBatchReader` |
| `parquet_reader.rs` | `AthenaParquetReader` (UNLOAD / Parquet path) |
| `get_objects.rs` | `AthenaGetObjects` — implements `driverbase::GetObjectsImpl` |
| `engine/mod.rs` | `EngineProfile`, one static per recognized engine, resolved at connect and kept on `AthenaState` |
| `engine/dialect.rs` | `SqlDialect`, an engine's SQL quoting and schema-only query; `TrinoDialect`, `DuckDbDialect` |
| `engine/routing.rs` | `ResultRouting`, the execution modes an engine accepts and the fetcher `auto` selects on it; `TrinoRouting`, `DuckDbRouting` |
| `error.rs` | `ErrorHelper` marker type used as the driverbase error helper |
| `backoff.rs` | `Backoff` — shared exponential-backoff-with-jitter utility used by all retry/timeout loops |
| `results/mod.rs` | `ResultFetcher`: the two ways to read a finished query's results (`GetQueryResults`, `GetQueryResultStream`), their selection from the execution mode, the engine and the query's result storage |
| `results/stream/mod.rs` | `ResultStreamClient`, the `GetQueryResultStream` call, with the endpoint resolution it needs, built at connect; `open_result_stream`, the entry point the fetcher calls. Everything the public SDK lacks for the stream lives here |
| `results/stream/ipc_reader.rs` | `IpcReader`, the Arrow IPC stream reader that forwards the schema and batches as served, over `StreamBody`, the blocking `Read` adapter on the response body |
| `sql_text.rs` | SQL text handling: `is_select_query` (UNLOAD routing), `unload_statement`, `schema_only_statement` |

All modules are private (`mod`, not `pub mod`). Only `AthenaDriver` is `pub`;
everything else is `pub(crate)` at most.

### Object lifecycle

```
AthenaDriver::new_database_with_opts()
  → AthenaDatabase  (stores AWS credential options; no live connections yet)

AthenaDatabase::new_connection_with_opts()
  → builds AWS config, creates Athena + S3 SDK clients, tokio Runtime
  → wraps in AthenaState { rt: Arc<Runtime>, client, s3_client, credentials_provider, connection_configuration, engine }
  → AthenaConnection { state: AthenaState }

AthenaConnection::new_statement()
  → AthenaStatement::new(state.clone())   // cheap: Arc + SDK client clones
```

`AthenaState` is the single source of truth for the shared runtime and AWS
clients. Cloning is cheap: `Arc<Runtime>` shares the tokio runtime, and the
SDK clients use internal `Arc`s that share the underlying HTTP connection pool.

### Async / sync bridge

Every async call is executed with `self.state.rt.handle().block_on(async { … })`.
The runtime is created once per connection and shared via `Arc<Runtime>`. The
result readers hold only a `Handle`, so a reader must not outlive the
connection that produced it.

### Backoff utility

All retry and timeout loops in the driver use `Backoff` from `backoff.rs`:

```rust
let mut backoff = Backoff::new(initial_ms, max_ms, multiplier);
tokio::time::sleep(backoff.next_delay()).await;
```

`next_delay()` returns the current delay with ±20% jitter (derived from
`SystemTime` nanoseconds), then advances the internal counter by `multiplier`,
capped at `max_ms`. **Rule:** never add a fixed-duration `sleep` or retry
interval to the driver — always use `Backoff`.

### Option handling

`AthenaState::try_set_option(key: &str, value: &OptionValue) -> Result<bool>`
and `try_get_option(key: &str) -> Option<Result<String>>` centralise handling
for options that live on state. Connection and statement `Optionable` impls
delegate to these methods first. Database has its own parallel fields and
delegates to `validate_s3_location` from `state.rs` for S3 URI validation.

### Implemented options

| Option | Levels | Notes |
|---|---|---|
| `athena.output_location` | database, connection, statement | Must start with `s3://` |
| `athena.region` | database only | AWS region |
| `athena.auth_type` | database only | Credential resolution: `"iam"` (default), `"access_key"`, or `"profile"` |
| `athena.aws.profile` | database only | Named credentials profile (required when `athena.auth_type` is `"profile"`) |
| `athena.aws.access_key_id` | database only | Explicit access key (required when `athena.auth_type` is `"access_key"`) |
| `athena.aws.secret_access_key` | database only | Explicit secret key (required when `athena.auth_type` is `"access_key"`) |
| `athena.aws.session_token` | database only | Session token |
| `athena.statement.execution_mode` | database, connection, statement | `"auto"` (default), `"GetQueryResults"`, `"GetQueryResultStream"` or `"unload_parquet"`; case-insensitive |
| `athena.work_group` | database only | Athena workgroup name; default `"primary"` |
| `athena.catalog` | database, connection (as `CurrentCatalog`) | Glue data catalog for the query execution context; default `"AwsDataCatalog"` |
| `athena.schema` | database, connection (as `CurrentSchema`) | Glue database (schema) for the query execution context; default `"default"` |
| `athena.ingest.location` | database, connection, statement | Target table S3 location; must start with `s3://` |
| `athena.ingest.staging_location` | database, connection, statement | Staging S3 location; must start with `s3://` |
| `athena.statement.read_batch_rows` | statement | Arrow batch size for Parquet reads; also the `GetQueryResults` API page size (clamped to 1000); default `8192` |
| `athena.statement.unload_reader.datafusion.target_partitions` | statement | DataFusion `target_partitions` for the UNLOAD/Parquet path; default `2` |
| `athena.query.reuse_results` | database, connection, statement | Enable query result reuse (`"true"`/`"false"`); default `"false"` |
| `athena.query.reuse_results.max_age_minutes` | database, connection, statement | Max age in minutes of a cached result to reuse; valid range 1–10080; default unset (AWS uses 60) |
| `athena.statement.last_execution_mode` | statement (read only) | The mode the last statement used: `GetQueryResults`, `GetQueryResultStream` or `unload_parquet` |

### Validation tests (`rust/validation/`)

Python-based, using `adbc_drivers_validation`. Run with `pixi run validate`.
Key files:

- `tests/conftest.py` — pytest fixtures and collection hooks
- `tests/athena.py` — `AthenaQuirks` (driver-specific overrides, S3 locations)
- `tests/test_aws_config.py` — authentication / credential tests
- `tests/test_athena.py` — Athena-specific option tests (output_location, ingest locations, execution_mode)
- `queries/` — `.txtcase` files with SQL + expected Arrow output

---

## Overview

Amazon Athena is a **serverless, interactive SQL query service** that analyzes data stored in Amazon S3 using a SQL engine based on Trino (formerly Presto). It is inherently relational in terms of its query interface — users write standard SQL and receive tabular results — so no additional relational modeling layer is needed. The primary non-standard aspect is its **asynchronous execution model**: queries are submitted and polled for completion, and results are materialized in S3 before being retrieved.

---

## 1. Programming Language and Client SDK

### Language Choice: Rust

We will implement the driver in **Rust** using the official AWS SDK for Rust. This aligns with our preference for Rust when options are equal and provides:

- Strong memory safety guarantees
- Excellent async/await support via Tokio
- Native Apache Arrow support via the `arrow` and `parquet` crates
- Zero proprietary dependencies

### Available SDKs

#### Rust

| Library | Source | License | Notes |
|---|---|---|---|
| [`aws-sdk-athena`](https://docs.rs/aws-sdk-athena) | Official AWS SDK | Apache-2.0 | Generated from service model; v1.104+ |
| [`aws-config`](https://docs.rs/aws-config) | Official AWS SDK | Apache-2.0 | Handles credential resolution |

The `aws-sdk-athena` crate is the **recommended choice**. It is:
- Officially maintained by AWS
- Open-source (Apache-2.0), with no proprietary dependencies
- Actively updated (currently v1.104.0) [source: https://docs.rs/aws-sdk-athena]
- Complete: exposes all Athena API operations including `StartQueryExecution`, `GetQueryResults`, `GetQueryExecution`, catalog APIs, and prepared statement management

#### Go (for reference / alternative)

| Library | Source | License | Notes |
|---|---|---|---|
| [`aws-sdk-go-v2/service/athena`](https://pkg.go.dev/github.com/aws/aws-sdk-go-v2/service/athena) | Official AWS SDK | Apache-2.0 | Most complete; 126 downstream users |
| [`uber/athenadriver`](https://github.com/uber/athenadriver) | Uber | MIT | Wraps SDK; `database/sql` compatible; ~237 commits, stable |
| [`segmentio/go-athena`](https://github.com/segmentio/go-athena) | Segment | MIT | Lightweight `database/sql` wrapper |

If Go is preferred, use `aws-sdk-go-v2` directly, as it is official and the `database/sql` wrappers add overhead without Arrow benefit.

**Recommendation: Rust with `aws-sdk-athena`.**

---

## 2. Query Execution

### Athena Execution Model

Athena query execution is **asynchronous**:
1. Submit query via `StartQueryExecution` → returns a `QueryExecutionId`
2. Poll `GetQueryExecution` until state is `SUCCEEDED`, `FAILED`, or `CANCELLED`
3. Retrieve results

### Result Retrieval Methods

There are three practical result retrieval strategies:

#### Method A: `GetQueryResults` API (default on engine version 3 and for Athena DuckDB results in a customer-managed bucket)

[API Reference](https://docs.aws.amazon.com/athena/latest/APIReference/API_GetQueryResults.html)

Results are stored as a CSV file in S3 and then paged back through the `GetQueryResults` API. The API returns rows where **all values are encoded as strings** (`VarCharValue`). The driver must convert these strings into the appropriate Arrow types.

- Maximum 1000 rows per API call; pagination required for larger result sets
- Does **not** require any user-managed S3 staging bucket
- Schema is available via `ResultSetMetadata` → `ColumnInfo` (includes type name, precision, scale, nullable)

**Caveats:** String-to-Arrow conversion is required for every value, which is CPU-intensive for large result sets. However, this is the simplest approach and requires no additional configuration.

#### Method B: UNLOAD to Parquet (Opt-In)

[UNLOAD Documentation](https://docs.aws.amazon.com/athena/latest/ug/unload.html)

The driver wraps user `SELECT` statements in an `UNLOAD` command:

```sql
UNLOAD (SELECT ...) TO 's3://<staging-bucket>/<prefix>/'
WITH (format = 'PARQUET', compression = 'SNAPPY')
```

Results are written as Parquet files to S3, then downloaded and read using the `parquet` crate, which natively produces Arrow `RecordBatch`es.

- **Requires** a user-configured S3 staging bucket (connection option `athena.output_location`)
- **Requires** IAM permission to write to and read from the staging bucket
- S3 destination **must be empty** before each query; the driver generates a unique path per query using the `QueryExecutionId`
- Results are written in parallel — **global ordering is not preserved**
- Maximum 100 partitions per `UNLOAD` operation
- Orphaned data is not cleaned up on failure automatically; the driver should attempt best-effort cleanup

**Caveats:** Only works for `SELECT` queries. The driver wraps a statement in `UNLOAD` only when its first keyword after comments and parentheses is `SELECT`, or `WITH` followed by a `SELECT` (`is_select_query`); every other statement is read through Method A.

#### Method C: `GetQueryResultStream` (Athena DuckDB, the `auto` default)

On Athena DuckDB a finished query's result is one Arrow IPC stream, served by `GetQueryResultStream`. It uses the Athena client's endpoint, credentials and retry settings.

- Available for managed query results only; needs `athena:GetQueryResultStream`. Engine version 3 is never asked.
- No fallback: a refused stream fails the statement.
- Types and `ATHENA:` field metadata are forwarded as the engine serves them; the driver decodes nothing.

**Caveats:** On Athena DuckDB the `GetQueryResults` path (Method A) maps every column to `Utf8`.

### Recommended Strategy

`athena.statement.execution_mode` selects the fetcher. The default `auto` picks by engine and by where the finished query's results live: `GetQueryExecution` reports an output location for a customer-managed bucket and none for managed query results.

| Engine and result storage | `auto` |
|---|---|
| Athena engine version 3 | Method A |
| Athena DuckDB, managed query results | Method C |
| Athena DuckDB, customer-managed bucket | Method A |

`GetQueryResultStream` is rejected on engine version 3. `unload_parquet` wraps `SELECT` statements in UNLOAD (Method B) and reads every other statement through Method A. `execute_update` reports no row count. `athena.statement.last_execution_mode` reports the fetcher the last statement selected.

---

## 3. Bulk Ingestion

Athena does not have a `COPY INTO` command. Bulk ingestion options are:

### Recommended Approach: Arrow → Parquet → S3 → Staging External Table → CTAS or INSERT INTO

All ingest modes upload data to `staging_location` first, then use CTAS (for Create) or `INSERT INTO` (for Append). Both paths require `athena.ingest.staging_location` to be set.

**Create / Replace mode:**
1. Serialize Arrow `RecordBatch`es to Parquet (SNAPPY compressed) and upload to `staging_location/<staging_uuid>/`.
2. Create a temporary external table pointing to the staging path (Hive DDL, backtick-quoted):
   ```sql
   CREATE EXTERNAL TABLE `staging_<uuid>` (col1 type1, ...)
   STORED AS PARQUET LOCATION 's3://<staging-bucket>/<staging_uuid>/'
   ```
3. CTAS to create the final **managed** table at `athena.ingest.location` (Trino DML, double-quoted):
   ```sql
   CREATE TABLE "target_table"
   WITH (format = 'PARQUET', write_compression = 'SNAPPY',
         external_location = 's3://<ingest-bucket>/<run_uuid>/')
   AS SELECT * FROM "staging_<uuid>"
   ```
4. Drop the staging table (Hive DDL) and delete the staging Parquet file from S3.

Using CTAS (rather than `CREATE EXTERNAL TABLE`) is critical: only managed tables support subsequent `INSERT INTO` operations. `INSERT INTO` on `EXTERNAL` tables returns `MALFORMED_QUERY: Queries of this type are not supported`.

**Append mode:**
1. Upload Parquet to `staging_location/<staging_uuid>/`.
2. Create staging external table (same as above).
3. Insert into the target (Trino DML, double-quoted):
   ```sql
   INSERT INTO "target_table" SELECT * FROM "staging_<uuid>"
   ```
4. Drop staging table and delete staging Parquet.

**Note on identifier quoting:** CTAS and `INSERT INTO` are Trino DML and require double-quoted identifiers. `CREATE EXTERNAL TABLE` and `DROP TABLE` are Hive DDL and require backtick-quoted identifiers. See §5 (SQL Identifier Quoting) for details.

### Format Choice

Parquet is preferred over CSV for bulk ingestion because:
- Preserves native types (no string conversion needed)
- More efficient storage and network transfer
- Directly supported by Athena via `STORED AS PARQUET`
- Arrow → Parquet is lossless in Rust via the `arrow`/`parquet` crates

### Limitations

- `staging_uri` is **required** for bulk ingestion
- `INSERT INTO` does not support bucketed tables or federated query targets
- Maximum 100 partitions per `INSERT INTO` operation [source: Athena INSERT INTO docs]
- Each `INSERT INTO` creates new files; frequent small inserts degrade downstream query performance — users should batch large Arrow tables before ingesting

---

## 4. Authentication

Authentication is delegated entirely to the AWS SDK's standard **credential provider chain** via `aws-config`. This covers all standard AWS authentication methods without custom implementation:

| Method | Description |
|---|---|
| Environment variables | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` |
| Shared credentials file | `~/.aws/credentials` |
| AWS config file | `~/.aws/config` (named profiles) |
| IAM Instance / Task role | EC2 instance metadata or ECS task role |
| IAM Role for Service Accounts (IRSA) | EKS with web identity token |
| AWS SSO / IAM Identity Center | Via `aws sso login` |
| AssumeRole / cross-account | Via profile configuration |

ADBC connection options expose:
- `athena.region` — AWS region (also reads `AWS_DEFAULT_REGION`)
- `athena.auth_type` — credential resolution mode: `"iam"` (default, uses the standard provider chain), `"access_key"` (explicit static credentials), or `"profile"` (named shared-config profile)
- `athena.aws.profile` — Named profile to use (required when `athena.auth_type` is `"profile"`)
- `athena.aws.access_key_id` / `athena.aws.secret_access_key` / `athena.aws.session_token` — Explicit credentials (required when `athena.auth_type` is `"access_key"`; not recommended for production)

Required IAM permissions:
- `athena:StartQueryExecution`
- `athena:GetQueryExecution`
- `athena:GetQueryResults`
- `athena:GetQueryResultStream`
- `athena:StopQueryExecution`
- `athena:GetWorkGroup` (the work group is read at connect to validate it and resolve its engine version)
- `athena:ListDataCatalogs`, `athena:ListDatabases`, `athena:ListTableMetadata`, `athena:GetTableMetadata`
- `athena:GetDataCatalog` (for catalog filters without wildcards, except `AwsDataCatalog`)
- `glue:GetCatalogs` (optional; without it, catalogs only known to Glue such as S3 Tables are not listed). Listing recursively also needs read access to federation sources such as S3 Tables buckets (`s3tables:GetTableBucket`); when a source cannot be read, the remaining Glue catalogs are not listed (with a warning)
- `glue:GetCatalog` (optional; needed to resolve catalog filters without wildcards for Glue-only catalogs)
- `s3:GetObject` on the Athena query results bucket
- `s3:PutObject`, `s3:GetObject`, `s3:DeleteObject` on staging bucket (if using UNLOAD / bulk ingestion)
- `glue:CreateTable`, `glue:DeleteTable` (if bulk ingestion uses staging external tables)

---

## 5. SQL Identifier Quoting

Athena's SQL engine is split into two parsers with **different identifier quoting rules**:

| Context | Syntax | Quote character | Examples |
|---|---|---|---|
| DDL (Hive SQL) | `CREATE TABLE`, `DROP TABLE`, `ALTER TABLE` | Backtick `` ` `` | `` CREATE EXTERNAL TABLE `my_table` `` |
| DML (Trino SQL) | `SELECT`, `INSERT INTO`, `UPDATE`, `DELETE` | Double-quote `"` (ANSI SQL) | `SELECT "col" FROM "my_table"` |

Using double-quotes in DDL or backticks in DML results in a `MALFORMED_QUERY` error from Athena.

**Practical implications for the driver:**

- All DDL queries issued by the Rust driver (inside `execute_bulk_ingest`) use backtick-quoted identifiers.
- The validation framework's `quote_one_identifier` (used for verification SELECTs and other DML) uses double-quotes.
- The validation framework's `drop_table` override (DDL) uses backticks.
- Unquoted lowercase identifiers work in both contexts for simple names, but quoting is required for reserved words or names with special characters.

---

## 6. Apache Arrow Type Mappings

### Athena → Arrow Type Mapping

Athena uses Hive-style DDL type names for `CREATE TABLE` and Trino-style names for DML. `ColumnInfo` in `GetQueryResults` returns Trino type names (e.g. `integer`, `varchar`, `timestamp with time zone`), while the `GetTableMetadata` API returns Hive/Glue type names (e.g. `int`, `string`, `varchar(10)`, `decimal(10,2)`, `array<int>`). For primitive types, `get_table_schema` maps the Hive names back to the same canonical `ATHENA:type` metadata used by the query path (see `glue_type_to_arrow` in `connection.rs`). Complex types (`array<...>`, `map<...>`, `struct<...>`) retain the raw Glue spelling (uppercased), which differs from the query path's Trino spelling (`ARRAY`, `MAP`, `ROW`); no schema tests currently exercise complex types.

| Athena Type | Arrow Type | Notes |
|---|---|---|
| `BOOLEAN` | `Boolean` | |
| `TINYINT` | `Int8` | |
| `SMALLINT` | `Int16` | |
| `INT` / `INTEGER` | `Int32` | |
| `BIGINT` | `Int64` | |
| `FLOAT` / `REAL` | `Float32` | IEEE 754 32-bit |
| `DOUBLE` | `Float64` | IEEE 754 64-bit |
| `DECIMAL(p, s)` | `Decimal128(p, s)` | Max precision 38 |
| `CHAR(n)` | `Utf8` | Arrow has no fixed-length string type |
| `VARCHAR(n)` / `STRING` | `Utf8` | |
| `BINARY` / `VARBINARY` | `Binary` | |
| `DATE` | `Date32` | Days since Unix epoch |
| `TIME` | `Time32(Millisecond)` | Athena TIME has millisecond precision |
| `TIME WITH TIME ZONE` | `Time32(Millisecond)` | TZ info discarded; Arrow Time32 has no TZ |
| `TIMESTAMP` | `Timestamp(Millisecond, None)` | Athena TIMESTAMP is millisecond precision |
| `TIMESTAMP WITH TIME ZONE` | `Timestamp(Millisecond, Some("UTC"))` | Stored in UTC |
| `INTERVAL YEAR TO MONTH` | `Utf8` | No Arrow interval type with year/month semantics; serialize as ISO 8601 string (e.g. `"P1Y2M"`) |
| `INTERVAL DAY TO SECOND` | `Duration(Millisecond)` | |
| `ARRAY<T>` | `List<T>` | Recursively mapped |
| `MAP<K, V>` | `Map<K, V>` | |
| `STRUCT<f: T, ...>` | `Struct` | Named fields, recursively mapped |
| `JSON` | `Utf8` | No native Arrow JSON type |
| `UUID` | `Utf8` | Prefer `Utf8` for compatibility; `FixedSizeBinary(16)` is an alternative |
| `IPADDRESS` | `Utf8` | |
| `HyperLogLog` / `TDigest` / etc. | `Binary` | Opaque internal types |

**Notes on timestamp handling:**
- Athena `TIMESTAMP` has **millisecond precision** (confirmed for both standard and Iceberg tables; Iceberg natively supports microseconds but Athena truncates to ms) [source: Athena Iceberg docs]
- `TIMESTAMP WITH TIME ZONE` is stored in UTC; the UTC timezone should be attached to the Arrow field metadata
- When using the UNLOAD/Parquet path, the `parquet` crate writes timestamps as `INT64` with `TIMESTAMP(MILLIS, isAdjustedToUTC)` logical type

### Complex Types in Method A (GetQueryResults)

A significant caveat: when using Method A, **complex types (`ARRAY`, `MAP`, `STRUCT`) are returned as serialized JSON strings** in the `VarCharValue` field. The driver must parse these JSON strings and construct the corresponding nested Arrow arrays. This is the same approach used by PyAthena's default cursor. The UNLOAD/Parquet path (Method B) returns properly typed Parquet data and avoids this issue.

### Parquet ↔ Athena Type Mapping (UNLOAD / Bulk Ingestion Path)

When reading UNLOAD Parquet output or writing Parquet for bulk ingestion:

| Athena Type | Parquet Physical / Logical Type |
|---|---|
| `BOOLEAN` | `BOOLEAN` |
| `TINYINT` | `INT32` with `INT(8, true)` annotation |
| `SMALLINT` | `INT32` with `INT(16, true)` annotation |
| `INT` / `INTEGER` | `INT32` with `INT(32, true)` annotation |
| `BIGINT` | `INT64` |
| `FLOAT` | `FLOAT` |
| `DOUBLE` | `DOUBLE` |
| `DECIMAL(p,s)` | `INT32`/`INT64`/`FIXED_LEN_BYTE_ARRAY` with `DECIMAL(p,s)` |
| `STRING` / `VARCHAR` / `CHAR` | `BYTE_ARRAY` with `STRING` logical type |
| `BINARY` | `BYTE_ARRAY` |
| `DATE` | `INT32` with `DATE` |
| `TIMESTAMP` | `INT64` with `TIMESTAMP(MILLIS, false)` |
| `TIMESTAMP WITH TIME ZONE` | `INT64` with `TIMESTAMP(MILLIS, true)` |
| `ARRAY` | Parquet `LIST` group |
| `MAP` | Parquet `MAP` group |
| `STRUCT` | Parquet `GROUP` |

The `arrow`/`parquet` Rust crates handle most of this mapping automatically. Custom schema hints may be needed for `DECIMAL` (precision/scale must be preserved) and timestamp UTC adjustment.

---

## 6. Other ADBC Features

### Transactions

Athena has **no traditional transaction support** for standard (non-Iceberg) tables. For Iceberg tables, ACID operations (`INSERT`, `UPDATE`, `DELETE`) are supported, but there is no multi-statement `BEGIN`/`COMMIT` API exposed to clients.

The driver will return `ADBC_STATUS_NOT_IMPLEMENTED` for `AdbcConnectionSetAutoCommit(false)`. The driver operates in autocommit mode only.

### Catalog Metadata (GetObjects)

Athena supports a three-level hierarchy: **catalog → database → table**, which maps directly to ADBC's catalog → schema → table.

| ADBC Operation | Athena API |
|---|---|
| List catalogs | `ListDataCatalogs` (Athena) and `GetCatalogs` (Glue) |
| List schemas (databases) | `ListDatabases(CatalogName)` |
| List tables | `ListTableMetadata(CatalogName, DatabaseName)` |
| Table column schema | `GetTableMetadata(CatalogName, DatabaseName, TableName)` |

Table listing follows the Athena JDBC driver: a table name filter without
wildcards is resolved with a single `GetTableMetadata` call (a missing table
yields no rows); otherwise `ListTableMetadata` is called with the filter as its
`Expression` and the results are also filtered client-side. Athena passes
`Expression` to the catalog: Glue seems to expand `*` to `.*` and treat the rest as a
regular expression, while federated catalogs match it as a plain Java regular
expression. `%` is therefore sent as `.{0,}`, which both read as "any
sequence"; filters containing a literal `*`, or whose expression would exceed
Athena's 256-character limit, are not pushed down (the latter with a warning). Both calls pass the
connection's workgroup. A database that returns `MetadataException` is skipped
with a warning rather than failing the whole call.

Catalogs are listed the same way as in the Athena JDBC driver: Athena's
`ListDataCatalogs` returns catalogs registered in Athena, such as federated
query catalogs, and Glue's `GetCatalogs` (recursive) returns catalogs only Glue
knows about, such as S3 Tables catalogs. Glue catalog IDs have the form
`<account>:<name>`; the account prefix is removed to get the name Athena
accepts as `CatalogName`. The Athena catalogs come first. The two APIs can
return different catalogs with the same name; a catalog from
`ListDataCatalogs` then shadows the Glue catalog, and only the Athena one is
listed. A catalog filter without wildcards is looked up by name instead of
listing: Athena's `GetDataCatalog` first, then Glue's `GetCatalog` (which
accepts the name without the account prefix). Both lookups ignore case, and
the driver returns the name from the response (`DataCatalog.Name`, or the
`CatalogId` without the account prefix), so the catalog is named as it is
registered rather than as it was written in the filter. `GetDataCatalog` reports
`AwsDataCatalog` as not found even though `ListDataCatalogs` returns it, so the
default catalog is returned without a lookup. Catalog filters are matched
case-sensitively, like the Athena JDBC driver, except for `AwsDataCatalog`:
its case differs between APIs, so a filter matches it ignoring case, and it is
always returned as `AwsDataCatalog`. A missing catalog surfaces from
`GetDataCatalog` as an `InvalidRequestException` whose message says it "was not
found", and from `GetCatalog` as `EntityNotFoundException`. When either
lookup is not allowed, the driver logs a warning and falls back to listing, so
the lookup never needs more permissions than listing. Athena then returns
`AccessDeniedException` (an error code the SDK does not model for this
operation) whether or not the catalog exists, and Glue returns
`AccessDeniedException`. The fallback lists the Athena catalogs and returns the
catalog if it is there; otherwise it lists the Glue catalogs. Glue's
`GetCatalogs` is called recursively, which reaches into federation sources such
as S3 Tables buckets. When the caller cannot read one, or it no longer exists,
Glue returns `AccessDeniedException` or `EntityNotFoundException` (with a
message starting "From federation source"), on any page. As in the Athena JDBC
driver, the driver then logs a warning and keeps the Glue catalogs listed so
far. This is a known limitation: a failed page has no `NextToken` to continue
from, so the Glue catalogs after it are not listed. Any other error from either
listing fails the call. Databases are then listed per catalog with Athena's
`ListDatabases`. All Athena catalog calls pass the connection's workgroup.

The default catalog is `AwsDataCatalog` (backed by AWS Glue). Additional catalogs appear when federated query connectors (e.g., for RDS, DynamoDB, etc.) are registered.

Multiple catalogs can be specified at runtime via the `athena.catalog` connection option or by using three-part names (`catalog.database.table`) in SQL.

### Table Schema (GetTableSchema)

`get_table_schema` calls `GetTableMetadata(CatalogName, DatabaseName, TableName)`
and maps each column's Hive/Glue type name to an Arrow `DataType` via
`glue_type_to_arrow`. The `catalog`/`db_schema` arguments default to the
connection's current catalog and schema when omitted. A missing catalog,
database, or table surfaces as `InvalidRequestException`/`MetadataException`,
which is mapped to `NOT_FOUND`.

### Table Types (GetTableTypes)

`get_table_types` returns `TABLE` and `VIEW`, matching the Athena JDBC driver.
`GetObjects` reports Glue tables of type `VIRTUAL_VIEW` as `VIEW` and all other
tables as `TABLE`. A table type filter may only contain these two values; any
other value is rejected with `INVALID_ARGUMENT`.

### Result Set Schema Without Execution

Athena does not expose `DESCRIBE OUTPUT` or `EXPLAIN` returning column types without execution. The driver approximates this by executing:

```sql
SELECT * FROM (<user_query>) AS _adbc_schema_only LIMIT 0
```

This returns an empty result set with full column metadata. Used for `AdbcStatementExecuteSchema`.

`execute_schema` runs a query (quotas and billing apply) and reads the schema through the fetcher the execution mode selects. It never uses result reuse.

Handling by statement type (`schema_only_statement` in `sql_text.rs`, keyed on the first keyword after comments and parentheses):
- `SELECT`, `WITH`, `VALUES`, `TABLE`, `USING`: wrapped as above
- update-count statements (`INSERT`, `CREATE TABLE AS`, `ALTER TABLE`, `DROP`, ...): empty schema, no query run
- `SHOW`, `EXPLAIN`, `DESCRIBE`, `DESC`: not supported; they cannot be nested in `FROM`, and engine v3 returns incorrect metadata for them
- `EXECUTE`, `EXPLAIN ANALYZE`: not supported; they would run the underlying statement
- any other leading keyword: not supported
- empty, comment-only or keyword-less text: `INVALID_ARGUMENT`

Not-supported cases are reported as `NOT_IMPLEMENTED` with SQLSTATE `0A000`, since ADBC has no separate not-supported status.

Known differences from `execute()`:
- in `unload_parquet` mode, nested types (`ARRAY`, `MAP`, `ROW`) are `Utf8`, because `ColumnInfo` carries only the type name; the Parquet path yields `List`/`Map`/`Struct`
- Athena reports table-backed `FLOAT` columns as `real` under `LIMIT 0`; the driver folds it back to `FLOAT`
- in `unload_parquet` mode, `TIME` and `TIMESTAMP WITH TIME ZONE` queries succeed in `execute_schema` but fail in `execute()`, because UNLOAD rejects those types
- `INSERT` reports a `rows` BIGINT column through `execute()`; `execute_schema` returns an empty schema

Bound parameters are not sent on either path; a `?` placeholder fails in Athena (`INVALID_PARAMETER_USAGE`). Statement routing and the `real` fold are verified against Athena engine v3.

### Prepared Statements

Athena supports prepared statements via `PREPARE` / `EXECUTE` [source: Athena prepared statements docs]:
- Supported for `SELECT`, `INSERT INTO`, `CTAS`, and `UNLOAD`
- Parameters are positional (`?`) and **may only appear in `WHERE` clauses**
- Prepared statements are scoped to a **workgroup** and must have unique names within it
- No named parameters

The driver implements `AdbcStatementPrepare` using `PREPARE <name> FROM <sql>` and parameterized execution via `EXECUTE <name> USING <v1>, <v2>, ...`.

### Multiple Catalogs and Schemas

Yes. Multiple catalogs are supported and can be switched at runtime:
- Default catalog set via `athena.catalog` connection option (default: `AwsDataCatalog`); also settable per-connection via the standard `CurrentCatalog` option
- Default database/schema set via `athena.schema` connection option (default: `default`); also settable per-connection via the standard `CurrentSchema` option
- Both are applied to every query via `StartQueryExecution.QueryExecutionContext`

### Temporary Tables

Athena does **not** support temporary tables. There is no `CREATE TEMPORARY TABLE` syntax. The driver will not implement temporary table creation as a first-class feature. Staging tables created during bulk ingestion use randomly generated names and are dropped immediately after use.

### Workgroups

Athena Workgroups control query execution settings (results S3 location, data usage controls, etc.). The driver exposes `athena.work_group` (default: `primary`).

### Partitioned Execution: Dumping to/Loading from S3

`Statement::execute_partitions` and `Connection::read_partition` allow callers to distribute result reading across workers without streaming all data through a single connection.

#### Execution modes and partition counts

| Execution mode | Partition count | File type |
|---|---|---|
| `GetQueryResults` and `auto` | 1 | CSV (none for managed query results) |
| `GetQueryResultStream` | none | |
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

---

## 7. Implementation Plan

### Phase 1: Core Infrastructure

1. Set up Rust crate with dependencies: `aws-sdk-athena`, `aws-sdk-s3`, `aws-config`, `arrow`, `parquet`, `tokio`
2. Implement `AthenaDriver` (ADBC Database): connection configuration parsing, credential chain setup
3. Implement `AthenaConnection`: `StartQueryExecution` + async polling loop, `StopQueryExecution` for cancellation
4. Implement `AthenaStatement` (Method A): execute any SQL, paginate `GetQueryResults`, convert string rows → Arrow `RecordBatch`
5. Return `UpdateCount` for non-SELECT statements

### Phase 2: Type Conversion

6. Implement full Athena `ColumnInfo` → Arrow `Field` type mapping
7. Implement string-value → Arrow typed-value conversion for all scalar types
8. Implement JSON-string → nested Arrow array conversion for `ARRAY`, `MAP`, `STRUCT` types (Method A caveat)

### Phase 3: UNLOAD / Parquet Path

9. Implement Method B: wrap SELECT in UNLOAD, download Parquet from S3, read with `parquet` crate → Arrow `RecordBatch`
10. Implement automatic Method A/B selection based on `staging_uri` and query type
11. Implement S3 staging path generation (per-`QueryExecutionId`) and cleanup

### Phase 4: Bulk Ingestion

12. Implement Arrow → Parquet serialization via `parquet` crate
13. Implement S3 multipart upload via `aws-sdk-s3`
14. Implement staging external table creation, `INSERT INTO`, and table/S3 cleanup
15. Implement CTAS-based new-table creation for `ADBC_INGEST_OPTION_MODE = create`

### Phase 5: Catalog Metadata

16. Implement `AdbcConnectionGetObjects` using `ListDataCatalogs`, `ListDatabases`, `ListTableMetadata`, `GetTableMetadata`
17. Implement `AdbcConnectionGetTableSchema` via `GetTableMetadata`
18. Implement `AdbcConnectionGetTableTypes` (returns `TABLE`, `VIEW`)

### Phase 6: Prepared Statements and Schema Inference

19. Implement `AdbcStatementPrepare` using `PREPARE` / `EXECUTE`
20. Implement `AdbcStatementExecuteSchema` using `LIMIT 0` probe query
21. Implement `AdbcConnectionGetInfo`

### Phase 7: Testing and Polish

22. Integration tests against real Athena (requires AWS credentials, S3 bucket, Glue catalog)
23. Unit tests for type conversion with mocked SDK responses
24. ADBC compliance tests using `adbc-validation`
25. Documentation and examples

---

## 8. Key Risks and Mitigations

| Risk | Mitigation |
|---|---|
| Complex types (`ARRAY`, `MAP`, `STRUCT`) returned as JSON strings by `GetQueryResults` | Parse JSON strings to nested Arrow arrays in Method A; document behavior; users can enable UNLOAD mode for correct typing |
| UNLOAD S3 destination must be empty per query | Generate unique paths per query using `QueryExecutionId`; clean up after each query |
| No transaction support | Document; return `ADBC_STATUS_NOT_IMPLEMENTED` for `SetAutoCommit(false)` |
| Athena query latency (seconds to minutes) | Implement cancellation via `StopQueryExecution`; expose `QueryExecutionId` in statement metadata |
| `INSERT INTO` performance degrades with many small files | Only support batch Arrow ingestion via Parquet; document recommendation to batch large payloads |
| Prepared statement parameters limited to `WHERE` clause | Document limitation clearly; surface as error with helpful message for unsupported placements |
| S3 staging bucket cleanup failures leaving orphaned data | Log warnings; provide a connection-level cleanup utility method |

---

## 9. Connection Options Reference

| Option | Type | Default | Description |
|---|---|---|---|
| `athena.region` | string | `$AWS_DEFAULT_REGION` | AWS region |
| `athena.auth_type` | string | `iam` | Credential mode: `iam`, `access_key`, or `profile` |
| `athena.aws.profile` | string | `default` | AWS credentials profile (used when `athena.auth_type` is `profile`) |
| `athena.aws.access_key_id` | string | — | Explicit AWS access key ID (used when `athena.auth_type` is `access_key`) |
| `athena.aws.secret_access_key` | string | — | Explicit AWS secret access key (used when `athena.auth_type` is `access_key`) |
| `athena.aws.session_token` | string | — | Explicit session token |
| `athena.work_group` | string | `primary` | Athena workgroup |
| `athena.catalog` | string | `AwsDataCatalog` | Default data catalog (query execution context) |
| `athena.schema` | string | `default` | Default database/schema (query execution context) |
| `athena.output_location` | string | — | S3 URI for query results (e.g. `s3://bucket/prefix/`) |
| `athena.ingest.location` | string | — | Target table S3 location for bulk ingestion |
| `athena.ingest.staging_location` | string | — | Staging S3 URI for bulk ingestion |
| `athena.statement.execution_mode` | string | `auto` | `auto`, `GetQueryResults`, `GetQueryResultStream` or `unload_parquet`: controls result retrieval method |

---


## Appendix: `GetQueryResultsStream` — Future Performance Investigation

`GetQueryResultsStream` is a **private Athena streaming endpoint** used internally by AWS's own JDBC v3 and ODBC v2 drivers. It is not part of the standard AWS SDK (confirmed absent from the Java v2 `service-2.json` service model and from the Go and Rust SDKs), but it is a real AWS service as evidenced by its presence as a documented IAM action:

> *"Grants permission to get the query results stream."*
> — [AWS IAM Actions Reference for Amazon Athena](https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazonathena.html)

### How It Works (from JDBC v3 driver documentation)

The JDBC v3 driver exposes a `ResultFetcher` connection parameter with four modes:

| Mode | Behavior |
|---|---|
| `auto` (default) | Downloads the result CSV directly from S3; falls back to `GetQueryResultsStream` when S3 isn't accessible (e.g. `CSE_KMS` encryption) |
| `S3` | Reads S3 result file directly |
| `GetQueryResults` | Standard public API; hard-limited to 1,000 rows per page |
| `GetQueryResultsStream` | Private streaming endpoint; supports up to 1,000,000 rows per fetch |

The streaming service runs on **port 444** (separate from the standard AWS HTTPS port 443). The JDBC driver inserts this port automatically; it must be open for outbound traffic. The IAM principal also requires the `athena:GetQueryResultsStream` action explicitly.

Source: [Athena JDBC v3 Advanced Connection Parameters](https://docs.aws.amazon.com/athena/latest/ug/jdbc-v3-driver-advanced-connection-parameters.html)

### Why It Was Not Chosen for the Initial Implementation

1. **Not exposed by any AWS SDK.** There is no public Rust, Go, Python, or Java SDK operation for this endpoint. Calling it would require constructing raw signed HTTP requests against the undocumented endpoint URL.
2. **Wire format is undocumented.** AWS has not published the binary format returned by the streaming endpoint. Implementing a decoder would require reverse-engineering the closed-source JDBC/ODBC driver.
3. **Extra operational requirements.** Port 444 must be open for outbound traffic, which is an additional firewall/network configuration burden for users.

### Why It Is Worth Investigating

- **No S3 staging bucket required** — unlike UNLOAD, the streaming endpoint works out of the box with zero extra configuration, making it a potential default high-performance mode.
- **Higher throughput than `GetQueryResults`** — fetching up to 1,000,000 rows per request vs. the 1,000-row hard cap of the public API eliminates most of the pagination overhead for large result sets.
- **Widely deployed** — every user of the official Athena JDBC or ODBC driver is already relying on this endpoint, so it is stable infrastructure.

### Suggested Investigation Path

1. Capture the raw HTTP traffic from the JDBC v3 driver using a TLS-intercepting proxy (e.g. mitmproxy with the JVM truststore configured to trust the proxy cert) to observe the endpoint URL, request/response headers, and binary payload format.
2. Determine whether the response format is Arrow IPC stream, a Trino/Presto native protocol frame, or a proprietary encoding.
3. If the format is Arrow IPC or another easily parseable format, implement a `GetQueryResultsStream` result fetcher in the driver as an optional `result_mode = stream` that requires only the `athena:GetQueryResultsStream` IAM permission and port 444 access.
4. If the format is proprietary, evaluate whether the decoding complexity is justified by the performance gain over UNLOAD.

---

## References

- [Amazon Athena — What is Athena?](https://docs.aws.amazon.com/athena/latest/ug/what-is.html)
- [Athena UNLOAD](https://docs.aws.amazon.com/athena/latest/ug/unload.html)
- [Athena Data Types](https://docs.aws.amazon.com/athena/latest/ug/data-types.html)
- [Athena INSERT INTO](https://docs.aws.amazon.com/athena/latest/ug/insert-into.html)
- [Athena GetQueryResults API](https://docs.aws.amazon.com/athena/latest/APIReference/API_GetQueryResults.html)
- [Athena Prepared Statements](https://docs.aws.amazon.com/athena/latest/ug/querying-with-prepared-statements.html)
- [Athena Iceberg / Transaction Support](https://docs.aws.amazon.com/athena/latest/ug/querying-iceberg.html)
- [aws-sdk-athena Rust crate](https://docs.rs/aws-sdk-athena/latest/aws_sdk_athena/)
- [PyAthena Python reference implementation](https://github.com/laughingman7743/PyAthena)
- [ADBC Specification](https://arrow.apache.org/adbc/current/format/specification.html)
- [Apache Arrow ADBC Go driver implementations](https://github.com/apache/arrow-adbc/tree/main/go/adbc/driver)
- [Athena IAM Actions Reference](https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazonathena.html)
- [Athena JDBC v3 Advanced Connection Parameters](https://docs.aws.amazon.com/athena/latest/ug/jdbc-v3-driver-advanced-connection-parameters.html)
