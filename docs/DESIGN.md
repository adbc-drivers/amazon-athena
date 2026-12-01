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
| `column_types/` | `TypeName`, the column type name parser; `glue_type_to_arrow`, the Glue column type mapping behind `get_table_schema` |
| `batch_reader.rs` | `AthenaBatchReader`, the `GetQueryResults` text reader, the `CellDecoder` appenders it is given (`PrimitiveAppender<T>` and the boolean, string, binary and decimal ones), and `SingleBatchReader` |
| `get_objects.rs` | `AthenaGetObjects` — implements `driverbase::GetObjectsImpl` |
| `auth/` | Auth type registry, `AuthOptions` (the auth option values), one module per auth type, and the stages they chain; see [auth.md](auth.md) |
| `engine/mod.rs` | `EngineProfile`, one static per recognized engine, resolved at connect and kept on `AthenaState` |
| `engine/dialect.rs` | `SqlDialect`, an engine's SQL quoting and schema-only query; `TrinoDialect`, `DuckDbDialect` |
| `engine/routing.rs` | `ResultRouting`, the result fetchers an engine accepts and the one `auto` selects on it; `TrinoRouting`, `DuckDbRouting` |
| `engine/decoding/` | `ResultDecoding` and the shared scalar decoders (`mod.rs`); `TrinoDecoding` (`trino_decoding.rs`) and `DuckDbDecoding` (`duckdb_decoding.rs`), each engine's `ColumnInfo` to Arrow type and cell decoder mapping for `GetQueryResults` text, keyed by result storage |
| `error.rs` | `ErrorHelper` marker type used as the driverbase error helper |
| `backoff.rs` | `Backoff` — shared exponential-backoff-with-jitter utility used by all retry/timeout loops |
| `results/mod.rs` | `ResultFetcher`: the two ways to read a finished query's results (`GetQueryResults`, `GetQueryResultStream`), their selection from the execution mode, the engine and the query's result storage |
| `results/stream/mod.rs` | `ResultStreamClient`, the `GetQueryResultStream` call, with the endpoint resolution it needs, built at connect; `open_result_stream`, the entry point the fetcher calls. Everything the public SDK lacks for the stream lives here |
| `results/stream/ipc_reader.rs` | `IpcReader`, the Arrow IPC stream reader that forwards the schema and batches as served, over `StreamBody`, the blocking `Read` adapter on the response body |
| `results/wkb_from_wkt.rs` | `wkb_from_wkt`, the well-known text to well-known binary decoder for DuckDB `GEOMETRY` cells in a customer-managed bucket |
| `sql/lexer.rs` | SQL lexer: `tokens` iterates a statement's tokens under the engine's `LexingRules` |
| `sql/tokenizer.rs` | `tokenize`: a statement's placeholder count, leading keyword and unterminated tokens |
| `sql/text.rs` | `placeholder_count` and `schema_only_statement` (the `LIMIT 0` wrapper behind `execute_schema`) |
| `sql/execution_parameters.rs` | `render_rows`: the SQL literals sent as `StartQueryExecution.ExecutionParameters` |

All modules are private (`mod`, not `pub mod`). Only `AthenaDriver` is `pub`;
everything else is `pub(crate)` at most.

### Object lifecycle

```
AthenaDriver::new_database_with_opts()
  → AthenaDatabase  (stores AWS credential options; no live connections yet)

AthenaDatabase::new_connection_with_opts()
  → builds AWS config, creates the Athena and Glue SDK clients, tokio Runtime
  → wraps in AthenaState { rt: Arc<Runtime>, client, glue_client, connection_configuration, engine, result_stream }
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
connection that produced it. The one exception is the reader `execute` returns
for bound parameters: it starts the later rows' queries itself, so it holds a
clone of the connection state, runtime included, and may outlive the connection.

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

`ConnectionConfiguration::try_set_option(key: &str, value: &OptionValue) -> Result<bool>`
and `try_get_option(key: &str) -> Option<Result<String>>` in `state.rs` centralise
handling for the options shared by database, connection and statement; each
`Optionable` impl delegates to them first.

### Implemented options

| Option | Levels | Notes |
|---|---|---|
| `athena.statement.output_location` | database, connection, statement | Must start with `s3://` |
| `athena.aws.region` | database only | AWS region |
| `athena.auth.type` | database only | `"iam"` (default), `"access_key"`, `"profile"`, `"jwt_role"`, `"jwt_identity_center"` or `"sagemaker_iam"`; case-insensitive |
| `athena.auth.profile.profile_name` | database only | Named profile (required for `"profile"`) |
| `athena.auth.access_key.access_key_id` | database only | Access key (required for `"access_key"`) |
| `athena.auth.access_key.secret_access_key` | database only | Secret key (required for `"access_key"`) |
| `athena.auth.access_key.session_token` | database only | Session token (optional, `"access_key"`) |
| `athena.auth.jwt_role.web_identity_token` | database only | JWT exchanged for role credentials (required for `"jwt_role"`; not returned by `get_option`) |
| `athena.auth.jwt_role.role_arn` | database only | Role to assume (required for `"jwt_role"`) |
| `athena.auth.jwt_role.role_session_name` | database only | Role session name (required for `"jwt_role"`) |
| `athena.auth.jwt_role.role_session_duration_seconds` | database only | Role session duration in seconds (optional, `"jwt_role"`; STS checks the range) |
| `athena.auth.jwt_identity_center.web_identity_token` | database only | JWT exchanged through IAM Identity Center (required for `"jwt_identity_center"`; not returned by `get_option`) |
| `athena.auth.jwt_identity_center.application_role_arn` | database only | Role assumed with the JWT, which signs the Identity Center calls (required for `"jwt_identity_center"`) |
| `athena.auth.jwt_identity_center.role_session_name` | database only | Session name for both roles (required for `"jwt_identity_center"`) |
| `athena.auth.jwt_identity_center.idc_application_arn` | database only | IAM Identity Center application (required for `"jwt_identity_center"`) |
| `athena.auth.jwt_identity_center.access_role_arn` | database only | Role assumed with the identity context (required for `"jwt_identity_center"`) |
| `athena.auth.jwt_identity_center.idc_region` | database only | Region of the SSO-OIDC calls (optional, `"jwt_identity_center"`; default: the connection's region) |
| `athena.auth.sagemaker_iam.domain_id` | database only | DataZone domain ID (required for `"sagemaker_iam"`) |
| `athena.auth.sagemaker_iam.project_id` | database only | DataZone project ID (required for `"sagemaker_iam"`) |
| `athena.auth.sagemaker_iam.domain_region` | database only | Domain region (optional, `"sagemaker_iam"`); defaults to the Athena region |
| `athena.auth.sagemaker_iam.endpoint` | database only | DataZone endpoint, an `https` URL (optional, `"sagemaker_iam"`) |
| `athena.auth.sagemaker_iam.type` | database only | Signing source for DataZone: `"iam"`, `"access_key"` or `"profile"` (required for `"sagemaker_iam"`; no default); case-insensitive |
| `athena.auth.sagemaker_iam.access_key.access_key_id` | database only | Access key (required for type `"access_key"`) |
| `athena.auth.sagemaker_iam.access_key.secret_access_key` | database only | Secret key (required for type `"access_key"`) |
| `athena.auth.sagemaker_iam.access_key.session_token` | database only | Session token (optional, type `"access_key"`) |
| `athena.auth.sagemaker_iam.profile.profile_name` | database only | Named profile, credentials only (required for type `"profile"`) |
| `athena.statement.result_fetcher` | database, connection, statement | `"auto"` (default), `"GetQueryResults"` or `"GetQueryResultStream"`; case-insensitive |
| `athena.work_group` | database only | Athena workgroup name; default `"primary"` |
| `uri` | database only | `athena://[region][/work_group]`; the host is the region (must look like an AWS region name, e.g. `us-east-1`), the single path segment the work group (`"primary"` when empty); no user info, port, query or fragment; `athena.aws.region` and `athena.work_group` take precedence whichever is set first |
| `athena.engine_version` | database only | `"Athena engine version 3"` or `"DuckDB"` (case-sensitive); runs queries on that engine instead of the work group's |
| `athena.catalog` | database, connection (as `CurrentCatalog`) | Glue data catalog for the query execution context; default `"AwsDataCatalog"` |
| `athena.schema` | database, connection (as `CurrentSchema`) | Glue database (schema) for the query execution context; default `"default"` |
| `athena.statement.result_reuse_by_age.enabled` | database, connection, statement | Enable query result reuse (`"true"`/`"false"`); default `"false"` |
| `athena.statement.result_reuse_by_age.max_age_in_minutes` | database, connection, statement | Max age in minutes of a cached result to reuse; valid range 1–10080; default unset (AWS uses 60) |
| `athena.statement.last_result_fetcher` | statement (read only) | The fetcher the last statement used: `GetQueryResults` or `GetQueryResultStream` |

### Validation tests (`rust/validation/`)

Python-based, using `adbc_drivers_validation`. Run with
`pixi run validate --vendor-version <target>`; the targets, which tests each
runs and the AWS resources CI needs are in §10 (Validation Tests). Key files:

- `tests/conftest.py` — pytest fixtures and collection hooks, including the per-target test selection
- `tests/athena.py` — `Target` (the work group setups), `AthenaQuirks` (driver-specific overrides, S3 locations)
- `tests/test_aws_config.py` — authentication / credential tests
- `tests/test_athena.py` — Athena-specific option tests (output_location, result_fetcher, work group, result reuse)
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
- Native Apache Arrow support via the `arrow` crates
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

There are two result retrieval strategies.

#### Method A: `GetQueryResults` API (default on engine version 3, and on the DuckDB engine for results in a customer-managed bucket)

[API Reference](https://docs.aws.amazon.com/athena/latest/APIReference/API_GetQueryResults.html)

Results are stored as a CSV file in S3 and then paged back through the `GetQueryResults` API. The API returns rows where **all values are encoded as strings** (`VarCharValue`). The driver must convert these strings into the appropriate Arrow types. This is the default path.

- Maximum 1000 rows per API call; pagination required for larger result sets
- Does **not** require any user-managed S3 staging bucket
- Schema is available via `ResultSetMetadata` → `ColumnInfo` (includes type name, precision, scale, nullable)

**Caveats:** String-to-Arrow conversion is required for every value, which is CPU-intensive for large result sets. However, this is the simplest approach and requires no additional configuration.

Each column is decoded by the engine's `ResultDecoding` (`engine/decoding/`), selected with `state.engine.result_decoding(storage)`. It reads the `ColumnInfo` type name through `TypeName` (`column_types/`), maps its base to an Arrow type, writes the field metadata the stream fetcher writes (`ATHENA:type` with the bare type name, `ATHENA:type_details` with the full spelling, and `ATHENA:type_precision` and `ATHENA:type_scale` for decimals) and supplies the cell decoder. A name with text after its parameters, such as the `[]` list suffix, decodes as a string. The reader never names an engine.

Engine version 3 keeps the Trino mapping above with the canonical names `VARBINARY` and `FLOAT`. DuckDB writes the service's spelling in `ATHENA:type_details` (`DECIMAL(18,3)`, `INTEGER[]`) and the bare name in `ATHENA:type` (`DECIMAL`, `ARRAY`), as the stream does, and decodes:

| DuckDB type | Arrow type | Text |
|---|---|---|
| `BOOLEAN`, `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL(p,s)` | as engine version 3 | as engine version 3; `inf`, `-inf` and `nan` are floats |
| `UTINYINT`, `USMALLINT`, `UINTEGER`, `UBIGINT` | `UInt8` to `UInt64` | digits |
| `HUGEINT` | `Decimal128(38, 0)` | digits over the full `i128` range, as in DuckDB's own Arrow export |
| `DATE` | `Date32` | `YYYY-MM-DD`, wide years, ` (BC)` suffix; `infinity` is `2147483647`, `-infinity` is `-2147483647` |
| `TIME`, `TIME_NS` | `Time64(us)`, `Time64(ns)` | `HH:MM:SS[.f]`; `24:00:00` is `86400000000` microseconds, one past the Arrow range |
| `TIMESTAMP`, `TIMESTAMP WITH TIME ZONE` | `Timestamp(us)`, zoned as `UTC` | `YYYY-MM-DD HH:MM:SS[.ffffff]`, wide years, ` (BC)`, offsets such as `+00` or `+05:30` converted to UTC; `infinity` is `9223372036854775807`, `-infinity` its negative |
| `TIMESTAMP_S`, `TIMESTAMP_MS`, `TIMESTAMP_NS` | `Timestamp(s)`, `Timestamp(ms)`, `Timestamp(ns)` | the same text; the sentinels in the column's unit |
| `BLOB` | `Binary` | DuckDB escape text: printable bytes literal, others `\xHH` |
| `GEOMETRY` | `Binary` (WKB) | customer bucket: WKT; managed results: WKB in `BLOB` escape text |
| `VARCHAR`, `UUID`, `JSON`, `ENUM`, `INTERVAL`, `TIME WITH TIME ZONE`, `UHUGEINT`, lists, `STRUCT`, `MAP`, `UNION`, `TUPLE` | `Utf8` | passed through |

Only `GEOMETRY` differs by storage, so the decoding is keyed by storage. Text no decoder accepts fails the read with `INVALID_DATA`. Years beyond 262142 are rejected (the chrono limit).

#### Method C: `GetQueryResultStream` (the DuckDB engine, the `auto` default)

When using Athena with the DuckDB engine, a finished query's result is one Arrow IPC stream, served by `GetQueryResultStream`. It uses the Athena client's endpoint, credentials and retry settings.

- Available for managed query results only; needs `athena:GetQueryResultStream`. Engine version 3 is never asked.
- No fallback: a refused stream fails the statement.
- Types and `ATHENA:` field metadata are forwarded as the engine serves them; the driver decodes nothing.

### Recommended Strategy

`athena.statement.result_fetcher` selects the fetcher. The default `auto` picks by engine and by where the finished query's results live: `GetQueryExecution` reports an output location for a customer-managed bucket and none for managed query results.

| Engine and result storage | `auto` |
|---|---|
| Athena engine version 3 | Method A |
| DuckDB engine, managed query results | Method C |
| DuckDB engine, customer-managed bucket | Method A |

`GetQueryResultStream` is rejected on engine version 3. `athena.statement.last_result_fetcher` reports the fetcher the last statement selected.

`execute_update` reports a row count for update-count statements: those whose `GetQueryExecution` `SubstatementType` is in `NO_RESULTS_SUBSTATEMENT_TYPES` (`results/mod.rs`), the service's set of statements that return no result rows, which the Athena JDBC driver uses too. Method A reads `UpdateCount` from the first `GetQueryResults` page; a statement the service keeps no result for (`COPY` on a customer-managed bucket) reports no count. Method C reads the one `BIGINT` `Count` row the stream returns; a `Count` result with no rows reports no count, and one with more than one row fails with `INVALID_DATA`. Every other statement reports no count, and `execute` returns the result as served.

---

## 3. Bulk Ingestion

The ADBC ingest options return `NOT_IMPLEMENTED`. Athena has no `COPY INTO`.
Load data with `CREATE TABLE ... AS SELECT` or `INSERT INTO` through
`execute_update`; `bind` supplies `?` parameters (see Prepared Statements).

---

## 4. Authentication

`athena.auth.type` selects where credentials come from; [auth.md](auth.md) describes each
auth type and how to add one, and the user-facing options are in
[athena.md](../rust/docs/athena.md#options-affecting-aws-authentication).

Required IAM permissions:
- `athena:StartQueryExecution`
- `athena:GetQueryExecution`
- `athena:GetQueryResults`
- `athena:GetQueryResultStream`
- `athena:StopQueryExecution`
- `athena:GetWorkGroup` (the work group is read at connect to validate it and resolve its engine version)
- `athena:ListDataCatalogs`, `athena:ListDatabases`, `athena:ListTableMetadata`, `athena:GetTableMetadata`
- `athena:GetDataCatalog` (for catalog filters without wildcards, except `AwsDataCatalog`)
- `athena:GetDatabase` (optional; for database filters without wildcards, which are listed without it)
- `glue:GetCatalogs` (optional; without it, catalogs only known to Glue such as S3 Tables are not listed). Listing recursively also needs read access to federation sources such as S3 Tables buckets (`s3tables:GetTableBucket`); when a source cannot be read, the remaining Glue catalogs are not listed (with a warning)
- `glue:GetCatalog` (optional; needed to resolve catalog filters without wildcards for Glue-only catalogs)
- `datazone:ListConnections`, `datazone:GetConnection` (`"sagemaker_iam"` only; see [auth.md](auth.md#sagemaker_iam))
- S3 read and write access to the configured query result location; none when the work group stores results in managed storage

With `athena.auth.type` `jwt_role`, these permissions belong to the role in `athena.auth.jwt_role.role_arn`.

With `athena.auth.type` `jwt_identity_center`, these permissions belong to the role in `athena.auth.jwt_identity_center.access_role_arn`.

---

## 5. SQL Identifier Quoting

Athena's SQL engine is split into two parsers with **different identifier quoting rules**:

| Context | Syntax | Quote character | Examples |
|---|---|---|---|
| DDL (Hive SQL) | `CREATE TABLE`, `DROP TABLE`, `ALTER TABLE` | Backtick `` ` `` | `` CREATE EXTERNAL TABLE `my_table` `` |
| DML (Trino SQL) | `SELECT`, `INSERT INTO`, `UPDATE`, `DELETE` | Double-quote `"` (ANSI SQL) | `SELECT "col" FROM "my_table"` |

Using double-quotes in DDL or backticks in DML results in a `MALFORMED_QUERY` error from Athena.

**Practical implications for the driver:**

- The Rust driver issues no SQL of its own apart from the `LIMIT 0` wrapper behind `execute_schema`; quoting is the caller's responsibility.
- The validation framework's `quote_one_identifier` (used for verification SELECTs and other DML) uses double-quotes.
- The validation framework's `drop_table` override (DDL) uses backticks.
- Unquoted lowercase identifiers work in both contexts for simple names, but quoting is required for reserved words or names with special characters.

---

## 6. Apache Arrow Type Mappings

### Athena → Arrow Type Mapping

Athena uses Hive-style DDL type names for `CREATE TABLE` and Trino-style names for DML. `ColumnInfo` in `GetQueryResults` returns Trino type names (e.g. `integer`, `varchar`, `timestamp with time zone`), while the `GetTableMetadata` API returns Hive/Glue type names (e.g. `int`, `string`, `varchar(10)`, `decimal(10,2)`, `array<int>`). `get_table_schema` folds the Hive spelling to the engine's result type name (`int` to `integer`, `binary` to `varbinary` or DuckDB `blob`) and takes the Arrow type and the field metadata from the same result decoding the query path uses, so a column agrees between `get_table_schema` and `execute`; only cell decoders differ by result storage, and a schema uses none, so the managed-results decoding serves every table. `ATHENA:type` is the bare name (`ARRAY`, `MAP`, `STRUCT`; engine version 3 results say `ROW` for a struct) and `ATHENA:type_details` the Glue spelling upper-cased (`INT`, `DECIMAL(10,2)`, `ARRAY<INT>`).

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

### Complex Types

`GetQueryResults` returns **complex types (`ARRAY`, `MAP`, `STRUCT`) as text** in the `VarCharValue` field, in the engine's own rendering (on engine version 3 for example `[1, 2]`, `{k=1}`, `{i=1, s=x}`). The driver passes them through as `Utf8` with `ATHENA:type` set to `ARRAY`, `MAP` or `ROW`; it does not build nested Arrow arrays. On the DuckDB engine, `GetQueryResultStream` forwards the engine's Arrow types instead.

## 6. Other ADBC Features

### Transactions

Athena has **no traditional transaction support** for standard (non-Iceberg) tables. For Iceberg tables, ACID operations (`INSERT`, `UPDATE`, `DELETE`) are supported, but there is no multi-statement `BEGIN`/`COMMIT` API exposed to clients.

The driver will return `ADBC_STATUS_NOT_IMPLEMENTED` for `AdbcConnectionSetAutoCommit(false)`. The driver operates in autocommit mode only.

### Catalog Metadata (GetObjects)

Athena supports a three-level hierarchy: **catalog → database → table**, which maps directly to ADBC's catalog → schema → table.

| ADBC Operation | Athena API |
|---|---|
| List catalogs | `ListDataCatalogs` (Athena) and `GetCatalogs` (Glue) |
| List schemas (databases) | `ListDatabases(CatalogName)`, or `GetDatabase(CatalogName, DatabaseName)` for a filter without wildcards in a Glue-backed catalog |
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

The lookups take shorter names than catalogs, databases and tables can have,
and Athena rejects a longer name with an `InvalidRequestException`.
`GetDatabase` and `GetTableMetadata` accept database and table names up to 128
characters, while Glue allows 255; `GetDataCatalog` accepts catalog names up
to 256 characters and Glue's `GetCatalog` IDs up to 255. A filter without
wildcards that is longer than a lookup accepts is never looked up: the names
are listed and matched instead. A table lookup in a database whose name is
longer than 128 characters is listed the same way.

Athena reports a refused metadata call in one of two ways. When Athena itself
refuses (for example without `athena:GetDatabase`), the call fails with a
top-level `AccessDeniedException`. When Glue or Lake Formation refuses (for
example without `glue:GetDatabase`), Athena returns a `MetadataException` whose
message ends in `(Service: AmazonDataCatalog; ... Error Code:
AccessDeniedException; ...)`, whether or not the object exists.

Unlike the catalog and database lookups, a `GetTableMetadata` lookup Athena
refuses fails the call instead of falling back to listing. `ListTableMetadata`
returns the same metadata, columns included, but `get_table_schema` can only
use `GetTableMetadata`, so `athena:GetTableMetadata` is a required permission
and a fallback would only hide its absence until the first `get_table_schema`.
A lookup Glue or Lake Formation refuses leaves the table out with a warning, as
a listing leaves out a table the caller cannot read.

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
listing fails the call. All Athena catalog calls pass the connection's workgroup.

Databases are listed per catalog with Athena's `ListDatabases`, and a database
that returns `MetadataException` skips the catalog with a warning. A database
filter without wildcards is looked up by name with Athena's `GetDatabase`
instead, in Glue-backed catalogs only: `AwsDataCatalog`, catalogs of type
`GLUE`, and catalogs only Glue knows (such as S3 Tables). Lambda-backed
catalogs (`LAMBDA`, and the `HIVE` and `FEDERATED` types, which also reach
their source through Lambda) report any database name as found, so they are
listed and matched by name. The type comes from the `ListDataCatalogs` or
`GetDataCatalog` response the call already made to resolve the catalog; a
catalog whose type is not known is listed. The lookup ignores case and the driver returns `Database.Name`, so as
with catalogs a filter such as `DEFAULT` returns `default`, which listing would
not match. A missing database surfaces as a `MetadataException` whose message
names `EntityNotFoundException` and yields no rows; any other
`MetadataException` skips the catalog with a warning. When the lookup is
refused, by Athena or by Glue (see above), the driver logs a warning, lists
the databases and matches the name case-sensitively, so the lookup never needs
more permissions than listing. A Glue refusal does not say whether the
database exists, so only the listing can answer.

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

`execute_schema` runs a query (quotas and billing apply) and reads the schema through the fetcher `athena.statement.result_fetcher` selects. It never uses result reuse.

Handling by statement type (`schema_only_statement` in `sql/text.rs`, keyed on the first keyword after comments and parentheses):
- `SELECT`, `WITH`, `VALUES`, `TABLE`, `USING`: wrapped as above
- update-count statements (`INSERT`, `CREATE TABLE AS`, `ALTER TABLE`, `DROP`, ...): empty schema, no query run
- `SHOW`, `EXPLAIN`, `DESCRIBE`, `DESC`: not supported; they cannot be nested in `FROM`, and engine v3 returns incorrect metadata for them
- `EXECUTE`, `EXPLAIN ANALYZE`: not supported; they would run the underlying statement
- any other leading keyword: not supported
- empty, comment-only or keyword-less text: `INVALID_ARGUMENT`

Not-supported cases are reported as `NOT_IMPLEMENTED` with SQLSTATE `0A000`, since ADBC has no separate not-supported status.

Known differences from `execute()`:
- Athena reports table-backed `FLOAT` columns as `real` under `LIMIT 0`; the driver folds it back to `FLOAT`
- `INSERT` reports a `rows` BIGINT column through `execute()`; `execute_schema` returns an empty schema

The schema-only query sends one parameter per `?`: a typed null from the bound schema when data is bound, else `NULL`. Statement routing and the `real` fold are verified against Athena engine v3.

### Prepared Statements

`?` placeholders are filled by Athena from `StartQueryExecution.ExecutionParameters`:
one list of SQL literals per bound row, one query per row, the SQL text sent
unchanged. Athena documents parameters for `SELECT`, `INSERT INTO`, CTAS and
`UNLOAD`; elsewhere the engine's error is passed through.

| ADBC call | Behaviour |
|---|---|
| `set_sql_query` | Stores the text; clears the prepared count and bound data. |
| `prepare` | Counts the `?` placeholders; a `PREPARE` statement's own markers do not count. `NOT_IMPLEMENTED` on an unterminated string, identifier or comment; `INVALID_STATE` without SQL. |
| `get_parameter_schema` | One nullable `Null` field with an empty name per placeholder; `INVALID_STATE` before `prepare`. |
| `bind` / `bind_stream` | Holds the data until the next `execute` or `execute_update`, which consumes it; a stream is rendered batch by batch. |
| `execute` | One query per row, started when the previous result is exhausted; one reader with the first query's schema. A later row with different column types fails the read with `INVALID_STATE`; a failed row ends the reader. |
| `execute_update` | One query per row; counts summed (`None` if any row has none or the sum overflows). The first failing row stops the loop; earlier rows stay applied. |
| `execute_schema` | The `LIMIT 0` query runs once with a typed null per placeholder from the bound schema, or `NULL` when nothing is bound. |
| `execute_partitions` | `NOT_IMPLEMENTED` with bound data. |

Checks before the first query: placeholders with nothing bound `INVALID_STATE`;
bound data with no placeholders or a column count that differs from the
placeholder count `INVALID_ARGUMENT`, both leaving the bound data bound; no rows
`INVALID_ARGUMENT`, which has read the stream to find out, so the bound data is
gone. Checks per
rendered batch, so a later batch of a stream fails after earlier rows ran: a
literal over 1024 code points (Athena's limit) `INVALID_ARGUMENT`, an unsupported
Arrow type `NOT_IMPLEMENTED`.

Literal forms (`sql/execution_parameters.rs`; engine spellings on `SqlDialect`):

| Arrow type | Trino (engine version 3) | DuckDB |
|---|---|---|
| null | `CAST(NULL AS <type>)` using the column's type below; `VARBINARY`, `TIME(p)`, `TIMESTAMP(p)`, `TIMESTAMP(p) WITH TIME ZONE` with `p` from the unit | `BLOB`, `TIME`, `TIMESTAMP`, `TIMESTAMPTZ` |
| `Null` type | `NULL` | same |
| `Boolean` | `TRUE` / `FALSE` | same |
| `Int8` / `Int16` / `Int32` / `Int64` | `TINYINT 'n'` / `SMALLINT 'n'` / `INTEGER 'n'` / `BIGINT 'n'` | same |
| `UInt8` / `UInt16` / `UInt32` | `SMALLINT 'n'` / `INTEGER 'n'` / `BIGINT 'n'` | same |
| `UInt64` | `CAST('n' AS DECIMAL(20,0))` | same |
| `Float32` / `Float64` | `REAL '1.5'` / `DOUBLE '1.5'`, `'NaN'`, `'Infinity'`, `'-Infinity'` | same |
| `Decimal128(p, s)`, `s >= 0` | `CAST('1.50' AS DECIMAL(p,s))` | same |
| `Utf8`, `LargeUtf8`, `Utf8View` | `'it''s'` | same |
| `Binary`, `LargeBinary`, `BinaryView`, `FixedSizeBinary` | `X'0102ff'` | `BLOB '\x01\x02\xff'` |
| `Date32`, `Date64` | `DATE '2024-01-02'` | same |
| `Time32`, `Time64` | `TIME '01:02:03.123'`, fraction digits from the unit | same |
| `Timestamp(unit, None)` | `TIMESTAMP '2024-01-02 03:04:05.123456'`, fraction digits from the unit | same |
| `Timestamp(unit, Some(tz))` | `TIMESTAMP '… UTC'`, the instant in UTC | `TIMESTAMPTZ '…+00'` |
| `Dictionary` | the referenced value | same |

Dates and timestamps outside years 1 to 9999 and every other type (`List`,
`Struct`, `Map`, `Union`, `Decimal256`, negative scale, `Float16`, `Interval`,
`Duration`) are refused before any query. The driver logs parameter and row
counts, never values.

### Multiple Catalogs and Schemas

Yes. Multiple catalogs are supported and can be switched at runtime:
- Default catalog set via `athena.catalog` connection option (default: `AwsDataCatalog`); also settable per-connection via the standard `CurrentCatalog` option
- Default database/schema set via `athena.schema` connection option (default: `default`); also settable per-connection via the standard `CurrentSchema` option
- Both are applied to every query via `StartQueryExecution.QueryExecutionContext`

### Temporary Tables

Athena does **not** support temporary tables. There is no `CREATE TEMPORARY TABLE` syntax. The driver will not implement temporary table creation as a first-class feature.

### Workgroups

Athena Workgroups control query execution settings (results S3 location, data usage controls, etc.). The driver exposes `athena.work_group` (default: `primary`).

### Partitioned Execution: Dumping to/Loading from S3

`Statement::execute_partitions` and `Connection::read_partition` allow callers to distribute result reading across workers without streaming all data through a single connection.

#### Result fetchers and partition counts

| Result fetcher | Partition count | File type |
|---|---|---|
| `GetQueryResults` and `auto` | 1 | CSV (none for managed query results) |
| `GetQueryResultStream` | none | |

#### Partition descriptor format

Each partition is an opaque byte array containing a UTF-8 JSON object:

```json
{"location": "s3://bucket/prefix/abc123.csv", "query_id": "abc123"}
```

| Field | Values | Notes |
|---|---|---|
| `location` | S3 URI | The result file Athena wrote; informational, `read_partition` reads through `GetQueryResults` by `query_id` |
| `query_id` | Athena `QueryExecutionId` | Used by `read_partition` to page the results |

#### Lifecycle and cleanup

`execute_partitions` does not delete the result file; it stays until the bucket's own lifecycle rules remove it. Managed query results are not supported here (`NOT_IMPLEMENTED`).

---

## 7. Implementation Plan

### Phase 1: Core Infrastructure

1. Set up Rust crate with dependencies: `aws-sdk-athena`, `aws-config`, `arrow`, `tokio`
2. Implement `AthenaDriver` (ADBC Database): connection configuration parsing, credential chain setup
3. Implement `AthenaConnection`: `StartQueryExecution` + async polling loop, `StopQueryExecution` for cancellation
4. Implement `AthenaStatement`: execute any SQL, paginate `GetQueryResults`, convert string rows → Arrow `RecordBatch`
5. Return `UpdateCount` for non-SELECT statements

### Phase 2: Type Conversion

6. Implement full Athena `ColumnInfo` → Arrow `Field` type mapping
7. Implement string-value → Arrow typed-value conversion for all scalar types
8. Implement text → nested Arrow array conversion for `ARRAY`, `MAP`, `STRUCT` types (not done; see Complex Types)

### Phase 3: Catalog Metadata

9. Implement `AdbcConnectionGetObjects` using `ListDataCatalogs`, `ListDatabases`, `ListTableMetadata`, `GetTableMetadata`
10. Implement `AdbcConnectionGetTableSchema` via `GetTableMetadata`
11. Implement `AdbcConnectionGetTableTypes` (returns `TABLE`, `VIEW`)

### Phase 4: Prepared Statements and Schema Inference

12. Implement `AdbcStatementPrepare` and `bind` through `StartQueryExecution.ExecutionParameters`
13. Implement `AdbcStatementExecuteSchema` using `LIMIT 0` probe query
14. Implement `AdbcConnectionGetInfo`

### Phase 5: Testing and Polish

15. Integration tests against real Athena (requires AWS credentials, S3 bucket, Glue catalog)
16. Unit tests for type conversion with mocked SDK responses
17. ADBC compliance tests using `adbc-validation`
18. Documentation and examples

---

## 8. Key Risks and Mitigations

| Risk | Mitigation |
|---|---|
| Complex types (`ARRAY`, `MAP`, `STRUCT`) returned as text by `GetQueryResults` | Returned as `Utf8`; document behavior |
| No transaction support | Document; return `ADBC_STATUS_NOT_IMPLEMENTED` for `SetAutoCommit(false)` |
| Athena query latency (seconds to minutes) | Implement cancellation via `StopQueryExecution` |
| Athena has no batch form of execution parameters | One query per bound row; the cost is documented |

---

## 9. Connection Options Reference

| Option | Type | Default | Description |
|---|---|---|---|
| `athena.aws.region` | string | `$AWS_DEFAULT_REGION` | AWS region |
| `athena.auth.type` | string | `iam` | Credential mode: `iam`, `access_key`, `profile`, `jwt_role`, `jwt_identity_center` or `sagemaker_iam` |
| `athena.auth.profile.profile_name` | string | — | AWS credentials profile (required for `profile`) |
| `athena.auth.access_key.access_key_id` | string | — | AWS access key ID (required for `access_key`) |
| `athena.auth.access_key.secret_access_key` | string | — | AWS secret access key (required for `access_key`) |
| `athena.auth.access_key.session_token` | string | — | Session token (optional, `access_key`) |
| `athena.auth.jwt_role.web_identity_token` | string | — | JWT exchanged for role credentials (required for `jwt_role`) |
| `athena.auth.jwt_role.role_arn` | string | — | IAM role to assume (required for `jwt_role`) |
| `athena.auth.jwt_role.role_session_name` | string | — | Role session name (required for `jwt_role`) |
| `athena.auth.jwt_role.role_session_duration_seconds` | string | — | Role session duration (optional, `jwt_role`; STS default 3600) |
| `athena.auth.jwt_identity_center.web_identity_token` | string | — | JWT exchanged through IAM Identity Center (required for `jwt_identity_center`) |
| `athena.auth.jwt_identity_center.application_role_arn` | string | — | Role assumed with the JWT (required for `jwt_identity_center`) |
| `athena.auth.jwt_identity_center.role_session_name` | string | — | Session name for both roles (required for `jwt_identity_center`) |
| `athena.auth.jwt_identity_center.idc_application_arn` | string | — | IAM Identity Center application ARN (required for `jwt_identity_center`) |
| `athena.auth.jwt_identity_center.access_role_arn` | string | — | Role assumed with the identity context (required for `jwt_identity_center`) |
| `athena.auth.jwt_identity_center.idc_region` | string | connection region | SSO-OIDC region (optional, `jwt_identity_center`) |
| `athena.auth.sagemaker_iam.domain_id` | string | — | DataZone domain ID (required for `sagemaker_iam`) |
| `athena.auth.sagemaker_iam.project_id` | string | — | DataZone project ID (required for `sagemaker_iam`) |
| `athena.auth.sagemaker_iam.domain_region` | string | the Athena region | Region of the DataZone domain |
| `athena.auth.sagemaker_iam.endpoint` | string | — | DataZone endpoint (`https` URL) |
| `athena.auth.sagemaker_iam.type` | string | — | Signing source for DataZone: `iam`, `access_key` or `profile` (required for `sagemaker_iam`) |
| `athena.auth.sagemaker_iam.access_key.access_key_id` | string | — | AWS access key ID (required for type `access_key`) |
| `athena.auth.sagemaker_iam.access_key.secret_access_key` | string | — | AWS secret access key (required for type `access_key`) |
| `athena.auth.sagemaker_iam.access_key.session_token` | string | — | Session token (optional, type `access_key`) |
| `athena.auth.sagemaker_iam.profile.profile_name` | string | — | AWS profile; credentials only (required for type `profile`) |
| `athena.work_group` | string | `primary` | Athena workgroup |
| `athena.catalog` | string | `AwsDataCatalog` | Default data catalog (query execution context) |
| `athena.schema` | string | `default` | Default database/schema (query execution context) |
| `athena.statement.output_location` | string | — | S3 URI for query results (e.g. `s3://bucket/prefix/`) |
| `athena.statement.result_fetcher` | string | `auto` | `auto`, `GetQueryResults` or `GetQueryResultStream`: controls result retrieval method |

---

## 10. Validation Tests

The validation suite (`rust/validation/`) runs against real Athena work groups.
Athena behaves differently along three dimensions, so the suite runs once per
*target*, a work group setup named by `--vendor-version`:

- **engine**: Athena with the DuckDB engine (`duckdb`) or engine version 3 (`v3`)
- **storage**: managed query results (`managed`) or a customer-managed S3 bucket (`bucket`)
- **enforced**: whether the work group sets `EnforceWorkGroupConfiguration`

| Target (`--vendor-version`) | Engine | Storage | Enforced | Work group |
|---|---|---|---|---|
| `duckdb` (default) | DuckDB | managed | no | `adbc-ci-duckdb` |
| `duckdb-bucket` | DuckDB | bucket | no | `adbc-ci-duckdb-bucket` |
| `duckdb-managed-enforced` | DuckDB | managed | yes | `adbc-ci-duckdb-managed-enforced` |
| `duckdb-bucket-enforced` | DuckDB | bucket | yes | `adbc-ci-duckdb-bucket-enforced` |
| `v3` | engine v3 | bucket | no | `adbc-ci-v3` |
| `v3-managed` | engine v3 | managed | no | `adbc-ci-v3-managed` |

The targets are `TARGETS` in `tests/athena.py`; each gets its own
`AthenaQuirks`. Without `--vendor-version` (or with `latest`) the default
target runs. CI runs each target as its own job
(`[[lang.rust.validation.configs]]` in `.github/workflows/generate.toml`). No
engine version 3 target enforces its configuration: enforcement behaves the
same on both engines.

### Which tests each target runs

The default target runs every test. Another target runs only the tests
affected by a dimension in which it differs from the default; testing every
combination of every test would multiply the run time for no coverage. A test
declares the dimensions it depends on with
`@pytest.mark.affected_by("engine", "storage", "enforced")`. Tests from
`adbc_drivers_validation`, which the suite cannot decorate, get theirs from
`FRAMEWORK_TESTS_AFFECTED_BY` in `tests/conftest.py`; an unmarked test depends
on none and runs only on the default target.

| Dimension | Affects |
|---|---|
| engine | query cases (`TestQuery`: setup SQL and result types), `TestStatement` (bind literals, update counts, the `auto` fetcher), `execute_schema`, `get_table_schema` (Glue types mapped through the engine's decoding), the result fetcher, `athena.engine_version` |
| storage | query cases (DuckDB's `GetQueryResults` decoding is keyed by storage), `TestStatement`, the `auto` fetcher and `GetQueryResultStream` refusals, `execute_partitions` (not supported with managed results), `athena.statement.output_location` (rejected by managed results work groups), result reuse |
| enforced | `athena.engine_version` naming another engine (rejected), result reuse |

Athena does not support query result reuse on the DuckDB engine (a query that
asks for it fails with `InvalidRequestException`), so the result reuse test
runs only on engine version 3 `bucket` targets.

`GetObjects`, authentication, endpoints, the URI and option validation depend
on none of them. A test that only makes sense on some targets checks
`driver.target` and skips otherwise (for example the enforcement test on a work
group that does not enforce).

### Running locally

```shell
cd rust
pixi run make
pixi run validate --vendor-version duckdb-bucket
```

The suite reads `ATHENA_TABLES_LOCATION` (required: an S3 prefix, without a
trailing `/`, for the tables tests create), `ATHENA_OUTPUT_LOCATION` (optional,
passed only on `bucket` targets) and `ATHENA_WORK_GROUP` (optional: a work group
to use instead of the target's, for running a target in another account).
Credentials and the region come from the usual AWS environment variables or
profile.

### SQL dialect

Engine version 3 takes Hive DDL with backticks (`CREATE EXTERNAL TABLE …
LOCATION …`) and Trino DML with double quotes; the DuckDB engine parses all
SQL as DuckDB, with double quotes, and creates tables with
`CREATE TABLE … WITH (type = 'hive' | 'iceberg', location = …)` (a `type` is
required). It accepts the Hive column types and the literals the query cases
use (`STRING`, `BINARY`, `TINYINT`, `REAL`, `X'…'`, `TIMESTAMP '…'`). The
cases are written for the DuckDB engine, the default, and engine version 3 is
handled as the exception, so that removing engine version 3 support later
means deleting its overrides:

- `queries/` holds the cases in DuckDB SQL with DuckDB results, setup included
  (`CREATE TABLE <t> (<columns>) WITH (type = 'hive', location = '<path>')`).
  Results that differ from the framework's cases are microsecond timestamps
  and times, `BLOB` for binary, `arrow.bool8` for booleans (forwarded as the
  engine serves them) and `TIMESTAMPTZ` instead of Trino's
  `TIMESTAMP(3) WITH TIME ZONE` and `TIMESTAMP '… UTC'` (DuckDB rejects the
  first and reads the second as a `TIMESTAMP` without a time zone).
- `queries-v3/` holds the engine version 3 versions of the cases whose SQL or
  results differ; only v3 targets list it, after `queries/`.
- `queries-duckdb-bucket/` holds the DuckDB cases whose results differ when
  read through `GetQueryResults`, which the `bucket` targets use: a boolean
  literal is an Arrow `bool` there, where the stream serves it as
  `arrow.bool8`. The `duckdb-bucket` targets list it after `queries/`.
- On v3 targets, `split_statement` rewrites the DuckDB setup to
  `CREATE EXTERNAL TABLE <t> (<columns>) LOCATION '<path>'`.
- `create_table`, `create_table_as`, `quote_ddl_identifier` (used by
  `drop_table`) and `numbers_query` give each engine's SQL to the tests that
  create tables or need a row source (DuckDB's `range`, Trino's `sequence`).

### CI environment

CI runs in the GitHub Actions environment `Athena CI`, in `us-east-1`. Use a
dedicated AWS account with nothing else in it: the `GetObjects` tests list every
catalog, database and table in the account, and an account with federated
catalogs (for example CloudWatch Logs connectors) makes them take hours.

**GitHub environment secrets** (environment `Athena CI`):

| Secret | Value |
|---|---|
| `AWS_ROLE` | ARN of the role CI assumes |
| `AWS_ROLE_SESSION_NAME` | Session name for that role |
| `ATHENA_TABLES_LOCATION` | `s3://<tables bucket>/tables` (no trailing `/`) |
| `ATHENA_OUTPUT_LOCATION` | `s3://<results bucket>/client/` (used by the `bucket` targets' output location tests) |

**IAM role.** Create an OpenID Connect identity provider for GitHub and a role
it can assume, following
[Use IAM roles to connect GitHub Actions to actions in AWS](https://aws.amazon.com/blogs/security/use-iam-roles-to-connect-github-actions-to-actions-in-aws/).
Allow all branches of the repository, not only `main`. The role needs:

- `athena:StartQueryExecution`, `GetQueryExecution`, `GetQueryResults`, `GetQueryResultStream`, `StopQueryExecution`, `GetWorkGroup` on the six work groups
- `athena:ListDataCatalogs`, `GetDataCatalog`, `ListDatabases`, `GetDatabase`, `ListTableMetadata`, `GetTableMetadata`
- `glue:GetCatalog`, `GetCatalogs`, `GetDatabase`, `GetDatabases`, `GetTable`, `GetTables`, `GetPartitions`, `CreateTable`, `DeleteTable`, `UpdateTable`
- `s3:GetObject`, `PutObject`, `DeleteObject`, `ListBucket`, `GetBucketLocation`, `AbortMultipartUpload`, `ListMultipartUploadParts` on both buckets
- `s3tables:GetTableBucket`, `GetNamespace`, `ListNamespaces`, `GetTable`, `ListTables`, `GetTableMetadataLocation` on the S3 Tables bucket

**S3 buckets.** Two general purpose buckets in `us-east-1`, each with a
lifecycle rule that expires objects after one day:

```shell
aws s3api create-bucket --bucket <results bucket>
aws s3api create-bucket --bucket <tables bucket>
aws s3api put-bucket-lifecycle-configuration --bucket <results bucket> \
  --lifecycle-configuration '{"Rules":[{"ID":"expire","Status":"Enabled","Filter":{},"Expiration":{"Days":1}}]}'
aws s3api put-bucket-lifecycle-configuration --bucket <tables bucket> \
  --lifecycle-configuration '{"Rules":[{"ID":"expire","Status":"Enabled","Filter":{},"Expiration":{"Days":1}}]}'
```

**Work groups.** One per target. `managed` work groups enable managed query
results and set no output location; `bucket` work groups set
`s3://<results bucket>/<work group>/` as their output location. For example:

```shell
aws athena create-work-group --name adbc-ci-duckdb --configuration '{
  "EngineVersion": {"SelectedEngineVersion": "DuckDB"},
  "ManagedQueryResultsConfiguration": {"Enabled": true},
  "EnforceWorkGroupConfiguration": false}'

aws athena create-work-group --name adbc-ci-duckdb-bucket --configuration '{
  "EngineVersion": {"SelectedEngineVersion": "DuckDB"},
  "ResultConfiguration": {"OutputLocation": "s3://<results bucket>/adbc-ci-duckdb-bucket/"},
  "EnforceWorkGroupConfiguration": false}'

aws athena create-work-group --name adbc-ci-v3 --configuration '{
  "EngineVersion": {"SelectedEngineVersion": "Athena engine version 3"},
  "ResultConfiguration": {"OutputLocation": "s3://<results bucket>/adbc-ci-v3/"},
  "EnforceWorkGroupConfiguration": false}'
```

The others follow the table: `adbc-ci-duckdb-managed-enforced` and
`adbc-ci-duckdb-bucket-enforced` as the first two with
`"EnforceWorkGroupConfiguration": true`, and `adbc-ci-v3-managed` as
`adbc-ci-v3` with managed query results instead of an output location. The
engine names are the ones `GetWorkGroup` reports as `EffectiveEngineVersion`,
which the driver reads at connect.

**Second schema.** The connection tests set the current schema to `myschema`
in `AwsDataCatalog`, so the account needs that Glue database:

```shell
aws glue create-database --database-input Name=myschema
```

**Secondary catalog.** The connection tests use a second catalog,
`s3tablescatalog/columnar-test-ghatestcatalog` with the schema `myschema`
(`secondary_catalog` and `secondary_schema` in `tests/athena.py`): an S3
Tables table bucket named `columnar-test-ghatestcatalog` with the namespace
`myschema`, and the table bucket integration with AWS analytics services
enabled, so that Glue and Athena list it as `s3tablescatalog/<bucket>`.

```shell
aws s3tables create-table-bucket --name columnar-test-ghatestcatalog
aws s3tables create-namespace --namespace myschema \
  --table-bucket-arn arn:aws:s3tables:us-east-1:<account>:bucket/columnar-test-ghatestcatalog
```

Enable the integration with AWS analytics services for the table bucket in
the S3 console (Table buckets) once per account and region.

### Future improvements

- **A Lambda-backed federated catalog**, to test `GetObjects` on catalogs that
  report any database name as found and are listed instead of looked up.
- **A restricted role** the CI role can assume, without `glue:GetDatabase`,
  `glue:GetTable` and `athena:GetDatabase`, to test both forms of a refused
  lookup and the listing fallback.
- **Validation tests for `athena.engine_version`** on a work group that does
  not enforce its configuration, running queries on the other engine.

---

## References

- [Amazon Athena — What is Athena?](https://docs.aws.amazon.com/athena/latest/ug/what-is.html)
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
