<!-- Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved. -->
# Design: `athena.query.reuse_results` Option

## Overview

Add two new options to the Athena ADBC driver that enable Athena's query result reuse feature. When enabled, Athena returns cached results from a previous execution of the same query (within the same workgroup), avoiding redundant data scans and reducing cost.

Reference: https://docs.aws.amazon.com/athena/latest/ug/reusing-query-results.html

---

## New Options

| Option | Type | Default | Levels |
|---|---|---|---|
| `athena.query.reuse_results` | `"true"` / `"false"` | `"false"` | database, connection, statement |
| `athena.query.reuse_results.max_age_minutes` | integer string | unset (AWS default: 60) | database, connection, statement |

**`athena.query.reuse_results`** — enables or disables result reuse for queries executed on the statement. Accepted values: `"true"`, `"false"` (case-insensitive). Defaults to `"false"`.

**`athena.query.reuse_results.max_age_minutes`** — the maximum age in minutes of a cached result that Athena may reuse. Only meaningful when `reuse_results` is `"true"`. Valid range: `1–10080` (1 minute to 7 days). When unset, AWS uses its own default of 60 minutes. Attempting to read this option when it has not been set returns an unknown-option error (same behaviour as `athena.output_location` when unset).

---

## State Changes (`rust/src/state.rs`)

Add two fields to `AthenaState`:

```rust
pub(crate) reuse_results: bool,
pub(crate) reuse_results_max_age_minutes: Option<i32>,
```

Both default to `false` / `None`.

### `try_set_option` additions

- `"athena.query.reuse_results"`:
  - Parse value as string; accept `"true"` / `"false"` (case-insensitive).
  - Reject any other value with `invalid_argument`, context `"set athena.query.reuse_results"`, message `"value must be \"true\" or \"false\""`.

- `"athena.query.reuse_results.max_age_minutes"`:
  - Parse value as `i32`.
  - Validate `1 ≤ value ≤ 10080`; reject out-of-range values with `invalid_argument`, context `"set athena.query.reuse_results.max_age_minutes"`, message `"value must be between 1 and 10080 (inclusive)"`.
  - Store in `reuse_results_max_age_minutes`.

### `try_get_option` additions

- `"athena.query.reuse_results"` → always returns `"true"` or `"false"`.
- `"athena.query.reuse_results.max_age_minutes"` → returns `Some(Ok(v.to_string()))` only when explicitly set; `None` otherwise (caller raises unknown-option error).

---

## Execution Changes (`rust/src/statement.rs`)

### `submit_and_wait` signature

Add two parameters:

```rust
reuse_results: bool,
reuse_results_max_age_minutes: Option<i32>,
```

When `reuse_results` is `true`, attach a `ResultReuseConfiguration` to the `start_query_execution` call:

```rust
ResultReuseConfiguration::builder()
    .result_reuse_by_age_configuration(
        ResultReuseByAgeConfiguration::builder()
            .enabled(true)
            .set_max_age_in_minutes(reuse_results_max_age_minutes)
            .build()
    )
    .build()
```

When `reuse_results` is `false`, no `ResultReuseConfiguration` is attached.

### Call site updates

`submit_and_wait` is called from several places in `statement.rs`:

| Call site | `reuse_results` | `reuse_results_max_age_minutes` |
|---|---|---|
| `execute` (API path) | `self.state.reuse_results` | `self.state.reuse_results_max_age_minutes` |
| `execute_unload` | `self.state.reuse_results` | `self.state.reuse_results_max_age_minutes` |
| `execute_partitions_csv` | `self.state.reuse_results` | `self.state.reuse_results_max_age_minutes` |
| `execute_partitions_unload` | `self.state.reuse_results` | `self.state.reuse_results_max_age_minutes` |
| `execute_bulk_ingest` (all internal DDL/DML calls) | `false` | `None` |

Bulk ingest issues DDL and DML statements for staging table management; result reuse is inapplicable there.

---

## Testing (`rust/validation/tests/test_athena.py`)

### Option round-trip tests (no AWS calls required)

- Set and get `athena.query.reuse_results` at database, connection, and statement levels.
- Set and get `athena.query.reuse_results.max_age_minutes` at database, connection, and statement levels.
- Default value of `athena.query.reuse_results` is `"false"`.
- Reading `athena.query.reuse_results.max_age_minutes` when unset raises an error.

### Validation tests (no AWS calls required)

- `athena.query.reuse_results` rejects values other than `"true"`/`"false"`.
- `athena.query.reuse_results.max_age_minutes` rejects `0` (below minimum).
- `athena.query.reuse_results.max_age_minutes` rejects `10081` (above maximum).
- `athena.query.reuse_results.max_age_minutes` accepts `1` (minimum boundary).
- `athena.query.reuse_results.max_age_minutes` accepts `10080` (maximum boundary).

### Integration test (requires AWS)

Set `execution_mode=getqueryresults` and `reuse_results=true` on a statement. Run `execute_partitions` on the same SELECT query twice against the `partitions_table` fixture. Assert that both partition descriptors' `location` fields are equal — confirming Athena returned the cached result on the second call rather than re-executing the query.

```python
def test_reuse_results_same_location(driver, conn, partitions_table):
    opts = {
        "athena.statement.execution_mode": "getqueryresults",
        "athena.query.reuse_results": "true",
    }
    query = f'SELECT * FROM "{partitions_table}"'

    with conn.cursor() as cur:
        cur.adbc_statement.set_options(**opts)
        partitions1, _ = cur.adbc_execute_partitions(query)

    with conn.cursor() as cur:
        cur.adbc_statement.set_options(**opts)
        partitions2, _ = cur.adbc_execute_partitions(query)

    loc1 = json.loads(partitions1[0])["location"]
    loc2 = json.loads(partitions2[0])["location"]
    assert loc1 == loc2
```

---

## Limitations (from AWS docs)

- Only works for `SELECT` and `EXECUTE` queries; DDL/DML results are never cached.
- Scope is limited to the same workgroup.
- Non-deterministic functions (`rand()`, `shuffle()`, `LIMIT` without `ORDER BY`) are not cached.
- Not supported for federated catalogs, Lake Formation governed tables, or tables with row/column permissions.
- Maximum 1 catalog and 20 tables per query.
- Athena does not verify data freshness; stale results may be returned until max age expires.
