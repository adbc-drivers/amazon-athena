# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.
# `athena.workgroup` Option Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add an `athena.workgroup` database-only option (default `"primary"`) that is stored in `AthenaState` and forwarded to all Athena API calls that accept a workgroup parameter.

**Architecture:** `AthenaDatabase` stores the workgroup as a `String` and copies it into `AthenaState` at connection creation. `AthenaState` exposes the value read-only via `try_get_option`. `submit_and_wait` receives `workgroup: &str` and passes it to `start_query_execution`. `get_info` replaces its hardcoded `"primary"` with the state value.

**Tech Stack:** Rust, `aws-sdk-athena`, `adbc_core`, `driverbase`. Python validation tests via `pytest` + `adbc_driver_manager`.

---

### Task 1: Write failing tests for `athena.workgroup`

**Files:**
- Modify: `rust/validation/tests/test_athena.py`

- [ ] **Step 1: Add the test block to `test_athena.py`**

Append the following section after the last test in the file (after `test_execution_mode_default`):

```python
# ---------------------------------------------------------------------------
# athena.workgroup
# ---------------------------------------------------------------------------


def test_workgroup_default(driver: model.DriverQuirks, driver_path: str) -> None:
    """The default athena.workgroup should be 'primary'."""
    with adbc_driver_manager.AdbcDatabase(
        driver=driver_path, **driver.setup.database
    ) as db:
        assert db.get_option("athena.workgroup") == "primary"


def test_workgroup_database(driver: model.DriverQuirks, driver_path: str) -> None:
    """athena.workgroup set on the database should be retrievable from the database."""
    params = {**driver.setup.database, "athena.workgroup": "primary"}
    with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
        assert db.get_option("athena.workgroup") == "primary"


def test_workgroup_readable_from_connection(
    driver: model.DriverQuirks, driver_path: str
) -> None:
    """athena.workgroup set on the database should be readable from a connection."""
    params = {**driver.setup.database, "athena.workgroup": "primary"}
    with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
        with adbc_driver_manager.AdbcConnection(db) as conn:
            assert conn.get_option("athena.workgroup") == "primary"


def test_workgroup_not_settable_on_connection(
    driver: model.DriverQuirks, driver_path: str
) -> None:
    """athena.workgroup must not be settable on a connection."""
    with adbc_driver_manager.AdbcDatabase(
        driver=driver_path, **driver.setup.database
    ) as db:
        with adbc_driver_manager.AdbcConnection(db) as conn:
            with pytest.raises(adbc_driver_manager.ProgrammingError):
                conn.set_options(**{"athena.workgroup": "primary"})


def test_workgroup_not_settable_on_statement(
    driver: model.DriverQuirks, driver_path: str
) -> None:
    """athena.workgroup must not be settable on a statement."""
    with adbc_driver_manager.AdbcDatabase(
        driver=driver_path, **driver.setup.database
    ) as db:
        with adbc_driver_manager.AdbcConnection(db) as conn:
            with adbc_driver_manager.AdbcStatement(conn) as stmt:
                with pytest.raises(adbc_driver_manager.ProgrammingError):
                    stmt.set_options(**{"athena.workgroup": "primary"})
```

- [ ] **Step 2: Run the tests to confirm they all fail**

```bash
cd rust && pixi run validate -k workgroup -v
```

Expected: all 5 tests FAIL with errors about unknown option or similar — the option does not exist yet.

---

### Task 2: Add `workgroup` field to `AthenaState`

**Files:**
- Modify: `rust/src/state.rs`

- [ ] **Step 1: Add the `workgroup` field to `AthenaState`**

In `rust/src/state.rs`, update the `AthenaState` struct (currently lines 26–34):

```rust
#[derive(Clone)]
pub(crate) struct AthenaState {
    pub(crate) rt: Arc<Runtime>,
    pub(crate) client: aws_sdk_athena::Client,
    pub(crate) s3_client: aws_sdk_s3::Client,
    pub(crate) output_location: Option<String>,
    pub(crate) ingest_location: Option<String>,
    pub(crate) ingest_staging_location: Option<String>,
    pub(crate) execution_mode: ExecutionMode,
    pub(crate) workgroup: String,
}
```

- [ ] **Step 2: Add `"athena.workgroup"` to `try_get_option`**

In the `try_get_option` method, add a new arm before the `_ => None` fallthrough:

```rust
"athena.workgroup" => Some(Ok(self.workgroup.clone())),
```

The complete updated `try_get_option` should look like:

```rust
pub(crate) fn try_get_option(&self, key: &str) -> Option<Result<String>> {
    match key {
        "athena.output_location" => self.output_location.clone().map(Ok),
        "athena.ingest.location" => self.ingest_location.clone().map(Ok),
        "athena.ingest.staging_location" => self.ingest_staging_location.clone().map(Ok),
        "athena.statement.execution_mode" => Some(Ok(match self.execution_mode {
            ExecutionMode::GetQueryResults => "getqueryresults".to_string(),
            ExecutionMode::UnloadParquet => "unload_parquet".to_string(),
        })),
        "athena.workgroup" => Some(Ok(self.workgroup.clone())),
        _ => None,
    }
}
```

- [ ] **Step 3: Verify it compiles (do not run tests yet)**

```bash
cd rust && cargo build 2>&1 | head -40
```

Expected: compile errors about missing `workgroup` field in the `AthenaState { ... }` struct literal in `database.rs` — that is fine, will be fixed in the next task.

---

### Task 3: Add `workgroup` to `AthenaDatabase` and propagate to `AthenaState`

**Files:**
- Modify: `rust/src/database.rs`

- [ ] **Step 1: Replace `#[derive(Default)]` with a manual `Default` impl**

`AthenaDatabase` currently uses `#[derive(Default)]`, which would default `workgroup` to an empty string. Replace it with a manual impl so the default is `"primary"`.

Remove the `#[derive(Default)]` attribute from the struct and add a `workgroup` field:

```rust
pub struct AthenaDatabase {
    output_location: Option<String>,
    ingest_location: Option<String>,
    ingest_staging_location: Option<String>,
    execution_mode: ExecutionMode,
    aws_region: Option<String>,
    aws_profile: Option<String>,
    aws_access_key_id: Option<String>,
    aws_secret_access_key: Option<String>,
    aws_session_token: Option<String>,
    workgroup: String,
}
```

Then add the `Default` impl below the struct (before the `impl Database for AthenaDatabase` block):

```rust
impl Default for AthenaDatabase {
    fn default() -> Self {
        Self {
            output_location: None,
            ingest_location: None,
            ingest_staging_location: None,
            execution_mode: ExecutionMode::default(),
            aws_region: None,
            aws_profile: None,
            aws_access_key_id: None,
            aws_secret_access_key: None,
            aws_session_token: None,
            workgroup: "primary".to_string(),
        }
    }
}
```

- [ ] **Step 2: Copy `workgroup` into `AthenaState` in `new_connection_with_opts`**

In `new_connection_with_opts`, add `let workgroup = self.workgroup.clone();` alongside the other field clones (around line 48–56):

```rust
let aws_region = self.aws_region.clone();
let aws_profile = self.aws_profile.clone();
let aws_access_key_id = self.aws_access_key_id.clone();
let aws_secret_access_key = self.aws_secret_access_key.clone();
let aws_session_token = self.aws_session_token.clone();
let output_location = self.output_location.clone();
let ingest_location = self.ingest_location.clone();
let ingest_staging_location = self.ingest_staging_location.clone();
let execution_mode = self.execution_mode.clone();
let workgroup = self.workgroup.clone();
```

Then add `workgroup` to the `AthenaState { ... }` literal (around line 98–106):

```rust
let state = AthenaState {
    rt: Arc::new(rt),
    client: athena_client,
    s3_client,
    output_location,
    ingest_location,
    ingest_staging_location,
    execution_mode,
    workgroup,
};
```

- [ ] **Step 3: Handle `"athena.workgroup"` in `set_option`**

Add a new arm to the `match` in `AthenaDatabase::set_option` (alongside the other `OptionDatabase::Other` arms):

```rust
(OptionDatabase::Other(k), _) if k.as_str() == "athena.workgroup" => {
    let v = ErrorHelper::option_as_string(&key, &value)?;
    self.workgroup = v.to_string();
    Ok(())
}
```

- [ ] **Step 4: Handle `"athena.workgroup"` in `get_option_string`**

Add a new arm inside the `OptionDatabase::Other(k)` match in `AthenaDatabase::get_option_string`:

```rust
"athena.workgroup" => Ok(self.workgroup.clone()),
```

The full `get_option_string` inner match should now look like:

```rust
OptionDatabase::Other(k) => match k.as_str() {
    "athena.output_location" => self
        .output_location
        .clone()
        .ok_or_else(|| ErrorHelper::get_unknown_option(&key).to_adbc()),
    "athena.ingest.location" => self
        .ingest_location
        .clone()
        .ok_or_else(|| ErrorHelper::get_unknown_option(&key).to_adbc()),
    "athena.ingest.staging_location" => self
        .ingest_staging_location
        .clone()
        .ok_or_else(|| ErrorHelper::get_unknown_option(&key).to_adbc()),
    "athena.statement.execution_mode" => Ok(match self.execution_mode {
        ExecutionMode::GetQueryResults => "getqueryresults".to_string(),
        ExecutionMode::UnloadParquet => "unload_parquet".to_string(),
    }),
    "athena.workgroup" => Ok(self.workgroup.clone()),
    _ => Err(ErrorHelper::get_unknown_option(&key).to_adbc()),
},
```

- [ ] **Step 5: Verify it compiles**

```bash
cd rust && cargo build 2>&1 | head -40
```

Expected: compiles successfully, possibly with warnings about unused `workgroup` in `submit_and_wait` callers — those are fixed in Task 4.

---

### Task 4: Thread `workgroup` through `submit_and_wait` and update `get_info`

**Files:**
- Modify: `rust/src/statement.rs`
- Modify: `rust/src/connection.rs`

- [ ] **Step 1: Add `workgroup: &str` parameter to `submit_and_wait`**

In `rust/src/statement.rs`, update the `submit_and_wait` function signature and body. The current signature (around line 36–40):

```rust
async fn submit_and_wait(
    client: &Client,
    output_location: &Option<String>,
    query: &str,
) -> Result<String> {
```

Change to:

```rust
async fn submit_and_wait(
    client: &Client,
    output_location: &Option<String>,
    workgroup: &str,
    query: &str,
) -> Result<String> {
```

Then, in the body of `submit_and_wait`, add `.work_group(workgroup)` to the `start_query_execution` builder. The current call (around lines 50–61):

```rust
let start_resp = client
    .start_query_execution()
    .query_string(query)
    .result_configuration(result_config_builder.build())
    .send()
    .await
    .map_err(|e| {
        ErrorHelper::internal(driverbase::location!())
            .context("start query execution")
            .message(format!("{e:?}"))
            .to_adbc()
    })?;
```

Change to:

```rust
let start_resp = client
    .start_query_execution()
    .query_string(query)
    .work_group(workgroup)
    .result_configuration(result_config_builder.build())
    .send()
    .await
    .map_err(|e| {
        ErrorHelper::internal(driverbase::location!())
            .context("start query execution")
            .message(format!("{e:?}"))
            .to_adbc()
    })?;
```

- [ ] **Step 2: Update all callers of `submit_and_wait` in `statement.rs`**

There are five call sites. Each needs `&self.state.workgroup` inserted as the third argument (after `output_location`, before `query`).

**Caller 1 — `execute_unload` (around line 235):**

```rust
self.state
    .rt
    .handle()
    .block_on(submit_and_wait(&client, &output_loc, &self.state.workgroup, &unload_sql))?;
```

**Caller 2 — `execute_bulk_ingest`, Replace/drop (around line 318):**

```rust
submit_and_wait(&client, &output_location, &workgroup, &drop_sql).await?;
```

Note: `workgroup` must also be captured before the async block. Add `let workgroup = self.state.workgroup.clone();` alongside the other field clones at the top of `execute_bulk_ingest` (around lines 281–284):

```rust
let client = self.state.client.clone();
let s3_client = self.state.s3_client.clone();
let output_location = self.state.output_location.clone();
let workgroup = self.state.workgroup.clone();
```

**Caller 3 — `execute_bulk_ingest`, create staging table (around line 405):**

```rust
submit_and_wait(&client, &output_location, &workgroup, &create_staging_sql).await?;
```

**Caller 4 — `execute_bulk_ingest`, CTAS (around line 431):**

```rust
submit_and_wait(&client, &output_location, &workgroup, &ctas_sql).await?;
```

**Caller 5 — `execute_bulk_ingest`, INSERT INTO (around line 440):**

```rust
submit_and_wait(&client, &output_location, &workgroup, &insert_sql).await?;
```

**Caller 6 — `execute_bulk_ingest`, drop staging (around line 448):**

```rust
submit_and_wait(&client, &output_location, &workgroup, &drop_staging_sql).await?;
```

**Caller 7 — `execute` (non-unload path, around line 496):**

```rust
let query_id = self.state.rt.handle().block_on(submit_and_wait(
    &client,
    &output_location,
    &self.state.workgroup,
    &query,
))?;
```

**Caller 8 — `execute_update` (around line 531):**

```rust
self.state
    .rt
    .handle()
    .block_on(submit_and_wait(&client, &output_location, &self.state.workgroup, &query))?;
```

- [ ] **Step 3: Update `get_info` in `connection.rs` to use `self.state.workgroup`**

In `rust/src/connection.rs`, the `get_info` method currently calls (around line 45):

```rust
self.state
    .client
    .get_work_group()
    .work_group("primary")
    .send()
    .await
```

Change to:

```rust
self.state
    .client
    .get_work_group()
    .work_group(&self.state.workgroup)
    .send()
    .await
```

- [ ] **Step 4: Compile and fix any remaining errors**

```bash
cd rust && cargo build 2>&1
```

Expected: clean compile with no errors. Warnings about unused variables are acceptable but fix any `unused variable` warnings on the newly added `workgroup` bindings if they appear.

---

### Task 5: Build the driver and run the tests

**Files:** none (build and test only)

- [ ] **Step 1: Full driver build**

```bash
cd rust && pixi run make
```

Expected: build succeeds with no errors.

- [ ] **Step 2: Run the new workgroup tests**

```bash
cd rust && pixi run validate -k workgroup -v
```

Expected: all 5 tests pass:
- `test_workgroup_default`
- `test_workgroup_database`
- `test_workgroup_readable_from_connection`
- `test_workgroup_not_settable_on_connection`
- `test_workgroup_not_settable_on_statement`

- [ ] **Step 3: Run the full validation suite to confirm no regressions**

```bash
cd rust && pixi run validate
```

Expected: same pass/fail counts as before this change (all previously-passing tests still pass).

---

### Task 6: Run pre-commit and commit

**Files:** all modified files

- [ ] **Step 1: Run pre-commit**

```bash
cd rust && cargo build && cd .. && pre-commit run --all-files
```

Expected: all hooks pass. Fix any formatting issues that arise and re-run until clean.

- [ ] **Step 2: Update `docs/DESIGN.md` — add to the options table**

In the "Implemented options" table (under `### Option handling`), add:

```
| `athena.workgroup` | database only | Athena workgroup name; default `"primary"` |
```

- [ ] **Step 3: Commit**

```bash
git add rust/src/state.rs rust/src/database.rs rust/src/statement.rs rust/src/connection.rs rust/validation/tests/test_athena.py docs/DESIGN.md
git commit -m "feat: add athena.workgroup database option"
```
