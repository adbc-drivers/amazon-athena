<!-- Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved. -->
# Query Result Reuse Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add `athena.query.reuse_results` (bool, default false) and `athena.query.reuse_results.max_age_minutes` (int, 1–10080) options at all three ADBC levels, wiring them into `StartQueryExecution` via the AWS SDK's `ResultReuseConfiguration`.

**Architecture:** The two new fields live in `AthenaState` (connection/statement levels) and `AthenaDatabase` (database level), following the identical pattern used by `execution_mode`. Parse helpers in `state.rs` are shared by both. `submit_and_wait` gains two new parameters and conditionally builds `ResultReuseConfiguration`; bulk-ingest call sites always pass `false`/`None`.

**Tech Stack:** Rust, `aws-sdk-athena` (`ResultReuseConfiguration`, `ResultReuseByAgeConfiguration`), pytest / `adbc_driver_manager`

---

## File Map

| File | Change |
|---|---|
| `rust/src/state.rs` | Add `reuse_results: bool` and `reuse_results_max_age_minutes: Option<i32>` to `AthenaState`; add `parse_reuse_results` and `parse_reuse_results_max_age_minutes` helpers; update `try_set_option` / `try_get_option` |
| `rust/src/database.rs` | Add matching fields to `AthenaDatabase`; handle new keys in `set_option` / `get_option_string`; pass fields when constructing `AthenaState` in `new_connection_with_opts` |
| `rust/src/statement.rs` | Add `reuse_results: bool` and `reuse_results_max_age_minutes: Option<i32>` params to `submit_and_wait`; update all 5+ call sites |
| `rust/validation/tests/test_athena.py` | Add option round-trip tests, validation tests, and integration test |

---

### Task 1: Add parse helpers and `AthenaState` fields

**Files:**
- Modify: `rust/src/state.rs`

- [ ] **Step 1: Add the parse helpers to `state.rs`**

  Add these two functions after `parse_execution_mode` in `rust/src/state.rs`:

  ```rust
  /// Parse `athena.query.reuse_results` from a string value.
  pub(crate) fn parse_reuse_results(v: &str) -> Result<bool> {
      match v.to_lowercase().as_str() {
          "true" => Ok(true),
          "false" => Ok(false),
          _ => Err(ErrorHelper::invalid_argument()
              .context("set athena.query.reuse_results")
              .message("value must be \"true\" or \"false\"")
              .to_adbc()),
      }
  }

  /// Parse `athena.query.reuse_results.max_age_minutes` from a string value.
  /// Valid range: 1–10080 (1 minute to 7 days).
  pub(crate) fn parse_reuse_results_max_age_minutes(v: &str) -> Result<i32> {
      let n = v.parse::<i32>().map_err(|e| {
          ErrorHelper::invalid_argument()
              .context("set athena.query.reuse_results.max_age_minutes")
              .message(format!("{e}"))
              .to_adbc()
      })?;
      if !(1..=10080).contains(&n) {
          return Err(ErrorHelper::invalid_argument()
              .context("set athena.query.reuse_results.max_age_minutes")
              .message("value must be between 1 and 10080 (inclusive)")
              .to_adbc());
      }
      Ok(n)
  }
  ```

- [ ] **Step 2: Add fields to `AthenaState`**

  In the `AthenaState` struct, add after `unload_reader_target_partitions`:

  ```rust
  pub(crate) reuse_results: bool,
  pub(crate) reuse_results_max_age_minutes: Option<i32>,
  ```

- [ ] **Step 3: Update `try_set_option`**

  In `AthenaState::try_set_option`, add two new arms before the `_ => Ok(false)` fallthrough:

  ```rust
  "athena.query.reuse_results" => {
      let v = ErrorHelper::option_as_string(&key, value)?;
      self.reuse_results = parse_reuse_results(v)?;
      Ok(true)
  }
  "athena.query.reuse_results.max_age_minutes" => {
      let v = ErrorHelper::option_as_string(&key, value)?;
      self.reuse_results_max_age_minutes = Some(parse_reuse_results_max_age_minutes(v)?);
      Ok(true)
  }
  ```

- [ ] **Step 4: Update `try_get_option`**

  In `AthenaState::try_get_option`, add two new arms before the `_ => None` fallthrough:

  ```rust
  "athena.query.reuse_results" => {
      Some(Ok(if self.reuse_results { "true".to_string() } else { "false".to_string() }))
  }
  "athena.query.reuse_results.max_age_minutes" => {
      self.reuse_results_max_age_minutes.map(|v| Ok(v.to_string()))
  }
  ```

- [ ] **Step 5: Verify it compiles**

  ```bash
  cd rust && cargo build 2>&1
  ```

  Expected: compiles without errors. (There will be errors in `database.rs` — `AthenaState` struct literals need updating. Fix those in Task 2.)

---

### Task 2: Database-level option handling

**Files:**
- Modify: `rust/src/database.rs`

- [ ] **Step 1: Add fields to `AthenaDatabase`**

  In the `AthenaDatabase` struct, add after `workgroup`:

  ```rust
  reuse_results: bool,
  reuse_results_max_age_minutes: Option<i32>,
  ```

  In the `Default` impl, add:

  ```rust
  reuse_results: false,
  reuse_results_max_age_minutes: None,
  ```

- [ ] **Step 2: Update the `use` import in `database.rs`**

  The `database.rs` file already imports from `state.rs`. Add the two new parse functions to the existing import:

  ```rust
  use crate::state::{
      AthenaState, ExecutionMode, parse_execution_mode, parse_reuse_results,
      parse_reuse_results_max_age_minutes, validate_output_location, validate_s3_location,
  };
  ```

- [ ] **Step 3: Handle new keys in `AthenaDatabase::set_option`**

  Add two new match arms in `set_option` before the `_ =>` fallthrough:

  ```rust
  (OptionDatabase::Other(k), _) if k.as_str() == "athena.query.reuse_results" => {
      let v = ErrorHelper::option_as_string(&key, &value)?;
      self.reuse_results = parse_reuse_results(v)?;
      Ok(())
  }
  (OptionDatabase::Other(k), _) if k.as_str() == "athena.query.reuse_results.max_age_minutes" => {
      let v = ErrorHelper::option_as_string(&key, &value)?;
      self.reuse_results_max_age_minutes = Some(parse_reuse_results_max_age_minutes(v)?);
      Ok(())
  }
  ```

- [ ] **Step 4: Handle new keys in `AthenaDatabase::get_option_string`**

  Add two new arms in the inner `match k.as_str()` before the `_ =>` fallthrough:

  ```rust
  "athena.query.reuse_results" => {
      Ok(if self.reuse_results { "true".to_string() } else { "false".to_string() })
  }
  "athena.query.reuse_results.max_age_minutes" => {
      self.reuse_results_max_age_minutes
          .map(|v| v.to_string())
          .ok_or_else(|| ErrorHelper::get_unknown_option(&key).to_adbc())
  }
  ```

- [ ] **Step 5: Pass new fields when constructing `AthenaState`**

  In `new_connection_with_opts`, copy the new fields before the `rt.block_on` call:

  ```rust
  let reuse_results = self.reuse_results;
  let reuse_results_max_age_minutes = self.reuse_results_max_age_minutes;
  ```

  Then in the `AthenaState { ... }` literal (around line 187), add:

  ```rust
  reuse_results,
  reuse_results_max_age_minutes,
  ```

- [ ] **Step 6: Verify it compiles**

  ```bash
  cd rust && cargo build 2>&1
  ```

  Expected: compiles without errors or warnings about unknown fields.

- [ ] **Step 7: Commit**

  ```bash
  cd rust && git add src/state.rs src/database.rs
  git commit -m "feat: add reuse_results fields to AthenaState and AthenaDatabase"
  ```

---

### Task 3: Wire `reuse_results` into `submit_and_wait`

**Files:**
- Modify: `rust/src/statement.rs`

- [ ] **Step 1: Update `submit_and_wait` signature**

  Change the function signature from:

  ```rust
  async fn submit_and_wait(
      client: &Client,
      output_location: &Option<String>,
      workgroup: &str,
      query: &str,
      cancel_token: &CancellationToken,
      current_query_id: &Arc<Mutex<Option<String>>>,
  ) -> Result<QueryResult> {
  ```

  To:

  ```rust
  async fn submit_and_wait(
      client: &Client,
      output_location: &Option<String>,
      workgroup: &str,
      query: &str,
      cancel_token: &CancellationToken,
      current_query_id: &Arc<Mutex<Option<String>>>,
      reuse_results: bool,
      reuse_results_max_age_minutes: Option<i32>,
  ) -> Result<QueryResult> {
  ```

- [ ] **Step 2: Build `ResultReuseConfiguration` inside `submit_and_wait`**

  After the existing `result_config_builder` block (around line 74), add:

  ```rust
  let mut start_query = client
      .start_query_execution()
      .query_string(query)
      .work_group(workgroup)
      .result_configuration(result_config_builder.build());

  if reuse_results {
      let reuse_config = aws_sdk_athena::types::ResultReuseConfiguration::builder()
          .result_reuse_by_age_configuration(
              aws_sdk_athena::types::ResultReuseByAgeConfiguration::builder()
                  .enabled(true)
                  .set_max_age_in_minutes(reuse_results_max_age_minutes)
                  .build(),
          )
          .build();
      start_query = start_query.result_reuse_configuration(reuse_config);
  }

  let start_resp = start_query
      .send()
      .await
      .map_err(|e| {
          ErrorHelper::from_aws(e)
              .context("start query execution")
              .to_adbc()
      })?;
  ```

  Remove the old `client.start_query_execution()...send().await` block that was there before.

- [ ] **Step 3: Update call sites that pass `self.state.reuse_results`**

  There are four call sites in `execute`, `execute_unload`, `execute_partitions_csv`, and `execute_partitions_unload` that should forward the state's reuse settings. For each one, add `self.state.reuse_results, self.state.reuse_results_max_age_minutes` as the last two arguments.

  In `execute` (the API path, around line 724):
  ```rust
  let result = self.state.rt.handle().block_on(submit_and_wait(
      &client,
      &output_location,
      &self.state.workgroup,
      &query,
      &self.cancel_token,
      &self.current_query_id,
      self.state.reuse_results,
      self.state.reuse_results_max_age_minutes,
  ))?;
  ```

  In `execute_unload` (around line 256):
  ```rust
  let result = self.state.rt.handle().block_on(submit_and_wait(
      &client,
      &output_loc,
      &self.state.workgroup,
      &unload_sql,
      &self.cancel_token,
      &self.current_query_id,
      self.state.reuse_results,
      self.state.reuse_results_max_age_minutes,
  ))?;
  ```

  In `execute_partitions_csv` (around line 614):
  ```rust
  let result = self.state.rt.handle().block_on(submit_and_wait(
      &client,
      &output_location,
      &self.state.workgroup,
      query,
      &self.cancel_token,
      &self.current_query_id,
      self.state.reuse_results,
      self.state.reuse_results_max_age_minutes,
  ))?;
  ```

  In `execute_partitions_unload` (around line 522):
  ```rust
  let result = self.state.rt.handle().block_on(submit_and_wait(
      &client,
      &output_loc,
      &self.state.workgroup,
      &unload_sql,
      &self.cancel_token,
      &self.current_query_id,
      self.state.reuse_results,
      self.state.reuse_results_max_age_minutes,
  ))?;
  ```

- [ ] **Step 4: Update bulk-ingest call sites to pass `false, None`**

  In `execute_bulk_ingest` there are multiple `submit_and_wait` calls for DDL/DML (DROP TABLE, CREATE EXTERNAL TABLE, CTAS, INSERT INTO, DROP staging). These are all called inside the `block_on(async move { ... })` closure. Add `false, None` as the last two args to every one:

  ```rust
  submit_and_wait(&client, &output_location, &workgroup, &drop_sql, &cancel_token, &current_query_id, false, None).await?;
  // ...
  submit_and_wait(&client, &output_location, &workgroup, &create_staging_sql, &cancel_token, &current_query_id, false, None).await?;
  // ...
  submit_and_wait(&client, &output_location, &workgroup, &ctas_sql, &cancel_token, &current_query_id, false, None).await?;
  // or
  submit_and_wait(&client, &output_location, &workgroup, &insert_sql, &cancel_token, &current_query_id, false, None).await?;
  // ...
  submit_and_wait(&client, &output_location, &workgroup, &drop_staging_sql, &cancel_token, &current_query_id, false, None).await?;
  ```

  Also update `execute_update` (the non-ingest path, around line 764):
  ```rust
  self.state.rt.handle().block_on(submit_and_wait(
      &client,
      &output_location,
      &self.state.workgroup,
      &query,
      &self.cancel_token,
      &self.current_query_id,
      self.state.reuse_results,
      self.state.reuse_results_max_age_minutes,
  ))?;
  ```

- [ ] **Step 5: Verify it compiles**

  ```bash
  cd rust && cargo build 2>&1
  ```

  Expected: compiles without errors. No unused variable warnings.

- [ ] **Step 6: Run the full build**

  ```bash
  cd rust && pixi run make 2>&1
  ```

  Expected: build succeeds.

- [ ] **Step 7: Commit**

  ```bash
  cd rust && git add src/statement.rs
  git commit -m "feat: wire reuse_results into submit_and_wait"
  ```

---

### Task 4: Python option round-trip and validation tests

**Files:**
- Modify: `rust/validation/tests/test_athena.py`

- [ ] **Step 1: Add the option round-trip and validation tests**

  Add this block at the end of `test_athena.py`, after the existing execute_partitions tests:

  ```python
  # ---------------------------------------------------------------------------
  # athena.query.reuse_results / athena.query.reuse_results.max_age_minutes
  # ---------------------------------------------------------------------------


  def test_reuse_results_default(driver: model.DriverQuirks, driver_path: str) -> None:
      """Default value of athena.query.reuse_results should be 'false'."""
      with adbc_driver_manager.AdbcDatabase(
          driver=driver_path, **driver.setup.database
      ) as db:
          with adbc_driver_manager.AdbcConnection(db) as conn:
              with adbc_driver_manager.AdbcStatement(conn) as stmt:
                  assert stmt.get_option("athena.query.reuse_results") == "false"


  @pytest.mark.parametrize(
      "level,value",
      [
          ("database", "true"),
          ("database", "false"),
          ("connection", "true"),
          ("connection", "false"),
          ("statement", "true"),
          ("statement", "false"),
      ],
  )
  def test_reuse_results_roundtrip(
      driver: model.DriverQuirks, driver_path: str, level: str, value: str
  ) -> None:
      """athena.query.reuse_results should be settable and retrievable at all levels."""
      option = "athena.query.reuse_results"
      if level == "database":
          params = {**driver.setup.database, option: value}
          with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
              assert db.get_option(option) == value
      elif level == "connection":
          with adbc_driver_manager.AdbcDatabase(
              driver=driver_path, **driver.setup.database
          ) as db:
              with adbc_driver_manager.AdbcConnection(db) as conn:
                  conn.set_options(**{option: value})
                  assert conn.get_option(option) == value
      else:
          with adbc_driver_manager.AdbcDatabase(
              driver=driver_path, **driver.setup.database
          ) as db:
              with adbc_driver_manager.AdbcConnection(db) as conn:
                  with adbc_driver_manager.AdbcStatement(conn) as stmt:
                      stmt.set_options(**{option: value})
                      assert stmt.get_option(option) == value


  def test_reuse_results_invalid(driver: model.DriverQuirks, driver_path: str) -> None:
      """Setting athena.query.reuse_results to a non-boolean value should fail."""
      with adbc_driver_manager.AdbcDatabase(
          driver=driver_path, **driver.setup.database
      ) as db:
          with adbc_driver_manager.AdbcConnection(db) as conn:
              with adbc_driver_manager.AdbcStatement(conn) as stmt:
                  with pytest.raises(adbc_driver_manager.ProgrammingError):
                      stmt.set_options(**{"athena.query.reuse_results": "yes"})


  @pytest.mark.parametrize(
      "level,value",
      [
          ("database", "60"),
          ("database", "1"),
          ("database", "10080"),
          ("connection", "120"),
          ("statement", "30"),
      ],
  )
  def test_reuse_results_max_age_roundtrip(
      driver: model.DriverQuirks, driver_path: str, level: str, value: str
  ) -> None:
      """athena.query.reuse_results.max_age_minutes should be settable at all levels."""
      option = "athena.query.reuse_results.max_age_minutes"
      if level == "database":
          params = {**driver.setup.database, option: value}
          with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
              assert db.get_option(option) == value
      elif level == "connection":
          with adbc_driver_manager.AdbcDatabase(
              driver=driver_path, **driver.setup.database
          ) as db:
              with adbc_driver_manager.AdbcConnection(db) as conn:
                  conn.set_options(**{option: value})
                  assert conn.get_option(option) == value
      else:
          with adbc_driver_manager.AdbcDatabase(
              driver=driver_path, **driver.setup.database
          ) as db:
              with adbc_driver_manager.AdbcConnection(db) as conn:
                  with adbc_driver_manager.AdbcStatement(conn) as stmt:
                      stmt.set_options(**{option: value})
                      assert stmt.get_option(option) == value


  def test_reuse_results_max_age_unset(
      driver: model.DriverQuirks, driver_path: str
  ) -> None:
      """Reading max_age_minutes when unset should raise an error."""
      with adbc_driver_manager.AdbcDatabase(
          driver=driver_path, **driver.setup.database
      ) as db:
          with adbc_driver_manager.AdbcConnection(db) as conn:
              with adbc_driver_manager.AdbcStatement(conn) as stmt:
                  with pytest.raises(
                      (
                          adbc_driver_manager.ProgrammingError,
                          adbc_driver_manager.NotSupportedError,
                      )
                  ):
                      stmt.get_option("athena.query.reuse_results.max_age_minutes")


  @pytest.mark.parametrize("value", ["0", "10081", "-1", "not_a_number"])
  def test_reuse_results_max_age_invalid(
      driver: model.DriverQuirks, driver_path: str, value: str
  ) -> None:
      """Out-of-range or non-integer values for max_age_minutes should fail."""
      with adbc_driver_manager.AdbcDatabase(
          driver=driver_path, **driver.setup.database
      ) as db:
          with adbc_driver_manager.AdbcConnection(db) as conn:
              with adbc_driver_manager.AdbcStatement(conn) as stmt:
                  with pytest.raises(adbc_driver_manager.ProgrammingError):
                      stmt.set_options(
                          **{"athena.query.reuse_results.max_age_minutes": value}
                      )
  ```

- [ ] **Step 2: Run the option tests (no AWS required for database-level)**

  ```bash
  cd rust && pixi run validate -k "reuse_results" --collect-only 2>&1
  ```

  Expected: lists the new tests.

  ```bash
  cd rust && pixi run validate -k "test_reuse_results_default or test_reuse_results_roundtrip or test_reuse_results_invalid or test_reuse_results_max_age" 2>&1
  ```

  Expected: all pass.

- [ ] **Step 3: Commit**

  ```bash
  git add rust/validation/tests/test_athena.py
  git commit -m "test: add reuse_results option round-trip and validation tests"
  ```

---

### Task 5: Integration test for result reuse

**Files:**
- Modify: `rust/validation/tests/test_athena.py`

- [ ] **Step 1: Add the integration test**

  Add this test to `test_athena.py` after the tests added in Task 4. It reuses the existing `partitions_table` fixture (100-row table created for execute_partitions tests):

  ```python
  def test_reuse_results_same_location(
      driver: model.DriverQuirks,
      conn: adbc_driver_manager.dbapi.Connection,
      partitions_table: str,
  ) -> None:
      """Running the same query twice with reuse_results=true should return the same S3 location."""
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

      assert len(partitions1) == 1
      assert len(partitions2) == 1
      loc1 = json.loads(partitions1[0])["location"]
      loc2 = json.loads(partitions2[0])["location"]
      assert loc1 == loc2, (
          f"Expected same S3 location (result reuse), got:\n  first:  {loc1}\n  second: {loc2}"
      )
  ```

- [ ] **Step 2: Run the integration test**

  ```bash
  cd rust && pixi run validate -k "test_reuse_results_same_location" -v 2>&1
  ```

  Expected: PASS. Both `location` fields in the partition descriptors are identical, confirming Athena served the second query from cache.

- [ ] **Step 3: Commit**

  ```bash
  git add rust/validation/tests/test_athena.py
  git commit -m "test: add integration test for reuse_results cached location"
  ```

---

### Task 6: Final check

**Files:** all modified files

- [ ] **Step 1: Fix any compiler warnings**

  ```bash
  cd rust && cargo build 2>&1
  ```

  Expected: zero warnings.

- [ ] **Step 2: Run pre-commit**

  ```bash
  pre-commit run --all-files 2>&1
  ```

  Expected: all checks pass. If rustfmt reformats anything, stage the changes and re-run.

- [ ] **Step 3: Update Cargo lockfile**

  ```bash
  cd rust && cargo update --workspace 2>&1
  ```

  Expected: no changes (no new dependencies added). If the lockfile was touched, stage it.

- [ ] **Step 4: Run full validation suite**

  ```bash
  cd rust && pixi run validate 2>&1
  ```

  Expected: all previously passing tests continue to pass; all new tests pass.
