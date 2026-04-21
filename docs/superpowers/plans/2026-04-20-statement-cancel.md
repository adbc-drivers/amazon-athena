# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.
# Statement Cancel Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement `AdbcStatementCancel` for `AthenaStatement` so that calling `cancel()` stops an in-flight query poll, an `AthenaBatchReader` iteration, or an `AthenaParquetReader` / DataFusion read — and attempts to stop the query server-side via `StopQueryExecution`.

**Architecture:** A `tokio_util::sync::CancellationToken` (per-statement, not per-connection) acts as the shared cancellation latch. All async operations — polling in `submit_and_wait`, paging in `AthenaBatchReader`, and streaming in `AthenaParquetReader`'s background task — wrap their blocking call in a `tokio::select!` that listens on the token. A second per-statement `Arc<Mutex<Option<String>>>` captures the Athena query ID as soon as it's returned by `StartQueryExecution`, so `cancel()` can call `StopQueryExecution` before returning.

**Tech Stack:** Rust, `tokio-util` (`CancellationToken`), `tokio::select!`, `std::sync::Mutex`, `aws-sdk-athena`

---

## File Map

| File | Change |
|---|---|
| `rust/Cargo.toml` | Add `tokio-util` dependency |
| `rust/src/statement.rs` | Add `cancel_token` + `current_query_id` fields; implement `cancel()`; reset both at start of every execute path; pass token/arc to `submit_and_wait` and reader constructors |
| `rust/src/batch_reader.rs` | Add `cancel_token: CancellationToken` field to `AthenaBatchReader`; pass through `try_new()`; wrap `req.send()` in `select!` in `next()` |
| `rust/src/parquet_reader.rs` | Add `cancel_token: CancellationToken` param to `try_new()`; replace `while let` stream loop with `loop { select! { ... } }` in the spawned task |

---

### Task 1: Add `tokio-util` dependency

**Files:**
- Modify: `rust/Cargo.toml`

- [ ] **Step 1: Add the dependency**

In `rust/Cargo.toml`, add after the `tokio` line:

```toml
tokio-util = { version = "0.7", features = ["sync"] }
```

- [ ] **Step 2: Verify it compiles**

```bash
cd rust && cargo build 2>&1 | grep -E "^error" | head -20
```

Expected: no output (zero errors).

- [ ] **Step 3: Commit**

```bash
cd rust && git add Cargo.toml Cargo.lock && git commit -m "chore: add tokio-util dependency for CancellationToken"
```

---

### Task 2: Add cancel fields to `AthenaStatement`

**Files:**
- Modify: `rust/src/statement.rs`

- [ ] **Step 1: Add the imports**

At the top of `rust/src/statement.rs`, extend the existing `use` block. Add:

```rust
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;
```

- [ ] **Step 2: Add fields to the struct**

Change the `AthenaStatement` struct definition from:

```rust
pub struct AthenaStatement {
    state: AthenaState,
    query: Option<String>,
    ingest_state: BulkIngestState<ErrorHelper>,
    bind_stream: Option<Box<dyn RecordBatchReader + Send>>,
    last_execution_mode: Option<ExecutionMode>,
}
```

To:

```rust
pub struct AthenaStatement {
    state: AthenaState,
    query: Option<String>,
    ingest_state: BulkIngestState<ErrorHelper>,
    bind_stream: Option<Box<dyn RecordBatchReader + Send>>,
    last_execution_mode: Option<ExecutionMode>,
    cancel_token: CancellationToken,
    current_query_id: Arc<Mutex<Option<String>>>,
}
```

- [ ] **Step 3: Initialise in `new()`**

Change `AthenaStatement::new` from:

```rust
pub(crate) fn new(state: AthenaState) -> Self {
    Self {
        state,
        query: None,
        ingest_state: Default::default(),
        bind_stream: None,
        last_execution_mode: None,
    }
}
```

To:

```rust
pub(crate) fn new(state: AthenaState) -> Self {
    Self {
        state,
        query: None,
        ingest_state: Default::default(),
        bind_stream: None,
        last_execution_mode: None,
        cancel_token: CancellationToken::new(),
        current_query_id: Arc::new(Mutex::new(None)),
    }
}
```

- [ ] **Step 4: Verify it compiles**

```bash
cd rust && cargo build 2>&1 | grep -E "^error" | head -20
```

Expected: no output.

- [ ] **Step 5: Commit**

```bash
cd rust && git add src/statement.rs && git commit -m "feat: add cancel_token and current_query_id fields to AthenaStatement"
```

---

### Task 3: Write failing cancellation test for `AthenaParquetReader`

**Files:**
- Modify: `rust/src/parquet_reader.rs`

This test calls `try_new` with a `CancellationToken` argument that doesn't exist yet, so it will fail to compile. That is the expected failure.

- [ ] **Step 1: Add the test at the bottom of the `tests` module in `parquet_reader.rs`**

After the `test_int96_extreme_timestamps` test, add:

```rust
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
    let manifest_url =
        put_manifest(&store, &rt, "cancel10/manifest", &file_url_refs);

    let token = CancellationToken::new();
    let mut reader = AthenaParquetReader::try_new(
        Arc::clone(&store),
        rt.handle().clone(),
        &manifest_url,
        1,
        8192,
        false,
        token.clone(),
    )
    .unwrap();

    // Cancel before consuming any batches.
    token.cancel();

    // Collect everything the reader produces — it must terminate.
    let results: Vec<_> = reader.collect();

    // There must be at least one cancellation error in the output.
    let has_cancel_error = results.iter().any(|r| match r {
        Err(e) => format!("{e:?}").to_lowercase().contains("cancel"),
        Ok(_) => false,
    });
    assert!(
        has_cancel_error,
        "expected a cancellation error; got {} results: {:?}",
        results.len(),
        results
            .iter()
            .map(|r| r.as_ref().map(|b| b.num_rows()).map_err(|e| format!("{e}")))
            .collect::<Vec<_>>()
    );
}
```

- [ ] **Step 2: Run the test to confirm it fails to compile**

```bash
cd rust && cargo test test_cancel_terminates_reader 2>&1 | tail -20
```

Expected output contains something like:
```
error[E0061]: this function takes 6 arguments but 7 arguments were supplied
```

---

### Task 4: Implement `AthenaParquetReader` cancellation + update call site

**Files:**
- Modify: `rust/src/parquet_reader.rs`
- Modify: `rust/src/statement.rs` (call site in `execute_unload`)

- [ ] **Step 1: Add the import to `parquet_reader.rs`**

At the top of `rust/src/parquet_reader.rs`, add:

```rust
use tokio_util::sync::CancellationToken;
```

- [ ] **Step 2: Add `cancel_token` parameter to `try_new`**

Change the `try_new` signature from:

```rust
pub(crate) fn try_new(
    store: Arc<dyn ObjectStore>,
    rt_handle: Handle,
    manifest_url: &str,
    parallelism: usize,
    batch_size: usize,
    enable_cleanup: bool,
) -> Result<Self>
```

To:

```rust
pub(crate) fn try_new(
    store: Arc<dyn ObjectStore>,
    rt_handle: Handle,
    manifest_url: &str,
    parallelism: usize,
    batch_size: usize,
    enable_cleanup: bool,
    cancel_token: CancellationToken,
) -> Result<Self>
```

- [ ] **Step 3: Pass the token into the spawned task**

At the line where `execution_handle` is assigned (the `let execution_handle = rt_handle.spawn(async move { ... })` block), move `cancel_token` into the async block by adding it to the captured variables. Change the spawn block preamble to capture it:

```rust
let execution_handle = rt_handle.spawn(async move {
    // ... existing setup (session_config, ctx, opts, roots, df_config, schema sending) ...

    // --- existing table/df/stream setup unchanged ---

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
```

The only change to the existing spawn block is replacing the final `while let Some(batch) = stream.next().await { ... }` with the `loop { select! { ... } }` shown above. All preceding code in the spawn block (session setup, schema inference, table registration, `execute_stream()`) is unchanged.

- [ ] **Step 4: Update the call site in `statement.rs`**

In `execute_unload`, find the call to `AthenaParquetReader::try_new` (currently 6 arguments) and add `self.cancel_token.clone()` as the last argument:

```rust
let reader = AthenaParquetReader::try_new(
    store,
    self.state.rt.handle().clone(),
    &manifest_url,
    self.state.unload_reader_target_partitions,
    self.state.read_batch_rows as usize,
    true,
    self.cancel_token.clone(),
)?;
```

- [ ] **Step 5: Run the test to confirm it passes**

```bash
cd rust && cargo test test_cancel_terminates_reader -- --nocapture 2>&1 | tail -20
```

Expected:
```
test parquet_reader::tests::test_cancel_terminates_reader ... ok
```

- [ ] **Step 6: Run all parquet reader tests**

```bash
cd rust && cargo test parquet_reader 2>&1 | tail -30
```

Expected: all tests pass.

- [ ] **Step 7: Commit**

```bash
cd rust && git add src/parquet_reader.rs src/statement.rs && git commit -m "feat: add cancellation support to AthenaParquetReader"
```

---

### Task 5: Add cancellation support to `AthenaBatchReader`

**Files:**
- Modify: `rust/src/batch_reader.rs`
- Modify: `rust/src/statement.rs` (call site in `execute`)

- [ ] **Step 1: Add the import to `batch_reader.rs`**

At the top of `rust/src/batch_reader.rs`, add:

```rust
use tokio_util::sync::CancellationToken;
```

- [ ] **Step 2: Add `cancel_token` field to `AthenaBatchReader`**

Change the struct definition from:

```rust
pub(crate) struct AthenaBatchReader {
    client: Client,
    query_id: String,
    rt_handle: Handle,
    schema: SchemaRef,
    appenders: Vec<Box<dyn JsonResultAppender + Send>>,
    max_results: i32,
    next_token: Option<String>,
    is_done: bool,
    skip_header: bool,
    page: u32,
}
```

To:

```rust
pub(crate) struct AthenaBatchReader {
    client: Client,
    query_id: String,
    rt_handle: Handle,
    schema: SchemaRef,
    appenders: Vec<Box<dyn JsonResultAppender + Send>>,
    max_results: i32,
    next_token: Option<String>,
    is_done: bool,
    skip_header: bool,
    page: u32,
    cancel_token: CancellationToken,
}
```

- [ ] **Step 3: Add `cancel_token` parameter to `try_new`**

Change the `try_new` signature from:

```rust
pub(crate) fn try_new(
    client: Client,
    query_id: String,
    rt_handle: Handle,
    max_results: u32,
) -> Result<Self>
```

To:

```rust
pub(crate) fn try_new(
    client: Client,
    query_id: String,
    rt_handle: Handle,
    max_results: u32,
    cancel_token: CancellationToken,
) -> Result<Self>
```

And in the `Ok(Self { ... })` at the end of `try_new`, add `cancel_token` to the struct initialiser:

```rust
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

- [ ] **Step 4: Wrap the API call in `next()` with `select!`**

In the `next()` method, find the block that constructs and sends the request:

```rust
let resp_result = self.rt_handle.block_on(async move {
    let mut req = client
        .get_query_results()
        .query_execution_id(query_id)
        .max_results(max_results);

    if let Some(token) = next_token {
        req = req.next_token(token);
    }

    req.send().await.map_err(|e| {
        ArrowError::ExternalError(format!("get_query_results failed: {:?}", e).into())
    })
});
```

Replace it with:

```rust
let cancel_token = self.cancel_token.clone();
let resp_result = self.rt_handle.block_on(async move {
    let mut req = client
        .get_query_results()
        .query_execution_id(query_id)
        .max_results(max_results);

    if let Some(token) = next_token {
        req = req.next_token(token);
    }

    tokio::select! {
        biased;
        _ = cancel_token.cancelled() => Err(ArrowError::ExternalError(Box::new(
            ErrorHelper::cancelled()
                .context("read query results")
                .message("cancelled")
                .to_adbc(),
        ))),
        result = req.send() => result.map_err(|e| {
            ArrowError::ExternalError(format!("get_query_results failed: {:?}", e).into())
        }),
    }
});
```

Note: `ErrorHelper` and `driverbase::error::ErrorHelper as _` are already imported in this file.

- [ ] **Step 5: Update the call site in `statement.rs`**

In `statement.rs`, in the `execute()` method, find the call to `AthenaBatchReader::try_new` and add `self.cancel_token.clone()` as the last argument:

```rust
Ok(Box::new(ExecuteResult::Api(AthenaBatchReader::try_new(
    self.state.client.clone(),
    query_id,
    self.state.rt.handle().clone(),
    self.state.read_batch_rows,
    self.cancel_token.clone(),
)?)))
```

- [ ] **Step 6: Verify it compiles**

```bash
cd rust && cargo build 2>&1 | grep -E "^error" | head -20
```

Expected: no output.

- [ ] **Step 7: Commit**

```bash
cd rust && git add src/batch_reader.rs src/statement.rs && git commit -m "feat: add cancellation support to AthenaBatchReader"
```

---

### Task 6: Update `submit_and_wait` + implement `cancel()`

**Files:**
- Modify: `rust/src/statement.rs`

This task:
1. Adds `cancel_token` and `current_query_id` parameters to `submit_and_wait`
2. Stores the query ID in the Arc immediately after `StartQueryExecution`
3. Replaces the bare `sleep` in the poll loop with `select!`
4. Resets both fields at the start of every execute path
5. Passes them to every `submit_and_wait` call
6. Implements `cancel()`

- [ ] **Step 1: Update `submit_and_wait` signature**

Change the function signature from:

```rust
async fn submit_and_wait(
    client: &Client,
    output_location: &Option<String>,
    workgroup: &str,
    query: &str,
) -> Result<QueryResult>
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
) -> Result<QueryResult>
```

- [ ] **Step 2: Store the query ID after `StartQueryExecution`**

In `submit_and_wait`, immediately after the line `let query_id = ... .to_string();` (line ~81), add:

```rust
*current_query_id.lock().unwrap() = Some(query_id.clone());
```

- [ ] **Step 3: Replace the sleep in the poll loop with `select!`**

Find the line near the bottom of the poll loop:

```rust
_ => tokio::time::sleep(backoff.next_delay()).await,
```

Replace it with:

```rust
_ => {
    tokio::select! {
        biased;
        _ = cancel_token.cancelled() => {
            return Err(ErrorHelper::cancelled()
                .context("execute query")
                .message("cancelled")
                .to_adbc());
        }
        _ = tokio::time::sleep(backoff.next_delay()) => {}
    }
}
```

- [ ] **Step 4: Add a reset helper to `AthenaStatement`**

Add a private method directly below `AthenaStatement::new`:

```rust
/// Reset cancellation state at the start of each execute call so the
/// statement is reusable after a prior cancellation.
fn reset_cancel_state(&mut self) {
    self.cancel_token = CancellationToken::new();
    *self.current_query_id.lock().unwrap() = None;
}
```

- [ ] **Step 5: Update `execute()`**

At the very top of the `execute()` method body (before the query is retrieved), add:

```rust
self.reset_cancel_state();
```

Then update the two `submit_and_wait` call sites inside `execute()`:

In the non-unload path (the `block_on(submit_and_wait(...))` call), add the two new arguments:

```rust
let result = self.state.rt.handle().block_on(submit_and_wait(
    &client,
    &output_location,
    &self.state.workgroup,
    &query,
    &self.cancel_token,
    &self.current_query_id,
))?;
```

`execute_unload` is called as `self.execute_unload(&query)`, which goes through its own internal `block_on(submit_and_wait(...))`. Update that call site inside `execute_unload`:

```rust
let result = self.state.rt.handle().block_on(submit_and_wait(
    &client,
    &output_loc,
    &self.state.workgroup,
    &unload_sql,
    &self.cancel_token,
    &self.current_query_id,
))?;
```

- [ ] **Step 6: Update `execute_update()`**

At the very top of `execute_update()` body (before the ingest check), add:

```rust
self.reset_cancel_state();
```

Then update the `block_on(submit_and_wait(...))` call:

```rust
self.state.rt.handle().block_on(submit_and_wait(
    &client,
    &output_location,
    &self.state.workgroup,
    &query,
    &self.cancel_token,
    &self.current_query_id,
))?;
```

- [ ] **Step 7: Update `execute_bulk_ingest()`**

`execute_bulk_ingest` is a private method only called from `execute_update()`, which already calls `reset_cancel_state()`. Do **not** add another reset here.

Inside the `self.state.rt.handle().block_on(async move { ... })` closure, every call to `submit_and_wait` must receive the cancel token and arc. There are five calls:

1. `DROP TABLE IF EXISTS` (Replace mode) — currently:
   ```rust
   submit_and_wait(&client, &output_location, &workgroup, &drop_sql).await?;
   ```
   Change to:
   ```rust
   submit_and_wait(&client, &output_location, &workgroup, &drop_sql, &cancel_token, &current_query_id).await?;
   ```

2. `CREATE EXTERNAL TABLE` for staging:
   ```rust
   submit_and_wait(&client, &output_location, &workgroup, &create_staging_sql, &cancel_token, &current_query_id).await?;
   ```

3. CTAS (Create mode):
   ```rust
   submit_and_wait(&client, &output_location, &workgroup, &ctas_sql, &cancel_token, &current_query_id).await?;
   ```

4. `INSERT INTO` (Append mode):
   ```rust
   submit_and_wait(&client, &output_location, &workgroup, &insert_sql, &cancel_token, &current_query_id).await?;
   ```

5. `DROP TABLE IF EXISTS` for staging cleanup:
   ```rust
   submit_and_wait(&client, &output_location, &workgroup, &drop_staging_sql, &cancel_token, &current_query_id).await?;
   ```

Since these calls are inside an `async move` block, the `cancel_token` and `current_query_id` must be moved in. Add them to the variables cloned before entering `block_on`:

```rust
let cancel_token = self.cancel_token.clone();
let current_query_id = Arc::clone(&self.current_query_id);
```

These two lines go alongside the existing `let client = self.state.client.clone();` clones.

- [ ] **Step 8: Implement `cancel()`**

Replace the existing `cancel()` body:

```rust
fn cancel(&mut self) -> Result<()> {
    Err(ErrorHelper::not_implemented()
        .message("cancel not implemented")
        .to_adbc())
}
```

With:

```rust
fn cancel(&mut self) -> Result<()> {
    self.cancel_token.cancel();

    // Release the lock before calling block_on to avoid holding it during the
    // async call.
    let query_id = self.current_query_id.lock().ok().and_then(|g| g.clone());
    if let Some(query_id) = query_id {
        let client = self.state.client.clone();
        let _ = self.state.rt.handle().block_on(async move {
            client
                .stop_query_execution()
                .query_execution_id(query_id)
                .send()
                .await
        });
    }
    Ok(())
}
```

- [ ] **Step 9: Verify it compiles with no warnings**

```bash
cd rust && cargo build 2>&1 | grep -E "^error|^warning.*unused" | head -30
```

Expected: no errors; any `unused` warnings should be investigated and resolved (e.g., a variable that was renamed from `_foo` to `foo` when it started being used).

- [ ] **Step 10: Run all tests**

```bash
cd rust && cargo test 2>&1 | tail -30
```

Expected: all tests pass.

- [ ] **Step 11: Commit**

```bash
cd rust && git add src/statement.rs && git commit -m "feat: implement AdbcStatementCancel with CancellationToken and StopQueryExecution"
```

---

### Task 7: Final build, format, and pre-commit

**Files:** All modified files

- [ ] **Step 1: Full pixi build**

```bash
cd rust && pixi run make 2>&1 | tail -20
```

Expected: build succeeds with no errors.

- [ ] **Step 2: Run pre-commit**

```bash
pre-commit run --all-files 2>&1 | tail -30
```

Expected: all hooks pass. If `rustfmt` reformats anything, stage the changes and re-run.

- [ ] **Step 3: Stage any formatting changes and commit**

```bash
cd rust && git add -p && git commit -m "chore: apply rustfmt after cancel implementation"
```

Only create this commit if pre-commit made changes. Skip otherwise.
