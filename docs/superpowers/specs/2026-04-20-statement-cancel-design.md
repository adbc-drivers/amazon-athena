# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.
# Statement Cancel Design

**Date:** 2026-04-20
**Status:** Approved

## Overview

Implement `AdbcStatementCancel` for `AthenaStatement`. When `cancel()` is called, the driver must:

1. Stop the Athena query server-side via `StopQueryExecution` (best-effort).
2. Stop the polling loop in `submit_and_wait` with a `Cancelled` ADBC error.
3. Stop an in-progress `AthenaBatchReader` iteration (GetQueryResults path).
4. Stop an in-progress `AthenaParquetReader` / DataFusion task (UNLOAD/Parquet path).

## Dependencies

Add `tokio-util` to `Cargo.toml` with the `sync` feature:

```toml
tokio-util = { version = "0.7", features = ["sync"] }
```

`tokio-util` is already in the Cargo.lock transitively via DataFusion, so this adds no new transitive dependencies.

## New Fields on `AthenaStatement`

Two fields are added directly to `AthenaStatement` (not `AthenaState`, as these are per-statement):

```rust
cancel_token: tokio_util::sync::CancellationToken,
current_query_id: Arc<Mutex<Option<String>>>,
```

- `cancel_token` — a cheap-to-clone, `Send + Sync` cancellation latch compatible with `tokio::select!`.
- `current_query_id` — set immediately after `StartQueryExecution` returns, so `cancel()` can pass it to `StopQueryExecution`. Wrapped in `Arc<Mutex<_>>` to allow sharing with the async task running inside `block_on`.

At the start of each `execute()`, `execute_update()`, and `execute_bulk_ingest()` call, both fields are reset:

```rust
self.cancel_token = CancellationToken::new();
*self.current_query_id.lock().unwrap() = None;
```

This makes the statement safely reusable after cancellation.

## `cancel()` Implementation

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

`StopQueryExecution` errors are silently ignored — the query may have already completed by the time `cancel()` is called (e.g., cancel during result reading), in which case Athena returns a harmless error. The ADBC spec treats cancel as best-effort.

## `submit_and_wait` Changes

### Signature

```rust
async fn submit_and_wait(
    client: &Client,
    output_location: &Option<String>,
    workgroup: &str,
    query: &str,
    cancel_token: &tokio_util::sync::CancellationToken,
    current_query_id: &Arc<Mutex<Option<String>>>,
) -> Result<QueryResult>
```

### After `StartQueryExecution`

Store the query ID immediately after it is returned:

```rust
*current_query_id.lock().unwrap() = Some(query_id.clone());
```

### Poll Loop

Replace `tokio::time::sleep(backoff.next_delay()).await` with a `select!`:

```rust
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
```

`biased` ensures the cancellation branch is always checked first. At most one backoff interval (≤750 ms) elapses before cancellation is noticed.

### Call Sites

All callers of `submit_and_wait` — `execute()`, `execute_update()`, `execute_bulk_ingest()` — pass `&self.cancel_token` and `&self.current_query_id`.

## `AthenaBatchReader` Changes

### New Field

```rust
cancel_token: tokio_util::sync::CancellationToken,
```

Passed through `try_new()`. The caller (the statement) passes a clone of `self.cancel_token`.

### `next()` Change

Wrap the AWS API call in a `select!`:

```rust
let resp_result = self.rt_handle.block_on(async move {
    tokio::select! {
        biased;
        _ = cancel_token.cancelled() => Err(ArrowError::ExternalError(Box::new(
            ErrorHelper::cancelled()
                .context("read query results")
                .message("cancelled")
                .to_adbc()
        ))),
        result = req.send() => result.map_err(|e| {
            ArrowError::ExternalError(format!("get_query_results failed: {e:?}").into())
        }),
    }
});
```

Because `cancel_token` is a clone of the statement's token, calling `cancel()` on the statement fires cancellation in any in-progress `next()` call automatically.

## `AthenaParquetReader` Changes

### Signature

`try_new()` gains a `cancel_token: tokio_util::sync::CancellationToken` parameter.

### Execution Task

Inside the spawned task, the `while let Some(batch) = stream.next().await` loop is replaced with a `select!`:

```rust
loop {
    tokio::select! {
        biased;
        _ = cancel_token.cancelled() => {
            let _ = output_tx.send(Err(ArrowError::ExternalError(Box::new(
                ErrorHelper::cancelled()
                    .context("read UNLOAD results")
                    .message("cancelled")
                    .to_adbc()
            )))).await;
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
```

No changes are needed to `next()` — when the task exits, `block_on(output_rx.recv())` unblocks naturally (either returning the cancellation error or `None` after the channel closes). The existing `Drop` impl already aborts the task handle if the reader is dropped before the channel drains.

## Error Behavior

All cancellation paths return `ErrorHelper::cancelled().to_adbc()`, which sets `ADBC_STATUS_CANCELLED` (status code 20) on the returned error. The context string follows the existing pattern ("could not \<context\>: cancelled").

## Threading Model

`cancel()` is expected to be called from a different thread than `execute()` / `next()`. This is safe because:

- `CancellationToken::cancel()` is `Send + Sync` and wakes tokio waiters across threads.
- `Arc<Mutex<Option<String>>>` provides safe cross-thread access to the query ID.
- The tokio runtime is multi-threaded (`rt-multi-thread`), so the spawned task in `AthenaParquetReader` can make progress while the calling thread is blocked in `block_on`.

## Files Changed

| File | Change |
|---|---|
| `Cargo.toml` | Add `tokio-util` dependency |
| `rust/src/statement.rs` | Add fields; implement `cancel()`; reset fields in execute paths; pass token/arc to all `submit_and_wait` calls and reader constructors |
| `rust/src/batch_reader.rs` | Add `cancel_token` field to `AthenaBatchReader`; wrap API call in `select!` |
| `rust/src/parquet_reader.rs` | Add `cancel_token` param to `try_new()`; add `select!` in execution task stream loop |
