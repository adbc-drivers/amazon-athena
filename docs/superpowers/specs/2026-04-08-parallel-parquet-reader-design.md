# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.
<!-- Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved. -->
# Parallel Parquet Reader Design

**Date:** 2026-04-08
**Status:** Approved

## Overview

Update `AthenaParquetReader` to download and decode Parquet files in parallel
using a small worker pool, feeding decoded `RecordBatch`es into a bounded channel.
`Iterator::next()` simply pulls from the channel, hiding all concurrency from callers.

## Motivation

The current implementation downloads and parses Parquet files sequentially: the
next S3 download only starts after the previous file is fully parsed and all its
batches have been consumed. For queries with many UNLOAD output files, this leaves
the S3 download bandwidth and CPU largely idle while the caller processes batches.

## Design

### New Module: `backoff.rs`

Move the `Backoff` struct from `statement.rs` into a new `backoff.rs` module,
making it `pub(crate)`. All retry/timeout loops in the driver must use this
shared utility. See the [Backoff](#backoff-utility) section below.

### `AthenaParquetReader` Struct

**Removed fields** (no longer needed on the struct):
- `pending_keys`, `current_reader`, `s3_client` (moved into workers)

**New/changed fields:**

| Field | Type | Purpose |
|---|---|---|
| `output_rx` | `tokio::sync::mpsc::Receiver<Result<RecordBatch, ArrowError>>` | Consumer end of the output channel |
| `schema` | `SchemaRef` | Unchanged |
| `worker_handles` | `Vec<tokio::task::JoinHandle<()>>` | Kept alive so workers aren't dropped early |
| `cancelled` | `Arc<AtomicBool>` | Shared cancellation flag |
| `all_keys` | `Vec<String>` | For S3 cleanup on drop |
| `bucket` | `String` | For S3 cleanup on drop |
| `s3_client` | `aws_sdk_s3::Client` | For S3 cleanup on drop |
| `rt_handle` | `tokio::runtime::Handle` | For `block_on` in `next()` and `Drop` |
| `parallelism` | `usize` | Worker count (currently 2; ready to expose as option) |

### Construction (`try_new`)

1. List all S3 keys under the prefix (unchanged).
2. Download the first file and probe its schema (unchanged).
3. Create `cancelled: Arc<AtomicBool>` initialised to `false`.
4. Create a **work queue** `Arc<Mutex<VecDeque<String>>>` pre-populated with all
   keys (using `std::sync::Mutex` — the lock is only held briefly to pop a key,
   never across an `.await` point).
5. Create a bounded **output channel** with capacity = `parallelism * 2`.
6. Spawn `parallelism` Tokio tasks (see Worker Task below).
7. Store the `JoinHandle`s, `output_rx`, `cancelled`, and cleanup fields.

### Worker Task

Each worker receives `Arc` clones of `s3_client`, `schema`, `cancelled`, and
`work_queue` (`Arc<Mutex<VecDeque<String>>>`), plus an output-channel sender
(`tokio::sync::mpsc::Sender`).

```
loop:
    let key = { work_queue.lock().pop_front() }   // lock held only for this pop
    let Some(key) = key else { break }             // queue empty → worker exits
    if cancelled → break

    // S3 download (async I/O)
    match download_s3_object(&s3_client, &bucket, &key).await:
        Err(e) → send Err(e) into output; set cancelled; break
        Ok(bytes) → ...

    // Parquet parsing (CPU-bound, off the async executor)
    match spawn_blocking(|| open_and_read_all_batches(bytes, schema)).await:
        Err(e) → send Err(e) into output; set cancelled; break
        Ok(batches) → ...

    // Send each batch with backoff-based timeout
    for batch in batches:
        let mut backoff = Backoff::new(10, 500, 2.0)
        loop:
            if cancelled → return
            match timeout(backoff.next_delay(), output_tx.send(Ok(batch))).await:
                Ok(Ok(())) → break          // sent successfully
                Ok(Err(_)) → return         // output channel closed (reader dropped)
                Err(_timeout) → continue    // timed out; backoff increases, re-check cancelled
```

The `spawn_blocking` closure calls `open_parquet_reader` (existing helper) and
collects all `RecordBatch`es from the resulting reader into a `Vec`. The schema
`Arc` is cloned into the closure.

### `Iterator::next()`

```rust
fn next(&mut self) -> Option<Self::Item> {
    match self.rt_handle.block_on(self.output_rx.recv()) {
        Some(result) => Some(result),
        None => None,  // all senders dropped → end of stream
    }
}
```

### `Drop`

```
1. cancelled.store(true, Relaxed)    // signal workers to stop promptly
2. for handle in &worker_handles: handle.abort()
3. block_on(cleanup_s3())            // runs concurrently with worker wind-down
4. block_on(join_all(&worker_handles))  // wait for all workers to exit
```

Step 3 (S3 deletion) and step 4 (waiting for workers) overlap in wall time,
since the workers are already aborting while S3 deletes are in flight.

### Channel Capacities

| Channel | Capacity | Rationale |
|---|---|---|
| Work queue | `key_count` | `Arc<Mutex<VecDeque>>` pre-populated at construction; workers pop under a brief lock |
| Output channel | `parallelism * 2` | Allows each worker to stay 1–2 files ahead without unbounded buffering |

### Error Propagation

- The first worker to encounter an error sends `Err(ArrowError)` into the output
  channel and sets `cancelled = true`.
- Other workers see `cancelled` and exit before starting new I/O or sending
  more batches.
- Only one error reaches the caller (the rest are suppressed by early exit).
  This matches the serial behaviour where a single bad file terminates the stream.

## Backoff Utility

`Backoff` (moved to `backoff.rs`, `pub(crate)`) is used for all retry/timeout
loops in the driver. Construction:

```rust
Backoff::new(initial_ms: u64, max_ms: u64, multiplier: f64)
```

`next_delay()` returns the current delay with ±20% jitter (derived from
`SystemTime` nanoseconds), then advances the internal delay by `multiplier`,
capped at `max_ms`.

**Rule:** Any new timeout or retry loop added to the driver must use `Backoff`,
not a fixed `sleep` duration.

## `Cargo.toml` Changes

Add `"time"` to the tokio features list (required for `tokio::time::timeout`):

```toml
tokio = { version = "1.50.0", features = ["rt", "macros", "rt-multi-thread", "time"] }
```

## Configuration

`parallelism` is currently hard-coded to `2`. The field is already present on
the struct so that a future `athena.parquet.download_concurrency` option can
wire directly to it without structural changes.

## Testing

- Existing validation suite covers end-to-end UNLOAD query correctness; no
  schema or data changes are made so these tests continue to pass unchanged.
- Manual testing: queries returning multiple UNLOAD output files should observe
  reduced wall time proportional to the number of workers.
