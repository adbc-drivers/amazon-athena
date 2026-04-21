# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.
<!-- Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved. -->
# Parallel Parquet Reader Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Rewrite `AthenaParquetReader` to download and decode Parquet files in parallel using a worker pool that feeds `RecordBatch`es into a bounded channel, so `next()` simply pulls from the channel.

**Architecture:** A shared `Arc<Mutex<VecDeque<String>>>` work queue is pre-populated with all S3 keys at construction. `PARALLELISM` (= 2) Tokio tasks each pop keys, download via async S3, parse Parquet in `spawn_blocking`, and send `RecordBatch`es into a bounded `tokio::sync::mpsc` channel. A shared `Arc<AtomicBool>` cancellation flag lets workers stop promptly on error or drop. The consumer (`next()`) calls `rt_handle.block_on(output_rx.recv())`.

**Tech Stack:** Rust, `tokio` (with `"time"` feature), `tokio::sync::mpsc`, `tokio::task::spawn_blocking`, `std::sync::{Arc, Mutex, atomic::AtomicBool}`, `parquet` crate, AWS SDK S3.

---

## File Map

| Action | Path | What changes |
|---|---|---|
| Create | `rust/src/backoff.rs` | New module: `pub(crate) struct Backoff` moved from `statement.rs` |
| Modify | `rust/src/lib.rs` | Add `mod backoff;` |
| Modify | `rust/src/statement.rs` | Remove `Backoff` struct/impl; add `use crate::backoff::Backoff;` |
| Modify | `rust/Cargo.toml` | Add `"time"` to tokio features |
| Modify | `rust/src/parquet_reader.rs` | Full rewrite with parallel worker pool |
| Modify | `docs/DESIGN.md` | Add `backoff.rs` to module table; add Backoff utility section |

---

## Task 1: Extract `Backoff` into `backoff.rs`

**Files:**
- Create: `rust/src/backoff.rs`
- Modify: `rust/src/lib.rs`
- Modify: `rust/src/statement.rs`

- [ ] **Step 1: Create `rust/src/backoff.rs`**

```rust
// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

pub(crate) struct Backoff {
    current: std::time::Duration,
    max: std::time::Duration,
    multiplier: f64,
}

impl Backoff {
    pub(crate) fn new(initial: u64, max: u64, multiplier: f64) -> Self {
        Self {
            current: std::time::Duration::from_millis(initial),
            max: std::time::Duration::from_millis(max),
            multiplier,
        }
    }

    pub(crate) fn next_delay(&mut self) -> std::time::Duration {
        let delay = self.current;
        let next_millis = (delay.as_millis() as f64 * self.multiplier) as u64;
        self.current = std::cmp::min(std::time::Duration::from_millis(next_millis), self.max);

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos();
        let jitter_factor = 0.8 + ((nanos % 401) as f64 / 1000.0);
        let jittered_millis = (delay.as_millis() as f64 * jitter_factor) as u64;

        std::time::Duration::from_millis(jittered_millis)
    }
}
```

- [ ] **Step 2: Register the module in `rust/src/lib.rs`**

Add `mod backoff;` after the existing `mod batch_reader;` line:

```rust
mod backoff;
mod batch_reader;
```

- [ ] **Step 3: Update `rust/src/statement.rs`**

Add this import near the top with the other `use crate::` imports:

```rust
use crate::backoff::Backoff;
```

Remove the `Backoff` struct and its `impl` block from `statement.rs` (lines ~153–181 in the original). The struct definition to delete:

```rust
struct Backoff {
    current: std::time::Duration,
    max: std::time::Duration,
    multiplier: f64,
}

impl Backoff {
    fn new(initial: u64, max: u64, multiplier: f64) -> Self {
        Self {
            current: std::time::Duration::from_millis(initial),
            max: std::time::Duration::from_millis(max),
            multiplier,
        }
    }

    fn next_delay(&mut self) -> std::time::Duration {
        let delay = self.current;
        let next_millis = (delay.as_millis() as f64 * self.multiplier) as u64;
        self.current = std::cmp::min(std::time::Duration::from_millis(next_millis), self.max);

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos();
        let jitter_factor = 0.8 + ((nanos % 401) as f64 / 1000.0);
        let jittered_millis = (delay.as_millis() as f64 * jitter_factor) as u64;

        std::time::Duration::from_millis(jittered_millis)
    }
}
```

- [ ] **Step 4: Verify compilation**

```bash
cd rust && cargo build
```

Expected: compiles with no errors. Warnings about unused imports are OK at this stage.

- [ ] **Step 5: Commit**

```bash
git add rust/src/backoff.rs rust/src/lib.rs rust/src/statement.rs
git commit -m "refactor: move Backoff into shared backoff.rs module"
```

---

## Task 2: Add tokio `"time"` feature

**Files:**
- Modify: `rust/Cargo.toml`

- [ ] **Step 1: Update tokio dependency in `rust/Cargo.toml`**

Change:
```toml
tokio = { version = "1.50.0", features = ["rt", "macros", "rt-multi-thread"] }
```

To:
```toml
tokio = { version = "1.50.0", features = ["rt", "macros", "rt-multi-thread", "time"] }
```

- [ ] **Step 2: Verify compilation**

```bash
cd rust && cargo build
```

Expected: compiles cleanly.

- [ ] **Step 3: Commit**

```bash
git add rust/Cargo.toml
git commit -m "chore: add tokio time feature for timeout support"
```

---

## Task 3: Rewrite `parquet_reader.rs` with parallel workers

**Files:**
- Modify: `rust/src/parquet_reader.rs`

- [ ] **Step 1: Replace the contents of `rust/src/parquet_reader.rs`**

```rust
// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

use crate::backoff::Backoff;
use crate::error::ErrorHelper;
use adbc_core::error::Result;
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef, TimeUnit};
use driverbase::error::ErrorHelper as _;
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::runtime::Handle;
use tokio::task::JoinHandle;

/// Number of parallel download+parse workers. Hard-coded for now; wire to
/// `athena.parquet.download_concurrency` when exposing as an option.
const PARALLELISM: usize = 2;

/// A RecordBatchReader that downloads and decodes Parquet files written by an
/// Athena UNLOAD query in parallel, feeding decoded batches into a bounded
/// channel. `next()` simply receives from that channel.
pub(crate) struct AthenaParquetReader {
    output_rx: tokio::sync::mpsc::Receiver<std::result::Result<RecordBatch, ArrowError>>,
    schema: SchemaRef,
    worker_handles: Vec<JoinHandle<()>>,
    cancelled: Arc<AtomicBool>,
    /// All keys — used for S3 cleanup on drop.
    all_keys: Vec<String>,
    bucket: String,
    s3_client: aws_sdk_s3::Client,
    rt_handle: Handle,
    /// Worker count. Currently always PARALLELISM; kept as a field so a future
    /// option can wire directly to it.
    #[allow(dead_code)]
    parallelism: usize,
}

impl AthenaParquetReader {
    /// Create a new reader by listing Parquet files under the given S3 prefix.
    /// Reads the schema from the first file, then spawns worker tasks.
    pub(crate) fn try_new(
        s3_client: aws_sdk_s3::Client,
        rt_handle: Handle,
        bucket: String,
        prefix: String,
    ) -> Result<Self> {
        let keys = rt_handle.block_on(list_parquet_keys(&s3_client, &bucket, &prefix))?;

        if keys.is_empty() {
            return Err(ErrorHelper::internal(driverbase::location!())
                .context("read UNLOAD output")
                .message(format!(
                    "no Parquet files found under UNLOAD prefix (bucket={}, prefix={})",
                    bucket, prefix
                ))
                .to_adbc());
        }

        // Read the first file to discover the schema, then coerce timestamp
        // fields to millisecond precision (Athena's actual precision).
        let first_bytes = rt_handle.block_on(download_s3_object(&s3_client, &bucket, &keys[0]))?;
        let probe =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(first_bytes.clone()))
                .map_err(|e| {
                    ErrorHelper::io()
                        .context("read Parquet schema")
                        .message(format!("{e}"))
                        .to_adbc()
                })?;
        let schema = coerce_schema(&probe.schema().clone());

        let parallelism = PARALLELISM;
        let cancelled = Arc::new(AtomicBool::new(false));

        // Pre-populate the work queue with all keys. Workers pop under a brief
        // lock, never held across an .await point.
        let work_queue: Arc<Mutex<VecDeque<String>>> =
            Arc::new(Mutex::new(keys.iter().cloned().collect()));

        // Bounded output channel: allows each worker to stay ~1 file ahead
        // without unbounded memory growth.
        let (output_tx, output_rx) = tokio::sync::mpsc::channel(parallelism * 2);

        let mut worker_handles = Vec::with_capacity(parallelism);
        for _ in 0..parallelism {
            let worker = Worker {
                s3_client: s3_client.clone(),
                schema: Arc::clone(&schema),
                cancelled: Arc::clone(&cancelled),
                work_queue: Arc::clone(&work_queue),
                output_tx: output_tx.clone(),
                bucket: bucket.clone(),
            };
            worker_handles.push(rt_handle.spawn(worker.run()));
        }

        Ok(Self {
            output_rx,
            schema,
            worker_handles,
            cancelled,
            all_keys: keys,
            bucket,
            s3_client,
            rt_handle,
            parallelism,
        })
    }

    /// Best-effort cleanup: delete all UNLOAD output files from S3.
    fn cleanup(&self) {
        if self.all_keys.is_empty() {
            return;
        }

        let _ = self.rt_handle.block_on(async {
            for key in &self.all_keys {
                let _ = self
                    .s3_client
                    .delete_object()
                    .bucket(&self.bucket)
                    .key(key)
                    .send()
                    .await;
            }
        });
    }
}

impl Drop for AthenaParquetReader {
    fn drop(&mut self) {
        // Signal workers to stop, then abort their handles.
        self.cancelled.store(true, Ordering::Relaxed);
        for handle in &self.worker_handles {
            handle.abort();
        }

        // Run S3 cleanup while workers are winding down.
        self.cleanup();

        // Wait for all workers to fully exit before returning.
        let handles = std::mem::take(&mut self.worker_handles);
        let _ = self.rt_handle.block_on(async {
            for handle in handles {
                let _ = handle.await;
            }
        });
    }
}

impl Iterator for AthenaParquetReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.rt_handle.block_on(self.output_rx.recv())
    }
}

impl RecordBatchReader for AthenaParquetReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

// ---------------------------------------------------------------------------
// Worker
// ---------------------------------------------------------------------------

struct Worker {
    s3_client: aws_sdk_s3::Client,
    schema: SchemaRef,
    cancelled: Arc<AtomicBool>,
    work_queue: Arc<Mutex<VecDeque<String>>>,
    output_tx: tokio::sync::mpsc::Sender<std::result::Result<RecordBatch, ArrowError>>,
    bucket: String,
}

impl Worker {
    async fn run(self) {
        loop {
            // Pop the next key under a brief lock — never held across .await.
            let key = {
                let mut queue = self.work_queue.lock().expect("work queue poisoned");
                queue.pop_front()
            };
            let Some(key) = key else { break };

            if self.cancelled.load(Ordering::Relaxed) {
                break;
            }

            // S3 download (async I/O).
            let download_start = Instant::now();
            let file_bytes =
                match download_s3_object(&self.s3_client, &self.bucket, &key).await {
                    Ok(b) => {
                        tracing::debug!(
                            key = %key,
                            bytes = b.len(),
                            elapsed_ms = download_start.elapsed().as_millis(),
                            "parquet file downloaded",
                        );
                        b
                    }
                    Err(e) => {
                        let err = ArrowError::ExternalError(format!("{e:?}").into());
                        let _ = self.output_tx.send(Err(err)).await;
                        self.cancelled.store(true, Ordering::Relaxed);
                        break;
                    }
                };

            // Parquet parsing is CPU-bound: run on a blocking thread so we
            // don't stall the async executor.
            let schema = Arc::clone(&self.schema);
            let batches = match tokio::task::spawn_blocking(move || {
                let reader =
                    open_parquet_reader(bytes::Bytes::from(file_bytes), &schema).map_err(|e| {
                        ArrowError::ExternalError(format!("{e:?}").into())
                    })?;
                reader.collect::<std::result::Result<Vec<_>, ArrowError>>()
            })
            .await
            {
                Ok(Ok(batches)) => batches,
                Ok(Err(e)) => {
                    let _ = self.output_tx.send(Err(e)).await;
                    self.cancelled.store(true, Ordering::Relaxed);
                    break;
                }
                Err(join_err) => {
                    let err = ArrowError::ExternalError(format!("{join_err}").into());
                    let _ = self.output_tx.send(Err(err)).await;
                    self.cancelled.store(true, Ordering::Relaxed);
                    break;
                }
            };

            // Send each batch into the output channel with backoff-based
            // timeout so we can poll the cancellation flag while the channel
            // is full.
            for batch in batches {
                let mut backoff = Backoff::new(10, 500, 2.0);
                let mut to_send = Ok(batch);
                loop {
                    if self.cancelled.load(Ordering::Relaxed) {
                        return;
                    }
                    match self.output_tx.try_send(to_send) {
                        Ok(()) => break,
                        Err(tokio::sync::mpsc::error::TrySendError::Full(val)) => {
                            to_send = val;
                            tokio::time::sleep(backoff.next_delay()).await;
                        }
                        Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => return,
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers (unchanged from serial implementation)
// ---------------------------------------------------------------------------

/// Coerce any Timestamp fields with non-Millisecond resolution to Millisecond,
/// since Athena timestamps have millisecond precision regardless of what the
/// Parquet file metadata says.
fn coerce_schema(schema: &SchemaRef) -> SchemaRef {
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|f| match f.data_type() {
            DataType::Timestamp(unit, tz) if *unit != TimeUnit::Millisecond => Arc::new(
                Field::new(
                    f.name(),
                    DataType::Timestamp(TimeUnit::Millisecond, tz.clone()),
                    f.is_nullable(),
                )
                .with_metadata(f.metadata().clone()),
            ),
            _ => Arc::clone(f),
        })
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// Open a Parquet file with the given Arrow schema override.
fn open_parquet_reader(
    data: bytes::Bytes,
    schema: &SchemaRef,
) -> Result<parquet::arrow::arrow_reader::ParquetRecordBatchReader> {
    let options = ArrowReaderOptions::new().with_schema(Arc::clone(schema));
    let builder =
        ParquetRecordBatchReaderBuilder::try_new_with_options(data, options).map_err(|e| {
            ErrorHelper::io()
                .context("read Parquet file")
                .message(format!("{e}"))
                .to_adbc()
        })?;
    builder.build().map_err(|e| {
        ErrorHelper::io()
            .context("build Parquet reader")
            .message(format!("{e}"))
            .to_adbc()
    })
}

/// List all S3 keys under the given prefix.
async fn list_parquet_keys(
    s3_client: &aws_sdk_s3::Client,
    bucket: &str,
    prefix: &str,
) -> Result<Vec<String>> {
    let mut keys = Vec::new();
    let mut continuation_token: Option<String> = None;

    loop {
        let mut req = s3_client.list_objects_v2().bucket(bucket).prefix(prefix);

        if let Some(token) = &continuation_token {
            req = req.continuation_token(token);
        }

        let resp = req.send().await.map_err(|e| {
            ErrorHelper::io()
                .context("list UNLOAD output files")
                .message(format!("{e:?}"))
                .to_adbc()
        })?;

        for obj in resp.contents() {
            if let Some(key) = obj.key() {
                keys.push(key.to_string());
            }
        }

        if resp.is_truncated() == Some(true) {
            continuation_token = resp.next_continuation_token().map(|s| s.to_string());
        } else {
            break;
        }
    }

    Ok(keys)
}

/// Download an S3 object into memory.
async fn download_s3_object(
    s3_client: &aws_sdk_s3::Client,
    bucket: &str,
    key: &str,
) -> Result<Vec<u8>> {
    let resp = s3_client
        .get_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .map_err(|e| {
            ErrorHelper::io()
                .context("download UNLOAD Parquet file")
                .message(format!("{e:?}"))
                .to_adbc()
        })?;

    let body = resp.body.collect().await.map_err(|e| {
        ErrorHelper::io()
            .context("read UNLOAD Parquet file body")
            .message(format!("{e}"))
            .to_adbc()
    })?;

    Ok(body.into_bytes().to_vec())
}
```

- [ ] **Step 2: Verify compilation**

```bash
cd rust && cargo build
```

Expected: compiles cleanly. If you see a warning about `parallelism` being unused, the `#[allow(dead_code)]` on the field handles it. If the compiler complains about `Worker` not being `Send`, check that all fields are `Send` (they all should be: `aws_sdk_s3::Client`, `Arc<Schema>`, `Arc<AtomicBool>`, `Arc<Mutex<VecDeque<String>>>`, `tokio::sync::mpsc::Sender`, `String`).

- [ ] **Step 3: Run the full build via pixi**

```bash
cd rust && pixi run make
```

Expected: builds successfully.

- [ ] **Step 4: Run the validation suite**

```bash
cd rust && pixi run validate
```

Expected: all tests pass. The parallel reader produces the same data as the serial reader — only the internal concurrency changes.

- [ ] **Step 5: Commit**

```bash
git add rust/src/parquet_reader.rs
git commit -m "feat: read UNLOAD Parquet files in parallel with worker pool"
```

---

## Task 4: Update `docs/DESIGN.md`

**Files:**
- Modify: `docs/DESIGN.md`

- [ ] **Step 1: Add `backoff.rs` to the module layout table**

Find the module table in the "Module layout" section. Add a row after `error.rs`:

```markdown
| `backoff.rs` | `Backoff` — shared exponential-backoff-with-jitter utility used by all retry/timeout loops |
```

- [ ] **Step 2: Add a "Backoff utility" subsection**

Add the following after the "Async / sync bridge" subsection (before "Option handling"):

```markdown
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
```

- [ ] **Step 3: Verify the document renders correctly**

```bash
cat docs/DESIGN.md | head -80
```

Expected: both the updated table row and the new subsection are visible.

- [ ] **Step 4: Commit**

```bash
git add docs/DESIGN.md
git commit -m "docs: document backoff.rs module and Backoff usage rule"
```

---

## Verification

After all tasks are complete:

- [ ] **Run pre-commit checks**

```bash
cd rust && cargo build && pre-commit run --all-files
```

Expected: no warnings from the compiler, all pre-commit hooks pass.

- [ ] **Run the full validation suite one final time**

```bash
cd rust && pixi run validate
```

Expected: all tests pass.
