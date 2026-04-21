# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.
# Parquet Reader Tracing Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add `tracing` spans and events to `parquet_reader.rs` so the parallel UNLOAD read path is observable with timing for setup, per-worker file processing, batch decoding, and channel send blocking.

**Architecture:** A single `athena.parquet_reader` span lives for the full reader lifetime and is stored in the struct; per-worker `athena.parquet_worker` child spans are attached to the async futures via `.instrument()`; timing events use `elapsed_ms` fields following the existing pattern in `batch_reader.rs`.

**Tech Stack:** Rust, `tracing` 0.1 (already in `Cargo.toml`), `tracing::Instrument` trait.

---

## Files

- Modify: `rust/src/parquet_reader.rs`

---

### Task 1: Add reader-level span to `try_new` and store it in the struct

**Files:**
- Modify: `rust/src/parquet_reader.rs`

- [ ] **Step 1: Add `use tracing::Instrument;` to imports**

At the top of `rust/src/parquet_reader.rs`, add to the existing `use` block:

```rust
use tracing::Instrument;
```

- [ ] **Step 2: Add `span` field to `AthenaParquetReader`**

In the `AthenaParquetReader` struct definition (around line 23), add:

```rust
pub(crate) struct AthenaParquetReader {
    output_rx: tokio::sync::mpsc::Receiver<std::result::Result<RecordBatch, ArrowError>>,
    schema: SchemaRef,
    worker_handles: Vec<JoinHandle<()>>,
    cancelled: Arc<AtomicBool>,
    /// All paths — used for object store cleanup on drop.
    all_paths: Vec<Path>,
    store: Arc<dyn ObjectStore>,
    rt_handle: Handle,
    span: tracing::Span,
}
```

- [ ] **Step 3: Create the span at the top of `try_new` and log setup events**

Replace the body of `try_new` so the span is created first, entered for the duration of setup, setup events are logged after each `block_on`, and the span is stored in the returned struct. The full new body of `try_new`:

```rust
pub(crate) fn try_new(
    store: Arc<dyn ObjectStore>,
    rt_handle: Handle,
    prefix: &str,
    parallelism: usize,
    batch_size: usize,
) -> Result<Self> {
    let span = tracing::debug_span!(
        "athena.parquet_reader",
        parallelism,
        num_files = tracing::field::Empty,
    );
    let _guard = span.enter();

    let list_start = std::time::Instant::now();
    let object_metas = rt_handle.block_on(list_parquet_metas(Arc::clone(&store), prefix))?;
    span.record("num_files", object_metas.len());
    tracing::debug!(
        elapsed_ms = list_start.elapsed().as_millis(),
        num_files = object_metas.len(),
        "listed UNLOAD files",
    );

    if object_metas.is_empty() {
        return Err(ErrorHelper::io()
            .context("read UNLOAD output")
            .message(format!(
                "no Parquet files found under UNLOAD prefix: {}",
                prefix
            ))
            .to_adbc());
    }

    let schema_start = std::time::Instant::now();
    let schema = rt_handle.block_on(async {
        let first_meta = &object_metas[0];
        let first_reader =
            ParquetObjectReader::new(Arc::clone(&store), first_meta.location.clone())
                .with_file_size(first_meta.size as u64);
        let builder: ParquetRecordBatchStreamBuilder<ParquetObjectReader> =
            ParquetRecordBatchStreamBuilder::new(first_reader)
                .await
                .map_err(|e| {
                    ErrorHelper::io()
                        .context("read Parquet schema")
                        .message(format!("{e}"))
                        .to_adbc()
                })?;
        Ok::<_, adbc_core::error::Error>(coerce_schema(builder.schema()))
    })?;
    tracing::debug!(
        elapsed_ms = schema_start.elapsed().as_millis(),
        "read Parquet schema",
    );

    let cancelled = Arc::new(AtomicBool::new(false));

    let work_queue: Arc<Mutex<VecDeque<object_store::ObjectMeta>>> =
        Arc::new(Mutex::new(object_metas.iter().cloned().collect()));

    let (output_tx, output_rx) = tokio::sync::mpsc::channel(parallelism * 2);

    let all_paths: Vec<Path> = object_metas.into_iter().map(|m| m.location).collect();

    let mut worker_handles = Vec::with_capacity(parallelism);
    for i in 0..parallelism {
        let worker = Worker {
            store: Arc::clone(&store),
            schema: Arc::clone(&schema),
            cancelled: Arc::clone(&cancelled),
            work_queue: Arc::clone(&work_queue),
            output_tx: output_tx.clone(),
            batch_size,
        };
        let worker_span = tracing::debug_span!(
            parent: &span,
            "athena.parquet_worker",
            worker_id = i,
        );
        worker_handles.push(rt_handle.spawn(worker.run().instrument(worker_span)));
    }

    // Drop the guard before moving `span` into the struct.
    // `Entered<'_>` borrows `span`, so it must be released first.
    drop(_guard);

    Ok(Self {
        output_rx,
        schema,
        worker_handles,
        cancelled,
        all_paths,
        store,
        rt_handle,
        span,
    })
}
```

- [ ] **Step 4: Verify it compiles**

```bash
cd rust && cargo build 2>&1 | head -40
```

Expected: no errors (warnings about unused `Instrument` import are fine if workers aren't instrumented yet, but there should be none since `.instrument()` is already called above).

- [ ] **Step 5: Commit**

```bash
cd rust && git add src/parquet_reader.rs
git commit -m "feat: add athena.parquet_reader span and setup timing events"
```

---

### Task 2: Add timing to `Iterator::next`

**Files:**
- Modify: `rust/src/parquet_reader.rs`

- [ ] **Step 1: Rewrite `Iterator::next` to enter the span and time the blocking receive**

Replace the `next` method (around line 156):

```rust
fn next(&mut self) -> Option<Self::Item> {
    let _guard = self.span.enter();
    let recv_start = std::time::Instant::now();
    let result = self.rt_handle.block_on(self.output_rx.recv());
    tracing::debug!(
        elapsed_ms = recv_start.elapsed().as_millis(),
        "received batch",
    );
    result
}
```

- [ ] **Step 2: Verify it compiles**

```bash
cd rust && cargo build 2>&1 | head -40
```

Expected: no errors.

- [ ] **Step 3: Commit**

```bash
cd rust && git add src/parquet_reader.rs
git commit -m "feat: log elapsed_ms on each blocking batch receive"
```

---

### Task 3: Add timing events to `Worker::process_file`

**Files:**
- Modify: `rust/src/parquet_reader.rs`

- [ ] **Step 1: Rewrite `process_file` with all three timing points**

Replace the full `process_file` method:

```rust
async fn process_file(&self, meta: object_store::ObjectMeta) -> bool {
    let file_start = std::time::Instant::now();

    let options = ArrowReaderOptions::new().with_schema(Arc::clone(&self.schema));
    let reader = ParquetObjectReader::new(Arc::clone(&self.store), meta.location.clone())
        .with_file_size(meta.size as u64);
    let builder: ParquetRecordBatchStreamBuilder<ParquetObjectReader> =
        match ParquetRecordBatchStreamBuilder::new_with_options(reader, options).await {
            Ok(b) => b,
            Err(e) => {
                let err = ArrowError::ExternalError(format!("{e:?}").into());
                let _ = self.output_tx.send(Err(err)).await;
                self.cancelled.store(true, Ordering::Relaxed);
                return false;
            }
        };

    let builder = builder.with_batch_size(self.batch_size);
    let mut stream = match builder.build() {
        Ok(s) => s,
        Err(e) => {
            let err = ArrowError::ExternalError(format!("{e:?}").into());
            let _ = self.output_tx.send(Err(err)).await;
            self.cancelled.store(true, Ordering::Relaxed);
            return false;
        }
    };

    tracing::debug!(
        elapsed_ms = file_start.elapsed().as_millis(),
        path = %meta.location,
        "ready to stream batches",
    );

    loop {
        if self.cancelled.load(Ordering::Relaxed) {
            return false;
        }
        let batch_start = std::time::Instant::now();
        match stream.next().await {
            None => break,
            Some(Err(e)) => {
                let err = ArrowError::ExternalError(format!("{e:?}").into());
                let _ = self.output_tx.send(Err(err)).await;
                self.cancelled.store(true, Ordering::Relaxed);
                return false;
            }
            Some(Ok(batch)) => {
                tracing::debug!(
                    elapsed_ms = batch_start.elapsed().as_millis(),
                    "decoded batch",
                );
                let mut backoff = Backoff::new(10, 500, 2.0);
                let mut to_send = Ok(batch);
                let send_start = std::time::Instant::now();
                loop {
                    if self.cancelled.load(Ordering::Relaxed) {
                        return false;
                    }
                    match self.output_tx.try_send(to_send) {
                        Ok(()) => {
                            tracing::debug!(
                                elapsed_ms = send_start.elapsed().as_millis(),
                                "sent batch",
                            );
                            break;
                        }
                        Err(tokio::sync::mpsc::error::TrySendError::Full(val)) => {
                            to_send = val;
                            tokio::time::sleep(backoff.next_delay()).await;
                        }
                        Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                            return false;
                        }
                    }
                }
            }
        }
    }
    true
}
```

- [ ] **Step 2: Verify it compiles with no warnings**

```bash
cd rust && cargo build 2>&1 | head -40
```

Expected: no errors, no warnings.

- [ ] **Step 3: Run the unit tests**

```bash
cd rust && cargo test --lib parquet_reader 2>&1
```

Expected: all three tests pass (`test_single_file_roundtrip`, `test_multiple_files_all_read`, `test_empty_prefix_returns_error`).

- [ ] **Step 4: Run pre-commit checks**

```bash
cd /home/lidavidm/Code/adbc-drivers/athena && pre-commit run --all-files 2>&1
```

Expected: all hooks pass.

- [ ] **Step 5: Commit**

```bash
cd rust && git add src/parquet_reader.rs
git commit -m "feat: add per-worker timing events to process_file (first batch, decode, send)"
```
