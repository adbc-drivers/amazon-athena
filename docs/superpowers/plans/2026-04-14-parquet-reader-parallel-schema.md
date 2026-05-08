<!-- Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved. -->
# Parallel Footer Reads in AthenaParquetReader — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Remove the sequential per-query schema read in `AthenaParquetReader::try_new` so that each worker reads its own file's Parquet footer in parallel, eliminating several seconds of unparallelizable latency.

**Architecture:** A `tokio::sync::oneshot` channel carries the first-computed coerced schema from whichever worker opens a file first back to `try_new`. Each worker uses `ArrowReaderMetadata::load_async` + `ParquetRecordBatchStreamBuilder::new_with_metadata` so each file's footer is fetched exactly once.

**Tech Stack:** Rust, `parquet` crate (v56), `tokio`, `object_store`

---

## File Map

| File | Change |
|---|---|
| `rust/src/parquet_reader.rs` | Remove sequential schema block; add oneshot channel to `try_new`; add `schema_tx` field to `Worker`; rewrite footer-open logic in `process_file` |

---

### Task 1: Add a failing test that exercises the new parallel schema path

The existing tests use `InMemory` store and a single worker. Add a test with multiple files and multiple workers where the schema contains a `Timestamp` field (to exercise `coerce_schema`). This test will pass after the implementation, but adding it first confirms the test infrastructure is sound.

**Files:**
- Modify: `rust/src/parquet_reader.rs` (tests module)

- [ ] **Step 1: Add test helper that creates a batch with a timestamp column**

In the `#[cfg(test)]` module at the bottom of `parquet_reader.rs`, add after `fn make_batch`:

```rust
fn make_ts_batch(values: &[i64]) -> RecordBatch {
    use arrow_array::TimestampMicrosecondArray;
    let schema = Arc::new(Schema::new(vec![Field::new(
        "ts",
        DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
        false,
    )]));
    RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(TimestampMicrosecondArray::from(values.to_vec()))],
    )
    .unwrap()
}
```

- [ ] **Step 2: Add the failing test**

Add after `test_multiple_files_all_read`:

```rust
#[test]
fn test_schema_coercion_parallel() {
    // Two files with Timestamp(Microsecond) — coerce_schema must downgrade to Millisecond.
    // Uses 2 workers so both race to provide the schema.
    let store = Arc::new(InMemory::new());
    let batch_a = make_ts_batch(&[1_000_000, 2_000_000]);
    let batch_b = make_ts_batch(&[3_000_000, 4_000_000]);

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        store
            .put(
                &Path::from("ts/part-0.parquet"),
                to_parquet_bytes(&batch_a).into(),
            )
            .await
            .unwrap();
        store
            .put(
                &Path::from("ts/part-1.parquet"),
                to_parquet_bytes(&batch_b).into(),
            )
            .await
            .unwrap();
    });

    let reader =
        AthenaParquetReader::try_new(store, rt.handle().clone(), "ts/", 2, 8192).unwrap();

    // Schema must be coerced to Millisecond.
    assert_eq!(
        reader.schema().field(0).data_type(),
        &DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
    );

    let batches: Vec<RecordBatch> = reader.map(|r| r.unwrap()).collect();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 4);
}
```

- [ ] **Step 3: Run the test to confirm it currently passes (schema coercion already works via sequential path)**

```bash
cd rust && cargo test parquet_reader::tests::test_schema_coercion_parallel 2>&1 | tail -5
```

Expected: `test parquet_reader::tests::test_schema_coercion_parallel ... ok`

> Note: this test will continue to pass after the refactor — it is a regression guard.

- [ ] **Step 4: Commit the test**

```bash
git add rust/src/parquet_reader.rs
git commit -m "test: add schema coercion regression test for parallel footer reads"
```

---

### Task 2: Update imports and `Worker` struct

**Files:**
- Modify: `rust/src/parquet_reader.rs`

- [ ] **Step 1: Add `ArrowReaderMetadata` to the existing parquet import line**

Current line (line 12):
```rust
use parquet::arrow::arrow_reader::ArrowReaderOptions;
```

Replace with:
```rust
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
```

- [ ] **Step 2: Add `schema_tx` field to `Worker`**

Current `Worker` struct (around line 205):
```rust
struct Worker {
    store: Arc<dyn ObjectStore>,
    schema: SchemaRef,
    cancelled: Arc<AtomicBool>,
    work_queue: Arc<Mutex<VecDeque<object_store::ObjectMeta>>>,
    output_tx: tokio::sync::mpsc::Sender<std::result::Result<RecordBatch, ArrowError>>,
    batch_size: usize,
}
```

Replace with:
```rust
struct Worker {
    store: Arc<dyn ObjectStore>,
    schema_tx: Arc<std::sync::Mutex<Option<tokio::sync::oneshot::Sender<SchemaRef>>>>,
    cancelled: Arc<AtomicBool>,
    work_queue: Arc<Mutex<VecDeque<object_store::ObjectMeta>>>,
    output_tx: tokio::sync::mpsc::Sender<std::result::Result<RecordBatch, ArrowError>>,
    batch_size: usize,
}
```

Note: the `schema: SchemaRef` field is removed. The coerced schema is now derived per-file inside `process_file`.

- [ ] **Step 3: Verify it compiles (will have errors from `try_new` and `process_file` — that's expected)**

```bash
cd rust && cargo build 2>&1 | grep "^error" | head -20
```

Expected: errors referencing `schema` field and `Worker` construction — that is fine, we fix them in the next tasks.

---

### Task 3: Rewrite `try_new` to use the oneshot channel

**Files:**
- Modify: `rust/src/parquet_reader.rs` (`try_new` method, roughly lines 36–133)

- [ ] **Step 1: Remove the sequential schema-reading block**

Find and remove this block in `try_new` (lines 72–92 approximately):

```rust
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
```

- [ ] **Step 2: Insert the oneshot channel setup in its place**

Immediately after the `work_queue` construction (after the `if object_metas.is_empty()` block), insert:

```rust
        let (schema_tx, schema_rx) = tokio::sync::oneshot::channel::<SchemaRef>();
        let schema_tx = Arc::new(std::sync::Mutex::new(Some(schema_tx)));
```

- [ ] **Step 3: Update the Worker construction to use `schema_tx` instead of `schema`**

Find the worker construction loop (around line 103):

```rust
        for i in 0..parallelism {
            let worker = Worker {
                store: Arc::clone(&store),
                schema: Arc::clone(&schema),
                cancelled: Arc::clone(&cancelled),
                work_queue: Arc::clone(&work_queue),
                output_tx: output_tx.clone(),
                batch_size,
            };
```

Replace with:

```rust
        for i in 0..parallelism {
            let worker = Worker {
                store: Arc::clone(&store),
                schema_tx: Arc::clone(&schema_tx),
                cancelled: Arc::clone(&cancelled),
                work_queue: Arc::clone(&work_queue),
                output_tx: output_tx.clone(),
                batch_size,
            };
```

- [ ] **Step 4: Add the blocking schema receive after the worker spawn loop**

After `drop(_guard);` and before `Ok(Self { ... })`, insert:

```rust
        let schema = rt_handle
            .block_on(schema_rx)
            .map_err(|_| {
                ErrorHelper::io()
                    .context("read Parquet schema")
                    .message("all workers failed before a schema could be read")
                    .to_adbc()
            })?;
```

- [ ] **Step 5: Verify the file compiles (errors in `process_file` are still expected)**

```bash
cd rust && cargo build 2>&1 | grep "^error" | head -20
```

Expected: only errors inside `process_file` referencing the removed `self.schema`.

---

### Task 4: Rewrite `process_file` to use `load_async` + `new_with_metadata`

**Files:**
- Modify: `rust/src/parquet_reader.rs` (`process_file` method, roughly lines 239–265)

- [ ] **Step 1: Replace the existing builder construction block**

Find in `process_file` (the current footer-reading code, roughly lines 242–265):

```rust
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
```

Replace with:

```rust
        let mut reader = ParquetObjectReader::new(Arc::clone(&self.store), meta.location.clone())
            .with_file_size(meta.size as u64);

        // Step 1: load footer (one I/O).
        let arrow_meta =
            match ArrowReaderMetadata::load_async(&mut reader, Default::default()).await {
                Ok(m) => m,
                Err(e) => {
                    let err = ArrowError::ExternalError(format!("{e:?}").into());
                    let _ = self.output_tx.send(Err(err)).await;
                    self.cancelled.store(true, Ordering::Relaxed);
                    return false;
                }
            };

        // Step 2: coerce schema and send to try_new if we're the first worker to do so.
        let coerced = coerce_schema(arrow_meta.schema());
        if let Ok(mut guard) = self.schema_tx.lock() {
            if let Some(tx) = guard.take() {
                let _ = tx.send(Arc::clone(&coerced));
            }
        }

        // Step 3: rebuild metadata with the coerced schema (no second footer fetch).
        let options = ArrowReaderOptions::new().with_schema(coerced);
        let coerced_meta =
            match ArrowReaderMetadata::try_new(Arc::clone(arrow_meta.metadata()), options) {
                Ok(m) => m,
                Err(e) => {
                    let err = ArrowError::ExternalError(format!("{e:?}").into());
                    let _ = self.output_tx.send(Err(err)).await;
                    self.cancelled.store(true, Ordering::Relaxed);
                    return false;
                }
            };

        // Step 4: build stream from cached metadata — no second footer fetch.
        let builder =
            ParquetRecordBatchStreamBuilder::new_with_metadata(reader, coerced_meta)
                .with_batch_size(self.batch_size);
        let mut stream = match builder.build() {
            Ok(s) => s,
            Err(e) => {
                let err = ArrowError::ExternalError(format!("{e:?}").into());
                let _ = self.output_tx.send(Err(err)).await;
                self.cancelled.store(true, Ordering::Relaxed);
                return false;
            }
        };
```

- [ ] **Step 2: Build the crate — expect zero errors**

```bash
cd rust && cargo build 2>&1 | grep "^error"
```

Expected: no output (clean build).

- [ ] **Step 3: Run all parquet_reader unit tests**

```bash
cd rust && cargo test parquet_reader 2>&1 | tail -10
```

Expected:
```
test parquet_reader::tests::test_empty_prefix_returns_error ... ok
test parquet_reader::tests::test_multiple_files_all_read ... ok
test parquet_reader::tests::test_schema_coercion_parallel ... ok
test parquet_reader::tests::test_single_file_roundtrip ... ok

test result: ok. 4 passed; 0 failed
```

- [ ] **Step 4: Run the full build and formatter**

```bash
cd rust && cargo build && cd .. && pre-commit run --all-files 2>&1 | tail -20
```

Expected: all hooks pass.

- [ ] **Step 5: Commit**

```bash
git add rust/src/parquet_reader.rs
git commit -m "perf: parallelize Parquet footer reads in AthenaParquetReader

Remove the sequential schema-reading step from try_new. Each worker now
calls ArrowReaderMetadata::load_async once per file, coerces the schema,
and builds the stream via new_with_metadata (no second footer fetch).
The first worker to open a file sends the coerced schema back to try_new
via a oneshot channel."
```

---

## Self-Review Checklist

- [x] Spec requirement "remove sequential schema-reading block" → Task 3 Step 1
- [x] Spec requirement "oneshot channel in try_new" → Task 3 Steps 2 & 4
- [x] Spec requirement "`load_async` + `try_new` + `new_with_metadata` in process_file" → Task 4 Step 1
- [x] Spec requirement "send coerced schema first-writer-wins" → Task 4 Step 1 (Step 2 in replacement block)
- [x] Spec requirement "remove `schema_start` tracing" → Task 3 Step 1 (removed as part of the block)
- [x] No placeholders, TBDs, or vague steps
- [x] Types consistent: `SchemaRef` throughout, `Arc<std::sync::Mutex<Option<tokio::sync::oneshot::Sender<SchemaRef>>>>` matches in Worker struct definition (Task 2) and try_new (Task 3)
