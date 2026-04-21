# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.
# Design: Replace AthenaParquetReader parallelism with DataFusion

**Date:** 2026-04-15
**Status:** Draft

## Summary

Replace the custom parallel worker machinery in `AthenaParquetReader` with DataFusion's
execution engine. DataFusion handles file listing, schema inference, parallelism, and
row-group decoding; the driver provides the object store and a target schema with
coerced timestamp types.

---

## Motivation

The current implementation in `parquet_reader.rs` contains a bespoke parallel execution
system: a shared work queue, N tokio worker tasks, a bounded mpsc channel with manual
backpressure via `Backoff`, and an `AtomicBool` cancellation flag. This is ~150 lines of
infrastructure that DataFusion already provides, tested at scale.

---

## Design

### Constructor flow (`try_new`)

All setup runs synchronously inside a single `rt_handle.block_on(async { … })`:

1. List Parquet files under the prefix via `list_parquet_metas()` (unchanged — paths are
   still needed for cleanup on drop).
2. Build a `SessionContext` with `SessionConfig::new().with_target_partitions(parallelism)`.
3. Register the caller-supplied `Arc<dyn ObjectStore>` with the context under the S3
   bucket URL (extracted from the prefix string).
4. Build `ListingOptions` with `ParquetFormat::default()` and `with_file_extension("")`
   (UNLOAD files have no `.parquet` suffix).
5. Call `ListingTableConfig::new(url).with_listing_options(opts).infer_schema(&ctx.state()).await`
   — reads one Parquet footer to determine column names and types.
6. Apply `coerce_schema()` to `config.file_schema` to normalise all Timestamp fields to
   `Timestamp(Millisecond, …)`.
7. Call `config.with_schema(coerced_schema)` so DataFusion's built-in
   `DefaultPhysicalExprAdapterFactory` will cast any physical→logical Timestamp unit
   mismatches at row-group decode time (per file, at execution time — no global schema
   coercion pass).
8. Create `ListingTable`, register it as `"t"` in the context.
9. Store the coerced schema in the struct.

After `block_on` returns, spawn a single background tokio task that:

- Calls `ctx.table("t").await?.execute_stream().await?`
- Forwards each `RecordBatch` to the mpsc output channel
- Stops when the channel is closed (consumer dropped) or the stream is exhausted

`try_new()` returns with `schema` populated and the execution task running.

### Struct fields

| Field | Notes |
|---|---|
| `output_rx` | `mpsc::Receiver<Result<RecordBatch, ArrowError>>` — unchanged |
| `schema` | `SchemaRef` — set during `block_on` setup, no oneshot needed |
| `execution_handle` | Single `JoinHandle<()>` replacing `Vec<JoinHandle<()>>` |
| `all_paths` | `Vec<Path>` for S3 cleanup — unchanged |
| `store` | `Arc<dyn ObjectStore>` for cleanup — unchanged |
| `rt_handle` | `Handle` — unchanged |
| `span` | `tracing::Span` — unchanged |

Removed: `worker_handles`, `cancelled`.

### Cancellation and cleanup

`Drop` calls `execution_handle.abort()`, then `block_on`s the handle to await task
exit, then deletes S3 files. Same observable semantics as today.

### `Iterator::next()`

Unchanged: `rt_handle.block_on(self.output_rx.recv())`.

### `RecordBatchReader::schema()`

Unchanged: returns `Arc::clone(&self.schema)`.

---

## Schema coercion strategy

Athena UNLOAD always writes `INT64 TIMESTAMP(MILLIS, …)` in the Parquet file, so
coercion is defensive. The two-layer strategy is:

1. **Config-level** (`coerce_schema` applied to inferred schema + `with_schema`): ensures
   the schema exposed by `RecordBatchReader::schema()` always shows `Timestamp(Millisecond)`.
2. **Execution-level** (DataFusion's `DefaultPhysicalExprAdapterFactory`): if a file
   ever declares a different Timestamp unit, DataFusion inserts a cast expression at
   row-group decode time. No custom `PhysicalExprAdapterFactory` implementation is needed.

---

## Option rename

| Old key | New key |
|---|---|
| `athena.statement.unload_reader_parallelism` | `athena.statement.unload_reader.datafusion.target_partitions` |

Mapped to `SessionConfig::with_target_partitions(n)`. All references in `state.rs`,
`connection.rs`, `statement.rs`, and `DESIGN.md` must be updated.

---

## Dependencies

Add to `rust/Cargo.toml`:

```toml
datafusion = { version = "53.0.0", default-features = false, features = ["parquet"] }
datafusion-catalog-listing = "53.0.0"
datafusion-datasource-parquet = "53.0.0"
url = "2"
```

`datafusion-physical-expr-adapter` is a transitive dependency of `datafusion`; no
explicit entry needed.

No existing dependencies are removed (`parquet` and `object_store` remain — used by
the ingest path and `list_parquet_metas`).

---

## Test changes

Existing unit tests use `object_store::memory::InMemory`. DataFusion's `ListingTableUrl`
requires a registered URL scheme. Tests must:

1. Register the `InMemory` store under a custom scheme (e.g. `memory://test`) using
   `ctx.runtime_env().register_object_store(url, store)`.
2. Write Parquet files to paths under that scheme.
3. Pass the `memory://test/prefix/` URL as the prefix to `try_new`.

Test logic and assertions are otherwise unchanged.

---

## Files changed

| File | Change |
|---|---|
| `rust/src/parquet_reader.rs` | Rewrite: remove `Worker`, work queue, `Backoff` loop, `AtomicBool`; add DataFusion setup in `try_new`, single execution task |
| `rust/src/state.rs` | Rename option key in `try_set_option` / `try_get_option` |
| `rust/Cargo.toml` | Add DataFusion dependencies |
| `docs/DESIGN.md` | Update option table |
