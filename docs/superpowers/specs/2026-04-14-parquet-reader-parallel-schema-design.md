# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.
# Design: Parallel Footer Reads in AthenaParquetReader

**Date:** 2026-04-14
**Status:** Approved

## Problem

`AthenaParquetReader::try_new` currently has a sequential blocking step that reads the
Parquet footer from the first file in the UNLOAD output to extract the Arrow schema.
This step completes before any worker is spawned, adding several seconds of unparallelizable
latency. Additionally, file[0]'s footer is fetched twice: once in this sequential step, and
again inside the first worker's `new_with_options` call.

## Goal

Remove the sequential schema-reading step. Each worker reads its own file's footer once,
coerces the schema, and streams batches — all in parallel. The first worker to open a file
sends the coerced schema back to `try_new` via a oneshot channel.

## Design

### `try_new` changes

Remove the sequential `rt_handle.block_on(async { ParquetRecordBatchStreamBuilder::new ... })`
block that reads the schema from `object_metas[0]`.

Replace it with a oneshot channel:

```rust
let (schema_tx, schema_rx) = tokio::sync::oneshot::channel::<SchemaRef>();
let schema_tx = Arc::new(std::sync::Mutex::new(Some(schema_tx)));
```

Pass `schema_tx` into each `Worker`. After spawning all workers, block on the receiver:

```rust
let schema = rt_handle.block_on(schema_rx).map_err(|_| {
    ErrorHelper::io()
        .context("read Parquet schema")
        .message("all workers failed before a schema could be read")
        .to_adbc()
})?;
```

`try_new` still returns only after a schema is known, but now that wait is overlapped with
all workers racing to open their first file.

### `Worker` changes

Add field:
```rust
schema_tx: Arc<std::sync::Mutex<Option<tokio::sync::oneshot::Sender<SchemaRef>>>>
```

In `process_file`, replace `ParquetRecordBatchStreamBuilder::new_with_options` with a
three-step pattern that reads the footer exactly once per file:

1. **Load footer** via `ArrowReaderMetadata::load_async(&mut reader, Default::default())`
2. **Coerce schema** from the loaded metadata; send it through the oneshot if not already sent
   (first-writer-wins via `Mutex<Option<Sender>>`; subsequent workers just drop their copy)
3. **Rebuild metadata** with the coerced schema via
   `ArrowReaderMetadata::try_new(arc_parquet_meta, ArrowReaderOptions::new().with_schema(coerced))`
4. **Build stream** via `ParquetRecordBatchStreamBuilder::new_with_metadata(reader, coerced_meta)` —
   no second footer fetch

### Tracing

The `schema_start` / "read Parquet schema" timing log in `try_new` is removed along with the
sequential block. Worker timing is unchanged: `file_start` already measures the time from
work-queue pop to "ready to stream batches," which now includes the footer read.

## Trade-offs

- Schema coercion (`coerce_schema`) runs once per file rather than once total. This is
  negligible CPU work compared to S3 I/O.
- All files are assumed to have the same schema (guaranteed by Athena UNLOAD). The first
  schema returned by any worker is used; diverging schemas would cause downstream Arrow errors
  (same behavior as today).
- Error path: if every worker fails before sending a schema, `schema_rx.await` returns
  `RecvError`, which is converted to an IO error. Worker errors also propagate through
  `output_tx` to the caller.
