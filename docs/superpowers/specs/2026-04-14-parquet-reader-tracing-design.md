# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.
# Parquet Reader Tracing Design

## Overview

Add `tracing` spans and events to `parquet_reader.rs` to make the parallel
UNLOAD read path observable. The design follows the existing patterns in
`batch_reader.rs` and `statement.rs`: `debug_span!` + `_guard = span.enter()`
+ `debug!` events with `elapsed_ms` fields.

## Span structure

```
athena.parquet_reader  (lives for the full reader lifetime)
├── athena.parquet_worker  worker_id=0
└── athena.parquet_worker  worker_id=1
    ...
```

## Changes

### `AthenaParquetReader` struct

Add one field:

```rust
span: tracing::Span,
```

### `try_new`

Create the reader span immediately so all setup events are associated with it.
`num_files` starts as `Empty` and is recorded once the file list is available.

```rust
let span = tracing::debug_span!(
    "athena.parquet_reader",
    parallelism,
    num_files = tracing::field::Empty,
);
let _guard = span.enter();
```

After each `block_on`:

1. `list_parquet_metas` → `span.record("num_files", ...)` then
   `tracing::debug!(elapsed_ms, num_files, "listed UNLOAD files")`
2. Schema read → `tracing::debug!(elapsed_ms, "read Parquet schema")`

Worker spans are created as children and attached to the async future:

```rust
let worker_span = tracing::debug_span!(
    parent: &span,
    "athena.parquet_worker",
    worker_id = i,
);
rt_handle.spawn(worker.run().instrument(worker_span));
```

`use tracing::Instrument;` is added at the top of the file.

### `Iterator::next`

Enter the stored span on each call so `debug!` events are attributed to the
reader span. The guard drops at the end of `next()` — this *exits* the span
(removes it from the current thread) but does not *close* it; the span stays
open until `self.span` is dropped with the reader.

```rust
fn next(&mut self) -> Option<Self::Item> {
    let _guard = self.span.enter();
    let recv_start = std::time::Instant::now();
    let result = self.rt_handle.block_on(self.output_rx.recv());
    tracing::debug!(elapsed_ms = recv_start.elapsed().as_millis(), "received batch");
    result
}
```

### `Worker::process_file`

**Time to first batch** — measured from `process_file` entry to just before
the stream loop (covers footer fetch + `ParquetRecordBatchStreamBuilder` build):

```rust
let file_start = std::time::Instant::now();
// ... reader + builder setup ...
tracing::debug!(
    elapsed_ms = file_start.elapsed().as_millis(),
    path = %meta.location,
    "ready to stream batches",
);
// loop begins
```

**Time per additional batch** — measured from when `stream.next().await` is
called to when it returns:

```rust
let batch_start = std::time::Instant::now();
match stream.next().await {
    Some(Ok(batch)) => {
        tracing::debug!(elapsed_ms = batch_start.elapsed().as_millis(), "decoded batch");
        // ... send logic
    }
    ...
}
```

**Time blocking on send** — measured across the entire backoff retry loop:

```rust
let send_start = std::time::Instant::now();
loop {
    match self.output_tx.try_send(to_send) {
        Ok(()) => {
            tracing::debug!(
                elapsed_ms = send_start.elapsed().as_millis(),
                "sent batch",
            );
            break;
        }
        Err(TrySendError::Full(val)) => { /* backoff sleep */ }
        Err(TrySendError::Closed(_)) => { return false; }
    }
}
```

## No new dependencies

`tracing` 0.1 is already in `Cargo.toml`. Only `use tracing::Instrument;`
needs to be added to the import list.
