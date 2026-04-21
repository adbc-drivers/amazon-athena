# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.
# Design: `athena.workgroup` Option

**Date:** 2026-04-06

## Summary

Add an `athena.workgroup` option that can be set on `AthenaDatabase` before the first
connection is opened. The workgroup is propagated into `AthenaState` and used for all
Athena API calls that accept a `WorkGroup` parameter. It cannot be changed after the
connection is created.

## Storage

| Location | Field | Type | Default |
|---|---|---|---|
| `AthenaDatabase` | `workgroup` | `String` | `"primary"` |
| `AthenaState` | `workgroup` | `String` | `"primary"` (copied from database at connection creation) |

## Option Handling

**Set:**
- `AthenaDatabase::set_option` handles `"athena.workgroup"` — stores a non-empty string value.
- `AthenaState::try_set_option` does **not** handle `"athena.workgroup"`. This means
  attempts to set the option on a connection or statement fall through to the
  unknown-option error, enforcing the database-only constraint.

**Get:**
- `AthenaDatabase::get_option_string` handles `"athena.workgroup"`.
- `AthenaState::try_get_option` handles `"athena.workgroup"` — returns the current
  workgroup string. This surfaces the value from both `AthenaConnection::get_option_string`
  and `AthenaStatement::get_option_string` without extra code in those layers.

## API Call Sites

### `submit_and_wait` (`statement.rs`)

Add a `workgroup: &str` parameter. Pass it via `.work_group(workgroup)` on the
`start_query_execution` builder.

All three callers (`execute()`, `execute_update()`, `execute_bulk_ingest()`) pass
`&self.state.workgroup`.

### `get_info` (`connection.rs`)

Replace the hardcoded `"primary"` string in `.work_group("primary")` with
`&self.state.workgroup`.

## Propagation at Connection Creation

In `AthenaDatabase::new_connection_with_opts`, copy `self.workgroup.clone()` into the
`AthenaState` struct, alongside the existing fields.

## Invariant: Immutable After Connection

Because `workgroup` is absent from `AthenaState::try_set_option`, it is effectively
read-only once the connection is created. The ADBC unknown-option error is returned if
a caller attempts to set it at connection or statement level.

## Design Document Table (DESIGN.md)

Add a row to the "Implemented options" table:

| `athena.workgroup` | database only | Athena workgroup name; default `"primary"` |
