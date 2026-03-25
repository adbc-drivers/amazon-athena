<!-- Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved. -->

# AGENTS.md

## General Guidelines

Use the correct copyright header:

```
Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.
```

Adjust the year and comment syntax for the file.

---

At the end of a task, make sure the following pass:

```
# Fix warnings emitted by Rust compiler
cd rust && cargo build
# Format the code
pre-commit run --all-files
```

## Building the Driver

From the `rust` subdirectory:

```
pixi run make
```

## Testing: Validation Suite

Read the guidance here:

https://raw.githubusercontent.com/adbc-drivers/validation/refs/heads/main/CLAUDE.md
https://raw.githubusercontent.com/adbc-drivers/validation/refs/heads/main/README.md

Ensure the `update-validation-tests` skill is installed. If not, ask your user
to do so.

From the `rust` subdirectory:

List tests:

```
pixi run validate --collect-only
```

Run all tests:

```
pixi run validate
```

Run a subset of tests:

```
pixi run validate -k [PYTEST_FILTER]
```

This command wraps `pytest` and accepts `pytest` CLI arguments.
