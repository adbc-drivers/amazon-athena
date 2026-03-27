<!-- Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved. -->

# AGENTS.md

## General Guidelines

Use the correct copyright header:

```
Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.
```

Adjust the year and comment syntax for the file.

---

`unwrap` and `expect` are strictly forbidden. Prefer `map_err`.

---

When using ErrorHelper to construct errors, use the appropriate error
category, not just `internal`. You may need to match on the error to determine
an appropriate error category.

---

At the end of a task, make sure the following pass:

```
# Fix warnings emitted by Rust compiler
cd rust && cargo build
# Format the code
pre-commit run --all-files
```

---

Some variables may be prefixed with an underscore because they were unused. If
you then use the variable, make sure to rename it without the underscore.

---

Clean up temporary/test files you create after using them, instead of leaving
them behind. Also, prefix them with `temp_` to make the purpose clear.

---

Don't use `matches!` unnecessarily; a chain of `matches!` in an if-else or
with subsequent if statements should just use an actual `match`.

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
