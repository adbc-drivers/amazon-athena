<!-- Copyright (c) 2026 ADBC Drivers Contributors

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

          http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License. -->

# AGENTS.md

Read @docs/DESIGN.md before exploring the source tree. It documents the
module layout, object lifecycle, shared state design, and implemented
options. The "Current Implementation" section at the top is the most
useful starting point.

## General Guidelines

Use this copyright header:

```
Copyright (c) 2026 ADBC Drivers Contributors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

        http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
```

Adjust the year and comment syntax for the file.

---

Do not try to explore my entire filesystem for dependencies. You can usually
use `~/.cargo` for Rust, or the `.pixi` directory inside the repo for Python.

---

`unwrap` and `expect` are strictly forbidden, except in tests.
Prefer `map_err`.

---

When using ErrorHelper to construct errors, use the appropriate error
category, not just `internal`. You may need to match on the error to determine
an appropriate error category.

---

When using ErrorHelper's `.context()`, the argument should be a verb phrase
describing the action that failed, since it gets templated into an error
message like "could not <context>: <message>". For example:
`.context("list data catalogs")`, `.context("parse timestamp value")`. The
`.message()` should then just be the stringified underlying error, not a
redundant "Failed to X" prefix.

For `ErrorHelper::internal()`, which requires a location argument, use the
`driverbase::location!()` macro to automatically capture the file and line
number: `ErrorHelper::internal(driverbase::location!())`.

---

At the end of a task, make sure the following pass:

```
# Fix warnings emitted by Rust compiler
cd rust && cargo build
# Format the code
pre-commit run --all-files
```

Also update the Cargo lockfile. If you are committing, make sure to stage and
include the lockfile updates (if any) in the commit.

---

Some variables may be prefixed with an underscore because they were unused. If
you then use the variable, make sure to rename it without the underscore.

---

Clean up temporary/test files you create after using them, instead of leaving
them behind. Also, prefix them with `temp_` to make the purpose clear.

---

Don't use `matches!` unnecessarily; a chain of `matches!` in an if-else or
with subsequent if statements should just use an actual `match`.

---

Do not commit or stage files unless explicitly requested. Even if you do,
explicitly add files and do not commit or stage temporary files or other files
that happen to be in the repository. Also, make sure you stage the files
before running pre-commit.

---

You generally do not need a Conventional Commits scope in your commits/PR
titles. Use an appropriate category that is accepted by the CI checks
(e.g. feat, fix, test, chore, docs). Commit messages/PR descriptions should
not repeat the PR title (should not repeat the Conventional Commits
header). Commit messages/PR descriptions should be brief, should not list
files changed, should not summarize changes made unless there are significant
design decisions made, should not list tests run or added, must disclose AI
usage via `Generated-by` Git trailer. Motivation/problem should be documented
by the linked GitHub issue already; if there is no issue then a very brief
description of the rationale for the change is acceptable.

---

Comments, commit messages, PR descriptions should almost never reference how
the code was before, because we can already see this in the diff. Comments
should be used sparingly.

---

Athena engine version 3 has two SQL parsers with **different identifier quoting
rules**:

- **DDL (Hive SQL)** — `CREATE TABLE`, `DROP TABLE`, etc.: use **backticks** (`` ` ``).
  Using double-quotes in DDL causes a `MALFORMED_QUERY` error.
- **DML (Trino SQL)** — `SELECT`, `INSERT INTO`, etc.: use **double-quotes** (`"`).
  Using backticks in DML causes a `MALFORMED_QUERY` error.

In the Rust driver (`execute_bulk_ingest`):
- `CREATE EXTERNAL TABLE`, `DROP TABLE` (Hive DDL) → backtick-quoted
- `CREATE TABLE ... AS SELECT` (CTAS, Trino DML), `INSERT INTO` (Trino DML) → double-quoted

In the validation framework (`athena.py`), `quote_one_identifier` returns
double-quotes (for DML), while `drop_table` is overridden to use backticks
(for DDL). Do not "fix" this apparent inconsistency — it is intentional.

Athena DuckDB has the same SQL parser for all queries. This uses DuckDB syntax
and only **double-quotes** to quote identifiers. Using backticks in Athena
DuckDB causes queries to fail.

---

In code-review/when using Superpowers: do NOT include comments in Bash
commands as it breaks Claude Code's permission system. Also do NOT run useless
echo commands that don't do anything else.

## Building the Driver

From the `rust` subdirectory:

```
pixi run make
```

You can use `cargo build` to check if it compiles and if there are warnings,
but you must `pixi run make` before running the validation tests.

## Testing: Unit tests

From the `rust` subdirectory:

```
cargo test
```

Unit tests should cover the public interface of a module, not private functions.
The exception is when a public function’s dependencies (e.g. API clients)
cannot be injected through the public interface. In that case, extract the
logic into a private function that accepts those dependencies as parameters,
and have the public function do only minimal setup before calling it. Tests
may then call the private function directly, passing in mocks or fakes.

Within a test case, use the arrange, act, assert pattern: set up the test
environment, then perform the action, and finally assert the expected outcome.
Tests should test only one thing, but this does not necessarily mean that
there is only one assertion – multiple assertions can be needed to test
different aspects of the expected outcome.

Use descriptive names for test cases. Use the prefix `test_` and describe the
expected behavior. For example `test_default_chain_does_not_accept_access_keys`,
not `test_validate_auth_option_1`. Avoid using "and" in test names – if "and"
is required, the test probably tests more than one thing.

When the tests of a module cover multiple functions, group the tests in modules
named from the function (optionally with a `_test` suffix to avoid shadowing
the function name). Also use modules to further group tests that share a
specific context. For example, instead of many tests with a suffix like
`_when_the_value_is_empty`, group them together in a module called
`when_the_value_is_empty`.

Extract shared setup into helper functions. This keeps individual test bodies
focused on the action and assertion. Use [rstest](https://docs.rs/rstest/latest/rstest/)'s
`#[fixture]` when the setup is non-trivial and used by many tests, and a plain
function otherwise.

Prefer [googletest](https://docs.rs/googletest/latest/googletest/)'s `assert_that!`
over Rust's built in assertion macros.

When mocking the AWS SDK use [aws_smithy_mocks](https://docs.rs/aws-smithy-mocks/latest/aws_smithy_mocks/)
(`mock!`, `mock_client!`, `Rule`, `RuleMode`) to create offline clients for
unit tests that exercise statement execution without network access.

When asserting that a result is `Err`, always assert the error type, status,
code, or message – never use just `assert_that!(res, err(anything()))`.
Functions often return different errors in different conditions, and it's
important that tests fail for the right reasons.

Logging is part of the behaviour of the code, so test it like any other
outcome. Use [tracing-test](https://docs.rs/tracing-test/latest/tracing_test/)
(`#[traced_test]` with `logs_contain` or `logs_assert`) to assert that the
expected message is logged at the expected level with the expected fields, and
that nothing is logged where a log line would be wrong (e.g. a warning for an
expected condition). Make sure error fixtures are built the way the SDK builds
them (e.g. set both the exception's `message` and its `ErrorMetadata`), or the
logged text will not match what users see.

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
