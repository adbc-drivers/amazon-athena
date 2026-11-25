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

# Query Execution Implementation

Refactor and expand the implementation of query execution.

In `statement.rs`, we start query execution and get the query ID. We
then poll and wait for it to finish. We use an exponential
backoff with a cap and some jitter when waiting in between polls. This is implemented via a `Backoff` struct.

We also support both `execute` (which returns a `RecordBatchReader`) and `execute_update` (which executes DDL/DML like `CREATE EXTERNAL TABLE` and `INSERT INTO` without returning a result set reader). The query configuration propagates dynamically parsed driver options like `athena.statement.output_location`.

Arrow conversion has been entirely moved to `batch_reader.rs`.

`AthenaBatchReader` in `batch_reader.rs` maintains a copy of the Athena client
and the query ID. It parses the result set metadata upon initialization to correctly map Athena strings and underlying data representations into respective Arrow fields/builders (dynamically supporting integers, strings, decimals extracted with precision/scale, booleans, floating points, dates, binary data, etc.). It paginates through the result set sequentially and converts pages of rows into Arrow format, emitting them cleanly.

It uses a trait called `JsonResultAppender`. It takes a `Datum` from the AWS
SDK and appends it to an internal vector natively. The reader in `batch_reader.rs` constructs a `Vec` of `Box<dyn JsonResultAppender + Send>` implementations dynamically based on the column schemas in the `result_set_metadata`. For each row, the data is pushed onto the appenders, which are eventually flushed at the end of the batch payload to formulate final Arrays, constructing the `RecordBatch` object returned directly to the user.

To test your work: in the `rust` subdirectory:

```
# Ensure it compiles
cargo build
```

```
# Re-build the driver
pixi run make
```

```
# Test that simple SELECT queries work
pixi run validate -k type/literal

# Test broader DDL and DML operations
pixi run validate -k type/select
```
