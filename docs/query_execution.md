<!-- Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved. -->

# Query Execution Implementation

Refactor and expand the implementation of query execution.

In statement.rs, we should start query execution and get the query ID. We
should then poll and wait for it to finish. We should use an exponential
backoff with a cap and some jitter when waiting in between polls. Possibly use
logic similar to Google's gax.Backoff.

Do not implement Arrow conversion in statement.rs. Move all of the logic
starting from get_query_results to batch_reader.rs.

Create a reader struct in batch_reader.rs. Give it a copy of the Athena client
and the query ID. It should parse the result set metadata and create Arrow
fields/builders. It should paginate through the result set and convert batches
of data to Arrow format, emitting them.

Define a trait called JsonResultAppender. It should take a Datum from the AWS
SDK and append it to an internal builder. The reader in batch_reader.rs should
construct a Vec of appender implementations based on the result set
metadata. Then for each row feed the datums to the appenders, then "flush"
each appender to get an array, which is then used to make a batch to return to
the user.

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
```
