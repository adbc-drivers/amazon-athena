---
# Copyright (c) 2026 ADBC Drivers Contributors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
{}
---

{{ cross_reference|safe }}
# Amazon Athena Driver {{ version }}

{{ heading|safe }}

This driver provides access to [Amazon Athena][athena] (commonly referred to
as just "Athena").

:::{note}
This project is not affiliated with Amazon.
:::

## Installation & Quickstart

:::{important}
This driver is available from Columnar's private driver registry. Before
installing it, create an account at
[cloud.columnar.tech](https://cloud.columnar.tech) and click to activate
a 14-day free trial. Then authenticate to the registry:

```bash
dbc auth login
```
:::

The driver can be installed with [dbc](https://docs.columnar.tech/dbc):

```bash
dbc install athena
```

## Connecting

No connection string is necessary to use the driver. Instead, make sure you are authenticated with AWS, and provide a path in S3 for where query results should be stored.

```python
from adbc_driver_manager import dbapi

dbapi.connect(
    driver="athena", db_kwargs={"athena.output_location": "s3://my-example-bucket/"}
)
```

Note: The example above is for Python using the [adbc-driver-manager](https://pypi.org/project/adbc-driver-manager) package but the process will be similar for other driver managers.  See [adbc-quickstarts](https://github.com/columnar-tech/adbc-quickstarts).

## Connection String Format

Athena URI syntax:

```
athena://[Workgroup]
```

Components:

- `Scheme`: `athena://` (required)
- `Workgroup`: Athena workgroup name (optional, defaults to `primary`)

Examples:

- `athena://` (connects using the `primary` workgroup)
- `athena://my-workgroup` (connects using `my-workgroup`)

The URI sets the workgroup. All other connection options (AWS credentials,
S3 locations, execution mode, etc.) must be supplied as separate driver
options. Options provided alongside the URI take precedence over values
derived from it — for example, setting both `athena://my-workgroup` and
`athena.workgroup` will use the value from `athena.workgroup`.

```python
from adbc_driver_manager import dbapi

dbapi.connect(
    driver="athena",
    uri="athena://my-workgroup",
    db_kwargs={"athena.output_location": "s3://my-example-bucket/"},
)
```

## Feature & Type Support

{{ features|safe }}

`execute_schema` runs a real Athena query for `SELECT`, `WITH`, `VALUES`,
`TABLE` and UDF (`USING`) statements: the statement is wrapped in
`SELECT * FROM (...) LIMIT 0` and only its result metadata is read, so it is
expected to scan no data, but each call still takes an Athena round trip and
counts toward the account's query quotas. `SHOW`, `EXPLAIN`, `DESCRIBE` and
`DESC` run as written. DDL, `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `UNLOAD` and
the other update-count statements return an empty schema without running a
query. `EXECUTE` and `EXPLAIN ANALYZE` would run the underlying statement, so
they fail with `NOT_IMPLEMENTED`; use `execute` for those.

### Types

{{ types|safe }}

{{ footnotes|safe }}

## Options

### Options Affecting Queries

``athena.output_location``
: Type: string. Default: not set.

  S3 URI where Athena writes query results (e.g., `s3://my-bucket/prefix/`).
  Required when using `athena.unload_select` and for all bulk ingest
  operations. Must start with `s3://`.

``athena.statement.read_batch_rows``
: Type: integer. Default: `8192`.

  Number of rows per Arrow record batch when reading Parquet files produced by
  `unload_parquet` mode. Also used as the page size for the `GetQueryResults`
  API in `getqueryresults` mode (clamped to 1000, Athena's maximum).

``athena.statement.unload_reader.datafusion.target_partitions``
: Type: integer. Default: `2`.

  Number of parallel worker tasks used to download and decode Parquet files
  from S3 when using `unload_parquet` execution mode. Increase this to improve
  throughput when result sets are spread across many files.

``athena.statement.execution_mode``
: Type: string (`"getqueryresults"` or `"unload_parquet"`). Default: `"getqueryresults"`.

  Controls how SELECT query results are retrieved. `getqueryresults` uses the
  standard paginated `GetQueryResults` API. `unload_parquet` wraps SELECT
  queries in an `UNLOAD` statement, writing results as Parquet files to S3 and
  reading them back. Values are case-insensitive.

  `unload_parquet` provides better support for nested types (e.g. arrays,
  maps, and structs), but requires `athena.output_location` to be set. It only
  applies to queries beginning with `SELECT` (case-insensitive), but this
  detection is not aware of actual SQL syntax and may get things
  wrong. Additionally, certain types (TIME, TIMESTAMP WITH TIME ZONE) are not
  properly supported by Athena and UNLOAD.

  `getqueryresults` tends to be very slow and is not recommended for more than
  a few thousand rows of data. It cannot query nested types, however it does
  properly handle TIME and TIMESTAMP WITH TIME ZONE.

### Options Affecting AWS Authentication

``athena.aws.region``
: Type: string. Default: not set (uses AWS SDK default, e.g. the `AWS_REGION`
  environment variable).

  AWS region to use when making requests, overriding the AWS SDK's default
  region resolution.

``athena.aws.profile``
: Type: string. Default: not set (uses the AWS SDK default, e.g. the
  `AWS_PROFILE` environment variable).

  AWS credentials profile name to use, overriding the AWS SDK's default
  profile.

``athena.aws.access_key_id``
: Type: string. Default: not set (uses the AWS SDK default credential chain).

  AWS access key ID, overriding the AWS SDK's default credential resolution.
  Must be set together with `athena.aws.secret_access_key`.

``athena.aws.secret_access_key``
: Type: string. Default: not set (uses the AWS SDK default credential chain).

  AWS secret access key, overriding the AWS SDK's default credential
  resolution. Must be set together with `athena.aws.access_key_id`.

``athena.aws.session_token``
: Type: string. Default: not set.

  AWS session token for temporary credentials, overriding the AWS SDK default.
  Used in conjunction with `athena.aws.access_key_id` and
  `athena.aws.secret_access_key` when using short-lived credentials.

### Options Affecting Bulk Ingest

``athena.ingest.location``
: Type: string. Default: not set.

  S3 URI for the managed table created during ingest (e.g.,
  `s3://my-bucket/tables/my-table/`). Required for `create`, `replace`, and
  `create_append` (when the table does not yet exist) ingest modes. Must
  start with `s3://`.

``athena.ingest.staging_location``
: Type: string. Default: not set.

  S3 URI used as a temporary staging area for Parquet files during ingest
  (e.g., `s3://my-bucket/staging/`). Required for all ingest modes. Must
  start with `s3://`. Staging files are removed after ingest completes.

## Compatibility

{{ compatibility_info|safe }}
