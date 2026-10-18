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

## Security Considerations

### S3 result access and `aws:CalledVia`

Athena writes query results to the S3 location given by
`athena.output_location`. How the driver reads those results back determines
whether the resulting S3 requests carry the [`aws:CalledVia`][called-via]
condition-key context:

- In the default `getqueryresults` execution mode, result rows are retrieved
  through the Athena `GetQueryResults` API. Athena reads the result object from
  S3 *on your behalf*, so those S3 requests are made by the Athena service and
  carry an `aws:CalledVia` value that includes `athena.amazonaws.com`.
- In `unload_parquet` execution mode, and whenever partitioned results are read
  back via `read_partition`, the driver reads the result objects (and the
  `UNLOAD` manifest) *directly* from S3 using the connection's own AWS
  credentials. These are ordinary S3 requests made by your principal; they do
  **not** carry `aws:CalledVia=athena.amazonaws.com`.

`aws:CalledVia` is populated by AWS when one service calls another on your
behalf. It cannot be set, forged, or added by a client such as this driver, and
the AWS SDK exposes no option to do so. The driver therefore does not — and
cannot — attach an Athena `aws:CalledVia` context to its own direct S3 reads
and writes. The practical consequences:

- If a bucket policy or IAM policy on the result location grants read access
  *only* when `aws:CalledVia` includes `athena.amazonaws.com`, the driver's
  direct reads (`unload_parquet` mode and `read_partition`) will be denied with
  an authorization error. Grant the connection's principal direct
  `s3:GetObject` (and `s3:ListBucket`) access to the result location, or use the
  default `getqueryresults` mode, where Athena performs the S3 read.
- Bulk ingest writes staging Parquet to S3 directly from the client, so the
  ingest principal needs direct S3 write access to
  `athena.ingest.staging_location` and the managed-table location rather than
  relying on an Athena `aws:CalledVia` context.

[called-via]: https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_condition-keys.html#condition-keys-calledvia

## Compatibility

{{ compatibility_info|safe }}
