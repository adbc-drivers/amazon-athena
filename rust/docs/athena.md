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

No connection string is necessary to use the driver. Instead, make sure you are authenticated with AWS and, unless the work group already configures where results are stored, provide an S3 path for query results.

```python
from adbc_driver_manager import dbapi

dbapi.connect(
    driver="athena",
    db_kwargs={"athena.statement.output_location": "s3://my-example-bucket/"},
)
```

Note: The example above is for Python using the [adbc-driver-manager](https://pypi.org/project/adbc-driver-manager) package but the process will be similar for other driver managers.  See [adbc-quickstarts](https://github.com/columnar-tech/adbc-quickstarts).

## Connection String Format

Athena URI syntax:

```
athena://[WorkGroup]
```

Components:

- `Scheme`: `athena://` (required)
- `WorkGroup`: Athena work group name (optional, defaults to `primary`)

Examples:

- `athena://` (connects using the `primary` work group)
- `athena://my-work-group` (connects using `my-work-group`)

The URI sets the work group. All other connection options (AWS credentials,
the result location, result fetcher, etc.) must be supplied as separate driver
options. Options provided alongside the URI take precedence over values
derived from it — for example, setting both `athena://my-work-group` and
`athena.work_group` will use the value from `athena.work_group`.

```python
from adbc_driver_manager import dbapi

dbapi.connect(
    driver="athena",
    uri="athena://my-work-group",
    db_kwargs={"athena.statement.output_location": "s3://my-example-bucket/"},
)
```

## Feature & Type Support

{{ features|safe }}

### Types

{{ types|safe }}

{{ footnotes|safe }}

## Options

### Options Affecting Queries

``athena.statement.output_location``
: Type: string. Default: not set.

  S3 URI where Athena writes query results (e.g., `s3://my-bucket/prefix/`).
  Must start with `s3://`. Optional when the work group already configures
  where results are stored.

``athena.statement.read_batch_rows``
: Type: integer. Default: `16384`.

  Page size for the `GetQueryResults` API (clamped to 1000, Athena's maximum).

``athena.statement.result_fetcher``
: Type: string (`"auto"`, `"GetQueryResults"` or `"GetQueryResultStream"`).
  Default: `"auto"`.

  Controls how query results are retrieved. `GetQueryResults` uses the
  standard paginated `GetQueryResults` API. `GetQueryResultStream` reads the
  result as an Arrow stream through `GetQueryResultStream`; available when
  using Athena with the DuckDB engine and managed query results, and requires
  `athena:GetQueryResultStream`. `auto` uses the stream where it is available
  and `GetQueryResults` otherwise. Values are case-insensitive.

  `GetQueryResultStream` is rejected on engine version 3. A stream the service
  refuses fails the statement; there is no fallback. `GetQueryResults`
  decodes the result text into the Arrow types.

  `execute_update` reports a row count for update-count statements (the
  `SubstatementType` values Athena lists as returning no result rows:
  `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `CREATE_TABLE_AS_SELECT`, `COPY_TO`,
  `COPY_FROM`, `UNLOAD`, `VACUUM_TABLE` and the rest of that set): from
  `UpdateCount` through `GetQueryResults`, and from the single `Count` row the
  stream returns. Other statements, and a statement the service keeps no
  result for (`COPY` on a customer-managed bucket), report no count.

  `GetQueryResults` tends to be very slow and is not recommended for more than
  a few thousand rows of data. It returns nested types as text.

  `athena.statement.last_result_fetcher` can be read on a statement after it
  ran and names the fetcher used: `GetQueryResults` or `GetQueryResultStream`.

``athena.engine_version``
: Type: string (`"Athena engine version 3"` or `"DuckDB"`). Default: not set.

### Options Affecting API Requests

``athena.aws.region``
: Type: string. Default: not set (uses AWS SDK default, e.g. the `AWS_REGION`
  environment variable).

  AWS region to use when making requests, overriding the AWS SDK's default
  region resolution.

``athena.aws.athena_endpoint``
: Type: string. Default: not set (uses AWS SDK default).

  The endpoint to use when making Athena API requests, overriding the default
  endpoint constructed by the AWS SDK. Even though the endpoint often contains
  the region, the region must be set separately.

``athena.aws.glue_endpoint``
: Type: string. Default: not set (uses AWS SDK default).

  The endpoint to use when making Glue API requests, overriding the default
  endpoint constructed by the AWS SDK. The driver calls Glue when listing
  catalogs, to find catalogs that only Glue knows about, such as S3 Tables
  catalogs. `athena.aws.athena_endpoint` does not apply to Glue requests. Even
  though the endpoint often contains the region, the region must be set
  separately.

### Options Affecting AWS Authentication

``athena.auth.type``
: Type: string. Default: `iam`.

  How the driver gets AWS credentials: `iam` (the AWS SDK default credential
  chain), `access_key` (the keys in `athena.auth.access_key.*`), `profile`
  (the shared-config profile in `athena.auth.profile.profile_name`), `jwt_role`
  (an IAM role assumed with a JSON Web Token; see
  [Options Affecting JWT Authentication](#options-affecting-jwt-authentication)),
  `jwt_identity_center` (a JSON Web Token exchanged through IAM Identity
  Center; see
  [Options Affecting JWT Identity Center Authentication](#options-affecting-jwt-identity-center-authentication))
  or `sagemaker_iam` (the credentials of an Athena connection of a SageMaker
  Unified Studio project; see
  [Options Affecting SageMaker Unified Studio Authentication](#options-affecting-sagemaker-unified-studio-authentication)).
  Case-insensitive.
  Each auth type reads only the options under `athena.auth.<type>.`; setting
  an option of another auth type fails the connection.

``athena.auth.profile.profile_name``
: Type: string. Default: not set. Required when `athena.auth.type` is
  `profile`, and rejected with the other auth types.

  AWS shared-config profile name. Credentials come only from this profile:
  credentials in `AWS_*` environment variables are ignored unless the profile
  sets `credential_source = Environment`, and a profile that is not defined
  fails the connection. The profile's region, endpoint and
  retry settings also apply.

``athena.auth.access_key.access_key_id``
: Type: string. Default: not set. Required when `athena.auth.type` is
  `access_key`.

  AWS access key ID. Not recommended for production.

``athena.auth.access_key.secret_access_key``
: Type: string. Default: not set. Required when `athena.auth.type` is
  `access_key`.

  AWS secret access key.

``athena.auth.access_key.session_token``
: Type: string. Default: not set.

  AWS session token, for short-lived credentials. Used when `athena.auth.type`
  is `access_key`.

### Options Affecting JWT Authentication

With `athena.auth.type` set to `jwt_role`, Athena and Glue requests are signed
with the credentials of an IAM role assumed with a JSON Web Token
(`sts:AssumeRoleWithWebIdentity`); no other AWS credentials are needed. The
role's trust policy must allow the identity provider that issued the token.
Once the token expires, open a new connection with a new token.

``athena.auth.jwt_role.web_identity_token``
: Type: string. Default: not set. Required when `athena.auth.type` is `jwt_role`.

  The JWT itself, not a path to a file.

``athena.auth.jwt_role.role_arn``
: Type: string. Default: not set. Required when `athena.auth.type` is `jwt_role`.

  ARN of the IAM role to assume.

``athena.auth.jwt_role.role_session_name``
: Type: string. Default: not set. Required when `athena.auth.type` is `jwt_role`.

  Name of the role session, which appears in AWS CloudTrail.

``athena.auth.jwt_role.role_session_duration_seconds``
: Type: string. Default: not set (STS uses 3600).

  How long the role credentials last, in seconds, such as `"3600"`. Must be
  within the range the role allows.

### Options Affecting JWT Identity Center Authentication

With `athena.auth.type` set to `jwt_identity_center`, Athena and Glue requests
are signed with the credentials of an access role that carries the token's
identity, for trusted identity propagation. The driver assumes the application
role with the JSON Web Token, exchanges the token with IAM Identity Center and
assumes the access role with the result. The application role's trust policy
must allow the identity provider that issued the token, and the role needs
`sso-oauth:CreateTokenWithIAM` on the IdC application; the access role's trust
policy must allow the application role `sts:AssumeRole` and `sts:SetContext`.
Once the token expires, open a new connection with a new token.

``athena.auth.jwt_identity_center.web_identity_token``
: Type: string. Default: not set. Required when `athena.auth.type` is `jwt_identity_center`.

  The JWT itself, not a path to a file.

``athena.auth.jwt_identity_center.application_role_arn``
: Type: string. Default: not set. Required when `athena.auth.type` is `jwt_identity_center`.

  ARN of the IAM role assumed with the JWT, which signs the IAM Identity
  Center and access role calls.

``athena.auth.jwt_identity_center.role_session_name``
: Type: string. Default: not set. Required when `athena.auth.type` is `jwt_identity_center`.

  Name of both role sessions, which appears in AWS CloudTrail.

``athena.auth.jwt_identity_center.idc_application_arn``
: Type: string. Default: not set. Required when `athena.auth.type` is `jwt_identity_center`.

  ARN of the IAM Identity Center application that accepts the JWT.

``athena.auth.jwt_identity_center.access_role_arn``
: Type: string. Default: not set. Required when `athena.auth.type` is `jwt_identity_center`.

  ARN of the IAM role assumed with the identity context.

``athena.auth.jwt_identity_center.idc_region``
: Type: string. Default: not set (the connection's region).

  Region of the IAM Identity Center instance.

### Options Affecting SageMaker Unified Studio Authentication

With `athena.auth.type` set to `sagemaker_iam`, Athena and Glue requests are
signed with the credentials of an Athena connection in a SageMaker Unified
Studio project, fetched with `datazone:ListConnections` and
`datazone:GetConnection`. The caller must be a member of the project. When the
project has several Athena connections, the one whose work group equals
`athena.work_group` is used.

``athena.auth.sagemaker_iam.domain_id``
: Type: string. Default: not set. Required when `athena.auth.type` is
  `sagemaker_iam`.

  The SageMaker Unified Studio (DataZone) domain ID, e.g. `dzd_abc123`.

``athena.auth.sagemaker_iam.project_id``
: Type: string. Default: not set. Required when `athena.auth.type` is
  `sagemaker_iam`.

  The ID of the project whose Athena connection credentials are used.

``athena.auth.sagemaker_iam.domain_region``
: Type: string. Default: the region the driver uses for Athena
  (`athena.aws.region`, or the AWS SDK default).

  The AWS region of the domain.

``athena.auth.sagemaker_iam.endpoint``
: Type: string. Default: not set (uses the AWS SDK default).

  The endpoint to use when making DataZone requests. Must be an `https` URL.

``athena.auth.sagemaker_iam.type``
: Type: string. Default: not set. Required when `athena.auth.type` is
  `sagemaker_iam`.

  Where the credentials that sign the DataZone requests come from: `iam` (the
  AWS SDK default credential chain), `access_key` (the keys in
  `athena.auth.sagemaker_iam.access_key.*`) or `profile` (the shared-config
  profile in `athena.auth.sagemaker_iam.profile.profile_name`).
  Case-insensitive; there is no default, and any other value fails the
  connection. Setting an option under another source's
  `athena.auth.sagemaker_iam.<type>.` fails the connection.

``athena.auth.sagemaker_iam.access_key.access_key_id``
: Type: string. Default: not set. Required when
  `athena.auth.sagemaker_iam.type` is `access_key`.

  AWS access key ID that signs the DataZone requests.

``athena.auth.sagemaker_iam.access_key.secret_access_key``
: Type: string. Default: not set. Required when
  `athena.auth.sagemaker_iam.type` is `access_key`.

  AWS secret access key for the DataZone signing keys.

``athena.auth.sagemaker_iam.access_key.session_token``
: Type: string. Default: not set.

  AWS session token for the DataZone signing keys, for short-lived
  credentials. Used when `athena.auth.sagemaker_iam.type` is `access_key`.

``athena.auth.sagemaker_iam.profile.profile_name``
: Type: string. Default: not set. Required when
  `athena.auth.sagemaker_iam.type` is `profile`.

  AWS shared-config profile whose credentials sign the DataZone requests,
  resolved as for `athena.auth.profile.profile_name`. Unlike with
  `athena.auth.type` `profile`, the profile's region, endpoint and retry
  settings do not apply to the Athena, Glue and DataZone requests.

## Bound Parameters

Set the SQL, bind an Arrow batch or stream with one column per `?`, then
`execute` or `execute_update`. Each bound row runs as its own Athena query.

## Compatibility

{{ compatibility_info|safe }}
