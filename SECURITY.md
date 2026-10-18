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

# Security Policy

## Reporting a Vulnerability

Please do **not** report security vulnerabilities through public GitHub issues,
pull requests, or discussions.

Instead, report them in either of the following ways:

- Email [security@adbc-drivers.org](mailto:security@adbc-drivers.org); or
- Use GitHub's private vulnerability reporting by opening a draft advisory from
  the repository's **Security** tab (**Report a vulnerability**).

Please include as much of the following as you can, to help us triage quickly:

- A description of the issue and its impact.
- The affected version(s) or commit.
- Steps to reproduce, or a proof of concept.
- Any known mitigations or workarounds.

We will acknowledge your report, keep you informed of our progress, and
coordinate the timing of any public disclosure with you. Please give us a
reasonable opportunity to address the issue before disclosing it publicly.

## Supported Versions

This driver is pre-1.0 and under active development. Security fixes are made
against the latest release line and the `main` branch only; there are no
long-term support branches for older versions. We recommend always using the
most recent release.

| Version  | Supported |
| -------- | --------- |
| latest release / `main` | ✅ |
| older pre-releases      | ❌ |

## Secure Usage

The following notes describe the driver's security-relevant behavior so you can
operate it safely.

### Credentials

- Prefer the default AWS credential provider chain (`athena.auth_type=iam`) or a
  named profile (`athena.auth_type=profile`) over static access keys. The
  default chain resolves short-lived credentials from environment variables,
  SSO, instance/container roles, and `AssumeRole` without placing long-lived
  secrets in process memory or configuration.
- If you must supply static credentials (`athena.auth_type=access_key` with
  `athena.aws.access_key_id` / `athena.aws.secret_access_key` and an optional
  `athena.aws.session_token`), treat those option values as secrets: they are
  held in memory for the lifetime of the database handle. Do not hard-code them
  or commit them to source control; prefer short-lived session tokens.
- Scope the IAM principal to the least privilege required: Athena query APIs,
  the workgroup in use, and direct S3 access to your result and ingest
  locations. See the driver documentation for how result fetching interacts
  with the `aws:CalledVia` condition key.

### Diagnostic logging

- The driver emits structured diagnostic logs only when the
  `ADBC_DRIVER_ATHENA_LOG_LEVEL` environment variable is set to `debug` or
  `trace`; otherwise it logs nothing. When enabled, logs are written to
  `stderr` and may include SQL query text, query identifiers, and S3 locations.
- Do not enable `debug`/`trace` logging in production or in shared/aggregated
  log environments where query text or identifiers would be sensitive. There is
  no separate "verbose errors" toggle; this environment variable is the only
  switch that increases diagnostic verbosity.
- Error messages returned by the driver are deliberately kept concise (service
  error code, message, and request ID) and omit raw HTTP response bodies, to
  avoid leaking unnecessary detail.

### Input validation

- Connection and statement options are validated before use. S3 locations must
  begin with `s3://`, the authentication type must be one of the recognized
  values, and numeric tuning options are range-checked. Invalid values are
  rejected with an `InvalidArguments` error rather than being applied silently.
- Identifiers used in bulk ingest are quoted according to Athena's DDL/DML
  rules. When composing SQL from untrusted input, validate and escape it rather
  than concatenating raw strings.

## Dependencies

This driver builds on the AWS SDK for Rust and the Apache Arrow / ADBC
ecosystem. Keep your dependency tree up to date so that upstream security fixes
are picked up; the committed `Cargo.lock` pins the versions used for a given
release.
