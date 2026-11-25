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

# Authentication

Authentication lives in `rust/src/auth/`. Everything there is crate-private.

## One surface for every auth type

Each `athena.auth.type` value is one entry in the registry. The registry's
shared machinery (`AuthType`, `AUTH_TYPES`, `lookup`, option validation)
lives in `auth/registry.rs`; each entry lives in its own module under
`auth/types/` (`iam.rs`, `access_key.rs`, `profile.rs`, `jwt_role.rs`,
`jwt_identity_center.rs`, `sagemaker_iam.rs`) with any option keys it adds,
its build function and its tests. An entry declares:

- its name (`lookup` ignores ASCII case and maps an empty value to `iam`),
- the options it accepts, which of them are required, and which are
  sensitive (`get_option` returns the others once they are set),
- a `configure_base` function, which adjusts the `ConfigLoader` before the
  base config is loaded (`unchanged_base` when there is nothing to adjust),
- a build function, which runs the auth type's pipeline and rejects option
  combinations the required flags cannot express,
- a `load_timeout`, the bound on each credential load (`DEFAULT_LOAD_TIMEOUT`,
  30 seconds, unless it needs longer).

`create_connection` treats every auth type the same way:

1. Validate the auth options against the selected entry. Options that
   belong to another auth type and required options that are missing are
   rejected together, in one error that names each of them.
2. Load the base `SdkConfig` from the `ConfigLoader`: region, endpoint
   settings, HTTP client, the per-connection identity cache, the database's
   profile files, and whatever the entry's `configure_base` adds (for
   `profile`, its `profile_name`).
3. Call the entry's build function with the auth options, the base config,
   the profile files and the connection's work group. It returns one
   `SharedCredentialsProvider`.
4. Build the Athena and Glue clients from the base config with that
   provider. The `GetQueryResultStream` client signs with the same provider.

The provider is set once on the base config, and every client is built from
that config. The SDK identity cache is keyed by the `SharedCredentialsProvider`'s
cache partition: clones share it, but a service config builder's
`credentials_provider` wraps its argument in a new one. So the SDK clients
share one cache entry, and resolve credentials once and then again when they
near expiry, or every 15 minutes for credentials that have no expiry.

## Native auth types

`iam` returns `base.credentials_provider()`, the default chain that
`aws-config` built while loading the base config, so it inherits the
loader's HTTP client, region and profile file settings.

`profile` loads the base config with `profile_name`, so the profile's
non-credential settings (region, endpoint, retry) apply to the clients.
Credentials come only from the named profile: `ProfileChain` builds a
`ProfileFileCredentialsProvider` instead of using the default chain, so
`AWS_*` environment credentials are ignored and an undefined profile fails
the connection. Other sources are used only when the profile names them
(`credential_source`, `web_identity_token_file`).

`access_key` returns a provider over static credentials. The base config
still builds the default chain; `access_key` does not use it.

`jwt_role` runs two stages:

- `StaticJwt` turns the `web_identity_token` option into a `Jwt`.
- `WebIdentity` takes that `Jwt` and returns a provider that calls STS
  `AssumeRoleWithWebIdentity` (unsigned) with it, the role ARN, session name
  and optional duration.

`jwt_identity_center` runs `StaticJwt`, then `IdentityCenterExchange`, which
takes the `Jwt` and:

- runs `WebIdentity` with it for the application role, whose credentials sign
  the two calls below;
- exchanges the JWT with SSO-OIDC `CreateTokenWithIAM` for an identity
  context, then calls STS `AssumeRole` for the access role with that context
  on every `provide_credentials`.

The IdC token is cached process-wide and renewed before it expires, with its
refresh token when it has one.

## sagemaker_iam

`sagemaker_iam` signs Athena and Glue with the credentials of an Athena
connection of a SageMaker Unified Studio (DataZone) project. Its pipeline is
`select_stage(..)?.then(data_zone_vending(..)?)`:

1. `select_stage` returns the credential stage `athena.auth.sagemaker_iam.type`
   names in the auth type's own `CREDENTIAL_SOURCES`: `DefaultChain`,
   `StaticKeys` or `ProfileChain`, built from the options under
   `athena.auth.sagemaker_iam.<type>.`. A `profile` source supplies
   credentials only; `configure_base` leaves the base config unchanged.
2. `DataZoneVending` takes the provider that stage returns and returns a
   lazy provider for the project connection's credentials.

The options are described in
[athena.md](../rust/docs/athena.md#options-affecting-sagemaker-unified-studio-authentication).

## Adding an auth type

1. Add each stage it needs as its own file under `auth/stages/` and declare
   it in `stages/mod.rs`, or reuse existing ones.
2. Add a module under `auth/types/`, declared in `types/mod.rs`, with the
   entry's static `AuthType`: name, options (under `athena.auth.<name>.`), a
   `configure_base` function, a build function that runs a pipeline of those
   stages and returns a `SharedCredentialsProvider`, and a `load_timeout`
   (`DEFAULT_LOAD_TIMEOUT` unless it needs longer). The build function
   receives the loader's profile files as `AuthInputs::profile_files` and the
   connection's work group as `AuthInputs::work_group`.
3. Add the entry to `AUTH_TYPES` in `auth/registry.rs`. Parsing
   `athena.auth.type`, its "value must be one of: ..." error, and the option
   checks come from the table.
4. Test its own options and build in its module; the shared tests in
   `auth/registry.rs` and `database.rs` need no new cases.

## Stages and pipelines

A stage is the work to go from its input to a useful intermediate
credential. It is a struct that implements `AuthStage<In>`
(`auth/pipeline.rs`):

```rust
pub(crate) trait AuthStage<In> {
    type Out;
    fn run(&self, input: In) -> Result<Self::Out>;
    fn then<B: AuthStage<Self::Out>>(self, next: B) -> AuthStageChain<Self, B>
    where
        Self: Sized;
}
```

A stage holds its own configuration, filled when the pipeline is built. Its
input is only the previous stage's output, or `()` for a first stage.

A pipeline is a chain of stages built with `then`: `a.then(b)` is an
`AuthStageChain` that runs `a` and hands its output to `b`. The bound on
`then` makes the compiler reject a stage whose input type does not match the
previous stage's output, and the first failing stage ends the chain with its
error. A chain is itself a stage, so chains nest, and a boxed
`Box<dyn AuthStage<In, Out = Out>>` is a stage too, so a selected stage can
start a chain. Each auth type's build
function, in its module under `auth/types/`, constructs its stages from the
options and runs them.

Each stage has its own file under `auth/stages/` (`default_chain.rs`,
`identity_center_exchange.rs`, `profile_chain.rs`, `static_keys.rs`,
`static_jwt.rs`, `web_identity.rs`, `datazone_vending.rs`), and the auth types
compose them:

| Auth type | Pipeline | Stage config |
|---|---|---|
| `iam` | `DefaultChain` | the base config |
| `access_key` | `StaticKeys` | access key id, secret access key, session token |
| `profile` | `ProfileChain` | the profile name, the base config and the loader's profile files |
| `jwt_role` | `StaticJwt`, then `WebIdentity` | the token; the base config, the role ARN, the session name and the duration |
| `jwt_identity_center` | `StaticJwt`, then `IdentityCenterExchange` (which runs `WebIdentity` for the application role) | the token; the base config, the application role ARN, the IdC application ARN, the access role ARN, the session name and the IdC region |
| `sagemaker_iam` | the selected `DefaultChain`, `StaticKeys` or `ProfileChain`, then `DataZoneVending` | the selected source's options, then the base config, domain and project ids, domain region, endpoint and work group |

Stages are synchronous and run when the connection is built.

A first stage that a `type` option can select implements `Selectable`
(`auth/select.rs`): its `NAME` is the `type` value that selects it and the
segment its options sit under, and `from_options(options, prefix, inputs)`
builds it from `options`, the ones under `prefix` keyed without it
(`AuthOptions::under`), with `prefix` for messages. `DefaultChain` (`iam`), `StaticKeys`
(`access_key`) and `ProfileChain` (`profile`) implement it and own their
fields; `access_key` and `profile` build theirs under `athena.auth.access_key`
and `athena.auth.profile`. An auth type with a `type` option declares the
stages it supports as a private list of `StageEntry::of::<S>()`, such as
`sagemaker_iam`'s `CREDENTIAL_SOURCES`. `select_stage(prefix, registry, inputs)`
returns the boxed stage of the entry `{prefix}.type` names (required; there is no default), reading
its options under `{prefix}.{name}`, and rejects options set under another
entry's `{prefix}.{name}.`. A stage that is not selectable, such as
`DataZoneVending`, is built by its auth type from the full option keys. The
auth type still declares every full key the selected stages read in its
`options`, so `validate` and `find_option` know them.
