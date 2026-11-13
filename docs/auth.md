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
`auth/types/` (`iam.rs`, `access_key.rs`, `profile.rs`) with any option keys
it adds, its build function and its tests. An entry declares:

- its name (`lookup` ignores ASCII case and maps an empty value to `iam`),
- the options it accepts, which of them are required, and which are
  sensitive (`get_option` returns the others once they are set),
- a `configure_base` function, which adjusts the `ConfigLoader` before the
  base config is loaded (`unchanged_base` when there is nothing to adjust),
- a build function, which runs the auth type's pipeline.

`create_connection` treats every auth type the same way:

1. Validate the auth options against the selected entry. Options that
   belong to another auth type and required options that are missing are
   rejected together, in one error that names each of them.
2. Load the base `SdkConfig` from the `ConfigLoader`: region, endpoint
   settings, HTTP client, the per-connection identity cache, the database's
   profile files, and whatever the entry's `configure_base` adds (for
   `profile`, its `profile_name`).
3. Call the entry's build function with the auth options and the base
   config. It returns one `SharedCredentialsProvider`.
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

## Adding an auth type

1. Add each stage it needs as its own file under `auth/stages/` and declare
   it in `stages/mod.rs`, or reuse existing ones.
2. Add a module under `auth/types/`, declared in `types/mod.rs`, with the
   entry's static `AuthType`: name, options (under `athena.auth.<name>.`), a
   `configure_base` function, and a build function that runs a pipeline of
   those stages and returns a `SharedCredentialsProvider`. The build function
   receives the loader's profile files as `AuthInputs::profile_files`.
3. Add the entry to `AUTH_TYPES` in `auth/registry.rs`. Parsing
   `athena.auth.type`, its "value must be one of: ..." error, and the option
   checks come from the table.
4. Test its own options and build in its module, and any conflict with
   another auth type's options in `auth/registry.rs`.

## Stages and pipelines

A stage is the work to go from its input to a useful intermediate
credential. It is a struct that implements `AuthStage<In>`
(`auth/pipeline.rs`):

```rust
pub(crate) trait AuthStage<In> {
    type Out;
    fn run(&self, input: In) -> Result<Self::Out>;
    fn then<B: AuthStage<Self::Out>>(self, next: B) -> ChainedAuthStages<Self, B>
    where
        Self: Sized;
}
```

A stage holds its own configuration, filled from the auth options when the
pipeline is built; reading options is not a stage. Its input is only the
previous stage's output, or `()` for a first stage.

A pipeline is a chain of stages built with `then`: `a.then(b)` is a
`ChainedAuthStages` that runs `a` and hands its output to `b`. The bound on
`then` makes the compiler reject a stage whose input type does not match the
previous stage's output, and the first failing stage ends the chain with its
error. A chain is itself a stage, so chains nest. Each auth type's build function, in its
module under `auth/types/`, constructs its pipeline from the options and
runs it.

Today's auth types are single-stage pipelines. Each stage has its own file
under `auth/stages/` (`default_chain.rs`, `profile_chain.rs`,
`static_keys.rs`), and the auth types compose them:

| Auth type | Pipeline | Stage config |
|---|---|---|
| `iam` | `DefaultChain` | the base config |
| `access_key` | `StaticKeys` | access key id, secret access key, session token |
| `profile` | `ProfileChain` | the profile name, the base config and the loader's profile files |

Stages are synchronous and run when the connection is built. The other
stages are planned for the federated auth types (IAM Identity Center and
trusted identity propagation, SAML, OIDC/JWT, DataZone), along with an
instance profile stage; those chain several stages.

```mermaid
flowchart LR
    SJWT[static_jwt]
    BOIDC[browser_oidc_login]
    IDC[idc_browser_login]
    SAMLIN[SAML logins<br/>okta / adfs / ping /<br/>azure_ad / browser_saml]
    NAT[native credentials<br/>default / profile /<br/>static]

    TIP[tip_workflow]
    WID[web_identity]
    SSO[sso_role_credentials]
    RED[redeem_token]
    SAMLR[saml_role]
    DZ[datazone_vending]

    P[Credentials provider]

    SJWT -- JWT --> TIP
    SJWT -- JWT --> WID
    BOIDC -- JWT --> TIP
    IDC -- SsoToken --> SSO
    IDC -- SsoToken --> RED
    SAMLIN -- SamlToken --> SAMLR
    RED -- creds --> DZ
    NAT -- creds --> DZ

    TIP --> P
    WID --> P
    SSO --> P
    SAMLR --> P
    DZ --> P
    NAT --> P

    classDef added fill:#14532d,stroke:#86efac,color:#fff
    classDef subject fill:#1e3a5f,stroke:#93c5fd,color:#fff
    class NAT added
    class P subject
```

The green node is implemented; the unstyled nodes are planned. Each arrow is
what one stage hands to the next, and each auth type is one pipeline to the
provider.
