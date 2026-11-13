// Copyright (c) 2026 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::auth::options::AuthOptions;
use crate::auth::pipeline::AuthStage;
use crate::auth::registry::{AuthInputs, AuthType, OptionSpec, required};
use crate::auth::stages::profile_chain::ProfileChain;
use adbc_core::error::Result;
use aws_config::ConfigLoader;
use aws_credential_types::provider::SharedCredentialsProvider;

pub(crate) const PROFILE: &str = "athena.auth.profile.name";

pub(in crate::auth) static PROFILE_AUTH: AuthType = AuthType {
    name: "profile",
    options: &[OptionSpec {
        key: PROFILE,
        required: true,
        sensitive: false,
    }],
    configure_base: configure_profile_base,
    build: build_profile,
};

// Selects the named profile for the non-credential settings the loader reads
// from shared config (region, endpoint URLs, retry, FIPS/dual-stack).
// Credentials come from ProfileChain.
fn configure_profile_base(builder: ConfigLoader, options: &AuthOptions) -> ConfigLoader {
    match options.get(PROFILE) {
        Some(profile) => builder.profile_name(profile),
        None => builder,
    }
}

fn build_profile(inputs: AuthInputs<'_>) -> Result<SharedCredentialsProvider> {
    ProfileChain {
        profile: required(inputs.options, PROFILE, PROFILE_AUTH.name)?,
        base: inputs.base,
        profile_files: inputs.profile_files,
    }
    .run(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::test_support::{build_base_with_credentials, build_options, requires};
    use adbc_core::error::{Error, Status};
    use aws_credential_types::provider::ProvideCredentials;
    use googletest::prelude::*;

    mod validate {
        use super::*;

        #[test]
        fn test_accepts_a_profile() {
            let result = PROFILE_AUTH.validate(&build_options(&[(PROFILE, "dev")]));

            assert_that!(result, ok(anything()));
        }

        #[test]
        fn test_requires_a_profile() {
            let result = PROFILE_AUTH.validate(&build_options(&[]));

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(Error.message, requires(PROFILE, "profile"))
                ])
            );
        }
    }

    mod configure_base {
        use super::*;
        use aws_runtime::env_config::file::{EnvConfigFileKind, EnvConfigFiles};
        use aws_types::os_shim_internal::{Env, Fs};

        #[tokio::test]
        async fn test_loads_the_settings_of_the_named_profile() {
            let files = EnvConfigFiles::builder()
                .with_contents(
                    EnvConfigFileKind::Config,
                    "[default]\nregion = us-west-2\n[profile dev]\nregion = eu-west-3\n",
                )
                .build();
            let builder = aws_config::defaults(aws_config::BehaviorVersion::latest())
                .env(Env::from_slice(&[]))
                .fs(Fs::from_slice(&[]))
                .profile_files(files);

            let base = PROFILE_AUTH
                .configure_base(builder, &build_options(&[(PROFILE, "dev")]))
                .load()
                .await;

            assert_that!(base.region().map(|r| r.to_string()), some(eq("eu-west-3")));
        }
    }

    mod build {
        use super::*;
        use aws_runtime::env_config::file::{EnvConfigFileKind, EnvConfigFiles};
        use aws_types::os_shim_internal::{Env, Fs};

        #[tokio::test]
        async fn test_resolves_the_profile_named_by_the_option() {
            let base = build_base_with_credentials("AKIDBASE");
            let files = EnvConfigFiles::builder()
                .with_contents(
                    EnvConfigFileKind::Credentials,
                    "[default]\naws_access_key_id = AKIDDEFAULT\naws_secret_access_key = secret\n\
                     [dev]\naws_access_key_id = AKIDDEV\naws_secret_access_key = secret\n",
                )
                .build();

            let creds = PROFILE_AUTH
                .build(AuthInputs {
                    options: &build_options(&[(PROFILE, "dev")]),
                    base: &base,
                    profile_files: &files,
                })
                .unwrap_or_else(|e| panic!("build failed: {e}"))
                .provide_credentials()
                .await;

            assert_that!(
                creds.map(|c| c.access_key_id().to_string()),
                ok(eq("AKIDDEV"))
            );
        }

        #[tokio::test]
        async fn test_ignores_credentials_the_loader_finds_in_the_environment() {
            let files = EnvConfigFiles::builder()
                .with_contents(
                    EnvConfigFileKind::Credentials,
                    "[dev]\naws_access_key_id = AKIDDEV\naws_secret_access_key = secret\n",
                )
                .build();
            let options = build_options(&[(PROFILE, "dev")]);
            let builder = aws_config::defaults(aws_config::BehaviorVersion::latest())
                .env(Env::from_slice(&[
                    ("AWS_ACCESS_KEY_ID", "AKIDENV"),
                    ("AWS_SECRET_ACCESS_KEY", "secret"),
                ]))
                .fs(Fs::from_slice(&[]))
                .profile_files(files.clone());
            let base = PROFILE_AUTH.configure_base(builder, &options).load().await;

            let creds = PROFILE_AUTH
                .build(AuthInputs {
                    options: &options,
                    base: &base,
                    profile_files: &files,
                })
                .unwrap_or_else(|e| panic!("build failed: {e}"))
                .provide_credentials()
                .await;

            assert_that!(
                creds.map(|c| c.access_key_id().to_string()),
                ok(eq("AKIDDEV"))
            );
        }
    }
}
