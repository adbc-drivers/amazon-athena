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
use crate::auth::registry::{AuthInputs, required};
use crate::auth::stages::default_chain::DefaultChain;
use crate::auth::stages::profile_chain::ProfileChain;
use crate::auth::stages::static_keys::StaticKeys;
use crate::error::ErrorHelper;
use adbc_core::error::Result;
use aws_config::ConfigLoader;
use aws_credential_types::provider::SharedCredentialsProvider;
use driverbase::error::ErrorHelper as _;

/// The option keys an auth type uses for its own IAM credentials.
pub(crate) struct IamCredentialSourceKeys {
    pub(crate) access_key_id: &'static str,
    pub(crate) secret_access_key: &'static str,
    pub(crate) session_token: &'static str,
    pub(crate) profile_name: &'static str,
}

/// Builds a credentials provider from the caller's access keys, a
/// shared-config profile, or the AWS SDK default chain when neither is set.
pub(crate) struct IamCredentialSource<'a> {
    pub(crate) keys: &'a IamCredentialSourceKeys,
    pub(crate) inputs: &'a AuthInputs<'a>,
}

impl IamCredentialSource<'_> {
    pub(crate) fn configure_base(
        keys: &IamCredentialSourceKeys,
        builder: ConfigLoader,
        options: &AuthOptions,
    ) -> ConfigLoader {
        match options.get(keys.profile_name) {
            Some(profile) => builder.profile_name(profile),
            None => builder,
        }
    }
}

impl AuthStage<()> for IamCredentialSource<'_> {
    type Out = SharedCredentialsProvider;

    fn run(&self, (): ()) -> Result<SharedCredentialsProvider> {
        let keys = self.keys;
        let inputs = self.inputs;
        let options = inputs.options;
        let access_key_id = options.get(keys.access_key_id);
        let secret_access_key = options.get(keys.secret_access_key);
        let session_token = options.get(keys.session_token);
        let uses_access_keys = access_key_id
            .or(secret_access_key)
            .or(session_token)
            .is_some();
        let uses_profile = options.get(keys.profile_name).is_some();

        match (uses_access_keys, uses_profile) {
            (false, false) => DefaultChain { base: inputs.base }.run(()),
            (false, true) => ProfileChain {
                profile: required(options, keys.profile_name)?,
                base: inputs.base,
                profile_files: inputs.profile_files,
            }
            .run(()),
            (true, true) => Err(invalid(
                "access keys and a profile cannot be used together".into(),
            )),
            (true, false) => match (access_key_id, secret_access_key) {
                (Some(access_key_id), Some(secret_access_key)) => StaticKeys {
                    access_key_id,
                    secret_access_key,
                    session_token,
                }
                .run(()),
                _ => Err(missing_access_keys(keys, access_key_id, secret_access_key)),
            },
        }
    }
}

fn invalid(message: String) -> adbc_core::error::Error {
    ErrorHelper::invalid_argument()
        .context("configure credentials")
        .message(message)
        .to_adbc()
}

/// The "to use access keys" error naming the key id and the secret when not set.
fn missing_access_keys(
    keys: &IamCredentialSourceKeys,
    access_key_id: Option<&str>,
    secret_access_key: Option<&str>,
) -> adbc_core::error::Error {
    let missing: Vec<&str> = [
        (keys.access_key_id, access_key_id),
        (keys.secret_access_key, secret_access_key),
    ]
    .into_iter()
    .filter(|(_, value)| value.is_none())
    .map(|(key, _)| key)
    .collect();
    invalid(format!(
        "to use access keys, also set {}",
        missing.join(", ")
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::test_support::{build_base_with_credentials, build_options, resolve};
    use adbc_core::error::{Error, Status};
    use aws_config::BehaviorVersion;
    use aws_runtime::env_config::file::{EnvConfigFileKind, EnvConfigFiles};
    use aws_types::os_shim_internal::{Env, Fs};
    use googletest::prelude::*;
    use rstest::*;

    const KEYS: IamCredentialSourceKeys = IamCredentialSourceKeys {
        access_key_id: "athena.auth.x.access_key_id",
        secret_access_key: "athena.auth.x.secret_access_key",
        session_token: "athena.auth.x.session_token",
        profile_name: "athena.auth.x.profile_name",
    };

    /// The credentials the stage resolves for `set`: its own keys, the `dev`
    /// profile's (`AKIDDEV`) or the base config's (`AKIDBASE`).
    fn select(set: &[(&str, &str)]) -> adbc_core::error::Result<String> {
        let base = build_base_with_credentials("AKIDBASE");
        let files = EnvConfigFiles::builder()
            .with_contents(
                EnvConfigFileKind::Credentials,
                "[dev]\naws_access_key_id = AKIDDEV\naws_secret_access_key = dev-secret\n",
            )
            .build();
        let options = build_options(set);
        let inputs = AuthInputs {
            options: &options,
            base: &base,
            profile_files: &files,
            work_group: "primary",
        };
        IamCredentialSource {
            keys: &KEYS,
            inputs: &inputs,
        }
        .run(())
        .map(|provider| {
            let credentials = resolve(provider);
            format!(
                "{} {} {:?}",
                credentials.access_key_id(),
                credentials.secret_access_key(),
                credentials.session_token()
            )
        })
    }

    mod run_test {
        use super::*;

        #[rstest]
        #[case::nothing_set(&[], "AKIDBASE secret None")]
        #[case::access_keys(
            &[(KEYS.access_key_id, "AKIA"), (KEYS.secret_access_key, "secret")],
            "AKIA secret None"
        )]
        #[case::access_keys_with_a_session_token(
            &[
                (KEYS.access_key_id, "AKIA"),
                (KEYS.secret_access_key, "secret"),
                (KEYS.session_token, "token"),
            ],
            "AKIA secret Some(\"token\")"
        )]
        #[case::a_profile(&[(KEYS.profile_name, "dev")], "AKIDDEV dev-secret None")]
        fn test_resolves_the_source_whose_options_are_set(
            #[case] set: &[(&str, &str)],
            #[case] expected: &str,
        ) {
            assert_that!(select(set), ok(eq(expected)));
        }

        #[rstest]
        #[case::a_session_token_alone(
            &[(KEYS.session_token, "token")],
            "athena.auth.x.access_key_id, athena.auth.x.secret_access_key"
        )]
        #[case::a_secret_alone(&[(KEYS.secret_access_key, "secret")], "athena.auth.x.access_key_id")]
        fn test_names_every_missing_access_key(
            #[case] set: &[(&str, &str)],
            #[case] missing: &str,
        ) {
            assert_that!(
                select(set),
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        eq(&format!(
                            "[athena] could not configure credentials: to use access keys, also \
                             set {missing}"
                        ))
                    )
                ])
            );
        }

        #[test]
        fn test_rejects_access_keys_with_a_profile() {
            let result = select(&[(KEYS.profile_name, "dev"), (KEYS.session_token, "token")]);

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        eq(
                            "[athena] could not configure credentials: access keys and a \
                             profile cannot be used together"
                        )
                    )
                ])
            );
        }
    }

    mod configure_base {
        use super::*;

        #[tokio::test]
        async fn test_loads_the_settings_of_the_named_profile() {
            let files = EnvConfigFiles::builder()
                .with_contents(
                    EnvConfigFileKind::Config,
                    "[default]\nregion = us-west-2\n[profile dev]\nregion = eu-west-3\n",
                )
                .build();
            let builder = aws_config::defaults(BehaviorVersion::latest())
                .env(Env::from_slice(&[]))
                .fs(Fs::from_slice(&[]))
                .profile_files(files);

            let base = IamCredentialSource::configure_base(
                &KEYS,
                builder,
                &build_options(&[(KEYS.profile_name, "dev")]),
            )
            .load()
            .await;

            assert_that!(
                base.region().map(ToString::to_string),
                some(eq("eu-west-3"))
            );
        }
    }
}
