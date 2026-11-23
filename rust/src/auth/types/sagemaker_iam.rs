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

use crate::auth::pipeline::AuthStage;
use crate::auth::registry::{AuthInputs, AuthType, OptionSpec, invalid, required, unchanged_base};
use crate::auth::select::{StageEntry, select_stage};
use crate::auth::stages::datazone_vending::DataZoneVending;
use crate::auth::stages::default_chain::DefaultChain;
use crate::auth::stages::profile_chain::ProfileChain;
use crate::auth::stages::static_keys::StaticKeys;
use adbc_core::error::Result;
use aws_credential_types::provider::SharedCredentialsProvider;
use iref::Uri;

const PREFIX: &str = "athena.auth.sagemaker_iam";

pub(in crate::auth) const DOMAIN_ID: &str = "athena.auth.sagemaker_iam.domain_id";
pub(in crate::auth) const PROJECT_ID: &str = "athena.auth.sagemaker_iam.project_id";
pub(in crate::auth) const DOMAIN_REGION: &str = "athena.auth.sagemaker_iam.domain_region";
pub(in crate::auth) const ENDPOINT: &str = "athena.auth.sagemaker_iam.endpoint";
pub(in crate::auth) const SOURCE_TYPE: &str = "athena.auth.sagemaker_iam.type";
pub(in crate::auth) const ACCESS_KEY_ID: &str =
    "athena.auth.sagemaker_iam.access_key.access_key_id";
pub(in crate::auth) const SECRET_ACCESS_KEY: &str =
    "athena.auth.sagemaker_iam.access_key.secret_access_key";
pub(in crate::auth) const SESSION_TOKEN: &str =
    "athena.auth.sagemaker_iam.access_key.session_token";
pub(in crate::auth) const PROFILE_NAME: &str = "athena.auth.sagemaker_iam.profile.profile_name";

/// The credential sources `athena.auth.sagemaker_iam.type` can select.
static CREDENTIAL_SOURCES: &[StageEntry<SharedCredentialsProvider>] = &[
    StageEntry::of::<DefaultChain>(),
    StageEntry::of::<StaticKeys>(),
    StageEntry::of::<ProfileChain>(),
];

pub(in crate::auth) static SAGEMAKER_IAM: AuthType = AuthType {
    name: "sagemaker_iam",
    options: &[
        OptionSpec {
            key: DOMAIN_ID,
            required: true,
            sensitive: false,
        },
        OptionSpec {
            key: PROJECT_ID,
            required: true,
            sensitive: false,
        },
        OptionSpec {
            key: DOMAIN_REGION,
            required: false,
            sensitive: false,
        },
        OptionSpec {
            key: ENDPOINT,
            required: false,
            sensitive: false,
        },
        OptionSpec {
            key: SOURCE_TYPE,
            required: true,
            sensitive: false,
        },
        OptionSpec {
            key: ACCESS_KEY_ID,
            required: false,
            sensitive: false,
        },
        OptionSpec {
            key: SECRET_ACCESS_KEY,
            required: false,
            sensitive: true,
        },
        OptionSpec {
            key: SESSION_TOKEN,
            required: false,
            sensitive: true,
        },
        OptionSpec {
            key: PROFILE_NAME,
            required: false,
            sensitive: false,
        },
    ],
    configure_base: unchanged_base,
    build: build_sagemaker_iam,
};

fn is_https_url(value: &str) -> bool {
    Uri::new(value).is_ok_and(|uri| {
        uri.scheme().as_str().eq_ignore_ascii_case("https")
            && uri
                .authority()
                .is_some_and(|authority| !authority.host().as_str().is_empty())
    })
}

fn data_zone_vending<'a>(inputs: &AuthInputs<'a>) -> Result<DataZoneVending<'a>> {
    let endpoint = inputs.options.get(ENDPOINT);
    if let Some(endpoint) = endpoint.filter(|endpoint| !is_https_url(endpoint)) {
        return Err(invalid(format!(
            "{ENDPOINT} must be an https URL (got {endpoint:?})"
        )));
    }
    Ok(DataZoneVending {
        base: inputs.base,
        domain_id: required(inputs.options, DOMAIN_ID)?,
        project_id: required(inputs.options, PROJECT_ID)?,
        domain_region: inputs.options.get(DOMAIN_REGION),
        endpoint,
        work_group: inputs.work_group,
    })
}

fn build_sagemaker_iam(inputs: AuthInputs<'_>) -> Result<SharedCredentialsProvider> {
    select_stage(PREFIX, CREDENTIAL_SOURCES, &inputs)?
        .then(data_zone_vending(&inputs)?)
        .run(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::options::AuthOptions;
    use crate::auth::registry::find_option;
    use crate::auth::test_support::{
        build_base_with_credentials, build_empty_profile_files, build_options, requires, resolve,
    };
    use adbc_core::error::{Error, Status};
    use aws_config::{BehaviorVersion, SdkConfig};
    use aws_runtime::env_config::file::{EnvConfigFileKind, EnvConfigFiles};
    use aws_types::os_shim_internal::{Env, Fs};
    use googletest::prelude::*;
    use rstest::*;

    const IDS: [(&str, &str); 2] = [(DOMAIN_ID, "dzd_test"), (PROJECT_ID, "prj_test")];

    fn with_ids(extra: &[(&'static str, &'static str)]) -> AuthOptions {
        let mut values = IDS.to_vec();
        values.extend_from_slice(extra);
        build_options(&values)
    }

    fn invalid_message(message: &str) -> String {
        format!("[athena] could not configure credentials: {message}")
    }

    /// The options of each credential source, as a caller sets them.
    const SOURCES: &[&[(&str, &str)]] = &[
        &[(SOURCE_TYPE, "iam")],
        &[
            (SOURCE_TYPE, "access_key"),
            (ACCESS_KEY_ID, "AKIA"),
            (SECRET_ACCESS_KEY, "secret"),
            (SESSION_TOKEN, "token"),
        ],
        &[(SOURCE_TYPE, "profile"), (PROFILE_NAME, "dev")],
    ];

    mod validate {
        use super::*;

        #[test]
        fn test_accepts_the_options_of_each_credential_source() {
            for source in SOURCES {
                let result = SAGEMAKER_IAM.validate(&with_ids(source));

                assert_that!(result, ok(anything()), "{source:?}");
            }
        }

        #[test]
        fn test_requires_the_credential_source_type() {
            let result = SAGEMAKER_IAM.validate(&with_ids(&[]));

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(Error.message, requires(SOURCE_TYPE, "sagemaker_iam"))
                ])
            );
        }

        #[rstest]
        #[case(&[(PROJECT_ID, "prj_test")], DOMAIN_ID)]
        #[case(&[(DOMAIN_ID, "dzd_test")], PROJECT_ID)]
        fn test_requires_the_ids(#[case] set: &[(&str, &str)], #[case] missing: &str) {
            let result = SAGEMAKER_IAM.validate(&build_options(set));

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(Error.message, requires(missing, "sagemaker_iam"))
                ])
            );
        }
    }

    mod options {
        use super::*;

        #[gtest]
        fn test_does_not_accept_the_flat_credential_keys() {
            for key in [
                "athena.auth.sagemaker_iam.access_key_id",
                "athena.auth.sagemaker_iam.secret_access_key",
                "athena.auth.sagemaker_iam.session_token",
                "athena.auth.sagemaker_iam.profile_name",
            ] {
                expect_that!(find_option(key).map(|spec| spec.key), none(), "{key}");
            }
        }

        #[test]
        fn test_hides_the_nested_secret_access_key() {
            assert_that!(
                find_option(SECRET_ACCESS_KEY).map(OptionSpec::is_sensitive),
                some(eq(true))
            );
        }
    }

    mod configure_base {
        use super::*;

        #[tokio::test]
        async fn test_does_not_load_the_settings_of_a_profile_source() {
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

            let base = SAGEMAKER_IAM
                .configure_base(
                    builder,
                    &with_ids(&[(SOURCE_TYPE, "profile"), (PROFILE_NAME, "dev")]),
                )
                .load()
                .await;

            assert_that!(
                base.region().map(ToString::to_string),
                some(eq("us-west-2"))
            );
        }
    }

    mod build {
        use super::*;

        /// Builds the provider from `options` without resolving it; the
        /// option checks run here, before any request.
        fn build_with(options: &AuthOptions) -> adbc_core::error::Result<()> {
            let base = build_base_with_credentials("AKIDBASE");
            SAGEMAKER_IAM
                .build(AuthInputs {
                    options,
                    base: &base,
                    profile_files: &build_empty_profile_files(),
                    work_group: "primary",
                })
                .map(|_| ())
        }

        #[test]
        fn test_accepts_each_credential_source() {
            for source in SOURCES {
                let result = build_with(&with_ids(source));

                assert_that!(result, ok(anything()), "{source:?}");
            }
        }

        #[rstest]
        #[case::unset(&[], "requires: athena.auth.sagemaker_iam.type")]
        #[case::empty(&[(SOURCE_TYPE, "")], "requires: athena.auth.sagemaker_iam.type")]
        #[case::unknown(
            &[(SOURCE_TYPE, "bogus")],
            "invalid athena.auth.sagemaker_iam.type: \"bogus\""
        )]
        #[case::stray(
            &[
                (SOURCE_TYPE, "access_key"),
                (ACCESS_KEY_ID, "AKIA"),
                (SECRET_ACCESS_KEY, "secret"),
                (PROFILE_NAME, "dev"),
            ],
            "athena.auth.sagemaker_iam.type is \"access_key\", which does not use: \
             athena.auth.sagemaker_iam.profile.profile_name"
        )]
        fn test_reports_a_credential_type_problem(
            #[case] set: &[(&'static str, &'static str)],
            #[case] message: &str,
        ) {
            let result = build_with(&with_ids(set));

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(Error.message, eq(&invalid_message(message)))
                ])
            );
        }

        #[test]
        fn test_reads_the_credential_source_under_its_own_prefix() {
            let result = build_with(&with_ids(&[(SOURCE_TYPE, "access_key")]));

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        eq("[athena] could not configure credentials: requires: \
                            athena.auth.sagemaker_iam.access_key.access_key_id")
                    )
                ])
            );
        }

        #[rstest]
        #[case("http://datazone.example.com")]
        #[case("datazone.example.com")]
        #[case("https://")]
        fn test_rejects_an_endpoint_that_is_not_an_https_url(#[case] endpoint: &'static str) {
            let result = build_with(&with_ids(&[(SOURCE_TYPE, "iam"), (ENDPOINT, endpoint)]));

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        eq(&invalid_message(&format!(
                            "athena.auth.sagemaker_iam.endpoint must be an https URL (got \
                             {endpoint:?})"
                        )))
                    )
                ])
            );
        }
    }

    mod data_zone_vending_test {
        use super::*;

        #[test]
        fn test_hands_its_options_and_the_work_group_to_the_stage() {
            let base = SdkConfig::builder().build();
            let options = with_ids(&[
                (DOMAIN_REGION, "eu-west-3"),
                (ENDPOINT, "https://datazone.example.com"),
            ]);
            let inputs = AuthInputs {
                options: &options,
                base: &base,
                profile_files: &build_empty_profile_files(),
                work_group: "analytics",
            };

            let vending = data_zone_vending(&inputs).unwrap_or_else(|e| panic!("{e}"));

            assert_that!(
                (
                    vending.domain_id,
                    vending.project_id,
                    vending.domain_region,
                    vending.endpoint,
                    vending.work_group,
                ),
                eq((
                    "dzd_test",
                    "prj_test",
                    Some("eu-west-3"),
                    Some("https://datazone.example.com"),
                    "analytics",
                ))
            );
        }
    }

    mod credential_sources {
        use super::*;

        /// The value the test sets for each nested option.
        fn test_value(key: &str) -> &'static str {
            match key.rsplit('.').next() {
                Some("access_key_id") => "AKIDNESTED",
                Some("secret_access_key") => "nested-secret",
                Some("session_token") => "nested-token",
                Some("profile_name") => "dev",
                _ => panic!("no test value for {key}"),
            }
        }

        /// The credentials each source resolves when every option declared
        /// under it is set: its own, the `dev` profile's or the base config's.
        const EXPECTED: &[(&str, &str)] = &[
            ("iam", "AKIDBASE secret None"),
            (
                "access_key",
                "AKIDNESTED nested-secret Some(\"nested-token\")",
            ),
            ("profile", "AKIDDEV dev-secret None"),
        ];

        fn resolve_source(name: &str) -> adbc_core::error::Result<String> {
            let nested = format!("{PREFIX}.{name}.");
            let mut options = build_options(&[(SOURCE_TYPE, name)]);
            for spec in SAGEMAKER_IAM.options {
                if spec.key.starts_with(&nested) {
                    options.set(spec.key, test_value(spec.key));
                }
            }
            let base = build_base_with_credentials("AKIDBASE");
            let files = EnvConfigFiles::builder()
                .with_contents(
                    EnvConfigFileKind::Credentials,
                    "[dev]\naws_access_key_id = AKIDDEV\naws_secret_access_key = dev-secret\n",
                )
                .build();
            let inputs = AuthInputs {
                options: &options,
                base: &base,
                profile_files: &files,
                work_group: "primary",
            };
            select_stage(PREFIX, CREDENTIAL_SOURCES, &inputs)
                .and_then(|stage| stage.run(()))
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

        #[test]
        fn test_covers_every_credential_source() {
            let names: Vec<&str> = CREDENTIAL_SOURCES.iter().map(|entry| entry.name).collect();
            let expected: Vec<&str> = EXPECTED.iter().map(|(name, _)| *name).collect();

            assert_that!(names, eq(&expected));
        }

        #[gtest]
        fn test_reads_every_option_declared_under_each_source() {
            for (name, credentials) in EXPECTED {
                expect_that!(resolve_source(name), ok(eq(credentials)), "source {name}");
            }
        }

        #[gtest]
        fn test_declares_nested_options_only_under_a_source() {
            let names: Vec<&str> = CREDENTIAL_SOURCES.iter().map(|entry| entry.name).collect();
            for spec in SAGEMAKER_IAM.options {
                let below = spec
                    .key
                    .strip_prefix(&format!("{PREFIX}."))
                    .unwrap_or(spec.key);
                if let Some((source, _)) = below.split_once('.') {
                    expect_that!(names, contains(eq(&source)), "key {}", spec.key);
                }
            }
        }
    }
}
