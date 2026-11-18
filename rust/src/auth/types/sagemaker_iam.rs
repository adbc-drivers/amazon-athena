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
use crate::auth::stages::datazone_vending::DataZoneVending;
use crate::auth::stages::iam_credential_source::{IamCredentialSource, IamCredentialSourceKeys};
use crate::error::ErrorHelper;
use adbc_core::error::{Error, Result};
use aws_config::ConfigLoader;
use aws_credential_types::provider::SharedCredentialsProvider;
use driverbase::error::ErrorHelper as _;
use iref::Uri;

pub(in crate::auth) const DOMAIN_ID: &str = "athena.auth.sagemaker_iam.domain_id";
pub(in crate::auth) const PROJECT_ID: &str = "athena.auth.sagemaker_iam.project_id";
pub(in crate::auth) const DOMAIN_REGION: &str = "athena.auth.sagemaker_iam.domain_region";
pub(in crate::auth) const ENDPOINT: &str = "athena.auth.sagemaker_iam.endpoint";
pub(in crate::auth) const ACCESS_KEY_ID: &str = "athena.auth.sagemaker_iam.access_key_id";
pub(in crate::auth) const SECRET_ACCESS_KEY: &str = "athena.auth.sagemaker_iam.secret_access_key";
pub(in crate::auth) const SESSION_TOKEN: &str = "athena.auth.sagemaker_iam.session_token";
pub(in crate::auth) const PROFILE_NAME: &str = "athena.auth.sagemaker_iam.profile_name";

const IAM_CREDENTIAL_SOURCE_KEYS: IamCredentialSourceKeys = IamCredentialSourceKeys {
    access_key_id: ACCESS_KEY_ID,
    secret_access_key: SECRET_ACCESS_KEY,
    session_token: SESSION_TOKEN,
    profile_name: PROFILE_NAME,
};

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
    configure_base: configure_sagemaker_iam_base,
    build: build_sagemaker_iam,
};

fn invalid(message: String) -> Error {
    ErrorHelper::invalid_argument()
        .context("configure credentials")
        .message(message)
        .to_adbc()
}

fn configure_sagemaker_iam_base(builder: ConfigLoader, options: &AuthOptions) -> ConfigLoader {
    IamCredentialSource::configure_base(&IAM_CREDENTIAL_SOURCE_KEYS, builder, options)
}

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
    let credential_source = IamCredentialSource {
        keys: &IAM_CREDENTIAL_SOURCE_KEYS,
        inputs: &inputs,
    };
    let vending = data_zone_vending(&inputs)?;
    credential_source.then(vending).run(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::test_support::{build_empty_profile_files, build_options, requires, resolve};
    use adbc_core::error::Status;
    use aws_config::{BehaviorVersion, Region, SdkConfig};
    use aws_credential_types::Credentials;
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

    mod validate {
        use super::*;

        #[test]
        fn test_accepts_the_domain_and_project_ids() {
            let result = SAGEMAKER_IAM.validate(&with_ids(&[]));

            assert_that!(result, ok(anything()));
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

    mod build {
        use super::*;

        /// Builds the provider from `options` without resolving it; the
        /// option checks run here, before any request.
        fn build_with(options: &AuthOptions) -> adbc_core::error::Result<()> {
            let base = build_base();
            SAGEMAKER_IAM
                .build(AuthInputs {
                    options,
                    base: &base,
                    profile_files: &build_empty_profile_files(),
                    work_group: "primary",
                })
                .map(|_| ())
        }

        #[rstest]
        #[case(&[(ACCESS_KEY_ID, "AKIA"), (SECRET_ACCESS_KEY, "secret")])]
        #[case(&[(ACCESS_KEY_ID, "AKIA"), (SECRET_ACCESS_KEY, "secret"), (SESSION_TOKEN, "token")])]
        #[case(&[(DOMAIN_REGION, "eu-west-3"), (ENDPOINT, "https://datazone.example.com/")])]
        fn test_accepts_optional_settings(#[case] extra: &[(&'static str, &'static str)]) {
            let result = build_with(&with_ids(extra));

            assert_that!(result, ok(anything()));
        }

        #[test]
        fn test_hands_its_own_keys_to_the_iam_credential_source() {
            let result = build_with(&with_ids(&[(SESSION_TOKEN, "token")]));

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        all![
                            contains_substring(ACCESS_KEY_ID),
                            contains_substring(SECRET_ACCESS_KEY)
                        ]
                    )
                ])
            );
        }

        #[rstest]
        #[case("http://datazone.example.com")]
        #[case("datazone.example.com")]
        #[case("https://")]
        fn test_rejects_an_endpoint_that_is_not_an_https_url(#[case] endpoint: &'static str) {
            let result = build_with(&with_ids(&[(ENDPOINT, endpoint)]));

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

        fn build_base() -> SdkConfig {
            SdkConfig::builder()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::new(
                    "AKIDBASE", "secret", None, None, "test",
                )))
                .build()
        }
    }

    mod iam_credential_source_test {
        use super::*;

        #[test]
        fn test_hands_its_access_keys_to_the_iam_credential_source() {
            let base = SdkConfig::builder().build();
            let options = with_ids(&[
                (ACCESS_KEY_ID, "AKIDSTATIC"),
                (SECRET_ACCESS_KEY, "static-secret"),
                (SESSION_TOKEN, "static-token"),
            ]);
            let inputs = AuthInputs {
                options: &options,
                base: &base,
                profile_files: &build_empty_profile_files(),
                work_group: "primary",
            };

            let credentials = resolve(
                IamCredentialSource {
                    keys: &IAM_CREDENTIAL_SOURCE_KEYS,
                    inputs: &inputs,
                }
                .run(())
                .unwrap_or_else(|e| panic!("{e}")),
            );

            assert_that!(
                (
                    credentials.access_key_id(),
                    credentials.secret_access_key(),
                    credentials.session_token()
                ),
                eq(("AKIDSTATIC", "static-secret", Some("static-token")))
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
}
