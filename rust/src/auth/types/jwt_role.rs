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
use crate::auth::registry::{
    AuthInputs, AuthType, DEFAULT_LOAD_TIMEOUT, OptionSpec, required, unchanged_base,
};
use crate::auth::stages::static_jwt::StaticJwt;
use crate::auth::stages::web_identity::WebIdentity;
use crate::error::ErrorHelper;
use adbc_core::error::Result;
use aws_credential_types::provider::SharedCredentialsProvider;
use driverbase::error::ErrorHelper as _;

pub(in crate::auth) const WEB_IDENTITY_TOKEN: &str = "athena.auth.jwt_role.web_identity_token";
pub(in crate::auth) const ROLE_ARN: &str = "athena.auth.jwt_role.role_arn";
pub(in crate::auth) const ROLE_SESSION_NAME: &str = "athena.auth.jwt_role.role_session_name";
pub(in crate::auth) const ROLE_SESSION_DURATION_SECONDS: &str =
    "athena.auth.jwt_role.role_session_duration_seconds";

pub(in crate::auth) static JWT_ROLE: AuthType = AuthType {
    name: "jwt_role",
    options: &[
        OptionSpec {
            key: WEB_IDENTITY_TOKEN,
            required: true,
            sensitive: true,
        },
        OptionSpec {
            key: ROLE_ARN,
            required: true,
            sensitive: false,
        },
        OptionSpec {
            key: ROLE_SESSION_NAME,
            required: true,
            sensitive: false,
        },
        OptionSpec {
            key: ROLE_SESSION_DURATION_SECONDS,
            required: false,
            sensitive: false,
        },
    ],
    configure_base: unchanged_base,
    build: build_jwt_role,
    load_timeout: DEFAULT_LOAD_TIMEOUT,
};

fn build_jwt_role(inputs: AuthInputs<'_>) -> Result<SharedCredentialsProvider> {
    StaticJwt {
        token: required(inputs.options, WEB_IDENTITY_TOKEN)?,
    }
    .then(web_identity(&inputs)?)
    .run(())
}

fn web_identity<'a>(inputs: &AuthInputs<'a>) -> Result<WebIdentity<'a>> {
    let options = inputs.options;
    Ok(WebIdentity {
        base: inputs.base,
        role_arn: required(options, ROLE_ARN)?,
        role_session_name: required(options, ROLE_SESSION_NAME)?,
        duration_seconds: options
            .get(ROLE_SESSION_DURATION_SECONDS)
            .map(parse_duration)
            .transpose()?,
    })
}

fn parse_duration(value: &str) -> Result<i32> {
    value.parse().map_err(|e| {
        ErrorHelper::invalid_argument()
            .context("configure credentials")
            .message(format!(
                "{ROLE_SESSION_DURATION_SECONDS} must be a whole number of seconds (got {value:?}: {e})"
            ))
            .to_adbc()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::test_support::{build_empty_profile_files, build_options};
    use adbc_core::error::{Error, Status};
    use aws_config::SdkConfig;
    use googletest::prelude::*;
    use rstest::*;

    const TOKEN: &str = "header.payload.signature";
    const ROLE: &str = "arn:aws:iam::123456789012:role/analyst";

    mod build {
        use super::*;
        use aws_config::{BehaviorVersion, Region};
        use aws_credential_types::provider::ProvideCredentials;
        use aws_smithy_http_client::test_util::capture_request;

        #[rstest]
        #[case::with_a_duration(&[(ROLE_SESSION_DURATION_SECONDS, "7200")], Some("DurationSeconds=7200"))]
        #[case::without_a_duration(&[], None)]
        #[tokio::test]
        async fn test_sends_the_jwt_role_options_to_sts(
            #[case] duration: &[(&str, &str)],
            #[case] expected_duration: Option<&str>,
        ) {
            let mut set = vec![
                (WEB_IDENTITY_TOKEN, TOKEN),
                (ROLE_ARN, ROLE),
                (ROLE_SESSION_NAME, "alice"),
            ];
            set.extend_from_slice(duration);
            let options = build_options(&set);
            let (http_client, rx) = capture_request(None);
            let base = SdkConfig::builder()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("us-east-1"))
                .http_client(http_client)
                .build();
            let provider = JWT_ROLE
                .build(AuthInputs {
                    options: &options,
                    base: &base,
                    profile_files: &build_empty_profile_files(),
                    work_group: "primary",
                })
                .unwrap_or_else(|e| panic!("build failed: {e}"));

            let _ = provider.provide_credentials().await;

            let request = rx.expect_request();
            let body =
                String::from_utf8_lossy(request.body().bytes().unwrap_or_default()).to_string();
            assert_that!(
                body,
                all![
                    contains_substring(format!("WebIdentityToken={TOKEN}")),
                    contains_substring(
                        "RoleArn=arn%3Aaws%3Aiam%3A%3A123456789012%3Arole%2Fanalyst"
                    ),
                    contains_substring("RoleSessionName=alice"),
                ]
            );
            match expected_duration {
                Some(duration) => assert_that!(body, contains_substring(duration)),
                None => assert_that!(body, not(contains_substring("DurationSeconds"))),
            }
        }

        #[rstest]
        #[case::with_a_unit("1h", "invalid digit found in string")]
        #[case::beyond_i32("2147483648", "number too large to fit in target type")]
        fn test_rejects_a_duration_that_is_not_a_whole_number(
            #[case] value: &str,
            #[case] reason: &str,
        ) {
            let options = build_options(&[
                (WEB_IDENTITY_TOKEN, TOKEN),
                (ROLE_ARN, ROLE),
                (ROLE_SESSION_NAME, "alice"),
                (ROLE_SESSION_DURATION_SECONDS, value),
            ]);
            let base = SdkConfig::builder().build();

            let result = JWT_ROLE.build(AuthInputs {
                options: &options,
                base: &base,
                profile_files: &build_empty_profile_files(),
                work_group: "primary",
            });

            assert_that!(
                result.map(|_| ()),
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        eq(&format!(
                            "[athena] could not configure credentials: \
                             athena.auth.jwt_role.role_session_duration_seconds must be a whole \
                             number of seconds (got {value:?}: {reason})"
                        ))
                    )
                ])
            );
        }
    }
}
