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
use crate::auth::stages::identity_center_exchange::IdentityCenterExchange;
use crate::auth::stages::static_jwt::StaticJwt;
use adbc_core::error::Result;
use aws_credential_types::provider::SharedCredentialsProvider;

pub(in crate::auth) const WEB_IDENTITY_TOKEN: &str =
    "athena.auth.jwt_identity_center.web_identity_token";
pub(in crate::auth) const APPLICATION_ROLE_ARN: &str =
    "athena.auth.jwt_identity_center.application_role_arn";
pub(in crate::auth) const ROLE_SESSION_NAME: &str =
    "athena.auth.jwt_identity_center.role_session_name";
pub(in crate::auth) const IDC_APPLICATION_ARN: &str =
    "athena.auth.jwt_identity_center.idc_application_arn";
pub(in crate::auth) const ACCESS_ROLE_ARN: &str = "athena.auth.jwt_identity_center.access_role_arn";
pub(in crate::auth) const IDC_REGION: &str = "athena.auth.jwt_identity_center.idc_region";

pub(in crate::auth) static JWT_IDENTITY_CENTER: AuthType = AuthType {
    name: "jwt_identity_center",
    options: &[
        OptionSpec {
            key: WEB_IDENTITY_TOKEN,
            required: true,
            sensitive: true,
        },
        OptionSpec {
            key: APPLICATION_ROLE_ARN,
            required: true,
            sensitive: false,
        },
        OptionSpec {
            key: ROLE_SESSION_NAME,
            required: true,
            sensitive: false,
        },
        OptionSpec {
            key: IDC_APPLICATION_ARN,
            required: true,
            sensitive: false,
        },
        OptionSpec {
            key: ACCESS_ROLE_ARN,
            required: true,
            sensitive: false,
        },
        OptionSpec {
            key: IDC_REGION,
            required: false,
            sensitive: false,
        },
    ],
    configure_base: unchanged_base,
    build: build_jwt_identity_center,
    load_timeout: DEFAULT_LOAD_TIMEOUT,
};

fn build_jwt_identity_center(inputs: AuthInputs<'_>) -> Result<SharedCredentialsProvider> {
    StaticJwt {
        token: required(inputs.options, WEB_IDENTITY_TOKEN)?,
    }
    .then(identity_center_exchange(&inputs)?)
    .run(())
}

fn identity_center_exchange<'a>(inputs: &AuthInputs<'a>) -> Result<IdentityCenterExchange<'a>> {
    let options = inputs.options;
    Ok(IdentityCenterExchange {
        base: inputs.base,
        application_role_arn: required(options, APPLICATION_ROLE_ARN)?,
        idc_application_arn: required(options, IDC_APPLICATION_ARN)?,
        access_role_arn: required(options, ACCESS_ROLE_ARN)?,
        role_session_name: required(options, ROLE_SESSION_NAME)?,
        idc_region: options.get(IDC_REGION),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::options::AuthOptions;
    use crate::auth::test_support::{build_empty_profile_files, build_options};
    use aws_config::SdkConfig;
    use googletest::prelude::*;
    use rstest::*;

    const TOKEN: &str = "header.payload.signature";
    const APPLICATION_ROLE: &str = "arn:aws:iam::123456789012:role/application";
    const IDC_APPLICATION: &str =
        "arn:aws:sso::123456789012:application/ssoins-1111111111111111/apl-2222222222222222";
    const ACCESS_ROLE: &str = "arn:aws:iam::123456789012:role/access";

    fn build_jwt_identity_center_options(extra: &[(&str, &str)]) -> AuthOptions {
        let mut set = vec![
            (WEB_IDENTITY_TOKEN, TOKEN),
            (APPLICATION_ROLE_ARN, APPLICATION_ROLE),
            (ROLE_SESSION_NAME, "alice"),
            (IDC_APPLICATION_ARN, IDC_APPLICATION),
            (ACCESS_ROLE_ARN, ACCESS_ROLE),
        ];
        set.extend_from_slice(extra);
        build_options(&set)
    }

    mod build {
        use super::*;
        use aws_config::{BehaviorVersion, Region};
        use aws_credential_types::provider::ProvideCredentials;
        use aws_smithy_http_client::test_util::capture_request;

        #[tokio::test]
        async fn test_presents_the_token_option_to_sts() {
            let options = build_jwt_identity_center_options(&[]);
            let (http_client, rx) = capture_request(None);
            let base = SdkConfig::builder()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("us-east-1"))
                .http_client(http_client)
                .build();
            let provider = JWT_IDENTITY_CENTER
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
                contains_substring(format!("WebIdentityToken={TOKEN}"))
            );
        }
    }

    mod identity_center_exchange_test {
        use super::*;

        #[rstest]
        #[case::with_an_idc_region(&[(IDC_REGION, "eu-west-1")], Some("eu-west-1"))]
        #[case::without_an_idc_region(&[], None)]
        fn test_fills_the_stage_from_the_jwt_identity_center_options(
            #[case] extra: &[(&str, &str)],
            #[case] expected_region: Option<&str>,
        ) {
            let options = build_jwt_identity_center_options(extra);
            let base = SdkConfig::builder().build();
            let profile_files = build_empty_profile_files();
            let inputs = AuthInputs {
                options: &options,
                base: &base,
                profile_files: &profile_files,
                work_group: "primary",
            };

            let stage = identity_center_exchange(&inputs).unwrap_or_else(|e| panic!("{e}"));

            assert_that!(
                (
                    stage.application_role_arn,
                    stage.idc_application_arn,
                    stage.access_role_arn,
                    stage.role_session_name,
                    stage.idc_region,
                    std::ptr::eq(stage.base, &base),
                ),
                eq((
                    APPLICATION_ROLE,
                    IDC_APPLICATION,
                    ACCESS_ROLE,
                    "alice",
                    expected_region,
                    true
                ))
            );
        }
    }
}
