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

use crate::auth::jwt::Jwt;
use crate::auth::pipeline::AuthStage;
use crate::auth::sts;
use adbc_core::error::Result;
use aws_config::SdkConfig;
use aws_credential_types::provider::error::CredentialsError;
use aws_credential_types::provider::{self, ProvideCredentials, SharedCredentialsProvider, future};
use aws_sdk_sts::Client;
use aws_sdk_sts::config::IdentityCache;

/// Exchanges the web identity token it is given for the credentials of an
/// IAM role.
pub(crate) struct WebIdentity<'a> {
    pub(crate) base: &'a SdkConfig,
    pub(crate) role_arn: &'a str,
    pub(crate) role_session_name: &'a str,
    pub(crate) duration_seconds: Option<i32>,
}

impl AuthStage<Jwt> for WebIdentity<'_> {
    type Out = SharedCredentialsProvider;

    fn run(&self, web_identity_token: Jwt) -> Result<SharedCredentialsProvider> {
        Ok(SharedCredentialsProvider::new(
            self.role_credentials(web_identity_token),
        ))
    }
}

impl WebIdentity<'_> {
    fn role_credentials(&self, web_identity_token: Jwt) -> RoleCredentials {
        RoleCredentials {
            sts: Client::from_conf(
                aws_sdk_sts::config::Builder::from(self.base)
                    .identity_cache(IdentityCache::no_cache())
                    .build(),
            ),
            web_identity_token,
            role_arn: self.role_arn.to_string(),
            role_session_name: self.role_session_name.to_string(),
            duration_seconds: self.duration_seconds,
        }
    }
}

/// Calls STS `AssumeRoleWithWebIdentity` with the same token on every call.
#[derive(Debug)]
struct RoleCredentials {
    sts: Client,
    web_identity_token: Jwt,
    role_arn: String,
    role_session_name: String,
    duration_seconds: Option<i32>,
}

impl ProvideCredentials for RoleCredentials {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        future::ProvideCredentials::new(self.load())
    }
}

impl RoleCredentials {
    async fn load(&self) -> provider::Result {
        let output = self
            .sts
            .assume_role_with_web_identity()
            .web_identity_token(self.web_identity_token.as_str())
            .role_arn(&self.role_arn)
            .role_session_name(&self.role_session_name)
            .set_duration_seconds(self.duration_seconds)
            .send()
            .await
            .map_err(CredentialsError::provider_error)?;
        sts::into_credentials(output.credentials, "WebIdentityToken")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_config::BehaviorVersion;
    use aws_sdk_sts::config::Region;
    use aws_sdk_sts::operation::assume_role_with_web_identity::{
        AssumeRoleWithWebIdentityError, AssumeRoleWithWebIdentityOutput,
    };
    use aws_sdk_sts::types::Credentials as Issued;
    use aws_smithy_mocks::{
        MockResponseInterceptor, Rule, RuleMode, create_mock_http_client, mock,
    };
    use aws_smithy_runtime_api::http::Response as HttpResponse;
    use aws_smithy_types::DateTime;
    use googletest::prelude::*;
    use rstest::*;

    const TOKEN: &str = "header.payload.signature";

    fn build_stage(base: &SdkConfig, duration_seconds: Option<i32>) -> WebIdentity<'_> {
        WebIdentity {
            base,
            role_arn: "arn:aws:iam::123456789012:role/analyst",
            role_session_name: "alice",
            duration_seconds,
        }
    }

    fn build_token() -> Jwt {
        Jwt::new(TOKEN.to_string())
    }

    fn build_base() -> SdkConfig {
        SdkConfig::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .build()
    }

    fn build_mocked(stage: &WebIdentity<'_>, token: Jwt, rule: &Rule) -> RoleCredentials {
        let mut credentials = stage.role_credentials(token);
        credentials.sts = Client::from_conf(
            credentials
                .sts
                .config()
                .to_builder()
                .http_client(create_mock_http_client())
                .interceptor(
                    MockResponseInterceptor::new()
                        .rule_mode(RuleMode::MatchAny)
                        .with_rule(rule),
                )
                .build(),
        );
        credentials
    }

    fn build_output() -> AssumeRoleWithWebIdentityOutput {
        AssumeRoleWithWebIdentityOutput::builder()
            .credentials(
                Issued::builder()
                    .access_key_id("ASIAROLE")
                    .secret_access_key("role-secret")
                    .session_token("role-token")
                    .expiration(DateTime::from_secs(1_794_571_200))
                    .build()
                    .expect("issued credentials"),
            )
            .build()
    }

    fn issue_rule() -> Rule {
        mock!(Client::assume_role_with_web_identity).then_output(build_output)
    }

    mod assuming_the_role {
        use super::*;

        #[rstest]
        #[case::with_a_duration(Some(7200))]
        #[case::without_a_duration(None)]
        #[tokio::test]
        async fn test_sends_the_token_role_and_session_it_was_given(
            #[case] duration_seconds: Option<i32>,
        ) {
            let base = build_base();
            let rule = mock!(Client::assume_role_with_web_identity)
                .match_requests(move |request| {
                    request.web_identity_token() == Some(TOKEN)
                        && request.role_arn() == Some("arn:aws:iam::123456789012:role/analyst")
                        && request.role_session_name() == Some("alice")
                        && request.duration_seconds() == duration_seconds
                })
                .then_output(build_output);

            let result = build_mocked(
                &build_stage(&base, duration_seconds),
                Jwt::new(TOKEN.to_string()),
                &rule,
            )
            .provide_credentials()
            .await;

            assert_that!(
                result.map(|creds| creds.access_key_id().to_string()),
                ok(eq("ASIAROLE"))
            );
            assert_that!(rule.num_calls(), eq(1));
        }

        #[tokio::test]
        async fn test_calls_sts_again_on_every_call() {
            let base = build_base();
            let rule = issue_rule();
            let provider = build_mocked(&build_stage(&base, None), build_token(), &rule);

            provider.provide_credentials().await.expect("credentials");
            provider.provide_credentials().await.expect("credentials");

            assert_that!(rule.num_calls(), eq(2));
        }
    }

    mod sts_errors {
        use super::*;
        use aws_sdk_sts::error::SdkError;
        use aws_sdk_sts::types::error::ExpiredTokenException;

        #[tokio::test]
        async fn test_keeps_the_sts_error_as_the_cause() {
            let base = build_base();
            let rule = mock!(Client::assume_role_with_web_identity).then_error(|| {
                AssumeRoleWithWebIdentityError::ExpiredTokenException(
                    ExpiredTokenException::builder()
                        .message("Token expired")
                        .build(),
                )
            });

            let error = build_mocked(&build_stage(&base, None), build_token(), &rule)
                .provide_credentials()
                .await
                .expect_err("STS refuses the token");

            assert_that!(error, pat!(CredentialsError::ProviderError(anything())));
            assert_that!(
                std::error::Error::source(&error)
                    .and_then(|cause| cause
                        .downcast_ref::<SdkError<AssumeRoleWithWebIdentityError, HttpResponse>>())
                    .and_then(|cause| cause.as_service_error())
                    .map(|service| service.is_expired_token_exception()),
                some(eq(true))
            );
        }
    }

    mod role_credentials_test {
        use super::*;

        #[test]
        fn test_uses_the_base_region() {
            let base = SdkConfig::builder()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("eu-west-3"))
                .build();

            let credentials = build_stage(&base, None).role_credentials(build_token());

            assert_that!(
                credentials.sts.config().region().map(ToString::to_string),
                some(eq("eu-west-3"))
            );
        }

        #[test]
        fn test_debug_output_hides_the_token() {
            let base = build_base();

            let credentials = build_stage(&base, None).role_credentials(build_token());

            assert_that!(format!("{credentials:?}"), not(contains_substring(TOKEN)));
        }
    }
}
