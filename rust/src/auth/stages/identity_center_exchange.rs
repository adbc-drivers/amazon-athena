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

use crate::auth::expiring_cache::{Expires, ExpiringCache};
use crate::auth::jwt::Jwt;
use crate::auth::pipeline::AuthStage;
use crate::auth::stages::web_identity::WebIdentity;
use crate::auth::sts;
use crate::error::ErrorHelper;
use adbc_core::error::Result;
use aws_config::SdkConfig;
use aws_credential_types::Credentials;
use aws_credential_types::provider::error::CredentialsError;
use aws_credential_types::provider::{self, ProvideCredentials, SharedCredentialsProvider, future};
use aws_sdk_sts::types::ProvidedContext;
use aws_types::region::Region;
use driverbase::error::ErrorHelper as _;
use std::time::{Duration, SystemTime};

const JWT_BEARER: &str = "urn:ietf:params:oauth:grant-type:jwt-bearer";
const REFRESH_TOKEN: &str = "refresh_token";
const REFRESH_TOKEN_TYPE: &str = "urn:ietf:params:oauth:token-type:refresh_token";

static CREATE_TOKEN_WITH_IAM: ExpiringCache<CreateTokenWithIamKey, IdcToken> =
    ExpiringCache::new(Duration::from_secs(180));

/// Exchanges the JWT it is given with IAM Identity Center for an identity
/// context, signed by the application role it assumes with the same JWT, then
/// assumes the access role with that context.
pub(crate) struct IdentityCenterExchange<'a> {
    pub(crate) base: &'a SdkConfig,
    pub(crate) application_role_arn: &'a str,
    pub(crate) idc_application_arn: &'a str,
    pub(crate) access_role_arn: &'a str,
    pub(crate) role_session_name: &'a str,
    pub(crate) idc_region: Option<&'a str>,
}

impl AuthStage<Jwt> for IdentityCenterExchange<'_> {
    type Out = SharedCredentialsProvider;

    fn run(&self, web_identity_token: Jwt) -> Result<SharedCredentialsProvider> {
        let application_role = WebIdentity {
            base: self.base,
            role_arn: self.application_role_arn,
            role_session_name: self.role_session_name,
            duration_seconds: None,
        }
        .run(web_identity_token.clone())?;
        Ok(SharedCredentialsProvider::new(
            self.identity_enhanced_credentials(web_identity_token, application_role)?,
        ))
    }
}

impl IdentityCenterExchange<'_> {
    fn identity_enhanced_credentials(
        &self,
        web_identity_token: Jwt,
        application_role: SharedCredentialsProvider,
    ) -> Result<IdentityEnhancedCredentials> {
        let partition = self.access_role_partition()?;

        let mut base_without_credentials_builder = self.base.to_builder();
        base_without_credentials_builder.set_credentials_provider(None);
        let base_without_credentials = base_without_credentials_builder.build();

        let mut ssooidc_config = aws_sdk_ssooidc::config::Builder::from(&base_without_credentials)
            .identity_cache(aws_sdk_ssooidc::config::IdentityCache::no_cache());
        if let Some(region) = self.idc_region {
            ssooidc_config = ssooidc_config.region(Region::new(region.to_string()));
        }
        let ssooidc = aws_sdk_ssooidc::Client::from_conf(ssooidc_config.build());

        let sts_config = aws_sdk_sts::config::Builder::from(&base_without_credentials)
            .identity_cache(aws_sdk_sts::config::IdentityCache::no_cache());

        let cache_key = CreateTokenWithIamKey {
            jwt: web_identity_token,
            idc_application_arn: self.idc_application_arn.to_string(),
            application_role_arn: self.application_role_arn.to_string(),
            idc_region: ssooidc.config().region().map(ToString::to_string),
        };
        Ok(IdentityEnhancedCredentials {
            application_role,
            ssooidc,
            sts: aws_sdk_sts::Client::from_conf(sts_config.build()),
            cache_key,
            access_role_arn: self.access_role_arn.to_string(),
            role_session_name: self.role_session_name.to_string(),
            provider_arn: format!("arn:{partition}:iam::aws:contextProvider/IdentityCenter"),
        })
    }

    fn access_role_partition(&self) -> Result<&str> {
        match self
            .access_role_arn
            .split(':')
            .collect::<Vec<_>>()
            .as_slice()
        {
            ["arn", partition, "iam", "", account, resource]
                if !partition.is_empty()
                    && !account.is_empty()
                    && resource.starts_with("role/") =>
            {
                Ok(partition)
            }
            _ => Err(ErrorHelper::invalid_argument()
                .context("configure credentials")
                .message(format!(
                    "the access role {:?} is not an IAM role ARN",
                    self.access_role_arn
                ))
                .to_adbc()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct CreateTokenWithIamKey {
    jwt: Jwt,
    idc_application_arn: String,
    application_role_arn: String,
    idc_region: Option<String>,
}

#[derive(Clone)]
struct IdcToken {
    identity_context: String,
    refresh_token: Option<String>,
    expires_at: SystemTime,
}

impl Expires for IdcToken {
    fn expires_at(&self) -> Option<SystemTime> {
        Some(self.expires_at)
    }
}

/// Assumes the access role with an identity context from IAM Identity Center
/// on every call, reusing the process-wide IdC token while it is fresh.
#[derive(Debug)]
struct IdentityEnhancedCredentials {
    application_role: SharedCredentialsProvider,
    ssooidc: aws_sdk_ssooidc::Client,
    sts: aws_sdk_sts::Client,
    cache_key: CreateTokenWithIamKey,
    access_role_arn: String,
    role_session_name: String,
    provider_arn: String,
}

impl ProvideCredentials for IdentityEnhancedCredentials {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        future::ProvideCredentials::new(self.load())
    }
}

impl IdentityEnhancedCredentials {
    async fn load(&self) -> provider::Result {
        let application = self.application_role.provide_credentials().await?;
        let identity_context = self.identity_context(&application).await?;
        let output = self
            .sts
            .assume_role()
            .role_arn(&self.access_role_arn)
            .role_session_name(&self.role_session_name)
            .provided_contexts(
                ProvidedContext::builder()
                    .provider_arn(&self.provider_arn)
                    .context_assertion(identity_context)
                    .build(),
            )
            .customize()
            .config_override(
                aws_sdk_sts::config::Builder::default().credentials_provider(application),
            )
            .send()
            .await
            .map_err(CredentialsError::provider_error)?;
        sts::into_credentials(output.credentials, "JwtTrustedIdentityPropagation")
    }

    /// The JWT is presented only when there is no IdC token, or the IdC token
    /// has no refresh token.
    async fn identity_context(
        &self,
        application: &Credentials,
    ) -> std::result::Result<String, CredentialsError> {
        let idc_token = CREATE_TOKEN_WITH_IAM
            .get_or_fetch(&self.cache_key, |previous| async move {
                let refresh_token = previous.and_then(|idc_token| idc_token.refresh_token);
                let request = self
                    .ssooidc
                    .create_token_with_iam()
                    .client_id(&self.cache_key.idc_application_arn);
                let request = match refresh_token.clone() {
                    Some(token) => request
                        .grant_type(REFRESH_TOKEN)
                        .requested_token_type(REFRESH_TOKEN_TYPE)
                        .refresh_token(token),
                    None => request
                        .grant_type(JWT_BEARER)
                        .assertion(self.cache_key.jwt.as_str()),
                };
                let output = request
                    .customize()
                    .config_override(
                        aws_sdk_ssooidc::config::Builder::default()
                            .credentials_provider(application.clone()),
                    )
                    .send()
                    .await
                    .map_err(CredentialsError::provider_error)?;
                let Some(identity_context) = output
                    .aws_additional_details()
                    .and_then(|details| details.identity_context())
                else {
                    return Err(CredentialsError::provider_error(
                        "IAM Identity Center returned no identity context",
                    ));
                };
                let expires_in =
                    Duration::from_secs(u64::try_from(output.expires_in()).unwrap_or(0));
                Ok(IdcToken {
                    identity_context: identity_context.to_string(),
                    refresh_token: output.refresh_token().map(str::to_string).or(refresh_token),
                    expires_at: SystemTime::now() + expires_in,
                })
            })
            .await?;
        Ok(idc_token.identity_context)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adbc_core::error::{Error, Status};
    use aws_config::BehaviorVersion;
    use aws_credential_types::credential_fn::provide_credentials_fn;
    use aws_sdk_ssooidc::operation::create_token_with_iam::{
        CreateTokenWithIAMError, CreateTokenWithIamOutput,
    };
    use aws_sdk_ssooidc::types::AwsAdditionalDetails;
    use aws_sdk_ssooidc::types::error::InvalidGrantException;
    use aws_sdk_sts::operation::assume_role::{AssumeRoleError, AssumeRoleOutput};
    use aws_sdk_sts::types::Credentials as Issued;
    use aws_sdk_sts::types::error::ExpiredTokenException;
    use aws_smithy_mocks::{
        MockResponseInterceptor, Rule, RuleMode, create_mock_http_client, mock,
    };
    use aws_smithy_runtime_api::box_error::BoxError;
    use aws_smithy_runtime_api::client::interceptors::Intercept;
    use aws_smithy_runtime_api::client::interceptors::context::BeforeTransmitInterceptorContextRef;
    use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
    use aws_smithy_runtime_api::client::result::SdkError;
    use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
    use aws_smithy_types::DateTime;
    use aws_smithy_types::config_bag::ConfigBag;
    use googletest::prelude::*;
    use rstest::*;
    use std::sync::{Arc, PoisonError};

    const IDC_APPLICATION: &str =
        "arn:aws:sso::123456789012:application/ssoins-1111111111111111/apl-2222222222222222";
    const ACCESS_ROLE: &str = "arn:aws:iam::123456789012:role/access";
    const APPLICATION_ROLE: &str = "arn:aws:iam::123456789012:role/application";
    const FRESH: i32 = 3600;
    const EXPIRED: i32 = 0;

    fn build_base() -> SdkConfig {
        SdkConfig::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(SharedCredentialsProvider::new(Credentials::new(
                "AKIDBASE",
                "base-secret",
                None,
                None,
                "test",
            )))
            .build()
    }

    fn build_stage(base: &SdkConfig) -> IdentityCenterExchange<'_> {
        IdentityCenterExchange {
            base,
            application_role_arn: APPLICATION_ROLE,
            idc_application_arn: IDC_APPLICATION,
            access_role_arn: ACCESS_ROLE,
            role_session_name: "alice",
            idc_region: None,
        }
    }

    fn build_application_role() -> SharedCredentialsProvider {
        SharedCredentialsProvider::new(Credentials::new(
            "ASIAAPP",
            "application-secret",
            Some("application-token".to_string()),
            None,
            "test",
        ))
    }

    #[derive(Clone, Debug, Default)]
    struct Signatures(Arc<std::sync::Mutex<Vec<String>>>);

    impl Signatures {
        fn recorded(&self) -> Vec<String> {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }
    }

    impl Intercept for Signatures {
        fn name(&self) -> &'static str {
            "Signatures"
        }

        fn read_before_transmit(
            &self,
            context: &BeforeTransmitInterceptorContextRef<'_>,
            _: &RuntimeComponents,
            _: &mut ConfigBag,
        ) -> std::result::Result<(), BoxError> {
            let header = context
                .request()
                .headers()
                .get("authorization")
                .unwrap_or_default()
                .to_string();
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(header);
            Ok(())
        }
    }

    fn build_interceptor(rules: &[&Rule]) -> MockResponseInterceptor {
        rules.iter().fold(
            MockResponseInterceptor::new().rule_mode(RuleMode::MatchAny),
            |interceptor, rule| interceptor.with_rule(rule),
        )
    }

    fn build_mocked(
        stage: &IdentityCenterExchange<'_>,
        token: &str,
        application_role: SharedCredentialsProvider,
        rules: &[&Rule],
        signatures: &Signatures,
    ) -> IdentityEnhancedCredentials {
        let mut credentials = stage
            .identity_enhanced_credentials(Jwt::new(token.to_string()), application_role)
            .unwrap_or_else(|e| panic!("{e}"));
        credentials.ssooidc = aws_sdk_ssooidc::Client::from_conf(
            credentials
                .ssooidc
                .config()
                .to_builder()
                .http_client(create_mock_http_client())
                .interceptor(build_interceptor(rules))
                .interceptor(signatures.clone())
                .build(),
        );
        credentials.sts = aws_sdk_sts::Client::from_conf(
            credentials
                .sts
                .config()
                .to_builder()
                .http_client(create_mock_http_client())
                .interceptor(build_interceptor(rules))
                .interceptor(signatures.clone())
                .build(),
        );
        credentials
    }

    fn build_token_output(
        identity_context: &str,
        refresh_token: Option<&str>,
        expires_in: i32,
    ) -> CreateTokenWithIamOutput {
        CreateTokenWithIamOutput::builder()
            .expires_in(expires_in)
            .set_refresh_token(refresh_token.map(str::to_string))
            .aws_additional_details(
                AwsAdditionalDetails::builder()
                    .identity_context(identity_context)
                    .build(),
            )
            .build()
    }

    fn jwt_bearer_rule(
        token: &'static str,
        output: impl Fn() -> CreateTokenWithIamOutput + Send + Sync + 'static,
    ) -> Rule {
        mock!(aws_sdk_ssooidc::Client::create_token_with_iam)
            .match_requests(move |request| {
                request.grant_type() == Some(JWT_BEARER) && request.assertion() == Some(token)
            })
            .then_output(output)
    }

    fn build_role_output() -> AssumeRoleOutput {
        AssumeRoleOutput::builder()
            .credentials(
                Issued::builder()
                    .access_key_id("ASIAACCESS")
                    .secret_access_key("access-secret")
                    .session_token("access-token")
                    .expiration(DateTime::from_secs(1_794_571_200))
                    .build()
                    .expect("issued credentials"),
            )
            .build()
    }

    fn assume_role_rule() -> Rule {
        mock!(aws_sdk_sts::Client::assume_role).then_output(build_role_output)
    }

    fn message(error: &CredentialsError) -> String {
        std::error::Error::source(error)
            .map(ToString::to_string)
            .unwrap_or_default()
    }

    mod exchanging_the_token {
        use super::*;

        #[tokio::test]
        async fn test_presents_the_jwt_to_the_idc_application() {
            const TOKEN: &str = "header.presents.signature";
            let base = build_base();
            let token = mock!(aws_sdk_ssooidc::Client::create_token_with_iam)
                .match_requests(|request| {
                    request.client_id() == Some(IDC_APPLICATION)
                        && request.grant_type() == Some(JWT_BEARER)
                        && request.assertion() == Some(TOKEN)
                        && request.refresh_token().is_none()
                })
                .then_output(|| build_token_output("context", Some("refresh"), FRESH));
            let role = assume_role_rule();

            let result = build_mocked(
                &build_stage(&base),
                TOKEN,
                build_application_role(),
                &[&token, &role],
                &Signatures::default(),
            )
            .provide_credentials()
            .await;

            assert_that!(
                result.map(|creds| creds.access_key_id().to_string()),
                ok(eq("ASIAACCESS"))
            );
            assert_that!(token.num_calls(), eq(1));
        }

        #[rstest]
        #[case::aws(
            "header.context.signature",
            "arn:aws:iam::123456789012:role/access",
            "arn:aws:iam::aws:contextProvider/IdentityCenter"
        )]
        #[case::aws_cn(
            "header.context-cn.signature",
            "arn:aws-cn:iam::123456789012:role/access",
            "arn:aws-cn:iam::aws:contextProvider/IdentityCenter"
        )]
        #[tokio::test]
        async fn test_assumes_the_access_role_with_the_identity_context(
            #[case] token_value: &'static str,
            #[case] access_role: &'static str,
            #[case] provider_arn: &'static str,
        ) {
            let base = build_base();
            let token = jwt_bearer_rule(token_value, || {
                build_token_output("identity-context", None, FRESH)
            });
            let role = mock!(aws_sdk_sts::Client::assume_role)
                .match_requests(move |request| {
                    request.role_arn() == Some(access_role)
                        && request.role_session_name() == Some("alice")
                        && request.provided_contexts()
                            == [ProvidedContext::builder()
                                .provider_arn(provider_arn)
                                .context_assertion("identity-context")
                                .build()]
                })
                .then_output(build_role_output);
            let stage = IdentityCenterExchange {
                access_role_arn: access_role,
                ..build_stage(&base)
            };

            build_mocked(
                &stage,
                token_value,
                build_application_role(),
                &[&token, &role],
                &Signatures::default(),
            )
            .provide_credentials()
            .await
            .unwrap_or_else(|e| panic!("{e}"));

            assert_that!(role.num_calls(), eq(1));
        }

        #[tokio::test]
        async fn test_signs_both_calls_with_the_application_role() {
            const TOKEN: &str = "header.signs.signature";
            let base = build_base();
            let token = jwt_bearer_rule(TOKEN, || build_token_output("context", None, FRESH));
            let role = assume_role_rule();
            let signatures = Signatures::default();

            build_mocked(
                &build_stage(&base),
                TOKEN,
                build_application_role(),
                &[&token, &role],
                &signatures,
            )
            .provide_credentials()
            .await
            .unwrap_or_else(|e| panic!("{e}"));

            assert_that!(
                signatures.recorded(),
                elements_are![
                    contains_substring("Credential=ASIAAPP/"),
                    contains_substring("Credential=ASIAAPP/")
                ]
            );
        }

        #[tokio::test]
        async fn test_rejects_a_response_without_an_identity_context() {
            const TOKEN: &str = "header.no-context.signature";
            let base = build_base();
            let token = mock!(aws_sdk_ssooidc::Client::create_token_with_iam).then_output(|| {
                CreateTokenWithIamOutput::builder()
                    .expires_in(FRESH)
                    .build()
            });
            let role = assume_role_rule();

            let error = build_mocked(
                &build_stage(&base),
                TOKEN,
                build_application_role(),
                &[&token, &role],
                &Signatures::default(),
            )
            .provide_credentials()
            .await
            .expect_err("no identity context");

            assert_that!(error, pat!(CredentialsError::ProviderError(anything())));
            assert_that!(
                message(&error),
                eq("IAM Identity Center returned no identity context")
            );
            assert_that!(role.num_calls(), eq(0));
        }

        #[tokio::test]
        async fn test_keeps_the_sts_error_as_the_cause() {
            const TOKEN: &str = "header.sts-error.signature";
            let base = build_base();
            let token = jwt_bearer_rule(TOKEN, || build_token_output("context", None, FRESH));
            let role = mock!(aws_sdk_sts::Client::assume_role).then_error(|| {
                AssumeRoleError::ExpiredTokenException(
                    ExpiredTokenException::builder()
                        .message("Token expired")
                        .build(),
                )
            });

            let error = build_mocked(
                &build_stage(&base),
                TOKEN,
                build_application_role(),
                &[&token, &role],
                &Signatures::default(),
            )
            .provide_credentials()
            .await
            .expect_err("STS refuses the access role");

            assert_that!(error, pat!(CredentialsError::ProviderError(anything())));
            assert_that!(
                std::error::Error::source(&error)
                    .and_then(
                        |cause| cause.downcast_ref::<SdkError<AssumeRoleError, HttpResponse>>()
                    )
                    .and_then(|cause| cause.as_service_error())
                    .map(AssumeRoleError::is_expired_token_exception),
                some(eq(true))
            );
        }

        #[tokio::test]
        async fn test_keeps_the_idc_error_as_the_cause() {
            const TOKEN: &str = "header.idc-error.signature";
            let base = build_base();
            let token = mock!(aws_sdk_ssooidc::Client::create_token_with_iam).then_error(|| {
                CreateTokenWithIAMError::InvalidGrantException(
                    InvalidGrantException::builder()
                        .message("Token already used")
                        .build(),
                )
            });

            let error = build_mocked(
                &build_stage(&base),
                TOKEN,
                build_application_role(),
                &[&token],
                &Signatures::default(),
            )
            .provide_credentials()
            .await
            .expect_err("IdC refuses the token");

            assert_that!(error, pat!(CredentialsError::ProviderError(anything())));
            assert_that!(
                std::error::Error::source(&error)
                    .and_then(|cause| cause
                        .downcast_ref::<SdkError<CreateTokenWithIAMError, HttpResponse>>())
                    .and_then(|cause| cause.as_service_error())
                    .map(CreateTokenWithIAMError::is_invalid_grant_exception),
                some(eq(true))
            );
        }

        #[tokio::test]
        async fn test_stops_when_the_application_role_fails() {
            const TOKEN: &str = "header.application-fails.signature";
            let base = build_base();
            let token = jwt_bearer_rule(TOKEN, || build_token_output("context", None, FRESH));
            let role = assume_role_rule();
            let failing = SharedCredentialsProvider::new(provide_credentials_fn(|| async {
                Err(CredentialsError::provider_error("application role refused"))
            }));

            let error = build_mocked(
                &build_stage(&base),
                TOKEN,
                failing,
                &[&token, &role],
                &Signatures::default(),
            )
            .provide_credentials()
            .await
            .expect_err("the application role fails");

            assert_that!(message(&error), eq("application role refused"));
            assert_that!((token.num_calls(), role.num_calls()), eq((0, 0)));
        }
    }

    mod reusing_the_idc_token {
        use super::*;

        #[rstest]
        #[case::fresh("header.reuse-fresh.signature", FRESH)]
        #[case::just_outside_the_reuse_margin("header.reuse-margin.signature", 200)]
        #[tokio::test]
        async fn test_reuses_a_fresh_idc_token(
            #[case] token_value: &'static str,
            #[case] expires_in: i32,
        ) {
            let base = build_base();
            let token = jwt_bearer_rule(token_value, move || {
                build_token_output("context", None, expires_in)
            });
            let role = assume_role_rule();
            let provider = build_mocked(
                &build_stage(&base),
                token_value,
                build_application_role(),
                &[&token, &role],
                &Signatures::default(),
            );

            provider.provide_credentials().await.expect("credentials");
            provider.provide_credentials().await.expect("credentials");

            assert_that!((token.num_calls(), role.num_calls()), eq((1, 2)));
        }

        #[rstest]
        #[case::expired("header.renew-expired.signature", EXPIRED)]
        #[case::inside_the_reuse_margin("header.renew-margin.signature", 179)]
        #[tokio::test]
        async fn test_renews_an_expiring_idc_token_with_its_refresh_token(
            #[case] token_value: &'static str,
            #[case] expires_in: i32,
        ) {
            let base = build_base();
            let token = jwt_bearer_rule(token_value, move || {
                build_token_output("first-context", Some("refresh-1"), expires_in)
            });
            let refresh = mock!(aws_sdk_ssooidc::Client::create_token_with_iam)
                .match_requests(|request| {
                    request.client_id() == Some(IDC_APPLICATION)
                        && request.grant_type() == Some(REFRESH_TOKEN)
                        && request.requested_token_type() == Some(REFRESH_TOKEN_TYPE)
                        && request.refresh_token() == Some("refresh-1")
                        && request.assertion().is_none()
                })
                .then_output(|| build_token_output("second-context", Some("refresh-2"), FRESH));
            let role = mock!(aws_sdk_sts::Client::assume_role)
                .match_requests(|request| {
                    request.provided_contexts()[0].context_assertion() == Some("second-context")
                })
                .then_output(build_role_output);
            let first_role = assume_role_rule();
            let provider = build_mocked(
                &build_stage(&base),
                token_value,
                build_application_role(),
                &[&token, &refresh, &role, &first_role],
                &Signatures::default(),
            );

            provider.provide_credentials().await.expect("credentials");
            provider.provide_credentials().await.expect("credentials");

            assert_that!(
                (token.num_calls(), refresh.num_calls(), role.num_calls()),
                eq((1, 1, 1))
            );
        }

        #[tokio::test]
        async fn test_presents_the_jwt_again_without_a_refresh_token() {
            const TOKEN: &str = "header.no-refresh.signature";
            let base = build_base();
            let token = jwt_bearer_rule(TOKEN, || build_token_output("context", None, EXPIRED));
            let role = assume_role_rule();
            let provider = build_mocked(
                &build_stage(&base),
                TOKEN,
                build_application_role(),
                &[&token, &role],
                &Signatures::default(),
            );

            provider.provide_credentials().await.expect("credentials");
            provider.provide_credentials().await.expect("credentials");

            assert_that!(token.num_calls(), eq(2));
        }

        #[tokio::test]
        async fn test_keeps_the_refresh_token_when_renewal_returns_none() {
            const TOKEN: &str = "header.keep-refresh.signature";
            let base = build_base();
            let token = jwt_bearer_rule(TOKEN, || {
                build_token_output("first-context", Some("refresh-1"), EXPIRED)
            });
            let refresh = mock!(aws_sdk_ssooidc::Client::create_token_with_iam)
                .match_requests(|request| {
                    request.grant_type() == Some(REFRESH_TOKEN)
                        && request.refresh_token() == Some("refresh-1")
                })
                .then_output(|| build_token_output("next-context", None, EXPIRED));
            let role = assume_role_rule();
            let provider = build_mocked(
                &build_stage(&base),
                TOKEN,
                build_application_role(),
                &[&token, &refresh, &role],
                &Signatures::default(),
            );

            for _ in 0..3 {
                provider.provide_credentials().await.expect("credentials");
            }

            assert_that!((token.num_calls(), refresh.num_calls()), eq((1, 2)));
        }

        #[tokio::test]
        async fn test_shares_an_idc_token_between_connections_with_the_same_token() {
            const TOKEN: &str = "header.shared.signature";
            let base = build_base();
            let token = jwt_bearer_rule(TOKEN, || build_token_output("context", None, FRESH));
            let role = assume_role_rule();
            let first = build_mocked(
                &build_stage(&base),
                TOKEN,
                build_application_role(),
                &[&token, &role],
                &Signatures::default(),
            );
            let second = build_mocked(
                &build_stage(&base),
                TOKEN,
                build_application_role(),
                &[&token, &role],
                &Signatures::default(),
            );

            first.provide_credentials().await.expect("credentials");
            second.provide_credentials().await.expect("credentials");

            assert_that!((token.num_calls(), role.num_calls()), eq((1, 2)));
        }

        #[tokio::test]
        async fn test_shares_an_idc_token_between_access_roles() {
            const TOKEN: &str = "header.per-role.signature";
            let base = build_base();
            let token = jwt_bearer_rule(TOKEN, || build_token_output("context", None, FRESH));
            let first_role = mock!(aws_sdk_sts::Client::assume_role)
                .match_requests(|request| request.role_arn() == Some(ACCESS_ROLE))
                .then_output(build_role_output);
            let other_role = mock!(aws_sdk_sts::Client::assume_role)
                .match_requests(|request| {
                    request.role_arn() == Some("arn:aws:iam::123456789012:role/other-access")
                })
                .then_output(build_role_output);
            let first = build_mocked(
                &build_stage(&base),
                TOKEN,
                build_application_role(),
                &[&token, &first_role, &other_role],
                &Signatures::default(),
            );
            let second = build_mocked(
                &IdentityCenterExchange {
                    access_role_arn: "arn:aws:iam::123456789012:role/other-access",
                    ..build_stage(&base)
                },
                TOKEN,
                build_application_role(),
                &[&token, &first_role, &other_role],
                &Signatures::default(),
            );

            first.provide_credentials().await.expect("credentials");
            second.provide_credentials().await.expect("credentials");

            assert_that!(
                (
                    token.num_calls(),
                    first_role.num_calls(),
                    other_role.num_calls()
                ),
                eq((1, 1, 1))
            );
        }

        #[tokio::test]
        async fn test_keeps_a_separate_idc_token_per_idc_application() {
            const TOKEN: &str = "header.per-application.signature";
            let base = build_base();
            let token = jwt_bearer_rule(TOKEN, || build_token_output("context", None, FRESH));
            let role = assume_role_rule();
            let first = build_mocked(
                &build_stage(&base),
                TOKEN,
                build_application_role(),
                &[&token, &role],
                &Signatures::default(),
            );
            let second = build_mocked(
                &IdentityCenterExchange {
                    idc_application_arn: "arn:aws:sso::123456789012:application/ssoins-1111111111111111/apl-3333333333333333",
                    ..build_stage(&base)
                },
                TOKEN,
                build_application_role(),
                &[&token, &role],
                &Signatures::default(),
            );

            first.provide_credentials().await.expect("credentials");
            second.provide_credentials().await.expect("credentials");

            assert_that!(token.num_calls(), eq(2));
        }

        fn count_exchanges(
            token_value: &'static str,
            first: IdentityCenterExchange<'_>,
            second: IdentityCenterExchange<'_>,
        ) -> impl Future<Output = usize> {
            let token = jwt_bearer_rule(token_value, || build_token_output("context", None, FRESH));
            let role = assume_role_rule();
            let first = build_mocked(
                &first,
                token_value,
                build_application_role(),
                &[&token, &role],
                &Signatures::default(),
            );
            let second = build_mocked(
                &second,
                token_value,
                build_application_role(),
                &[&token, &role],
                &Signatures::default(),
            );
            async move {
                first.provide_credentials().await.expect("credentials");
                second.provide_credentials().await.expect("credentials");
                token.num_calls()
            }
        }

        #[tokio::test]
        async fn test_keeps_a_separate_idc_token_per_jwt() {
            const FIRST: &str = "header.first-user.signature";
            const SECOND: &str = "header.second-user.signature";
            let base = build_base();
            let first_token = jwt_bearer_rule(FIRST, || build_token_output("first", None, FRESH));
            let second_token =
                jwt_bearer_rule(SECOND, || build_token_output("second", None, FRESH));
            let role = assume_role_rule();
            let first = build_mocked(
                &build_stage(&base),
                FIRST,
                build_application_role(),
                &[&first_token, &second_token, &role],
                &Signatures::default(),
            );
            let second = build_mocked(
                &build_stage(&base),
                SECOND,
                build_application_role(),
                &[&first_token, &second_token, &role],
                &Signatures::default(),
            );

            first.provide_credentials().await.expect("credentials");
            second.provide_credentials().await.expect("credentials");

            assert_that!(
                (first_token.num_calls(), second_token.num_calls()),
                eq((1, 1))
            );
        }

        #[tokio::test]
        async fn test_keeps_a_separate_idc_token_per_application_role() {
            let base = build_base();

            let exchanges = count_exchanges(
                "header.per-application-role.signature",
                build_stage(&base),
                IdentityCenterExchange {
                    application_role_arn: "arn:aws:iam::123456789012:role/other-application",
                    ..build_stage(&base)
                },
            )
            .await;

            assert_that!(exchanges, eq(2));
        }

        #[rstest]
        #[case::another_region("header.per-region.signature", Some("eu-west-1"), 2)]
        #[case::the_connection_region("header.same-region.signature", Some("us-east-1"), 1)]
        #[tokio::test]
        async fn test_keys_the_idc_token_by_the_idc_region(
            #[case] token_value: &'static str,
            #[case] idc_region: Option<&'static str>,
            #[case] expected: usize,
        ) {
            let base = build_base();

            let exchanges = count_exchanges(
                token_value,
                build_stage(&base),
                IdentityCenterExchange {
                    idc_region,
                    ..build_stage(&base)
                },
            )
            .await;

            assert_that!(exchanges, eq(expected));
        }
    }

    mod concurrent_connections {
        use super::*;
        use aws_smithy_runtime_api::client::http::{
            HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
            SharedHttpClient, SharedHttpConnector,
        };
        use aws_smithy_runtime_api::client::orchestrator::HttpRequest;

        #[derive(Debug)]
        struct Yielding(SharedHttpClient);

        impl HttpClient for Yielding {
            fn http_connector(
                &self,
                settings: &HttpConnectorSettings,
                components: &RuntimeComponents,
            ) -> SharedHttpConnector {
                SharedHttpConnector::new(YieldingConnector(
                    self.0.http_connector(settings, components),
                ))
            }
        }

        #[derive(Debug)]
        struct YieldingConnector(SharedHttpConnector);

        impl HttpConnector for YieldingConnector {
            fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
                let inner = self.0.clone();
                HttpConnectorFuture::new(async move {
                    tokio::task::yield_now().await;
                    inner.call(request).await
                })
            }
        }

        fn build_yielding(
            stage: &IdentityCenterExchange<'_>,
            token: &str,
            rules: &[&Rule],
        ) -> IdentityEnhancedCredentials {
            let mut credentials = build_mocked(
                stage,
                token,
                build_application_role(),
                rules,
                &Signatures::default(),
            );
            credentials.ssooidc = aws_sdk_ssooidc::Client::from_conf(
                credentials
                    .ssooidc
                    .config()
                    .to_builder()
                    .http_client(Yielding(create_mock_http_client()))
                    .build(),
            );
            credentials
        }

        #[tokio::test]
        async fn test_presents_the_jwt_once_when_two_connections_start_together() {
            const TOKEN: &str = "header.together.signature";
            let base = build_base();
            let token = jwt_bearer_rule(TOKEN, || build_token_output("context", None, FRESH));
            let role = assume_role_rule();
            let first = build_yielding(&build_stage(&base), TOKEN, &[&token, &role]);
            let second = build_yielding(&build_stage(&base), TOKEN, &[&token, &role]);

            let (first_result, second_result) =
                tokio::join!(first.provide_credentials(), second.provide_credentials());

            assert_that!(
                (
                    first_result.is_ok(),
                    second_result.is_ok(),
                    token.num_calls()
                ),
                eq((true, true, 1))
            );
        }

        #[tokio::test]
        async fn test_renews_once_when_two_connections_renew_together() {
            const TOKEN: &str = "header.renew-together.signature";
            let base = build_base();
            let token = jwt_bearer_rule(TOKEN, || {
                build_token_output("first-context", Some("refresh-1"), EXPIRED)
            });
            let refresh = mock!(aws_sdk_ssooidc::Client::create_token_with_iam)
                .match_requests(|request| request.grant_type() == Some(REFRESH_TOKEN))
                .then_output(|| build_token_output("second-context", Some("refresh-2"), FRESH));
            let role = assume_role_rule();
            let first = build_yielding(&build_stage(&base), TOKEN, &[&token, &refresh, &role]);
            let second = build_yielding(&build_stage(&base), TOKEN, &[&token, &refresh, &role]);
            first.provide_credentials().await.expect("credentials");

            let (first_result, second_result) =
                tokio::join!(first.provide_credentials(), second.provide_credentials());

            assert_that!(
                (
                    first_result.is_ok(),
                    second_result.is_ok(),
                    token.num_calls(),
                    refresh.num_calls()
                ),
                eq((true, true, 1, 1))
            );
        }
    }

    mod run_test {
        use super::*;
        use aws_smithy_http_client::test_util::capture_request;

        #[tokio::test]
        async fn test_assumes_the_application_role_with_the_given_jwt() {
            const TOKEN: &str = "header.application.signature";
            let (http_client, rx) = capture_request(None);
            let base = SdkConfig::builder()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("us-east-1"))
                .http_client(http_client)
                .build();
            let provider = build_stage(&base)
                .run(Jwt::new(TOKEN.to_string()))
                .unwrap_or_else(|e| panic!("{e}"));

            let _ = provider.provide_credentials().await;

            let request = rx.expect_request();
            let body =
                String::from_utf8_lossy(request.body().bytes().unwrap_or_default()).to_string();
            assert_that!(
                body,
                all![
                    contains_substring("Action=AssumeRoleWithWebIdentity"),
                    contains_substring(format!("WebIdentityToken={TOKEN}")),
                    contains_substring(
                        "RoleArn=arn%3Aaws%3Aiam%3A%3A123456789012%3Arole%2Fapplication"
                    ),
                    contains_substring("RoleSessionName=alice"),
                    not(contains_substring("DurationSeconds")),
                ]
            );
        }

        #[rstest]
        #[case::not_an_arn("access")]
        #[case::not_iam("arn:aws:sts::123456789012:assumed-role/access/alice")]
        #[case::not_a_role("arn:aws:iam::123456789012:user/alice")]
        #[case::no_partition("arn::iam::123456789012:role/access")]
        fn test_rejects_an_access_role_that_is_not_an_iam_role_arn(#[case] access_role: &str) {
            let base = build_base();
            let stage = IdentityCenterExchange {
                access_role_arn: access_role,
                ..build_stage(&base)
            };

            let result = stage
                .run(Jwt::new("header.rejects.signature".to_string()))
                .map(|_| ());

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        eq(&format!(
                            "[athena] could not configure credentials: the access role \
                             {access_role:?} is not an IAM role ARN"
                        ))
                    )
                ])
            );
        }
    }

    mod identity_enhanced_credentials_test {
        use super::*;
        use aws_smithy_http_client::test_util::capture_request;

        #[rstest]
        #[case::with_an_idc_region(Some("eu-west-1"), "eu-west-1")]
        #[case::without_an_idc_region(None, "us-east-1")]
        fn test_sends_idc_calls_to_the_idc_region(
            #[case] idc_region: Option<&str>,
            #[case] expected: &str,
        ) {
            let base = build_base();
            let stage = IdentityCenterExchange {
                idc_region,
                ..build_stage(&base)
            };

            let credentials = stage
                .identity_enhanced_credentials(
                    Jwt::new("header.region.signature".to_string()),
                    build_application_role(),
                )
                .unwrap_or_else(|e| panic!("{e}"));

            assert_that!(
                (
                    credentials
                        .ssooidc
                        .config()
                        .region()
                        .map(ToString::to_string),
                    credentials.sts.config().region().map(ToString::to_string),
                ),
                eq(&(Some(expected.to_string()), Some("us-east-1".to_string())))
            );
        }

        #[tokio::test]
        async fn test_debug_output_hides_the_token() {
            const TOKEN: &str = "header.debug.signature";
            let base = build_base();
            let provider = build_mocked(
                &build_stage(&base),
                TOKEN,
                build_application_role(),
                &[],
                &Signatures::default(),
            );

            let output = format!("{provider:?}");

            assert_that!(output, not(contains_substring(TOKEN)));
        }

        #[tokio::test]
        async fn test_does_not_sign_with_the_base_credentials() {
            const TOKEN: &str = "header.no-base.signature";
            let base = build_base();
            let credentials = build_stage(&base)
                .identity_enhanced_credentials(
                    Jwt::new(TOKEN.to_string()),
                    build_application_role(),
                )
                .unwrap_or_else(|e| panic!("{e}"));
            let (idc_http, _idc_requests) = capture_request(None);
            let (sts_http, _sts_requests) = capture_request(None);
            let ssooidc = aws_sdk_ssooidc::Client::from_conf(
                credentials
                    .ssooidc
                    .config()
                    .to_builder()
                    .http_client(idc_http)
                    .build(),
            );
            let sts = aws_sdk_sts::Client::from_conf(
                credentials
                    .sts
                    .config()
                    .to_builder()
                    .http_client(sts_http)
                    .build(),
            );

            let idc = ssooidc
                .create_token_with_iam()
                .client_id(IDC_APPLICATION)
                .grant_type(JWT_BEARER)
                .assertion(TOKEN)
                .send()
                .await
                .map(|_| ())
                .map_err(|e| format!("{:?}", e));
            let sts = sts
                .assume_role()
                .role_arn(ACCESS_ROLE)
                .role_session_name("alice")
                .send()
                .await
                .map(|_| ())
                .map_err(|e| format!("{:?}", e));

            assert_that!(
                (idc, sts),
                (
                    err(contains_substring("NoIdentityResolver")),
                    err(contains_substring("NoIdentityResolver"))
                )
            );
        }
    }
}
