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
use crate::auth::registry::AuthInputs;
use crate::auth::select::{Selectable, required_under};
use adbc_core::error::Result;
use aws_config::SdkConfig;
use aws_config::profile::ProfileFileCredentialsProvider;
use aws_config::provider_config::ProviderConfig;
use aws_credential_types::provider::SharedCredentialsProvider;
use aws_runtime::env_config::file::EnvConfigFiles;

/// Resolves credentials from the named profile only. Credentials in
/// environment variables, the container endpoint and IMDS are consulted only
/// when the profile names them through `credential_source`, web identity only
/// when the profile sets `web_identity_token_file`, and an undefined profile
/// fails instead of falling through to them.
pub(crate) struct ProfileChain {
    pub(crate) profile: String,
    pub(crate) base: SdkConfig,
    pub(crate) profile_files: EnvConfigFiles,
}

impl Selectable for ProfileChain {
    const NAME: &'static str = "profile";

    fn from_options(options: &AuthOptions, prefix: &str, inputs: &AuthInputs<'_>) -> Result<Self> {
        Ok(ProfileChain {
            profile: required_under(options, prefix, "profile_name")?.to_string(),
            base: inputs.base.clone(),
            profile_files: inputs.profile_files.clone(),
        })
    }
}

impl AuthStage<()> for ProfileChain {
    type Out = SharedCredentialsProvider;

    fn run(&self, (): ()) -> Result<SharedCredentialsProvider> {
        Ok(SharedCredentialsProvider::new(
            ProfileFileCredentialsProvider::builder()
                .configure(&self.provider_config())
                .profile_files(self.profile_files.clone())
                .profile_name(&self.profile)
                .build(),
        ))
    }
}

impl ProfileChain {
    /// The settings the profile's STS and SSO calls need from the base config.
    fn provider_config(&self) -> ProviderConfig {
        let mut config = ProviderConfig::default()
            .with_region(self.base.region().cloned())
            .with_use_fips(self.base.use_fips())
            .with_use_dual_stack(self.base.use_dual_stack());
        if let Some(http_client) = self.base.http_client() {
            config = config.with_http_client(http_client);
        }
        if let Some(retry_config) = self.base.retry_config() {
            config = config.with_retry_config(retry_config.clone());
        }
        config
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::test_support::{build_base_with_credentials, run_stage};
    use aws_config::Region;
    use aws_config::retry::RetryConfig;
    use aws_credential_types::provider::ProvideCredentials;
    use aws_runtime::env_config::file::EnvConfigFileKind;
    use aws_smithy_http_client::test_util::{capture_request, infallible_client_fn};
    use aws_smithy_types::error::display::DisplayErrorContext;
    use googletest::prelude::*;
    use rstest::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn build_profile_files(config: &str, credentials: &str) -> EnvConfigFiles {
        EnvConfigFiles::builder()
            .with_contents(EnvConfigFileKind::Config, config)
            .with_contents(EnvConfigFileKind::Credentials, credentials)
            .build()
    }

    /// `dev` assumes a role through STS with the keys of `source`.
    fn build_assume_role_files() -> EnvConfigFiles {
        build_profile_files(
            "[profile dev]\nrole_arn = arn:aws:iam::123456789012:role/dev\nsource_profile = source\n",
            "[source]\naws_access_key_id = AKIDSOURCE\naws_secret_access_key = secret\n",
        )
    }

    mod from_options_test {
        use super::*;
        use crate::auth::test_support::build_options;
        use adbc_core::error::{Error, Status};

        #[tokio::test]
        async fn test_resolves_the_profile_named_under_the_prefix() {
            let options = build_options(&[("athena.auth.x.profile_name", "dev")]);
            let base = build_base_with_credentials("AKIDBASE");
            let files = build_profile_files(
                "",
                "[dev]\naws_access_key_id = AKIDDEV\naws_secret_access_key = secret\n",
            );
            let inputs = AuthInputs {
                options: &options,
                base: &base,
                profile_files: &files,
                work_group: "primary",
            };

            let creds = run_stage(
                ProfileChain::from_options(
                    &options.under("athena.auth.x"),
                    "athena.auth.x",
                    &inputs,
                )
                .unwrap_or_else(|e| panic!("{e}")),
            )
            .provide_credentials()
            .await;

            assert_that!(
                creds.map(|c| c.access_key_id().to_string()),
                ok(eq("AKIDDEV"))
            );
        }

        #[test]
        fn test_names_the_full_key_of_a_missing_profile_name() {
            let options = build_options(&[]);
            let base = SdkConfig::builder().build();
            let files = build_profile_files("", "");
            let inputs = AuthInputs {
                options: &options,
                base: &base,
                profile_files: &files,
                work_group: "primary",
            };

            let result = ProfileChain::from_options(
                &options.under("athena.auth.x"),
                "athena.auth.x",
                &inputs,
            )
            .map(|chain| chain.profile);

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        eq("[athena] could not configure credentials: requires: \
                            athena.auth.x.profile_name")
                    )
                ])
            );
        }
    }

    async fn provide(
        profile: &str,
        base: &SdkConfig,
        profile_files: &EnvConfigFiles,
    ) -> aws_credential_types::provider::Result {
        run_stage(ProfileChain {
            profile: profile.to_string(),
            base: base.clone(),
            profile_files: profile_files.clone(),
        })
        .provide_credentials()
        .await
    }

    #[tokio::test]
    async fn test_resolves_the_named_profile() {
        let base = build_base_with_credentials("AKIDBASE");
        let files = build_profile_files(
            "",
            "[default]\naws_access_key_id = AKIDDEFAULT\naws_secret_access_key = secret\n\
             [dev]\naws_access_key_id = AKIDDEV\naws_secret_access_key = secret\n",
        );

        let creds = provide("dev", &base, &files).await;

        assert_that!(
            creds.map(|c| c.access_key_id().to_string()),
            ok(eq("AKIDDEV"))
        );
    }

    #[rstest]
    #[case::undefined(
        "",
        "[default]\naws_access_key_id = AKIDDEFAULT\naws_secret_access_key = secret\n",
        "profile `dev` was not defined"
    )]
    #[case::without_credentials(
        "[profile dev]\nregion = eu-west-3\n",
        "",
        "the credential provider was not enabled"
    )]
    #[case::with_no_profiles_defined("", "", "the credential provider was not enabled")]
    #[tokio::test]
    async fn test_rejects_a_profile(
        #[case] config: &str,
        #[case] credentials: &str,
        #[case] message: &str,
    ) {
        let base = build_base_with_credentials("AKIDBASE");
        let files = build_profile_files(config, credentials);

        let creds = provide("dev", &base, &files).await;

        assert_that!(
            creds.map_err(|e| DisplayErrorContext(e).to_string()),
            err(contains_substring(message))
        );
    }

    #[rstest]
    #[case(false, false, "https://sts.eu-west-3.amazonaws.com/")]
    #[case(true, false, "https://sts-fips.eu-west-3.amazonaws.com/")]
    #[case(false, true, "https://sts.eu-west-3.api.aws/")]
    #[tokio::test]
    async fn test_assumes_a_role_through_the_base_endpoint_settings(
        #[case] use_fips: bool,
        #[case] use_dual_stack: bool,
        #[case] endpoint: &str,
    ) {
        let (http_client, rx) = capture_request(None);
        let base = SdkConfig::builder()
            .region(Region::new("eu-west-3"))
            .use_fips(use_fips)
            .use_dual_stack(use_dual_stack)
            .http_client(http_client)
            .build();

        let _ = provide("dev", &base, &build_assume_role_files()).await;

        assert_that!(rx.expect_request().uri(), eq(endpoint));
    }

    #[tokio::test]
    async fn test_assumes_a_role_with_the_source_profile_keys() {
        let (http_client, rx) = capture_request(None);
        let base = SdkConfig::builder()
            .region(Region::new("eu-west-3"))
            .http_client(http_client)
            .build();

        let _ = provide("dev", &base, &build_assume_role_files()).await;

        assert_that!(
            rx.expect_request()
                .headers()
                .get("authorization")
                .unwrap_or_default(),
            contains_substring("Credential=AKIDSOURCE/")
        );
    }

    #[tokio::test]
    async fn test_assumes_a_role_with_the_base_retry_config() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&attempts);
        let http_client = infallible_client_fn(move |_| {
            counted.fetch_add(1, Ordering::SeqCst);
            http::Response::builder()
                .status(500)
                .body(String::new())
                .unwrap()
        });
        let base = SdkConfig::builder()
            .region(Region::new("eu-west-3"))
            .retry_config(RetryConfig::standard().with_max_attempts(2))
            .http_client(http_client)
            .build();

        let _ = provide("dev", &base, &build_assume_role_files()).await;

        assert_that!(attempts.load(Ordering::SeqCst), eq(2));
    }
}
