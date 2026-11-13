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
use crate::auth::registry::{AuthInputs, AuthType};
use aws_config::SdkConfig;
use aws_credential_types::Credentials;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use aws_runtime::env_config::file::{EnvConfigFileKind, EnvConfigFiles};

pub(crate) fn build_base_with_credentials(access_key_id: &str) -> SdkConfig {
    SdkConfig::builder()
        .credentials_provider(SharedCredentialsProvider::new(Credentials::new(
            access_key_id,
            "secret",
            None,
            None,
            "test",
        )))
        .build()
}

pub(crate) fn run_stage(
    stage: impl AuthStage<(), Out = SharedCredentialsProvider>,
) -> SharedCredentialsProvider {
    stage
        .run(())
        .unwrap_or_else(|e| panic!("stage failed: {e}"))
}

pub(crate) fn resolve(provider: SharedCredentialsProvider) -> Credentials {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime to resolve credentials on")
        .block_on(provider.provide_credentials())
        .expect("the provider to resolve credentials")
}

pub(crate) fn build_empty_profile_files() -> EnvConfigFiles {
    EnvConfigFiles::builder()
        .with_contents(EnvConfigFileKind::Config, "")
        .with_contents(EnvConfigFileKind::Credentials, "")
        .build()
}

pub(crate) fn build_options(values: &[(&str, &str)]) -> AuthOptions {
    let mut options = AuthOptions::default();
    for (key, value) in values {
        options.set(key, value);
    }
    options
}

pub(crate) async fn resolve_auth_type(
    auth_type: &AuthType,
    options: &AuthOptions,
    base: &SdkConfig,
) -> Credentials {
    auth_type
        .build(AuthInputs {
            options,
            base,
            profile_files: &build_empty_profile_files(),
        })
        .unwrap_or_else(|e| panic!("build failed: {e}"))
        .provide_credentials()
        .await
        .unwrap_or_else(|e| panic!("provide_credentials failed: {e}"))
}

pub(crate) async fn access_key_id(
    auth_type: &AuthType,
    options: &AuthOptions,
    base: &SdkConfig,
) -> String {
    resolve_auth_type(auth_type, options, base)
        .await
        .access_key_id()
        .to_string()
}

pub(crate) fn missing_message(key: &str, name: &str) -> String {
    format!(
        "[athena] could not configure credentials: {key} is required when athena.auth_type is \"{name}\""
    )
}
