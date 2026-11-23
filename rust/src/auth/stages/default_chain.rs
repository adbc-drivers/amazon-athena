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
use crate::auth::select::Selectable;
use crate::error::ErrorHelper;
use adbc_core::error::Result;
use aws_config::SdkConfig;
use aws_credential_types::provider::SharedCredentialsProvider;
use driverbase::error::ErrorHelper as _;

pub(crate) struct DefaultChain {
    pub(crate) base: SdkConfig,
}

impl Selectable for DefaultChain {
    const NAME: &'static str = "iam";

    fn from_options(_: &AuthOptions, _: &str, inputs: &AuthInputs<'_>) -> Result<Self> {
        Ok(DefaultChain {
            base: inputs.base.clone(),
        })
    }
}

impl AuthStage<()> for DefaultChain {
    type Out = SharedCredentialsProvider;

    fn run(&self, (): ()) -> Result<SharedCredentialsProvider> {
        self.base.credentials_provider().ok_or_else(|| {
            ErrorHelper::invalid_state()
                .context("configure credentials")
                .message("the AWS config has no credentials provider")
                .to_adbc()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::test_support::{build_base_with_credentials, resolve};
    use adbc_core::error::{Error, Status};
    use googletest::prelude::*;

    #[test]
    fn test_returns_the_base_provider() {
        let base = build_base_with_credentials("AKIDBASE");

        let provider = DefaultChain { base }.run(()).expect("a provider");

        assert_that!(resolve(provider).access_key_id(), eq("AKIDBASE"));
    }

    #[test]
    fn test_rejects_a_base_without_a_provider() {
        let base = SdkConfig::builder().build();

        let result = DefaultChain { base }.run(());

        assert_that!(
            result,
            err(all![
                field!(&Error.status, eq(Status::InvalidState)),
                field!(
                    Error.message,
                    eq(
                        "[athena] could not configure credentials: the AWS config has no \
                         credentials provider"
                    )
                )
            ])
        );
    }
}
