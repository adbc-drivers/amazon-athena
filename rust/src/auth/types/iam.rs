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
use crate::auth::registry::{AuthInputs, AuthType, DEFAULT_LOAD_TIMEOUT, unchanged_base};
use crate::auth::stages::default_chain::DefaultChain;
use adbc_core::error::Result;
use aws_credential_types::provider::SharedCredentialsProvider;

pub(in crate::auth) static IAM: AuthType = AuthType {
    name: "iam",
    options: &[],
    configure_base: unchanged_base,
    build: build_iam,
    load_timeout: DEFAULT_LOAD_TIMEOUT,
};

fn build_iam(inputs: AuthInputs<'_>) -> Result<SharedCredentialsProvider> {
    DefaultChain {
        base: inputs.base.clone(),
    }
    .run(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::test_support::{access_key_id, build_base_with_credentials, build_options};
    use googletest::prelude::*;

    mod validate {
        use super::*;

        #[test]
        fn test_accepts_no_credential_options() {
            let result = IAM.validate(&build_options(&[]));

            assert_that!(result, ok(anything()));
        }
    }

    mod build {
        use super::*;

        #[tokio::test]
        async fn test_uses_the_base_provider() {
            let base = build_base_with_credentials("AKIDBASE");

            let key = access_key_id(&IAM, &build_options(&[]), &base).await;

            assert_that!(key, eq("AKIDBASE"));
        }
    }
}
