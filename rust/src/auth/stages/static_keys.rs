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
use aws_credential_types::Credentials;
use aws_credential_types::provider::SharedCredentialsProvider;

pub(crate) struct StaticKeys {
    pub(crate) access_key_id: String,
    pub(crate) secret_access_key: String,
    pub(crate) session_token: Option<String>,
}

impl Selectable for StaticKeys {
    const NAME: &'static str = "access_key";

    fn from_options(options: &AuthOptions, prefix: &str, _: &AuthInputs<'_>) -> Result<Self> {
        Ok(StaticKeys {
            access_key_id: required_under(options, prefix, "access_key_id")?.to_string(),
            secret_access_key: required_under(options, prefix, "secret_access_key")?.to_string(),
            session_token: options.get("session_token").map(str::to_string),
        })
    }
}

impl AuthStage<()> for StaticKeys {
    type Out = SharedCredentialsProvider;

    fn run(&self, (): ()) -> Result<SharedCredentialsProvider> {
        Ok(SharedCredentialsProvider::new(Credentials::new(
            &self.access_key_id,
            &self.secret_access_key,
            self.session_token.clone(),
            None,
            "explicit",
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::test_support::{build_empty_profile_files, build_options, resolve, run_stage};
    use adbc_core::error::{Error, Result, Status};
    use aws_config::SdkConfig;
    use googletest::prelude::*;

    fn from_options(set: &[(&str, &str)]) -> Result<(String, String, Option<String>)> {
        let options = build_options(set);
        let base = SdkConfig::builder().build();
        let inputs = AuthInputs {
            options: &options,
            base: &base,
            profile_files: &build_empty_profile_files(),
            work_group: "primary",
        };
        StaticKeys::from_options(&options.under("athena.auth.x"), "athena.auth.x", &inputs).map(
            |keys| {
                (
                    keys.access_key_id,
                    keys.secret_access_key,
                    keys.session_token,
                )
            },
        )
    }

    mod from_options_test {
        use super::*;

        #[test]
        fn test_reads_the_keys_under_the_prefix() {
            let result = from_options(&[
                ("athena.auth.x.access_key_id", "AKIA"),
                ("athena.auth.x.secret_access_key", "secret"),
                ("athena.auth.x.session_token", "token"),
            ]);

            assert_that!(
                result,
                ok(eq(&(
                    "AKIA".to_string(),
                    "secret".to_string(),
                    Some("token".to_string())
                )))
            );
        }

        #[test]
        fn test_names_the_full_key_of_a_missing_secret() {
            let result = from_options(&[("athena.auth.x.access_key_id", "AKIA")]);

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        eq("[athena] could not configure credentials: requires: \
                            athena.auth.x.secret_access_key")
                    )
                ])
            );
        }
    }

    #[test]
    fn test_provides_the_given_keys() {
        let provider = run_stage(StaticKeys {
            access_key_id: "AKIA".to_string(),
            secret_access_key: "secret".to_string(),
            session_token: Some("token".to_string()),
        });

        let creds = resolve(provider);

        assert_that!(creds.access_key_id(), eq("AKIA"));
        assert_that!(creds.secret_access_key(), eq("secret"));
        assert_that!(creds.session_token(), some(eq("token")));
        assert_that!(creds.expiry(), none());
    }
}
