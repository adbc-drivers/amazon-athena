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
use crate::auth::registry::{AuthInputs, AuthType, OptionSpec, required, unchanged_base};
use crate::auth::stages::static_keys::StaticKeys;
use adbc_core::error::Result;
use aws_credential_types::provider::SharedCredentialsProvider;

pub(in crate::auth) const ACCESS_KEY_ID: &str = "athena.auth.access_key.access_key_id";
pub(in crate::auth) const SECRET_ACCESS_KEY: &str = "athena.auth.access_key.secret_access_key";
pub(in crate::auth) const SESSION_TOKEN: &str = "athena.auth.access_key.session_token";

pub(in crate::auth) static ACCESS_KEY: AuthType = AuthType {
    name: "access_key",
    options: &[
        OptionSpec {
            key: ACCESS_KEY_ID,
            required: true,
        },
        OptionSpec {
            key: SECRET_ACCESS_KEY,
            required: true,
        },
        OptionSpec {
            key: SESSION_TOKEN,
            required: false,
        },
    ],
    configure_base: unchanged_base,
    build: build_access_key,
};

fn build_access_key(inputs: AuthInputs<'_>) -> Result<SharedCredentialsProvider> {
    StaticKeys {
        access_key_id: required(inputs.options, ACCESS_KEY_ID, ACCESS_KEY.name)?,
        secret_access_key: required(inputs.options, SECRET_ACCESS_KEY, ACCESS_KEY.name)?,
        session_token: inputs.options.get(SESSION_TOKEN),
    }
    .run(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::test_support::{
        access_key_id, build_base_with_credentials, build_empty_profile_files, build_options,
        missing_message, resolve_auth_type,
    };
    use adbc_core::error::{Error, Status};
    use googletest::prelude::*;
    use rstest::*;

    mod validate {
        use super::*;

        #[test]
        fn test_accepts_access_keys() {
            let result = ACCESS_KEY.validate(&build_options(&[
                (ACCESS_KEY_ID, "AKIA"),
                (SECRET_ACCESS_KEY, "secret"),
                (SESSION_TOKEN, "token"),
            ]));

            assert_that!(result, ok(anything()));
        }

        #[test]
        fn test_accepts_access_keys_without_a_session_token() {
            let result = ACCESS_KEY.validate(&build_options(&[
                (ACCESS_KEY_ID, "AKIA"),
                (SECRET_ACCESS_KEY, "secret"),
            ]));

            assert_that!(result, ok(anything()));
        }

        #[rstest]
        #[case(&[(SECRET_ACCESS_KEY, "secret")], ACCESS_KEY_ID)]
        #[case(&[(ACCESS_KEY_ID, "AKIA")], SECRET_ACCESS_KEY)]
        #[case(&[], ACCESS_KEY_ID)]
        fn test_requires_both_keys(#[case] set: &[(&str, &str)], #[case] missing: &str) {
            let result = ACCESS_KEY.validate(&build_options(set));

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(Error.message, eq(&missing_message(missing, "access_key")))
                ])
            );
        }
    }

    mod build {
        use super::*;

        #[tokio::test]
        async fn test_uses_the_access_key_options() {
            let base = build_base_with_credentials("AKIDBASE");
            let set =
                build_options(&[(ACCESS_KEY_ID, "AKIDSTATIC"), (SECRET_ACCESS_KEY, "secret")]);

            let key = access_key_id(&ACCESS_KEY, &set, &base).await;

            assert_that!(key, eq("AKIDSTATIC"));
        }

        #[tokio::test]
        async fn test_uses_the_secret_and_session_token_options() {
            let base = build_base_with_credentials("AKIDBASE");
            let set = build_options(&[
                (ACCESS_KEY_ID, "AKIDSTATIC"),
                (SECRET_ACCESS_KEY, "SECRETSTATIC"),
                (SESSION_TOKEN, "TOKENSTATIC"),
            ]);

            let creds = resolve_auth_type(&ACCESS_KEY, &set, &base).await;

            assert_that!(creds.secret_access_key(), eq("SECRETSTATIC"));
            assert_that!(creds.session_token(), some(eq("TOKENSTATIC")));
        }

        #[test]
        fn test_reports_a_missing_key() {
            let base = build_base_with_credentials("AKIDBASE");

            let result = ACCESS_KEY.build(AuthInputs {
                options: &build_options(&[]),
                base: &base,
                profile_files: &build_empty_profile_files(),
            });

            assert_that!(
                result.map(|_| ()),
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        eq(&missing_message(ACCESS_KEY_ID, "access_key"))
                    )
                ])
            );
        }
    }
}
