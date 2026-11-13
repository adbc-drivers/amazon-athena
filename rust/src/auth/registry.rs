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

use super::options::AuthOptions;
use super::types::access_key::ACCESS_KEY;
use super::types::iam::IAM;
use super::types::profile::PROFILE_AUTH;
use crate::error::ErrorHelper;
use adbc_core::error::Result;
use aws_config::{ConfigLoader, SdkConfig};
use aws_credential_types::provider::SharedCredentialsProvider;
use aws_runtime::env_config::file::EnvConfigFiles;
use driverbase::error::ErrorHelper as _;

pub(crate) const AUTH_TYPE: &str = "athena.auth.type";

pub(crate) struct AuthType {
    pub(in crate::auth) name: &'static str,
    pub(in crate::auth) options: &'static [OptionSpec],
    pub(in crate::auth) configure_base: fn(ConfigLoader, &AuthOptions) -> ConfigLoader,
    pub(in crate::auth) build: fn(AuthInputs<'_>) -> Result<SharedCredentialsProvider>,
}

pub(crate) struct OptionSpec {
    pub(in crate::auth) key: &'static str,
    pub(in crate::auth) required: bool,
}

pub(crate) struct AuthInputs<'a> {
    pub(crate) options: &'a AuthOptions,
    pub(crate) base: &'a SdkConfig,
    pub(crate) profile_files: &'a EnvConfigFiles,
}

static AUTH_TYPES: &[&AuthType] = &[&IAM, &ACCESS_KEY, &PROFILE_AUTH];

pub(crate) static DEFAULT: &AuthType = &IAM;

pub(in crate::auth) fn unchanged_base(builder: ConfigLoader, _: &AuthOptions) -> ConfigLoader {
    builder
}

pub(in crate::auth) fn required<'a>(
    options: &'a AuthOptions,
    key: &str,
    auth_type: &str,
) -> Result<&'a str> {
    options.get(key).ok_or_else(|| {
        ErrorHelper::invalid_argument()
            .context("configure credentials")
            .message(format!(
                "{key} is required when athena.auth.type is {auth_type:?}"
            ))
            .to_adbc()
    })
}

pub(crate) fn lookup(value: &str) -> Result<&'static AuthType> {
    match value {
        "" => Ok(DEFAULT),
        _ => AUTH_TYPES
            .iter()
            .copied()
            .find(|auth_type| auth_type.name == value)
            .ok_or_else(|| {
                ErrorHelper::invalid_argument()
                    .context("set athena.auth.type")
                    .message(format!("value must be {}", quoted_names()))
                    .to_adbc()
            }),
    }
}

fn quoted_names() -> String {
    let names: Vec<String> = AUTH_TYPES
        .iter()
        .map(|auth_type| format!("{:?}", auth_type.name))
        .collect();
    match names.split_last() {
        Some((last, rest)) => format!("{}, or {last}", rest.join(", ")),
        None => String::new(),
    }
}

pub(crate) fn is_auth_option(key: &str) -> bool {
    all_option_keys().any(|k| k == key)
}

fn all_option_keys() -> impl Iterator<Item = &'static str> {
    AUTH_TYPES
        .iter()
        .flat_map(|auth_type| auth_type.options)
        .map(|spec| spec.key)
}

impl AuthType {
    pub(crate) fn name(&self) -> &'static str {
        self.name
    }

    pub(crate) fn configure_base(
        &self,
        builder: ConfigLoader,
        options: &AuthOptions,
    ) -> ConfigLoader {
        (self.configure_base)(builder, options)
    }

    pub(crate) fn build(&self, inputs: AuthInputs<'_>) -> Result<SharedCredentialsProvider> {
        (self.build)(inputs)
    }

    /// Rejects options that belong to another auth type, then options this
    /// auth type requires but that are not set.
    pub(crate) fn validate(&self, options: &AuthOptions) -> Result<()> {
        if let Some(key) =
            all_option_keys().find(|key| options.get(key).is_some() && !self.allows(key))
        {
            return Err(ErrorHelper::invalid_argument()
                .context("configure credentials")
                .message(format!(
                    "{key} conflicts with athena.auth.type={:?}; set \
                     athena.auth.type to match the credentials you provide, or \
                     remove the conflicting option",
                    self.name
                ))
                .to_adbc());
        }
        for spec in self.options.iter().filter(|spec| spec.required) {
            required(options, spec.key, self.name)?;
        }
        Ok(())
    }

    fn allows(&self, key: &str) -> bool {
        self.options.iter().any(|spec| spec.key == key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::test_support::build_options;
    use crate::auth::types::access_key::{ACCESS_KEY_ID, SECRET_ACCESS_KEY, SESSION_TOKEN};
    use crate::auth::types::profile::PROFILE;
    use adbc_core::error::{Error, Status};
    use googletest::prelude::*;
    use rstest::*;

    fn conflict_message(key: &str, name: &str) -> String {
        format!(
            "[athena] could not configure credentials: {key} conflicts with \
             athena.auth.type=\"{name}\"; set athena.auth.type to match the \
             credentials you provide, or remove the conflicting option"
        )
    }

    fn auth_type(name: &str) -> &'static AuthType {
        lookup(name).unwrap_or_else(|e| panic!("lookup failed: {e}"))
    }

    mod lookup_test {
        use super::*;

        #[rstest]
        #[case("iam")]
        #[case("access_key")]
        #[case("profile")]
        fn test_finds_an_auth_type_by_name(#[case] name: &str) {
            let result = lookup(name);

            assert_that!(result.map(AuthType::name), ok(eq(&name)));
        }

        #[test]
        fn test_maps_an_empty_value_to_iam() {
            let result = lookup("");

            assert_that!(result.map(AuthType::name), ok(eq(&"iam")));
        }

        #[test]
        fn test_is_case_sensitive() {
            let result = lookup("IAM");

            assert_that!(
                result.map(AuthType::name),
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        eq(
                            "[athena] could not set athena.auth.type: value must be \"iam\", \
                            \"access_key\", or \"profile\""
                        )
                    )
                ])
            );
        }

        #[test]
        fn test_rejects_an_unknown_value() {
            let result = lookup("not_a_real_auth_type");

            assert_that!(
                result.map(AuthType::name),
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        eq(
                            "[athena] could not set athena.auth.type: value must be \"iam\", \
                            \"access_key\", or \"profile\""
                        )
                    )
                ])
            );
        }
    }

    mod auth_types {
        use super::*;

        #[test]
        fn test_every_name_looks_up_its_own_auth_type() {
            for auth_type in AUTH_TYPES.iter().copied() {
                let found = lookup(auth_type.name).unwrap_or_else(|e| panic!("lookup failed: {e}"));

                assert_that!(
                    std::ptr::eq(found, auth_type),
                    eq(true),
                    "name {:?}",
                    auth_type.name
                );
            }
        }

        #[gtest]
        fn test_scopes_every_option_key_to_its_auth_type() {
            for auth_type in AUTH_TYPES.iter().copied() {
                for spec in auth_type.options {
                    expect_that!(
                        spec.key,
                        starts_with(format!("athena.auth.{}.", auth_type.name))
                    );
                }
            }
        }
    }

    mod is_auth_option_test {
        use super::*;

        #[rstest]
        #[case("athena.auth.access_key.access_key_id")]
        #[case("athena.auth.access_key.secret_access_key")]
        #[case("athena.auth.access_key.session_token")]
        #[case("athena.auth.profile.name")]
        fn test_accepts_a_credential_option(#[case] key: &str) {
            assert_that!(is_auth_option(key), eq(true));
        }

        #[rstest]
        #[case("athena.auth.type")]
        #[case("athena.aws.region")]
        #[case("athena.aws.athena_endpoint")]
        fn test_rejects_a_general_option(#[case] key: &str) {
            assert_that!(is_auth_option(key), eq(false));
        }
    }

    mod validate_across_auth_types {
        use super::*;

        mod when_auth_type_is_iam {
            use super::*;

            #[rstest]
            #[case("athena.auth.access_key.access_key_id", "AKIA")]
            #[case("athena.auth.access_key.secret_access_key", "secret")]
            #[case("athena.auth.access_key.session_token", "token")]
            fn test_does_not_accept_access_keys(#[case] key: &str, #[case] value: &str) {
                let result = auth_type("iam").validate(&build_options(&[(key, value)]));

                assert_that!(
                    result,
                    err(all![
                        field!(&Error.status, eq(Status::InvalidArguments)),
                        field!(Error.message, eq(&conflict_message(key, "iam")))
                    ])
                );
            }

            #[test]
            fn test_does_not_accept_a_profile() {
                let result = auth_type("iam").validate(&build_options(&[(PROFILE, "dev")]));

                assert_that!(
                    result,
                    err(all![
                        field!(&Error.status, eq(Status::InvalidArguments)),
                        field!(Error.message, eq(&conflict_message(PROFILE, "iam")))
                    ])
                );
            }

            #[test]
            fn test_reports_access_keys_before_a_profile() {
                let result = auth_type("iam").validate(&build_options(&[
                    (PROFILE, "dev"),
                    (SESSION_TOKEN, "token"),
                ]));

                assert_that!(
                    result,
                    err(field!(
                        Error.message,
                        eq(&conflict_message(SESSION_TOKEN, "iam"))
                    ))
                );
            }
        }

        mod when_auth_type_is_access_key {
            use super::*;

            #[test]
            fn test_does_not_accept_a_profile() {
                let result = auth_type("access_key").validate(&build_options(&[
                    (ACCESS_KEY_ID, "AKIA"),
                    (SECRET_ACCESS_KEY, "secret"),
                    (PROFILE, "dev"),
                ]));

                assert_that!(
                    result,
                    err(all![
                        field!(&Error.status, eq(Status::InvalidArguments)),
                        field!(Error.message, eq(&conflict_message(PROFILE, "access_key")))
                    ])
                );
            }

            #[test]
            fn test_reports_a_conflict_before_a_missing_option() {
                let result = auth_type("access_key").validate(&build_options(&[(PROFILE, "dev")]));

                assert_that!(
                    result,
                    err(field!(
                        Error.message,
                        eq(&conflict_message(PROFILE, "access_key"))
                    ))
                );
            }
        }

        mod when_auth_type_is_profile {
            use super::*;

            #[rstest]
            #[case("athena.auth.access_key.access_key_id", "AKIA")]
            #[case("athena.auth.access_key.secret_access_key", "secret")]
            #[case("athena.auth.access_key.session_token", "token")]
            fn test_does_not_accept_access_keys(#[case] key: &str, #[case] value: &str) {
                let result = auth_type("profile")
                    .validate(&build_options(&[(key, value), (PROFILE, "dev")]));

                assert_that!(
                    result,
                    err(all![
                        field!(&Error.status, eq(Status::InvalidArguments)),
                        field!(Error.message, eq(&conflict_message(key, "profile")))
                    ])
                );
            }
        }
    }
}
