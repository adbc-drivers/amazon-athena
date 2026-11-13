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
use adbc_core::error::{Error, Result};
use aws_config::{ConfigLoader, SdkConfig};
use aws_credential_types::provider::SharedCredentialsProvider;
use aws_runtime::env_config::file::EnvConfigFiles;
use driverbase::error::ErrorHelper as _;
use std::collections::BTreeSet;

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
    pub(in crate::auth) sensitive: bool,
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
    options
        .get(key)
        .ok_or_else(|| options_error(auth_type, &[], &[key]))
}

pub(crate) fn lookup(value: &str) -> Result<&'static AuthType> {
    match value {
        "" => Ok(DEFAULT),
        _ => AUTH_TYPES
            .iter()
            .copied()
            .find(|auth_type| auth_type.name.eq_ignore_ascii_case(value))
            .ok_or_else(|| {
                let mut names: Vec<String> = AUTH_TYPES
                    .iter()
                    .map(|auth_type| format!("{:?}", auth_type.name))
                    .collect();
                names.sort();
                ErrorHelper::invalid_argument()
                    .context(format!("set {AUTH_TYPE}"))
                    .message(format!("value must be one of: {}", names.join(", ")))
                    .to_adbc()
            }),
    }
}

fn options_error(auth_type: &str, conflicting: &[&str], missing: &[&str]) -> Error {
    let mut problems = Vec::new();
    if !conflicting.is_empty() {
        problems.push(format!("does not use: {}", conflicting.join(", ")));
    }
    if !missing.is_empty() {
        problems.push(format!("requires: {}", missing.join(", ")));
    }
    let mut message = format!(
        "{AUTH_TYPE} is {auth_type:?}, which {}",
        problems.join("; and ")
    );
    if !conflicting.is_empty() {
        message.push_str(&format!(
            "; set {AUTH_TYPE} to match the credentials you provide, or remove the options it does not use"
        ));
    }
    ErrorHelper::invalid_argument()
        .context("configure credentials")
        .message(message)
        .to_adbc()
}

pub(crate) fn find_option(key: &str) -> Option<&'static OptionSpec> {
    all_options().find(|spec| spec.key == key)
}

fn all_options() -> impl Iterator<Item = &'static OptionSpec> {
    AUTH_TYPES.iter().flat_map(|auth_type| auth_type.options)
}

impl OptionSpec {
    pub(crate) fn is_sensitive(&self) -> bool {
        self.sensitive
    }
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

    /// Rejects options that belong to another auth type and options this auth
    /// type requires but that are not set, naming all of them in one error.
    pub(crate) fn validate(&self, options: &AuthOptions) -> Result<()> {
        let conflicting: BTreeSet<&str> = all_options()
            .map(|spec| spec.key)
            .filter(|key| options.get(key).is_some() && !self.allows(key))
            .collect();
        let missing: BTreeSet<&str> = self
            .options
            .iter()
            .filter(|spec| spec.required && options.get(spec.key).is_none())
            .map(|spec| spec.key)
            .collect();
        if conflicting.is_empty() && missing.is_empty() {
            return Ok(());
        }
        Err(options_error(
            self.name,
            &Vec::from_iter(conflicting),
            &Vec::from_iter(missing),
        ))
    }

    fn allows(&self, key: &str) -> bool {
        self.options.iter().any(|spec| spec.key == key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::test_support::{build_options, conflicts_with, requires};
    use crate::auth::types::access_key::{ACCESS_KEY_ID, SECRET_ACCESS_KEY, SESSION_TOKEN};
    use crate::auth::types::profile::PROFILE;
    use adbc_core::error::{Error, Status};
    use googletest::prelude::*;
    use rstest::*;

    fn auth_type(name: &str) -> &'static AuthType {
        lookup(name).unwrap_or_else(|e| panic!("lookup failed: {e}"))
    }

    mod lookup_test {
        use super::*;

        const UNKNOWN_VALUE_PREFIX: &str =
            "[athena] could not set athena.auth.type: value must be one of: ";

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

        #[rstest]
        #[case("IAM", "iam")]
        #[case("Access_Key", "access_key")]
        fn test_ignores_case(#[case] value: &str, #[case] name: &str) {
            let result = lookup(value);

            assert_that!(result.map(AuthType::name), ok(eq(&name)));
        }

        #[test]
        fn test_rejects_an_unknown_value() {
            let result = lookup("not_a_real_auth_type");

            assert_that!(
                result.map(AuthType::name),
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(Error.message, starts_with(UNKNOWN_VALUE_PREFIX))
                ])
            );
        }

        #[test]
        fn test_lists_every_auth_type_sorted() {
            let result = lookup("not_a_real_auth_type");

            assert_that!(
                result.map(AuthType::name),
                err(field!(
                    Error.message,
                    eq(
                        "[athena] could not set athena.auth.type: value must be one of: \
                        \"access_key\", \"iam\", \"profile\""
                    )
                ))
            );
        }
    }

    mod auth_types {
        use super::*;

        #[gtest]
        fn test_every_name_looks_up_its_own_auth_type() {
            for auth_type in AUTH_TYPES.iter().copied() {
                expect_that!(
                    lookup(auth_type.name).map(|found| std::ptr::eq(found, auth_type)),
                    ok(eq(&true)),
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

    mod find_option_test {
        use super::*;

        #[rstest]
        #[case(ACCESS_KEY_ID)]
        #[case(SECRET_ACCESS_KEY)]
        #[case(SESSION_TOKEN)]
        #[case(PROFILE)]
        fn test_finds_a_credential_option(#[case] key: &str) {
            assert_that!(find_option(key).map(|spec| spec.key), some(eq(key)));
        }

        #[rstest]
        #[case("athena.auth.type")]
        #[case("athena.aws.region")]
        #[case("athena.aws.athena_endpoint")]
        fn test_does_not_find_a_general_option(#[case] key: &str) {
            assert_that!(find_option(key).map(|spec| spec.key), none());
        }
    }

    mod validate_test {
        use super::*;

        #[rstest]
        #[case::conflicting(
            "iam",
            &[(PROFILE, "dev")],
            "[athena] could not configure credentials: athena.auth.type is \"iam\", which does \
             not use: athena.auth.profile.name; set athena.auth.type to match the credentials you \
             provide, or remove the options it does not use"
        )]
        #[case::missing(
            "profile",
            &[],
            "[athena] could not configure credentials: athena.auth.type is \"profile\", which \
             requires: athena.auth.profile.name"
        )]
        #[case::conflicting_and_missing(
            "access_key",
            &[(PROFILE, "dev")],
            "[athena] could not configure credentials: athena.auth.type is \"access_key\", which \
             does not use: athena.auth.profile.name; and requires: \
             athena.auth.access_key.access_key_id, athena.auth.access_key.secret_access_key; set \
             athena.auth.type to match the credentials you provide, or remove the options it does \
             not use"
        )]
        fn test_describes_every_option_problem(
            #[case] name: &str,
            #[case] set: &[(&str, &str)],
            #[case] message: &str,
        ) {
            let result = auth_type(name).validate(&build_options(set));

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(Error.message, eq(message))
                ])
            );
        }

        mod when_auth_type_is_iam {
            use super::*;

            #[rstest]
            #[case(ACCESS_KEY_ID, "AKIA")]
            #[case(SECRET_ACCESS_KEY, "secret")]
            #[case(SESSION_TOKEN, "token")]
            fn test_does_not_accept_access_keys(#[case] key: &str, #[case] value: &str) {
                let result = auth_type("iam").validate(&build_options(&[(key, value)]));

                assert_that!(
                    result,
                    err(all![
                        field!(&Error.status, eq(Status::InvalidArguments)),
                        field!(Error.message, conflicts_with(key, "iam"))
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
                        field!(Error.message, conflicts_with(PROFILE, "iam"))
                    ])
                );
            }

            #[test]
            fn test_reports_every_conflicting_option() {
                let result = auth_type("iam").validate(&build_options(&[
                    (PROFILE, "dev"),
                    (SESSION_TOKEN, "token"),
                ]));

                assert_that!(
                    result,
                    err(field!(
                        Error.message,
                        all![
                            conflicts_with(PROFILE, "iam"),
                            conflicts_with(SESSION_TOKEN, "iam")
                        ]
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
                        field!(Error.message, conflicts_with(PROFILE, "access_key"))
                    ])
                );
            }

            #[test]
            fn test_reports_conflicting_and_missing_options_together() {
                let result = auth_type("access_key")
                    .validate(&build_options(&[(PROFILE, "dev"), (ACCESS_KEY_ID, "AKIA")]));

                assert_that!(
                    result,
                    err(field!(
                        Error.message,
                        all![
                            conflicts_with(PROFILE, "access_key"),
                            requires(SECRET_ACCESS_KEY, "access_key")
                        ]
                    ))
                );
            }
        }

        mod when_auth_type_is_profile {
            use super::*;

            #[rstest]
            #[case(ACCESS_KEY_ID, "AKIA")]
            #[case(SECRET_ACCESS_KEY, "secret")]
            #[case(SESSION_TOKEN, "token")]
            fn test_does_not_accept_access_keys(#[case] key: &str, #[case] value: &str) {
                let result = auth_type("profile")
                    .validate(&build_options(&[(key, value), (PROFILE, "dev")]));

                assert_that!(
                    result,
                    err(all![
                        field!(&Error.status, eq(Status::InvalidArguments)),
                        field!(Error.message, conflicts_with(key, "profile"))
                    ])
                );
            }
        }
    }
}
