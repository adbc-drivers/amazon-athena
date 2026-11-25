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
use super::types::jwt_identity_center::JWT_IDENTITY_CENTER;
use super::types::jwt_role::JWT_ROLE;
use super::types::profile::PROFILE_AUTH;
use super::types::sagemaker_iam::SAGEMAKER_IAM;
use crate::error::ErrorHelper;
use adbc_core::error::{Error, Result};
use aws_config::{ConfigLoader, SdkConfig};
use aws_credential_types::provider::SharedCredentialsProvider;
use aws_runtime::env_config::file::EnvConfigFiles;
use driverbase::error::ErrorHelper as _;
use std::time::Duration;

pub(crate) const AUTH_TYPE: &str = "athena.auth.type";

pub(crate) struct AuthType {
    pub(in crate::auth) name: &'static str,
    pub(in crate::auth) options: &'static [OptionSpec],
    pub(in crate::auth) configure_base: fn(ConfigLoader, &AuthOptions) -> ConfigLoader,
    pub(in crate::auth) build: fn(AuthInputs<'_>) -> Result<SharedCredentialsProvider>,
    pub(in crate::auth) load_timeout: Duration,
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
    pub(crate) work_group: &'a str,
}

static AUTH_TYPES: &[&AuthType] = &[
    &IAM,
    &ACCESS_KEY,
    &PROFILE_AUTH,
    &JWT_ROLE,
    &JWT_IDENTITY_CENTER,
    &SAGEMAKER_IAM,
];

pub(crate) static DEFAULT: &AuthType = &IAM;

// The SDK's default bound on a credential load is too short for slow
// credential sources: https://github.com/awslabs/aws-sdk-rust/issues/1118
pub(in crate::auth) const DEFAULT_LOAD_TIMEOUT: Duration = Duration::from_secs(30);

pub(in crate::auth) fn unchanged_base(builder: ConfigLoader, _: &AuthOptions) -> ConfigLoader {
    builder
}

pub(in crate::auth) fn invalid(message: String) -> Error {
    ErrorHelper::invalid_argument()
        .context("configure credentials")
        .message(message)
        .to_adbc()
}

pub(in crate::auth) fn required<'a>(options: &'a AuthOptions, key: &str) -> Result<&'a str> {
    options.get(key).ok_or_else(|| {
        ErrorHelper::internal(driverbase::location!())
            .context("configure credentials")
            .message(format!(
                "{key} is not set; validate should have rejected it"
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
            .find(|auth_type| auth_type.name.eq_ignore_ascii_case(value))
            .ok_or_else(|| {
                ErrorHelper::invalid_argument()
                    .context(format!("set {AUTH_TYPE}"))
                    .message(format!(
                        "value must be one of: {}",
                        sorted_auth_type_names().join(", ")
                    ))
                    .to_adbc()
            }),
    }
}

fn sorted_auth_type_names() -> Vec<String> {
    let mut names: Vec<String> = AUTH_TYPES
        .iter()
        .map(|auth_type| format!("{:?}", auth_type.name))
        .collect();
    names.sort();
    names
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

    pub(crate) fn load_timeout(&self) -> Duration {
        self.load_timeout
    }

    /// Rejects options that belong to another auth type and options this auth
    /// type requires but that are not set, naming all of them in one error.
    pub(crate) fn validate(&self, options: &AuthOptions) -> Result<()> {
        let is_set = |key: &str| options.get(key).is_some();
        let mut conflicting: Vec<&str> = all_options()
            .map(|spec| spec.key)
            .filter(|key| is_set(key) && !self.allows(key))
            .collect();
        let mut missing: Vec<&str> = self
            .options
            .iter()
            .filter(|spec| spec.required && !is_set(spec.key))
            .map(|spec| spec.key)
            .collect();
        if conflicting.is_empty() && missing.is_empty() {
            return Ok(());
        }
        conflicting.sort_unstable();
        missing.sort_unstable();

        let mut problems = Vec::new();
        if !conflicting.is_empty() {
            problems.push(format!("does not use: {}", conflicting.join(", ")));
        }
        if !missing.is_empty() {
            problems.push(format!("requires: {}", missing.join(", ")));
        }
        let mut message = format!(
            "{AUTH_TYPE} is {:?}, which {}",
            self.name,
            problems.join("; and ")
        );
        if !conflicting.is_empty() {
            message.push_str(&format!(
                "; set {AUTH_TYPE} to match the credentials you provide, or remove the options it does not use"
            ));
        }
        Err(invalid(message))
    }

    fn allows(&self, key: &str) -> bool {
        self.options.iter().any(|spec| spec.key == key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::test_support::{build_options, conflicts_with};
    use crate::auth::types::access_key::{ACCESS_KEY_ID, SECRET_ACCESS_KEY, SESSION_TOKEN};
    use crate::auth::types::profile::PROFILE;
    use adbc_core::error::{Error, Status};
    use googletest::prelude::*;
    use rstest::*;
    use std::collections::HashSet;

    fn duplicates<'a>(values: impl Iterator<Item = &'a str>) -> Vec<&'a str> {
        let mut seen = HashSet::new();
        values.filter(|value| !seen.insert(*value)).collect()
    }

    fn auth_type(name: &str) -> &'static AuthType {
        lookup(name).unwrap_or_else(|e| panic!("lookup failed: {e}"))
    }

    mod lookup_test {
        use super::*;

        const UNKNOWN_VALUE_PREFIX: &str =
            "[athena] could not set athena.auth.type: value must be one of: ";

        #[test]
        fn test_finds_an_auth_type_by_name() {
            let result = lookup("access_key");

            assert_that!(result.map(AuthType::name), ok(eq(&"access_key")));
        }

        #[test]
        fn test_maps_an_empty_value_to_iam() {
            let result = lookup("");

            assert_that!(result.map(AuthType::name), ok(eq(&"iam")));
        }

        #[test]
        fn test_ignores_case() {
            let result = lookup("Access_Key");

            assert_that!(result.map(AuthType::name), ok(eq(&"access_key")));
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
            let message = lookup("not_a_real_auth_type")
                .map(AuthType::name)
                .unwrap_err()
                .message;

            let listed = message
                .strip_prefix(UNKNOWN_VALUE_PREFIX)
                .expect("the fixed prefix");
            let positions: Vec<Option<usize>> = ["\"access_key\"", "\"iam\"", "\"profile\""]
                .iter()
                .map(|name| listed.find(name))
                .collect();
            let mut sorted = positions.clone();
            sorted.sort();

            assert_that!(positions, all![each(some(anything())), eq(&sorted)]);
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

        #[test]
        fn test_names_every_auth_type_uniquely() {
            let repeated = duplicates(AUTH_TYPES.iter().map(|auth_type| auth_type.name));

            assert_that!(repeated, is_empty());
        }

        #[gtest]
        fn test_names_every_auth_type_in_lowercase() {
            for auth_type in AUTH_TYPES.iter().copied() {
                expect_that!(
                    auth_type.name,
                    eq(auth_type.name.to_ascii_lowercase().as_str())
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

        #[test]
        fn test_finds_a_credential_option() {
            assert_that!(
                find_option(SECRET_ACCESS_KEY).map(|spec| spec.key),
                some(eq(SECRET_ACCESS_KEY))
            );
        }

        #[test]
        fn test_does_not_find_a_general_option() {
            assert_that!(find_option(AUTH_TYPE).map(|spec| spec.key), none());
        }
    }

    mod required_test {
        use super::*;

        #[test]
        fn test_reports_a_missing_required_option_as_an_internal_error() {
            let options = build_options(&[]);

            let result = required(&options, "athena.auth.x.y");

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::Internal)),
                    field!(
                        Error.message,
                        contains_substring(
                            "could not configure credentials: athena.auth.x.y is not set; validate should have rejected it"
                        )
                    )
                ])
            );
        }
    }

    mod validate_test {
        use super::*;

        #[rstest]
        #[case::conflicting(
            "iam",
            &[(ACCESS_KEY_ID, "AKIA")],
            "[athena] could not configure credentials: athena.auth.type is \"iam\", which does \
             not use: athena.auth.access_key.access_key_id; set athena.auth.type to match the \
             credentials you provide, or remove the options it does not use"
        )]
        #[case::missing(
            "access_key",
            &[],
            "[athena] could not configure credentials: athena.auth.type is \"access_key\", which \
             requires: athena.auth.access_key.access_key_id, \
             athena.auth.access_key.secret_access_key"
        )]
        #[case::conflicting_and_missing(
            "access_key",
            &[(PROFILE, "dev")],
            "[athena] could not configure credentials: athena.auth.type is \"access_key\", which \
             does not use: athena.auth.profile.profile_name; and requires: \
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
}
