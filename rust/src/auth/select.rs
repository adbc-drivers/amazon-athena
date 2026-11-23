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
use crate::auth::registry::{AuthInputs, invalid};
use adbc_core::error::Result;

/// The auth options under one key prefix, read by their name below it.
pub(crate) struct Scoped<'a> {
    options: &'a AuthOptions,
    prefix: String,
}

impl<'a> Scoped<'a> {
    pub(crate) fn new(options: &'a AuthOptions, prefix: impl Into<String>) -> Self {
        Self {
            options,
            prefix: prefix.into(),
        }
    }

    fn key(&self, name: &str) -> String {
        format!("{}.{name}", self.prefix)
    }

    pub(crate) fn get(&self, name: &str) -> Option<&'a str> {
        self.options.get(&self.key(name))
    }

    pub(crate) fn required(&self, name: &str) -> Result<&'a str> {
        self.get(name)
            .ok_or_else(|| invalid(format!("requires: {}", self.key(name))))
    }
}

/// A first stage a `type` option can select by name and build from its options.
pub(crate) trait Selectable: AuthStage<()> + Sized {
    /// The `type` value that selects it, and the segment its options sit under.
    const NAME: &'static str;

    fn from_options(o: &Scoped<'_>, i: &AuthInputs<'_>) -> Result<Self>;
}

/// A [`Selectable`] stage in a registry, built and run by name.
pub(crate) struct Entry<Out> {
    pub(crate) name: &'static str,
    build: fn(&Scoped<'_>, &AuthInputs<'_>) -> Result<Out>,
}

impl<Out> Entry<Out> {
    pub(crate) const fn of<S: Selectable + AuthStage<(), Out = Out>>() -> Self {
        Entry {
            name: S::NAME,
            build: build::<S>,
        }
    }
}

fn build<S: Selectable>(o: &Scoped<'_>, i: &AuthInputs<'_>) -> Result<S::Out> {
    S::from_options(o, i)?.run(())
}

/// The entry `{prefix}.type` names, ignoring ASCII case. Options set under
/// another entry's `{prefix}.{name}.` are rejected.
fn pick<'r, Out>(
    prefix: &str,
    registry: &'r [Entry<Out>],
    options: &AuthOptions,
) -> Result<&'r Entry<Out>> {
    let type_key = format!("{prefix}.type");
    let Some(value) = options.get(&type_key).filter(|value| !value.is_empty()) else {
        return Err(invalid(format!("requires: {type_key}")));
    };
    let Some(picked) = registry
        .iter()
        .find(|entry| entry.name.eq_ignore_ascii_case(value))
    else {
        return Err(invalid(format!("invalid {type_key}: {value:?}")));
    };
    for entry in registry.iter().filter(|entry| entry.name != picked.name) {
        let sibling = format!("{prefix}.{}.", entry.name);
        if let Some(key) = options.keys().find(|key| key.starts_with(&sibling)) {
            return Err(invalid(format!(
                "{type_key} is {:?}, which does not use: {key}",
                picked.name
            )));
        }
    }
    Ok(picked)
}

/// Builds and runs the entry [`pick`] selects, reading its options under
/// `{prefix}.{name}`.
pub(crate) fn select<Out>(
    prefix: &str,
    registry: &[Entry<Out>],
    inputs: &AuthInputs<'_>,
) -> Result<Out> {
    let entry = pick(prefix, registry, inputs.options)?;
    (entry.build)(
        &Scoped::new(inputs.options, format!("{prefix}.{}", entry.name)),
        inputs,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::test_support::{build_empty_profile_files, build_options};
    use adbc_core::error::{Error, Result, Status};
    use aws_config::SdkConfig;
    use googletest::prelude::*;
    use rstest::*;

    const PREFIX: &str = "athena.auth.x";

    struct Zeta(String);

    impl AuthStage<()> for Zeta {
        type Out = String;

        fn run(&self, (): ()) -> Result<String> {
            Ok(format!("zeta {}", self.0))
        }
    }

    impl Selectable for Zeta {
        const NAME: &'static str = "zeta";

        fn from_options(o: &Scoped<'_>, _: &AuthInputs<'_>) -> Result<Self> {
            Ok(Zeta(o.required("value")?.to_string()))
        }
    }

    struct Alpha(Option<String>);

    impl AuthStage<()> for Alpha {
        type Out = String;

        fn run(&self, (): ()) -> Result<String> {
            Ok(format!("alpha {:?}", self.0))
        }
    }

    impl Selectable for Alpha {
        const NAME: &'static str = "alpha";

        fn from_options(o: &Scoped<'_>, _: &AuthInputs<'_>) -> Result<Self> {
            Ok(Alpha(o.get("value").map(str::to_string)))
        }
    }

    static REGISTRY: &[Entry<String>] = &[Entry::of::<Zeta>(), Entry::of::<Alpha>()];

    fn select_with(set: &[(&str, &str)]) -> Result<String> {
        let options = build_options(set);
        let base = SdkConfig::builder().build();
        select(
            PREFIX,
            REGISTRY,
            &AuthInputs {
                options: &options,
                base: &base,
                profile_files: &build_empty_profile_files(),
                work_group: "primary",
            },
        )
    }

    fn invalid_message(message: &str) -> String {
        format!("[athena] could not configure credentials: {message}")
    }

    mod picking_an_entry {
        use super::*;

        fn picked(set: &[(&str, &str)]) -> Result<String> {
            select_with(set).map(|built| built.split(' ').next().unwrap_or_default().to_string())
        }

        #[rstest]
        #[case::named(&[("athena.auth.x.type", "zeta"), ("athena.auth.x.zeta.value", "z")], "zeta")]
        #[case::named_second(&[("athena.auth.x.type", "alpha")], "alpha")]
        #[case::named_in_another_case(&[("athena.auth.x.type", "ALPHA")], "alpha")]
        fn test_picks_the_named_entry(#[case] set: &[(&str, &str)], #[case] expected: &str) {
            assert_that!(picked(set), ok(eq(expected)));
        }

        #[rstest]
        #[case::unset(&[("athena.auth.x.zeta.value", "z")])]
        #[case::empty(&[("athena.auth.x.type", ""), ("athena.auth.x.zeta.value", "z")])]
        fn test_requires_a_type(#[case] set: &[(&str, &str)]) {
            let result = picked(set);

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        eq(&invalid_message("requires: athena.auth.x.type"))
                    )
                ])
            );
        }

        #[test]
        fn test_rejects_an_unknown_type() {
            let result = picked(&[("athena.auth.x.type", "omega")]);

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        eq(&invalid_message("invalid athena.auth.x.type: \"omega\""))
                    )
                ])
            );
        }

        #[test]
        fn test_rejects_the_options_of_an_entry_not_picked() {
            let result = picked(&[
                ("athena.auth.x.type", "zeta"),
                ("athena.auth.x.alpha.value", "a"),
                ("athena.auth.x.alpha.other", "b"),
                ("athena.auth.x.zeta.value", "z"),
                ("athena.auth.x.shared", "s"),
            ]);

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        eq(&invalid_message(
                            "athena.auth.x.type is \"zeta\", which does not use: \
                             athena.auth.x.alpha.other"
                        ))
                    )
                ])
            );
        }
    }

    mod select_test {
        use super::*;

        #[test]
        fn test_builds_the_picked_entry_from_its_own_options() {
            let result = select_with(&[
                ("athena.auth.x.type", "Alpha"),
                ("athena.auth.x.alpha.value", "a"),
            ]);

            assert_that!(result, ok(eq("alpha Some(\"a\")")));
        }

        #[test]
        fn test_names_the_full_key_of_a_missing_required_option() {
            let result = select_with(&[("athena.auth.x.type", "zeta")]);

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        eq(&invalid_message("requires: athena.auth.x.zeta.value"))
                    )
                ])
            );
        }
    }
}
