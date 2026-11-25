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

use std::collections::BTreeMap;

#[derive(Default)]
pub(crate) struct AuthOptions {
    values: BTreeMap<String, String>,
}

impl AuthOptions {
    pub(crate) fn set(&mut self, key: &str, value: &str) {
        self.values.insert(key.to_string(), value.to_string());
    }

    pub(crate) fn get(&self, key: &str) -> Option<&str> {
        self.values.get(key).map(String::as_str)
    }

    pub(crate) fn keys(&self) -> impl Iterator<Item = &str> {
        self.values.keys().map(String::as_str)
    }

    /// The options under `prefix.`, keyed by the rest of their name.
    pub(crate) fn under(&self, prefix: &str) -> AuthOptions {
        let prefix = format!("{prefix}.");
        AuthOptions {
            values: self
                .values
                .iter()
                .filter_map(|(key, value)| {
                    key.strip_prefix(&prefix)
                        .map(|rest| (rest.to_string(), value.clone()))
                })
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::auth::test_support::build_options;
    use googletest::prelude::*;

    #[test]
    fn test_keeps_only_the_options_under_the_prefix_without_it() {
        let options = build_options(&[
            ("athena.auth.x.k", "under"),
            ("athena.auth.y.k", "outside"),
            ("athena.auth.xy.k", "shares the text"),
        ]);

        let under = options.under("athena.auth.x");

        assert_that!(
            under
                .keys()
                .map(|key| (key, under.get(key)))
                .collect::<Vec<_>>(),
            eq(&vec![("k", Some("under"))])
        );
    }
}
