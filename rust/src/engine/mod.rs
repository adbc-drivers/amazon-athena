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

mod dialect;

pub(crate) use dialect::SqlDialect;

pub(crate) struct EngineProfile {
    version_string: &'static str,
    sql: &'static dyn SqlDialect,
}

static V3: EngineProfile = EngineProfile {
    version_string: "Athena engine version 3",
    sql: &dialect::TrinoDialect,
};

static DUCKDB: EngineProfile = EngineProfile {
    version_string: "Athena DuckDB",
    sql: &dialect::DuckDbDialect,
};

static ALL: &[&EngineProfile] = &[&V3, &DUCKDB];

impl EngineProfile {
    pub(crate) fn from_version_string(version_string: &str) -> Option<&'static Self> {
        ALL.iter()
            .find(|engine| engine.version_string == version_string)
            .copied()
    }

    pub(crate) const fn version_string(&self) -> &'static str {
        self.version_string
    }

    pub(crate) fn sql(&self) -> &'static dyn SqlDialect {
        self.sql
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use googletest::prelude::*;
    use rstest::*;

    mod from_version_string_test {
        use super::*;

        #[rstest]
        #[case("Athena engine version 3")]
        #[case("Athena DuckDB")]
        fn test_recognizes_the_version_string_of_each_engine(#[case] version_string: &str) {
            assert_that!(
                EngineProfile::from_version_string(version_string)
                    .map(EngineProfile::version_string),
                some(eq(version_string))
            );
        }

        #[rstest]
        #[case("Athena engine version 4")]
        #[case("AthenaDuckDB")]
        #[case("athena duckdb")]
        #[case("Athena DuckDB version 2.0")]
        #[case("")]
        fn test_does_not_recognize_other_strings(#[case] version_string: &str) {
            assert_that!(
                EngineProfile::from_version_string(version_string)
                    .map(EngineProfile::version_string),
                none()
            );
        }

        #[test]
        fn test_returns_the_listed_engine_for_its_own_version_string() {
            for engine in ALL.iter().copied() {
                assert_that!(
                    EngineProfile::from_version_string(engine.version_string())
                        .map(|found| std::ptr::eq(found, engine)),
                    some(is_true())
                );
            }
        }
    }
}
