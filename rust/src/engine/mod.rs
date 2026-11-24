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

mod decoding;
mod dialect;
mod routing;

use crate::results::ResultStorage;
pub(crate) use decoding::ResultDecoding;
pub(crate) use dialect::SqlDialect;
#[cfg(test)]
pub(crate) use dialect::{DuckDbDialect, TrinoDialect};
pub(crate) use routing::ResultRouting;

pub(crate) struct EngineProfile {
    version_string: &'static str,
    sql_dialect: &'static dyn SqlDialect,
    result_routing: &'static ResultRouting,
    decodings: &'static decoding::StorageDecodings,
}

pub(crate) static V3: EngineProfile = EngineProfile {
    version_string: "Athena engine version 3",
    sql_dialect: &dialect::TrinoDialect,
    result_routing: &routing::TRINO_ROUTING,
    decodings: &decoding::TRINO_DECODING,
};

pub(crate) static DUCKDB: EngineProfile = EngineProfile {
    version_string: "DuckDB",
    sql_dialect: &dialect::DuckDbDialect,
    result_routing: &routing::DUCKDB_ROUTING,
    decodings: &decoding::DUCKDB_DECODING,
};

impl EngineProfile {
    pub(crate) fn from_version_string(version_string: &str) -> Option<&'static Self> {
        match version_string {
            "Athena engine version 3" => Some(&V3),
            "DuckDB" => Some(&DUCKDB),
            _ => None,
        }
    }

    pub(crate) const fn version_string(&self) -> &'static str {
        self.version_string
    }

    pub(crate) fn sql_dialect(&self) -> &'static dyn SqlDialect {
        self.sql_dialect
    }

    pub(crate) fn result_routing(&self) -> &'static ResultRouting {
        self.result_routing
    }

    pub(crate) fn result_decoding(&self, storage: ResultStorage) -> &'static dyn ResultDecoding {
        self.decodings.for_storage(storage)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use googletest::prelude::*;
    use rstest::*;

    mod from_version_string {
        use super::*;

        #[rstest]
        #[case("Athena engine version 3")]
        #[case("DuckDB")]
        fn test_recognizes_the_version_string_of_each_engine(#[case] version_string: &str) {
            assert_that!(
                EngineProfile::from_version_string(version_string)
                    .map(EngineProfile::version_string),
                some(eq(version_string))
            );
        }

        #[rstest]
        #[case("Athena engine version 4")]
        #[case("Athena DuckDB")]
        #[case("AthenaDuckDB")]
        #[case("duckdb")]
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
    }
}
