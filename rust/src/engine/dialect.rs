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

pub(crate) trait SqlDialect: Sync {
    fn quote_identifier(&self, name: &str) -> String {
        format!("\"{}\"", name.replace('"', "\"\""))
    }

    fn quote_string(&self, value: &str) -> String {
        format!("'{}'", value.replace('\'', "''"))
    }

    fn schema_only_query(&self, body: &str) -> String {
        format!("SELECT * FROM (\n{body}\n) AS _adbc_schema_only LIMIT 0")
    }
}

pub(super) struct TrinoDialect;

impl SqlDialect for TrinoDialect {}

pub(super) struct DuckDbDialect;

impl SqlDialect for DuckDbDialect {}

#[cfg(test)]
mod tests {
    use super::*;
    use googletest::prelude::*;

    fn every_dialect() -> impl Iterator<Item = &'static dyn SqlDialect> {
        super::super::ALL.iter().map(|engine| engine.sql())
    }

    #[test]
    fn test_every_engine_quotes_identifiers_by_doubling_embedded_double_quotes() {
        for sql in every_dialect() {
            assert_that!(
                sql.quote_identifier(r#"my "quoted" table"#),
                eq(r#""my ""quoted"" table""#)
            );
        }
    }

    #[test]
    fn test_every_engine_quotes_strings_by_doubling_embedded_single_quotes() {
        for sql in every_dialect() {
            assert_that!(sql.quote_string("it's"), eq("'it''s'"));
        }
    }

    #[test]
    fn test_every_engine_renders_the_schema_only_query_as_a_limit_0_select() {
        for sql in every_dialect() {
            assert_that!(
                sql.schema_only_query("SELECT 1 AS n"),
                eq("SELECT * FROM (\nSELECT 1 AS n\n) AS _adbc_schema_only LIMIT 0")
            );
        }
    }

    #[test]
    fn test_every_engine_closes_the_schema_only_query_below_a_trailing_line_comment() {
        for sql in every_dialect() {
            assert_that!(
                sql.schema_only_query("SELECT 1 -- bypass LIMIT"),
                eq("SELECT * FROM (\nSELECT 1 -- bypass LIMIT\n) AS _adbc_schema_only LIMIT 0")
            );
        }
    }
}
