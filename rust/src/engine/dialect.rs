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

use crate::sql::LexingRules;

pub(crate) trait SqlDialect: Sync {
    #[allow(dead_code)]
    fn quote_identifier(&self, name: &str) -> String {
        format!("\"{}\"", name.replace('"', "\"\""))
    }

    #[allow(dead_code)]
    fn quote_string(&self, value: &str) -> String {
        format!("'{}'", value.replace('\'', "''"))
    }

    fn schema_only_query(&self, body: &str) -> String {
        format!("SELECT * FROM (\n{body}\n) AS _adbc_schema_only LIMIT 0")
    }

    fn lexing_rules(&self) -> LexingRules {
        LexingRules::default()
    }
}

pub(super) struct TrinoDialect;

impl SqlDialect for TrinoDialect {}

pub(super) struct DuckDbDialect;

impl SqlDialect for DuckDbDialect {
    fn lexing_rules(&self) -> LexingRules {
        LexingRules {
            nested_block_comments: true,
            escape_strings: true,
            dollar_quoted_strings: true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use googletest::prelude::*;
    use rstest::*;

    mod trino_dialect {
        use super::*;

        #[test]
        fn test_quotes_identifiers_by_doubling_embedded_double_quotes() {
            assert_that!(
                TrinoDialect.quote_identifier(r#"my "quoted" table"#),
                eq(r#""my ""quoted"" table""#)
            );
        }

        #[test]
        fn test_quotes_strings_by_doubling_embedded_single_quotes() {
            assert_that!(TrinoDialect.quote_string("it's"), eq("'it''s'"));
        }

        #[rstest]
        #[case(
            "SELECT 1 AS n",
            "SELECT * FROM (\nSELECT 1 AS n\n) AS _adbc_schema_only LIMIT 0"
        )]
        #[case(
            "SELECT 1) -- bypass LIMIT",
            "SELECT * FROM (\nSELECT 1) -- bypass LIMIT\n) AS _adbc_schema_only LIMIT 0"
        )]
        #[case(
            "-- note\n/* hint\n*/ (SELECT 1) UNION (SELECT 2)",
            "SELECT * FROM (\n-- note\n/* hint\n*/ (SELECT 1) UNION (SELECT 2)\n) AS _adbc_schema_only LIMIT 0"
        )]
        fn test_wraps_the_schema_only_query_in_a_limit_0_select(
            #[case] body: &str,
            #[case] expected: &str,
        ) {
            assert_that!(TrinoDialect.schema_only_query(body), eq(expected));
        }

        #[test]
        fn test_lexes_without_nested_comments_escape_strings_or_dollar_strings() {
            assert_that!(
                TrinoDialect.lexing_rules(),
                eq(LexingRules {
                    nested_block_comments: false,
                    escape_strings: false,
                    dollar_quoted_strings: false,
                })
            );
        }
    }

    mod duck_db_dialect {
        use super::*;

        #[test]
        fn test_lexes_nested_comments_escape_strings_and_dollar_strings() {
            assert_that!(
                DuckDbDialect.lexing_rules(),
                eq(LexingRules {
                    nested_block_comments: true,
                    escape_strings: true,
                    dollar_quoted_strings: true,
                })
            );
        }

        #[test]
        fn test_quotes_identifiers_by_doubling_embedded_double_quotes() {
            assert_that!(
                DuckDbDialect.quote_identifier(r#"my "quoted" table"#),
                eq(r#""my ""quoted"" table""#)
            );
        }

        #[test]
        fn test_quotes_strings_by_doubling_embedded_single_quotes() {
            assert_that!(DuckDbDialect.quote_string("it's"), eq("'it''s'"));
        }

        #[rstest]
        #[case(
            "SELECT 1 AS n",
            "SELECT * FROM (\nSELECT 1 AS n\n) AS _adbc_schema_only LIMIT 0"
        )]
        #[case(
            "SELECT 1) -- bypass LIMIT",
            "SELECT * FROM (\nSELECT 1) -- bypass LIMIT\n) AS _adbc_schema_only LIMIT 0"
        )]
        #[case(
            "-- note\n/* hint\n*/ (SELECT 1) UNION (SELECT 2)",
            "SELECT * FROM (\n-- note\n/* hint\n*/ (SELECT 1) UNION (SELECT 2)\n) AS _adbc_schema_only LIMIT 0"
        )]
        fn test_wraps_the_schema_only_query_in_a_limit_0_select(
            #[case] body: &str,
            #[case] expected: &str,
        ) {
            assert_that!(DuckDbDialect.schema_only_query(body), eq(expected));
        }
    }
}
