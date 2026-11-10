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

use crate::engine::SqlDialect;
use crate::error::ErrorHelper;
use adbc_core::error::{Error, Result};
use driverbase::error::ErrorHelper as _;

pub(crate) fn is_select_query(query: &str) -> bool {
    let (keyword, after_keyword) = split_at_leading_keyword(query);
    match keyword.as_str() {
        "SELECT" => true,
        "WITH" => after_keyword.to_ascii_uppercase().contains("SELECT"),
        _ => false,
    }
}

fn split_at_leading_keyword(sql: &str) -> (String, &str) {
    let mut rest = sql;
    let head = loop {
        let trimmed = rest.trim_start_matches(|c: char| c.is_whitespace() || c == '(');
        rest = if let Some(after) = trimmed.strip_prefix("--") {
            after.find(['\r', '\n']).map_or("", |i| &after[i..])
        } else if let Some(after) = trimmed.strip_prefix("/*") {
            after.find("*/").map_or("", |i| &after[i + 2..])
        } else {
            break trimmed;
        };
    };
    let keyword: String = head.chars().take_while(char::is_ascii_alphabetic).collect();
    let after_keyword = &head[keyword.len()..];
    (keyword.to_ascii_uppercase(), after_keyword)
}

fn trim_statement(sql: &str) -> &str {
    sql.trim_start()
        .trim_end_matches(|c: char| c == ';' || c.is_whitespace())
}

pub(crate) fn unload_statement(query: &str, s3_uri: &str) -> String {
    format!(
        "UNLOAD (\n{}\n) TO '{}' WITH (format = 'PARQUET', compression = 'SNAPPY')",
        trim_statement(query),
        s3_uri
    )
}

fn not_supported(statement_type: &str, reason: &str) -> Error {
    ErrorHelper::not_supported()
        .context("determine the result set schema")
        .message(format!(
            "{statement_type} is not supported for schema preflight: {reason}"
        ))
        .to_adbc()
}

fn would_run_statement(statement_type: &str) -> Error {
    not_supported(
        statement_type,
        "it would run the underlying statement; use execute() instead",
    )
}

pub(crate) fn schema_only_statement(sql: &dyn SqlDialect, query: &str) -> Result<Option<String>> {
    let body = trim_statement(query);
    let (keyword, after_keyword) = split_at_leading_keyword(body);
    match keyword.as_str() {
        "SELECT" | "WITH" | "VALUES" | "TABLE" | "USING" => Ok(Some(sql.schema_only_query(body))),
        "EXPLAIN" if split_at_leading_keyword(after_keyword).0 == "ANALYZE" => {
            Err(would_run_statement("EXPLAIN ANALYZE"))
        }
        "SHOW" | "EXPLAIN" | "DESCRIBE" | "DESC" => Err(not_supported(
            &keyword,
            "it cannot be wrapped in a LIMIT 0 query",
        )),
        "EXECUTE" => Err(would_run_statement("EXECUTE")),
        "ALTER" | "CREATE" | "DEALLOCATE" | "DELETE" | "DROP" | "INSERT" | "MERGE" | "MSCK"
        | "OPTIMIZE" | "PREPARE" | "UNLOAD" | "UPDATE" | "VACUUM" => Ok(None),
        "" if after_keyword.is_empty() => Err(ErrorHelper::invalid_argument()
            .context("determine the result set schema")
            .message("SQL statement is empty or contains only comments")
            .to_adbc()),
        "" => Err(ErrorHelper::invalid_argument()
            .context("determine the result set schema")
            .message(format!(
                "SQL statement does not start with a keyword: {:?}",
                after_keyword.chars().take(20).collect::<String>()
            ))
            .to_adbc()),
        _ => Err(not_supported(
            &format!("statement type {keyword:?}"),
            "it is not a recognized Athena statement",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adbc_core::error::Error;
    use adbc_core::error::Status;
    use googletest::prelude::*;
    use rstest::rstest;
    use std::ffi::c_char;

    struct StubDialect;

    impl SqlDialect for StubDialect {
        fn schema_only_query(&self, body: &str) -> String {
            format!("<schema_only>{body}</schema_only>")
        }
    }

    fn sqlstate(code: &str) -> [c_char; 5] {
        let mut sqlstate = [0; 5];
        for (dst, src) in sqlstate.iter_mut().zip(code.bytes()) {
            *dst = src as c_char;
        }
        sqlstate
    }

    mod is_select_query {
        use super::*;

        #[rstest]
        #[case("SELECT 1")]
        #[case("  select * from t")]
        #[case("WITH c AS (SELECT 1 AS x) SELECT x FROM c")]
        #[case("-- EXECUTE\nSELECT 1")]
        #[case("/* EXECUTE */ SELECT 1")]
        #[case("(SELECT 1) UNION (SELECT 2)")]
        fn test_returns_true_for_select_queries(#[case] query: &str) {
            let actual = is_select_query(query);

            assert_true!(actual);
        }

        #[rstest]
        #[case("INSERT INTO t SELECT 1")]
        #[case("CREATE TABLE t (x int)")]
        #[case("-- SELECT\nEXECUTE foo")]
        #[case("/* SELECT */ EXECUTE foo")]
        #[case("WITH c AS (VALUES 1) TABLE c")]
        fn test_returns_false_for_other_statements(#[case] query: &str) {
            let actual = is_select_query(query);

            assert_false!(actual);
        }
    }

    mod unload_statement {
        use super::*;

        /// Matches a statement that wraps `query` in an `UNLOAD` statement targeting `location`.
        fn wraps_in_unload_query(query: &str, location: &str) -> impl for<'a> Matcher<&'a String> {
            all![
                starts_with("UNLOAD (\n"),
                ends_with(format!(
                    "\n) TO '{}' WITH (format = 'PARQUET', compression = 'SNAPPY')",
                    location
                )),
                contains_substring(query.trim()),
            ]
        }

        #[test]
        fn test_ends_trailing_line_comment_before_closing_paren() {
            let query = "SELECT 1 AS n -- trailing comment";
            let location = "s3://b/p/";
            let actual = unload_statement(query, location);

            assert_that!(actual, wraps_in_unload_query(query, location));
        }

        #[test]
        fn test_strips_trailing_semicolons_and_whitespace() {
            let query = "-- header\nSELECT 1 AS n";
            let location = "s3://b/p/";
            let actual = unload_statement(&format!("{query};\n"), location);

            assert_that!(actual, wraps_in_unload_query(query, location));
        }
    }

    mod schema_only_statement {
        use super::*;

        mod when_the_statement_is_a_query_body {
            use super::*;

            /// Matches a statement that hands `query` to the dialect's schema-only query.
            fn wraps_in_schema_only_query(query: &str) -> impl for<'a> Matcher<&'a String> {
                all![
                    starts_with("<schema_only>"),
                    ends_with("</schema_only>"),
                    contains_substring(query.trim()),
                ]
            }

            #[rstest]
            #[case("SELECT a FROM t ORDER BY a LIMIT 5")]
            #[case("with c as (select 1 x) select x from c")]
            #[case("VALUES (1, 'a')")]
            #[case("TABLE t")]
            #[case("USING EXTERNAL FUNCTION f(x INT) RETURNS INT LAMBDA 'fn' SELECT f(1)")]
            #[case("SELECT(1)")]
            #[case("select*from t")]
            fn test_wraps_the_query_in_a_limit_0_query(#[case] query: &str) {
                let actual = schema_only_statement(&StubDialect, query);

                assert_that!(actual, ok(some(wraps_in_schema_only_query(query))));
            }

            #[rstest]
            #[case("SELECT 1")]
            #[case("  select * from t")]
            #[case("WITH c AS (SELECT 1 AS x) SELECT x FROM c")]
            #[case("SELECT(1)")]
            #[case("-- note\nSELECT 1")]
            fn test_wraps_every_query_routed_to_unload(#[case] query: &str) {
                assert_true!(is_select_query(query));

                let actual = schema_only_statement(&StubDialect, query);

                assert_that!(actual, ok(some(wraps_in_schema_only_query(query))));
            }

            #[rstest]
            #[case("SELECT 1;;  \n")]
            #[case("SELECT 1 ; ;")]
            #[case("  SELECT 1")]
            fn test_strips_surrounding_semicolons_and_whitespace(#[case] query: &str) {
                let actual = schema_only_statement(&StubDialect, query);

                assert_that!(actual, ok(some(eq("<schema_only>SELECT 1</schema_only>"))));
            }

            #[test]
            fn test_neutralizes_line_comment_injection() {
                let actual = schema_only_statement(&StubDialect, "SELECT 1) -- bypass LIMIT");

                assert_that!(
                    actual,
                    ok(some(eq(
                        "<schema_only>SELECT 1) -- bypass LIMIT</schema_only>"
                    )))
                );
            }

            #[test]
            fn test_skips_leading_comments_and_parens() {
                let actual = schema_only_statement(
                    &StubDialect,
                    "-- note\n/* hint\n*/ (SELECT 1) UNION (SELECT 2)",
                );

                assert_that!(
                    actual,
                    ok(some(eq(
                        "<schema_only>-- note\n/* hint\n*/ (SELECT 1) UNION (SELECT 2)</schema_only>"
                    )))
                );
            }

            #[rstest]
            #[case("-- c\rSELECT 1", "<schema_only>-- c\rSELECT 1</schema_only>")]
            #[case("-- c\r\nSELECT 1", "<schema_only>-- c\r\nSELECT 1</schema_only>")]
            #[case("SELECT 1 -- c\r", "<schema_only>SELECT 1 -- c</schema_only>")]
            fn test_ends_line_comments_at_carriage_returns(
                #[case] query: &str,
                #[case] expected: &str,
            ) {
                let actual = schema_only_statement(&StubDialect, query);

                assert_that!(actual, ok(some(eq(expected))));
            }
        }

        mod when_the_statement_returns_an_update_count {
            use super::*;

            #[rstest]
            #[case("ALTER TABLE t ADD COLUMNS (y int)")]
            #[case("CREATE TABLE t (x int)")]
            #[case("DEALLOCATE PREPARE p")]
            #[case("DELETE FROM t WHERE x = 1")]
            #[case("DROP TABLE t")]
            #[case("INSERT INTO t SELECT 1")]
            #[case("MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE")]
            #[case("MSCK REPAIR TABLE t")]
            #[case("OPTIMIZE t REWRITE DATA USING BIN_PACK")]
            #[case("PREPARE p FROM SELECT 1")]
            #[case("UNLOAD (SELECT 1) TO 's3://b/p/' WITH (format = 'PARQUET')")]
            #[case("UPDATE t SET x = 1")]
            #[case("VACUUM t")]
            fn test_returns_no_query(#[case] query: &str) {
                let actual = schema_only_statement(&StubDialect, query);

                assert_that!(actual, ok(none()));
            }
        }

        mod when_the_statement_is_not_supported {
            use super::*;

            #[rstest]
            #[case("SHOW TABLES")]
            #[case("describe t")]
            #[case("DESC t;")]
            #[case("EXPLAIN SELECT 1")]
            #[case("EXECUTE my_insert USING 1")]
            #[case("execute p")]
            #[case("EXPLAIN ANALYZE SELECT 1")]
            #[case("EXPLAIN -- c\rANALYZE SELECT 1")]
            #[case("SELEC 1")]
            #[case("USE db")]
            #[case("CALL p()")]
            fn test_returns_not_implemented_with_feature_not_supported_sqlstate(
                #[case] query: &str,
            ) {
                let actual = schema_only_statement(&StubDialect, query);

                assert_that!(
                    actual,
                    err(all![
                        field!(&Error.status, eq(Status::NotImplemented)),
                        field!(&Error.sqlstate, eq(sqlstate("0A000"))),
                    ])
                );
            }

            #[rstest]
            #[case("SHOW TABLES", "SHOW")]
            #[case("describe t", "DESCRIBE")]
            #[case("DESC t;", "DESC")]
            #[case("EXPLAIN SELECT 1", "EXPLAIN")]
            fn test_explains_that_metadata_statements_cannot_be_wrapped(
                #[case] query: &str,
                #[case] statement_type: &str,
            ) {
                let actual = schema_only_statement(&StubDialect, query);

                assert_that!(
                    actual,
                    err(field!(
                        Error.message,
                        ends_with(format!(
                            "{statement_type} is not supported for schema preflight: it cannot be \
                         wrapped in a LIMIT 0 query"
                        ))
                    ))
                );
            }

            #[rstest]
            #[case("EXECUTE my_insert USING 1", "EXECUTE")]
            #[case("execute p", "EXECUTE")]
            #[case("EXPLAIN ANALYZE SELECT 1", "EXPLAIN ANALYZE")]
            #[case("EXPLAIN -- c\rANALYZE SELECT 1", "EXPLAIN ANALYZE")]
            fn test_explains_that_the_statement_would_run(
                #[case] query: &str,
                #[case] statement_type: &str,
            ) {
                let actual = schema_only_statement(&StubDialect, query);

                assert_that!(
                    actual,
                    err(field!(
                        Error.message,
                        ends_with(format!(
                            "{statement_type} is not supported for schema preflight: it would run \
                         the underlying statement; use execute() instead"
                        ))
                    ))
                );
            }

            #[rstest]
            #[case("SELEC 1", "SELEC")]
            #[case("USE db", "USE")]
            #[case("CALL p()", "CALL")]
            fn test_explains_that_the_statement_is_not_recognized(
                #[case] query: &str,
                #[case] keyword: &str,
            ) {
                let actual = schema_only_statement(&StubDialect, query);

                assert_that!(
                    actual,
                    err(field!(
                        Error.message,
                        ends_with(format!(
                            "statement type {keyword:?} is not supported for schema preflight: it \
                         is not a recognized Athena statement"
                        ))
                    ))
                );
            }
        }

        mod when_the_statement_is_empty {
            use super::*;

            #[rstest]
            #[case("")]
            #[case(";")]
            #[case("-- only a comment")]
            #[case("/* unterminated SELECT 1")]
            fn test_returns_invalid_arguments(#[case] query: &str) {
                let actual = schema_only_statement(&StubDialect, query);

                assert_that!(
                    actual,
                    err(all![
                        field!(&Error.status, eq(Status::InvalidArguments)),
                        field!(
                            Error.message,
                            ends_with("SQL statement is empty or contains only comments")
                        ),
                    ])
                );
            }
        }

        mod when_the_statement_does_not_start_with_a_keyword {
            use super::*;

            #[rstest]
            #[case("\u{feff}SELECT 1")]
            #[case("\"SELECT\" 1")]
            #[case("1 + 1")]
            fn test_returns_invalid_arguments(#[case] query: &str) {
                let actual = schema_only_statement(&StubDialect, query);

                assert_that!(
                    actual,
                    err(all![
                        field!(&Error.status, eq(Status::InvalidArguments)),
                        field!(
                            Error.message,
                            contains_substring("SQL statement does not start with a keyword")
                        ),
                    ])
                );
            }
        }
    }
}
