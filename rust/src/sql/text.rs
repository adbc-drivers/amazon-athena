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

use super::lexer::{LexingRules, TokenKind};
use super::tokenizer::tokenize;
use crate::engine::SqlDialect;
use crate::error::ErrorHelper;
use adbc_core::error::{Error, Result};
use driverbase::error::ErrorHelper as _;

pub(crate) fn placeholder_count(sql: &str, rules: LexingRules) -> Result<usize> {
    let tokenized = tokenize(sql, rules);
    if let Some(open) = tokenized.first_unterminated() {
        let what = match open.kind {
            TokenKind::String => "string literal",
            TokenKind::QuotedIdentifier => "quoted identifier",
            _ => "block comment",
        };
        return Err(ErrorHelper::invalid_argument()
            .context("count the parameter placeholders")
            .message(format!(
                "unterminated {what} at offset {}",
                tokenized.char_offset(open)
            ))
            .to_adbc());
    }
    if tokenized.leading_keyword().0 == "PREPARE" {
        return Ok(0);
    }
    Ok(tokenized.placeholder_count())
}

fn trim_statement(sql: &str) -> &str {
    sql.trim_start()
        .trim_end_matches(|c: char| c == ';' || c.is_whitespace())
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

pub(crate) fn schema_only_statement(
    sql_dialect: &dyn SqlDialect,
    query: &str,
) -> Result<Option<String>> {
    let body = trim_statement(query);
    let rules = sql_dialect.lexing_rules();
    let (keyword, after_keyword) = tokenize(body, rules).leading_keyword();
    match keyword.as_str() {
        "SELECT" | "WITH" | "VALUES" | "TABLE" | "USING" => {
            Ok(Some(sql_dialect.schema_only_query(body)))
        }
        "EXPLAIN" if tokenize(after_keyword, rules).leading_keyword().0 == "ANALYZE" => {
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
    use crate::engine::{DuckDbDialect, TrinoDialect};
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

    mod placeholder_count {
        use super::*;

        #[rstest]
        #[case("SELECT 1", 0)]
        #[case("SELECT ?", 1)]
        #[case("SELECT ?, ?", 2)]
        #[case("??", 2)]
        #[case("a?b", 1)]
        #[case("SELECT '?'", 0)]
        #[case("SELECT \"?\"", 0)]
        #[case("DROP TABLE `a?b`", 0)]
        #[case("PREPARE p FROM SELECT * FROM t WHERE x = ? AND y = ?", 0)]
        #[case("-- c\nprepare p from select ?", 0)]
        #[case("SELECT 1 -- ?", 0)]
        #[case("SELECT /* ? */ 1", 0)]
        #[case("-- ?\rSELECT ?", 1)]
        #[case("SELECT 'it''s ?', ?", 1)]
        fn test_counts_bare_question_marks(#[case] sql: &str, #[case] expected: usize) {
            let actual = placeholder_count(sql, TrinoDialect.lexing_rules());

            assert_that!(actual, ok(eq(&expected)));
        }

        #[rstest]
        #[case("/* a /* ? */ ? */", DuckDbDialect.lexing_rules(), 0)]
        #[case("/* a /* ? */ ? */", TrinoDialect.lexing_rules(), 1)]
        #[case("SELECT E'\\'?'", DuckDbDialect.lexing_rules(), 0)]
        #[case("SELECT $$?$$", DuckDbDialect.lexing_rules(), 0)]
        #[case("SELECT $$?$$", TrinoDialect.lexing_rules(), 1)]
        fn test_applies_the_dialect_lexing_rules(
            #[case] sql: &str,
            #[case] rules: LexingRules,
            #[case] expected: usize,
        ) {
            let actual = placeholder_count(sql, rules);

            assert_that!(actual, ok(eq(&expected)));
        }

        #[rstest]
        #[case("SELECT '?", "unterminated string literal")]
        #[case("SELECT \"?", "unterminated quoted identifier")]
        #[case("SELECT /* ?", "unterminated block comment")]
        #[case("SELECT E'\\'?'", "unterminated string literal")]
        fn test_rejects_an_unterminated_token(#[case] sql: &str, #[case] token: &str) {
            let actual = placeholder_count(sql, TrinoDialect.lexing_rules());

            assert_that!(
                actual,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(Error.message, contains_substring(token)),
                ])
            );
        }

        #[rstest]
        #[case("é /* ?", "at offset 2")]
        #[case("é'", "at offset 1")]
        #[case("é \"?", "at offset 2")]
        fn test_reports_the_unterminated_token_at_its_character_offset(
            #[case] sql: &str,
            #[case] offset: &str,
        ) {
            let actual = placeholder_count(sql, TrinoDialect.lexing_rules());

            assert_that!(actual, err(field!(Error.message, ends_with(offset))));
        }
    }

    mod schema_only_statement {
        use super::*;

        mod when_the_statement_is_a_query_body {
            use super::*;

            #[rstest]
            #[case("SELECT a FROM t ORDER BY a LIMIT 5")]
            #[case("with c as (select 1 x) select x from c")]
            #[case("VALUES (1, 'a')")]
            #[case("TABLE t")]
            #[case("USING EXTERNAL FUNCTION f(x INT) RETURNS INT LAMBDA 'fn' SELECT f(1)")]
            #[case("-- c\rSELECT 1")]
            #[case("-- c\r\nSELECT 1")]
            fn test_hands_the_statement_to_the_dialect(#[case] query: &str) {
                let actual = schema_only_statement(&StubDialect, query);

                assert_that!(
                    actual,
                    ok(some(eq(&format!("<schema_only>{query}</schema_only>"))))
                );
            }

            #[rstest]
            #[case("SELECT 1;")]
            #[case("  SELECT 1 ;; \n")]
            fn test_strips_surrounding_semicolons_and_whitespace(#[case] query: &str) {
                let actual = schema_only_statement(&StubDialect, query);

                assert_that!(actual, ok(some(eq("<schema_only>SELECT 1</schema_only>"))));
            }

            #[test]
            fn test_skips_leading_comments_and_parens_when_classifying() {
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

            #[test]
            fn test_trims_a_trailing_carriage_return() {
                let actual = schema_only_statement(&StubDialect, "SELECT 1 -- c\r");

                assert_that!(
                    actual,
                    ok(some(eq("<schema_only>SELECT 1 -- c</schema_only>")))
                );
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
            #[case("/* a */ ( ")]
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
