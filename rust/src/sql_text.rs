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

pub(crate) fn schema_only_statement(query: &str) -> Result<Option<String>> {
    let body = trim_statement(query);
    let (keyword, after_keyword) = split_at_leading_keyword(body);
    match keyword.as_str() {
        "SELECT" | "WITH" | "VALUES" | "TABLE" | "USING" => Ok(Some(format!(
            "SELECT * FROM (\n{body}\n) AS _adbc_schema_only LIMIT 0"
        ))),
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
    use adbc_core::error::Status;
    use rstest::rstest;

    fn assert_wraps(query: &str) {
        let Ok(Some(wrapped)) = schema_only_statement(query) else {
            panic!("expected {query:?} to be wrapped");
        };
        assert!(wrapped.starts_with("SELECT * FROM (\n"), "{wrapped:?}");
        assert!(
            wrapped.ends_with("\n) AS _adbc_schema_only LIMIT 0"),
            "{wrapped:?}"
        );
        assert!(wrapped.contains(query.trim()), "{wrapped:?}");
    }

    fn statement_error(query: &str) -> (Option<Status>, String) {
        match schema_only_statement(query) {
            Err(e) => (Some(e.status), e.message),
            Ok(_) => (None, String::new()),
        }
    }

    fn assert_not_supported(query: &str) -> String {
        let Err(error) = schema_only_statement(query) else {
            panic!("expected {query:?} to be refused");
        };
        assert_eq!(error.status, Status::NotImplemented, "{query:?}");
        let sqlstate: String = error
            .sqlstate
            .iter()
            .map(|&c| u8::try_from(c).map_or('?', char::from))
            .collect();
        assert_eq!(sqlstate, "0A000", "{query:?}");
        error.message
    }

    #[rstest]
    #[case("SELECT 1")]
    #[case("  select * from t")]
    #[case("WITH c AS (SELECT 1 AS x) SELECT x FROM c")]
    #[case("-- EXECUTE\nSELECT 1")]
    #[case("/* EXECUTE */ SELECT 1")]
    #[case("(SELECT 1) UNION (SELECT 2)")]
    fn test_is_select_query_routes_select_and_with_select(#[case] query: &str) {
        assert!(is_select_query(query), "{query:?}");
    }

    #[rstest]
    #[case("INSERT INTO t SELECT 1")]
    #[case("CREATE TABLE t (x int)")]
    #[case("-- SELECT\nEXECUTE foo")]
    #[case("/* SELECT */ EXECUTE foo")]
    #[case("WITH c AS (VALUES 1) TABLE c")]
    fn test_is_select_query_leaves_other_statements_on_getqueryresults(#[case] query: &str) {
        assert!(!is_select_query(query), "{query:?}");
    }

    #[test]
    fn test_unload_statement_ends_trailing_line_comment_before_closing_paren() {
        assert_eq!(
            unload_statement("SELECT 1 AS n -- trailing comment", "s3://b/p/"),
            "UNLOAD (\nSELECT 1 AS n -- trailing comment\n) TO 's3://b/p/' \
             WITH (format = 'PARQUET', compression = 'SNAPPY')"
        );
    }

    #[test]
    fn test_unload_statement_strips_trailing_semicolons_and_whitespace() {
        assert_eq!(
            unload_statement("-- header\nSELECT 1 AS n;\n", "s3://b/p/"),
            "UNLOAD (\n-- header\nSELECT 1 AS n\n) TO 's3://b/p/' \
             WITH (format = 'PARQUET', compression = 'SNAPPY')"
        );
    }

    #[rstest]
    #[case("SELECT a FROM t ORDER BY a LIMIT 5")]
    #[case("with c as (select 1 x) select x from c")]
    #[case("VALUES (1, 'a')")]
    #[case("TABLE t")]
    #[case("USING EXTERNAL FUNCTION f(x INT) RETURNS INT LAMBDA 'fn' SELECT f(1)")]
    #[case("SELECT(1)")]
    #[case("select*from t")]
    fn test_schema_only_statement_wraps_query_bodies(#[case] query: &str) {
        assert_wraps(query);
    }

    #[rstest]
    #[case("SELECT 1;;  \n")]
    #[case("SELECT 1 ; ;")]
    #[case("  SELECT 1")]
    fn test_schema_only_statement_strips_trailing_semicolons_and_whitespace(#[case] query: &str) {
        assert_eq!(
            schema_only_statement(query),
            Ok(Some(
                "SELECT * FROM (\nSELECT 1\n) AS _adbc_schema_only LIMIT 0".to_string()
            ))
        );
    }

    #[test]
    fn test_schema_only_statement_neutralizes_line_comment_injection() {
        assert_eq!(
            schema_only_statement("SELECT 1) -- bypass LIMIT"),
            Ok(Some(
                "SELECT * FROM (\nSELECT 1) -- bypass LIMIT\n) AS _adbc_schema_only LIMIT 0"
                    .to_string()
            ))
        );
    }

    #[test]
    fn test_schema_only_statement_skips_leading_comments_and_parens() {
        assert_eq!(
            schema_only_statement("-- note\n/* hint\n*/ (SELECT 1) UNION (SELECT 2)"),
            Ok(Some(
                "SELECT * FROM (\n-- note\n/* hint\n*/ (SELECT 1) UNION (SELECT 2)\n) AS _adbc_schema_only LIMIT 0"
                    .to_string()
            ))
        );
    }

    #[test]
    fn test_schema_only_statement_ends_line_comments_at_carriage_returns() {
        assert_eq!(
            schema_only_statement("-- c\rSELECT 1"),
            Ok(Some(
                "SELECT * FROM (\n-- c\rSELECT 1\n) AS _adbc_schema_only LIMIT 0".to_string()
            ))
        );
        assert_eq!(
            schema_only_statement("-- c\r\nSELECT 1"),
            Ok(Some(
                "SELECT * FROM (\n-- c\r\nSELECT 1\n) AS _adbc_schema_only LIMIT 0".to_string()
            ))
        );
        assert_eq!(
            schema_only_statement("SELECT 1 -- c\r"),
            Ok(Some(
                "SELECT * FROM (\nSELECT 1 -- c\n) AS _adbc_schema_only LIMIT 0".to_string()
            ))
        );
    }

    #[rstest]
    #[case("SELECT 1")]
    #[case("  select * from t")]
    #[case("WITH c AS (SELECT 1 AS x) SELECT x FROM c")]
    #[case("SELECT(1)")]
    #[case("-- note\nSELECT 1")]
    fn test_every_select_routed_query_has_a_schema_only_statement(#[case] query: &str) {
        assert!(is_select_query(query), "{query:?}");
        assert_wraps(query);
    }

    #[rstest]
    #[case("SHOW TABLES", "SHOW")]
    #[case("describe t", "DESCRIBE")]
    #[case("DESC t;", "DESC")]
    #[case("EXPLAIN SELECT 1", "EXPLAIN")]
    fn test_schema_only_statement_refuses_metadata_statements_that_cannot_be_wrapped(
        #[case] query: &str,
        #[case] statement_type: &str,
    ) {
        let message = assert_not_supported(query);
        assert!(
            message.ends_with(&format!(
                "{statement_type} is not supported for schema preflight: it cannot be wrapped \
                 in a LIMIT 0 query"
            )),
            "{message:?}"
        );
    }

    #[rstest]
    #[case("EXECUTE my_insert USING 1", "EXECUTE")]
    #[case("execute p", "EXECUTE")]
    #[case("EXPLAIN ANALYZE SELECT 1", "EXPLAIN ANALYZE")]
    #[case("EXPLAIN -- c\rANALYZE SELECT 1", "EXPLAIN ANALYZE")]
    fn test_schema_only_statement_refuses_statements_that_would_run_the_underlying_statement(
        #[case] query: &str,
        #[case] statement_type: &str,
    ) {
        let message = assert_not_supported(query);
        assert!(
            message.ends_with(&format!(
                "{statement_type} is not supported for schema preflight: it would run the \
                 underlying statement; use execute() instead"
            )),
            "{message:?}"
        );
    }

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
    fn test_schema_only_statement_returns_no_query_for_update_count_statements(
        #[case] query: &str,
    ) {
        assert_eq!(schema_only_statement(query), Ok(None), "{query}");
    }

    #[rstest]
    #[case("")]
    #[case(";")]
    #[case("-- only a comment")]
    #[case("/* unterminated SELECT 1")]
    fn test_schema_only_statement_rejects_empty_statements(#[case] query: &str) {
        let (status, message) = statement_error(query);
        assert_eq!(status, Some(Status::InvalidArguments), "{query:?}");
        assert!(
            message.ends_with("SQL statement is empty or contains only comments"),
            "{message:?}"
        );
    }

    #[rstest]
    #[case("\u{feff}SELECT 1")]
    #[case("\"SELECT\" 1")]
    #[case("1 + 1")]
    fn test_schema_only_statement_rejects_statements_without_a_leading_keyword(
        #[case] query: &str,
    ) {
        let (status, message) = statement_error(query);
        assert_eq!(status, Some(Status::InvalidArguments), "{query:?}");
        assert!(
            message.contains("SQL statement does not start with a keyword"),
            "{message:?}"
        );
    }

    #[rstest]
    #[case("SELEC 1", "SELEC")]
    #[case("USE db", "USE")]
    #[case("CALL p()", "CALL")]
    fn test_schema_only_statement_refuses_unrecognized_statements(
        #[case] query: &str,
        #[case] keyword: &str,
    ) {
        let message = assert_not_supported(query);
        assert!(
            message.ends_with(&format!(
                "statement type {keyword:?} is not supported for schema preflight: it is not a \
                 recognized Athena statement"
            )),
            "{message:?}"
        );
    }
}
