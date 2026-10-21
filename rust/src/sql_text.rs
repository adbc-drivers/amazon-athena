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
    let trimmed_upper = query.trim_start().to_ascii_uppercase();
    trimmed_upper.starts_with("SELECT")
        || (trimmed_upper.starts_with("WITH") && trimmed_upper.contains("SELECT"))
}

fn split_leading_keyword(sql: &str) -> (String, &str) {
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

fn would_run_statement(statement_type: &str) -> Error {
    ErrorHelper::not_implemented()
        .context("determine the result set schema")
        .message(format!(
            "{statement_type} would run the underlying statement; use execute() instead"
        ))
        .to_adbc()
}

pub(crate) fn schema_probe_query(query: &str) -> Result<Option<String>> {
    let body = query
        .trim_start()
        .trim_end_matches(|c: char| c == ';' || c.is_whitespace());
    let (keyword, after_keyword) = split_leading_keyword(body);
    match keyword.as_str() {
        "SELECT" | "WITH" | "VALUES" | "TABLE" | "USING" => Ok(Some(format!(
            "SELECT * FROM (\n{body}\n) AS _adbc_schema_probe LIMIT 0"
        ))),
        "EXPLAIN" if split_leading_keyword(after_keyword).0 == "ANALYZE" => {
            Err(would_run_statement("EXPLAIN ANALYZE"))
        }
        "SHOW" | "EXPLAIN" | "DESCRIBE" | "DESC" => Ok(Some(body.to_string())),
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
        _ => Err(ErrorHelper::not_implemented()
            .context("determine the result set schema")
            .message(format!("unrecognized SQL statement type {keyword:?}"))
            .to_adbc()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adbc_core::error::Status;

    fn wrapped(body: &str) -> Result<Option<String>> {
        Ok(Some(format!(
            "SELECT * FROM (\n{body}\n) AS _adbc_schema_probe LIMIT 0"
        )))
    }

    fn error_status(query: &str) -> Option<Status> {
        schema_probe_query(query).err().map(|e| e.status)
    }

    fn error_message(query: &str) -> String {
        schema_probe_query(query)
            .err()
            .map(|e| e.message)
            .unwrap_or_default()
    }

    #[test]
    fn test_is_select_query() {
        assert!(is_select_query("SELECT 1"));
        assert!(is_select_query("  select * from t"));
        assert!(is_select_query("WITH c AS (SELECT 1 AS x) SELECT x FROM c"));
        assert!(!is_select_query("INSERT INTO t SELECT 1"));
        assert!(!is_select_query("CREATE TABLE t (x int)"));
    }

    #[test]
    fn test_schema_probe_wraps_query_bodies() {
        assert_eq!(
            schema_probe_query("SELECT a FROM t ORDER BY a LIMIT 5"),
            wrapped("SELECT a FROM t ORDER BY a LIMIT 5")
        );
        assert_eq!(
            schema_probe_query("  with c as (select 1 x) select x from c"),
            wrapped("with c as (select 1 x) select x from c")
        );
        assert_eq!(
            schema_probe_query("VALUES (1, 'a')"),
            wrapped("VALUES (1, 'a')")
        );
        assert_eq!(schema_probe_query("TABLE t"), wrapped("TABLE t"));
        assert_eq!(
            schema_probe_query(
                "USING EXTERNAL FUNCTION f(x INT) RETURNS INT LAMBDA 'fn' SELECT f(1)"
            ),
            wrapped("USING EXTERNAL FUNCTION f(x INT) RETURNS INT LAMBDA 'fn' SELECT f(1)")
        );
    }

    #[test]
    fn test_schema_probe_strips_trailing_semicolons_and_whitespace() {
        assert_eq!(schema_probe_query("SELECT 1;;  \n"), wrapped("SELECT 1"));
        assert_eq!(schema_probe_query("SELECT 1 ; ;"), wrapped("SELECT 1"));
    }

    #[test]
    fn test_schema_probe_neutralizes_line_comment_injection() {
        assert_eq!(
            schema_probe_query("SELECT 1) -- bypass LIMIT"),
            wrapped("SELECT 1) -- bypass LIMIT")
        );
    }

    #[test]
    fn test_schema_probe_skips_leading_comments_and_parens() {
        assert_eq!(
            schema_probe_query("-- note\n/* hint\n*/ (SELECT 1) UNION (SELECT 2)"),
            wrapped("-- note\n/* hint\n*/ (SELECT 1) UNION (SELECT 2)")
        );
        assert!(schema_probe_query("SELECT(1)").is_ok_and(|p| p.is_some()));
        assert!(schema_probe_query("select*from t").is_ok_and(|p| p.is_some()));
    }

    #[test]
    fn test_schema_probe_ends_line_comments_at_carriage_returns() {
        assert_eq!(
            error_status("EXPLAIN -- c\rANALYZE SELECT 1"),
            Some(Status::NotImplemented)
        );
        assert_eq!(
            error_status("EXPLAIN -- c\r\nANALYZE SELECT 1"),
            Some(Status::NotImplemented)
        );
        assert_eq!(
            schema_probe_query("-- c\rSELECT 1"),
            wrapped("-- c\rSELECT 1")
        );
        assert_eq!(
            schema_probe_query("-- c\r\nSELECT 1"),
            wrapped("-- c\r\nSELECT 1")
        );
        assert_eq!(
            schema_probe_query("SELECT 1 -- c\r"),
            wrapped("SELECT 1 -- c")
        );
    }

    #[test]
    fn test_every_select_routed_query_has_a_schema_probe() {
        for query in [
            "SELECT 1",
            "  select * from t",
            "WITH c AS (SELECT 1 AS x) SELECT x FROM c",
            "SELECT(1)",
        ] {
            assert!(is_select_query(query), "{query}");
            assert!(
                schema_probe_query(query).is_ok_and(|p| p.is_some()),
                "{query}"
            );
        }
    }

    #[test]
    fn test_schema_probe_runs_metadata_statements_unwrapped() {
        for statement in ["SHOW TABLES", "describe t", "DESC t", "EXPLAIN SELECT 1"] {
            assert_eq!(
                schema_probe_query(&format!("{statement};")),
                Ok(Some(statement.to_string()))
            );
        }
    }

    #[test]
    fn test_schema_probe_refuses_statements_that_would_run() {
        for query in [
            "EXECUTE my_insert USING 1",
            "execute p",
            "EXPLAIN ANALYZE SELECT 1",
            "explain /* c */ analyze insert into t select 1",
            "EXPLAIN /* a /* b */ ANALYZE SELECT 1 -- */",
        ] {
            assert_eq!(error_status(query), Some(Status::NotImplemented), "{query}");
        }
    }

    #[test]
    fn test_schema_probe_returns_no_query_for_statements_without_result_set() {
        for query in [
            "ALTER TABLE t ADD COLUMNS (y int)",
            "CREATE TABLE t (x int)",
            "DEALLOCATE PREPARE p",
            "DELETE FROM t WHERE x = 1",
            "DROP TABLE t",
            "INSERT INTO t SELECT 1",
            "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE",
            "MSCK REPAIR TABLE t",
            "OPTIMIZE t REWRITE DATA USING BIN_PACK",
            "PREPARE p FROM SELECT 1",
            "UNLOAD (SELECT 1) TO 's3://b/p/' WITH (format = 'PARQUET')",
            "UPDATE t SET x = 1",
            "VACUUM t",
        ] {
            assert_eq!(schema_probe_query(query), Ok(None), "{query}");
        }
    }

    #[test]
    fn test_schema_probe_rejects_empty_and_unrecognized_statements() {
        for query in ["", ";", "-- only a comment", "/* unterminated SELECT 1"] {
            assert_eq!(
                error_status(query),
                Some(Status::InvalidArguments),
                "{query:?}"
            );
            assert!(error_message(query).contains("only comments"), "{query:?}");
        }
        for query in ["\u{feff}SELECT 1", "\"SELECT\" 1", "1 + 1"] {
            assert_eq!(
                error_status(query),
                Some(Status::InvalidArguments),
                "{query:?}"
            );
            assert!(
                error_message(query).contains("does not start with a keyword"),
                "{query:?}"
            );
        }
        for query in ["SELEC 1", "USE db", "CALL p()"] {
            assert_eq!(
                error_status(query),
                Some(Status::NotImplemented),
                "{query:?}"
            );
        }
    }
}
