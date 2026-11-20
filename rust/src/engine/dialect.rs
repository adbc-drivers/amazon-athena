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
use arrow_schema::{DataType, TimeUnit};

fn fraction_precision(unit: &TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 3,
        TimeUnit::Microsecond => 6,
        TimeUnit::Nanosecond => 9,
    }
}

pub(crate) trait SqlDialect: Sync {
    #[allow(dead_code)]
    fn quote_identifier(&self, name: &str) -> String {
        format!("\"{}\"", name.replace('"', "\"\""))
    }

    fn quote_string(&self, value: &str) -> String {
        format!("'{}'", value.replace('\'', "''"))
    }

    fn schema_only_query(&self, body: &str) -> String {
        format!("SELECT * FROM (\n{body}\n) AS _adbc_schema_only LIMIT 0")
    }

    fn lexing_rules(&self) -> LexingRules {
        LexingRules::default()
    }

    fn binary_literal(&self, value: &[u8]) -> String {
        format!("X'{}'", hex::encode(value))
    }

    fn zoned_timestamp_literal(&self, utc: &str) -> String {
        format!("TIMESTAMP '{utc} UTC'")
    }

    fn sql_type_name(&self, data_type: &DataType) -> Option<String> {
        match data_type {
            DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_) => Some("VARBINARY".to_string()),
            DataType::Time32(unit) | DataType::Time64(unit) => {
                Some(format!("TIME({})", fraction_precision(unit)))
            }
            DataType::Timestamp(unit, None) => {
                Some(format!("TIMESTAMP({})", fraction_precision(unit)))
            }
            DataType::Timestamp(unit, Some(_)) => Some(format!(
                "TIMESTAMP({}) WITH TIME ZONE",
                fraction_precision(unit)
            )),
            _ => None,
        }
    }
}

pub(crate) struct TrinoDialect;

impl SqlDialect for TrinoDialect {}

pub(crate) struct DuckDbDialect;

impl SqlDialect for DuckDbDialect {
    fn lexing_rules(&self) -> LexingRules {
        LexingRules {
            nested_block_comments: true,
            escape_strings: true,
            dollar_quoted_strings: true,
        }
    }

    fn binary_literal(&self, value: &[u8]) -> String {
        let escaped: String = value.iter().map(|byte| format!("\\x{byte:02x}")).collect();
        format!("BLOB '{escaped}'")
    }

    fn zoned_timestamp_literal(&self, utc: &str) -> String {
        format!("TIMESTAMPTZ '{utc}+00'")
    }

    fn sql_type_name(&self, data_type: &DataType) -> Option<String> {
        match data_type {
            DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_) => Some("BLOB".to_string()),
            DataType::Time32(_) | DataType::Time64(_) => Some("TIME".to_string()),
            DataType::Timestamp(_, None) => Some("TIMESTAMP".to_string()),
            DataType::Timestamp(_, Some(_)) => Some("TIMESTAMPTZ".to_string()),
            _ => None,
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

        #[rstest]
        #[case(&[0x01, 0x02, 0xff], "X'0102ff'")]
        #[case(&[], "X''")]
        fn test_renders_binary_as_a_hex_string(#[case] value: &[u8], #[case] expected: &str) {
            assert_that!(TrinoDialect.binary_literal(value), eq(expected));
        }

        #[rstest]
        #[case(DataType::Binary, "VARBINARY")]
        #[case(DataType::FixedSizeBinary(4), "VARBINARY")]
        #[case(DataType::Time32(TimeUnit::Second), "TIME(0)")]
        #[case(DataType::Time32(TimeUnit::Millisecond), "TIME(3)")]
        #[case(DataType::Time64(TimeUnit::Nanosecond), "TIME(9)")]
        #[case(DataType::Timestamp(TimeUnit::Microsecond, None), "TIMESTAMP(6)")]
        #[case(DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())), "TIMESTAMP(3) WITH TIME ZONE")]
        fn test_names_binary_and_temporal_types_with_their_precision(
            #[case] data_type: DataType,
            #[case] expected: &str,
        ) {
            assert_that!(TrinoDialect.sql_type_name(&data_type), some(eq(expected)));
        }

        #[test]
        fn test_names_no_other_type() {
            assert_that!(TrinoDialect.sql_type_name(&DataType::Int32), none());
        }

        #[test]
        fn test_renders_a_zoned_timestamp_with_the_utc_zone_name() {
            assert_that!(
                TrinoDialect.zoned_timestamp_literal("2024-01-02 03:04:05.123"),
                eq("TIMESTAMP '2024-01-02 03:04:05.123 UTC'")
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

        #[rstest]
        #[case(&[0x01, 0x02, 0xff], "BLOB '\\x01\\x02\\xff'")]
        #[case(&[], "BLOB ''")]
        fn test_renders_binary_as_a_blob_escape_string(
            #[case] value: &[u8],
            #[case] expected: &str,
        ) {
            assert_that!(DuckDbDialect.binary_literal(value), eq(expected));
        }

        #[rstest]
        #[case(DataType::Binary, "BLOB")]
        #[case(DataType::LargeBinary, "BLOB")]
        #[case(DataType::Time32(TimeUnit::Millisecond), "TIME")]
        #[case(DataType::Time64(TimeUnit::Nanosecond), "TIME")]
        #[case(DataType::Timestamp(TimeUnit::Nanosecond, None), "TIMESTAMP")]
        #[case(DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())), "TIMESTAMPTZ")]
        fn test_names_binary_and_temporal_types_without_precision(
            #[case] data_type: DataType,
            #[case] expected: &str,
        ) {
            assert_that!(DuckDbDialect.sql_type_name(&data_type), some(eq(expected)));
        }

        #[test]
        fn test_names_no_other_type() {
            assert_that!(DuckDbDialect.sql_type_name(&DataType::Int32), none());
        }

        #[test]
        fn test_renders_a_zoned_timestamp_as_timestamptz_with_a_zero_offset() {
            assert_that!(
                DuckDbDialect.zoned_timestamp_literal("2024-01-02 03:04:05.123"),
                eq("TIMESTAMPTZ '2024-01-02 03:04:05.123+00'")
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
