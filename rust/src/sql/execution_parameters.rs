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
use adbc_core::error::Result;
use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowPrimitiveType, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType;
use driverbase::error::ErrorHelper as _;
use std::fmt::Display;

const MAX_LITERAL_LENGTH: usize = 1024;

const NULL: &str = "NULL";

type Renderer<'a> = Box<dyn Fn(usize) -> Result<String> + 'a>;

pub(crate) fn render_rows(
    sql_dialect: &dyn SqlDialect,
    batch: &RecordBatch,
) -> Result<Vec<Vec<String>>> {
    if batch.num_rows() == 0 {
        return Ok(Vec::new());
    }
    let mut rows = vec![Vec::with_capacity(batch.num_columns()); batch.num_rows()];
    for (position, column) in batch.columns().iter().enumerate() {
        for (row, literal) in rows
            .iter_mut()
            .zip(render_column(sql_dialect, column.as_ref())?)
        {
            let length = literal.chars().count();
            if length > MAX_LITERAL_LENGTH {
                return Err(ErrorHelper::invalid_argument()
                    .context("render the execution parameters")
                    .message(format!(
                        "parameter {} renders to {length} characters; Athena accepts at most \
                         {MAX_LITERAL_LENGTH}",
                        position + 1
                    ))
                    .to_adbc());
            }
            row.push(literal);
        }
    }
    Ok(rows)
}

fn null_literal(array: &dyn Array) -> String {
    let data_type = array.data_type();
    let sql_type = match data_type {
        DataType::Boolean => "BOOLEAN".to_string(),
        DataType::Int8 => "TINYINT".to_string(),
        DataType::Int16 | DataType::UInt8 => "SMALLINT".to_string(),
        DataType::Int32 | DataType::UInt16 => "INTEGER".to_string(),
        DataType::Int64 | DataType::UInt32 => "BIGINT".to_string(),
        DataType::UInt64 => "DECIMAL(20,0)".to_string(),
        DataType::Float32 => "REAL".to_string(),
        DataType::Float64 => "DOUBLE".to_string(),
        DataType::Decimal128(precision, scale) if *scale >= 0 => {
            format!("DECIMAL({precision},{scale})")
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "VARCHAR".to_string(),
        DataType::Dictionary(_, _) => {
            return null_literal(array.as_any_dictionary().values().as_ref());
        }
        _ => return NULL.to_string(),
    };
    format!("CAST(NULL AS {sql_type})")
}

fn render_column(sql_dialect: &dyn SqlDialect, array: &dyn Array) -> Result<Vec<String>> {
    let render: Renderer = match array.data_type() {
        DataType::Null => Box::new(|_| Ok(NULL.to_string())),
        DataType::Boolean => {
            let values = array.as_boolean();
            Box::new(move |i| Ok(if values.value(i) { "TRUE" } else { "FALSE" }.to_string()))
        }
        DataType::Int8 => integer::<Int8Type>(array, "TINYINT"),
        DataType::Int16 => integer::<Int16Type>(array, "SMALLINT"),
        DataType::Int32 => integer::<Int32Type>(array, "INTEGER"),
        DataType::Int64 => integer::<Int64Type>(array, "BIGINT"),
        DataType::UInt8 => integer::<UInt8Type>(array, "SMALLINT"),
        DataType::UInt16 => integer::<UInt16Type>(array, "INTEGER"),
        DataType::UInt32 => integer::<UInt32Type>(array, "BIGINT"),
        DataType::UInt64 => {
            let values = array.as_primitive::<UInt64Type>();
            Box::new(move |i| Ok(format!("CAST('{}' AS DECIMAL(20,0))", values.value(i))))
        }
        DataType::Float32 => {
            let values = array.as_primitive::<Float32Type>();
            Box::new(move |i| {
                Ok(format!(
                    "REAL '{}'",
                    float_text(format!("{:?}", values.value(i)))
                ))
            })
        }
        DataType::Float64 => {
            let values = array.as_primitive::<Float64Type>();
            Box::new(move |i| {
                Ok(format!(
                    "DOUBLE '{}'",
                    float_text(format!("{:?}", values.value(i)))
                ))
            })
        }
        DataType::Decimal128(precision, scale) if *scale >= 0 => {
            let values = array.as_primitive::<Decimal128Type>();
            Box::new(move |i| {
                Ok(format!(
                    "CAST('{}' AS DECIMAL({precision},{scale}))",
                    values.value_as_string(i)
                ))
            })
        }
        DataType::Utf8 => {
            let values = array.as_string::<i32>();
            Box::new(move |i| Ok(sql_dialect.quote_string(values.value(i))))
        }
        DataType::LargeUtf8 => {
            let values = array.as_string::<i64>();
            Box::new(move |i| Ok(sql_dialect.quote_string(values.value(i))))
        }
        DataType::Utf8View => {
            let values = array.as_string_view();
            Box::new(move |i| Ok(sql_dialect.quote_string(values.value(i))))
        }
        DataType::Dictionary(_, _) => {
            let dictionary = array.as_any_dictionary();
            if dictionary.values().is_empty() {
                return Ok(vec![null_literal(array); array.len()]);
            }
            let values = render_column(sql_dialect, dictionary.values().as_ref())?;
            let keys = dictionary.normalized_keys();
            Box::new(move |i| Ok(values[keys[i]].clone()))
        }
        other => {
            return Err(ErrorHelper::not_supported()
                .context("render the execution parameters")
                .message(format!("binding {other} parameters is not supported"))
                .to_adbc());
        }
    };
    let null = null_literal(array);
    (0..array.len())
        .map(|i| {
            if array.is_null(i) {
                Ok(null.clone())
            } else {
                render(i)
            }
        })
        .collect()
}

fn integer<'a, T>(array: &'a dyn Array, sql_type: &'static str) -> Renderer<'a>
where
    T: ArrowPrimitiveType,
    T::Native: Display,
{
    let values = array.as_primitive::<T>();
    Box::new(move |i| Ok(format!("{sql_type} '{}'", values.value(i))))
}

fn float_text(text: String) -> String {
    match text.as_str() {
        "inf" => "Infinity".to_string(),
        "-inf" => "-Infinity".to_string(),
        _ => text,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{DuckDbDialect, TrinoDialect};
    use adbc_core::error::{Error, Result, Status};
    use arrow_array::types::Int8Type;
    use arrow_array::{
        ArrayRef, BooleanArray, Decimal128Array, DictionaryArray, Float32Array, Float64Array,
        Int8Array, Int16Array, Int32Array, Int64Array, LargeStringArray, ListArray, NullArray,
        StringArray, StringViewArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
        new_null_array,
    };
    use arrow_schema::{Field, Schema};
    use googletest::prelude::*;
    use rstest::rstest;
    use std::sync::Arc;

    fn trino() -> &'static dyn SqlDialect {
        &TrinoDialect
    }

    fn duckdb() -> &'static dyn SqlDialect {
        &DuckDbDialect
    }

    fn batch(columns: Vec<ArrayRef>) -> RecordBatch {
        let fields = columns
            .iter()
            .enumerate()
            .map(|(i, column)| Field::new(i.to_string(), column.data_type().clone(), true))
            .collect::<Vec<_>>();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .unwrap_or_else(|e| panic!("could not build the test batch: {e}"))
    }

    fn rendered_column(sql_dialect: &dyn SqlDialect, array: ArrayRef) -> Result<Vec<String>> {
        render_rows(sql_dialect, &batch(vec![array]))
            .map(|rows| rows.into_iter().flatten().collect())
    }

    fn decimal(values: Vec<Option<i128>>, precision: u8, scale: i8) -> ArrayRef {
        Arc::new(
            Decimal128Array::from(values)
                .with_precision_and_scale(precision, scale)
                .unwrap_or_else(|e| panic!("invalid test decimal: {e}")),
        )
    }

    mod render_rows {
        use super::*;

        #[test]
        fn test_renders_one_literal_list_per_row_in_column_order() {
            let actual = render_rows(
                trino(),
                &batch(vec![
                    Arc::new(Int32Array::from(vec![Some(1), Some(2)])),
                    Arc::new(StringArray::from(vec![Some("a"), None])),
                ]),
            );

            assert_that!(
                actual,
                ok(eq(&vec![
                    vec!["INTEGER '1'".to_string(), "'a'".to_string()],
                    vec![
                        "INTEGER '2'".to_string(),
                        "CAST(NULL AS VARCHAR)".to_string()
                    ],
                ]))
            );
        }

        #[rstest]
        #[case::plain(Arc::new(StringArray::from(Vec::<&str>::new())))]
        #[case::dictionary(Arc::new(
            DictionaryArray::<Int8Type>::try_new(
                Int8Array::from(Vec::<i8>::new()),
                Arc::new(StringArray::from(Vec::<&str>::new())),
            )
            .unwrap_or_else(|e| panic!("invalid test dictionary: {e}"))
        ))]
        fn test_renders_no_rows_for_an_empty_column(#[case] array: ArrayRef) {
            let actual = render_rows(trino(), &batch(vec![array]));

            assert_that!(actual, ok(is_empty()));
        }

        #[test]
        fn test_renders_null_for_a_dictionary_without_values() {
            let dictionary = DictionaryArray::<Int8Type>::try_new(
                Int8Array::from(vec![None, None]),
                Arc::new(StringArray::from(Vec::<&str>::new())),
            )
            .unwrap_or_else(|e| panic!("invalid test dictionary: {e}"));

            let actual = rendered_column(trino(), Arc::new(dictionary));

            assert_that!(
                actual,
                ok(eq(&vec!["CAST(NULL AS VARCHAR)", "CAST(NULL AS VARCHAR)"]))
            );
        }

        #[test]
        fn test_renders_no_rows_for_an_empty_batch() {
            let actual = render_rows(
                trino(),
                &batch(vec![Arc::new(Int32Array::from(Vec::<i32>::new()))]),
            );

            assert_that!(actual, ok(is_empty()));
        }

        #[rstest]
        #[case::boolean(Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])), vec!["TRUE", "FALSE", "CAST(NULL AS BOOLEAN)"])]
        #[case::int8(Arc::new(Int8Array::from(vec![Some(-128), None])), vec!["TINYINT '-128'", "CAST(NULL AS TINYINT)"])]
        #[case::int16(Arc::new(Int16Array::from(vec![Some(-32768), None])), vec!["SMALLINT '-32768'", "CAST(NULL AS SMALLINT)"])]
        #[case::int32(Arc::new(Int32Array::from(vec![Some(-2147483648), None])), vec!["INTEGER '-2147483648'", "CAST(NULL AS INTEGER)"])]
        #[case::int64(Arc::new(Int64Array::from(vec![Some(1), Some(3000000000), Some(i64::MIN), None])), vec!["BIGINT '1'", "BIGINT '3000000000'", "BIGINT '-9223372036854775808'", "CAST(NULL AS BIGINT)"])]
        #[case::uint8(Arc::new(UInt8Array::from(vec![Some(255), None])), vec!["SMALLINT '255'", "CAST(NULL AS SMALLINT)"])]
        #[case::uint16(Arc::new(UInt16Array::from(vec![Some(65535), None])), vec!["INTEGER '65535'", "CAST(NULL AS INTEGER)"])]
        #[case::uint32(Arc::new(UInt32Array::from(vec![Some(4294967295), None])), vec!["BIGINT '4294967295'", "CAST(NULL AS BIGINT)"])]
        #[case::uint64(
            Arc::new(UInt64Array::from(vec![Some(1), Some(9223372036854775808), Some(u64::MAX), None])),
            vec!["CAST('1' AS DECIMAL(20,0))", "CAST('9223372036854775808' AS DECIMAL(20,0))", "CAST('18446744073709551615' AS DECIMAL(20,0))", "CAST(NULL AS DECIMAL(20,0))"]
        )]
        #[case::float32(
            Arc::new(Float32Array::from(vec![Some(1.5), Some(0.1), Some(1e10), Some(f32::NAN), Some(f32::INFINITY), Some(f32::NEG_INFINITY), None])),
            vec!["REAL '1.5'", "REAL '0.1'", "REAL '10000000000.0'", "REAL 'NaN'", "REAL 'Infinity'", "REAL '-Infinity'", "CAST(NULL AS REAL)"]
        )]
        #[case::float64(
            Arc::new(Float64Array::from(vec![Some(1.5), Some(0.1), Some(1e-7), Some(100.0), Some(f64::NAN), Some(f64::NEG_INFINITY), None])),
            vec!["DOUBLE '1.5'", "DOUBLE '0.1'", "DOUBLE '1e-7'", "DOUBLE '100.0'", "DOUBLE 'NaN'", "DOUBLE '-Infinity'", "CAST(NULL AS DOUBLE)"]
        )]
        #[case::decimal(
            decimal(vec![Some(12345), Some(-1), Some(0), None], 10, 2),
            vec!["CAST('123.45' AS DECIMAL(10,2))", "CAST('-0.01' AS DECIMAL(10,2))", "CAST('0.00' AS DECIMAL(10,2))", "CAST(NULL AS DECIMAL(10,2))"]
        )]
        #[case::decimal_38_digits(
            decimal(vec![Some(12345678901234567890123456789012345678)], 38, 0),
            vec!["CAST('12345678901234567890123456789012345678' AS DECIMAL(38,0))"]
        )]
        #[case::utf8(Arc::new(StringArray::from(vec![Some("it's"), Some(""), None])), vec!["'it''s'", "''", "CAST(NULL AS VARCHAR)"])]
        #[case::large_utf8(Arc::new(LargeStringArray::from(vec![Some("a"), None])), vec!["'a'", "CAST(NULL AS VARCHAR)"])]
        #[case::utf8_view(Arc::new(StringViewArray::from(vec![Some("a"), None])), vec!["'a'", "CAST(NULL AS VARCHAR)"])]
        #[case::null(Arc::new(NullArray::new(2)), vec!["NULL", "NULL"])]
        #[case::dictionary(
            Arc::new(vec![Some("a"), None, Some("a"), Some("b")].into_iter().collect::<DictionaryArray<Int8Type>>()),
            vec!["'a'", "CAST(NULL AS VARCHAR)", "'a'", "'b'"]
        )]
        fn test_renders_each_arrow_type_as_a_trino_literal(
            #[case] array: ArrayRef,
            #[case] expected: Vec<&str>,
        ) {
            let actual = rendered_column(trino(), array);

            assert_that!(actual, ok(eq(&expected)));
        }

        #[rstest]
        #[case::float32(Arc::new(Float32Array::from(vec![Some(1.5)])), vec!["REAL '1.5'"])]
        #[case::decimal(decimal(vec![Some(150)], 3, 2), vec!["CAST('1.50' AS DECIMAL(3,2))"])]
        #[case::int64(Arc::new(Int64Array::from(vec![Some(3000000000), None])), vec!["BIGINT '3000000000'", "CAST(NULL AS BIGINT)"])]
        #[case::dictionary_of_int64(
            Arc::new(DictionaryArray::<Int8Type>::try_new(Int8Array::from(vec![Some(0), None]), Arc::new(Int64Array::from(vec![7]))).unwrap_or_else(|e| panic!("invalid test dictionary: {e}"))),
            vec!["BIGINT '7'", "CAST(NULL AS BIGINT)"]
        )]
        #[case::utf8(Arc::new(StringArray::from(vec![Some("it's")])), vec!["'it''s'"])]
        fn test_renders_the_dialect_specific_literals_on_duckdb(
            #[case] array: ArrayRef,
            #[case] expected: Vec<&str>,
        ) {
            let actual = rendered_column(duckdb(), array);

            assert_that!(actual, ok(eq(&expected)));
        }

        #[rstest]
        #[case::float16(new_null_array(&DataType::Float16, 1), "Float16")]
        #[case::list(
            Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(1)])])),
            "List(Int32)"
        )]
        #[case::decimal256(new_null_array(&DataType::Decimal256(40, 2), 1), "Decimal256(40, 2)")]
        #[case::decimal_with_negative_scale(decimal(vec![Some(12)], 5, -2), "Decimal128(5, -2)")]
        #[case::struct_(new_null_array(&DataType::Struct(vec![Field::new("a", DataType::Int32, true)].into()), 1), "Struct")]
        fn test_refuses_an_unsupported_type_as_not_implemented(
            #[case] array: ArrayRef,
            #[case] type_name: &str,
        ) {
            let actual = rendered_column(trino(), array);

            assert_that!(
                actual,
                err(all![
                    field!(&Error.status, eq(Status::NotImplemented)),
                    field!(
                        Error.message,
                        contains_substring(format!("binding {type_name}"))
                    ),
                    field!(Error.message, ends_with("parameters is not supported")),
                ])
            );
        }

        #[test]
        fn test_accepts_a_literal_of_1024_characters() {
            let actual =
                rendered_column(trino(), Arc::new(StringArray::from(vec!["é".repeat(1022)])));

            assert_that!(actual, ok(len(eq(1))));
        }

        #[test]
        fn test_refuses_a_literal_longer_than_1024_characters() {
            let actual =
                rendered_column(trino(), Arc::new(StringArray::from(vec!["é".repeat(1023)])));

            assert_that!(
                actual,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        ends_with(
                            "parameter 1 renders to 1025 characters; Athena accepts at most 1024"
                        )
                    ),
                ])
            );
        }

        #[test]
        fn test_names_the_position_of_an_over_long_parameter() {
            let actual = render_rows(
                trino(),
                &batch(vec![
                    Arc::new(Int32Array::from(vec![1])),
                    Arc::new(StringArray::from(vec!["x".repeat(2000)])),
                ]),
            );

            assert_that!(
                actual,
                err(field!(
                    Error.message,
                    contains_substring("parameter 2 renders to 2002 characters")
                ))
            );
        }
    }
}
