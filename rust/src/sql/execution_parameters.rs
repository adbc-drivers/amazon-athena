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
use arrow_array::cast::AsArray;
use arrow_array::temporal_conversions::{
    as_datetime, as_time, date32_to_datetime, date64_to_datetime,
};
use arrow_array::types::{
    ArrowPrimitiveType, Date32Type, Date64Type, Decimal128Type, Float32Type, Float64Type, Int8Type,
    Int16Type, Int32Type, Int64Type, Time32MillisecondType, Time32SecondType,
    Time64MicrosecondType, Time64NanosecondType, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use arrow_array::{Array, RecordBatch, new_null_array};
use arrow_schema::{DataType, Schema, TimeUnit};
use chrono::{Datelike, NaiveDateTime, NaiveTime};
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

fn null_literal(sql_dialect: &dyn SqlDialect, array: &dyn Array) -> String {
    let data_type = array.data_type();
    let sql_type = match sql_dialect.sql_type_name(data_type) {
        Some(name) => name,
        None => match data_type {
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
            DataType::Date32 | DataType::Date64 => "DATE".to_string(),
            DataType::Dictionary(_, _) => {
                return null_literal(sql_dialect, array.as_any_dictionary().values().as_ref());
            }
            _ => return NULL.to_string(),
        },
    };
    format!("CAST(NULL AS {sql_type})")
}

pub(crate) fn null_literals(sql_dialect: &dyn SqlDialect, schema: &Schema) -> Vec<String> {
    schema
        .fields()
        .iter()
        .map(|field| null_literal(sql_dialect, new_null_array(field.data_type(), 0).as_ref()))
        .collect()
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
        DataType::Binary => {
            let values = array.as_binary::<i32>();
            Box::new(move |i| Ok(sql_dialect.binary_literal(values.value(i))))
        }
        DataType::LargeBinary => {
            let values = array.as_binary::<i64>();
            Box::new(move |i| Ok(sql_dialect.binary_literal(values.value(i))))
        }
        DataType::BinaryView => {
            let values = array.as_binary_view();
            Box::new(move |i| Ok(sql_dialect.binary_literal(values.value(i))))
        }
        DataType::FixedSizeBinary(_) => {
            let values = array.as_fixed_size_binary();
            Box::new(move |i| Ok(sql_dialect.binary_literal(values.value(i))))
        }
        DataType::Date32 => {
            let values = array.as_primitive::<Date32Type>();
            Box::new(move |i| date(array, date32_to_datetime(values.value(i))))
        }
        DataType::Date64 => {
            let values = array.as_primitive::<Date64Type>();
            Box::new(move |i| date(array, date64_to_datetime(values.value(i))))
        }
        DataType::Time32(TimeUnit::Second) => time::<Time32SecondType>(array, TimeUnit::Second),
        DataType::Time32(TimeUnit::Millisecond) => {
            time::<Time32MillisecondType>(array, TimeUnit::Millisecond)
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            time::<Time64MicrosecondType>(array, TimeUnit::Microsecond)
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            time::<Time64NanosecondType>(array, TimeUnit::Nanosecond)
        }
        DataType::Timestamp(TimeUnit::Second, zone) => {
            timestamp::<TimestampSecondType>(sql_dialect, array, TimeUnit::Second, zone.is_some())
        }
        DataType::Timestamp(TimeUnit::Millisecond, zone) => timestamp::<TimestampMillisecondType>(
            sql_dialect,
            array,
            TimeUnit::Millisecond,
            zone.is_some(),
        ),
        DataType::Timestamp(TimeUnit::Microsecond, zone) => timestamp::<TimestampMicrosecondType>(
            sql_dialect,
            array,
            TimeUnit::Microsecond,
            zone.is_some(),
        ),
        DataType::Timestamp(TimeUnit::Nanosecond, zone) => timestamp::<TimestampNanosecondType>(
            sql_dialect,
            array,
            TimeUnit::Nanosecond,
            zone.is_some(),
        ),
        DataType::Dictionary(_, _) => {
            let dictionary = array.as_any_dictionary();
            if dictionary.values().is_empty() {
                return Ok(vec![null_literal(sql_dialect, array); array.len()]);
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
    let null = null_literal(sql_dialect, array);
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

pub(crate) fn fraction_precision(unit: &TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 3,
        TimeUnit::Microsecond => 6,
        TimeUnit::Nanosecond => 9,
    }
}

fn fraction_format(unit: TimeUnit) -> String {
    match fraction_precision(&unit) {
        0 => String::new(),
        digits => format!("%.{digits}f"),
    }
}

fn out_of_range(array: &dyn Array) -> Error {
    ErrorHelper::invalid_argument()
        .context("render the execution parameters")
        .message(format!(
            "a {} value is out of the range the driver can render",
            array.data_type()
        ))
        .to_adbc()
}

fn within_sql_years(datetime: NaiveDateTime) -> Option<NaiveDateTime> {
    (1..=9999).contains(&datetime.year()).then_some(datetime)
}

fn date(array: &dyn Array, value: Option<NaiveDateTime>) -> Result<String> {
    value
        .and_then(within_sql_years)
        .map(|datetime| format!("DATE '{}'", datetime.format("%Y-%m-%d")))
        .ok_or_else(|| out_of_range(array))
}

fn time<'a, T>(array: &'a dyn Array, unit: TimeUnit) -> Renderer<'a>
where
    T: ArrowPrimitiveType,
    i64: From<T::Native>,
{
    let values = array.as_primitive::<T>();
    let format = format!("TIME '%H:%M:%S{}'", fraction_format(unit));
    Box::new(move |i| {
        as_time::<T>(i64::from(values.value(i)))
            .map(|time: NaiveTime| time.format(&format).to_string())
            .ok_or_else(|| out_of_range(array))
    })
}

fn timestamp<'a, T>(
    sql_dialect: &'a dyn SqlDialect,
    array: &'a dyn Array,
    unit: TimeUnit,
    zoned: bool,
) -> Renderer<'a>
where
    T: ArrowPrimitiveType<Native = i64>,
{
    let values = array.as_primitive::<T>();
    let format = format!("%Y-%m-%d %H:%M:%S{}", fraction_format(unit));
    Box::new(move |i| {
        let text = as_datetime::<T>(values.value(i))
            .and_then(within_sql_years)
            .map(|datetime| datetime.format(&format).to_string())
            .ok_or_else(|| out_of_range(array))?;
        Ok(if zoned {
            sql_dialect.zoned_timestamp_literal(&text)
        } else {
            format!("TIMESTAMP '{text}'")
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{DuckDbDialect, TrinoDialect};
    use adbc_core::error::{Error, Result, Status};
    use arrow_array::types::Int8Type;
    use arrow_array::{
        ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array,
        Decimal128Array, DictionaryArray, FixedSizeBinaryArray, Float32Array, Float64Array,
        Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray, LargeStringArray,
        ListArray, NullArray, StringArray, StringViewArray, Time32MillisecondArray,
        Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
        TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array, new_null_array,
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

    mod null_literals {
        use super::*;

        #[test]
        fn test_renders_a_typed_null_per_field_of_the_bound_schema() {
            let schema = Schema::new(vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Utf8, true),
                Field::new("c", DataType::Binary, true),
                Field::new("d", DataType::Timestamp(TimeUnit::Microsecond, None), true),
                Field::new("e", DataType::UInt64, true),
                Field::new(
                    "f",
                    DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                    true,
                ),
            ]);

            let actual = null_literals(trino(), &schema);

            assert_that!(
                actual,
                eq(&vec![
                    "CAST(NULL AS INTEGER)".to_string(),
                    "CAST(NULL AS VARCHAR)".to_string(),
                    "CAST(NULL AS VARBINARY)".to_string(),
                    "CAST(NULL AS TIMESTAMP(6))".to_string(),
                    "CAST(NULL AS DECIMAL(20,0))".to_string(),
                    "NULL".to_string(),
                ])
            );
        }

        #[test]
        fn test_uses_the_dialect_names_on_duckdb() {
            let schema = Schema::new(vec![
                Field::new("a", DataType::Binary, true),
                Field::new("b", DataType::LargeBinary, true),
                Field::new("c", DataType::BinaryView, true),
                Field::new("d", DataType::FixedSizeBinary(4), true),
                Field::new("e", DataType::Time32(TimeUnit::Millisecond), true),
                Field::new("f", DataType::Time64(TimeUnit::Nanosecond), true),
                Field::new("g", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
                Field::new(
                    "h",
                    DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                    true,
                ),
                Field::new("i", DataType::Int32, true),
            ]);

            let actual = null_literals(duckdb(), &schema);

            assert_that!(
                actual,
                eq(&vec![
                    "CAST(NULL AS BLOB)".to_string(),
                    "CAST(NULL AS BLOB)".to_string(),
                    "CAST(NULL AS BLOB)".to_string(),
                    "CAST(NULL AS BLOB)".to_string(),
                    "CAST(NULL AS TIME)".to_string(),
                    "CAST(NULL AS TIME)".to_string(),
                    "CAST(NULL AS TIMESTAMP)".to_string(),
                    "CAST(NULL AS TIMESTAMPTZ)".to_string(),
                    "CAST(NULL AS INTEGER)".to_string(),
                ])
            );
        }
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
        #[case::binary(Arc::new(BinaryArray::from(vec![Some(&[1u8, 2, 255][..]), Some(&[][..]), None])), vec!["X'0102ff'", "X''", "CAST(NULL AS VARBINARY)"])]
        #[case::large_binary(Arc::new(LargeBinaryArray::from(vec![Some(&[1u8][..]), None])), vec!["X'01'", "CAST(NULL AS VARBINARY)"])]
        #[case::binary_view(Arc::new(BinaryViewArray::from(vec![Some(&[1u8][..]), None])), vec!["X'01'", "CAST(NULL AS VARBINARY)"])]
        #[case::fixed_size_binary(
            Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(vec![Some([1u8, 2]), None].into_iter(), 2).unwrap_or_else(|e| panic!("{e}"))),
            vec!["X'0102'", "CAST(NULL AS VARBINARY)"]
        )]
        #[case::date32(Arc::new(Date32Array::from(vec![Some(19724), Some(-719162), None])), vec!["DATE '2024-01-02'", "DATE '0001-01-01'", "CAST(NULL AS DATE)"])]
        #[case::date64(Arc::new(Date64Array::from(vec![Some(1704153600000), None])), vec!["DATE '2024-01-02'", "CAST(NULL AS DATE)"])]
        #[case::time32_s(Arc::new(Time32SecondArray::from(vec![Some(3723), None])), vec!["TIME '01:02:03'", "CAST(NULL AS TIME(0))"])]
        #[case::time32_ms(Arc::new(Time32MillisecondArray::from(vec![Some(3723123), Some(0), None])), vec!["TIME '01:02:03.123'", "TIME '00:00:00.000'", "CAST(NULL AS TIME(3))"])]
        #[case::time64_us(Arc::new(Time64MicrosecondArray::from(vec![Some(3723123456), None])), vec!["TIME '01:02:03.123456'", "CAST(NULL AS TIME(6))"])]
        #[case::time64_ns(Arc::new(Time64NanosecondArray::from(vec![Some(3723123456789), None])), vec!["TIME '01:02:03.123456789'", "CAST(NULL AS TIME(9))"])]
        #[case::timestamp_s(Arc::new(TimestampSecondArray::from(vec![Some(1704164645), None])), vec!["TIMESTAMP '2024-01-02 03:04:05'", "CAST(NULL AS TIMESTAMP(0))"])]
        #[case::timestamp_ms(Arc::new(TimestampMillisecondArray::from(vec![Some(1704164645123), Some(-62135596800000), None])), vec!["TIMESTAMP '2024-01-02 03:04:05.123'", "TIMESTAMP '0001-01-01 00:00:00.000'", "CAST(NULL AS TIMESTAMP(3))"])]
        #[case::timestamp_us(Arc::new(TimestampMicrosecondArray::from(vec![Some(1704164645123456), None])), vec!["TIMESTAMP '2024-01-02 03:04:05.123456'", "CAST(NULL AS TIMESTAMP(6))"])]
        #[case::timestamp_ns(Arc::new(TimestampNanosecondArray::from(vec![Some(1704164645123456789), None])), vec!["TIMESTAMP '2024-01-02 03:04:05.123456789'", "CAST(NULL AS TIMESTAMP(9))"])]
        #[case::timestamp_ms_utc(
            Arc::new(TimestampMillisecondArray::from(vec![Some(1704164645123), None]).with_timezone("UTC")),
            vec!["TIMESTAMP '2024-01-02 03:04:05.123 UTC'", "CAST(NULL AS TIMESTAMP(3) WITH TIME ZONE)"]
        )]
        #[case::timestamp_us_tokyo_is_rendered_as_its_utc_instant(
            Arc::new(TimestampMicrosecondArray::from(vec![Some(1704164645123456)]).with_timezone("Asia/Tokyo")),
            vec!["TIMESTAMP '2024-01-02 03:04:05.123456 UTC'"]
        )]
        #[case::null(Arc::new(NullArray::new(2)), vec!["NULL", "NULL"])]
        fn test_renders_each_arrow_type_as_a_trino_literal(
            #[case] array: ArrayRef,
            #[case] expected: Vec<&str>,
        ) {
            let actual = rendered_column(trino(), array);

            assert_that!(actual, ok(eq(&expected)));
        }

        #[test]
        fn test_renders_a_dictionary_through_its_values() {
            let dictionary = vec![Some("a"), None, Some("a"), Some("b")]
                .into_iter()
                .collect::<DictionaryArray<Int8Type>>();

            let actual = rendered_column(trino(), Arc::new(dictionary));

            assert_that!(
                actual,
                ok(eq(&vec!["'a'", "CAST(NULL AS VARCHAR)", "'a'", "'b'"]))
            );
        }

        #[rstest]
        #[case::binary(Arc::new(BinaryArray::from(vec![Some(&[1u8, 2, 255][..]), None])), vec!["BLOB '\\x01\\x02\\xff'", "CAST(NULL AS BLOB)"])]
        #[case::timestamp_ms_utc(
            Arc::new(TimestampMillisecondArray::from(vec![Some(1704164645123), None]).with_timezone("UTC")),
            vec!["TIMESTAMPTZ '2024-01-02 03:04:05.123+00'", "CAST(NULL AS TIMESTAMPTZ)"]
        )]
        fn test_renders_the_dialect_specific_literals_on_duckdb(
            #[case] array: ArrayRef,
            #[case] expected: Vec<&str>,
        ) {
            let actual = rendered_column(duckdb(), array);

            assert_that!(actual, ok(eq(&expected)));
        }

        #[rstest]
        #[case::decimal(decimal(vec![Some(150)], 3, 2), vec!["CAST('1.50' AS DECIMAL(3,2))"])]
        #[case::int64(Arc::new(Int64Array::from(vec![Some(3000000000), None])), vec!["BIGINT '3000000000'", "CAST(NULL AS BIGINT)"])]
        #[case::dictionary_of_int64(
            Arc::new(DictionaryArray::<Int8Type>::try_new(Int8Array::from(vec![Some(0), None]), Arc::new(Int64Array::from(vec![7]))).unwrap_or_else(|e| panic!("invalid test dictionary: {e}"))),
            vec!["BIGINT '7'", "CAST(NULL AS BIGINT)"]
        )]
        #[case::utf8(Arc::new(StringArray::from(vec![Some("it's")])), vec!["'it''s'"])]
        fn test_renders_the_same_literals_on_duckdb_for_types_the_dialect_does_not_override(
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
        #[case::duration(new_null_array(&DataType::Duration(TimeUnit::Millisecond), 1), "Duration(ms)")]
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
                        contains_substring("parameter 1 renders to 1025 characters")
                    ),
                ])
            );
        }

        #[rstest]
        #[case::date_year_10000(Arc::new(Date32Array::from(vec![Some(2932897)])) as ArrayRef, "Date32")]
        #[case::date_year_0(Arc::new(Date32Array::from(vec![Some(-719163)])), "Date32")]
        #[case::timestamp_year_10000(Arc::new(TimestampSecondArray::from(vec![Some(253402300800)])), "Timestamp(s)")]
        #[case::timestamp_before_year_1(Arc::new(TimestampSecondArray::from(vec![Some(-62135596801)])), "Timestamp(s)")]
        fn test_refuses_a_date_outside_the_sql_year_range(
            #[case] array: ArrayRef,
            #[case] type_name: &str,
        ) {
            let actual = rendered_column(trino(), array);

            assert_that!(
                actual,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        contains_substring(format!(
                            "a {type_name} value is out of the range the driver can render"
                        ))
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
