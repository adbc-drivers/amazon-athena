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

use super::{
    CellDecoding, ResultDecoding, StorageDecodings, clock_time, date_decoder, scalar_decoder,
    temporal_error, time_decoder, timestamp_decoder,
};
use crate::batch_reader::{BinaryAppender, DecimalAppender};
use crate::error::ErrorHelper;
use adbc_core::error::Result;
use arrow_array::types::{UInt8Type, UInt16Type, UInt32Type, UInt64Type};
use arrow_schema::{DataType, TimeUnit};
use aws_sdk_athena::types::ColumnInfo;
use chrono::{NaiveDate, NaiveDateTime};
use driverbase::error::ErrorHelper as _;

pub(in crate::engine) static DUCKDB_DECODING: StorageDecodings = StorageDecodings {
    managed_results: &DuckDbDecoding,
    customer_bucket: &DuckDbDecoding,
};

pub(super) struct DuckDbDecoding;

impl ResultDecoding for DuckDbDecoding {
    fn base_type_name(&self, column: &ColumnInfo) -> String {
        duckdb_base_type_name(column.r#type())
    }

    fn engine_column_decoding(
        &self,
        base_type_name: &str,
        _column: &ColumnInfo,
    ) -> Option<CellDecoding> {
        Some(match base_type_name {
            "utinyint" => scalar_decoder::<UInt8Type>(),
            "usmallint" => scalar_decoder::<UInt16Type>(),
            "uinteger" => scalar_decoder::<UInt32Type>(),
            "ubigint" => scalar_decoder::<UInt64Type>(),
            "hugeint" => (
                DataType::Decimal128(38, 0),
                Box::new(DecimalAppender::new(38, 0)),
            ),
            "date" => date_decoder(duckdb_date),
            "time" => time_decoder(TimeUnit::Microsecond, clock_time),
            "time_ns" => time_decoder(TimeUnit::Nanosecond, clock_time),
            "timestamp" => timestamp_decoder(TimeUnit::Microsecond, None, duckdb_timestamp),
            "timestamp with time zone" => {
                timestamp_decoder(TimeUnit::Microsecond, Some("UTC"), duckdb_timestamp)
            }
            "timestamp_s" => timestamp_decoder(TimeUnit::Second, None, duckdb_timestamp),
            "timestamp_ms" => timestamp_decoder(TimeUnit::Millisecond, None, duckdb_timestamp),
            "timestamp_ns" => timestamp_decoder(TimeUnit::Nanosecond, None, duckdb_timestamp),
            "blob" => (
                DataType::Binary,
                Box::new(BinaryAppender::new(duckdb_blob_bytes)),
            ),
            _ => return None,
        })
    }
}

fn duckdb_base_type_name(type_name: &str) -> String {
    let lower = type_name.to_ascii_lowercase();
    if lower.ends_with(']') {
        return lower;
    }
    lower
        .split_once('(')
        .map_or(lower.as_str(), |(base, _)| base)
        .to_string()
}

fn duckdb_blob_bytes(text: &str) -> Result<Vec<u8>> {
    let malformed = |message: &str| {
        ErrorHelper::invalid_data()
            .context("parse blob value")
            .message(format!("{message} in {text:?}"))
            .to_adbc()
    };
    let mut bytes = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let Some((&first, tail)) = rest.split_first() {
        rest = tail;
        if first == b'\\' {
            let (escape, tail) = rest
                .split_at_checked(3)
                .filter(|(escape, _)| escape[0] == b'x')
                .ok_or_else(|| malformed("a backslash does not start a \\xHH escape"))?;
            let byte = std::str::from_utf8(&escape[1..])
                .ok()
                .filter(|digits| digits.bytes().all(|b| b.is_ascii_hexdigit()))
                .and_then(|digits| u8::from_str_radix(digits, 16).ok())
                .ok_or_else(|| malformed("a \\xHH escape has non-hex digits"))?;
            bytes.push(byte);
            rest = tail;
        } else if (0x20..=0x7e).contains(&first) {
            bytes.push(first);
        } else {
            return Err(malformed(
                "a byte is neither a printable character nor a \\xHH escape",
            ));
        }
    }
    Ok(bytes)
}

fn duckdb_date(text: &str) -> Result<NaiveDate> {
    NaiveDate::parse_from_str(text, "%Y-%m-%d")
        .map_err(|e| temporal_error("parse date value", text, e))
}

fn duckdb_timestamp(text: &str) -> Result<NaiveDateTime> {
    NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f")
        .or_else(|_| {
            chrono::DateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f%#z")
                .map(|dt| dt.naive_utc())
        })
        .map_err(|e| temporal_error("parse timestamp value", text, e))
}

#[cfg(test)]
mod tests {
    use super::super::test_support::{
        array, cell_bytes, decimal_array, decoded_array, decoded_column, native_value,
        value_and_timezone,
    };
    use super::*;
    use crate::batch_reader::test_support::column;
    use crate::results::ResultStorage;
    use adbc_core::error::{Error, Status};
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Date32Type, Decimal128Type, Int32Type, TimestampMicrosecondType};
    use arrow_array::{
        Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Float32Array, Float64Array,
        Int8Array, Int16Array, Int32Array, Int64Array, StringArray, Time64MicrosecondArray,
        Time64NanosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
        TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array,
        UInt64Array,
    };
    use aws_sdk_athena::types::Datum;
    use googletest::prelude::*;
    use rstest::rstest;

    fn bucket_column(type_name: &str, text: &str) -> adbc_core::error::Result<ArrayRef> {
        decoded_column(
            DUCKDB_DECODING.for_storage(ResultStorage::CustomerBucket),
            type_name,
            text,
        )
    }

    fn managed_column(type_name: &str, text: &str) -> adbc_core::error::Result<ArrayRef> {
        decoded_column(
            DUCKDB_DECODING.for_storage(ResultStorage::ManagedResults),
            type_name,
            text,
        )
    }

    #[rstest]
    #[case("BOOLEAN", "true", array(BooleanArray::from(vec![true])))]
    #[case("TINYINT", "-128", array(Int8Array::from(vec![-128])))]
    #[case("SMALLINT", "-32768", array(Int16Array::from(vec![-32768])))]
    #[case("INTEGER", "-2147483648", array(Int32Array::from(vec![i32::MIN])))]
    #[case("BIGINT", "-9223372036854775808", array(Int64Array::from(vec![i64::MIN])))]
    #[case("UTINYINT", "255", array(UInt8Array::from(vec![255])))]
    #[case("USMALLINT", "65535", array(UInt16Array::from(vec![65535])))]
    #[case("UINTEGER", "4294967295", array(UInt32Array::from(vec![u32::MAX])))]
    #[case("UBIGINT", "18446744073709551615", array(UInt64Array::from(vec![u64::MAX])))]
    #[case("HUGEINT", "-1", decimal_array(-1, 38, 0))]
    #[case("FLOAT", "1.5", array(Float32Array::from(vec![1.5])))]
    #[case("DOUBLE", "-2.5e-300", array(Float64Array::from(vec![-2.5e-300])))]
    #[case("VARCHAR", "x", array(StringArray::from(vec!["x"])))]
    #[case("BLOB", r"\x01", array(BinaryArray::from(vec![&[1u8][..]])))]
    #[case("DATE", "2024-01-02", array(Date32Array::from(vec![19724])))]
    #[case("TIME", "01:02:03.123456", array(Time64MicrosecondArray::from(vec![3723123456])))]
    #[case(
        "TIME_NS",
        "01:02:03.123456789",
        array(Time64NanosecondArray::from(vec![3723123456789]))
    )]
    #[case(
        "TIMESTAMP",
        "2024-01-02 03:04:05.123456",
        array(TimestampMicrosecondArray::from(vec![1704164645123456]))
    )]
    #[case(
        "TIMESTAMP WITH TIME ZONE",
        "2024-01-02 03:04:05.123456+00",
        array(TimestampMicrosecondArray::from(vec![1704164645123456]).with_timezone("UTC"))
    )]
    #[case(
        "TIMESTAMP_S",
        "2024-01-02 03:04:05",
        array(TimestampSecondArray::from(vec![1704164645]))
    )]
    #[case(
        "TIMESTAMP_MS",
        "2024-01-02 03:04:05.123",
        array(TimestampMillisecondArray::from(vec![1704164645123]))
    )]
    #[case(
        "TIMESTAMP_NS",
        "2024-01-02 03:04:05.123456789",
        array(TimestampNanosecondArray::from(vec![1704164645123456789]))
    )]
    fn test_decodes_each_duckdb_type_to_its_arrow_value(
        #[case] type_name: &str,
        #[case] text: &str,
        #[case] expected: ArrayRef,
    ) {
        assert_that!(bucket_column(type_name, text), ok(eq(&expected)));
    }

    #[rstest]
    #[case::managed_results(ResultStorage::ManagedResults)]
    #[case::customer_bucket(ResultStorage::CustomerBucket)]
    fn test_decodes_a_blob_from_duckdb_escapes_under_either_storage(
        #[case] storage: ResultStorage,
    ) {
        let decoded = decoded_column(
            DUCKDB_DECODING.for_storage(storage),
            "BLOB",
            r"\x01\x02\xFF q\x5C\x27\x22",
        );

        assert_that!(
            cell_bytes(decoded),
            ok(eq(&vec![1, 2, 255, b' ', b'q', b'\\', b'\'', b'"']))
        );
    }

    #[test]
    fn test_keeps_printable_blob_text_that_looks_like_hex_pairs_literal() {
        assert_that!(
            cell_bytes(managed_column("BLOB", "41 42")),
            ok(eq(&b"41 42".to_vec()))
        );
    }

    #[rstest]
    #[case::lone_backslash(r"\")]
    #[case::other_escape(r"\n")]
    #[case::short_escape(r"\x1")]
    #[case::non_hex_escape(r"\xZZ")]
    #[case::signed_escape(r"\x+f")]
    #[case::control_byte("a\tb")]
    #[case::non_ascii("\u{e9}")]
    fn test_rejects_blob_text_that_is_not_printable_or_an_xhh_escape(#[case] text: &str) {
        let decoded = bucket_column("BLOB", text);

        assert_that!(decoded, err(field!(&Error.status, eq(Status::InvalidData))));
    }

    #[rstest]
    #[case::max("170141183460469231731687303715884105727", i128::MAX)]
    #[case::min("-170141183460469231731687303715884105728", i128::MIN)]
    fn test_decodes_a_hugeint_across_the_i128_range(#[case] text: &str, #[case] value: i128) {
        assert_that!(
            native_value::<Decimal128Type>(bucket_column("HUGEINT", text)),
            ok(eq(&value))
        );
    }

    #[test]
    fn test_rejects_a_negative_unsigned_integer() {
        let decoded = bucket_column("UTINYINT", "-1");

        assert_that!(decoded, err(field!(&Error.status, eq(Status::Internal))));
    }

    #[rstest]
    #[case::before_the_epoch("1969-12-31 23:59:59.999999", -1)]
    fn test_decodes_a_timestamp_to_microseconds(#[case] text: &str, #[case] micros: i64) {
        assert_that!(
            native_value::<TimestampMicrosecondType>(bucket_column("TIMESTAMP", text)),
            ok(eq(&micros))
        );
    }

    #[rstest]
    #[case::utc("2024-01-02 03:04:05.123456+00", 1704164645123456)]
    #[case::positive_offset("2024-01-02 03:04:05+02", 1704157445000000)]
    #[case::offset_with_minutes("2024-01-02 03:04:05+05:30", 1704144845000000)]
    fn test_decodes_a_zoned_timestamp_to_utc_microseconds(#[case] text: &str, #[case] micros: i64) {
        let decoded = bucket_column("TIMESTAMP WITH TIME ZONE", text);

        assert_that!(
            value_and_timezone::<TimestampMicrosecondType>(decoded),
            ok(eq(&(micros, Some("UTC".to_string()))))
        );
    }
    #[test]
    fn test_rejects_a_nanosecond_timestamp_outside_the_arrow_range() {
        let decoded = bucket_column("TIMESTAMP_NS", "3000-01-01 00:00:00");

        assert_that!(decoded, err(field!(&Error.status, eq(Status::InvalidData))));
    }

    #[rstest]
    #[case::list("INTEGER[]", "[1, NULL, 3]")]
    #[case::decimal_list("DECIMAL(18,3)[]", "[1.500, NULL]")]
    #[case::struct_text("STRUCT(a INTEGER, b VARCHAR)", "{'a': 1, 'b': x}")]
    #[case::map("MAP(VARCHAR, INTEGER)", "{k1=1}")]
    #[case::tuple("TUPLE(INTEGER, VARCHAR)", "(1, a)")]
    #[case::interval("INTERVAL", "1 day 02:00:00")]
    #[case::zoned_time("TIME WITH TIME ZONE", "01:02:03.123+00")]
    #[case::json("JSON", r#"{"j":[1,null]}"#)]
    #[case::zoned_timestamp_list("TIMESTAMP WITH TIME ZONE[]", "[2024-01-02 03:04:05+00]")]
    #[case::zoned_timestamp_struct(
        "STRUCT(t TIMESTAMP WITH TIME ZONE)",
        "{'t': 2024-01-02 03:04:05+00}"
    )]
    #[case::uuid("UUID", "550e8400-e29b-41d4-a716-446655440000")]
    #[case::enum_value("ENUM", "happy")]
    #[case::uhugeint("UHUGEINT", "340282366920938463463374607431768211455")]
    #[case::decimal_array("DECIMAL(18,3)[2]", "[1.500, 2.000]")]
    #[case::blob_list("BLOB[]", r"[\x01]")]
    #[case::decimal_struct("STRUCT(d DECIMAL(18,3))", "{'d': 1.500}")]
    #[case::union("UNION(num INTEGER)", "1")]
    fn test_passes_text_of_types_without_an_arrow_mapping_through_as_utf8(
        #[case] type_name: &str,
        #[case] text: &str,
    ) {
        let decoded = bucket_column(type_name, text);

        assert_that!(
            decoded.map(|a| a.as_string::<i32>().value(0).to_string()),
            ok(eq(text))
        );
    }

    #[rstest]
    #[case::positive("DECIMAL(3,3)", 3, 3, ".123", 123)]
    #[case::negative("DECIMAL(2,2)", 2, 2, "-.5", -50)]
    fn test_decodes_a_decimal_written_without_a_leading_zero(
        #[case] type_name: &str,
        #[case] precision: i32,
        #[case] scale: i32,
        #[case] text: &str,
        #[case] value: i128,
    ) {
        let decoded = decoded_array(
            DUCKDB_DECODING.for_storage(ResultStorage::CustomerBucket),
            &column(type_name, precision, scale),
            text,
        );

        assert_that!(native_value::<Decimal128Type>(decoded), ok(eq(&value)));
    }

    #[rstest]
    #[case::year_one("0001-01-01", -719162)]
    fn test_decodes_a_date_to_days_since_the_epoch(#[case] text: &str, #[case] days: i32) {
        assert_that!(
            native_value::<Date32Type>(bucket_column("DATE", text)),
            ok(eq(&days))
        );
    }

    #[rstest]
    #[case::date_word("DATE", "tomorrow")]
    #[case::date_month_13("DATE", "2024-13-01")]
    #[case::time_leap_second("TIME", "23:59:60")]
    #[case::time_25("TIME", "25:00:00")]
    fn test_rejects_temporal_text_outside_the_duckdb_forms_as_invalid_data(
        #[case] type_name: &str,
        #[case] text: &str,
    ) {
        let decoded = bucket_column(type_name, text);

        assert_that!(decoded, err(field!(&Error.status, eq(Status::InvalidData))));
    }

    #[test]
    fn test_appends_a_null_cell_as_a_null_value() {
        let mut decoder = DUCKDB_DECODING
            .for_storage(ResultStorage::CustomerBucket)
            .column_decoder(&column("INTEGER", 10, 0));

        let appended = decoder
            .cells
            .append(&Datum::builder().build())
            .and_then(|_| decoder.cells.finish());

        assert_that!(
            appended.map(|a| a.as_primitive::<Int32Type>().is_null(0)),
            ok(eq(&true))
        );
    }
}
