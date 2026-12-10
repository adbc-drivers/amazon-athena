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
    CellDecoding, ResultDecoding, StorageDecodings, Temporal, date_decoder, hive_alias,
    interval_decoder, interval_error, parsed_scalar, scalar_decoder, signed, strip_sign,
    temporal_error, time_decoder, time_nanos, time_of_day, timestamp_decoder, zoned_time,
};
use crate::batch_reader::{BinaryAppender, DecimalAppender, PrimitiveAppender};
use crate::column_types::ColumnType;
use crate::error::ErrorHelper;
use crate::results::wkb_from_wkt::wkb_from_wkt;
use adbc_core::error::Result;
use arrow_array::ArrowPrimitiveType;
use arrow_array::types::{
    Decimal256Type, IntervalMonthDayNano, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_schema::{DataType, TimeUnit};
use chrono::{NaiveDate, NaiveDateTime, TimeDelta};
use driverbase::error::ErrorHelper as _;

pub(in crate::engine) static DUCKDB_DECODING: StorageDecodings = StorageDecodings {
    managed_results: &DuckDbDecoding {
        geometry_bytes: duckdb_wkb_bytes,
    },
    customer_bucket: &DuckDbDecoding {
        geometry_bytes: wkb_from_wkt,
    },
};

pub(super) struct DuckDbDecoding {
    geometry_bytes: fn(&str) -> Result<Vec<u8>>,
}

impl ResultDecoding for DuckDbDecoding {
    fn result_type_name(&self, glue_base: &str) -> String {
        match glue_base {
            "binary" | "varbinary" => "blob".to_string(),
            other => hive_alias(other).to_string(),
        }
    }

    fn engine_column_decoding(&self, column: &ColumnType) -> Option<CellDecoding> {
        Some(match column.name.base.as_str() {
            "utinyint" => scalar_decoder::<UInt8Type>(),
            "usmallint" => scalar_decoder::<UInt16Type>(),
            "uinteger" => scalar_decoder::<UInt32Type>(),
            "ubigint" => scalar_decoder::<UInt64Type>(),
            "hugeint" => (
                DataType::Decimal128(38, 0),
                Box::new(DecimalAppender::new(38, 0)),
            ),
            "uhugeint" => (
                DataType::Decimal256(39, 0),
                Box::new(PrimitiveAppender::<Decimal256Type>::new(
                    DataType::Decimal256(39, 0),
                    uhugeint,
                )),
            ),
            "date" => date_decoder(duckdb_date),
            "time" => time_decoder(TimeUnit::Microsecond, duckdb_time),
            "time_ns" => time_decoder(TimeUnit::Nanosecond, duckdb_time),
            "time with time zone" => {
                time_decoder(TimeUnit::Microsecond, |text| zoned_time(text, duckdb_time))
            }
            "interval" => interval_decoder(duckdb_interval),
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
            "geometry" => (
                DataType::Binary,
                Box::new(BinaryAppender::new(self.geometry_bytes)),
            ),
            _ => return None,
        })
    }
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

fn duckdb_wkb_bytes(text: &str) -> Result<Vec<u8>> {
    let bytes = duckdb_blob_bytes(text)?;
    match bytes.first() {
        Some(0 | 1) => Ok(bytes),
        _ => Err(ErrorHelper::invalid_data()
            .context("parse geometry value")
            .message(format!(
                "managed results text {text:?} does not start with a WKB byte order marker"
            ))
            .to_adbc()),
    }
}

fn duckdb_date(text: &str) -> Result<Temporal<NaiveDate>> {
    match text {
        "infinity" => Ok(Temporal::Infinity),
        "-infinity" => Ok(Temporal::NegativeInfinity),
        _ => NaiveDate::parse_from_str(&duckdb_signed_year(text), "%Y-%m-%d")
            .map(Temporal::Finite)
            .map_err(|e| temporal_error("parse date value", text, e)),
    }
}

fn duckdb_timestamp(text: &str) -> Result<Temporal<NaiveDateTime>> {
    match text {
        "infinity" => Ok(Temporal::Infinity),
        "-infinity" => Ok(Temporal::NegativeInfinity),
        _ => {
            let civil = duckdb_signed_year(text);
            NaiveDateTime::parse_from_str(&civil, "%Y-%m-%d %H:%M:%S%.f")
                .or_else(|_| {
                    chrono::DateTime::parse_from_str(&civil, "%Y-%m-%d %H:%M:%S%.f%#z")
                        .map(|dt| dt.naive_utc())
                })
                .map(Temporal::Finite)
                .map_err(|e| temporal_error("parse timestamp value", text, e))
        }
    }
}

fn duckdb_time(text: &str) -> Result<TimeDelta> {
    if text == "24:00:00" {
        Ok(TimeDelta::days(1))
    } else {
        time_of_day(text)
    }
}

fn duckdb_interval(text: &str) -> Result<IntervalMonthDayNano> {
    let (mut months, mut days, mut nanos) = (0i32, 0i32, 0i64);
    let mut words = text.split(' ');
    let mut last_rank = 0;
    while let Some(word) = words.next() {
        let (negative, magnitude) = strip_sign(word);
        let rank = if magnitude.contains(':') {
            nanos = signed(negative, time_nanos(text, magnitude)?);
            4
        } else {
            let count = word.parse::<i32>().map_err(|e| interval_error(text, e))?;
            let unit = words
                .next()
                .ok_or_else(|| interval_error(text, "a count without a unit"))?;
            let (rank, total, scale) = match unit.strip_suffix('s').unwrap_or(unit) {
                "year" => (1, &mut months, 12),
                "month" => (2, &mut months, 1),
                "day" => (3, &mut days, 1),
                _ => return Err(interval_error(text, format!("unknown unit {unit:?}"))),
            };
            *total = count
                .checked_mul(scale)
                .and_then(|count| total.checked_add(count))
                .ok_or_else(|| interval_error(text, "overflows the month or day range"))?;
            rank
        };
        if rank <= last_rank {
            return Err(interval_error(text, "parts repeated or out of order"));
        }
        last_rank = rank;
    }
    Ok(IntervalMonthDayNano::new(months, days, nanos))
}

fn uhugeint(text: &str) -> Result<<Decimal256Type as ArrowPrimitiveType>::Native> {
    parsed_scalar::<u128>(text)
        .map(|digits| <Decimal256Type as ArrowPrimitiveType>::Native::from_parts(digits, 0))
}

fn duckdb_signed_year(text: &str) -> String {
    let Some((year, rest)) = text.split_once('-') else {
        return text.to_string();
    };
    let Ok(year) = year.parse::<u32>() else {
        return text.to_string();
    };
    let (rest, bc) = match rest.split_once(" (BC)") {
        Some((month_day, tail))
            if month_day.len() == 5 && (tail.is_empty() || tail.starts_with(' ')) =>
        {
            (format!("{month_day}{tail}"), true)
        }
        Some(_) => return text.to_string(),
        None => (rest.to_string(), false),
    };
    if !bc && year <= 9999 {
        return text.to_string();
    }
    let signed = if bc { 1 - year as i64 } else { year as i64 };
    format!("{signed:+05}-{rest}")
}

#[cfg(test)]
mod tests {
    use super::super::test_support::{
        array, bytes_from_hex, cell_bytes, decimal_array, decoded_array, decoded_column,
        native_value, value_and_timezone, value_in_column_unit,
    };
    use super::*;
    use crate::batch_reader::test_support::column;
    use crate::results::ResultStorage;
    use adbc_core::error::{Error, Status};
    use arrow_array::cast::AsArray;
    use arrow_array::types::{
        Date32Type, Decimal128Type, Decimal256Type, IntervalMonthDayNano, IntervalMonthDayNanoType,
        Time64MicrosecondType, TimestampMicrosecondType,
    };
    use arrow_array::{
        Array, ArrayRef, ArrowPrimitiveType, BinaryArray, BooleanArray, Date32Array,
        Decimal256Array, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
        IntervalMonthDayNanoArray, StringArray, Time64MicrosecondArray, Time64NanosecondArray,
        TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
    };
    use aws_sdk_athena::types::Datum;
    use googletest::prelude::*;
    use rstest::rstest;

    fn decimal256_native(value: u128) -> <Decimal256Type as ArrowPrimitiveType>::Native {
        <Decimal256Type as ArrowPrimitiveType>::Native::from_parts(value, 0)
    }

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
    #[case(
        "UHUGEINT",
        "340282366920938463463374607431768211455",
        array(
            Decimal256Array::from(vec![decimal256_native(u128::MAX)])
                .with_precision_and_scale(39, 0)
                .expect("uhugeint fixture")
        )
    )]
    #[case("FLOAT", "1.5", array(Float32Array::from(vec![1.5])))]
    #[case("DOUBLE", "-2.5e-300", array(Float64Array::from(vec![-2.5e-300])))]
    #[case("VARCHAR", "x", array(StringArray::from(vec!["x"])))]
    #[case("BLOB", r"\x01", array(BinaryArray::from(vec![&[1u8][..]])))]
    #[case(
        "GEOMETRY",
        "POINT (1 2)",
        array(BinaryArray::from(vec![
            bytes_from_hex("01 01000000 000000000000f03f 0000000000000040").as_slice(),
        ]))
    )]
    #[case("DATE", "2024-01-02", array(Date32Array::from(vec![19724])))]
    #[case("TIME", "01:02:03.123456", array(Time64MicrosecondArray::from(vec![3723123456])))]
    #[case("TIME", "01:02:03", array(Time64MicrosecondArray::from(vec![3723000000])))]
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
    #[case(
        "TIME WITH TIME ZONE",
        "01:02:03.123+05:30",
        array(Time64MicrosecondArray::from(vec![3723123000]))
    )]
    #[case(
        "INTERVAL",
        "1 day 02:00:00",
        array(IntervalMonthDayNanoArray::from(vec![IntervalMonthDayNano::new(
            0,
            1,
            7_200_000_000_000
        )]))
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
    #[case::point("POINT (1 2)", "01 01000000 000000000000f03f 0000000000000040")]
    #[case::linestring(
        "LINESTRING (0 0, 1.5 -2.25)",
        "01 02000000 02000000 0000000000000000 0000000000000000 000000000000f83f 00000000000002c0"
    )]
    #[case::polygon(
        "POLYGON ((0 0, 1 0, 1 1, 0 0))",
        "01 03000000 01000000 04000000 0000000000000000 0000000000000000 000000000000f03f 0000000000000000 000000000000f03f 000000000000f03f 0000000000000000 0000000000000000"
    )]
    #[case::multipoint(
        "MULTIPOINT (1 2, 3 4)",
        "01 04000000 02000000 01 01000000 000000000000f03f 0000000000000040 01 01000000 0000000000000840 0000000000001040"
    )]
    #[case::multilinestring(
        "MULTILINESTRING ((0 0, 1 1), (2 2, 3 3))",
        "01 05000000 02000000 01 02000000 02000000 0000000000000000 0000000000000000 000000000000f03f 000000000000f03f 01 02000000 02000000 0000000000000040 0000000000000040 0000000000000840 0000000000000840"
    )]
    #[case::multipolygon(
        "MULTIPOLYGON (((0 0, 1 0, 0 1, 0 0)))",
        "01 06000000 01000000 01 03000000 01000000 04000000 0000000000000000 0000000000000000 000000000000f03f 0000000000000000 0000000000000000 000000000000f03f 0000000000000000 0000000000000000"
    )]
    #[case::geometrycollection(
        "GEOMETRYCOLLECTION (POINT (1 2))",
        "01 07000000 01000000 01 01000000 000000000000f03f 0000000000000040"
    )]
    #[case::scientific_notation(
        "POINT (1e2 -2.5e-1)",
        "01 01000000 0000000000005940 000000000000d0bf"
    )]
    #[case::positive_exponent(
        "POINT (1e+300 -1e-300)",
        "01 01000000 9c7500883ce4377e 59f3f8c21f6ea581"
    )]
    #[case::non_finite_coordinates(
        "POINT (inf -inf)",
        "01 01000000 000000000000f07f 000000000000f0ff"
    )]
    #[case::negative_nan_coordinate(
        "POINT (-nan 1)",
        "01 01000000 000000000000f8ff 000000000000f03f"
    )]
    fn test_decodes_a_customer_bucket_geometry_from_well_known_text(
        #[case] wkt: &str,
        #[case] wkb: &str,
    ) {
        assert_that!(
            cell_bytes(bucket_column("GEOMETRY", wkt)),
            ok(eq(&bytes_from_hex(wkb)))
        );
    }

    #[rstest]
    #[case::multipoint(
        "MULTIPOINT (EMPTY, 1 2)",
        "01 04000000 02000000 01 01000000 000000000000f87f 000000000000f87f 01 01000000 000000000000f03f 0000000000000040"
    )]
    #[case::multilinestring_first(
        "MULTILINESTRING (EMPTY, (0 0, 1 1))",
        "01 05000000 02000000 01 02000000 00000000 01 02000000 02000000 0000000000000000 0000000000000000 000000000000f03f 000000000000f03f"
    )]
    #[case::multilinestring_last(
        "MULTILINESTRING ((0 0, 1 1), EMPTY)",
        "01 05000000 02000000 01 02000000 02000000 0000000000000000 0000000000000000 000000000000f03f 000000000000f03f 01 02000000 00000000"
    )]
    #[case::multipolygon(
        "MULTIPOLYGON (((0 0, 1 0, 0 1, 0 0)), EMPTY)",
        "01 06000000 02000000 01 03000000 01000000 04000000 0000000000000000 0000000000000000 000000000000f03f 0000000000000000 0000000000000000 000000000000f03f 0000000000000000 0000000000000000 01 03000000 00000000"
    )]
    fn test_decodes_an_empty_member_of_a_multi_geometry_as_an_empty_shape(
        #[case] wkt: &str,
        #[case] wkb: &str,
    ) {
        assert_that!(
            cell_bytes(bucket_column("GEOMETRY", wkt)),
            ok(eq(&bytes_from_hex(wkb)))
        );
    }

    #[rstest]
    #[case::z("POINT Z (1 2 3)", "01 e9030000")]
    #[case::m("POINT M (1 2 3)", "01 d1070000")]
    #[case::zm("POINT ZM (1 2 3 4)", "01 b90b0000")]
    #[case::inherited_by_a_collection_member("GEOMETRYCOLLECTION Z (POINT (1 2 3))", "01 ef030000")]
    #[case::repeated_by_a_collection_member(
        "GEOMETRYCOLLECTION Z (POINT Z (1 2 3))",
        "01 ef030000"
    )]
    fn test_adds_the_geometry_dimension_to_the_shape_code(#[case] wkt: &str, #[case] header: &str) {
        let decoded = cell_bytes(bucket_column("GEOMETRY", wkt));

        assert_that!(
            decoded.map(|wkb| wkb[..5].to_vec()),
            ok(eq(&bytes_from_hex(header)))
        );
    }

    #[rstest]
    #[case::empty("POINT EMPTY")]
    #[case::nan_coordinates("POINT (nan nan)")]
    fn test_writes_nan_coordinates_for_an_empty_or_nan_point(#[case] wkt: &str) {
        assert_that!(
            cell_bytes(bucket_column("GEOMETRY", wkt)),
            ok(eq(&bytes_from_hex(
                "01 01000000 000000000000f87f 000000000000f87f"
            )))
        );
    }

    #[rstest]
    #[case::linestring("LINESTRING EMPTY", "01 02000000 00000000")]
    #[case::geometrycollection("GEOMETRYCOLLECTION EMPTY", "01 07000000 00000000")]
    fn test_writes_an_empty_geometry_with_a_zero_count(#[case] wkt: &str, #[case] wkb: &str) {
        assert_that!(
            cell_bytes(bucket_column("GEOMETRY", wkt)),
            ok(eq(&bytes_from_hex(wkb)))
        );
    }

    #[test]
    fn test_accepts_one_hundred_nested_geometry_collections() {
        let wkt = format!(
            "{}POINT (1 2){}",
            "GEOMETRYCOLLECTION (".repeat(100),
            ")".repeat(100)
        );

        let decoded = cell_bytes(bucket_column("GEOMETRY", &wkt));

        assert_that!(decoded.map(|wkb| wkb.len()), ok(eq(&921)));
    }

    #[rstest]
    #[case::unknown_shape("CIRCLE (1 2)")]
    #[case::lowercase_shape("point (1 2)")]
    #[case::missing_coordinate("POINT (1)")]
    #[case::trailing_text("POINT (1 2) x")]
    #[case::double_space("POINT (1  2)")]
    #[case::overflowing_number("POINT (1e400 2)")]
    #[case::uppercase_non_finite("POINT (INF 2)")]
    #[case::leading_dot("POINT (.5 2)")]
    #[case::plus_sign("POINT (+1 2)")]
    #[case::conflicting_dimension("GEOMETRYCOLLECTION Z (POINT M (1 2 3))")]
    #[case::empty("")]
    #[case::one_hundred_and_one_nested_collections(
        &format!("{}POINT (1 2){}", "GEOMETRYCOLLECTION (".repeat(101), ")".repeat(101))
    )]
    fn test_rejects_malformed_well_known_text_as_invalid_data(#[case] wkt: &str) {
        let decoded = bucket_column("GEOMETRY", wkt);

        assert_that!(decoded, err(field!(&Error.status, eq(Status::InvalidData))));
    }

    #[test]
    fn test_decodes_a_managed_results_geometry_from_escaped_well_known_binary() {
        let decoded = managed_column(
            "GEOMETRY",
            r"\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xF0?\x00\x00\x00\x00\x00\x00\x00@",
        );

        assert_that!(
            cell_bytes(decoded),
            ok(eq(&bytes_from_hex(
                "01 01000000 000000000000f03f 0000000000000040"
            )))
        );
    }

    #[rstest]
    #[case::well_known_text("POINT (1 2)")]
    #[case::empty("")]
    fn test_rejects_managed_results_geometry_text_without_a_byte_order_marker(#[case] text: &str) {
        let decoded = managed_column("GEOMETRY", text);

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

        assert_that!(decoded, err(field!(&Error.status, eq(Status::InvalidData))));
    }

    #[rstest]
    #[case::zero("0", 0)]
    #[case::small("5", 5)]
    #[case::past_the_i128_range("170141183460469231731687303715884105728", 1 << 127)]
    fn test_decodes_a_uhugeint_across_the_u128_range(#[case] text: &str, #[case] value: u128) {
        assert_that!(
            native_value::<Decimal256Type>(bucket_column("UHUGEINT", text)),
            ok(eq(&decimal256_native(value)))
        );
    }

    #[rstest]
    #[case::negative("-1")]
    #[case::past_the_u128_range("340282366920938463463374607431768211456")]
    #[case::fraction("1.0")]
    #[case::word("x")]
    #[case::empty("")]
    fn test_rejects_uhugeint_text_that_is_not_an_unsigned_integer_as_invalid_data(
        #[case] text: &str,
    ) {
        let decoded = bucket_column("UHUGEINT", text);

        assert_that!(decoded, err(field!(&Error.status, eq(Status::InvalidData))));
    }

    #[rstest]
    #[case::every_part(
        "1 year 2 months 3 days 04:05:06.789",
        IntervalMonthDayNano::new(14, 3, 14_706_789_000_000)
    )]
    #[case::every_part_negative("-1 year -2 months -3 days -04:05:06.789", IntervalMonthDayNano::new(-14, -3, -14_706_789_000_000))]
    #[case::negative_day_and_time("-1 day -02:00:00", IntervalMonthDayNano::new(0, -1, -7_200_000_000_000))]
    #[case::mixed_signs("1 day -02:00:00", IntervalMonthDayNano::new(0, 1, -7_200_000_000_000))]
    #[case::hours_past_a_day("25:00:00", IntervalMonthDayNano::new(0, 0, 90_000_000_000_000))]
    #[case::hours_past_a_day_after_days(
        "1 day 38:00:00",
        IntervalMonthDayNano::new(0, 1, 136_800_000_000_000)
    )]
    #[case::singular_units("1 year 1 month", IntervalMonthDayNano::new(13, 0, 0))]
    #[case::one_month("1 month", IntervalMonthDayNano::new(1, 0, 0))]
    #[case::one_day("1 day", IntervalMonthDayNano::new(0, 1, 0))]
    #[case::one_year("1 year", IntervalMonthDayNano::new(12, 0, 0))]
    #[case::zero("00:00:00", IntervalMonthDayNano::new(0, 0, 0))]
    #[case::fraction("00:00:01.5", IntervalMonthDayNano::new(0, 0, 1_500_000_000))]
    #[case::negative_fraction("-00:00:00.5", IntervalMonthDayNano::new(0, 0, -500_000_000))]
    #[case::negative_microsecond("-00:00:00.000001", IntervalMonthDayNano::new(0, 0, -1000))]
    #[case::microsecond_after_days("2 days 00:00:00.000001", IntervalMonthDayNano::new(0, 2, 1000))]
    #[case::many_days("123456789 days", IntervalMonthDayNano::new(0, 123456789, 0))]
    #[case::months_and_negative_days("2 months -3 days", IntervalMonthDayNano::new(2, -3, 0))]
    #[case::negative_month_and_day("-1 month 1 day", IntervalMonthDayNano::new(-1, 1, 0))]
    #[case::max_months("178956970 years 7 months", IntervalMonthDayNano::new(i32::MAX, 0, 0))]
    #[case::min_months(
        "-178956970 years -8 months",
        IntervalMonthDayNano::new(i32::MIN, 0, 0)
    )]
    fn test_decodes_an_interval_from_its_signed_parts(
        #[case] text: &str,
        #[case] value: IntervalMonthDayNano,
    ) {
        let decoded = bucket_column("INTERVAL", text);

        assert_that!(
            native_value::<IntervalMonthDayNanoType>(decoded),
            ok(eq(&value))
        );
    }

    #[rstest]
    #[case::nanoseconds("2562047788:00:00", "nanosecond range")]
    #[case::months("178956971 years", "month or day range")]
    #[case::days("2147483648 days", r#""2147483648 days""#)]
    fn test_rejects_an_interval_outside_the_arrow_range_as_invalid_data(
        #[case] text: &str,
        #[case] cause: &str,
    ) {
        let decoded = bucket_column("INTERVAL", text);

        assert_that!(
            decoded,
            err(all![
                field!(&Error.status, eq(Status::InvalidData)),
                field!(Error.message, contains_substring(cause)),
            ])
        );
    }

    #[rstest]
    #[case::trino_form("1 02:00:00.000", "unknown unit")]
    #[case::hour_unit("1 hour", "unknown unit")]
    #[case::unknown_unit_before_a_known_one("1 minute 1 year", "unknown unit")]
    #[case::count_without_a_unit("1 day 2", "count without a unit")]
    #[case::unit_without_a_count("day", r#""day""#)]
    #[case::fraction_count("1.5 days", r#""1.5 days""#)]
    #[case::sign_without_a_count("- 1 day", r#""- 1 day""#)]
    #[case::not_an_interval("this is not an interval", r#""this is not an interval""#)]
    #[case::text_after_the_time("1 day 00:00:00 x", r#""1 day 00:00:00 x""#)]
    #[case::repeated_unit("-1 year 5 years", "repeated or out of order")]
    #[case::units_out_of_order("1 day 1 year", "repeated or out of order")]
    #[case::two_times("00:00:00 01:00:00", "repeated or out of order")]
    #[case::time_before_days("00:00:00 1 day", "repeated or out of order")]
    #[case::double_space("1  day", "unknown unit")]
    #[case::leap_second("00:00:60", "expected a time")]
    #[case::time_without_seconds("01:00", "expected a time")]
    #[case::empty("", r#""""#)]
    #[case::leading_space(" 1 day", r#"" 1 day""#)]
    #[case::trailing_space("1 day ", r#""1 day ""#)]
    #[case::tab_separator("1\tday", r#""1\tday""#)]
    #[case::upper_case_unit("1 DAY", "unknown unit")]
    #[case::punctuation_after_the_unit("1 day,", "unknown unit")]
    #[case::full_width_digit("\u{ff11} day", "\"\u{ff11} day\"")]
    #[case::null_word("NULL", r#""NULL""#)]
    #[case::sign_inside_the_time("1 day 02:-00:00", "expected a time")]
    #[case::time_without_hours("1 day :00:00", "expected a time")]
    #[case::fraction_without_digits("00:00:01.", "expected a time")]
    #[case::count_past_any_integer("99999999999999999999 days", r#""99999999999999999999 days""#)]
    fn test_rejects_interval_text_outside_the_duckdb_form_as_invalid_data(
        #[case] text: &str,
        #[case] cause: &str,
    ) {
        let decoded = bucket_column("INTERVAL", text);

        assert_that!(
            decoded,
            err(all![
                field!(&Error.status, eq(Status::InvalidData)),
                field!(Error.message, contains_substring(cause)),
            ])
        );
    }

    #[rstest]
    #[case::hour_offset("23:30:00-08", 84_600_000_000)]
    #[case::utc("00:00:00+00", 0)]
    #[case::quarter_hour_offset("01:02:03+05:45", 3_723_000_000)]
    #[case::fraction_and_half_hour_offset("12:00:00.1-00:30", 43_200_100_000)]
    #[case::offset_with_seconds("01:02:03+05:30:15", 3_723_000_000)]
    #[case::largest_positive_offset("00:00:00.000001+15:59:59", 1)]
    #[case::largest_negative_offset("23:59:59.999999-15:59:59", 86_399_999_999)]
    #[case::microseconds("01:02:03.123456+05:30", 3_723_123_456)]
    #[case::end_of_day("24:00:00+00", 86_400_000_000)]
    fn test_decodes_a_zoned_time_as_the_time_written_without_its_offset(
        #[case] text: &str,
        #[case] micros: i64,
    ) {
        let decoded = bucket_column("TIME WITH TIME ZONE", text);

        assert_that!(
            native_value::<Time64MicrosecondType>(decoded),
            ok(eq(&micros))
        );
    }

    #[rstest]
    #[case::no_offset("01:02:03", "expected a +HH[:MM[:SS]] offset")]
    #[case::named_zone("01:02:03 UTC", "expected a +HH[:MM[:SS]] offset")]
    #[case::offset_without_a_colon("01:02:03+0530", "expected a +HH[:MM[:SS]] offset")]
    #[case::one_digit_offset("01:02:03+5", "expected a +HH[:MM[:SS]] offset")]
    #[case::four_part_offset("01:02:03+05:30:15:00", "expected a +HH[:MM[:SS]] offset")]
    #[case::offset_hours_past_15("01:02:03+16:00", "within 15:59:59")]
    #[case::offset_minutes_past_59("01:02:03+05:60", "within 15:59:59")]
    #[case::sign_inside_the_offset("01:02:03+05:+5", "expected a +HH[:MM[:SS]] offset")]
    #[case::text_after_the_offset("01:02:03+05:30 x", "expected a +HH[:MM[:SS]] offset")]
    #[case::empty("", "expected a +HH[:MM[:SS]] offset")]
    #[case::offset_only("+05:30", r#""""#)]
    #[case::space_before_the_offset("01:02:03 +05:30", r#""01:02:03 ""#)]
    #[case::minute_60("01:60:00+00", r#""01:60:00""#)]
    #[case::past_end_of_day("24:00:00.000001+00", r#""24:00:00.000001""#)]
    #[case::hour_25("25:00:00+00", r#""25:00:00""#)]
    #[case::not_a_time("noon+00", r#""noon""#)]
    #[case::bare_sign("01:02:03+", "expected a +HH[:MM[:SS]] offset")]
    #[case::two_signs("01:02:03+-05:30", r#""01:02:03+""#)]
    #[case::two_offsets("01:02:03+05:30+05:30", r#""01:02:03+05:30""#)]
    #[case::empty_offset_part("01:02:03+05::30", "expected a +HH[:MM[:SS]] offset")]
    #[case::trailing_colon("01:02:03+05:30:", "expected a +HH[:MM[:SS]] offset")]
    #[case::full_width_digit_in_the_offset("01:02:03+\u{ff10}5", "expected a +HH[:MM[:SS]] offset")]
    #[case::iso_prefix("T01:02:03+00", r#""T01:02:03""#)]
    #[case::time_without_seconds("01:02+05:30", r#""01:02""#)]
    #[case::fraction_without_digits("01:02:03.+05:30", r#""01:02:03.""#)]
    #[case::trailing_space("01:02:03+05:30 ", "expected a +HH[:MM[:SS]] offset")]
    #[case::zulu("01:02:03Z", "expected a +HH[:MM[:SS]] offset")]
    #[case::null_word("NULL", "expected a +HH[:MM[:SS]] offset")]
    fn test_rejects_zoned_time_text_outside_the_duckdb_form_as_invalid_data(
        #[case] text: &str,
        #[case] cause: &str,
    ) {
        let decoded = bucket_column("TIME WITH TIME ZONE", text);

        assert_that!(
            decoded,
            err(all![
                field!(&Error.status, eq(Status::InvalidData)),
                field!(Error.message, contains_substring(cause)),
            ])
        );
    }

    #[rstest]
    #[case::before_the_epoch("1969-12-31 23:59:59.999999", -1)]
    #[case::bc("0044-03-15 (BC) 01:02:03", -63517820277000000)]
    #[case::bc_with_fraction_and_offset("0044-03-15 (BC) 01:02:03.5+00", -63517820276500000)]
    #[case::five_digit_year("10000-01-01 00:00:00", 253402300800000000)]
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
    #[case::json("JSON", r#"{"j":[1,null]}"#)]
    #[case::zoned_timestamp_list("TIMESTAMP WITH TIME ZONE[]", "[2024-01-02 03:04:05+00]")]
    #[case::zoned_timestamp_struct(
        "STRUCT(t TIMESTAMP WITH TIME ZONE)",
        "{'t': 2024-01-02 03:04:05+00}"
    )]
    #[case::uuid("UUID", "550e8400-e29b-41d4-a716-446655440000")]
    #[case::enum_value("ENUM", "happy")]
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
    #[case::infinity("infinity", 2147483647)]
    #[case::negative_infinity("-infinity", -2147483647)]
    fn test_decodes_an_infinite_date_as_the_duckdb_sentinel(#[case] text: &str, #[case] days: i32) {
        assert_that!(
            native_value::<Date32Type>(bucket_column("DATE", text)),
            ok(eq(&days))
        );
    }

    #[rstest]
    #[case::timestamp("TIMESTAMP", "infinity", 9223372036854775807)]
    #[case::timestamp_negative("TIMESTAMP", "-infinity", -9223372036854775807)]
    #[case::zoned("TIMESTAMP WITH TIME ZONE", "infinity", 9223372036854775807)]
    #[case::seconds("TIMESTAMP_S", "infinity", 9223372036854775807)]
    #[case::milliseconds("TIMESTAMP_MS", "-infinity", -9223372036854775807)]
    #[case::nanoseconds("TIMESTAMP_NS", "infinity", 9223372036854775807)]
    fn test_decodes_an_infinite_timestamp_as_the_duckdb_sentinel(
        #[case] type_name: &str,
        #[case] text: &str,
        #[case] value: i64,
    ) {
        assert_that!(
            value_in_column_unit(bucket_column(type_name, text)),
            ok(eq(&value))
        );
    }

    #[rstest]
    #[case::microseconds("TIME", 86_400_000_000)]
    #[case::nanoseconds("TIME_NS", 86_400_000_000_000)]
    fn test_decodes_the_end_of_day_time_as_86400_seconds_in_the_column_unit(
        #[case] type_name: &str,
        #[case] value: i64,
    ) {
        assert_that!(
            value_in_column_unit(bucket_column(type_name, "24:00:00")),
            ok(eq(&value))
        );
    }
    #[rstest]
    #[case::year_one("0001-01-01", -719162)]
    #[case::bc("0044-03-15 (BC)", -735160)]
    #[case::five_digit_year("10000-01-01", 2932897)]
    fn test_decodes_a_date_to_days_since_the_epoch(#[case] text: &str, #[case] days: i32) {
        assert_that!(
            native_value::<Date32Type>(bucket_column("DATE", text)),
            ok(eq(&days))
        );
    }

    #[rstest]
    #[case::date_word("DATE", "tomorrow")]
    #[case::date_month_13("DATE", "2024-13-01")]
    #[case::date_bc_without_space("DATE", "0044-03-15(BC)")]
    #[case::timestamp_bc_after_the_time("TIMESTAMP", "0044-03-15 01:02:03 (BC)")]
    #[case::timestamp_bc_glued_to_the_time("TIMESTAMP", "0044-03-15 (BC)01:02:03")]
    #[case::time_leap_second("TIME", "23:59:60")]
    #[case::timestamp_word("TIMESTAMP", "Infinity")]
    #[case::time_25("TIME", "25:00:00")]
    #[case::time_past_end_of_day("TIME", "24:00:00.000001")]
    fn test_rejects_temporal_text_outside_the_duckdb_forms_as_invalid_data(
        #[case] type_name: &str,
        #[case] text: &str,
    ) {
        let decoded = bucket_column(type_name, text);

        assert_that!(decoded, err(field!(&Error.status, eq(Status::InvalidData))));
    }

    #[rstest]
    #[case::integer("INTEGER")]
    #[case::zoned_time("TIME WITH TIME ZONE")]
    #[case::interval("INTERVAL")]
    #[case::uhugeint("UHUGEINT")]
    fn test_appends_a_null_cell_as_a_null_value(#[case] type_name: &str) {
        let mut decoder = DUCKDB_DECODING
            .for_storage(ResultStorage::CustomerBucket)
            .column_decoder(&ColumnType::from(&column(type_name, 10, 0)));

        let appended = decoder
            .cells
            .append(&Datum::builder().build())
            .and_then(|_| decoder.cells.finish());

        assert_that!(appended.map(|a| a.is_null(0)), ok(eq(&true)));
    }
}
