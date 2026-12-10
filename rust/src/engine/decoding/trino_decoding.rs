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
    CellDecoding, ResultDecoding, StorageDecodings, Temporal, date_decoder, interval_decoder,
    interval_error, scalar_decoder, signed, strip_sign, temporal_error, time_decoder, time_nanos,
    time_of_day, timestamp_decoder, zoned_time,
};
use crate::batch_reader::BinaryAppender;
use crate::column_types::ColumnType;
use crate::error::ErrorHelper;
use adbc_core::error::Result;
use arrow_array::types::{Float32Type, IntervalMonthDayNano};
use arrow_schema::{DataType, TimeUnit};
use chrono::{NaiveDate, NaiveDateTime};
use driverbase::error::ErrorHelper as _;

pub(in crate::engine) static TRINO_DECODING: StorageDecodings = StorageDecodings {
    managed_results: &TrinoDecoding,
    customer_bucket: &TrinoDecoding,
};

pub(super) struct TrinoDecoding;

impl ResultDecoding for TrinoDecoding {
    fn athena_type(&self, column: &ColumnType) -> String {
        match column.name.base.as_str() {
            "binary" | "varbinary" => "VARBINARY".to_string(),
            "float" | "real" => "FLOAT".to_string(),
            _ => column.name.bare_name(),
        }
    }

    fn type_details(&self, column: &ColumnType) -> String {
        if column.name.base == "decimal" {
            format!("DECIMAL({},{})", column.precision, column.scale)
        } else {
            self.athena_type(column)
        }
    }

    fn engine_column_decoding(&self, column: &ColumnType) -> Option<CellDecoding> {
        Some(match column.name.base.as_str() {
            "real" => scalar_decoder::<Float32Type>(),
            "date" => date_decoder(trino_date),
            "timestamp" => timestamp_decoder(TimeUnit::Millisecond, None, trino_timestamp),
            "timestamp with time zone" => {
                timestamp_decoder(TimeUnit::Millisecond, Some("UTC"), trino_timestamp)
            }
            "time" => time_decoder(TimeUnit::Microsecond, time_of_day),
            "time with time zone" => {
                time_decoder(TimeUnit::Microsecond, |text| zoned_time(text, time_of_day))
            }
            "interval day to second" => interval_decoder(trino_day_to_second),
            "interval year to month" => interval_decoder(trino_year_to_month),
            "binary" | "varbinary" => (
                DataType::Binary,
                Box::new(BinaryAppender::new(hex_pair_bytes)),
            ),
            _ => return None,
        })
    }
}

fn trino_day_to_second(text: &str) -> Result<IntervalMonthDayNano> {
    let (negative, body) = strip_sign(text);
    let (days, time) = body
        .split_once(' ')
        .ok_or_else(|| interval_error(text, "expected days, a space and a time"))?;
    let days = days
        .parse::<u32>()
        .ok()
        .and_then(|days| i32::try_from(signed(negative, i64::from(days))).ok())
        .ok_or_else(|| interval_error(text, "expected days within the day range"))?;
    let nanos = signed(negative, time_nanos(text, time)?);
    Ok(IntervalMonthDayNano::new(0, days, nanos))
}

fn trino_year_to_month(text: &str) -> Result<IntervalMonthDayNano> {
    let (negative, body) = strip_sign(text);
    let months = body
        .split_once('-')
        .and_then(|(years, months)| {
            let years = i64::from(years.parse::<u32>().ok()?);
            let months = i64::from(months.parse::<u32>().ok()?);
            i32::try_from(signed(negative, years * 12 + months)).ok()
        })
        .ok_or_else(|| interval_error(text, "expected Y-M within the month range"))?;
    Ok(IntervalMonthDayNano::new(months, 0, 0))
}

fn hex_pair_bytes(text: &str) -> Result<Vec<u8>> {
    let clean_str = text.trim_start_matches("0x").replace(" ", "");
    hex::decode(clean_str).map_err(|e| {
        ErrorHelper::invalid_data()
            .context("parse binary value")
            .message(format!("{e}"))
            .to_adbc()
    })
}

fn trino_date(text: &str) -> Result<Temporal<NaiveDate>> {
    NaiveDate::parse_from_str(text, "%Y-%m-%d")
        .map(Temporal::Finite)
        .map_err(|e| temporal_error("parse date value", text, e))
}

fn trino_timestamp(text: &str) -> Result<Temporal<NaiveDateTime>> {
    NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f")
        .or_else(|_| NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f UTC"))
        .map(Temporal::Finite)
        .map_err(|e| temporal_error("parse timestamp value", text, e))
}

#[cfg(test)]
mod tests {
    use super::super::test_support::{array, cell_bytes, decoded_column, native_value};
    use super::*;
    use crate::batch_reader::test_support::column;
    use adbc_core::error::{Error, Status};
    use arrow_array::cast::AsArray;
    use arrow_array::types::{
        IntervalMonthDayNano, IntervalMonthDayNanoType, Time64MicrosecondType,
        TimestampMillisecondType,
    };
    use arrow_array::{
        Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Float32Array, Float64Array,
        Int8Array, Int16Array, Int32Array, Int64Array, IntervalMonthDayNanoArray, StringArray,
        Time64MicrosecondArray, TimestampMillisecondArray,
    };
    use aws_sdk_athena::types::Datum;
    use googletest::prelude::*;
    use rstest::rstest;

    fn trino_column(type_name: &str, text: &str) -> adbc_core::error::Result<ArrayRef> {
        decoded_column(&TrinoDecoding, type_name, text)
    }

    #[rstest]
    #[case("boolean", "true", array(BooleanArray::from(vec![true])))]
    #[case("tinyint", "-128", array(Int8Array::from(vec![-128])))]
    #[case("smallint", "-32768", array(Int16Array::from(vec![-32768])))]
    #[case("integer", "-2147483648", array(Int32Array::from(vec![i32::MIN])))]
    #[case("bigint", "-9223372036854775808", array(Int64Array::from(vec![i64::MIN])))]
    #[case("float", "1.5", array(Float32Array::from(vec![1.5])))]
    #[case("real", "1.5", array(Float32Array::from(vec![1.5])))]
    #[case("double", "-2.5e-300", array(Float64Array::from(vec![-2.5e-300])))]
    #[case("varchar", "x", array(StringArray::from(vec!["x"])))]
    #[case("char", "abc", array(StringArray::from(vec!["abc"])))]
    #[case("varbinary", "01 02", array(BinaryArray::from(vec![&[1u8, 2][..]])))]
    #[case("date", "2024-01-02", array(Date32Array::from(vec![19724])))]
    #[case("time", "01:02:03.123", array(Time64MicrosecondArray::from(vec![3723123000])))]
    #[case("time", "01:02:03", array(Time64MicrosecondArray::from(vec![3723000000])))]
    #[case(
        "timestamp",
        "2024-01-02 03:04:05.123",
        array(TimestampMillisecondArray::from(vec![1704164645123]))
    )]
    #[case(
        "timestamp with time zone",
        "2024-01-02 03:04:05.123 UTC",
        array(TimestampMillisecondArray::from(vec![1704164645123]).with_timezone("UTC"))
    )]
    #[case(
        "time with time zone",
        "01:02:03.123+05:30",
        array(Time64MicrosecondArray::from(vec![3723123000]))
    )]
    #[case(
        "interval day to second",
        "1 02:03:04.567",
        array(IntervalMonthDayNanoArray::from(vec![IntervalMonthDayNano::new(
            0,
            1,
            7_384_567_000_000
        )]))
    )]
    #[case(
        "interval year to month",
        "1-2",
        array(IntervalMonthDayNanoArray::from(vec![IntervalMonthDayNano::new(14, 0, 0)]))
    )]
    fn test_decodes_each_trino_type_to_its_arrow_value(
        #[case] type_name: &str,
        #[case] text: &str,
        #[case] expected: ArrayRef,
    ) {
        assert_that!(trino_column(type_name, text), ok(eq(&expected)));
    }

    #[rstest]
    #[case::negative("-1 02:03:04.567", IntervalMonthDayNano::new(0, -1, -7_384_567_000_000))]
    #[case::negative_zero_days("-0 02:00:00.000", IntervalMonthDayNano::new(0, 0, -7_200_000_000_000))]
    #[case::zero("0 00:00:00.000", IntervalMonthDayNano::new(0, 0, 0))]
    #[case::millisecond("0 00:00:00.001", IntervalMonthDayNano::new(0, 0, 1_000_000))]
    #[case::days_only("100000 00:00:00.000", IntervalMonthDayNano::new(0, 100000, 0))]
    #[case::min_days("-2147483648 00:00:00.000", IntervalMonthDayNano::new(0, i32::MIN, 0))]
    fn test_decodes_a_day_to_second_interval_as_signed_days_and_nanoseconds(
        #[case] text: &str,
        #[case] value: IntervalMonthDayNano,
    ) {
        let decoded = trino_column("interval day to second", text);

        assert_that!(
            native_value::<IntervalMonthDayNanoType>(decoded),
            ok(eq(&value))
        );
    }

    #[rstest]
    #[case::negative("-1-2", -14)]
    #[case::negative_zero_years("-0-2", -2)]
    #[case::zero("0-0", 0)]
    #[case::max_years("178956970-0", 2147483640)]
    #[case::max_months("178956970-7", i32::MAX)]
    #[case::min_months("-178956970-8", i32::MIN)]
    fn test_decodes_a_year_to_month_interval_as_signed_months(
        #[case] text: &str,
        #[case] months: i32,
    ) {
        let decoded = trino_column("interval year to month", text);

        assert_that!(
            native_value::<IntervalMonthDayNanoType>(decoded),
            ok(eq(&IntervalMonthDayNano::new(months, 0, 0)))
        );
    }

    #[rstest]
    #[case::duckdb_form("1 day 02:00:00", "expected a time")]
    #[case::without_a_time("1", "expected days, a space and a time")]
    #[case::short_time("1 02:00", "expected a time")]
    #[case::signed_time("1 -02:00:00.000", "expected a time")]
    #[case::text_after_the_time("1 02:00:00.000 x", "expected a time")]
    #[case::word_days("x 02:00:00.000", "day range")]
    #[case::fraction_days("1.5 02:00:00.000", "day range")]
    #[case::double_sign("--1 02:00:00.000", "day range")]
    #[case::not_an_interval("this is not an interval", "day range")]
    #[case::empty("", "expected days, a space and a time")]
    #[case::two_fractions("1 02:00:00.000.000", "expected a time")]
    #[case::dash_separator("1-02:00:00.000", "expected days, a space and a time")]
    #[case::tab_separator("1\t02:00:00.000", "expected days, a space and a time")]
    #[case::double_space("1  02:00:00.000", "expected a time")]
    #[case::leading_space(" 1 02:00:00.000", "day range")]
    #[case::trailing_space("1 02:00:00.000 ", "expected a time")]
    #[case::minute_60("1 02:60:00.000", "expected a time")]
    #[case::null_word("NULL", "expected days, a space and a time")]
    fn test_rejects_day_to_second_text_outside_the_trino_form_as_invalid_data(
        #[case] text: &str,
        #[case] cause: &str,
    ) {
        let decoded = trino_column("interval day to second", text);

        assert_that!(
            decoded,
            err(all![
                field!(&Error.status, eq(Status::InvalidData)),
                field!(Error.message, contains_substring(cause)),
            ])
        );
    }

    #[rstest]
    #[case::without_months("1")]
    #[case::day_to_second_form("1 02:00:00.000")]
    #[case::duckdb_form("1 year 2 months")]
    #[case::three_parts("1-2-3")]
    #[case::double_sign("--1-2")]
    #[case::sign_only("-")]
    #[case::not_an_interval("this is not an interval")]
    #[case::empty("")]
    #[case::years_only_with_a_dash("1-")]
    #[case::negative_without_months("-1")]
    #[case::space_inside("1- 2")]
    #[case::fraction_years("1.5-2")]
    #[case::leading_space(" 1-2")]
    #[case::trailing_space("1-2 ")]
    #[case::null_word("NULL")]
    fn test_rejects_year_to_month_text_outside_the_trino_form_as_invalid_data(#[case] text: &str) {
        let decoded = trino_column("interval year to month", text);

        assert_that!(
            decoded,
            err(all![
                field!(&Error.status, eq(Status::InvalidData)),
                field!(Error.message, contains_substring("expected Y-M")),
            ])
        );
    }

    #[rstest]
    #[case::months("interval year to month", "178956971-0", "month range")]
    #[case::negative_months("interval year to month", "-178956970-9", "month range")]
    #[case::days("interval day to second", "2147483648 00:00:00.000", "day range")]
    fn test_rejects_an_interval_outside_the_arrow_range_as_invalid_data(
        #[case] type_name: &str,
        #[case] text: &str,
        #[case] cause: &str,
    ) {
        let decoded = trino_column(type_name, text);

        assert_that!(
            decoded,
            err(all![
                field!(&Error.status, eq(Status::InvalidData)),
                field!(Error.message, contains_substring(cause)),
            ])
        );
    }

    #[rstest]
    #[case::negative_offset("23:30:00-08:00", 84_600_000_000)]
    #[case::utc("00:00:00+00:00", 0)]
    #[case::fraction_and_half_hour_offset("12:00:00.1-00:30", 43_200_100_000)]
    #[case::largest_positive_offset("00:00:00.001+14:00", 1_000)]
    #[case::largest_negative_offset("23:59:59.999-14:00", 86_399_999_000)]
    #[case::microseconds("01:02:03.123456+05:30", 3_723_123_456)]
    fn test_decodes_a_zoned_time_as_the_time_written_without_its_offset(
        #[case] text: &str,
        #[case] micros: i64,
    ) {
        let decoded = trino_column("time with time zone", text);

        assert_that!(
            native_value::<Time64MicrosecondType>(decoded),
            ok(eq(&micros))
        );
    }

    #[rstest]
    #[case::no_offset("01:02:03.123", "expected a +HH[:MM[:SS]] offset")]
    #[case::named_zone("01:02:03.123 UTC", "expected a +HH[:MM[:SS]] offset")]
    #[case::offset_without_a_colon("01:02:03+0530", "expected a +HH[:MM[:SS]] offset")]
    #[case::one_digit_offset("01:02:03+5", "expected a +HH[:MM[:SS]] offset")]
    #[case::four_part_offset("01:02:03+05:30:15:00", "expected a +HH[:MM[:SS]] offset")]
    #[case::offset_hours_past_15("01:02:03+16:00", "within 15:59:59")]
    #[case::offset_minutes_past_59("01:02:03+05:60", "within 15:59:59")]
    #[case::empty("", "expected a +HH[:MM[:SS]] offset")]
    #[case::offset_only("+05:30", r#""""#)]
    #[case::space_before_the_offset("01:02:03 +05:30", r#""01:02:03 ""#)]
    #[case::minute_60("01:60:00+00:00", r#""01:60:00""#)]
    #[case::end_of_day("24:00:00+00:00", r#""24:00:00""#)]
    #[case::not_a_time("noon+00:00", r#""noon""#)]
    #[case::bare_sign("01:02:03+", "expected a +HH[:MM[:SS]] offset")]
    #[case::two_offsets("01:02:03+05:30+05:30", r#""01:02:03+05:30""#)]
    #[case::empty_offset_part("01:02:03+05::30", "expected a +HH[:MM[:SS]] offset")]
    #[case::time_without_seconds("01:02+05:30", r#""01:02""#)]
    #[case::fraction_without_digits("01:02:03.+05:30", r#""01:02:03.""#)]
    #[case::zulu("01:02:03Z", "expected a +HH[:MM[:SS]] offset")]
    #[case::null_word("NULL", "expected a +HH[:MM[:SS]] offset")]
    fn test_rejects_zoned_time_text_outside_the_trino_form_as_invalid_data(
        #[case] text: &str,
        #[case] cause: &str,
    ) {
        let decoded = trino_column("time with time zone", text);

        assert_that!(
            decoded,
            err(all![
                field!(&Error.status, eq(Status::InvalidData)),
                field!(Error.message, contains_substring(cause)),
            ])
        );
    }

    #[rstest]
    #[case::zoned_time("time with time zone")]
    #[case::day_to_second("interval day to second")]
    #[case::year_to_month("interval year to month")]
    fn test_appends_a_null_cell_as_a_null_value(#[case] type_name: &str) {
        let mut decoder = TrinoDecoding.column_decoder(&ColumnType::from(&column(type_name, 3, 0)));

        let appended = decoder
            .cells
            .append(&Datum::builder().build())
            .and_then(|_| decoder.cells.finish());

        assert_that!(appended.map(|a| a.is_null(0)), ok(eq(&true)));
    }

    #[rstest]
    #[case::array("array", "[1, 2]")]
    #[case::map("map", "{k1=1}")]
    #[case::row("row", "{a=1, b=x}")]
    #[case::json("json", r#"{"j":[1,null]}"#)]
    #[case::words_after_parameters("timestamp(3) with time zone", "2024-01-02 03:04:05.123 UTC")]
    fn test_passes_text_of_types_without_an_arrow_mapping_through_as_utf8(
        #[case] type_name: &str,
        #[case] text: &str,
    ) {
        let decoded = trino_column(type_name, text);

        assert_that!(
            decoded.map(|a| a.as_string::<i32>().value(0).to_string()),
            ok(eq(text))
        );
    }

    #[rstest]
    #[case::bytes_from_hex("01 02 ff", vec![1, 2, 255])]
    #[case::empty("", vec![])]
    fn test_decodes_binary_from_spaced_hex_pairs(#[case] text: &str, #[case] bytes: Vec<u8>) {
        assert_that!(cell_bytes(trino_column("varbinary", text)), ok(eq(&bytes)));
    }

    #[rstest]
    #[case::whole_seconds("2024-01-02 03:04:05", 1704164645000)]
    #[case::whole_seconds_utc("2024-01-02 03:04:05 UTC", 1704164645000)]
    #[case::before_the_epoch("1969-12-31 23:59:59.999", -1)]
    fn test_decodes_a_timestamp_to_milliseconds(#[case] text: &str, #[case] millis: i64) {
        assert_that!(
            native_value::<TimestampMillisecondType>(trino_column("timestamp", text)),
            ok(eq(&millis))
        );
    }
    #[test]
    fn test_rejects_a_zoned_timestamp_with_a_named_zone() {
        let decoded = trino_column(
            "timestamp with time zone",
            "2024-01-02 03:04:05.123 America/Los_Angeles",
        );

        assert_that!(decoded, err(field!(&Error.status, eq(Status::InvalidData))));
    }

    #[rstest]
    #[case::date("date", "infinity")]
    #[case::timestamp("timestamp", "infinity")]
    #[case::time("time", "24:00:00")]
    #[case::leap_second("time", "23:59:60")]
    fn test_rejects_duckdb_sentinel_text_as_invalid_data(
        #[case] type_name: &str,
        #[case] text: &str,
    ) {
        let decoded = trino_column(type_name, text);

        assert_that!(decoded, err(field!(&Error.status, eq(Status::InvalidData))));
    }
}
