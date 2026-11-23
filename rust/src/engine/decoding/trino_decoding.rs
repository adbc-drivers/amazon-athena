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
    CellDecoding, ResultDecoding, StorageDecodings, Temporal, bare_type_name, clock_time,
    date_decoder, scalar_decoder, temporal_error, time_decoder, timestamp_decoder,
};
use crate::batch_reader::BinaryAppender;
use crate::column_types::TypeName;
use crate::error::ErrorHelper;
use adbc_core::error::Result;
use arrow_array::types::Float32Type;
use arrow_schema::{DataType, TimeUnit};
use aws_sdk_athena::types::ColumnInfo;
use chrono::{NaiveDate, NaiveDateTime};
use driverbase::error::ErrorHelper as _;

pub(in crate::engine) static TRINO_DECODING: StorageDecodings = StorageDecodings {
    managed_results: &TrinoDecoding,
    customer_bucket: &TrinoDecoding,
};

pub(super) struct TrinoDecoding;

impl ResultDecoding for TrinoDecoding {
    fn athena_type(&self, type_name: &TypeName, _column: &ColumnInfo) -> String {
        match type_name.base.as_str() {
            "binary" | "varbinary" => "VARBINARY".to_string(),
            "float" | "real" => "FLOAT".to_string(),
            _ => bare_type_name(type_name),
        }
    }

    fn type_details(&self, type_name: &TypeName, column: &ColumnInfo) -> String {
        if type_name.base == "decimal" {
            format!("DECIMAL({},{})", column.precision(), column.scale())
        } else {
            self.athena_type(type_name, column)
        }
    }

    fn engine_column_decoding(
        &self,
        type_name: &TypeName,
        _column: &ColumnInfo,
    ) -> Option<CellDecoding> {
        Some(match type_name.base.as_str() {
            "real" => scalar_decoder::<Float32Type>(),
            "date" => date_decoder(trino_date),
            "timestamp" => timestamp_decoder(TimeUnit::Millisecond, None, trino_timestamp),
            "timestamp with time zone" => {
                timestamp_decoder(TimeUnit::Millisecond, Some("UTC"), trino_timestamp)
            }
            "time" => time_decoder(TimeUnit::Microsecond, clock_time),
            "binary" | "varbinary" => (
                DataType::Binary,
                Box::new(BinaryAppender::new(hex_pair_bytes)),
            ),
            _ => return None,
        })
    }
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
    use adbc_core::error::{Error, Status};
    use arrow_array::cast::AsArray;
    use arrow_array::types::TimestampMillisecondType;
    use arrow_array::{
        ArrayRef, BinaryArray, BooleanArray, Date32Array, Float32Array, Float64Array, Int8Array,
        Int16Array, Int32Array, Int64Array, StringArray, Time64MicrosecondArray,
        TimestampMillisecondArray,
    };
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
    fn test_decodes_each_trino_type_to_its_arrow_value(
        #[case] type_name: &str,
        #[case] text: &str,
        #[case] expected: ArrayRef,
    ) {
        assert_that!(trino_column(type_name, text), ok(eq(&expected)));
    }

    #[rstest]
    #[case::array("array", "[1, 2]")]
    #[case::map("map", "{k1=1}")]
    #[case::row("row", "{a=1, b=x}")]
    #[case::json("json", r#"{"j":[1,null]}"#)]
    #[case::interval("interval day to second", "1 02:00:00.000")]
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
