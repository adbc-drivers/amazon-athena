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

mod duckdb_decoding;
mod trino_decoding;

use crate::batch_reader::{
    BooleanAppender, CellDecoder, DecimalAppender, PrimitiveAppender, StringAppender,
};
use crate::column_types::ColumnType;
use crate::error::ErrorHelper;
use crate::results::{
    ATHENA_TYPE, ATHENA_TYPE_DETAILS, ATHENA_TYPE_PRECISION, ATHENA_TYPE_SCALE, ResultStorage,
};
use adbc_core::error::Result;
use arrow_array::ArrowPrimitiveType;
use arrow_array::types::{
    Date32Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
    IntervalMonthDayNano, IntervalMonthDayNanoType, Time64MicrosecondType, Time64NanosecondType,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType,
};
use arrow_schema::{DataType, TimeUnit};
use chrono::{NaiveDate, NaiveDateTime, NaiveTime, TimeDelta, Timelike};
use driverbase::error::ErrorHelper as _;
pub(super) use duckdb_decoding::DUCKDB_DECODING;
use std::collections::HashMap;
use std::fmt::Display;
use std::str::FromStr;
pub(super) use trino_decoding::TRINO_DECODING;

pub(crate) trait ResultDecoding: Sync {
    fn engine_column_decoding(&self, column: &ColumnType) -> Option<CellDecoding>;

    fn athena_type(&self, column: &ColumnType) -> String {
        column.name.bare_name()
    }

    fn type_details(&self, column: &ColumnType) -> String {
        column.text.clone()
    }

    fn result_type_name(&self, glue_base: &str) -> String {
        hive_alias(glue_base).to_string()
    }

    fn column_decoder(&self, column: &ColumnType) -> ColumnDecoder {
        let scalar = column.name.suffix.is_empty();
        let cell_decoding = if scalar {
            self.engine_column_decoding(column)
                .or_else(|| shared_column_decoding(column))
        } else {
            None
        };
        let (data_type, cells) =
            cell_decoding.unwrap_or_else(|| (DataType::Utf8, Box::new(StringAppender::new())));
        let mut metadata = HashMap::from([
            (ATHENA_TYPE.to_string(), self.athena_type(column)),
            (ATHENA_TYPE_DETAILS.to_string(), self.type_details(column)),
        ]);
        if scalar && column.name.base == "decimal" {
            metadata.insert(
                ATHENA_TYPE_PRECISION.to_string(),
                column.precision.to_string(),
            );
            metadata.insert(ATHENA_TYPE_SCALE.to_string(), column.scale.to_string());
        }
        ColumnDecoder {
            data_type,
            metadata,
            cells,
        }
    }
}

pub(crate) struct ColumnDecoder {
    pub(crate) data_type: DataType,
    pub(crate) metadata: HashMap<String, String>,
    pub(crate) cells: Box<dyn CellDecoder + Send>,
}

type CellDecoding = (DataType, Box<dyn CellDecoder + Send>);

pub(crate) struct StorageDecodings {
    managed_results: &'static dyn ResultDecoding,
    customer_bucket: &'static dyn ResultDecoding,
}

impl StorageDecodings {
    pub(crate) fn for_storage(&self, storage: ResultStorage) -> &'static dyn ResultDecoding {
        match storage {
            ResultStorage::ManagedResults => self.managed_results,
            ResultStorage::CustomerBucket => self.customer_bucket,
        }
    }
}

pub(crate) enum Temporal<T> {
    Finite(T),
    Infinity,
    NegativeInfinity,
}

pub(super) fn hive_alias(glue_base: &str) -> &str {
    match glue_base {
        "int" => "integer",
        "real" => "float",
        "string" => "varchar",
        "binary" => "varbinary",
        other => other,
    }
}

fn shared_column_decoding(column: &ColumnType) -> Option<CellDecoding> {
    Some(match column.name.base.as_str() {
        "boolean" => (
            DataType::Boolean,
            Box::new(BooleanAppender::new(parsed_scalar::<bool>)),
        ),
        "tinyint" => scalar_decoder::<Int8Type>(),
        "smallint" => scalar_decoder::<Int16Type>(),
        "integer" => scalar_decoder::<Int32Type>(),
        "bigint" => scalar_decoder::<Int64Type>(),
        "float" => scalar_decoder::<Float32Type>(),
        "double" => scalar_decoder::<Float64Type>(),
        "decimal" => (
            DataType::Decimal128(column.precision, column.scale),
            Box::new(DecimalAppender::new(column.precision, column.scale)),
        ),
        _ => return None,
    })
}

fn scalar_decoder<T: ArrowPrimitiveType>() -> CellDecoding
where
    T::Native: FromStr,
    <T::Native as FromStr>::Err: Display,
{
    (
        T::DATA_TYPE,
        Box::new(PrimitiveAppender::<T>::new(T::DATA_TYPE, parsed_scalar)),
    )
}

fn parsed_scalar<N: FromStr>(text: &str) -> Result<N>
where
    N::Err: Display,
{
    text.parse().map_err(|e| {
        ErrorHelper::invalid_data()
            .context("parse numeric value")
            .message(format!("{e}: {text:?}"))
            .to_adbc()
    })
}

fn date_decoder(parse: fn(&str) -> Result<Temporal<NaiveDate>>) -> CellDecoding {
    let days = move |text: &str| {
        Ok(match parse(text)? {
            Temporal::Finite(date) => {
                date.signed_duration_since(NaiveDate::default()).num_days() as i32
            }
            Temporal::Infinity => i32::MAX,
            Temporal::NegativeInfinity => -i32::MAX,
        })
    };
    (
        DataType::Date32,
        Box::new(PrimitiveAppender::<Date32Type>::new(DataType::Date32, days)),
    )
}

fn timestamp_decoder(
    unit: TimeUnit,
    tz: Option<&'static str>,
    parse: fn(&str) -> Result<Temporal<NaiveDateTime>>,
) -> CellDecoding {
    let data_type = DataType::Timestamp(unit, tz.map(Into::into));
    let since_epoch = move |text: &str| {
        Ok(match parse(text)? {
            Temporal::Finite(dt) => epoch_count(text, dt, unit)?,
            Temporal::Infinity => i64::MAX,
            Temporal::NegativeInfinity => -i64::MAX,
        })
    };
    let cells: Box<dyn CellDecoder + Send> = match unit {
        TimeUnit::Second => Box::new(PrimitiveAppender::<TimestampSecondType>::new(
            data_type.clone(),
            since_epoch,
        )),
        TimeUnit::Millisecond => Box::new(PrimitiveAppender::<TimestampMillisecondType>::new(
            data_type.clone(),
            since_epoch,
        )),
        TimeUnit::Microsecond => Box::new(PrimitiveAppender::<TimestampMicrosecondType>::new(
            data_type.clone(),
            since_epoch,
        )),
        TimeUnit::Nanosecond => Box::new(PrimitiveAppender::<TimestampNanosecondType>::new(
            data_type.clone(),
            since_epoch,
        )),
    };
    (data_type, cells)
}

fn epoch_count(text: &str, dt: NaiveDateTime, unit: TimeUnit) -> Result<i64> {
    let dt = dt.and_utc();
    match unit {
        TimeUnit::Second => Some(dt.timestamp()),
        TimeUnit::Millisecond => Some(dt.timestamp_millis()),
        TimeUnit::Microsecond => Some(dt.timestamp_micros()),
        TimeUnit::Nanosecond => dt.timestamp_nanos_opt(),
    }
    .ok_or_else(|| {
        ErrorHelper::invalid_data()
            .context("parse timestamp value")
            .message(format!(
                "{text:?} is outside the nanosecond timestamp range"
            ))
            .to_adbc()
    })
}

fn time_decoder(unit: TimeUnit, parse: fn(&str) -> Result<TimeDelta>) -> CellDecoding {
    let since_midnight = move |text: &str| {
        let elapsed = parse(text)?;
        match unit {
            TimeUnit::Nanosecond => elapsed.num_nanoseconds(),
            _ => elapsed.num_microseconds(),
        }
        .ok_or_else(|| {
            ErrorHelper::invalid_data()
                .context("parse time value")
                .message(format!("{text:?} overflows the time unit"))
                .to_adbc()
        })
    };
    match unit {
        TimeUnit::Nanosecond => (
            Time64NanosecondType::DATA_TYPE,
            Box::new(PrimitiveAppender::<Time64NanosecondType>::new(
                Time64NanosecondType::DATA_TYPE,
                since_midnight,
            )),
        ),
        _ => (
            Time64MicrosecondType::DATA_TYPE,
            Box::new(PrimitiveAppender::<Time64MicrosecondType>::new(
                Time64MicrosecondType::DATA_TYPE,
                since_midnight,
            )),
        ),
    }
}

fn time_of_day(text: &str) -> Result<TimeDelta> {
    NaiveTime::parse_from_str(text, "%H:%M:%S%.f")
        .map_err(|e| temporal_error("parse time value", text, e))
        .and_then(|time| {
            if time.nanosecond() < 1_000_000_000 {
                Ok(time.signed_duration_since(NaiveTime::default()))
            } else {
                Err(ErrorHelper::invalid_data()
                    .context("parse time value")
                    .message(format!("leap second in {text:?}"))
                    .to_adbc())
            }
        })
}

fn zoned_time(text: &str, time: fn(&str) -> Result<TimeDelta>) -> Result<TimeDelta> {
    let malformed = || {
        ErrorHelper::invalid_data()
            .context("parse time value")
            .message(format!(
                "expected a +HH[:MM[:SS]] offset within 15:59:59 in {text:?}"
            ))
            .to_adbc()
    };
    let (local, offset) = text
        .rfind(['+', '-'])
        .map(|at| text.split_at(at))
        .ok_or_else(malformed)?;
    let mut parts = offset[1..].split(':');
    let in_range = |(max, part): (u8, &str)| {
        part.len() == 2
            && part.bytes().all(|b| b.is_ascii_digit())
            && part.parse::<u8>().is_ok_and(|value| value <= max)
    };
    if ![15, 59, 59].into_iter().zip(parts.by_ref()).all(in_range) || parts.next().is_some() {
        return Err(malformed());
    }
    time(local)
}

fn interval_decoder(parse: fn(&str) -> Result<IntervalMonthDayNano>) -> CellDecoding {
    (
        IntervalMonthDayNanoType::DATA_TYPE,
        Box::new(PrimitiveAppender::<IntervalMonthDayNanoType>::new(
            IntervalMonthDayNanoType::DATA_TYPE,
            parse,
        )),
    )
}

fn time_nanos(cell: &str, time: &str) -> Result<i64> {
    let (hours, rest) = time.split_once(':').unwrap_or((time, ""));
    let hours = hours.parse::<u32>().ok();
    let rest = time_of_day(&format!("00:{rest}"))
        .ok()
        .and_then(|rest| rest.num_nanoseconds());
    hours
        .zip(rest)
        .and_then(|(hours, rest)| {
            i64::from(hours)
                .checked_mul(3_600_000_000_000)?
                .checked_add(rest)
        })
        .ok_or_else(|| {
            interval_error(
                cell,
                "expected a time H:MM:SS[.f] within the nanosecond range",
            )
        })
}

fn signed(negative: bool, magnitude: i64) -> i64 {
    if negative { -magnitude } else { magnitude }
}

fn strip_sign(text: &str) -> (bool, &str) {
    match text.strip_prefix('-') {
        Some(magnitude) => (true, magnitude),
        None => (false, text),
    }
}

fn interval_error(text: &str, detail: impl Display) -> adbc_core::error::Error {
    ErrorHelper::invalid_data()
        .context("parse interval value")
        .message(format!("{detail}: {text:?}"))
        .to_adbc()
}

fn temporal_error(
    context: &'static str,
    text: &str,
    e: chrono::ParseError,
) -> adbc_core::error::Error {
    ErrorHelper::invalid_data()
        .context(context)
        .message(format!("{e}: {text:?}"))
        .to_adbc()
}

#[cfg(test)]
mod test_support {
    use super::ResultDecoding;
    use crate::batch_reader::test_support::column;
    use crate::column_types::ColumnType;
    use adbc_core::error::Result;
    use arrow_array::cast::AsArray;
    use arrow_array::types::ArrowTimestampType;
    use arrow_array::{Array, ArrayRef, ArrowPrimitiveType, Decimal128Array};
    use aws_sdk_athena::types::{ColumnInfo, Datum};
    use std::sync::Arc;

    pub(super) fn decoded_column(
        decoding: &dyn ResultDecoding,
        type_name: &str,
        text: &str,
    ) -> Result<ArrayRef> {
        decoded_array(decoding, &column(type_name, 3, 0), text)
    }

    pub(super) fn decoded_array(
        decoding: &dyn ResultDecoding,
        column: &ColumnInfo,
        text: &str,
    ) -> Result<ArrayRef> {
        let mut decoder = decoding.column_decoder(&ColumnType::from(column));
        decoder
            .cells
            .append(&Datum::builder().var_char_value(text).build())?;
        decoder.cells.finish()
    }

    pub(super) fn native_value<T: ArrowPrimitiveType>(
        array: Result<ArrayRef>,
    ) -> Result<T::Native> {
        array.map(|array| array.as_primitive::<T>().value(0))
    }

    pub(super) fn value_in_column_unit(array: Result<ArrayRef>) -> Result<i64> {
        array.map(|array| array.to_data().buffer::<i64>(0)[0])
    }

    pub(super) fn cell_bytes(array: Result<ArrayRef>) -> Result<Vec<u8>> {
        array.map(|array| array.as_binary::<i32>().value(0).to_vec())
    }

    pub(super) fn value_and_timezone<T: ArrowTimestampType>(
        array: Result<ArrayRef>,
    ) -> Result<(T::Native, Option<String>)> {
        array.map(|array| {
            let values = array.as_primitive::<T>();
            (values.value(0), values.timezone().map(str::to_string))
        })
    }

    pub(super) fn array(values: impl Array + 'static) -> ArrayRef {
        Arc::new(values)
    }

    pub(super) fn decimal_array(value: i128, precision: u8, scale: i8) -> ArrayRef {
        let array = Decimal128Array::from(vec![value])
            .with_precision_and_scale(precision, scale)
            .expect("decimal fixture");
        Arc::new(array)
    }

    pub(super) fn bytes_from_hex(hex_text: &str) -> Vec<u8> {
        hex::decode(hex_text.replace(' ', "")).expect("hex fixture")
    }
}
