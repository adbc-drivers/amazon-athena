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

//! Client-side parameter binding for Athena queries.
//!
//! Athena's `StartQueryExecution` API has no server-side parameter binding, so
//! positional `?` placeholders are resolved on the client by substituting each
//! bound Arrow value as a correctly-typed, escaped SQL literal before the query
//! is submitted. String values are single-quoted with embedded quotes doubled,
//! which is the only escaping Trino (Athena's DML engine) recognises, so a value
//! can never terminate its own literal and inject SQL.
//!
//! Only scalar Arrow types are supported. Nested and other unsupported types
//! produce an `InvalidArguments` error rather than a silently wrong query.

use crate::error::ErrorHelper;
use adbc_core::error::Result;
use arrow_array::{
    Array, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray, LargeStringArray, RecordBatch,
    StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
};
use arrow_schema::{DataType, TimeUnit};
use driverbase::error::ErrorHelper as _;

/// Count the positional `?` placeholders in `sql`, ignoring any that appear
/// inside single-quoted string literals or double-quoted identifiers.
pub(crate) fn count_placeholders(sql: &str) -> usize {
    let mut count = 0;
    let mut in_single = false;
    let mut in_double = false;
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\'' if !in_double => {
                if in_single {
                    // A doubled quote (`''`) is an escaped quote: stay in the literal.
                    if chars.peek() == Some(&'\'') {
                        chars.next();
                    } else {
                        in_single = false;
                    }
                } else {
                    in_single = true;
                }
            }
            '"' if !in_single => in_double = !in_double,
            '?' if !in_single && !in_double => count += 1,
            _ => {}
        }
    }
    count
}

/// Substitute each positional `?` placeholder in `sql` with the escaped SQL
/// literal for the corresponding column of `batch` at `row`.
///
/// The number of placeholders must equal the number of columns; the i-th
/// placeholder binds the i-th column. Placeholders inside string literals or
/// quoted identifiers are left untouched.
pub(crate) fn bind_parameters(sql: &str, batch: &RecordBatch, row: usize) -> Result<String> {
    let n_params = count_placeholders(sql);
    let n_cols = batch.num_columns();
    if n_params != n_cols {
        return Err(ErrorHelper::invalid_argument()
            .context("bind query parameters")
            .message(format!(
                "query has {n_params} parameter placeholder(s) but {n_cols} parameter(s) were bound"
            ))
            .to_adbc());
    }

    let mut out = String::with_capacity(sql.len());
    let mut idx = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\'' if !in_double => {
                out.push(c);
                if in_single {
                    if chars.peek() == Some(&'\'') {
                        out.push('\'');
                        chars.next();
                    } else {
                        in_single = false;
                    }
                } else {
                    in_single = true;
                }
            }
            '"' if !in_single => {
                in_double = !in_double;
                out.push(c);
            }
            '?' if !in_single && !in_double => {
                out.push_str(&format_literal(batch.column(idx).as_ref(), row)?);
                idx += 1;
            }
            _ => out.push(c),
        }
    }
    Ok(out)
}

/// Escape a string as a Trino/Athena single-quoted literal by doubling embedded
/// single quotes.
fn escape_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for ch in s.chars() {
        if ch == '\'' {
            out.push('\'');
        }
        out.push(ch);
    }
    out.push('\'');
    out
}

fn unsupported(dt: &DataType) -> adbc_core::error::Error {
    ErrorHelper::invalid_argument()
        .context("bind query parameters")
        .message(format!(
            "unsupported parameter type {dt:?}; supported types are boolean, \
             integer (8/16/32/64-bit), float (32/64-bit), decimal128, string, \
             binary, date32, and millisecond/microsecond timestamp"
        ))
        .to_adbc()
}

/// Downcast `array` to `$ty` and return a reference to its value at `row`, or an
/// internal error if the downcast fails (which indicates a logic bug, since the
/// caller matched on the array's declared data type).
macro_rules! downcast {
    ($array:expr, $ty:ty) => {
        $array.as_any().downcast_ref::<$ty>().ok_or_else(|| {
            ErrorHelper::internal(driverbase::location!())
                .context("bind query parameters")
                .message("array downcast failed")
                .to_adbc()
        })?
    };
}

/// Format a single cell of `array` at `row` as a SQL literal.
fn format_literal(array: &dyn Array, row: usize) -> Result<String> {
    if array.is_null(row) {
        return Ok("NULL".to_string());
    }

    let literal = match array.data_type() {
        DataType::Boolean => {
            if downcast!(array, BooleanArray).value(row) {
                "TRUE".to_string()
            } else {
                "FALSE".to_string()
            }
        }
        DataType::Int8 => downcast!(array, Int8Array).value(row).to_string(),
        DataType::Int16 => downcast!(array, Int16Array).value(row).to_string(),
        DataType::Int32 => downcast!(array, Int32Array).value(row).to_string(),
        DataType::Int64 => downcast!(array, Int64Array).value(row).to_string(),
        DataType::Float32 => format_float(downcast!(array, Float32Array).value(row) as f64)?,
        DataType::Float64 => format_float(downcast!(array, Float64Array).value(row))?,
        DataType::Utf8 => escape_string(downcast!(array, StringArray).value(row)),
        DataType::LargeUtf8 => escape_string(downcast!(array, LargeStringArray).value(row)),
        DataType::Binary => format_binary(downcast!(array, BinaryArray).value(row)),
        DataType::LargeBinary => format_binary(downcast!(array, LargeBinaryArray).value(row)),
        DataType::Decimal128(_, scale) => {
            format_decimal128(downcast!(array, Decimal128Array).value(row), *scale)
        }
        DataType::Date32 => format_date32(downcast!(array, Date32Array).value(row))?,
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            format_timestamp_millis(downcast!(array, TimestampMillisecondArray).value(row))?
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            format_timestamp_micros(downcast!(array, TimestampMicrosecondArray).value(row))?
        }
        other => return Err(unsupported(other)),
    };
    Ok(literal)
}

fn format_float(v: f64) -> Result<String> {
    if !v.is_finite() {
        return Err(ErrorHelper::invalid_argument()
            .context("bind query parameters")
            .message("cannot bind a non-finite floating-point value (NaN or infinity)")
            .to_adbc());
    }
    Ok(v.to_string())
}

/// Format bytes as a Trino `varbinary` literal: `X'<uppercase hex>'`.
fn format_binary(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2 + 3);
    out.push_str("X'");
    for b in bytes {
        out.push_str(&format!("{b:02X}"));
    }
    out.push('\'');
    out
}

/// Reconstruct the decimal string from an unscaled `i128` and `scale`, wrapped
/// in a `DECIMAL '...'` literal.
fn format_decimal128(unscaled: i128, scale: i8) -> String {
    if scale <= 0 {
        // No fractional digits; a negative scale multiplies by a power of ten.
        let mut s = unscaled.to_string();
        if scale < 0 {
            s.push_str(&"0".repeat((-scale) as usize));
        }
        return format!("DECIMAL '{s}'");
    }

    let scale = scale as usize;
    let negative = unscaled < 0;
    let digits = unscaled.unsigned_abs().to_string();
    let body = if digits.len() > scale {
        let point = digits.len() - scale;
        format!("{}.{}", &digits[..point], &digits[point..])
    } else {
        format!("0.{}{}", "0".repeat(scale - digits.len()), digits)
    };
    if negative {
        format!("DECIMAL '-{body}'")
    } else {
        format!("DECIMAL '{body}'")
    }
}

fn format_date32(days: i32) -> Result<String> {
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).ok_or_else(|| {
        ErrorHelper::internal(driverbase::location!())
            .context("bind query parameters")
            .message("could not construct epoch date")
            .to_adbc()
    })?;
    let date = epoch
        .checked_add_signed(chrono::Duration::days(days as i64))
        .ok_or_else(|| {
            ErrorHelper::invalid_argument()
                .context("bind query parameters")
                .message("date value out of range")
                .to_adbc()
        })?;
    Ok(format!("DATE '{}'", date.format("%Y-%m-%d")))
}

fn format_timestamp_millis(millis: i64) -> Result<String> {
    let dt = chrono::DateTime::from_timestamp_millis(millis).ok_or_else(|| {
        ErrorHelper::invalid_argument()
            .context("bind query parameters")
            .message("timestamp value out of range")
            .to_adbc()
    })?;
    Ok(format!(
        "TIMESTAMP '{}'",
        dt.naive_utc().format("%Y-%m-%d %H:%M:%S%.6f")
    ))
}

fn format_timestamp_micros(micros: i64) -> Result<String> {
    let secs = micros.div_euclid(1_000_000);
    let nanos = (micros.rem_euclid(1_000_000) * 1_000) as u32;
    let dt = chrono::DateTime::from_timestamp(secs, nanos).ok_or_else(|| {
        ErrorHelper::invalid_argument()
            .context("bind query parameters")
            .message("timestamp value out of range")
            .to_adbc()
    })?;
    Ok(format!(
        "TIMESTAMP '{}'",
        dt.naive_utc().format("%Y-%m-%d %H:%M:%S%.6f")
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{
        BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int32Array,
        Int64Array, StringArray,
    };
    use arrow_schema::{Field, Schema};
    use std::sync::Arc;

    fn batch(columns: Vec<(&str, Arc<dyn Array>)>) -> RecordBatch {
        let fields: Vec<Field> = columns
            .iter()
            .map(|(name, col)| Field::new(*name, col.data_type().clone(), true))
            .collect();
        let arrays: Vec<Arc<dyn Array>> = columns.into_iter().map(|(_, col)| col).collect();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
    }

    #[test]
    fn counts_placeholders_outside_literals() {
        assert_eq!(count_placeholders("SELECT ?"), 1);
        assert_eq!(count_placeholders("SELECT ?, ?, ?"), 3);
        assert_eq!(count_placeholders("SELECT 'a ? literal', ?"), 1);
        assert_eq!(count_placeholders("SELECT \"col?name\", ?"), 1);
        assert_eq!(count_placeholders("SELECT 'it''s ? ok', ?"), 1);
        assert_eq!(count_placeholders("SELECT 1"), 0);
    }

    #[test]
    fn binds_numbers_and_null() {
        let b = batch(vec![
            ("a", Arc::new(Int32Array::from(vec![Some(42)]))),
            ("b", Arc::new(Int64Array::from(vec![None::<i64>]))),
            ("c", Arc::new(Float64Array::from(vec![Some(1.5)]))),
        ]);
        let sql = bind_parameters("SELECT ?, ?, ?", &b, 0).unwrap();
        assert_eq!(sql, "SELECT 42, NULL, 1.5");
    }

    #[test]
    fn binds_boolean() {
        let b = batch(vec![
            ("a", Arc::new(BooleanArray::from(vec![Some(true)]))),
            ("b", Arc::new(BooleanArray::from(vec![Some(false)]))),
        ]);
        let sql = bind_parameters("VALUES (?, ?)", &b, 0).unwrap();
        assert_eq!(sql, "VALUES (TRUE, FALSE)");
    }

    #[test]
    fn escapes_single_quotes_in_strings() {
        let b = batch(vec![(
            "a",
            Arc::new(StringArray::from(vec![Some("O'Brien")])),
        )]);
        let sql = bind_parameters("SELECT ?", &b, 0).unwrap();
        assert_eq!(sql, "SELECT 'O''Brien'");
    }

    #[test]
    fn escapes_injection_attempt_as_inert_literal() {
        let b = batch(vec![(
            "a",
            Arc::new(StringArray::from(vec![Some("'; DROP TABLE users; --")])),
        )]);
        let sql = bind_parameters("SELECT * FROM t WHERE name = ?", &b, 0).unwrap();
        // The payload is fully contained in one quoted literal; no quote escapes it.
        assert_eq!(
            sql,
            "SELECT * FROM t WHERE name = '''; DROP TABLE users; --'"
        );
    }

    #[test]
    fn leaves_placeholder_inside_literal_untouched() {
        let b = batch(vec![("a", Arc::new(Int32Array::from(vec![Some(7)])))]);
        let sql = bind_parameters("SELECT 'literal ? here', ?", &b, 0).unwrap();
        assert_eq!(sql, "SELECT 'literal ? here', 7");
    }

    #[test]
    fn binds_binary_and_date_and_decimal() {
        let b = batch(vec![
            (
                "a",
                Arc::new(BinaryArray::from(vec![Some(&[0x68, 0x69][..])])),
            ),
            ("b", Arc::new(Date32Array::from(vec![Some(0)]))),
            (
                "c",
                Arc::new(
                    Decimal128Array::from(vec![Some(12345i128)])
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ),
            ),
        ]);
        let sql = bind_parameters("VALUES (?, ?, ?)", &b, 0).unwrap();
        assert_eq!(sql, "VALUES (X'6869', DATE '1970-01-01', DECIMAL '123.45')");
    }

    #[test]
    fn rejects_negative_decimal_and_subone() {
        assert_eq!(format_decimal128(-12345, 2), "DECIMAL '-123.45'");
        assert_eq!(format_decimal128(5, 2), "DECIMAL '0.05'");
        assert_eq!(format_decimal128(100, 0), "DECIMAL '100'");
    }

    #[test]
    fn rejects_count_mismatch() {
        let b = batch(vec![("a", Arc::new(Int32Array::from(vec![Some(1)])))]);
        assert!(bind_parameters("SELECT ?, ?", &b, 0).is_err());
    }

    #[test]
    fn rejects_non_finite_float() {
        let b = batch(vec![(
            "a",
            Arc::new(Float64Array::from(vec![Some(f64::NAN)])),
        )]);
        assert!(bind_parameters("SELECT ?", &b, 0).is_err());
    }
}
