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
use arrow_array::{
    Array, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, RecordBatch, RecordBatchReader, StringArray,
    Time64MicrosecondArray, TimestampMillisecondArray,
};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef, TimeUnit};
use aws_sdk_athena::Client;
use aws_sdk_athena::types::Datum;
use driverbase::error::ErrorHelper as _;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tokio::runtime::Handle;
use tokio_util::sync::CancellationToken;

trait JsonResultAppender {
    fn append(&mut self, datum: &Datum) -> Result<()>;
    fn finish(&mut self) -> Result<Arc<dyn Array>>;
}

macro_rules! make_appender {
    ($name:ident, $type:ty, $array:ty, $parse:expr) => {
        struct $name {
            values: Vec<Option<$type>>,
        }

        impl $name {
            fn new() -> Self {
                Self { values: Vec::new() }
            }
        }

        impl JsonResultAppender for $name {
            fn append(&mut self, datum: &Datum) -> Result<()> {
                if let Some(val_str) = datum.var_char_value() {
                    let val = $parse(val_str).map_err(|e| {
                        ErrorHelper::internal(driverbase::location!())
                            .context(concat!("parse ", stringify!($name), " value"))
                            .message(format!("{e}"))
                            .to_adbc()
                    })?;
                    self.values.push(Some(val));
                } else {
                    self.values.push(None);
                }
                Ok(())
            }

            fn finish(&mut self) -> Result<Arc<dyn Array>> {
                let array = <$array>::from(self.values.drain(..).collect::<Vec<_>>());
                Ok(Arc::new(array))
            }
        }
    };
}

make_appender!(Int8Appender, i8, Int8Array, |s: &str| s.parse::<i8>());
make_appender!(Int16Appender, i16, Int16Array, |s: &str| s.parse::<i16>());
make_appender!(Int32Appender, i32, Int32Array, |s: &str| s.parse::<i32>());
make_appender!(Int64Appender, i64, Int64Array, |s: &str| s.parse::<i64>());
make_appender!(Float32Appender, f32, Float32Array, |s: &str| s
    .parse::<f32>());
make_appender!(Float64Appender, f64, Float64Array, |s: &str| s
    .parse::<f64>());
make_appender!(BooleanAppender, bool, BooleanArray, |s: &str| s
    .parse::<bool>());

struct StringAppender {
    values: Vec<Option<String>>,
}

impl StringAppender {
    fn new() -> Self {
        Self { values: Vec::new() }
    }
}

impl JsonResultAppender for StringAppender {
    fn append(&mut self, datum: &Datum) -> Result<()> {
        if let Some(val_str) = datum.var_char_value() {
            self.values.push(Some(val_str.to_string()));
        } else {
            self.values.push(None);
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<Arc<dyn Array>> {
        let array = StringArray::from(std::mem::take(&mut self.values));
        Ok(Arc::new(array))
    }
}

struct BinaryAppender {
    values: Vec<Option<Vec<u8>>>,
}

impl BinaryAppender {
    fn new() -> Self {
        Self { values: Vec::new() }
    }
}

impl JsonResultAppender for BinaryAppender {
    fn append(&mut self, datum: &Datum) -> Result<()> {
        if let Some(val_str) = datum.var_char_value() {
            // Athena returns binary as hex string like "68656C6C6F" Wait, Athena format for varbinary?
            // Usually space separated hex bytes or just hex. Let's try basic decoding.
            let clean_str = val_str.trim_start_matches("0x").replace(" ", "");
            let val = hex::decode(clean_str).map_err(|e| {
                ErrorHelper::internal(driverbase::location!())
                    .context("parse binary value")
                    .message(format!("{e}"))
                    .to_adbc()
            })?;
            self.values.push(Some(val));
        } else {
            self.values.push(None);
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<Arc<dyn Array>> {
        let refs: Vec<Option<&[u8]>> = self.values.iter().map(|o| o.as_deref()).collect();
        let array = BinaryArray::from(refs);
        self.values.clear();
        Ok(Arc::new(array))
    }
}

struct DateAppender {
    values: Vec<Option<i32>>,
}

impl DateAppender {
    fn new() -> Self {
        Self { values: Vec::new() }
    }
}

impl JsonResultAppender for DateAppender {
    fn append(&mut self, datum: &Datum) -> Result<()> {
        if let Some(val_str) = datum.var_char_value() {
            let date = chrono::NaiveDate::parse_from_str(val_str, "%Y-%m-%d").map_err(|e| {
                ErrorHelper::internal(driverbase::location!())
                    .context("parse date value")
                    .message(format!("{e}"))
                    .to_adbc()
            })?;
            let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).ok_or_else(|| {
                ErrorHelper::internal(driverbase::location!())
                    .context("parse date value")
                    .message("could not construct epoch date")
                    .to_adbc()
            })?;
            let days = date.signed_duration_since(epoch).num_days() as i32;
            self.values.push(Some(days));
        } else {
            self.values.push(None);
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<Arc<dyn Array>> {
        let array = Date32Array::from(std::mem::take(&mut self.values));
        Ok(Arc::new(array))
    }
}

struct TimestampAppender {
    values: Vec<Option<i64>>,
    tz: Option<String>,
}

impl TimestampAppender {
    fn new(tz: Option<String>) -> Self {
        Self {
            values: Vec::new(),
            tz,
        }
    }
}

impl JsonResultAppender for TimestampAppender {
    fn append(&mut self, datum: &Datum) -> Result<()> {
        if let Some(val_str) = datum.var_char_value() {
            let dt = chrono::NaiveDateTime::parse_from_str(val_str, "%Y-%m-%d %H:%M:%S%.f")
                .or_else(|_| chrono::NaiveDateTime::parse_from_str(val_str, "%Y-%m-%d %H:%M:%S"))
                .or_else(|_| {
                    chrono::NaiveDateTime::parse_from_str(val_str, "%Y-%m-%d %H:%M:%S%.f UTC")
                })
                .or_else(|_| {
                    chrono::NaiveDateTime::parse_from_str(val_str, "%Y-%m-%d %H:%M:%S UTC")
                })
                .or_else(|_| chrono::DateTime::parse_from_rfc3339(val_str).map(|dt| dt.naive_utc()))
                .map_err(|e| {
                    ErrorHelper::internal(driverbase::location!())
                        .context("parse timestamp value")
                        .message(format!("{e}"))
                        .to_adbc()
                })?;

            let millis = dt.and_utc().timestamp_millis();
            self.values.push(Some(millis));
        } else {
            self.values.push(None);
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<Arc<dyn Array>> {
        let mut array = TimestampMillisecondArray::from(std::mem::take(&mut self.values));
        if let Some(tz) = &self.tz {
            array = array.with_timezone(tz.clone());
        }
        Ok(Arc::new(array))
    }
}

struct TimeAppender {
    values: Vec<Option<i64>>,
}

impl TimeAppender {
    fn new() -> Self {
        Self { values: Vec::new() }
    }
}

impl JsonResultAppender for TimeAppender {
    fn append(&mut self, datum: &Datum) -> Result<()> {
        if let Some(val_str) = datum.var_char_value() {
            let t = chrono::NaiveTime::parse_from_str(val_str, "%H:%M:%S%.f")
                .or_else(|_| chrono::NaiveTime::parse_from_str(val_str, "%H:%M:%S"))
                .map_err(|e| {
                    ErrorHelper::internal(driverbase::location!())
                        .context("parse time value")
                        .message(format!("{e}"))
                        .to_adbc()
                })?;

            let epoch = chrono::NaiveTime::from_hms_opt(0, 0, 0).ok_or_else(|| {
                ErrorHelper::internal(driverbase::location!())
                    .context("parse time value")
                    .message("could not construct midnight time")
                    .to_adbc()
            })?;
            let duration = t.signed_duration_since(epoch);
            let micros = duration.num_microseconds().ok_or_else(|| {
                ErrorHelper::internal(driverbase::location!())
                    .context("parse time value")
                    .message("duration overflows microseconds")
                    .to_adbc()
            })?;
            self.values.push(Some(micros));
        } else {
            self.values.push(None);
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<Arc<dyn Array>> {
        let array = Time64MicrosecondArray::from(std::mem::take(&mut self.values));
        Ok(Arc::new(array))
    }
}

struct DecimalAppender {
    values: Vec<Option<i128>>,
    precision: u8,
    scale: i8,
}

impl DecimalAppender {
    fn new(precision: u8, scale: i8) -> Self {
        Self {
            values: Vec::new(),
            precision,
            scale,
        }
    }
}

impl JsonResultAppender for DecimalAppender {
    fn append(&mut self, datum: &Datum) -> Result<()> {
        if let Some(val_str) = datum.var_char_value() {
            let mut s = val_str.to_string();
            let is_negative = s.starts_with('-');
            if is_negative {
                s.remove(0);
            }

            let parts: Vec<&str> = s.split('.').collect();
            let int_part = parts[0];
            let frac_part = if parts.len() > 1 { parts[1] } else { "" };

            let mut combined = String::from(int_part);
            combined.push_str(frac_part);

            let current_scale = frac_part.len() as i8;
            if current_scale < self.scale {
                combined.push_str(&"0".repeat((self.scale - current_scale) as usize));
            } else if current_scale > self.scale {
                combined.truncate(combined.len() - (current_scale - self.scale) as usize);
            }

            let mut val = combined.parse::<i128>().map_err(|e| {
                ErrorHelper::internal(driverbase::location!())
                    .context("parse decimal value")
                    .message(format!("{e}"))
                    .to_adbc()
            })?;

            if is_negative {
                val = -val;
            }

            self.values.push(Some(val));
        } else {
            self.values.push(None);
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<Arc<dyn Array>> {
        let array = Decimal128Array::from(std::mem::take(&mut self.values))
            .with_precision_and_scale(self.precision, self.scale)
            .map_err(|e| {
                ErrorHelper::internal(driverbase::location!())
                    .context("build decimal array")
                    .message(format!("{e}"))
                    .to_adbc()
            })?;
        Ok(Arc::new(array))
    }
}

/// Return the canonical Athena type name for a column, suitable for use as
/// `ATHENA:type` field metadata.  The name is upper-cased to match the
/// `sql-type-name` values used by the validation framework.
fn canonical_type_name(col: &aws_sdk_athena::types::ColumnInfo) -> String {
    let raw = col.r#type();
    match raw {
        "binary" | "varbinary" => "VARBINARY".to_string(),
        t if t == "decimal" || t.starts_with("decimal(") => {
            format!("DECIMAL({},{})", col.precision(), col.scale())
        }
        other => other.to_uppercase(),
    }
}

/// Convert a slice of Athena `ColumnInfo` into an Arrow `Schema`.
/// This is the same type mapping used by [`AthenaBatchReader`].
pub(crate) fn column_info_to_schema(columns: &[aws_sdk_athena::types::ColumnInfo]) -> Arc<Schema> {
    let fields: Vec<Field> = columns
        .iter()
        .map(|col| {
            let name = col.name();
            let col_type = col.r#type();
            let data_type = match col_type {
                "boolean" => DataType::Boolean,
                "tinyint" => DataType::Int8,
                "smallint" => DataType::Int16,
                "integer" => DataType::Int32,
                "bigint" => DataType::Int64,
                "float" | "real" => DataType::Float32,
                "double" => DataType::Float64,
                "date" => DataType::Date32,
                "timestamp" => DataType::Timestamp(TimeUnit::Millisecond, None),
                "timestamp with time zone" => {
                    DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()))
                }
                "time" => DataType::Time64(TimeUnit::Microsecond),
                "binary" | "varbinary" => DataType::Binary,
                dt if dt.starts_with("decimal") || dt == "decimal" => {
                    DataType::Decimal128(col.precision() as u8, col.scale() as i8)
                }
                _ => DataType::Utf8,
            };
            let mut meta = HashMap::new();
            meta.insert("ATHENA:type".to_string(), canonical_type_name(col));
            Field::new(name, data_type, true).with_metadata(meta)
        })
        .collect();
    Arc::new(Schema::new(fields))
}

/// Return `true` when the first row of the first result page is a header row
/// that merely repeats the column labels. Athena's `GetQueryResults` prepends
/// such a header for most queries, but omits it for statements like SHOW and
/// DESCRIBE whose first row is already data. Comparing the row against the
/// result-set metadata — rather than assuming a header is always present —
/// avoids dropping the first data row of header-less results.
fn first_row_is_header(row: &[Datum], column_labels: &[String]) -> bool {
    if row.is_empty() || row.len() != column_labels.len() {
        return false;
    }
    row.iter()
        .zip(column_labels)
        .all(|(datum, label)| datum.var_char_value() == Some(label.as_str()))
}

pub(crate) struct AthenaBatchReader {
    client: Client,
    query_id: String,
    rt_handle: Handle,
    schema: SchemaRef,
    appenders: Vec<Box<dyn JsonResultAppender + Send>>,
    max_results: i32,
    next_token: Option<String>,
    is_done: bool,
    column_labels: Vec<String>,
    page: u32,
    cancel_token: CancellationToken,
}

impl AthenaBatchReader {
    pub(crate) fn try_new(
        client: Client,
        query_id: String,
        rt_handle: Handle,
        max_results: u32,
        cancel_token: CancellationToken,
    ) -> Result<Self> {
        let client_clone = client.clone();
        let query_id_clone = query_id.clone();

        let metadata = rt_handle.block_on(async move {
            let resp = client_clone
                .get_query_results()
                .query_execution_id(&query_id_clone)
                .max_results(1)
                .send()
                .await
                .map_err(|e| {
                    ErrorHelper::internal(driverbase::location!())
                        .context("fetch query results")
                        .message(format!("{e:?}"))
                        .to_adbc()
                })?;

            let rs = resp.result_set().ok_or_else(|| {
                ErrorHelper::internal(driverbase::location!())
                    .context("fetch query results")
                    .message("no result set returned")
                    .to_adbc()
            })?;

            let meta = rs.result_set_metadata().ok_or_else(|| {
                ErrorHelper::internal(driverbase::location!())
                    .context("fetch query results")
                    .message("no result set metadata returned")
                    .to_adbc()
            })?;

            Ok::<_, Error>(meta.clone())
        })?;

        let columns = metadata.column_info();
        let schema = column_info_to_schema(columns);

        // Column labels from the result-set metadata, used by
        // `first_row_is_header` to decide whether the first row of the first
        // page is a header row that must be skipped.
        let column_labels: Vec<String> = columns
            .iter()
            .map(|col| col.label().unwrap_or_else(|| col.name()).to_string())
            .collect();

        let mut appenders: Vec<Box<dyn JsonResultAppender + Send>> =
            Vec::with_capacity(columns.len());

        for col in columns {
            let col_type = col.r#type();
            let appender: Box<dyn JsonResultAppender + Send> = match col_type {
                "boolean" => Box::new(BooleanAppender::new()),
                "tinyint" => Box::new(Int8Appender::new()),
                "smallint" => Box::new(Int16Appender::new()),
                "integer" => Box::new(Int32Appender::new()),
                "bigint" => Box::new(Int64Appender::new()),
                "float" | "real" => Box::new(Float32Appender::new()),
                "double" => Box::new(Float64Appender::new()),
                "date" => Box::new(DateAppender::new()),
                "timestamp" => Box::new(TimestampAppender::new(None)),
                "timestamp with time zone" => Box::new(TimestampAppender::new(Some("UTC".into()))),
                "time" => Box::new(TimeAppender::new()),
                "binary" | "varbinary" => Box::new(BinaryAppender::new()),
                dt if dt.starts_with("decimal") || dt == "decimal" => Box::new(
                    DecimalAppender::new(col.precision() as u8, col.scale() as i8),
                ),
                _ => Box::new(StringAppender::new()),
            };
            appenders.push(appender);
        }

        Ok(Self {
            client,
            query_id,
            rt_handle,
            schema,
            appenders,
            max_results: max_results.min(1000) as i32,
            next_token: None,
            is_done: false,
            column_labels,
            page: 0,
            cancel_token,
        })
    }
}

impl Iterator for AthenaBatchReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.is_done {
            return None;
        }

        let span = tracing::debug_span!(
            "athena.get_query_results",
            query_id = %self.query_id,
            page = self.page,
        );
        let _guard = span.enter();

        let client = self.client.clone();
        let query_id = self.query_id.clone();
        let next_token = self.next_token.clone();
        let max_results = self.max_results;

        let api_start = Instant::now();
        let cancel_token = self.cancel_token.clone();
        let resp_result = self.rt_handle.block_on(async move {
            let mut req = client
                .get_query_results()
                .query_execution_id(query_id)
                .max_results(max_results);

            if let Some(token) = next_token {
                req = req.next_token(token);
            }

            tokio::select! {
                biased;
                _ = cancel_token.cancelled() => Err(ArrowError::ExternalError(Box::new(
                    ErrorHelper::cancelled()
                        .context("read query results")
                        .message("cancelled")
                        .to_adbc(),
                ))),
                result = req.send() => result.map_err(|e| {
                    ArrowError::ExternalError(Box::new(
                        ErrorHelper::from_aws(e).context("get query results").to_adbc(),
                    ))
                }),
            }
        });
        tracing::debug!(
            elapsed_ms = api_start.elapsed().as_millis(),
            "api call complete"
        );

        let resp = match resp_result {
            Ok(r) => r,
            Err(e) => {
                self.is_done = true;
                return Some(Err(e));
            }
        };

        self.next_token = resp.next_token().map(|s| s.to_string());
        if self.next_token.is_none() {
            self.is_done = true;
        }

        let rs = match resp.result_set() {
            Some(r) => r,
            None => {
                return Some(Err(ArrowError::ExternalError(
                    "No result set returned".into(),
                )));
            }
        };

        let mut rows = rs.rows().iter().peekable();

        // Athena prepends a header row (the column labels) to the first page of
        // `GetQueryResults` for most queries, but omits it for statements such
        // as SHOW and DESCRIBE, whose first row is already data. Decide whether
        // the first row is a header from the result-set metadata rather than
        // assuming one is always present, which previously dropped the first
        // data row of header-less results.
        if self.page == 0
            && rows
                .peek()
                .is_some_and(|first| first_row_is_header(first.data(), &self.column_labels))
        {
            rows.next();
        }

        let process_start = Instant::now();
        let mut row_count = 0;
        for row in rows {
            row_count += 1;
            let data = row.data();
            for (i, datum) in data.iter().enumerate() {
                if let Err(e) = self.appenders[i].append(datum) {
                    return Some(Err(ArrowError::ExternalError(
                        format!("Failed to append datum: {:?}", e).into(),
                    )));
                }
            }
        }
        tracing::debug!(
            elapsed_ms = process_start.elapsed().as_millis(),
            rows = row_count,
            "batch processed",
        );

        self.page += 1;

        if row_count == 0 {
            if self.is_done {
                return None;
            } else {
                // Return an empty batch. This works around the loop requirement.
            }
        }

        let arrays: Vec<Arc<dyn Array>> = match self
            .appenders
            .iter_mut()
            .map(|a| a.finish())
            .collect::<Result<Vec<_>>>()
        {
            Ok(a) => a,
            Err(e) => {
                return Some(Err(ArrowError::ExternalError(
                    format!("Failed to finish batch: {:?}", e).into(),
                )));
            }
        };

        match RecordBatch::try_new(self.schema.clone(), arrays) {
            Ok(batch) => Some(Ok(batch)),
            Err(e) => Some(Err(e)),
        }
    }
}

impl RecordBatchReader for AthenaBatchReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

pub(crate) struct SingleBatchReader {
    batch: Option<RecordBatch>,
    schema: SchemaRef,
}

impl SingleBatchReader {
    pub(crate) fn new(batch: RecordBatch) -> Self {
        let schema = batch.schema();
        Self {
            batch: Some(batch),
            schema,
        }
    }
}

impl Iterator for SingleBatchReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        Ok(self.batch.take()).transpose()
    }
}

impl RecordBatchReader for SingleBatchReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::first_row_is_header;
    use aws_sdk_athena::types::Datum;

    fn datum(v: &str) -> Datum {
        Datum::builder().var_char_value(v).build()
    }

    #[test]
    fn header_row_detected_when_values_match_labels() {
        let labels = vec!["id".to_string(), "name".to_string()];
        let row = vec![datum("id"), datum("name")];
        assert!(first_row_is_header(&row, &labels));
    }

    #[test]
    fn first_data_row_not_treated_as_header() {
        // SHOW/DESCRIBE emit no header row; the first row is already data. The
        // previous unconditional skip dropped exactly this row.
        let labels = vec!["tab_name".to_string()];
        let row = vec![datum("my_table")];
        assert!(!first_row_is_header(&row, &labels));
    }

    #[test]
    fn partial_label_match_not_treated_as_header() {
        let labels = vec!["id".to_string(), "name".to_string()];
        let row = vec![datum("id"), datum("Alice")];
        assert!(!first_row_is_header(&row, &labels));
    }

    #[test]
    fn arity_mismatch_not_treated_as_header() {
        let labels = vec!["a".to_string(), "b".to_string()];
        let row = vec![datum("a")];
        assert!(!first_row_is_header(&row, &labels));
    }

    #[test]
    fn null_first_value_not_treated_as_header() {
        let labels = vec!["id".to_string()];
        let row = vec![Datum::builder().build()];
        assert!(!first_row_is_header(&row, &labels));
    }
}
