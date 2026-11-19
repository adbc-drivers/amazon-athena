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
use adbc_core::error::Result;
use arrow_array::{
    Array, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, RecordBatch, RecordBatchReader, StringArray,
    Time64MicrosecondArray, TimestampMillisecondArray,
};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef, TimeUnit};
use aws_sdk_athena::Client;
use aws_sdk_athena::config::http::HttpResponse;
use aws_sdk_athena::error::SdkError;
use aws_sdk_athena::operation::get_query_results::{GetQueryResultsError, GetQueryResultsOutput};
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
            if !combined.bytes().all(|b| b.is_ascii_digit()) {
                return Err(ErrorHelper::internal(driverbase::location!())
                    .context("parse decimal value")
                    .message(format!("invalid decimal literal {val_str:?}"))
                    .to_adbc());
            }

            let scale = usize::try_from(self.scale).map_err(|e| {
                ErrorHelper::internal(driverbase::location!())
                    .context("parse decimal value")
                    .message(format!("{e}"))
                    .to_adbc()
            })?;
            let current_scale = frac_part.len();
            if current_scale < scale {
                combined.push_str(&"0".repeat(scale - current_scale));
            } else {
                combined.truncate(combined.len() - (current_scale - scale));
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
        "float" | "real" => "FLOAT".to_string(),
        t if t == "decimal" || t.starts_with("decimal(") => {
            format!("DECIMAL({},{})", col.precision(), col.scale())
        }
        other => other.to_uppercase(),
    }
}

/// Convert a slice of Athena `ColumnInfo` into an Arrow `Schema`.
/// This is the same type mapping used by [`AthenaBatchReader`].
fn column_info_to_schema(columns: &[aws_sdk_athena::types::ColumnInfo]) -> Arc<Schema> {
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

pub(crate) async fn fetch_result_set_schema(client: &Client, query_id: &str) -> Result<SchemaRef> {
    let metadata = fetch_result_set_metadata(client, query_id).await?;
    Ok(column_info_to_schema(metadata.column_info()))
}

pub(crate) async fn fetch_update_count(client: &Client, query_id: &str) -> Result<Option<i64>> {
    match fetch_first_page(client, query_id).await {
        Ok(page) => Ok(page.update_count()),
        Err(e) => match e.as_service_error() {
            Some(GetQueryResultsError::InvalidRequestException(refusal))
                if refusal.athena_error_code() == Some("RESULT_NOT_FOUND")
                    && refusal.message() == Some("Could not find results") =>
            {
                Ok(None)
            }
            _ => Err(query_results_error(e)),
        },
    }
}

async fn fetch_first_page(
    client: &Client,
    query_id: &str,
) -> std::result::Result<GetQueryResultsOutput, Box<SdkError<GetQueryResultsError, HttpResponse>>> {
    client
        .get_query_results()
        .query_execution_id(query_id)
        .max_results(1)
        .send()
        .await
        .map_err(Box::new)
}

fn query_results_error(
    e: Box<SdkError<GetQueryResultsError, HttpResponse>>,
) -> adbc_core::error::Error {
    ErrorHelper::from_aws(*e)
        .context("fetch query results")
        .to_adbc()
}

async fn fetch_result_set_metadata(
    client: &Client,
    query_id: &str,
) -> Result<aws_sdk_athena::types::ResultSetMetadata> {
    let resp = fetch_first_page(client, query_id)
        .await
        .map_err(query_results_error)?;
    resp.result_set()
        .and_then(|rs| rs.result_set_metadata())
        .cloned()
        .ok_or_else(|| {
            ErrorHelper::internal(driverbase::location!())
                .context("fetch query results")
                .message("no result set metadata returned")
                .to_adbc()
        })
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
    skip_header: bool,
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
        let metadata = rt_handle.block_on(fetch_result_set_metadata(&client, &query_id))?;

        let columns = metadata.column_info();
        let schema = column_info_to_schema(columns);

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
            skip_header: true,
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

        let mut rows = rs.rows().iter();

        if self.skip_header {
            rows.next(); // Skip header
            self.skip_header = false;
        }

        let process_start = Instant::now();
        let mut row_count = 0;
        for row in rows {
            row_count += 1;
            let data = row.data();
            for (appender, datum) in self.appenders.iter_mut().zip(data) {
                if let Err(e) = appender.append(datum) {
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
    use super::*;
    use aws_sdk_athena::operation::get_query_results::GetQueryResultsOutput;
    use aws_sdk_athena::types::{ColumnInfo, ResultSet, ResultSetMetadata};
    use aws_smithy_mocks::{mock, mock_client};
    use googletest::prelude::*;
    use rstest::rstest;

    fn column(type_name: &str, precision: i32, scale: i32) -> ColumnInfo {
        ColumnInfo::builder()
            .name("c")
            .r#type(type_name)
            .precision(precision)
            .scale(scale)
            .build()
            .unwrap()
    }

    mod fetch_result_set_schema {
        use super::*;

        fn fetch_schema(columns: Vec<ColumnInfo>) -> SchemaRef {
            let metadata = ResultSetMetadata::builder()
                .set_column_info(Some(columns))
                .build();
            let result_set = ResultSet::builder().result_set_metadata(metadata).build();
            let results = mock!(Client::get_query_results)
                .match_requests(|request| request.query_execution_id() == Some("query-1"))
                .then_output(move || {
                    GetQueryResultsOutput::builder()
                        .result_set(result_set.clone())
                        .build()
                });
            let client = mock_client!(aws_sdk_athena, [&results]);
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap();
            rt.block_on(fetch_result_set_schema(&client, "query-1"))
                .unwrap()
        }

        #[rstest]
        #[case("boolean", 0, 0, DataType::Boolean)]
        #[case("integer", 10, 0, DataType::Int32)]
        #[case("float", 17, 0, DataType::Float32)]
        #[case("real", 0, 0, DataType::Float32)]
        #[case("decimal", 12, 3, DataType::Decimal128(12, 3))]
        #[case(
            "timestamp with time zone",
            3,
            0,
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()))
        )]
        #[case("varchar", 2147483647, 0, DataType::Utf8)]
        #[case("array", 0, 0, DataType::Utf8)]
        fn test_maps_athena_types_to_arrow_types(
            #[case] type_name: &str,
            #[case] precision: i32,
            #[case] scale: i32,
            #[case] expected: DataType,
        ) {
            let schema = fetch_schema(vec![column(type_name, precision, scale)]);

            assert_that!(schema.field(0).data_type(), eq(&expected));
        }

        #[rstest]
        #[case("boolean", 0, 0, "BOOLEAN")]
        #[case("integer", 10, 0, "INTEGER")]
        #[case("float", 17, 0, "FLOAT")]
        #[case("real", 0, 0, "FLOAT")]
        #[case("decimal", 12, 3, "DECIMAL(12,3)")]
        #[case("timestamp with time zone", 3, 0, "TIMESTAMP WITH TIME ZONE")]
        #[case("varchar", 2147483647, 0, "VARCHAR")]
        #[case("array", 0, 0, "ARRAY")]
        fn test_records_the_canonical_athena_type_in_field_metadata(
            #[case] type_name: &str,
            #[case] precision: i32,
            #[case] scale: i32,
            #[case] expected: &str,
        ) {
            let schema = fetch_schema(vec![column(type_name, precision, scale)]);

            assert_that!(
                schema.field(0).metadata().get("ATHENA:type"),
                some(eq(expected))
            );
        }

        #[test]
        fn test_marks_every_field_nullable() {
            let schema = fetch_schema(vec![column("boolean", 0, 0), column("varchar", 0, 0)]);

            assert_that!(
                schema.fields(),
                each(predicate(|f: &arrow_schema::FieldRef| f.is_nullable()))
            );
        }
    }

    mod decimal_appender {
        use super::*;
        use adbc_core::error::{Error, Status};
        use arrow_array::Decimal128Array;
        use aws_sdk_athena::types::Datum;

        fn decode_decimal(literal: &str, scale: i8) -> adbc_core::error::Result<i128> {
            let mut appender = DecimalAppender::new(38, scale);
            appender.append(&Datum::builder().var_char_value(literal).build())?;
            let array = appender.finish()?;
            Ok(array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap()
                .value(0))
        }

        #[test]
        fn test_truncates_a_fraction_longer_than_the_scale() {
            let decoded = decode_decimal(&format!("1.{}", "0".repeat(128)), 2);

            assert_that!(decoded, ok(eq(&100)));
        }

        #[rstest]
        #[case::non_digit_characters("1.\u{e9}\u{e9}", 1)]
        #[case::negative_scale("120", -1)]
        fn test_rejects_a_malformed_literal_or_scale(#[case] literal: &str, #[case] scale: i8) {
            let decoded = decode_decimal(literal, scale);

            assert_that!(decoded, err(field!(&Error.status, eq(Status::Internal))));
        }
    }

    mod next {
        use super::*;
        use aws_sdk_athena::types::{Datum, Row};
        use aws_smithy_mocks::RuleMode;
        use tokio::runtime::Runtime;

        fn row(values: &[&str]) -> Row {
            let data = values
                .iter()
                .map(|v| Datum::builder().var_char_value(*v).build())
                .collect();
            Row::builder().set_data(Some(data)).build()
        }

        fn results_page(rows: Vec<Row>) -> GetQueryResultsOutput {
            let metadata = ResultSetMetadata::builder()
                .column_info(column("varchar", 0, 0))
                .build();
            let result_set = ResultSet::builder()
                .result_set_metadata(metadata)
                .set_rows(Some(rows))
                .build();
            GetQueryResultsOutput::builder()
                .result_set(result_set)
                .build()
        }

        fn offline_reader(data_rows: Vec<Row>) -> (Runtime, AthenaBatchReader) {
            let metadata_page = mock!(Client::get_query_results)
                .match_requests(|request| request.max_results() == Some(1))
                .then_output(|| results_page(vec![]));
            let data_page = mock!(Client::get_query_results).then_output(move || {
                let mut rows = vec![row(&["c"])];
                rows.extend(data_rows.clone());
                results_page(rows)
            });
            let client = mock_client!(
                aws_sdk_athena,
                RuleMode::Sequential,
                [&metadata_page, &data_page]
            );
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap();
            let reader = AthenaBatchReader::try_new(
                client,
                "query-1".to_string(),
                rt.handle().clone(),
                1000,
                CancellationToken::new(),
            )
            .unwrap();
            (rt, reader)
        }

        #[test]
        fn test_reads_a_row_that_matches_the_result_columns() {
            let (_rt, mut reader) = offline_reader(vec![row(&["v"])]);

            let batch = reader.next();

            assert_that!(batch.map(|b| b.map(|b| b.num_rows())), some(ok(eq(&1))));
        }

        #[test]
        fn test_ignores_cells_beyond_the_result_columns() {
            let (_rt, mut reader) = offline_reader(vec![row(&["v", "extra"])]);

            let batch = reader.next();

            assert_that!(
                batch.map(|b| b.map(|b| (b.num_columns(), b.num_rows()))),
                some(ok(eq(&(1, 1))))
            );
        }
    }
}
