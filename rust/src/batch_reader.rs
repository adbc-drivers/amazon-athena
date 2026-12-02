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

use crate::column_types::ColumnType;
use crate::engine::ResultDecoding;
use crate::error::ErrorHelper;
use adbc_core::error::Result;
use arrow_array::types::{Decimal128Type, validate_decimal_precision_and_scale};
use arrow_array::{
    Array, ArrowPrimitiveType, BinaryArray, BooleanArray, PrimitiveArray, RecordBatch,
    RecordBatchReader, StringArray,
};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use aws_sdk_athena::Client;
use aws_sdk_athena::config::http::HttpResponse;
use aws_sdk_athena::error::SdkError;
use aws_sdk_athena::operation::get_query_results::{GetQueryResultsError, GetQueryResultsOutput};
use aws_sdk_athena::types::{ColumnInfo, Datum};
use driverbase::error::ErrorHelper as _;
use std::sync::Arc;
use std::time::Instant;
use tokio::runtime::Handle;
use tokio_util::sync::CancellationToken;

pub(crate) trait CellDecoder {
    fn append(&mut self, datum: &Datum) -> Result<()>;
    fn finish(&mut self) -> Result<Arc<dyn Array>>;
}

type CellParser<N> = Box<dyn Fn(&str) -> Result<N> + Send>;

pub(crate) struct PrimitiveAppender<T: ArrowPrimitiveType> {
    values: Vec<Option<T::Native>>,
    data_type: DataType,
    parse: CellParser<T::Native>,
}

impl<T: ArrowPrimitiveType> PrimitiveAppender<T> {
    pub(crate) fn new(
        data_type: DataType,
        parse: impl Fn(&str) -> Result<T::Native> + Send + 'static,
    ) -> Self {
        Self {
            values: Vec::new(),
            data_type,
            parse: Box::new(parse),
        }
    }
}

impl<T: ArrowPrimitiveType> CellDecoder for PrimitiveAppender<T> {
    fn append(&mut self, datum: &Datum) -> Result<()> {
        let value = datum.var_char_value().map(&self.parse).transpose()?;
        self.values.push(value);
        Ok(())
    }

    fn finish(&mut self) -> Result<Arc<dyn Array>> {
        let array: PrimitiveArray<T> = std::mem::take(&mut self.values).into_iter().collect();
        Ok(Arc::new(array.with_data_type(self.data_type.clone())))
    }
}

pub(crate) struct DecimalAppender {
    cells: PrimitiveAppender<Decimal128Type>,
    precision: u8,
    scale: i8,
}

impl DecimalAppender {
    pub(crate) fn new(precision: u8, scale: i8) -> Self {
        Self {
            cells: PrimitiveAppender::new(DataType::Decimal128(precision, scale), move |text| {
                scaled_integer(text, scale)
            }),
            precision,
            scale,
        }
    }
}

impl CellDecoder for DecimalAppender {
    fn append(&mut self, datum: &Datum) -> Result<()> {
        self.cells.append(datum)
    }

    fn finish(&mut self) -> Result<Arc<dyn Array>> {
        validate_decimal_precision_and_scale::<Decimal128Type>(self.precision, self.scale)
            .map_err(|e| {
                ErrorHelper::invalid_data()
                    .context("build decimal array")
                    .message(format!("{e}"))
                    .to_adbc()
            })?;
        self.cells.finish()
    }
}

fn scaled_integer(text: &str, scale: i8) -> Result<i128> {
    let (sign, unsigned) = match text.strip_prefix('-') {
        Some(unsigned) => ("-", unsigned),
        None => ("", text),
    };
    let (int_part, frac_part) = unsigned.split_once('.').unwrap_or((unsigned, ""));

    let mut digits = String::from(int_part);
    digits.push_str(frac_part);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(decimal_error(format!("invalid decimal literal {text:?}")));
    }

    let scale = usize::try_from(scale).map_err(|e| decimal_error(e.to_string()))?;
    let current_scale = frac_part.len();
    if current_scale < scale {
        digits.push_str(&"0".repeat(scale - current_scale));
    } else {
        digits.truncate(digits.len() - (current_scale - scale));
    }

    format!("{sign}{digits}")
        .parse::<i128>()
        .map_err(|e| decimal_error(e.to_string()))
}

fn decimal_error(message: String) -> adbc_core::error::Error {
    ErrorHelper::invalid_data()
        .context("parse decimal value")
        .message(message)
        .to_adbc()
}

pub(crate) struct BooleanAppender {
    values: Vec<Option<bool>>,
    parse: CellParser<bool>,
}

impl BooleanAppender {
    pub(crate) fn new(parse: impl Fn(&str) -> Result<bool> + Send + 'static) -> Self {
        Self {
            values: Vec::new(),
            parse: Box::new(parse),
        }
    }
}

impl CellDecoder for BooleanAppender {
    fn append(&mut self, datum: &Datum) -> Result<()> {
        let value = datum.var_char_value().map(&self.parse).transpose()?;
        self.values.push(value);
        Ok(())
    }

    fn finish(&mut self) -> Result<Arc<dyn Array>> {
        let array = BooleanArray::from(std::mem::take(&mut self.values));
        Ok(Arc::new(array))
    }
}

pub(crate) struct StringAppender {
    values: Vec<Option<String>>,
}

impl StringAppender {
    pub(crate) fn new() -> Self {
        Self { values: Vec::new() }
    }
}

impl CellDecoder for StringAppender {
    fn append(&mut self, datum: &Datum) -> Result<()> {
        self.values.push(datum.var_char_value().map(str::to_string));
        Ok(())
    }

    fn finish(&mut self) -> Result<Arc<dyn Array>> {
        let array = StringArray::from(std::mem::take(&mut self.values));
        Ok(Arc::new(array))
    }
}

pub(crate) struct BinaryAppender {
    values: Vec<Option<Vec<u8>>>,
    decode: fn(&str) -> Result<Vec<u8>>,
}

impl BinaryAppender {
    pub(crate) fn new(decode: fn(&str) -> Result<Vec<u8>>) -> Self {
        Self {
            values: Vec::new(),
            decode,
        }
    }
}

impl CellDecoder for BinaryAppender {
    fn append(&mut self, datum: &Datum) -> Result<()> {
        let value = datum.var_char_value().map(self.decode).transpose()?;
        self.values.push(value);
        Ok(())
    }

    fn finish(&mut self) -> Result<Arc<dyn Array>> {
        let refs: Vec<Option<&[u8]>> = self.values.iter().map(|o| o.as_deref()).collect();
        let array = BinaryArray::from(refs);
        self.values.clear();
        Ok(Arc::new(array))
    }
}

fn decode_columns(
    decoding: &dyn ResultDecoding,
    columns: &[ColumnInfo],
) -> (SchemaRef, Vec<Box<dyn CellDecoder + Send>>) {
    let (fields, cells): (Vec<Field>, Vec<_>) = columns
        .iter()
        .map(|column| {
            let decoder = decoding.column_decoder(&ColumnType::from(column));
            (
                Field::new(column.name(), decoder.data_type, true).with_metadata(decoder.metadata),
                decoder.cells,
            )
        })
        .unzip();
    (Arc::new(Schema::new(fields)), cells)
}

pub(crate) async fn fetch_result_set_schema(
    client: &Client,
    query_id: &str,
    result_decoding: &dyn ResultDecoding,
) -> Result<SchemaRef> {
    let metadata = fetch_result_set_metadata(client, query_id).await?;
    Ok(decode_columns(result_decoding, metadata.column_info()).0)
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

/// Rows requested per `GetQueryResults` call: the most Athena returns.
const MAX_RESULTS_PER_PAGE: i32 = 1000;

/// Returns `true` when the first row of the first result page merely repeats
/// the column labels. Athena's `GetQueryResults` prepends such a header row for
/// most queries but omits it for statements whose first row is already data,
/// such as `SHOW` and `DESCRIBE`; comparing against the result-set metadata
/// keeps the first data row of a header-less result.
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
    cells: Vec<Box<dyn CellDecoder + Send>>,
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
        result_decoding: &dyn ResultDecoding,
        cancel_token: CancellationToken,
    ) -> Result<Self> {
        let metadata = rt_handle.block_on(fetch_result_set_metadata(&client, &query_id))?;
        let columns = metadata.column_info();
        let column_labels = columns
            .iter()
            .map(|column| column.label().unwrap_or_else(|| column.name()).to_string())
            .collect();
        let (schema, cells) = decode_columns(result_decoding, columns);

        Ok(Self {
            client,
            query_id,
            rt_handle,
            schema,
            cells,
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
        let max_results = MAX_RESULTS_PER_PAGE;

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
            for (cell, datum) in self.cells.iter_mut().zip(data) {
                if let Err(e) = cell.append(datum) {
                    return Some(Err(ArrowError::ExternalError(Box::new(e))));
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
            .cells
            .iter_mut()
            .map(|a| a.finish())
            .collect::<Result<Vec<_>>>()
        {
            Ok(a) => a,
            Err(e) => return Some(Err(ArrowError::ExternalError(Box::new(e)))),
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
pub(crate) mod test_support {
    use aws_sdk_athena::types::ColumnInfo;

    pub(crate) fn column(type_name: &str, precision: i32, scale: i32) -> ColumnInfo {
        ColumnInfo::builder()
            .name("c")
            .r#type(type_name)
            .precision(precision)
            .scale(scale)
            .build()
            .expect("column info fixture")
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::column;
    use super::*;
    use crate::engine::EngineProfile;
    use crate::results::ResultStorage;
    use arrow_schema::DataType;
    use aws_sdk_athena::operation::get_query_results::GetQueryResultsOutput;
    use aws_sdk_athena::types::{ColumnInfo, ResultSet, ResultSetMetadata};
    use aws_smithy_mocks::{mock, mock_client};
    use googletest::prelude::*;
    use rstest::rstest;
    use std::collections::HashMap;

    fn result_decoding(version_string: &str) -> &'static dyn ResultDecoding {
        EngineProfile::from_version_string(version_string)
            .unwrap_or_else(|| panic!("{version_string} is not a recognized engine"))
            .result_decoding(ResultStorage::CustomerBucket)
    }

    fn trino_result_decoding() -> &'static dyn ResultDecoding {
        result_decoding("Athena engine version 3")
    }

    mod fetch_result_set_schema {
        use super::*;

        fn fetch_schema(columns: Vec<ColumnInfo>) -> SchemaRef {
            fetch_schema_through(trino_result_decoding(), columns)
        }

        fn fetch_schema_through(
            decoding: &'static dyn ResultDecoding,
            columns: Vec<ColumnInfo>,
        ) -> SchemaRef {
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
                .expect("runtime");
            rt.block_on(fetch_result_set_schema(&client, "query-1", decoding))
                .expect("fetch_result_set_schema")
        }

        #[rstest]
        #[case("integer", 10, 0, DataType::Int32)]
        #[case("decimal", 12, 3, DataType::Decimal128(12, 3))]
        fn test_types_each_field_through_the_result_decoding(
            #[case] type_name: &str,
            #[case] precision: i32,
            #[case] scale: i32,
            #[case] expected: DataType,
        ) {
            let schema = fetch_schema(vec![column(type_name, precision, scale)]);

            assert_that!(schema.field(0).data_type(), eq(&expected));
        }

        #[rstest]
        #[case::trino_decimal(
            "Athena engine version 3",
            "decimal",
            12,
            3,
            &[("type", "DECIMAL"), ("type_details", "DECIMAL(12,3)"), ("type_precision", "12"), ("type_scale", "3")]
        )]
        #[case::trino_binary(
            "Athena engine version 3",
            "binary",
            0,
            0,
            &[("type", "VARBINARY"), ("type_details", "VARBINARY")]
        )]
        #[case::trino_real(
            "Athena engine version 3",
            "real",
            0,
            0,
            &[("type", "FLOAT"), ("type_details", "FLOAT")]
        )]
        #[case::trino_nested(
            "Athena engine version 3",
            "array",
            0,
            0,
            &[("type", "ARRAY"), ("type_details", "ARRAY")]
        )]
        #[case::duckdb_decimal(
            "DuckDB",
            "DECIMAL(18,3)",
            18,
            3,
            &[("type", "DECIMAL"), ("type_details", "DECIMAL(18,3)"), ("type_precision", "18"), ("type_scale", "3")]
        )]
        #[case::duckdb_list(
            "DuckDB",
            "INTEGER[]",
            0,
            0,
            &[("type", "ARRAY"), ("type_details", "INTEGER[]")]
        )]
        #[case::duckdb_struct(
            "DuckDB",
            "STRUCT(a INTEGER, b VARCHAR)",
            0,
            0,
            &[("type", "STRUCT"), ("type_details", "STRUCT(a INTEGER, b VARCHAR)")]
        )]
        #[case::duckdb_decimal_list(
            "DuckDB",
            "DECIMAL(18,3)[]",
            18,
            3,
            &[("type", "ARRAY"), ("type_details", "DECIMAL(18,3)[]")]
        )]
        #[case::duckdb_decimal_without_column_precision(
            "DuckDB",
            "DECIMAL(18,3)",
            0,
            0,
            &[("type", "DECIMAL"), ("type_details", "DECIMAL(18,3)"), ("type_precision", "18"), ("type_scale", "3")]
        )]
        fn test_records_the_stream_field_metadata_for_each_column(
            #[case] engine: &str,
            #[case] type_name: &str,
            #[case] precision: i32,
            #[case] scale: i32,
            #[case] expected: &[(&str, &str)],
        ) {
            let schema = fetch_schema_through(
                result_decoding(engine),
                vec![column(type_name, precision, scale)],
            );

            let expected: HashMap<String, String> = expected
                .iter()
                .map(|(key, value)| (format!("ATHENA:{key}"), value.to_string()))
                .collect();
            assert_that!(schema.field(0).metadata(), eq(&expected));
        }

        #[test]
        fn test_marks_every_field_nullable() {
            let schema = fetch_schema(vec![column("boolean", 0, 0), column("varchar", 0, 0)]);

            assert_that!(
                schema.fields(),
                all!(
                    len(eq(2)),
                    each(predicate(|f: &arrow_schema::FieldRef| f.is_nullable()))
                )
            );
        }
    }

    mod next {
        use super::*;
        use adbc_core::error::{Error, Status};
        use arrow_array::cast::AsArray;
        use arrow_array::types::Decimal128Type;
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

        fn results_page(column: ColumnInfo, rows: Vec<Row>) -> GetQueryResultsOutput {
            let metadata = ResultSetMetadata::builder().column_info(column).build();
            let result_set = ResultSet::builder()
                .result_set_metadata(metadata)
                .set_rows(Some(rows))
                .build();
            GetQueryResultsOutput::builder()
                .result_set(result_set)
                .build()
        }

        fn offline_reader(column: ColumnInfo, data_rows: Vec<Row>) -> (Runtime, AthenaBatchReader) {
            let metadata_column = column.clone();
            let metadata_page = mock!(Client::get_query_results)
                .match_requests(|request| request.max_results() == Some(1))
                .then_output(move || results_page(metadata_column.clone(), vec![]));
            let data_page = mock!(Client::get_query_results).then_output(move || {
                let mut rows = vec![row(&["c"])];
                rows.extend(data_rows.clone());
                results_page(column.clone(), rows)
            });
            let client = mock_client!(
                aws_sdk_athena,
                RuleMode::Sequential,
                [&metadata_page, &data_page]
            );
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .expect("runtime");
            let reader = AthenaBatchReader::try_new(
                client,
                "query-1".to_string(),
                rt.handle().clone(),
                trino_result_decoding(),
                CancellationToken::new(),
            )
            .expect("try_new");
            (rt, reader)
        }

        fn batch_of_one_cell(
            column: ColumnInfo,
            literal: &str,
        ) -> Option<std::result::Result<RecordBatch, ArrowError>> {
            let (_rt, mut reader) = offline_reader(column, vec![row(&[literal])]);
            reader.next()
        }

        fn decoded_decimal(column: ColumnInfo, literal: &str) -> Option<String> {
            batch_of_one_cell(column, literal)
                .and_then(|batch| batch.ok())
                .map(|batch| {
                    batch
                        .column(0)
                        .as_primitive::<Decimal128Type>()
                        .value_as_string(0)
                })
        }

        #[test]
        fn test_reads_a_row_that_matches_the_result_columns() {
            let (_rt, mut reader) = offline_reader(column("varchar", 0, 0), vec![row(&["v"])]);

            let batch = reader.next();

            assert_that!(batch.map(|b| b.map(|b| b.num_rows())), some(ok(eq(&1))));
        }

        #[test]
        fn test_ignores_cells_beyond_the_result_columns() {
            let (_rt, mut reader) =
                offline_reader(column("varchar", 0, 0), vec![row(&["v", "extra"])]);

            let batch = reader.next();

            assert_that!(
                batch.map(|b| b.map(|b| (b.num_columns(), b.num_rows()))),
                some(ok(eq(&(1, 1))))
            );
        }

        #[test]
        fn test_keeps_the_decoder_error_status_through_the_reader() {
            let batch = batch_of_one_cell(column("date", 0, 0), "tomorrow");

            let status = batch.map(|batch| {
                batch.map_err(|e| match e {
                    ArrowError::ExternalError(source) => {
                        source.downcast::<Error>().ok().map(|driver| driver.status)
                    }
                    _ => None,
                })
            });
            assert_that!(status, some(err(some(eq(&Status::InvalidData)))));
        }

        #[test]
        fn test_decodes_a_decimal_cell_at_the_column_scale() {
            let decoded = decoded_decimal(column("decimal", 38, 10), "12345.6789");

            assert_that!(decoded, some(eq("12345.6789000000")));
        }

        #[test]
        fn test_truncates_a_decimal_fraction_longer_than_the_scale() {
            let decoded =
                decoded_decimal(column("decimal", 38, 2), &format!("1.{}", "0".repeat(128)));

            assert_that!(decoded, some(eq("1.00")));
        }

        #[rstest]
        #[case::non_digit_characters("1.\u{e9}\u{e9}", 1)]
        #[case::negative_scale("120", -1)]
        #[case::empty("", 3)]
        #[case::sign_only("-", 3)]
        #[case::two_dots("1.2.3", 3)]
        fn test_fails_the_batch_on_a_malformed_decimal_literal_or_scale(
            #[case] literal: &str,
            #[case] scale: i32,
        ) {
            let batch = batch_of_one_cell(column("decimal", 38, scale), literal);

            assert_that!(
                batch,
                some(err(displays_as(contains_substring("parse decimal value"))))
            );
        }
    }

    mod header_detection {
        use super::*;
        use aws_sdk_athena::types::{Datum, Row};
        use aws_smithy_mocks::RuleMode;
        use tokio::runtime::Runtime;

        fn row(values: &[&str]) -> Row {
            let data = values
                .iter()
                .map(|value| Datum::builder().var_char_value(*value).build())
                .collect();
            Row::builder().set_data(Some(data)).build()
        }

        fn page(
            column: ColumnInfo,
            rows: Vec<Row>,
            next_token: Option<&str>,
        ) -> GetQueryResultsOutput {
            let metadata = ResultSetMetadata::builder().column_info(column).build();
            let result_set = ResultSet::builder()
                .result_set_metadata(metadata)
                .set_rows(Some(rows))
                .build();
            let mut output = GetQueryResultsOutput::builder().result_set(result_set);
            if let Some(token) = next_token {
                output = output.next_token(token);
            }
            output.build()
        }

        fn reader_over_pages(
            column: ColumnInfo,
            pages: Vec<Vec<Row>>,
        ) -> (Runtime, AthenaBatchReader) {
            let metadata_column = column.clone();
            let metadata_page = mock!(Client::get_query_results)
                .match_requests(|request| request.max_results() == Some(1))
                .then_output(move || page(metadata_column.clone(), vec![], None));
            let last = pages.len().saturating_sub(1);
            let mut data = mock!(Client::get_query_results).sequence();
            for (index, rows) in pages.into_iter().enumerate() {
                let column = column.clone();
                data = data.output(move || {
                    let token = (index < last).then(|| format!("page-{index}"));
                    page(column.clone(), rows.clone(), token.as_deref())
                });
            }
            let data = data.build();
            let client = mock_client!(
                aws_sdk_athena,
                RuleMode::Sequential,
                [&metadata_page, &data]
            );
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .expect("runtime");
            let reader = AthenaBatchReader::try_new(
                client,
                "query-1".to_string(),
                rt.handle().clone(),
                trino_result_decoding(),
                CancellationToken::new(),
            )
            .expect("try_new");
            (rt, reader)
        }

        fn row_count(
            batch: Option<std::result::Result<RecordBatch, ArrowError>>,
        ) -> Option<std::result::Result<usize, ArrowError>> {
            batch.map(|result| result.map(|batch| batch.num_rows()))
        }

        #[test]
        fn test_skips_the_first_row_when_it_repeats_the_column_labels() {
            let (_rt, mut reader) = reader_over_pages(
                column("varchar", 0, 0),
                vec![vec![row(&["c"]), row(&["v1"]), row(&["v2"])]],
            );

            let batch = reader.next();

            assert_that!(row_count(batch), some(ok(eq(&2))));
        }

        #[test]
        fn test_keeps_the_first_row_when_it_is_not_a_header() {
            let (_rt, mut reader) = reader_over_pages(
                column("varchar", 0, 0),
                vec![vec![row(&["my_table"]), row(&["other_table"])]],
            );

            let batch = reader.next();

            assert_that!(row_count(batch), some(ok(eq(&2))));
        }

        #[test]
        fn test_keeps_a_data_row_equal_to_the_labels_following_the_header() {
            let (_rt, mut reader) = reader_over_pages(
                column("varchar", 0, 0),
                vec![vec![row(&["c"]), row(&["c"])]],
            );

            let batch = reader.next();

            assert_that!(row_count(batch), some(ok(eq(&1))));
        }

        #[test]
        fn test_does_not_skip_the_first_row_of_a_later_page() {
            let (_rt, mut reader) = reader_over_pages(
                column("varchar", 0, 0),
                vec![
                    vec![row(&["c"]), row(&["v1"])],
                    vec![row(&["c"]), row(&["v2"])],
                ],
            );

            let first = row_count(reader.next());
            let second = row_count(reader.next());

            assert_that!(first, some(ok(eq(&1))));
            assert_that!(second, some(ok(eq(&2))));
        }

        #[test]
        fn test_returns_no_rows_for_an_empty_result() {
            let (_rt, mut reader) = reader_over_pages(column("varchar", 0, 0), vec![vec![]]);

            let batch = reader.next();

            assert_that!(batch, none());
        }
    }
}
