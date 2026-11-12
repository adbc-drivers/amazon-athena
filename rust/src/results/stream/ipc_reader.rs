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

use super::ResultStreamClient;
use crate::batch_reader::canonical_type_name;
use crate::error::ErrorHelper;
use adbc_core::error::Result;
use arrow_array::{RecordBatch, RecordBatchOptions, RecordBatchReader};
use arrow_cast::cast;
use arrow_ipc::reader::StreamReader;
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use aws_smithy_types::byte_stream::ByteStream;
use bytes::Bytes;
use driverbase::error::ErrorHelper as _;
use std::collections::HashMap;
use std::io::Read;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Handle;
use tokio_util::sync::CancellationToken;

type ArrowResult<T> = std::result::Result<T, ArrowError>;

const ATHENA_TYPE_KEY: &str = "ATHENA:type";
const TYPE_DETAILS_KEY: &str = "ATHENA:type_details";
const EXTENSION_NAME_KEY: &str = "ARROW:extension:name";
const BOOL8: &str = "arrow.bool8";

pub(super) struct IpcReader<R: Read> {
    inner: StreamReader<R>,
    schema: SchemaRef,
    finished: bool,
}

impl<R: Read> IpcReader<R> {
    fn try_new(reader: R) -> Result<Self> {
        let inner = StreamReader::try_new(reader, None)
            .map_err(|e| recover_driver_error(e).unwrap_or_else(|e| schema_error(e.to_string())))?;
        let schema = inner.schema();
        let fields = schema
            .fields()
            .iter()
            .map(|field| athena_field(field))
            .collect::<Result<Vec<Field>>>()?;
        let rewritten = Schema::new_with_metadata(fields, schema.metadata().clone());
        Ok(Self {
            inner,
            schema: Arc::new(rewritten),
            finished: false,
        })
    }

    fn athena_batch(&self, batch: RecordBatch) -> ArrowResult<RecordBatch> {
        let columns = batch
            .columns()
            .iter()
            .zip(self.schema.fields())
            .map(|(column, field)| {
                if column.data_type() == field.data_type() {
                    Ok(Arc::clone(column))
                } else {
                    cast(column, field.data_type())
                }
            })
            .collect::<ArrowResult<Vec<_>>>()?;
        RecordBatch::try_new_with_options(
            self.schema.clone(),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
        )
    }
}

impl IpcReader<StreamBody> {
    pub(super) fn connect(
        rt: Handle,
        client: &ResultStreamClient,
        query_id: &str,
        stall_timeout: Duration,
        cancel_token: CancellationToken,
    ) -> Result<Self> {
        let chunks = rt.block_on(async {
            tokio::select! {
                biased;
                _ = cancel_token.cancelled() => Err(ErrorHelper::cancelled()
                    .context("call GetQueryResultStream")
                    .message("cancelled")
                    .to_adbc()),
                outcome = client.get_query_result_stream(query_id) => outcome,
            }
        })?;
        Self::try_new(StreamBody {
            rt,
            cancel_token,
            stall_timeout,
            chunks,
            pending: Bytes::new(),
        })
    }
}

impl<R: Read> Iterator for IpcReader<R> {
    type Item = ArrowResult<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        let item = self
            .inner
            .next()?
            .map_err(|e| match recover_driver_error(e) {
                Ok(driver) => ArrowError::ExternalError(Box::new(driver)),
                Err(arrow) => arrow,
            })
            .and_then(|batch| self.athena_batch(batch));
        self.finished = item.is_err();
        Some(item)
    }
}

impl<R: Read> RecordBatchReader for IpcReader<R> {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

fn athena_field(field: &Field) -> Result<Field> {
    let details = field
        .metadata()
        .get(TYPE_DETAILS_KEY)
        .filter(|details| !details.is_empty())
        .ok_or_else(|| {
            schema_error(format!(
                "field {:?} is missing the required {TYPE_DETAILS_KEY} metadata",
                field.name()
            ))
        })?;
    let decoded = decoded_field(field)?.unwrap_or_else(|| field.clone());
    let metadata: HashMap<String, String> = decoded
        .metadata()
        .iter()
        .filter(|(key, _)| !key.starts_with("ATHENA:"))
        .map(|(key, value)| (key.clone(), value.clone()))
        .chain(std::iter::once((
            ATHENA_TYPE_KEY.to_string(),
            canonical_type_name(details),
        )))
        .collect();
    Ok(decoded.with_metadata(metadata))
}

fn decoded_field(field: &Field) -> Result<Option<Field>> {
    if field.metadata().get(EXTENSION_NAME_KEY).map(String::as_str) == Some(BOOL8) {
        let storage = match field.data_type() {
            DataType::Dictionary(_, values) => values.as_ref(),
            other => other,
        };
        if storage != &DataType::Int8 {
            return Err(schema_error(format!(
                "field {:?} is tagged {BOOL8} on {:?} storage, not Int8",
                field.name(),
                field.data_type()
            )));
        }
        let metadata = field
            .metadata()
            .iter()
            .filter(|(key, _)| !key.starts_with("ARROW:extension:"))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        return Ok(Some(
            field
                .clone()
                .with_data_type(DataType::Boolean)
                .with_metadata(metadata),
        ));
    }
    let children = match field.data_type() {
        DataType::List(item) => decoded_field(item)?.map(|item| DataType::List(Arc::new(item))),
        DataType::LargeList(item) => {
            decoded_field(item)?.map(|item| DataType::LargeList(Arc::new(item)))
        }
        DataType::FixedSizeList(item, size) => {
            decoded_field(item)?.map(|item| DataType::FixedSizeList(Arc::new(item), *size))
        }
        DataType::Map(entries, sorted) => {
            decoded_field(entries)?.map(|entries| DataType::Map(Arc::new(entries), *sorted))
        }
        DataType::Struct(members) => {
            let decoded = members
                .iter()
                .map(|member| decoded_field(member))
                .collect::<Result<Vec<_>>>()?;
            decoded.iter().any(Option::is_some).then(|| {
                DataType::Struct(
                    members
                        .iter()
                        .zip(decoded)
                        .map(|(member, decoded)| {
                            decoded.map(Arc::new).unwrap_or_else(|| Arc::clone(member))
                        })
                        .collect(),
                )
            })
        }
        _ => None,
    };
    Ok(children.map(|data_type| field.clone().with_data_type(data_type)))
}

fn schema_error(message: String) -> adbc_core::error::Error {
    ErrorHelper::io()
        .context("read query result stream schema")
        .message(message)
        .to_adbc()
}

fn message_with_causes(error: &dyn std::error::Error) -> String {
    std::iter::successors(Some(error), |e| e.source())
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(": ")
}

fn recover_driver_error(e: ArrowError) -> ArrowResult<adbc_core::error::Error> {
    match e {
        ArrowError::IoError(_, io) => io
            .downcast::<adbc_core::error::Error>()
            .map_err(|io| ArrowError::IoError(io.to_string(), io)),
        other => Err(other),
    }
}

pub(super) struct StreamBody {
    rt: Handle,
    cancel_token: CancellationToken,
    stall_timeout: Duration,
    chunks: ByteStream,
    pending: Bytes,
}

impl StreamBody {
    async fn next_chunk(&mut self) -> Result<Option<Bytes>> {
        tokio::select! {
            biased;
            _ = self.cancel_token.cancelled() => Err(ErrorHelper::cancelled()
                .context("read query result stream")
                .message("cancelled")
                .to_adbc()),
            chunk = tokio::time::timeout(self.stall_timeout, self.chunks.next()) => match chunk {
                Err(_) => Err(ErrorHelper::timeout()
                    .context("read query result stream")
                    .message(format!("no bytes for {} s", self.stall_timeout.as_secs_f64()))
                    .to_adbc()),
                Ok(None) => Ok(None),
                Ok(Some(Ok(chunk))) => Ok(Some(chunk)),
                Ok(Some(Err(e))) => Err(ErrorHelper::io()
                    .context("read query result stream")
                    .message(message_with_causes(&e))
                    .to_adbc()),
            },
        }
    }
}

impl Read for StreamBody {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        while self.pending.is_empty() {
            match self
                .rt
                .clone()
                .block_on(self.next_chunk())
                .map_err(std::io::Error::other)?
            {
                Some(chunk) => self.pending = chunk,
                None => return Ok(0),
            }
        }
        let n = buf.len().min(self.pending.len());
        buf[..n].copy_from_slice(&self.pending.split_to(n));
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{ARROW_STREAM_CONTENT_TYPE, ResultStreamClient};
    use super::*;
    use adbc_core::error::Error as AdbcError;
    use adbc_core::error::{Result, Status};
    use arrow_array::builder::{Int8Builder, Int16Builder, Int32Builder, ListBuilder, MapBuilder};
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int32Type, TimestampNanosecondType};
    use arrow_array::{
        Array, ArrayRef, BinaryArray, BooleanArray, Decimal128Array, DictionaryArray,
        FixedSizeBinaryArray, Int8Array, Int16Array, Int32Array, NullArray, RecordBatchOptions,
        StringArray, StructArray, TimestampMicrosecondArray, TimestampNanosecondArray,
    };
    use arrow_ipc::CompressionType;
    use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
    use arrow_schema::{DataType, Field, Fields, IntervalUnit, Schema, TimeUnit};
    use aws_credential_types::Credentials;
    use aws_credential_types::provider::SharedCredentialsProvider;
    use aws_sdk_athena::config::{BehaviorVersion, Region};
    use aws_smithy_http_client::test_util::{ReplayEvent, StaticReplayClient};
    use aws_smithy_runtime_api::client::http::HttpClient;
    use aws_smithy_types::body::SdkBody;
    use googletest::prelude::*;
    use rstest::{fixture, rstest};
    use std::collections::HashMap;
    use std::io::{BufRead, BufReader, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::Arc;
    use std::sync::mpsc::{Receiver, Sender, channel};
    use std::thread;
    use std::time::Duration;
    use tokio::runtime::Runtime;

    type OpenedStream = (Runtime, IpcReader<StreamBody>);

    fn offline_answer(
        status: u16,
        headers: &[(&str, &str)],
        body: Bytes,
        content_length: usize,
    ) -> ReplayEvent {
        let request = http::Request::builder()
            .uri("https://athena.test/query-executions/q/result-stream")
            .body(SdkBody::empty())
            .unwrap_or_else(|e| panic!("invalid test request: {e}"));
        let mut response = http::Response::builder()
            .status(status)
            .header("content-length", content_length.to_string());
        for (name, value) in headers {
            response = response.header(*name, *value);
        }
        let response = response
            .body(SdkBody::from(body))
            .unwrap_or_else(|e| panic!("invalid test response: {e}"));
        ReplayEvent::new(request, response)
    }

    fn offline_service_stub(answers: Vec<ReplayEvent>) -> StaticReplayClient {
        StaticReplayClient::new(answers)
    }

    fn offline_arrow_service_stub(body: Bytes) -> StaticReplayClient {
        offline_service_stub(vec![offline_answer(
            200,
            &[("content-type", ARROW_STREAM_CONTENT_TYPE)],
            body.clone(),
            body.len(),
        )])
    }

    fn offline_credentials() -> SharedCredentialsProvider {
        SharedCredentialsProvider::new(Credentials::new("key", "secret", None, None, "test"))
    }

    fn runtime() -> Runtime {
        // A worker thread must drive the connection while the consumer thread blocks in read.
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap_or_else(|e| panic!("could not build test runtime: {e}"))
    }

    fn offline_sdk_config(
        http_client: Option<impl HttpClient + 'static>,
    ) -> aws_sdk_athena::Config {
        let mut config = aws_sdk_athena::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"));
        if let Some(http_client) = http_client {
            config = config.http_client(http_client);
        }
        config.build()
    }

    fn open_at(
        endpoint: &str,
        stall_timeout: Duration,
        cancel_token: CancellationToken,
    ) -> (Runtime, Result<IpcReader<StreamBody>>) {
        open_with(
            endpoint,
            offline_sdk_config(None::<StaticReplayClient>),
            stall_timeout,
            cancel_token,
        )
    }

    fn open(client: &StaticReplayClient) -> (Runtime, Result<IpcReader<StreamBody>>) {
        open_with(
            "https://athena.test",
            offline_sdk_config(Some(client.clone())),
            Duration::from_secs(30),
            CancellationToken::new(),
        )
    }

    fn open_with(
        endpoint: &str,
        sdk: aws_sdk_athena::Config,
        stall_timeout: Duration,
        cancel_token: CancellationToken,
    ) -> (Runtime, Result<IpcReader<StreamBody>>) {
        let rt = runtime();
        let reader =
            ResultStreamClient::new(endpoint, &sdk, offline_credentials()).and_then(|client| {
                IpcReader::connect(
                    rt.handle().clone(),
                    &client,
                    "q",
                    stall_timeout,
                    cancel_token,
                )
            });
        (rt, reader)
    }

    fn open_offline_body(body: Bytes) -> (Runtime, Result<IpcReader<StreamBody>>) {
        open(&offline_arrow_service_stub(body))
    }

    fn open_fixture(body: Result<Bytes>) -> OpenedStream {
        let body = body.unwrap_or_else(|e| panic!("the fixture body does not build: {e}"));
        let (rt, reader) = open_offline_body(body);
        (
            rt,
            reader.unwrap_or_else(|e| panic!("the fixture does not open: {e}")),
        )
    }

    fn setup_failure(message: impl AsRef<str>) -> AdbcError {
        ErrorHelper::internal(driverbase::location!())
            .message(message)
            .to_adbc()
    }

    fn arrow_failure(e: ArrowError) -> AdbcError {
        setup_failure(e.to_string())
    }

    fn first_batch(
        reader: &mut impl Iterator<Item = ArrowResult<RecordBatch>>,
    ) -> Result<RecordBatch> {
        reader
            .next()
            .ok_or_else(|| setup_failure("no batch"))?
            .map_err(arrow_failure)
    }

    fn row_count(reader: IpcReader<StreamBody>) -> usize {
        reader
            .map(|b| b.map(|b| b.num_rows()))
            .sum::<ArrowResult<usize>>()
            .unwrap_or_else(|e| panic!("stream failed: {e}"))
    }

    fn ipc_stream_body(
        schema: &Schema,
        batches: &[RecordBatch],
        options: IpcWriteOptions,
    ) -> Result<Bytes> {
        let mut writer = StreamWriter::try_new_with_options(Vec::new(), schema, options)
            .map_err(arrow_failure)?;
        for batch in batches {
            writer.write(batch).map_err(arrow_failure)?;
        }
        writer.finish().map_err(arrow_failure)?;
        Ok(Bytes::from(writer.into_inner().map_err(arrow_failure)?))
    }

    fn batch_body(schema: &Schema, columns: Vec<ArrayRef>) -> Result<Bytes> {
        let batch =
            RecordBatch::try_new(Arc::new(schema.clone()), columns).map_err(arrow_failure)?;
        ipc_stream_body(schema, &[batch], IpcWriteOptions::default())
    }

    fn field_with_type_details(name: &str, data_type: DataType, details: &str) -> Field {
        Field::new(name, data_type, true).with_metadata(HashMap::from([(
            "ATHENA:type_details".to_string(),
            details.to_string(),
        )]))
    }

    fn single_column_body(column_field: Field, column: ArrayRef) -> Result<Bytes> {
        batch_body(&Schema::new(vec![column_field]), vec![column])
    }

    fn two_batch_body() -> Result<(Bytes, usize)> {
        let schema = Schema::new(vec![field_with_type_details(
            "n",
            DataType::Int32,
            "INTEGER",
        )]);
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![Arc::new(Int32Array::from(vec![1, 2]))],
        )
        .map_err(arrow_failure)?;
        let mut writer = StreamWriter::try_new(Vec::new(), &schema).map_err(arrow_failure)?;
        writer.write(&batch).map_err(arrow_failure)?;
        let first_batch_end = writer.get_ref().len();
        writer.write(&batch).map_err(arrow_failure)?;
        writer.finish().map_err(arrow_failure)?;
        let body = Bytes::from(writer.into_inner().map_err(arrow_failure)?);
        Ok((body, first_batch_end))
    }

    #[fixture]
    fn held_two_batch_service_stub() -> (String, Sender<()>) {
        let (body, first_batch_end) =
            two_batch_body().unwrap_or_else(|e| panic!("the two-batch body does not build: {e}"));
        offline_held_service_stub(
            body.len(),
            vec![body.slice(..first_batch_end), body.slice(first_batch_end..)],
        )
    }

    fn read_status(outcome: Option<ArrowResult<RecordBatch>>) -> Result<Status> {
        match outcome {
            Some(Err(ArrowError::ExternalError(source))) => source
                .downcast::<AdbcError>()
                .map(|e| e.status)
                .map_err(|e| setup_failure(format!("not an ADBC error: {e}"))),
            other => Err(setup_failure(format!("unexpected read outcome {other:?}"))),
        }
    }

    fn read_message(outcome: &Option<ArrowResult<RecordBatch>>) -> String {
        match outcome {
            Some(Err(e)) => e.to_string(),
            other => format!("unexpected read outcome {other:?}"),
        }
    }

    fn drain_request(stream: &mut TcpStream) {
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        while reader.read_line(&mut line).is_ok_and(|n| n > 0) && line.trim_end() != "" {
            line.clear();
        }
    }

    fn offline_held_service_stub(total: usize, parts: Vec<Bytes>) -> (String, Sender<()>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .unwrap_or_else(|e| panic!("could not bind the fake service: {e}"));
        let endpoint = listener
            .local_addr()
            .map(|addr| format!("http://{addr}"))
            .unwrap_or_else(|e| panic!("no local address: {e}"));
        let (release_tx, release_rx): (Sender<()>, Receiver<()>) = channel();
        thread::spawn(move || {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            drain_request(&mut stream);
            let head = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: {ARROW_STREAM_CONTENT_TYPE}\r\ncontent-length: {total}\r\nconnection: close\r\n\r\n"
            );
            let _ = stream.write_all(head.as_bytes());
            let mut parts = parts.into_iter();
            if let Some(first) = parts.next() {
                let _ = stream.write_all(&first);
            }
            let _ = stream.flush();
            for part in parts {
                if release_rx.recv().is_err() {
                    return;
                }
                let _ = stream.write_all(&part);
                let _ = stream.flush();
            }
            let _ = release_rx.recv();
        });
        (endpoint, release_tx)
    }

    fn field<'a>(schema: &'a Schema, name: &str) -> Result<&'a Field> {
        schema.field_with_name(name).map_err(arrow_failure)
    }

    fn athena_types(schema: &Schema) -> Vec<(String, DataType, String)> {
        schema
            .fields()
            .iter()
            .map(|f| {
                (
                    f.name().clone(),
                    f.data_type().clone(),
                    f.metadata()
                        .get(ATHENA_TYPE_KEY)
                        .cloned()
                        .unwrap_or_default(),
                )
            })
            .collect()
    }

    fn described_field(
        name: &str,
        data_type: DataType,
        details: &str,
        precision: &str,
        scale: &str,
    ) -> Field {
        Field::new(name, data_type, true).with_metadata(HashMap::from([
            (TYPE_DETAILS_KEY.to_string(), details.to_string()),
            ("ATHENA:type_precision".to_string(), precision.to_string()),
            ("ATHENA:type_scale".to_string(), scale.to_string()),
        ]))
    }

    fn extension_field(name: &str, data_type: DataType, extension: &str, details: &str) -> Field {
        Field::new(name, data_type, true).with_metadata(HashMap::from([
            (EXTENSION_NAME_KEY.to_string(), extension.to_string()),
            ("ARROW:extension:metadata".to_string(), String::new()),
            (TYPE_DETAILS_KEY.to_string(), details.to_string()),
        ]))
    }

    fn type_matrix_body() -> Result<Bytes> {
        let item = Field::new("item", DataType::Int32, true).with_metadata(HashMap::from([
            (TYPE_DETAILS_KEY.to_string(), "INTEGER".to_string()),
            ("ATHENA:type_precision".to_string(), "32".to_string()),
        ]));
        let members = Fields::from(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Utf8, true),
            Field::new("c", DataType::Int32, true),
        ]);
        let schema = Schema::new(vec![
            described_field("c_tinyint", DataType::Int8, "TINYINT", "8", "0"),
            described_field("c_real", DataType::Float32, "real", "24", "0"),
            described_field(
                "c_decimal",
                DataType::Decimal128(18, 3),
                "DECIMAL(18,3)",
                "18",
                "3",
            ),
            described_field("c_varbinary", DataType::Binary, "BLOB", "0", "0"),
            described_field(
                "c_time",
                DataType::Time64(TimeUnit::Microsecond),
                "TIME",
                "0",
                "0",
            ),
            described_field(
                "c_timestamp",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                "TIMESTAMP",
                "0",
                "0",
            ),
            described_field(
                "c_interval_ds",
                DataType::Interval(IntervalUnit::MonthDayNano),
                "INTERVAL",
                "0",
                "0",
            ),
            described_field(
                "c_lit",
                DataType::Decimal128(2, 1),
                "DECIMAL(2,1)",
                "2",
                "1",
            ),
            described_field(
                "c_array",
                DataType::List(Arc::new(item)),
                "INTEGER[]",
                "0",
                "0",
            ),
            described_field(
                "c_row",
                DataType::Struct(members),
                "STRUCT(a INTEGER, b VARCHAR, c INTEGER)",
                "0",
                "0",
            ),
        ]);
        ipc_stream_body(&schema, &[], IpcWriteOptions::default())
    }

    #[fixture]
    fn type_matrix() -> OpenedStream {
        open_fixture(type_matrix_body())
    }

    fn athena_duckdb_types_body() -> Result<Bytes> {
        let schema = Schema::new(vec![
            field_with_type_details(
                "c_ts_ns",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                "TIMESTAMP_NS",
            ),
            field_with_type_details(
                "c_tstz",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                "TIMESTAMP WITH TIME ZONE",
            ),
            field_with_type_details("c_hugeint", DataType::Decimal128(38, 0), "HUGEINT"),
            field_with_type_details("c_null", DataType::Null, "NULL"),
        ]);
        let hugeint = Decimal128Array::from(vec![1i128])
            .with_precision_and_scale(38, 0)
            .map_err(arrow_failure)?;
        batch_body(
            &schema,
            vec![
                Arc::new(TimestampNanosecondArray::from(vec![
                    1_705_314_030_123_456_789,
                ])),
                Arc::new(
                    TimestampMicrosecondArray::from(vec![1_705_314_030_123_456])
                        .with_timezone("UTC"),
                ),
                Arc::new(hugeint),
                Arc::new(NullArray::new(1)),
            ],
        )
    }

    #[fixture]
    fn athena_duckdb_types() -> OpenedStream {
        open_fixture(athena_duckdb_types_body())
    }

    fn bool8_field(name: &str, storage: DataType) -> Field {
        Field::new(name, storage, true).with_metadata(HashMap::from([
            (EXTENSION_NAME_KEY.to_string(), BOOL8.to_string()),
            ("ARROW:extension:metadata".to_string(), String::new()),
        ]))
    }

    fn extension_types_body() -> Result<Bytes> {
        let aa = Fields::from(vec![Field::new("Aa", DataType::Int32, true)]);
        let schema = Schema::new(vec![
            extension_field("c_bool", DataType::Int8, BOOL8, "BOOLEAN"),
            extension_field("c_false", DataType::Int8, BOOL8, "BOOLEAN"),
            extension_field("c_bool_null", DataType::Int8, BOOL8, "BOOLEAN"),
            Field::new("c_hugeint", DataType::FixedSizeBinary(16), true).with_metadata(
                HashMap::from([
                    (EXTENSION_NAME_KEY.to_string(), "arrow.opaque".to_string()),
                    (
                        "ARROW:extension:metadata".to_string(),
                        r#"{"type_name":"hugeint","vendor_name":"DuckDB"}"#.to_string(),
                    ),
                    (TYPE_DETAILS_KEY.to_string(), "HUGEINT".to_string()),
                ]),
            ),
            field_with_type_details("c_row", DataType::Struct(aa.clone()), "STRUCT(Aa INTEGER)"),
            field_with_type_details(
                "c_tstz",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                "TIMESTAMP WITH TIME ZONE",
            ),
        ]);
        let row = StructArray::try_new(aa, vec![Arc::new(Int32Array::from(vec![1]))], None)
            .map_err(arrow_failure)?;
        batch_body(
            &schema,
            vec![
                Arc::new(Int8Array::from(vec![Some(1i8)])),
                Arc::new(Int8Array::from(vec![Some(0i8)])),
                Arc::new(Int8Array::from(vec![None::<i8>])),
                Arc::new(FixedSizeBinaryArray::from(vec![&[0u8; 16][..]])),
                Arc::new(row),
                Arc::new(TimestampMicrosecondArray::from(vec![0]).with_timezone("UTC")),
            ],
        )
    }

    #[fixture]
    fn extension_types() -> OpenedStream {
        open_fixture(extension_types_body())
    }

    mod connect {
        use super::*;

        #[rstest]
        fn test_yields_the_first_batch_before_the_body_finishes(
            held_two_batch_service_stub: (String, Sender<()>),
        ) -> Result<()> {
            let (endpoint, release) = held_two_batch_service_stub;
            let (_rt, reader) =
                open_at(&endpoint, Duration::from_secs(30), CancellationToken::new());
            let mut reader = reader?;
            let (first_tx, first_rx) = channel();

            let consumer = thread::spawn(move || {
                let first = reader.next().and_then(|b| b.ok()).map(|b| b.num_rows());
                let _ = first_tx.send(first);
                first.unwrap_or_default() + row_count(reader)
            });

            let first = first_rx
                .recv_timeout(Duration::from_secs(10))
                .map_err(|e| setup_failure(format!("no batch while the body was held: {e}")))?;
            assert_that!(first, some(eq(2)));
            release.send(()).map_err(|e| setup_failure(e.to_string()))?;
            drop(release);
            let total = consumer
                .join()
                .map_err(|_| setup_failure("consumer thread panicked"))?;
            assert_that!(total, eq(4));
            Ok(())
        }

        #[test]
        fn test_fails_as_io_for_non_arrow_bytes() {
            let (_rt, reader) = open_offline_body(Bytes::from_static(b"\"n\"\n\"1\"\n"));

            assert_that!(
                reader.err(),
                some(field!(&AdbcError.status, eq(Status::IO)))
            );
        }

        #[rstest]
        #[case::absent(HashMap::from([(ATHENA_TYPE_KEY.to_string(), "INTEGER".to_string())]))]
        #[case::empty(HashMap::from([(TYPE_DETAILS_KEY.to_string(), String::new())]))]
        fn test_fails_when_a_field_lacks_type_details(
            #[case] metadata: HashMap<String, String>,
        ) -> Result<()> {
            let schema = Schema::new(vec![
                Field::new("c0", DataType::Int32, true).with_metadata(metadata),
            ]);
            let body = ipc_stream_body(&schema, &[], IpcWriteOptions::default())?;

            let (_rt, reader) = open_offline_body(body);

            assert_that!(
                reader.err(),
                some(all!(
                    field!(&AdbcError.status, eq(Status::IO)),
                    field!(
                        AdbcError.message,
                        eq(
                            "[athena] could not read query result stream schema: field \"c0\" is missing the required ATHENA:type_details metadata"
                        )
                    )
                ))
            );
            Ok(())
        }

        #[rstest]
        #[case::int16(
            DataType::Int16,
            Arc::new(Int16Array::from(vec![1i16])) as ArrayRef,
            "Int16"
        )]
        #[case::dictionary(
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int16)),
            Arc::new(DictionaryArray::<Int32Type>::new(
                Int32Array::from(vec![0]),
                Arc::new(Int16Array::from(vec![1i16])),
            )) as ArrayRef,
            "Dictionary(Int32, Int16)"
        )]
        fn test_fails_a_bool8_tag_on_storage_other_than_int8(
            #[case] storage: DataType,
            #[case] column: ArrayRef,
            #[case] spelled: &str,
        ) -> Result<()> {
            let body =
                single_column_body(extension_field("c0", storage, BOOL8, "BOOLEAN"), column)?;

            let (_rt, reader) = open_offline_body(body);

            assert_that!(
                reader.err(),
                some(all!(
                    field!(&AdbcError.status, eq(Status::IO)),
                    field!(
                        AdbcError.message,
                        eq(&format!(
                            "[athena] could not read query result stream schema: field \"c0\" is tagged arrow.bool8 on {spelled} storage, not Int8"
                        ))
                    )
                ))
            );
            Ok(())
        }

        #[test]
        fn test_fails_a_bool8_tag_on_a_list_item_with_storage_other_than_int8() -> Result<()> {
            let item = Arc::new(bool8_field("item", DataType::Int16));
            let mut values = ListBuilder::new(Int16Builder::new()).with_field(Arc::clone(&item));
            values.values().append_value(1);
            values.append(true);
            let body = single_column_body(
                field_with_type_details("c_list", DataType::List(item), "BOOLEAN[]"),
                Arc::new(values.finish()),
            )?;

            let (_rt, reader) = open_offline_body(body);

            assert_that!(
                reader.err(),
                some(field!(
                    AdbcError.message,
                    contains_substring(
                        "field \"item\" is tagged arrow.bool8 on Int16 storage, not Int8"
                    )
                ))
            );
            Ok(())
        }
    }

    mod schema {
        use super::*;

        #[rstest]
        #[case("c_tinyint", DataType::Int8, "TINYINT")]
        #[case("c_real", DataType::Float32, "FLOAT")]
        #[case("c_decimal", DataType::Decimal128(18, 3), "DECIMAL(18,3)")]
        #[case("c_varbinary", DataType::Binary, "VARBINARY")]
        #[case("c_time", DataType::Time64(TimeUnit::Microsecond), "TIME")]
        #[case(
            "c_timestamp",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            "TIMESTAMP"
        )]
        #[case(
            "c_interval_ds",
            DataType::Interval(IntervalUnit::MonthDayNano),
            "INTERVAL"
        )]
        #[case("c_lit", DataType::Decimal128(2, 1), "DECIMAL(2,1)")]
        fn test_rewrites_a_type_matrix_field_to_its_canonical_athena_type(
            type_matrix: OpenedStream,
            #[case] name: &str,
            #[case] arrow_type: DataType,
            #[case] athena: &str,
        ) {
            let (_rt, reader) = type_matrix;
            let expected = (name.to_string(), arrow_type, athena.to_string());

            assert_that!(athena_types(&reader.schema()), contains(eq(&expected)));
        }

        #[rstest]
        #[case(
            "c_ts_ns",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            "TIMESTAMP_NS"
        )]
        #[case(
            "c_tstz",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            "TIMESTAMP WITH TIME ZONE"
        )]
        #[case("c_hugeint", DataType::Decimal128(38, 0), "HUGEINT")]
        #[case("c_null", DataType::Null, "NULL")]
        fn test_passes_an_athena_duckdb_type_through_unchanged(
            athena_duckdb_types: OpenedStream,
            #[case] name: &str,
            #[case] arrow_type: DataType,
            #[case] athena: &str,
        ) {
            let (_rt, reader) = athena_duckdb_types;
            let expected = (name.to_string(), arrow_type, athena.to_string());

            assert_that!(athena_types(&reader.schema()), contains(eq(&expected)));
        }

        #[rstest]
        fn test_keeps_nested_type_parameters_as_served(type_matrix: OpenedStream) -> Result<()> {
            let (_rt, reader) = type_matrix;
            let schema = reader.schema();

            let array = field(&schema, "c_array")?;
            let DataType::List(item) = array.data_type() else {
                return Err(setup_failure(format!("c_array is {:?}", array.data_type())));
            };
            assert_that!(item.data_type(), eq(&DataType::Int32));
            assert_that!(
                item.metadata().get(TYPE_DETAILS_KEY).map(String::as_str),
                some(eq("INTEGER"))
            );
            assert_that!(
                array.metadata().get(ATHENA_TYPE_KEY).map(String::as_str),
                some(eq("INTEGER[]"))
            );
            assert_that!(
                field(&schema, "c_row")?
                    .metadata()
                    .get(ATHENA_TYPE_KEY)
                    .map(String::as_str),
                some(eq("STRUCT(a INTEGER, b VARCHAR, c INTEGER)"))
            );
            Ok(())
        }

        #[rstest]
        fn test_leaves_only_the_athena_type_key_on_each_top_level_field(type_matrix: OpenedStream) {
            let (_rt, reader) = type_matrix;
            let schema = reader.schema();

            let keys: Vec<Vec<String>> = schema
                .fields()
                .iter()
                .map(|f| f.metadata().keys().cloned().collect())
                .collect();
            assert_that!(keys, not(is_empty()));
            assert_that!(keys, each(elements_are![eq(ATHENA_TYPE_KEY)]));
        }

        #[test]
        fn test_keeps_schema_level_metadata() -> Result<()> {
            let schema = Schema::new_with_metadata(
                vec![field_with_type_details("n", DataType::Int32, "INTEGER")],
                HashMap::from([("producer".to_string(), "test".to_string())]),
            );
            let body = ipc_stream_body(&schema, &[], IpcWriteOptions::default())?;

            let (_rt, reader) = open_offline_body(body);

            let schema = reader?.schema();
            assert_that!(
                schema.metadata(),
                eq(&HashMap::from([(
                    "producer".to_string(),
                    "test".to_string()
                )]))
            );
            Ok(())
        }

        #[test]
        fn test_passes_an_arrow_uuid_column_through_with_its_tag() -> Result<()> {
            let body = single_column_body(
                extension_field("c0", DataType::FixedSizeBinary(16), "arrow.uuid", "UUID"),
                Arc::new(FixedSizeBinaryArray::from(vec![&[7u8; 16][..]])),
            )?;

            let (_rt, reader) = open_offline_body(body);

            let schema = reader?.schema();
            let column = schema.field(0);
            assert_that!(column.data_type(), eq(&DataType::FixedSizeBinary(16)));
            assert_that!(
                column.metadata(),
                eq(&HashMap::from([
                    (EXTENSION_NAME_KEY.to_string(), "arrow.uuid".to_string()),
                    ("ARROW:extension:metadata".to_string(), String::new()),
                    (ATHENA_TYPE_KEY.to_string(), "UUID".to_string()),
                ]))
            );
            Ok(())
        }

        #[test]
        fn test_passes_a_dictionary_encoded_column_through() -> Result<()> {
            let body = single_column_body(
                field_with_type_details(
                    "c_enum",
                    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                    "ENUM('a', 'b')",
                ),
                Arc::new(DictionaryArray::<Int32Type>::new(
                    Int32Array::from(vec![1, 0]),
                    Arc::new(StringArray::from(vec!["a", "b"])),
                )),
            )?;

            let (_rt, reader) = open_offline_body(body);
            let mut reader = reader?;

            let schema = reader.schema();
            assert_that!(
                schema.field(0).data_type(),
                eq(&DataType::Dictionary(
                    Box::new(DataType::Int32),
                    Box::new(DataType::Utf8)
                ))
            );
            let batch = first_batch(&mut reader)?;
            let keys = batch
                .column(0)
                .as_dictionary_opt::<Int32Type>()
                .map(|d| d.keys().values().to_vec())
                .ok_or_else(|| setup_failure("not a dictionary"))?;
            assert_that!(keys, elements_are![eq(&1), eq(&0)]);
            Ok(())
        }

        #[rstest]
        #[case("c_bool")]
        #[case("c_false")]
        #[case("c_bool_null")]
        fn test_rewrites_a_bool8_column_to_boolean(
            extension_types: OpenedStream,
            #[case] name: &str,
        ) -> Result<()> {
            let (_rt, reader) = extension_types;
            let schema = reader.schema();

            let column = field(&schema, name)?;
            assert_that!(column.data_type(), eq(&DataType::Boolean));
            assert_that!(
                column.metadata(),
                eq(&HashMap::from([(
                    ATHENA_TYPE_KEY.to_string(),
                    "BOOLEAN".to_string()
                )]))
            );
            Ok(())
        }

        #[rstest]
        fn test_passes_opaque_extension_types_through_with_their_tags(
            extension_types: OpenedStream,
        ) -> Result<()> {
            let (_rt, reader) = extension_types;
            let schema = reader.schema();

            let hugeint = field(&schema, "c_hugeint")?;
            assert_that!(hugeint.data_type(), eq(&DataType::FixedSizeBinary(16)));
            assert_that!(
                hugeint
                    .metadata()
                    .get(EXTENSION_NAME_KEY)
                    .map(String::as_str),
                some(eq("arrow.opaque"))
            );
            assert_that!(
                hugeint.metadata().get(ATHENA_TYPE_KEY).map(String::as_str),
                some(eq("HUGEINT"))
            );
            assert_that!(
                field(&schema, "c_row")?
                    .metadata()
                    .get(ATHENA_TYPE_KEY)
                    .map(String::as_str),
                some(eq("STRUCT(Aa INTEGER)"))
            );
            let tstz = field(&schema, "c_tstz")?;
            assert_that!(
                tstz.data_type(),
                eq(&DataType::Timestamp(
                    TimeUnit::Microsecond,
                    Some("UTC".into())
                ))
            );
            assert_that!(
                tstz.metadata().get(ATHENA_TYPE_KEY).map(String::as_str),
                some(eq("TIMESTAMP WITH TIME ZONE"))
            );
            Ok(())
        }

        #[test]
        fn test_decodes_a_bool8_list_item_as_booleans() -> Result<()> {
            let item = Arc::new(bool8_field("item", DataType::Int8));
            let mut values = ListBuilder::new(Int8Builder::new()).with_field(Arc::clone(&item));
            values.values().append_value(1);
            values.values().append_value(0);
            values.append(true);
            let body = single_column_body(
                field_with_type_details("c_list", DataType::List(item), "BOOLEAN[]"),
                Arc::new(values.finish()),
            )?;

            let (_rt, reader) = open_offline_body(body);
            let mut reader = reader?;

            let schema = reader.schema();
            let column = field(&schema, "c_list")?;
            assert_that!(
                column.data_type(),
                eq(&DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::Boolean,
                    true
                ))))
            );
            assert_that!(
                column.metadata(),
                eq(&HashMap::from([(
                    ATHENA_TYPE_KEY.to_string(),
                    "BOOLEAN[]".to_string()
                )]))
            );
            let batch = first_batch(&mut reader)?;
            let list = batch
                .column(0)
                .as_list_opt::<i32>()
                .ok_or_else(|| setup_failure("not a list"))?;
            let booleans = list
                .values()
                .as_boolean_opt()
                .ok_or_else(|| setup_failure("the items are not boolean"))?;
            assert_that!(
                booleans.iter().collect::<Vec<_>>(),
                elements_are![some(is_true()), some(is_false())]
            );
            Ok(())
        }

        #[test]
        fn test_decodes_a_bool8_struct_member_as_booleans() -> Result<()> {
            let members = Fields::from(vec![
                Field::new("a", DataType::Int32, true),
                bool8_field("b", DataType::Int8),
            ]);
            let column = StructArray::try_new(
                members.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![7])),
                    Arc::new(Int8Array::from(vec![1i8])),
                ],
                None,
            )
            .map_err(arrow_failure)?;
            let body = single_column_body(
                field_with_type_details(
                    "c_row",
                    DataType::Struct(members),
                    "STRUCT(a INTEGER, b BOOLEAN)",
                ),
                Arc::new(column),
            )?;

            let (_rt, reader) = open_offline_body(body);
            let mut reader = reader?;

            let schema = reader.schema();
            assert_that!(
                field(&schema, "c_row")?.data_type(),
                eq(&DataType::Struct(Fields::from(vec![
                    Field::new("a", DataType::Int32, true),
                    Field::new("b", DataType::Boolean, true),
                ])))
            );
            let batch = first_batch(&mut reader)?;
            let row = batch
                .column(0)
                .as_struct_opt()
                .ok_or_else(|| setup_failure("not a struct"))?;
            let b = row
                .column(1)
                .as_boolean_opt()
                .ok_or_else(|| setup_failure("b is not boolean"))?;
            assert_that!(b.iter().collect::<Vec<_>>(), elements_are![some(is_true())]);
            Ok(())
        }

        #[test]
        fn test_decodes_a_bool8_map_value_as_booleans() -> Result<()> {
            let mut values = MapBuilder::new(None, Int32Builder::new(), Int8Builder::new())
                .with_values_field(bool8_field("values", DataType::Int8));
            values.keys().append_value(1);
            values.values().append_value(1);
            values.keys().append_value(2);
            values.values().append_value(0);
            values.append(true).map_err(arrow_failure)?;
            let map = values.finish();
            let body = single_column_body(
                field_with_type_details("c_map", map.data_type().clone(), "MAP(INTEGER, BOOLEAN)"),
                Arc::new(map),
            )?;

            let (_rt, reader) = open_offline_body(body);
            let mut reader = reader?;

            let schema = reader.schema();
            let DataType::Map(entries, _) = field(&schema, "c_map")?.data_type() else {
                return Err(setup_failure("c_map is not a map"));
            };
            let DataType::Struct(members) = entries.data_type() else {
                return Err(setup_failure("the entries are not a struct"));
            };
            assert_that!(members[1].data_type(), eq(&DataType::Boolean));
            let batch = first_batch(&mut reader)?;
            let booleans = batch
                .column(0)
                .as_map_opt()
                .map(|m| m.values().clone())
                .and_then(|values| {
                    values
                        .as_boolean_opt()
                        .map(|b| b.iter().collect::<Vec<_>>())
                })
                .ok_or_else(|| setup_failure("the map values are not boolean"))?;
            assert_that!(booleans, elements_are![some(is_true()), some(is_false())]);
            Ok(())
        }
    }

    mod next {
        use super::*;

        #[rstest]
        fn test_fails_the_read_as_cancelled_when_the_token_fires_mid_body(
            held_two_batch_service_stub: (String, Sender<()>),
        ) -> Result<()> {
            let (endpoint, _release) = held_two_batch_service_stub;
            let cancel_token = CancellationToken::new();
            let (_rt, reader) = open_at(&endpoint, Duration::from_secs(30), cancel_token.clone());
            let mut reader = reader?;
            let (first_tx, first_rx) = channel();
            let consumer = thread::spawn(move || {
                let _ = first_tx.send(reader.next().map(|b| b.is_ok()));
                reader.next()
            });
            let first = first_rx
                .recv_timeout(Duration::from_secs(10))
                .map_err(|e| setup_failure(e.to_string()))?;
            assert_that!(first, some(is_true()));

            cancel_token.cancel();

            let second = consumer
                .join()
                .map_err(|_| setup_failure("consumer thread panicked"))?;
            assert_that!(read_status(second)?, eq(Status::Cancelled));
            Ok(())
        }

        #[rstest]
        fn test_fails_the_read_as_timeout_when_the_body_stalls_past_the_reader_bound(
            held_two_batch_service_stub: (String, Sender<()>),
        ) -> Result<()> {
            let (endpoint, _release) = held_two_batch_service_stub;
            let (_rt, reader) =
                open_at(&endpoint, Duration::from_secs(1), CancellationToken::new());
            let mut reader = reader?;
            let (outcome_tx, outcome_rx) = channel();

            thread::spawn(move || {
                let first = reader.next().map(|b| b.is_ok());
                let second = reader.next();
                let third = reader.next().map(|b| b.is_ok());
                let _ = outcome_tx.send((first, second, third));
            });

            let (first, second, third) = outcome_rx
                .recv_timeout(Duration::from_secs(20))
                .map_err(|e| setup_failure(format!("the reader hung on the stalled body: {e}")))?;
            assert_that!(first, some(is_true()));
            assert_that!(read_status(second)?, eq(Status::Timeout));
            assert_that!(third, none());
            Ok(())
        }

        #[rstest]
        fn test_fails_the_read_as_io_when_the_sdk_stall_protection_fires_first(
            held_two_batch_service_stub: (String, Sender<()>),
        ) -> Result<()> {
            let (endpoint, _release) = held_two_batch_service_stub;
            let (_rt, reader) =
                open_at(&endpoint, Duration::from_secs(30), CancellationToken::new());
            let mut reader = reader?;
            let (outcome_tx, outcome_rx) = channel();

            thread::spawn(move || {
                let first = reader.next().map(|b| b.is_ok());
                let second = reader.next();
                let _ = outcome_tx.send((first, second));
            });

            let (first, second) = outcome_rx
                .recv_timeout(Duration::from_secs(20))
                .map_err(|e| setup_failure(format!("the reader hung on the stalled body: {e}")))?;
            assert_that!(first, some(is_true()));
            assert_that!(
                read_message(&second),
                contains_substring("could not read query result stream")
            );
            assert_that!(read_status(second)?, eq(Status::IO));
            Ok(())
        }

        #[test]
        fn test_fails_the_read_as_io_when_the_body_is_cut_at_a_message_boundary() -> Result<()> {
            let (body, first_batch_end) = two_batch_body()?;
            let client = offline_service_stub(vec![offline_answer(
                200,
                &[("content-type", ARROW_STREAM_CONTENT_TYPE)],
                body.slice(..first_batch_end),
                body.len(),
            )]);
            let (_rt, reader) = open(&client);
            let mut reader = reader?;
            assert_that!(reader.next().map(|b| b.is_ok()), some(is_true()));

            let second = reader.next();

            assert_that!(
                read_message(&second),
                all!(
                    contains_substring("could not read query result stream"),
                    contains_substring(format!("{} bytes", body.len())),
                    contains_substring(format!("{first_batch_end} bytes"))
                )
            );
            assert_that!(read_status(second)?, eq(Status::IO));
            assert_that!(client.actual_requests().count(), eq(1));
            Ok(())
        }

        #[test]
        fn test_fails_the_read_as_io_then_yields_nothing_when_the_connection_closes() -> Result<()>
        {
            let (body, first_batch_end) = two_batch_body()?;
            let (endpoint, release) =
                offline_held_service_stub(body.len(), vec![body.slice(..first_batch_end)]);
            let (_rt, reader) =
                open_at(&endpoint, Duration::from_secs(30), CancellationToken::new());
            let mut reader = reader?;
            assert_that!(reader.next().map(|b| b.is_ok()), some(is_true()));

            drop(release);

            assert_that!(read_status(reader.next())?, eq(Status::IO));
            assert_that!(reader.next(), none());
            Ok(())
        }

        #[test]
        fn test_reads_the_values_of_a_batch() -> Result<()> {
            let schema = Schema::new(vec![
                field_with_type_details("c_int", DataType::Int32, "INTEGER"),
                field_with_type_details("c_varbinary", DataType::Binary, "BLOB"),
            ]);
            let body = batch_body(
                &schema,
                vec![
                    Arc::new(Int32Array::from(vec![Some(3), None])),
                    Arc::new(BinaryArray::from(vec![Some(&[1u8, 2, 0xff][..]), None])),
                ],
            )?;

            let (_rt, reader) = open_offline_body(body);
            let mut reader = reader?;

            let schema = reader.schema();
            let batch = first_batch(&mut reader)?;
            assert_that!(batch.num_rows(), eq(2));
            assert_that!(batch.schema(), eq(&schema));
            let ints = batch
                .column(0)
                .as_primitive_opt::<Int32Type>()
                .ok_or_else(|| setup_failure("c_int is not int32"))?;
            assert_that!(ints.value(0), eq(3));
            assert_that!(ints.is_null(1), is_true());
            let blob = batch
                .column(1)
                .as_binary_opt::<i32>()
                .ok_or_else(|| setup_failure("c_varbinary is not binary"))?;
            assert_that!(blob.value(0), eq(&[1u8, 2, 0xff][..]));
            assert_that!(reader.next(), none());
            Ok(())
        }

        #[test]
        fn test_yields_no_batches_for_an_empty_stream() -> Result<()> {
            let body = ipc_stream_body(&Schema::empty(), &[], IpcWriteOptions::default())?;

            let (_rt, reader) = open_offline_body(body);
            let mut reader = reader?;

            let schema = reader.schema();
            assert_that!(schema.fields().len(), eq(0));
            assert_that!(reader.next(), none());
            Ok(())
        }

        #[test]
        fn test_yields_a_batch_with_no_rows() -> Result<()> {
            let schema = Schema::new(vec![field_with_type_details(
                "n",
                DataType::Int32,
                "INTEGER",
            )]);
            let body = batch_body(&schema, vec![Arc::new(Int32Array::from(Vec::<i32>::new()))])?;

            let (_rt, reader) = open_offline_body(body);
            let mut reader = reader?;

            let batch = first_batch(&mut reader)?;
            assert_that!(batch.num_rows(), eq(0));
            assert_that!(batch.num_columns(), eq(1));
            assert_that!(reader.next(), none());
            Ok(())
        }

        #[test]
        fn test_keeps_the_row_count_of_a_batch_with_no_columns() -> Result<()> {
            let schema = Schema::empty();
            let batch = RecordBatch::try_new_with_options(
                Arc::new(schema.clone()),
                vec![],
                &RecordBatchOptions::new().with_row_count(Some(3)),
            )
            .map_err(arrow_failure)?;
            let body = ipc_stream_body(&schema, &[batch], IpcWriteOptions::default())?;

            let (_rt, reader) = open_offline_body(body);

            assert_that!(row_count(reader?), eq(3));
            Ok(())
        }

        #[test]
        fn test_reads_a_zstd_compressed_batch() -> Result<()> {
            let schema = Schema::new(vec![field_with_type_details(
                "n",
                DataType::Int32,
                "INTEGER",
            )]);
            let batch = RecordBatch::try_new(
                Arc::new(schema.clone()),
                vec![Arc::new(Int32Array::from((0..4096).collect::<Vec<i32>>()))],
            )
            .map_err(arrow_failure)?;
            let options = IpcWriteOptions::default()
                .try_with_compression(Some(CompressionType::ZSTD))
                .map_err(arrow_failure)?;
            let body = ipc_stream_body(&schema, &[batch], options)?;

            let (_rt, reader) = open_offline_body(body);
            let mut reader = reader?;

            let batch = first_batch(&mut reader)?;
            let ints = batch
                .column(0)
                .as_primitive_opt::<Int32Type>()
                .ok_or_else(|| setup_failure("not int32"))?;
            assert_that!(ints.len(), eq(4096));
            assert_that!(ints.value(4095), eq(4095));
            Ok(())
        }

        #[rstest]
        fn test_reads_a_nanosecond_timestamp(athena_duckdb_types: OpenedStream) -> Result<()> {
            let (_rt, mut reader) = athena_duckdb_types;

            let batch = first_batch(&mut reader)?;

            let ns = batch
                .column_by_name("c_ts_ns")
                .and_then(|c| c.as_primitive_opt::<TimestampNanosecondType>())
                .ok_or_else(|| setup_failure("c_ts_ns is not a nanosecond timestamp"))?;
            assert_that!(ns.value(0), eq(1_705_314_030_123_456_789));
            Ok(())
        }

        #[rstest]
        #[case("c_bool", Some(true))]
        #[case("c_false", Some(false))]
        #[case("c_bool_null", None)]
        fn test_decodes_a_bool8_column_as_booleans(
            extension_types: OpenedStream,
            #[case] name: &str,
            #[case] value: Option<bool>,
        ) -> Result<()> {
            let (_rt, mut reader) = extension_types;

            let batch = first_batch(&mut reader)?;

            let booleans = batch
                .column_by_name(name)
                .and_then(|c| c.as_boolean_opt())
                .ok_or_else(|| setup_failure(format!("{name} is not boolean")))?;
            assert_that!(
                booleans.iter().collect::<Vec<_>>(),
                elements_are![eq(&value)]
            );
            Ok(())
        }

        #[test]
        fn test_passes_a_native_boolean_column_through() -> Result<()> {
            let body = single_column_body(
                field_with_type_details("c0", DataType::Boolean, "BOOLEAN"),
                Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
            )?;

            let (_rt, reader) = open_offline_body(body);
            let mut reader = reader?;

            let schema = reader.schema();
            assert_that!(schema.field(0).data_type(), eq(&DataType::Boolean));
            let batch = first_batch(&mut reader)?;
            let booleans = batch
                .column(0)
                .as_boolean_opt()
                .ok_or_else(|| setup_failure("not boolean"))?;
            assert_that!(
                booleans.iter().collect::<Vec<_>>(),
                elements_are![some(is_true()), some(is_false()), none()]
            );
            Ok(())
        }

        #[test]
        fn test_decodes_a_dictionary_encoded_bool8_column_as_booleans() -> Result<()> {
            let body = single_column_body(
                extension_field(
                    "c0",
                    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int8)),
                    BOOL8,
                    "BOOLEAN",
                ),
                Arc::new(DictionaryArray::<Int32Type>::new(
                    Int32Array::from(vec![Some(1), Some(0), None]),
                    Arc::new(Int8Array::from(vec![0i8, 1])),
                )),
            )?;

            let (_rt, reader) = open_offline_body(body);
            let mut reader = reader?;

            let schema = reader.schema();
            assert_that!(schema.field(0).data_type(), eq(&DataType::Boolean));
            let batch = first_batch(&mut reader)?;
            let booleans = batch
                .column(0)
                .as_boolean_opt()
                .ok_or_else(|| setup_failure("not boolean"))?;
            assert_that!(
                booleans.iter().collect::<Vec<_>>(),
                elements_are![some(is_true()), some(is_false()), none()]
            );
            Ok(())
        }
    }
}
