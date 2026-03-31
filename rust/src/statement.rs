// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

use crate::batch_reader::AthenaBatchReader;
use crate::error::ErrorHelper;
use adbc_core::error::Result;
use adbc_core::options::{OptionStatement, OptionValue};
use adbc_core::{Optionable, PartitionedResult, Statement};
use arrow_array::RecordBatchReader;
use arrow_schema::Schema;
use aws_sdk_athena::Client;
use driverbase::bulk_ingest::BulkIngestState;
use driverbase::error::ErrorHelper as _;
use tokio::runtime::Handle;

pub struct AdbcStatement {
    pub(crate) client: Client,
    pub(crate) s3_client: aws_sdk_s3::Client,
    pub(crate) rt_handle: Handle,
    pub(crate) query: Option<String>,
    pub(crate) output_location: Option<String>,
    pub(crate) ingest_state: BulkIngestState<ErrorHelper>,
    pub(crate) ingest_location: Option<String>,
    pub(crate) ingest_staging_location: Option<String>,
    pub(crate) bind_stream: Option<Box<dyn RecordBatchReader + Send>>,
}

/// Submit a query to Athena and poll until it completes.
/// Returns the query execution ID on success.
async fn submit_and_wait(
    client: &Client,
    output_location: &Option<String>,
    query: &str,
) -> Result<String> {
    let mut result_config_builder = aws_sdk_athena::types::ResultConfiguration::builder();
    if let Some(loc) = output_location {
        result_config_builder = result_config_builder.output_location(loc);
    }

    let start_resp = client
        .start_query_execution()
        .query_string(query)
        .result_configuration(result_config_builder.build())
        .send()
        .await
        .map_err(|e| {
            ErrorHelper::internal(driverbase::location!())
                .context("start query execution")
                .message(format!("{e:?}"))
                .to_adbc()
        })?;

    let query_id = start_resp
        .query_execution_id()
        .ok_or_else(|| {
            ErrorHelper::internal(driverbase::location!())
                .context("submit query")
                .message("no query_execution_id returned")
                .to_adbc()
        })?
        .to_string();

    let mut backoff = Backoff::new(100, 10000, 1.5);
    loop {
        let status_resp = client
            .get_query_execution()
            .query_execution_id(&query_id)
            .send()
            .await
            .map_err(|e| {
                ErrorHelper::internal(driverbase::location!())
                    .context("poll query execution")
                    .message(format!("{e:?}"))
                    .to_adbc()
            })?;

        let execution = status_resp.query_execution().ok_or_else(|| {
            ErrorHelper::internal(driverbase::location!())
                .context("poll query execution")
                .message("no query_execution returned")
                .to_adbc()
        })?;

        let status = execution.status().ok_or_else(|| {
            ErrorHelper::internal(driverbase::location!())
                .context("poll query execution")
                .message("no status returned")
                .to_adbc()
        })?;

        let state = status.state().ok_or_else(|| {
            ErrorHelper::internal(driverbase::location!())
                .context("poll query execution")
                .message("no state returned")
                .to_adbc()
        })?;

        match state {
            aws_sdk_athena::types::QueryExecutionState::Succeeded => return Ok(query_id),
            aws_sdk_athena::types::QueryExecutionState::Failed => {
                let reason = status.state_change_reason().unwrap_or("Unknown failure");
                return Err(ErrorHelper::internal(driverbase::location!())
                    .context("execute query")
                    .message(format!("query failed: {reason}"))
                    .to_adbc());
            }
            aws_sdk_athena::types::QueryExecutionState::Cancelled => {
                return Err(ErrorHelper::internal(driverbase::location!())
                    .context("execute query")
                    .message("query cancelled")
                    .to_adbc());
            }
            _ => tokio::time::sleep(backoff.next_delay()).await,
        }
    }
}

struct Backoff {
    current: std::time::Duration,
    max: std::time::Duration,
    multiplier: f64,
}

impl Backoff {
    fn new(initial: u64, max: u64, multiplier: f64) -> Self {
        Self {
            current: std::time::Duration::from_millis(initial),
            max: std::time::Duration::from_millis(max),
            multiplier,
        }
    }

    fn next_delay(&mut self) -> std::time::Duration {
        let delay = self.current;
        let next_millis = (delay.as_millis() as f64 * self.multiplier) as u64;
        self.current = std::cmp::min(std::time::Duration::from_millis(next_millis), self.max);

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos();
        let jitter_factor = 0.8 + ((nanos % 401) as f64 / 1000.0);
        let jittered_millis = (delay.as_millis() as f64 * jitter_factor) as u64;

        std::time::Duration::from_millis(jittered_millis)
    }
}

impl AdbcStatement {
    fn execute_bulk_ingest(&mut self) -> Result<Option<i64>> {
        use adbc_core::options::IngestMode;

        let table_name = self
            .ingest_state
            .table
            .as_ref()
            .ok_or_else(|| {
                ErrorHelper::invalid_state()
                    .message("Target table not set for bulk ingest")
                    .to_adbc()
            })?
            .clone();

        let mut stream = self.bind_stream.take().ok_or_else(|| {
            ErrorHelper::invalid_state()
                .message("Data not bound for bulk ingest")
                .to_adbc()
        })?;

        let schema = stream.schema();
        let mode = &self.ingest_state.mode;

        let location = match mode {
            IngestMode::Append => self.ingest_staging_location.clone().ok_or_else(|| {
                ErrorHelper::invalid_state()
                    .message("athena.ingest.staging_location not set for Append")
                    .to_adbc()
            })?,
            IngestMode::CreateAppend => self
                .ingest_staging_location
                .clone()
                .unwrap_or_else(|| self.ingest_location.clone().unwrap_or_default()),
            _ => self.ingest_location.clone().ok_or_else(|| {
                ErrorHelper::invalid_state()
                    .message("athena.ingest.location not set for Create/Replace")
                    .to_adbc()
            })?,
        };

        if location.is_empty() {
            return Err(ErrorHelper::invalid_state()
                .message("Location not set")
                .to_adbc());
        }

        let client = self.client.clone();
        let s3_client = self.s3_client.clone();
        let output_location = self.output_location.clone();

        let db_schema = self
            .ingest_state
            .schema
            .clone()
            .unwrap_or_else(|| "default".to_string());
        let catalog = self
            .ingest_state
            .catalog
            .clone()
            .unwrap_or_else(|| "AwsDataCatalog".to_string());

        let staging_loc_for_append = self.ingest_staging_location.clone();
        self.rt_handle.block_on(async move {
            let mut resolved_mode = mode;
            let mut actual_location = location.clone();

            match resolved_mode {
                IngestMode::CreateAppend => {
                    // Determine if table exists
                    let metadata_resp = client
                        .get_table_metadata()
                        .catalog_name(&catalog)
                        .database_name(&db_schema)
                        .table_name(&table_name)
                        .send()
                        .await;

                    if metadata_resp.is_ok() {
                        resolved_mode = &IngestMode::Append;
                    } else {
                        resolved_mode = &IngestMode::Create;
                    }
                }
                IngestMode::Replace => {
                    let drop_sql = format!("DROP TABLE IF EXISTS `{}`", table_name);
                    submit_and_wait(&client, &output_location, &drop_sql).await?;
                    resolved_mode = &IngestMode::Create;
                }
                _ => {}
            }

            let mut target_table_name = table_name.clone();

            if let IngestMode::Append = resolved_mode {
                actual_location = staging_loc_for_append.clone().ok_or_else(|| {
                    ErrorHelper::invalid_state()
                        .message("athena.ingest.staging_location not set for Append")
                        .to_adbc()
                })?;
                let run_id = uuid::Uuid::new_v4().to_string().replace("-", "");
                target_table_name = format!("{}_{}", table_name, run_id);
            }

            let s3_prefix_str = actual_location.strip_prefix("s3://").ok_or_else(|| {
                ErrorHelper::invalid_argument()
                    .message("location must start with s3://")
                    .to_adbc()
            })?;

            let (bucket, base_prefix) = parse_s3_prefix(s3_prefix_str)?;

            let run_id = uuid::Uuid::new_v4().to_string().replace("-", "");
            let key_prefix = format!("{}{}_{}/", base_prefix, target_table_name, run_id);

            let file_name = format!("{}.parquet", uuid::Uuid::new_v4());
            let full_key = format!("{}{}", key_prefix, file_name);

            // Stream and write to S3
            let mut buf = vec![];
            let props = parquet::file::properties::WriterProperties::builder()
                .set_compression(parquet::basic::Compression::SNAPPY)
                .build();

            {
                let mut writer = parquet::arrow::arrow_writer::ArrowWriter::try_new(
                    &mut buf,
                    schema.clone(),
                    Some(props),
                )
                .map_err(|e| {
                    ErrorHelper::internal(driverbase::location!())
                        .context("create parquet writer")
                        .message(format!("{e}"))
                        .to_adbc()
                })?;

                for batch_res in stream.by_ref() {
                    let batch = batch_res.map_err(|e| {
                        ErrorHelper::internal(driverbase::location!())
                            .context("read batch for ingest")
                            .message(format!("{e}"))
                            .to_adbc()
                    })?;
                    writer.write(&batch).map_err(|e| {
                        ErrorHelper::internal(driverbase::location!())
                            .context("write parquet batch")
                            .message(format!("{e}"))
                            .to_adbc()
                    })?;
                }

                writer.close().map_err(|e| {
                    ErrorHelper::internal(driverbase::location!())
                        .context("close parquet writer")
                        .message(format!("{e}"))
                        .to_adbc()
                })?;
            }

            s3_client
                .put_object()
                .bucket(&bucket)
                .key(&full_key)
                .body(aws_sdk_s3::primitives::ByteStream::from(buf))
                .send()
                .await
                .map_err(|e| {
                    ErrorHelper::internal(driverbase::location!())
                        .context("upload to S3")
                        .message(format!("{e:?}"))
                        .to_adbc()
                })?;

            let cols = arrow_schema_to_athena_columns(&schema);

            let create_sql = format!(
                "CREATE EXTERNAL TABLE `{}` ({}) STORED AS PARQUET LOCATION 's3://{}/{}'",
                target_table_name,
                cols.join(", "),
                bucket,
                key_prefix
            );

            submit_and_wait(&client, &output_location, &create_sql).await?;

            if let IngestMode::Append = resolved_mode {
                let insert_sql = format!(
                    "INSERT INTO \"{}\" SELECT * FROM \"{}\"",
                    table_name, target_table_name
                );
                submit_and_wait(&client, &output_location, &insert_sql).await?;

                let drop_tmp_sql = format!("DROP TABLE IF EXISTS `{}`", target_table_name);
                submit_and_wait(&client, &output_location, &drop_tmp_sql).await?;

                // Note: design doc says "Finally, the temporary files are removed from staging_location"
                // For now, let's just delete the file we uploaded
                let _ = s3_client
                    .delete_object()
                    .bucket(&bucket)
                    .key(&full_key)
                    .send()
                    .await;
            }

            Ok(None)
        })
    }
}

impl Statement for AdbcStatement {
    fn bind(&mut self, batch: arrow_array::RecordBatch) -> Result<()> {
        let reader = Box::new(crate::batch_reader::SingleBatchReader::new(batch));
        self.bind_stream = Some(reader);
        Ok(())
    }

    fn bind_stream(&mut self, reader: Box<dyn RecordBatchReader + Send>) -> Result<()> {
        self.bind_stream = Some(reader);
        Ok(())
    }

    fn execute(&mut self) -> Result<impl RecordBatchReader + Send> {
        let query = self
            .query
            .as_ref()
            .ok_or_else(|| {
                ErrorHelper::invalid_state()
                    .message("No SQL query set")
                    .to_adbc()
            })?
            .clone();

        let client = self.client.clone();
        let output_location = self.output_location.clone();

        let query_id =
            self.rt_handle
                .block_on(submit_and_wait(&client, &output_location, &query))?;

        AthenaBatchReader::try_new(self.client.clone(), query_id, self.rt_handle.clone())
    }

    fn execute_update(&mut self) -> Result<Option<i64>> {
        if self.ingest_state.is_set() {
            return self.execute_bulk_ingest();
        }

        let query = self
            .query
            .as_ref()
            .ok_or_else(|| {
                ErrorHelper::invalid_state()
                    .message("No SQL query set")
                    .to_adbc()
            })?
            .clone();

        let client = self.client.clone();
        let output_location = self.output_location.clone();

        self.rt_handle
            .block_on(submit_and_wait(&client, &output_location, &query))?;
        Ok(None)
    }

    fn execute_schema(&mut self) -> Result<Schema> {
        Err(ErrorHelper::not_implemented()
            .message("execute_schema not implemented")
            .to_adbc())
    }

    fn execute_partitions(&mut self) -> Result<PartitionedResult> {
        Err(ErrorHelper::not_implemented()
            .message("execute_partitions not implemented")
            .to_adbc())
    }

    fn get_parameter_schema(&self) -> Result<Schema> {
        Err(ErrorHelper::not_implemented()
            .message("get_parameter_schema not implemented")
            .to_adbc())
    }

    fn prepare(&mut self) -> Result<()> {
        Err(ErrorHelper::not_implemented()
            .message("prepare not implemented")
            .to_adbc())
    }

    fn set_sql_query(&mut self, query: impl AsRef<str>) -> Result<()> {
        self.query = Some(query.as_ref().to_string());
        Ok(())
    }

    fn set_substrait_plan(&mut self, _plan: impl AsRef<[u8]>) -> Result<()> {
        Err(ErrorHelper::not_implemented()
            .message("set_substrait_plan not implemented")
            .to_adbc())
    }

    fn cancel(&mut self) -> Result<()> {
        Err(ErrorHelper::not_implemented()
            .message("cancel not implemented")
            .to_adbc())
    }
}

impl Optionable for AdbcStatement {
    type Option = OptionStatement;

    fn set_option(&mut self, key: Self::Option, value: OptionValue) -> Result<()> {
        match (&key, &value) {
            (OptionStatement::Other(k), OptionValue::String(v))
                if k.as_str() == "athena.ingest.location" =>
            {
                self.ingest_location = Some(v.clone());
                return Ok(());
            }
            (OptionStatement::Other(k), OptionValue::String(v))
                if k.as_str() == "athena.ingest.staging_location" =>
            {
                self.ingest_staging_location = Some(v.clone());
                return Ok(());
            }
            _ => {}
        }

        if self
            .ingest_state
            .set_option(&key, &value)
            .map_err(|e| e.to_adbc())?
        {
            return Ok(());
        }

        Err(ErrorHelper::set_unknown_option(&key).to_adbc())
    }

    fn get_option_string(&self, key: Self::Option) -> Result<String> {
        Err(ErrorHelper::get_unknown_option(&key).to_adbc())
    }

    fn get_option_bytes(&self, key: Self::Option) -> Result<Vec<u8>> {
        Err(ErrorHelper::get_unknown_option(&key).to_adbc())
    }

    fn get_option_int(&self, key: Self::Option) -> Result<i64> {
        Err(ErrorHelper::get_unknown_option(&key).to_adbc())
    }

    fn get_option_double(&self, key: Self::Option) -> Result<f64> {
        Err(ErrorHelper::get_unknown_option(&key).to_adbc())
    }
}

/// Parse an S3 prefix string (without the "s3://" scheme) into (bucket, key_prefix).
/// The key_prefix is guaranteed to end with '/' if non-empty.
fn parse_s3_prefix(s3_prefix_str: &str) -> Result<(String, String)> {
    let mut parts = s3_prefix_str.splitn(2, '/');
    let bucket = parts
        .next()
        .ok_or_else(|| {
            ErrorHelper::invalid_argument()
                .message("location must contain a bucket name")
                .to_adbc()
        })?
        .to_string();
    let mut key_prefix = parts.next().unwrap_or("").to_string();
    if !key_prefix.is_empty() && !key_prefix.ends_with('/') {
        key_prefix.push('/');
    }
    Ok((bucket, key_prefix))
}

/// Convert an Arrow schema's fields into Athena DDL column definitions.
fn arrow_schema_to_athena_columns(schema: &Schema) -> Vec<String> {
    schema
        .fields()
        .iter()
        .map(|field| match field.data_type() {
            arrow_schema::DataType::Decimal128(p, s) => {
                format!("`{}` DECIMAL({}, {})", field.name(), p, s)
            }
            dt => {
                let type_name = match dt {
                    arrow_schema::DataType::Int16 => "SMALLINT",
                    arrow_schema::DataType::Int32 => "INT",
                    arrow_schema::DataType::Int64 => "BIGINT",
                    arrow_schema::DataType::Float32 => "FLOAT",
                    arrow_schema::DataType::Float64 => "DOUBLE",
                    arrow_schema::DataType::Boolean => "BOOLEAN",
                    arrow_schema::DataType::Utf8
                    | arrow_schema::DataType::LargeUtf8
                    | arrow_schema::DataType::Utf8View => "STRING",
                    arrow_schema::DataType::Binary
                    | arrow_schema::DataType::LargeBinary
                    | arrow_schema::DataType::BinaryView
                    | arrow_schema::DataType::FixedSizeBinary(_) => "BINARY",
                    arrow_schema::DataType::Time32(_) | arrow_schema::DataType::Time64(_) => "TIME",
                    arrow_schema::DataType::Date32 | arrow_schema::DataType::Date64 => "DATE",
                    arrow_schema::DataType::Timestamp(_, _) => "TIMESTAMP",
                    _ => "STRING",
                };
                format!("`{}` {}", field.name(), type_name)
            }
        })
        .collect()
}
