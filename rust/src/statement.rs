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

use crate::backoff::Backoff;
use crate::error::ErrorHelper;
use crate::parquet_reader::{AthenaParquetReader, UnloadCleanupScope};
use crate::partition::{FileType, PartitionDescriptor, parse_s3_prefix, read_parquet_schema};
use crate::results::{ResultFetcher, select_fetcher};
use crate::sql_text::{is_select_query, schema_only_statement, unload_statement};
use crate::state::{AthenaState, ConnectionConfiguration, ExecutionMode};
use adbc_core::error::{Result, Status};
use adbc_core::options::{OptionStatement, OptionValue};
use adbc_core::{Optionable, PartitionedResult, Statement};
use arrow_array::RecordBatchReader;
use arrow_schema::Schema;
use aws_sdk_athena::Client;
use driverbase::bulk_ingest::BulkIngestState;
use driverbase::error::ErrorHelper as _;
use object_store::ObjectStoreExt;
use object_store::path::Path;
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;
use url::Url;

pub struct AthenaStatement {
    state: AthenaState,
    query: Option<String>,
    ingest_state: BulkIngestState<ErrorHelper>,
    bind_stream: Option<Box<dyn RecordBatchReader + Send>>,
    last_execution_mode: Option<ExecutionMode>,
    cancel_token: CancellationToken,
    current_query_id: Arc<Mutex<Option<String>>>,
}

impl AthenaStatement {
    pub(crate) fn new(state: AthenaState) -> Self {
        Self {
            state,
            query: None,
            ingest_state: Default::default(),
            bind_stream: None,
            last_execution_mode: None,
            cancel_token: CancellationToken::new(),
            current_query_id: Arc::new(Mutex::new(None)),
        }
    }

    fn reset_cancel_state(&mut self) {
        self.cancel_token = CancellationToken::new();
        if let Ok(mut guard) = self.current_query_id.lock() {
            *guard = None;
        }
    }
}

struct QueryResult {
    query_id: String,
    /// S3 URL of the UNLOAD manifest file; only present for UNLOAD queries.
    data_manifest_location: Option<String>,
    /// S3 URI where Athena wrote the result CSV; populated for all query types.
    output_location: Option<String>,
}

/// Submit a query to Athena and poll until it completes.
async fn submit_and_wait(
    client: &Client,
    connection_configuration: &ConnectionConfiguration,
    query: &str,
    cancel_token: &CancellationToken,
    current_query_id: &Arc<Mutex<Option<String>>>,
    reuse_results: bool,
) -> Result<QueryResult> {
    let span = tracing::debug_span!("athena.submit_and_wait", query_id = tracing::field::Empty);
    let _guard = span.enter();

    let mut result_config_builder = aws_sdk_athena::types::ResultConfiguration::builder();
    if let Some(loc) = connection_configuration.output_location.as_ref() {
        result_config_builder = result_config_builder.output_location(loc);
    }

    let query_context = aws_sdk_athena::types::QueryExecutionContext::builder()
        .catalog(connection_configuration.catalog.clone())
        .database(connection_configuration.schema.clone())
        .build();

    let submit_start = std::time::Instant::now();
    let mut start_query = client
        .start_query_execution()
        .query_string(query)
        .work_group(connection_configuration.work_group.clone())
        .query_execution_context(query_context)
        .result_configuration(result_config_builder.build());

    if reuse_results {
        let reuse_config = aws_sdk_athena::types::ResultReuseConfiguration::builder()
            .result_reuse_by_age_configuration(
                aws_sdk_athena::types::ResultReuseByAgeConfiguration::builder()
                    .enabled(true)
                    .set_max_age_in_minutes(connection_configuration.reuse_results_max_age_minutes)
                    .build(),
            )
            .build();
        start_query = start_query.result_reuse_configuration(reuse_config);
    }

    let start_resp = start_query.send().await.map_err(|e| {
        ErrorHelper::from_aws(e)
            .context("start query execution")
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

    if let Ok(mut guard) = current_query_id.lock() {
        *guard = Some(query_id.clone());
    }
    span.record("query_id", &query_id);
    tracing::debug!(
        elapsed_ms = submit_start.elapsed().as_millis(),
        "query submitted",
    );

    let mut backoff = Backoff::new(100, 750, 1.25);
    let mut poll_count: u32 = 0;
    loop {
        let status_resp = client
            .get_query_execution()
            .query_execution_id(&query_id)
            .send()
            .await
            .map_err(|e| {
                ErrorHelper::from_aws(e)
                    .context("poll query execution")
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

        tracing::trace!(
            poll = poll_count,
            state = ?state,
            "poll response",
        );
        poll_count += 1;

        match state {
            aws_sdk_athena::types::QueryExecutionState::Succeeded => {
                tracing::debug!(
                    elapsed_ms = submit_start.elapsed().as_millis(),
                    polls = poll_count,
                    "query succeeded",
                );
                let data_manifest_location = execution
                    .statistics()
                    .and_then(|s| s.data_manifest_location())
                    .map(str::to_string);
                let output_location = execution
                    .result_configuration()
                    .and_then(|rc| rc.output_location())
                    .map(str::to_string);
                return Ok(QueryResult {
                    query_id,
                    data_manifest_location,
                    output_location,
                });
            }
            aws_sdk_athena::types::QueryExecutionState::Failed => {
                return Err(ErrorHelper::from_query_execution_status(status)
                    .context("execute query")
                    .location(driverbase::location!())
                    .to_adbc());
            }
            aws_sdk_athena::types::QueryExecutionState::Cancelled => {
                return Err(ErrorHelper::cancelled()
                    .context("execute query")
                    .message("query cancelled by Athena")
                    .to_adbc());
            }
            _ => {
                tokio::select! {
                    biased;
                    _ = cancel_token.cancelled() => {
                        return Err(ErrorHelper::cancelled()
                            .context("execute query")
                            .message("cancelled")
                            .to_adbc());
                    }
                    _ = tokio::time::sleep(backoff.next_delay()) => {}
                }
            }
        }
    }
}

impl AthenaStatement {
    fn require_query(&self) -> Result<String> {
        self.query.clone().ok_or_else(|| {
            ErrorHelper::invalid_state()
                .message("No SQL query set")
                .to_adbc()
        })
    }

    fn unloads(&self, query: &str) -> bool {
        self.state.connection_configuration.execution_mode == ExecutionMode::UnloadParquet
            && is_select_query(query)
    }

    fn run_query_and_select_fetcher(
        &mut self,
        query: &str,
        reuse_results: bool,
    ) -> Result<(QueryResult, ResultFetcher)> {
        self.last_execution_mode = None;
        let result = self.run_query(query, reuse_results)?;
        let fetcher = select_fetcher(&self.state, result.output_location.as_deref());
        self.last_execution_mode = Some(fetcher.execution_mode());
        Ok((result, fetcher))
    }

    fn run_query(&self, query: &str, reuse_results: bool) -> Result<QueryResult> {
        self.state.rt.handle().block_on(submit_and_wait(
            &self.state.client,
            &self.state.connection_configuration,
            query,
            &self.cancel_token,
            &self.current_query_id,
            reuse_results,
        ))
    }

    fn execute_unload(&self, query: &str) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        let output_location =
            self.state
                .connection_configuration
                .output_location
                .as_ref()
                .ok_or_else(|| {
                    ErrorHelper::invalid_state()
                .message("athena.output_location must be set to use unload_parquet execution mode")
                .to_adbc()
                })?;

        let output_s3_str = output_location.strip_prefix("s3://").ok_or_else(|| {
            ErrorHelper::invalid_argument()
                .message("athena.output_location must start with s3://")
                .to_adbc()
        })?;
        let (bucket, base_prefix) = crate::partition::parse_s3_prefix(output_s3_str)?;

        let unload_id = uuid::Uuid::new_v4().to_string().replace("-", "");
        let unload_prefix = format!("{}unload_{}/", base_prefix, unload_id);
        let unload_s3_uri = format!("s3://{}/{}", bucket, unload_prefix);

        let unload_sql = unload_statement(query, &unload_s3_uri);

        let result = self.run_query(
            &unload_sql,
            self.state.connection_configuration.reuse_results,
        )?;

        let manifest_url = result.data_manifest_location.ok_or_else(|| {
            ErrorHelper::internal(driverbase::location!())
                .context("execute UNLOAD query")
                .message("no DataManifestLocation in query response")
                .to_adbc()
        })?;
        let store = self.state.build_object_store(&bucket)?;
        let reader = AthenaParquetReader::try_new(
            store,
            self.state.rt.handle().clone(),
            &manifest_url,
            self.state
                .connection_configuration
                .unload_reader_target_partitions,
            self.state.connection_configuration.read_batch_rows as usize,
            Some(UnloadCleanupScope {
                bucket: bucket.clone(),
                prefix: unload_prefix.clone(),
            }),
            self.cancel_token.clone(),
        )?;

        Ok(Box::new(reader))
    }

    fn execute_bulk_ingest(&mut self) -> Result<Option<i64>> {
        use adbc_core::options::IngestMode;
        self.reset_cancel_state();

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

        // Staging location is required for all ingest modes.
        // - For Create/Replace: parquet is uploaded to staging, then CTAS creates a
        //   managed table at ingest_location (managed tables support INSERT INTO).
        // - For Append: parquet is uploaded to staging, then INSERT INTO target.
        let staging_location = self
            .state
            .connection_configuration
            .ingest_staging_location
            .clone()
            .ok_or_else(|| {
                ErrorHelper::invalid_state()
                    .message("athena.ingest.staging_location not set")
                    .to_adbc()
            })?;
        let ingest_location = self.state.connection_configuration.ingest_location.clone();

        let client = self.state.client.clone();
        let s3_client = self.state.s3_client.clone();
        let sql = self.state.engine.sql_dialect();
        let cancel_token = self.cancel_token.clone();
        let current_query_id = Arc::clone(&self.current_query_id);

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
        let connection_configuration = ConnectionConfiguration {
            catalog: catalog.clone(),
            schema: db_schema.clone(),
            ..self.state.connection_configuration.clone()
        };

        self.state.rt.handle().block_on(async move {
            let mut resolved_mode = mode;

            match resolved_mode {
                IngestMode::CreateAppend => {
                    // Determine if table exists; resolve to Create or Append.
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
                    submit_and_wait(&client, &connection_configuration, &drop_sql, &cancel_token, &current_query_id, false).await?;
                    resolved_mode = &IngestMode::Create;
                }
                _ => {}
            }

            // Always upload parquet to the staging location.
            let staging_s3_str = staging_location.strip_prefix("s3://").ok_or_else(|| {
                ErrorHelper::invalid_argument()
                    .message("athena.ingest.staging_location must start with s3://")
                    .to_adbc()
            })?;
            let (staging_bucket, staging_base_prefix) = crate::partition::parse_s3_prefix(staging_s3_str)?;

            let staging_run_id = uuid::Uuid::new_v4().to_string().replace("-", "");
            let staging_table_name = format!("staging_{}", staging_run_id);
            let staging_key_prefix =
                format!("{}{}/", staging_base_prefix, staging_table_name);
            let staging_file_name = format!("{}.parquet", uuid::Uuid::new_v4());
            let staging_full_key = format!("{}{}", staging_key_prefix, staging_file_name);

            // Serialize Arrow data to Parquet and upload to staging.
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
                .bucket(&staging_bucket)
                .key(&staging_full_key)
                .body(aws_sdk_s3::primitives::ByteStream::from(buf))
                .send()
                .await
                .map_err(|e| ErrorHelper::from_aws(e).context("upload to S3").to_adbc())?;

            let cols = arrow_schema_to_athena_columns(&schema);

            // Create an EXTERNAL staging table so Athena can read the uploaded parquet.
            let create_staging_sql = format!(
                "CREATE EXTERNAL TABLE `{}` ({}) STORED AS PARQUET LOCATION 's3://{}/{}'",
                staging_table_name,
                cols.join(", "),
                staging_bucket,
                staging_key_prefix
            );
            submit_and_wait(&client, &connection_configuration, &create_staging_sql, &cancel_token, &current_query_id, false).await?;

            match resolved_mode {
                IngestMode::Create => {
                    // CTAS creates a managed table that supports subsequent INSERT INTO.
                    // Athena DDL (Hive) uses backtick-quoted identifiers; see DESIGN.md §5.
                    let loc = ingest_location.ok_or_else(|| {
                        ErrorHelper::invalid_state()
                            .message("athena.ingest.location not set for Create")
                            .to_adbc()
                    })?;
                    let s3_prefix_str = loc.strip_prefix("s3://").ok_or_else(|| {
                        ErrorHelper::invalid_argument()
                            .message("athena.ingest.location must start with s3://")
                            .to_adbc()
                    })?;
                    let (final_bucket, final_base_prefix) = crate::partition::parse_s3_prefix(s3_prefix_str)?;
                    let final_run_id = uuid::Uuid::new_v4().to_string().replace("-", "");
                    let final_prefix =
                        format!("{}{}/", final_base_prefix, final_run_id);
                    // CTAS uses Trino DML syntax; double-quoted identifiers required.
                    // See DESIGN.md §5 for the DDL vs DML quoting split.
                    let ctas_sql = format!(
                        "CREATE TABLE {} WITH (format = 'PARQUET', write_compression = 'SNAPPY', external_location = {}) AS SELECT * FROM {}",
                        sql.quote_identifier(&table_name),
                        sql.quote_string(&format!("s3://{final_bucket}/{final_prefix}")),
                        sql.quote_identifier(&staging_table_name)
                    );
                    submit_and_wait(&client, &connection_configuration, &ctas_sql, &cancel_token, &current_query_id, false).await?;
                }
                IngestMode::Append => {
                    // INSERT INTO uses Trino DML syntax; double-quoted identifiers required.
                    // See DESIGN.md §5 for the DDL vs DML quoting split.
                    let insert_sql = format!(
                        "INSERT INTO {} SELECT * FROM {}",
                        sql.quote_identifier(&table_name),
                        sql.quote_identifier(&staging_table_name)
                    );
                    submit_and_wait(&client, &connection_configuration, &insert_sql, &cancel_token, &current_query_id, false)
                        .await
                        .map_err(|mut error| {
                            // An incompatible existing table is a conflict in both append modes.
                            if error.status == Status::InvalidArguments
                                && error.message.contains(": TYPE_MISMATCH: Insert query has mismatched column types:")
                            {
                                error.status = Status::AlreadyExists;
                            }
                            error
                        })?;
                }
                _ => unreachable!("CreateAppend and Replace are resolved above"),
            }

            // Clean up the staging table and uploaded parquet file.
            let drop_staging_sql =
                format!("DROP TABLE IF EXISTS `{}`", staging_table_name);
            submit_and_wait(&client, &connection_configuration, &drop_staging_sql, &cancel_token, &current_query_id, false).await?;
            let _ = s3_client
                .delete_object()
                .bucket(&staging_bucket)
                .key(&staging_full_key)
                .send()
                .await;

            Ok(None)
        })
    }

    fn execute_partitions_unload(&self, query: &str) -> Result<PartitionedResult> {
        let output_location =
            self.state
                .connection_configuration
                .output_location
                .as_ref()
                .ok_or_else(|| {
                    ErrorHelper::invalid_state()
                .message("athena.output_location must be set to use unload_parquet execution mode")
                .to_adbc()
                })?;

        let output_s3_str = output_location.strip_prefix("s3://").ok_or_else(|| {
            ErrorHelper::invalid_argument()
                .message("athena.output_location must start with s3://")
                .to_adbc()
        })?;
        let (bucket, base_prefix) = parse_s3_prefix(output_s3_str)?;

        let unload_id = uuid::Uuid::new_v4().to_string().replace("-", "");
        let unload_prefix = format!("{}unload_{}/", base_prefix, unload_id);
        let unload_s3_uri = format!("s3://{}/{}", bucket, unload_prefix);

        let unload_sql = unload_statement(query, &unload_s3_uri);

        let result = self.run_query(
            &unload_sql,
            self.state.connection_configuration.reuse_results,
        )?;

        let manifest_url = result.data_manifest_location.ok_or_else(|| {
            ErrorHelper::internal(driverbase::location!())
                .context("execute UNLOAD query")
                .message("no DataManifestLocation in query response")
                .to_adbc()
        })?;
        let query_id = result.query_id;

        let store = self.state.build_object_store(&bucket)?;

        let parsed_manifest = Url::parse(&manifest_url).map_err(|e| {
            ErrorHelper::invalid_argument()
                .context("parse manifest URL")
                .message(format!("{e}"))
                .to_adbc()
        })?;
        let manifest_path = Path::from(parsed_manifest.path().trim_start_matches('/'));

        let manifest_bytes = self
            .state
            .rt
            .handle()
            .block_on(async { store.get(&manifest_path).await?.bytes().await })
            .map_err(|e| {
                ErrorHelper::io()
                    .context("read UNLOAD manifest")
                    .message(format!("{e}"))
                    .to_adbc()
            })?;

        let manifest_content = std::str::from_utf8(&manifest_bytes).map_err(|e| {
            ErrorHelper::io()
                .context("parse UNLOAD manifest")
                .message(format!("{e}"))
                .to_adbc()
        })?;

        let file_urls: Vec<String> = manifest_content
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(str::to_string)
            .collect();

        if file_urls.is_empty() {
            return Err(ErrorHelper::internal(driverbase::location!())
                .context("read UNLOAD manifest")
                .message(format!("manifest is empty: {}", manifest_url))
                .to_adbc());
        }

        let first_url = Url::parse(&file_urls[0]).map_err(|e| {
            ErrorHelper::invalid_argument()
                .context("parse parquet file URL")
                .message(format!("{e}"))
                .to_adbc()
        })?;
        let first_path = Path::from(first_url.path().trim_start_matches('/'));
        let schema = read_parquet_schema(self.state.rt.handle(), Arc::clone(&store), &first_path)?;

        let partitions = file_urls
            .iter()
            .map(|url| {
                PartitionDescriptor {
                    location: url.clone(),
                    file_type: FileType::Parquet,
                    query_id: query_id.clone(),
                }
                .to_bytes()
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(PartitionedResult {
            partitions,
            schema,
            rows_affected: -1,
        })
    }

    fn execute_partitions_csv(&self, query: &str) -> Result<PartitionedResult> {
        let result = self.run_query(query, self.state.connection_configuration.reuse_results)?;
        let csv_location = result.output_location.ok_or_else(|| {
            ErrorHelper::not_supported()
                .context("partition query results")
                .message("managed query results have no result file to partition")
                .to_adbc()
        })?;
        let schema = ResultFetcher::GetQueryResults
            .schema(&self.state, &result.query_id, self.cancel_token.clone())?
            .as_ref()
            .clone();
        let query_id = result.query_id;

        let partition = PartitionDescriptor {
            location: csv_location,
            file_type: FileType::Csv,
            query_id,
        }
        .to_bytes()?;

        Ok(PartitionedResult {
            partitions: vec![partition],
            schema,
            rows_affected: -1,
        })
    }
}

impl Statement for AthenaStatement {
    fn bind(&mut self, batch: arrow_array::RecordBatch) -> Result<()> {
        let reader = Box::new(crate::batch_reader::SingleBatchReader::new(batch));
        self.bind_stream = Some(reader);
        Ok(())
    }

    fn bind_stream(&mut self, reader: Box<dyn RecordBatchReader + Send>) -> Result<()> {
        self.bind_stream = Some(reader);
        Ok(())
    }

    fn execute(&mut self) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        self.reset_cancel_state();
        let query = self.require_query()?;
        if self.unloads(&query) {
            self.last_execution_mode = Some(ExecutionMode::UnloadParquet);
            return self.execute_unload(&query);
        }

        let (result, fetcher) = self.run_query_and_select_fetcher(
            &query,
            self.state.connection_configuration.reuse_results,
        )?;
        fetcher.fetch(&self.state, &result.query_id, self.cancel_token.clone())
    }

    fn execute_update(&mut self) -> Result<Option<i64>> {
        self.reset_cancel_state();
        if self.ingest_state.is_set() {
            return self.execute_bulk_ingest();
        }

        let query = self.require_query()?;
        self.run_query_and_select_fetcher(
            &query,
            self.state.connection_configuration.reuse_results,
        )?;
        Ok(None)
    }

    fn execute_schema(&mut self) -> Result<Schema> {
        self.reset_cancel_state();
        let query = self.require_query()?;
        match schema_only_statement(self.state.engine.sql_dialect(), &query)? {
            Some(schema_only) => {
                let (result, fetcher) = self.run_query_and_select_fetcher(&schema_only, false)?;
                let schema =
                    fetcher.schema(&self.state, &result.query_id, self.cancel_token.clone())?;
                Ok(schema.as_ref().clone())
            }
            None => Ok(Schema::empty()),
        }
    }

    fn execute_partitions(&mut self) -> Result<PartitionedResult> {
        self.reset_cancel_state();
        let query = self.require_query()?;

        if self.unloads(&query) {
            return self.execute_partitions_unload(&query);
        }
        if self.state.connection_configuration.execution_mode == ExecutionMode::GetQueryResultStream
        {
            return Err(ErrorHelper::not_supported()
                .context("partition query results")
                .message("the result stream has no partitions; use execute")
                .to_adbc());
        }
        self.execute_partitions_csv(&query)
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
        self.cancel_token.cancel();

        let query_id = self.current_query_id.lock().ok().and_then(|g| g.clone());
        if let Some(query_id) = query_id {
            let client = self.state.client.clone();
            let _ = self.state.rt.handle().block_on(async move {
                client
                    .stop_query_execution()
                    .query_execution_id(query_id)
                    .send()
                    .await
            });
        }
        Ok(())
    }
}

impl Optionable for AthenaStatement {
    type Option = OptionStatement;

    fn set_option(&mut self, key: Self::Option, value: OptionValue) -> Result<()> {
        if let OptionStatement::Other(k) = &key
            && self.state.try_set_option(k.as_str(), &value)?
        {
            return Ok(());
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
        match &key {
            OptionStatement::Other(k) if k.as_str() == "athena.statement.last_execution_mode" => {
                match &self.last_execution_mode {
                    Some(mode) => Ok(mode.to_string()),
                    None => Err(ErrorHelper::invalid_state()
                        .message("no query has been executed yet")
                        .to_adbc()),
                }
            }
            OptionStatement::Other(k) => self
                .state
                .connection_configuration
                .try_get_option(k.as_str())
                .unwrap_or_else(|| Err(ErrorHelper::get_unknown_option(&key).to_adbc())),
            _ => Err(ErrorHelper::get_unknown_option(&key).to_adbc()),
        }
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
                    arrow_schema::DataType::Int8 => "TINYINT",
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::EngineProfile;
    use crate::results::stream::ResultStreamClient;
    use adbc_core::error::{Error, Result};
    use arrow_array::{Int32Array, RecordBatch};
    use arrow_ipc::writer::StreamWriter;
    use arrow_schema::Schema;
    use arrow_schema::{DataType, Field};
    use aws_credential_types::Credentials;
    use aws_credential_types::provider::SharedCredentialsProvider;
    use aws_credential_types::provider::{ProvideCredentials, future};
    use aws_sdk_athena::config::IdentityCache;
    use aws_sdk_athena::operation::get_query_execution::GetQueryExecutionOutput;
    use aws_sdk_athena::operation::get_query_results::GetQueryResultsOutput;
    use aws_sdk_athena::operation::start_query_execution::{
        StartQueryExecutionError, StartQueryExecutionOutput,
    };
    use aws_sdk_athena::types::error::InternalServerException;
    use aws_sdk_athena::types::{
        ColumnInfo, Datum, QueryExecution, QueryExecutionState, QueryExecutionStatus,
        ResultConfiguration, ResultSet, ResultSetMetadata, Row,
    };
    use aws_smithy_http_client::test_util::ReplayEvent;
    use aws_smithy_http_client::test_util::StaticReplayClient;
    use aws_smithy_mocks::{MockResponseInterceptor, Rule, RuleMode, mock, mock_client};
    use aws_smithy_runtime_api::client::http::{
        HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpConnector,
    };
    use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
    use aws_smithy_runtime_api::client::result::ConnectorError;
    use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
    use aws_smithy_runtime_api::http::StatusCode;
    use aws_smithy_types::body::SdkBody;
    use aws_smithy_types::error::ErrorMetadata;
    use bytes::Bytes;
    use googletest::prelude::*;
    use rstest::*;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const MANAGED_RESULTS_REFUSAL: &str = r#"{"AthenaErrorCode":"INVALID_INPUT","Message":"GetQueryResultStream is supported only for queries that run on Athena DuckDB in a workgroup with managed query results enabled. Use GetQueryResults instead."}"#;

    type Response = http::Response<SdkBody>;

    fn response(status: u16, headers: &[(&str, &str)], body: Bytes) -> Response {
        let mut builder = http::Response::builder()
            .status(status)
            .header("content-length", body.len().to_string());
        for (name, value) in headers {
            builder = builder.header(*name, *value);
        }
        builder
            .body(SdkBody::from(body))
            .unwrap_or_else(|e| panic!("invalid test response: {e}"))
    }

    fn arrow_response(body: Bytes) -> Response {
        response(
            200,
            &[("content-type", "application/vnd.apache.arrow.stream")],
            body,
        )
    }

    fn error_response(status: u16, error_type: &str, body: &str) -> Response {
        response(
            status,
            &[
                ("content-type", "application/json"),
                ("x-amzn-errortype", error_type),
            ],
            Bytes::from(body.to_string()),
        )
    }

    fn stream_body(schema: &Schema, batches: &[RecordBatch]) -> Bytes {
        let mut writer = StreamWriter::try_new(Vec::new(), schema)
            .unwrap_or_else(|e| panic!("could not start the test stream: {e}"));
        for batch in batches {
            writer
                .write(batch)
                .unwrap_or_else(|e| panic!("could not write the test batch: {e}"));
        }
        writer
            .finish()
            .unwrap_or_else(|e| panic!("could not finish the test stream: {e}"));
        Bytes::from(
            writer
                .into_inner()
                .unwrap_or_else(|e| panic!("could not take the test stream: {e}")),
        )
    }

    fn two_row_body() -> Bytes {
        let schema = Schema::new(vec![
            Field::new("c_int", DataType::Int32, true).with_metadata(HashMap::from([(
                "ATHENA:type".to_string(),
                "INTEGER".to_string(),
            )])),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![Arc::new(Int32Array::from(vec![Some(3), None]))],
        )
        .unwrap_or_else(|e| panic!("could not build the test batch: {e}"));
        stream_body(&schema, &[batch])
    }

    #[derive(Clone, Debug)]
    struct OfflineStreamRouter {
        stream: StaticReplayClient,
    }

    impl HttpClient for OfflineStreamRouter {
        fn http_connector(
            &self,
            _settings: &HttpConnectorSettings,
            _components: &RuntimeComponents,
        ) -> SharedHttpConnector {
            SharedHttpConnector::new(self.clone())
        }
    }

    impl HttpConnector for OfflineStreamRouter {
        fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
            if request.uri().contains("/result-stream") {
                return self.stream.call(request);
            }
            HttpConnectorFuture::ready(
                StatusCode::try_from(418)
                    .map(|status| HttpResponse::new(status, SdkBody::from("not mocked")))
                    .map_err(|e| ConnectorError::other(e.into(), None)),
            )
        }
    }

    #[derive(Debug)]
    struct OfflineCountingCredentials {
        resolutions: Arc<AtomicUsize>,
    }

    impl ProvideCredentials for OfflineCountingCredentials {
        fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            self.resolutions.fetch_add(1, Ordering::Relaxed);
            future::ProvideCredentials::ready(Ok(Credentials::new(
                "key", "secret", None, None, "test",
            )))
        }
    }

    fn offline_stream_stub(responses: Vec<Response>) -> StaticReplayClient {
        StaticReplayClient::new(
            responses
                .into_iter()
                .map(|response| {
                    let request = http::Request::builder()
                        .uri("https://athena.test/query-executions/q/result-stream")
                        .body(SdkBody::empty())
                        .unwrap_or_else(|e| panic!("invalid test request: {e}"));
                    ReplayEvent::new(request, response)
                })
                .collect(),
        )
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap_or_else(|e| panic!("could not build test runtime: {e}"))
    }

    #[fixture]
    fn refuses_start_query_execution() -> Rule {
        mock!(Client::start_query_execution).then_error(|| {
            StartQueryExecutionError::InternalServerException(
                InternalServerException::builder()
                    .meta(
                        ErrorMetadata::builder()
                            .code("InternalServerException")
                            .message("execute_schema must not start a query for this statement")
                            .build(),
                    )
                    .build(),
            )
        })
    }

    fn column_info(name: &str, athena_type: &str) -> ColumnInfo {
        ColumnInfo::builder()
            .name(name)
            .r#type(athena_type)
            .build()
            .unwrap_or_else(|e| panic!("could not build ColumnInfo: {e}"))
    }

    fn athena_field(name: &str, data_type: DataType, athena_type: &str) -> Field {
        Field::new(name, data_type, true).with_metadata(HashMap::from([(
            "ATHENA:type".to_string(),
            athena_type.to_string(),
        )]))
    }

    const STREAM_NOT_SUPPORTED_ON_ENGINE_V3: &str = "[athena] could not set athena.statement.execution_mode: \"getqueryresultstream\" is not supported by Athena engine version 3; supported values are \"auto\", \"getqueryresults\", \"unload_parquet\"";

    fn engine_v3() -> &'static EngineProfile {
        EngineProfile::from_version_string("Athena engine version 3")
            .unwrap_or_else(|| panic!("engine version 3 is not a recognized engine"))
    }

    fn athena_duckdb() -> &'static EngineProfile {
        EngineProfile::from_version_string("Athena DuckDB")
            .unwrap_or_else(|| panic!("Athena DuckDB is not a recognized engine"))
    }

    fn offline_state(
        rule_mode: RuleMode,
        athena_responses: &[&Rule],
        engine: &'static EngineProfile,
        stream: &StaticReplayClient,
        resolutions: &Arc<AtomicUsize>,
    ) -> AthenaState {
        let rt = runtime();
        let mut mocks = MockResponseInterceptor::new().rule_mode(rule_mode);
        for rule in athena_responses {
            mocks = mocks.with_rule(rule);
        }
        let credentials = SharedCredentialsProvider::new(OfflineCountingCredentials {
            resolutions: Arc::clone(resolutions),
        });
        let router = OfflineStreamRouter {
            stream: stream.clone(),
        };
        let mut config = aws_sdk_athena::Config::builder()
            .behavior_version(aws_sdk_athena::config::BehaviorVersion::latest())
            .region(aws_sdk_athena::config::Region::new("us-east-1"))
            .http_client(router)
            .identity_cache(IdentityCache::lazy().build())
            .interceptor(mocks);
        config.set_credentials_provider(Some(credentials.clone()));
        let config = config.build();
        let result_stream =
            ResultStreamClient::new("https://athena.test", &config, credentials.clone())
                .unwrap_or_else(|e| panic!("could not build the stream client: {e}"));
        AthenaState {
            rt: Arc::new(rt),
            client: Client::from_conf(config),
            s3_client: mock_client!(aws_sdk_s3, RuleMode::Sequential, &[]),
            glue_client: mock_client!(aws_sdk_glue, RuleMode::Sequential, &[]),
            credentials_provider: Some(credentials),
            connection_configuration: ConnectionConfiguration::default(),
            engine,
            result_stream: Some(result_stream),
        }
    }

    fn offline_statement(athena_responses: &[&Rule]) -> AthenaStatement {
        AthenaStatement::new(offline_state(
            RuleMode::Sequential,
            athena_responses,
            engine_v3(),
            &offline_stream_stub(vec![]),
            &Arc::default(),
        ))
    }

    #[fixture]
    fn succeeded_two_column_query() -> [Rule; 3] {
        let start = mock!(Client::start_query_execution)
            .match_requests(|request| {
                request.query_string()
                    == Some(
                        "SELECT * FROM (\nSELECT 1 AS n, 'a' AS s\n) AS _adbc_schema_only LIMIT 0",
                    )
            })
            .then_output(|| {
                StartQueryExecutionOutput::builder()
                    .query_execution_id("query-1")
                    .build()
            });
        let status = QueryExecutionStatus::builder()
            .state(QueryExecutionState::Succeeded)
            .build();
        let query_execution = QueryExecution::builder()
            .query_execution_id("query-1")
            .status(status)
            .build();
        let poll = mock!(Client::get_query_execution)
            .match_requests(|request| request.query_execution_id() == Some("query-1"))
            .then_output(move || {
                GetQueryExecutionOutput::builder()
                    .query_execution(query_execution.clone())
                    .build()
            });
        let metadata = ResultSetMetadata::builder()
            .column_info(column_info("n", "integer"))
            .column_info(column_info("s", "varchar"))
            .build();
        let result_set = ResultSet::builder().result_set_metadata(metadata).build();
        let results = mock!(Client::get_query_results)
            .match_requests(|request| request.query_execution_id() == Some("query-1"))
            .then_output(move || {
                GetQueryResultsOutput::builder()
                    .result_set(result_set.clone())
                    .build()
            });
        [start, poll, results]
    }

    #[fixture]
    fn query_succeeds() -> [Rule; 2] {
        query_succeeds_with_results_in(None)
    }

    fn query_succeeds_with_results_in(output_location: Option<&str>) -> [Rule; 2] {
        let start = mock!(Client::start_query_execution)
            .sequence()
            .output(|| {
                StartQueryExecutionOutput::builder()
                    .query_execution_id("query-1")
                    .build()
            })
            .repeatedly()
            .build();
        let status = QueryExecutionStatus::builder()
            .state(QueryExecutionState::Succeeded)
            .build();
        let query_execution = QueryExecution::builder()
            .query_execution_id("query-1")
            .status(status)
            .set_result_configuration(output_location.map(|location| {
                ResultConfiguration::builder()
                    .output_location(location)
                    .build()
            }))
            .build();
        let poll = mock!(Client::get_query_execution)
            .sequence()
            .output(move || {
                GetQueryExecutionOutput::builder()
                    .query_execution(query_execution.clone())
                    .build()
            })
            .repeatedly()
            .build();
        [start, poll]
    }

    #[fixture]
    fn text_results_one_row() -> Rule {
        text_result("n", "integer", "1")
    }

    fn text_result(name: &str, athena_type: &str, value: &str) -> Rule {
        let metadata = ResultSetMetadata::builder()
            .column_info(column_info(name, athena_type))
            .build();
        let result_set = ResultSet::builder()
            .result_set_metadata(metadata)
            .rows(
                Row::builder()
                    .data(Datum::builder().var_char_value(name).build())
                    .build(),
            )
            .rows(
                Row::builder()
                    .data(Datum::builder().var_char_value(value).build())
                    .build(),
            )
            .build();
        mock!(Client::get_query_results)
            .sequence()
            .output(move || {
                GetQueryResultsOutput::builder()
                    .result_set(result_set.clone())
                    .build()
            })
            .repeatedly()
            .build()
    }

    fn stream_serves_two_rows() -> StaticReplayClient {
        offline_stream_stub(vec![arrow_response(two_row_body())])
    }

    fn stream_refuses(status: u16, error_type: &str, body: &str) -> StaticReplayClient {
        offline_stream_stub(vec![error_response(status, error_type, body)])
    }

    fn request_count(stream: &StaticReplayClient) -> usize {
        stream.actual_requests().count()
    }

    fn statement(
        engine: &'static EngineProfile,
        rules: &[&Rule],
        stream: &StaticReplayClient,
    ) -> AthenaStatement {
        statement_with_counted_resolutions(&Arc::default(), engine, rules, stream)
    }

    fn statement_with_counted_resolutions(
        resolutions: &Arc<AtomicUsize>,
        engine: &'static EngineProfile,
        rules: &[&Rule],
        stream: &StaticReplayClient,
    ) -> AthenaStatement {
        let mut statement = AthenaStatement::new(offline_state(
            RuleMode::MatchAny,
            rules,
            engine,
            stream,
            resolutions,
        ));
        statement
            .set_sql_query("SELECT 1")
            .unwrap_or_else(|e| panic!("set_sql_query failed: {e}"));
        statement
    }

    fn row_count(statement: &mut AthenaStatement) -> Result<usize> {
        let reader = statement.execute()?;
        reader
            .map(|b| b.map(|b| b.num_rows()))
            .sum::<std::result::Result<usize, arrow_schema::ArrowError>>()
            .map_err(|e| {
                ErrorHelper::internal(driverbase::location!())
                    .message(e.to_string())
                    .to_adbc()
            })
    }

    fn last_execution_mode(statement: &AthenaStatement) -> Result<String> {
        statement.get_option_string(OptionStatement::Other(
            "athena.statement.last_execution_mode".to_string(),
        ))
    }

    fn pin_stream(statement: &mut AthenaStatement) -> Result<()> {
        statement.set_option(
            OptionStatement::Other("athena.statement.execution_mode".to_string()),
            OptionValue::String("getqueryresultstream".to_string()),
        )
    }

    mod execute {
        use super::*;

        #[rstest]
        #[case::athena_duckdb_managed_results(athena_duckdb(), None, 2, "getqueryresultstream", 1)]
        #[case::athena_duckdb_customer_bucket(
            athena_duckdb(),
            Some("s3://bucket/results/query-1.csv"),
            1,
            "getqueryresults",
            0
        )]
        #[case::engine_v3(engine_v3(), None, 1, "getqueryresults", 0)]
        fn test_reads_results_through_the_fetcher_auto_selects(
            #[case] engine: &'static EngineProfile,
            #[case] output_location: Option<&str>,
            #[case] rows: usize,
            #[case] mode: &str,
            #[case] stream_requests: usize,
            text_results_one_row: Rule,
        ) -> Result<()> {
            let [start, poll] = query_succeeds_with_results_in(output_location);
            let requests = stream_serves_two_rows();
            let mut statement =
                statement(engine, &[&start, &poll, &text_results_one_row], &requests);

            let read = row_count(&mut statement);

            assert_that!(read, ok(eq(&rows)));
            assert_that!(last_execution_mode(&statement), ok(eq(mode)));
            assert_that!(request_count(&requests), eq(stream_requests));
            Ok(())
        }

        #[rstest]
        #[case::access_denied(
            403,
            "AccessDeniedException",
            r#"{"Message":"denied"}"#,
            Status::Unauthorized
        )]
        #[case::no_managed_results(
            400,
            "InvalidRequestException",
            MANAGED_RESULTS_REFUSAL,
            Status::NotImplemented
        )]
        fn test_surfaces_a_refusal_under_auto(
            #[case] status: u16,
            #[case] error_type: &'static str,
            #[case] body: &'static str,
            #[case] expected: Status,
            query_succeeds: [Rule; 2],
            text_results_one_row: Rule,
        ) -> Result<()> {
            let [start, poll] = query_succeeds;
            let requests = stream_refuses(status, error_type, body);
            let mut statement = statement(
                athena_duckdb(),
                &[&start, &poll, &text_results_one_row],
                &requests,
            );

            let result = statement.execute().map(|_| ());

            assert_that!(result, err(field!(&Error.status, eq(expected))));
            assert_that!(request_count(&requests), eq(1));
            assert_that!(text_results_one_row.num_calls(), eq(0));
            Ok(())
        }

        #[rstest]
        fn test_asks_the_stream_again_after_a_refusal(
            query_succeeds: [Rule; 2],
            text_results_one_row: Rule,
        ) -> Result<()> {
            let [start, poll] = query_succeeds;
            let refusal =
                || error_response(403, "AccessDeniedException", r#"{"Message":"denied"}"#);
            let requests = offline_stream_stub(vec![refusal(), refusal()]);
            let mut statement = statement(
                athena_duckdb(),
                &[&start, &poll, &text_results_one_row],
                &requests,
            );
            pin_stream(&mut statement)?;

            let first = statement.execute().map(|_| ());
            let second = statement.execute().map(|_| ());

            assert_that!(first, err(field!(&Error.status, eq(Status::Unauthorized))));
            assert_that!(second, err(field!(&Error.status, eq(Status::Unauthorized))));
            assert_that!(request_count(&requests), eq(2));
            assert_that!(text_results_one_row.num_calls(), eq(0));
            Ok(())
        }

        #[rstest]
        fn test_asks_the_pinned_stream_for_a_customer_bucket_result(
            text_results_one_row: Rule,
        ) -> Result<()> {
            let [start, poll] =
                query_succeeds_with_results_in(Some("s3://bucket/results/query-1.csv"));
            let requests = stream_refuses(400, "InvalidRequestException", MANAGED_RESULTS_REFUSAL);
            let mut statement = statement(
                athena_duckdb(),
                &[&start, &poll, &text_results_one_row],
                &requests,
            );
            pin_stream(&mut statement)?;

            let result = statement.execute().map(|_| ());

            assert_that!(
                result,
                err(field!(&Error.status, eq(Status::NotImplemented)))
            );
            assert_that!(request_count(&requests), eq(1));
            assert_that!(text_results_one_row.num_calls(), eq(0));
            Ok(())
        }

        #[rstest]
        fn test_resolves_credentials_once_for_the_api_client_and_the_stream(
            query_succeeds: [Rule; 2],
            text_results_one_row: Rule,
        ) -> Result<()> {
            let [start, poll] = query_succeeds;
            let requests = offline_stream_stub(vec![
                arrow_response(two_row_body()),
                arrow_response(two_row_body()),
            ]);
            let resolutions = Arc::<AtomicUsize>::default();
            let mut statement = statement_with_counted_resolutions(
                &resolutions,
                athena_duckdb(),
                &[&start, &poll, &text_results_one_row],
                &requests,
            );

            row_count(&mut statement)?;
            let rows = row_count(&mut statement);

            assert_that!(rows, ok(eq(&2)));
            assert_that!(resolutions.load(Ordering::Relaxed), eq(1));
            Ok(())
        }
    }

    mod execute_schema {
        use super::*;

        mod on_athena_duckdb {
            use super::*;

            #[rstest]
            fn test_reads_the_schema_from_the_stream(
                query_succeeds: [Rule; 2],
                text_results_one_row: Rule,
            ) -> Result<()> {
                let [start, poll] = query_succeeds;
                let requests = stream_serves_two_rows();
                let mut statement = statement(
                    athena_duckdb(),
                    &[&start, &poll, &text_results_one_row],
                    &requests,
                );

                let schema = statement.execute_schema();

                assert_that!(
                    schema,
                    ok(eq(&Schema::new(vec![athena_field(
                        "c_int",
                        DataType::Int32,
                        "INTEGER"
                    )])))
                );
                assert_that!(
                    last_execution_mode(&statement),
                    ok(eq("getqueryresultstream"))
                );
                assert_that!(request_count(&requests), eq(1));
                assert_that!(text_results_one_row.num_calls(), eq(0));
                Ok(())
            }
        }

        mod when_the_statement_returns_an_update_count {
            use super::*;

            #[rstest]
            #[case("INSERT INTO t SELECT 1")]
            #[case("CREATE TABLE t (x int)")]
            #[case("UNLOAD (SELECT 1) TO 's3://b/p/' WITH (format = 'PARQUET')")]
            #[case("PREPARE p FROM SELECT 1")]
            fn test_returns_an_empty_schema(
                #[case] query: &str,
                refuses_start_query_execution: Rule,
            ) -> Result<()> {
                let mut statement = offline_statement(&[&refuses_start_query_execution]);
                statement.set_sql_query(query)?;

                let schema = statement.execute_schema();

                assert_that!(schema, ok(eq(&Schema::empty())));
                Ok(())
            }

            #[rstest]
            #[case("INSERT INTO t SELECT 1")]
            #[case("CREATE TABLE t (x int)")]
            #[case("UNLOAD (SELECT 1) TO 's3://b/p/' WITH (format = 'PARQUET')")]
            #[case("PREPARE p FROM SELECT 1")]
            fn test_does_not_start_a_query(
                #[case] query: &str,
                refuses_start_query_execution: Rule,
            ) -> Result<()> {
                let mut statement = offline_statement(&[&refuses_start_query_execution]);
                statement.set_sql_query(query)?;

                statement.execute_schema()?;

                assert_that!(refuses_start_query_execution.num_calls(), eq(0));
                Ok(())
            }
        }

        mod when_the_statement_is_not_supported {
            use super::*;

            #[rstest]
            #[case("SHOW TABLES")]
            #[case("DESCRIBE t")]
            #[case("EXPLAIN SELECT 1")]
            #[case("EXECUTE p")]
            #[case("EXPLAIN ANALYZE SELECT 1")]
            fn test_returns_not_implemented(
                #[case] query: &str,
                refuses_start_query_execution: Rule,
            ) -> Result<()> {
                let mut statement = offline_statement(&[&refuses_start_query_execution]);
                statement.set_sql_query(query)?;

                let schema = statement.execute_schema();

                assert_that!(
                    schema,
                    err(field!(&Error.status, eq(Status::NotImplemented)))
                );
                Ok(())
            }

            #[rstest]
            #[case("SHOW TABLES")]
            #[case("DESCRIBE t")]
            #[case("EXPLAIN SELECT 1")]
            #[case("EXECUTE p")]
            #[case("EXPLAIN ANALYZE SELECT 1")]
            fn test_does_not_start_a_query(
                #[case] query: &str,
                refuses_start_query_execution: Rule,
            ) -> Result<()> {
                let mut statement = offline_statement(&[&refuses_start_query_execution]);
                statement.set_sql_query(query)?;

                let _ = statement.execute_schema();

                assert_that!(refuses_start_query_execution.num_calls(), eq(0));
                Ok(())
            }
        }

        mod when_the_statement_is_a_query {
            use super::*;

            #[rstest]
            fn test_maps_result_set_metadata_to_arrow_schema(
                succeeded_two_column_query: [Rule; 3],
            ) -> Result<()> {
                let mut statement = offline_statement(&succeeded_two_column_query.each_ref());
                statement.set_sql_query("SELECT 1 AS n, 'a' AS s")?;

                let schema = statement.execute_schema();

                assert_that!(
                    schema,
                    ok(eq(&Schema::new(vec![
                        athena_field("n", DataType::Int32, "INTEGER"),
                        athena_field("s", DataType::Utf8, "VARCHAR"),
                    ])))
                );
                Ok(())
            }

            #[rstest]
            fn test_records_getqueryresults_as_the_last_execution_mode_in_unload_mode(
                succeeded_two_column_query: [Rule; 3],
            ) -> Result<()> {
                let mut statement = offline_statement(&succeeded_two_column_query.each_ref());
                statement.set_option(
                    OptionStatement::Other("athena.statement.execution_mode".to_string()),
                    OptionValue::String("unload_parquet".to_string()),
                )?;
                statement.set_sql_query("SELECT 1 AS n, 'a' AS s")?;

                statement.execute_schema()?;

                let last_execution_mode = statement.get_option_string(OptionStatement::Other(
                    "athena.statement.last_execution_mode".to_string(),
                ));
                assert_that!(last_execution_mode, ok(eq("getqueryresults")));
                Ok(())
            }
        }
    }

    mod set_option {
        use super::*;

        #[rstest]
        fn test_rejects_the_stream_execution_mode_on_engine_v3() {
            let mut statement = offline_statement(&[]);
            let option = OptionStatement::Other("athena.statement.execution_mode".to_string());

            let result = statement.set_option(
                option.clone(),
                OptionValue::String("getqueryresultstream".to_string()),
            );

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(Error.message, eq(STREAM_NOT_SUPPORTED_ON_ENGINE_V3))
                ])
            );
            assert_that!(statement.get_option_string(option), ok(eq("auto")));
        }
    }

    mod execute_update {
        use super::*;
        use adbc_core::options::IngestMode;
        use arrow_array::{Int32Array, RecordBatch};
        use aws_sdk_s3::operation::delete_object::DeleteObjectOutput;
        use aws_sdk_s3::operation::put_object::PutObjectOutput;
        use std::sync::Mutex;

        fn records_started_queries(queries: Arc<Mutex<Vec<String>>>) -> Rule {
            mock!(Client::start_query_execution)
                .match_requests(move |request| {
                    queries
                        .lock()
                        .unwrap_or_else(|e| panic!("queries lock poisoned: {e}"))
                        .push(request.query_string().unwrap_or_default().to_string());
                    true
                })
                .sequence()
                .output(|| {
                    StartQueryExecutionOutput::builder()
                        .query_execution_id("query-1")
                        .build()
                })
                .repeatedly()
                .build()
        }

        fn queries_succeed() -> Rule {
            let status = QueryExecutionStatus::builder()
                .state(QueryExecutionState::Succeeded)
                .build();
            let query_execution = QueryExecution::builder()
                .query_execution_id("query-1")
                .status(status)
                .build();
            mock!(Client::get_query_execution)
                .sequence()
                .output(move || {
                    GetQueryExecutionOutput::builder()
                        .query_execution(query_execution.clone())
                        .build()
                })
                .repeatedly()
                .build()
        }

        fn ingest_statement(start: &Rule, poll: &Rule, mode: IngestMode) -> AthenaStatement {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap_or_else(|e| panic!("could not build test runtime: {e}"));
            let client = mock_client!(aws_sdk_athena, RuleMode::MatchAny, &[start, poll]);
            let put = mock!(aws_sdk_s3::Client::put_object)
                .sequence()
                .output(|| PutObjectOutput::builder().build())
                .repeatedly()
                .build();
            let delete = mock!(aws_sdk_s3::Client::delete_object)
                .sequence()
                .output(|| DeleteObjectOutput::builder().build())
                .repeatedly()
                .build();
            let glue_client = mock_client!(aws_sdk_glue, RuleMode::Sequential, &[]);
            let s3_client = mock_client!(aws_sdk_s3, RuleMode::MatchAny, &[&put, &delete]);
            let mut connection_configuration = ConnectionConfiguration::default();
            connection_configuration.catalog = "connection_catalog".to_string();
            connection_configuration.schema = "connection_schema".to_string();
            connection_configuration.ingest_location = Some("s3://bucket/ingest/".to_string());
            connection_configuration.ingest_staging_location =
                Some("s3://bucket/staging/".to_string());
            let mut statement = AthenaStatement::new(AthenaState {
                rt: Arc::new(rt),
                client,
                glue_client,
                s3_client,
                credentials_provider: None,
                connection_configuration,
                engine: engine_v3(),
                result_stream: None,
            });
            for (key, value) in [
                (OptionStatement::TargetTable, "target_table".to_string()),
                (OptionStatement::TargetCatalog, "target_catalog".to_string()),
                (OptionStatement::TargetDbSchema, "target_schema".to_string()),
                (OptionStatement::IngestMode, mode.into()),
            ] {
                statement
                    .set_option(key, OptionValue::String(value))
                    .unwrap();
            }
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
            let batch =
                RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1]))]).unwrap();
            statement.bind(batch).unwrap();
            statement
        }

        mod when_ingesting_into_another_catalog_and_schema {
            use super::*;

            /// Every query must run in the ingest target's catalog and schema.
            fn starts_queries_in_the_target_namespace() -> Rule {
                mock!(Client::start_query_execution)
                    .match_requests(|request| {
                        request.query_execution_context().is_some_and(|context| {
                            context.catalog() == Some("target_catalog")
                                && context.database() == Some("target_schema")
                        })
                    })
                    .sequence()
                    .output(|| {
                        StartQueryExecutionOutput::builder()
                            .query_execution_id("query-1")
                            .build()
                    })
                    .repeatedly()
                    .build()
            }

            #[rstest]
            #[case(IngestMode::Create, 3)]
            #[case(IngestMode::Append, 3)]
            #[case(IngestMode::Replace, 4)]
            fn test_runs_every_query_in_the_target_namespace(
                #[case] mode: IngestMode,
                #[case] expected_queries: usize,
            ) {
                let start = starts_queries_in_the_target_namespace();
                let poll = queries_succeed();
                let mut statement = ingest_statement(&start, &poll, mode);

                let result = statement.execute_update();

                assert_that!(result, ok(anything()));
                assert_that!(start.num_calls(), eq(expected_queries));
            }
        }

        mod when_rendering_the_ingest_statements {
            use super::*;

            #[test]
            fn test_creates_the_table_with_quoted_identifiers_and_a_quoted_location() {
                let queries = Arc::new(Mutex::new(Vec::new()));
                let start = records_started_queries(Arc::clone(&queries));
                let poll = queries_succeed();
                let mut statement = ingest_statement(&start, &poll, IngestMode::Create);

                statement
                    .execute_update()
                    .unwrap_or_else(|e| panic!("execute_update failed: {e}"));

                let queries = queries
                    .lock()
                    .unwrap_or_else(|e| panic!("queries lock poisoned: {e}"));
                assert_that!(
                    queries[1],
                    matches_regex(
                        r#"^CREATE TABLE "target_table" WITH \(format = 'PARQUET', write_compression = 'SNAPPY', external_location = 's3://bucket/ingest/[0-9a-f]{32}/'\) AS SELECT \* FROM "staging_[0-9a-f]{32}"$"#
                    )
                );
            }

            #[test]
            fn test_appends_with_quoted_identifiers() {
                let queries = Arc::new(Mutex::new(Vec::new()));
                let start = records_started_queries(Arc::clone(&queries));
                let poll = queries_succeed();
                let mut statement = ingest_statement(&start, &poll, IngestMode::Append);

                statement
                    .execute_update()
                    .unwrap_or_else(|e| panic!("execute_update failed: {e}"));

                let queries = queries
                    .lock()
                    .unwrap_or_else(|e| panic!("queries lock poisoned: {e}"));
                assert_that!(
                    queries[1],
                    matches_regex(
                        r#"^INSERT INTO "target_table" SELECT \* FROM "staging_[0-9a-f]{32}"$"#
                    )
                );
            }
        }
    }

    mod execute_partitions {
        use super::*;

        #[rstest]
        fn test_fails_as_not_supported_when_the_stream_is_pinned(
            query_succeeds: [Rule; 2],
        ) -> Result<()> {
            let [start, poll] = query_succeeds;
            let mut statement = statement(
                athena_duckdb(),
                &[&start, &poll],
                &offline_stream_stub(vec![]),
            );
            pin_stream(&mut statement)?;

            let result = statement.execute_partitions().map(|_| ());

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::NotImplemented)),
                    field!(
                        Error.message,
                        eq(
                            "[athena] could not partition query results: the result stream has no partitions; use execute"
                        )
                    )
                ])
            );
            assert_that!(start.num_calls(), eq(0));
            Ok(())
        }

        #[rstest]
        fn test_fails_as_not_supported_on_managed_query_results(
            query_succeeds: [Rule; 2],
            text_results_one_row: Rule,
        ) -> Result<()> {
            let [start, poll] = query_succeeds;
            let mut statement = statement(
                athena_duckdb(),
                &[&start, &poll, &text_results_one_row],
                &offline_stream_stub(vec![]),
            );

            let result = statement.execute_partitions().map(|_| ());

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::NotImplemented)),
                    field!(
                        Error.message,
                        eq(
                            "[athena] could not partition query results: managed query results have no result file to partition"
                        )
                    )
                ])
            );
            Ok(())
        }
    }
}
