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
use crate::batch_reader::{AthenaBatchReader, column_info_to_schema};
use crate::error::ErrorHelper;
use crate::parquet_reader::{AthenaParquetReader, UnloadCleanupScope};
use crate::partition::{FileType, PartitionDescriptor, parse_s3_prefix, read_parquet_schema};
use crate::state::{AthenaState, ExecutionMode};
use adbc_core::error::{Result, Status};
use adbc_core::options::{OptionStatement, OptionValue};
use adbc_core::{Optionable, PartitionedResult, Statement};
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, Schema, SchemaRef};
use aws_sdk_athena::Client;
use driverbase::bulk_ingest::BulkIngestState;
use driverbase::error::ErrorHelper as _;
use object_store::ObjectStoreExt;
use object_store::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use url::Url;

/// Default client-side poll timeout: the maximum wall-clock time
/// [`submit_and_wait`] waits for a query to reach a terminal state before
/// giving up.
///
/// Set well above Athena's own query timeout so it fires only on a genuinely
/// stuck (never-terminal) query, not on a legitimately long-running one.
/// Override it with the [`POLL_TIMEOUT_ENV_VAR`] environment variable.
const DEFAULT_POLL_TIMEOUT: Duration = Duration::from_secs(3600);

/// Environment variable (whole seconds) that overrides [`DEFAULT_POLL_TIMEOUT`].
/// An unset or unparseable value falls back to the default.
const POLL_TIMEOUT_ENV_VAR: &str = "ATHENA_ADBC_POLL_TIMEOUT_SECS";

/// Upper bound (24 hours) on the resolved poll timeout. An override is clamped
/// to this so an absurdly large value cannot overflow the deadline arithmetic
/// (`Instant + Duration` panics on overflow); it is far beyond any real Athena
/// query, so the clamp never shortens a legitimate timeout.
const MAX_POLL_TIMEOUT: Duration = Duration::from_secs(86_400);

/// Resolves the client-side poll timeout from the [`POLL_TIMEOUT_ENV_VAR`]
/// environment variable via [`poll_timeout_from`].
fn resolve_poll_timeout() -> Duration {
    poll_timeout_from(std::env::var(POLL_TIMEOUT_ENV_VAR).ok())
}

/// Parses a raw [`POLL_TIMEOUT_ENV_VAR`] value (whole seconds) into a poll
/// timeout, falling back to [`DEFAULT_POLL_TIMEOUT`] when it is absent or not a
/// valid `u64`, and clamping any override to [`MAX_POLL_TIMEOUT`].
fn poll_timeout_from(raw: Option<String>) -> Duration {
    raw.and_then(|value| value.parse::<u64>().ok())
        .map_or(DEFAULT_POLL_TIMEOUT, Duration::from_secs)
        .min(MAX_POLL_TIMEOUT)
}

/// Fire a best-effort, fire-and-forget `StopQueryExecution` for an abandoned
/// query.
///
/// The call is spawned onto the current runtime and is not awaited, so a slow
/// or hung stop cannot delay the caller's return. Any error is ignored:
/// stopping the query keeps it from running (and billing) after the client has
/// stopped waiting, but is a courtesy, not a correctness guarantee.
fn stop_query_best_effort(client: &Client, query_id: &str) {
    let client = client.clone();
    let query_id = query_id.to_string();
    tokio::spawn(async move {
        let _ = client
            .stop_query_execution()
            .query_execution_id(query_id)
            .send()
            .await;
    });
}

/// Fire a best-effort stop and build the [`Status::Timeout`] error returned
/// when `poll_timeout` elapses before the query reaches a terminal state.
fn poll_timed_out(client: &Client, query_id: &str, poll_timeout: Duration) -> Result<QueryResult> {
    stop_query_best_effort(client, query_id);
    Err(ErrorHelper::timeout()
        .context("execute query")
        .message(format!(
            "query {query_id} did not reach a terminal state within {poll_timeout:?}"
        ))
        .to_adbc())
}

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
///
/// Delegates to [`submit_and_wait_bounded`] with the client-side poll timeout
/// resolved from the environment (see [`DEFAULT_POLL_TIMEOUT`]).
#[allow(clippy::too_many_arguments)]
async fn submit_and_wait(
    client: &Client,
    output_location: &Option<String>,
    workgroup: &str,
    catalog: &str,
    schema: &str,
    query: &str,
    cancel_token: &CancellationToken,
    current_query_id: &Arc<Mutex<Option<String>>>,
    reuse_results: bool,
    reuse_results_max_age_minutes: Option<i32>,
) -> Result<QueryResult> {
    submit_and_wait_bounded(
        client,
        output_location,
        workgroup,
        catalog,
        schema,
        query,
        cancel_token,
        current_query_id,
        reuse_results,
        reuse_results_max_age_minutes,
        resolve_poll_timeout(),
    )
    .await
}

/// Submit a query to Athena and poll until it reaches a terminal state or the
/// client-side wall-clock `poll_timeout` elapses, whichever comes first.
///
/// Polling follows a fixed exponential backoff cadence. The query returns as
/// soon as it is observed to have succeeded, failed or been cancelled.
/// `poll_timeout` is a wall-clock upper bound enforced around each poll and the
/// waits between polls, so a query that never reaches a terminal state (and is
/// never cancelled by the caller) fails with a [`Status::Timeout`] error
/// instead of looping forever. On timeout the query is sent a best-effort
/// `StopQueryExecution` so it does not keep running on Athena after the client
/// gives up.
#[allow(clippy::too_many_arguments)]
async fn submit_and_wait_bounded(
    client: &Client,
    output_location: &Option<String>,
    workgroup: &str,
    catalog: &str,
    schema: &str,
    query: &str,
    cancel_token: &CancellationToken,
    current_query_id: &Arc<Mutex<Option<String>>>,
    reuse_results: bool,
    reuse_results_max_age_minutes: Option<i32>,
    poll_timeout: Duration,
) -> Result<QueryResult> {
    let span = tracing::debug_span!("athena.submit_and_wait", query_id = tracing::field::Empty);
    let _guard = span.enter();

    let mut result_config_builder = aws_sdk_athena::types::ResultConfiguration::builder();
    if let Some(loc) = output_location {
        result_config_builder = result_config_builder.output_location(loc);
    }

    let query_context = aws_sdk_athena::types::QueryExecutionContext::builder()
        .catalog(catalog)
        .database(schema)
        .build();

    let submit_start = Instant::now();
    let mut start_query = client
        .start_query_execution()
        .query_string(query)
        .work_group(workgroup)
        .query_execution_context(query_context)
        .result_configuration(result_config_builder.build());

    if reuse_results {
        let reuse_config = aws_sdk_athena::types::ResultReuseConfiguration::builder()
            .result_reuse_by_age_configuration(
                aws_sdk_athena::types::ResultReuseByAgeConfiguration::builder()
                    .enabled(true)
                    .set_max_age_in_minutes(reuse_results_max_age_minutes)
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

    let deadline = Instant::now() + poll_timeout;
    let mut backoff = Backoff::new(100, 750, 1.25);
    let mut poll_count: u32 = 0;
    loop {
        // Enforce the wall-clock deadline around the GetQueryExecution await
        // itself, not just between polls: the poll races the cancel token and a
        // sleep that fires at the deadline, so a hung call — or a terminal
        // status that only arrives after the deadline — trips the timeout
        // instead of slipping past it. `biased` makes the deadline win a tie
        // against a poll that completes at the same instant.
        let remaining = match deadline.checked_duration_since(Instant::now()) {
            Some(remaining) => remaining,
            None => return poll_timed_out(client, &query_id, poll_timeout),
        };

        let status_resp = tokio::select! {
            biased;
            _ = cancel_token.cancelled() => {
                return Err(ErrorHelper::cancelled()
                    .context("execute query")
                    .message("cancelled")
                    .to_adbc());
            }
            _ = tokio::time::sleep(remaining) => {
                return poll_timed_out(client, &query_id, poll_timeout);
            }
            resp = client
                .get_query_execution()
                .query_execution_id(&query_id)
                .send() => {
                resp.map_err(|e| {
                    ErrorHelper::from_aws(e)
                        .context("poll query execution")
                        .to_adbc()
                })?
            }
        };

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
                // Non-terminal: wait out the backoff before polling again, but
                // let a cancellation or the deadline cut the wait short. A wait
                // truncated by the deadline falls through to the top of the
                // loop, which returns the timeout.
                let delay = match deadline.checked_duration_since(Instant::now()) {
                    Some(remaining) => backoff.next_delay().min(remaining),
                    None => return poll_timed_out(client, &query_id, poll_timeout),
                };
                tokio::select! {
                    biased;
                    _ = cancel_token.cancelled() => {
                        return Err(ErrorHelper::cancelled()
                            .context("execute query")
                            .message("cancelled")
                            .to_adbc());
                    }
                    _ = tokio::time::sleep(delay) => {}
                }
            }
        }
    }
}

/// Wrapper so that `execute()` can return either reader type.
enum ExecuteResult {
    Api(AthenaBatchReader),
    Parquet(AthenaParquetReader),
}

impl Iterator for ExecuteResult {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Api(r) => r.next(),
            Self::Parquet(r) => r.next(),
        }
    }
}

impl RecordBatchReader for ExecuteResult {
    fn schema(&self) -> SchemaRef {
        match self {
            Self::Api(r) => r.schema(),
            Self::Parquet(r) => r.schema(),
        }
    }
}

impl AthenaStatement {
    fn execute_unload(&self, query: &str) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        let output_location = self.state.output_location.as_ref().ok_or_else(|| {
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

        let unload_sql = format!(
            "UNLOAD ({}) TO '{}' WITH (format = 'PARQUET', compression = 'SNAPPY')",
            query, unload_s3_uri
        );

        let client = self.state.client.clone();
        let output_loc = self.state.output_location.clone();
        let result = self.state.rt.handle().block_on(submit_and_wait(
            &client,
            &output_loc,
            &self.state.workgroup,
            &self.state.catalog,
            &self.state.schema,
            &unload_sql,
            &self.cancel_token,
            &self.current_query_id,
            self.state.reuse_results,
            self.state.reuse_results_max_age_minutes,
        ))?;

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
            self.state.unload_reader_target_partitions,
            self.state.read_batch_rows as usize,
            Some(UnloadCleanupScope {
                bucket: bucket.clone(),
                prefix: unload_prefix.clone(),
            }),
            self.cancel_token.clone(),
        )?;

        Ok(Box::new(ExecuteResult::Parquet(reader)))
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
        let staging_location = self.state.ingest_staging_location.clone().ok_or_else(|| {
            ErrorHelper::invalid_state()
                .message("athena.ingest.staging_location not set")
                .to_adbc()
        })?;
        let ingest_location = self.state.ingest_location.clone();

        let client = self.state.client.clone();
        let s3_client = self.state.s3_client.clone();
        let output_location = self.state.output_location.clone();
        let workgroup = self.state.workgroup.clone();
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
                    submit_and_wait(&client, &output_location, &workgroup, &catalog, &db_schema, &drop_sql, &cancel_token, &current_query_id, false, None).await?;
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
            submit_and_wait(&client, &output_location, &workgroup, &catalog, &db_schema, &create_staging_sql, &cancel_token, &current_query_id, false, None).await?;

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
                        "CREATE TABLE \"{}\" WITH (format = 'PARQUET', write_compression = 'SNAPPY', external_location = 's3://{}/{}') AS SELECT * FROM \"{}\"",
                        table_name, final_bucket, final_prefix, staging_table_name
                    );
                    submit_and_wait(&client, &output_location, &workgroup, &catalog, &db_schema, &ctas_sql, &cancel_token, &current_query_id, false, None).await?;
                }
                IngestMode::Append => {
                    // INSERT INTO uses Trino DML syntax; double-quoted identifiers required.
                    // See DESIGN.md §5 for the DDL vs DML quoting split.
                    let insert_sql = format!(
                        "INSERT INTO \"{}\" SELECT * FROM \"{}\"",
                        table_name, staging_table_name
                    );
                    submit_and_wait(&client, &output_location, &workgroup, &catalog, &db_schema, &insert_sql, &cancel_token, &current_query_id, false, None)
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
            submit_and_wait(&client, &output_location, &workgroup, &catalog, &db_schema, &drop_staging_sql, &cancel_token, &current_query_id, false, None).await?;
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
        let output_location = self.state.output_location.as_ref().ok_or_else(|| {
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

        let unload_sql = format!(
            "UNLOAD ({}) TO '{}' WITH (format = 'PARQUET', compression = 'SNAPPY')",
            query, unload_s3_uri
        );

        let client = self.state.client.clone();
        let output_loc = self.state.output_location.clone();
        let result = self.state.rt.handle().block_on(submit_and_wait(
            &client,
            &output_loc,
            &self.state.workgroup,
            &self.state.catalog,
            &self.state.schema,
            &unload_sql,
            &self.cancel_token,
            &self.current_query_id,
            self.state.reuse_results,
            self.state.reuse_results_max_age_minutes,
        ))?;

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

        let partitions: Vec<Vec<u8>> = file_urls
            .iter()
            .map(|url| {
                PartitionDescriptor {
                    location: url.clone(),
                    file_type: FileType::Parquet,
                    query_id: query_id.clone(),
                }
                .to_bytes()
            })
            .collect();

        Ok(PartitionedResult {
            partitions,
            schema,
            rows_affected: -1,
        })
    }

    fn execute_partitions_csv(&self, query: &str) -> Result<PartitionedResult> {
        let client = self.state.client.clone();
        let output_location = self.state.output_location.clone();

        let result = self.state.rt.handle().block_on(submit_and_wait(
            &client,
            &output_location,
            &self.state.workgroup,
            &self.state.catalog,
            &self.state.schema,
            query,
            &self.cancel_token,
            &self.current_query_id,
            self.state.reuse_results,
            self.state.reuse_results_max_age_minutes,
        ))?;

        let csv_location = result.output_location.ok_or_else(|| {
            ErrorHelper::internal(driverbase::location!())
                .context("get query output location")
                .message("no output_location in query result")
                .to_adbc()
        })?;
        let query_id = result.query_id.clone();

        // Probe GetQueryResults once to obtain the schema. Note: AthenaBatchReader::try_new
        // makes an identical probe call when read_partition is later invoked, because the
        // partition descriptor does not embed schema information. Both probes are lightweight
        // (max_results=1, metadata only), so the redundancy is an acceptable trade-off.
        let schema = self.state.rt.handle().block_on(async {
            let resp = client
                .get_query_results()
                .query_execution_id(&query_id)
                .max_results(1)
                .send()
                .await
                .map_err(|e| {
                    ErrorHelper::internal(driverbase::location!())
                        .context("fetch query results for schema")
                        .message(format!("{e:?}"))
                        .to_adbc()
                })?;

            let rs = resp.result_set().ok_or_else(|| {
                ErrorHelper::internal(driverbase::location!())
                    .context("fetch query results for schema")
                    .message("no result set returned")
                    .to_adbc()
            })?;

            let meta = rs.result_set_metadata().ok_or_else(|| {
                ErrorHelper::internal(driverbase::location!())
                    .context("fetch query results for schema")
                    .message("no result set metadata returned")
                    .to_adbc()
            })?;

            Ok::<_, adbc_core::error::Error>(
                column_info_to_schema(meta.column_info()).as_ref().clone(),
            )
        })?;

        let partition = PartitionDescriptor {
            location: csv_location,
            file_type: FileType::Csv,
            query_id,
        }
        .to_bytes();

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
        let query = self
            .query
            .as_ref()
            .ok_or_else(|| {
                ErrorHelper::invalid_state()
                    .message("No SQL query set")
                    .to_adbc()
            })?
            .clone();

        let trimmed_upper = query.trim_start().to_ascii_uppercase();
        let is_select_query = trimmed_upper.starts_with("SELECT")
            || (trimmed_upper.starts_with("WITH") && trimmed_upper.contains("SELECT"));
        let should_unload =
            self.state.execution_mode == ExecutionMode::UnloadParquet && is_select_query;

        self.last_execution_mode = Some(if should_unload {
            ExecutionMode::UnloadParquet
        } else {
            ExecutionMode::GetQueryResults
        });

        if should_unload {
            self.execute_unload(&query)
        } else {
            let client = self.state.client.clone();
            let output_location = self.state.output_location.clone();

            let result = self.state.rt.handle().block_on(submit_and_wait(
                &client,
                &output_location,
                &self.state.workgroup,
                &self.state.catalog,
                &self.state.schema,
                &query,
                &self.cancel_token,
                &self.current_query_id,
                self.state.reuse_results,
                self.state.reuse_results_max_age_minutes,
            ))?;
            let query_id = result.query_id;

            Ok(Box::new(ExecuteResult::Api(AthenaBatchReader::try_new(
                self.state.client.clone(),
                query_id,
                self.state.rt.handle().clone(),
                self.state.read_batch_rows,
                self.cancel_token.clone(),
            )?)))
        }
    }

    fn execute_update(&mut self) -> Result<Option<i64>> {
        self.reset_cancel_state();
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

        let client = self.state.client.clone();
        let output_location = self.state.output_location.clone();

        self.state.rt.handle().block_on(submit_and_wait(
            &client,
            &output_location,
            &self.state.workgroup,
            &self.state.catalog,
            &self.state.schema,
            &query,
            &self.cancel_token,
            &self.current_query_id,
            self.state.reuse_results,
            self.state.reuse_results_max_age_minutes,
        ))?;
        Ok(None)
    }

    fn execute_schema(&mut self) -> Result<Schema> {
        Err(ErrorHelper::not_implemented()
            .message("execute_schema not implemented")
            .to_adbc())
    }

    fn execute_partitions(&mut self) -> Result<PartitionedResult> {
        self.reset_cancel_state();
        let query = self
            .query
            .as_ref()
            .ok_or_else(|| {
                ErrorHelper::invalid_state()
                    .message("No SQL query set")
                    .to_adbc()
            })?
            .clone();

        let trimmed_upper = query.trim_start().to_ascii_uppercase();
        let is_select_query = trimmed_upper.starts_with("SELECT")
            || (trimmed_upper.starts_with("WITH") && trimmed_upper.contains("SELECT"));
        let should_unload =
            self.state.execution_mode == ExecutionMode::UnloadParquet && is_select_query;

        if should_unload {
            self.execute_partitions_unload(&query)
        } else {
            self.execute_partitions_csv(&query)
        }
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
                    Some(ExecutionMode::GetQueryResults) => Ok("getqueryresults".to_string()),
                    Some(ExecutionMode::UnloadParquet) => Ok("unload_parquet".to_string()),
                    None => Err(ErrorHelper::invalid_state()
                        .message("no query has been executed yet")
                        .to_adbc()),
                }
            }
            OptionStatement::Other(k) => self
                .state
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
    use aws_sdk_athena::operation::{
        get_query_execution::GetQueryExecutionOutput,
        start_query_execution::StartQueryExecutionOutput,
        stop_query_execution::StopQueryExecutionOutput,
    };
    use aws_sdk_athena::types::{QueryExecution, QueryExecutionState, QueryExecutionStatus};
    use aws_smithy_mocks::{RuleMode, mock, mock_client};

    #[test]
    fn poll_timeout_falls_back_to_default_for_absent_or_unparseable_values() {
        assert_eq!(poll_timeout_from(None), DEFAULT_POLL_TIMEOUT);
        assert_eq!(
            poll_timeout_from(Some("abc".to_string())),
            DEFAULT_POLL_TIMEOUT
        );
        assert_eq!(
            poll_timeout_from(Some("-1".to_string())),
            DEFAULT_POLL_TIMEOUT
        );
        assert_eq!(
            poll_timeout_from(Some("1.5".to_string())),
            DEFAULT_POLL_TIMEOUT
        );
    }

    #[test]
    fn poll_timeout_honours_a_valid_override_including_zero() {
        assert_eq!(
            poll_timeout_from(Some("900".to_string())),
            Duration::from_secs(900)
        );
        assert_eq!(poll_timeout_from(Some("0".to_string())), Duration::ZERO);
    }

    #[test]
    fn poll_timeout_clamps_an_absurdly_large_override_to_the_ceiling() {
        // Clamping keeps the later `deadline` arithmetic (`Instant + Duration`)
        // from overflowing and panicking.
        assert_eq!(
            poll_timeout_from(Some(u64::MAX.to_string())),
            MAX_POLL_TIMEOUT
        );
    }

    /// Builds a mock Athena client whose query never leaves the non-terminal
    /// `Running` state, so the poll loop only ever terminates via its timeout.
    fn mock_never_terminal_client(query_id: &'static str) -> Client {
        let start_rule =
            mock!(aws_sdk_athena::Client::start_query_execution).then_output(move || {
                StartQueryExecutionOutput::builder()
                    .query_execution_id(query_id)
                    .build()
            });
        let get_rule = mock!(aws_sdk_athena::Client::get_query_execution)
            .match_requests(move |req| req.query_execution_id() == Some(query_id))
            .then_output(|| {
                let status = QueryExecutionStatus::builder()
                    .state(QueryExecutionState::Running)
                    .build();
                GetQueryExecutionOutput::builder()
                    .query_execution(QueryExecution::builder().status(status).build())
                    .build()
            });
        let stop_rule = mock!(aws_sdk_athena::Client::stop_query_execution)
            .match_requests(move |req| req.query_execution_id() == Some(query_id))
            .then_output(|| StopQueryExecutionOutput::builder().build());
        mock_client!(
            aws_sdk_athena,
            RuleMode::MatchAny,
            &[start_rule, get_rule, stop_rule]
        )
    }

    #[tokio::test]
    async fn submit_and_wait_times_out_on_a_never_terminal_query() {
        let client = mock_never_terminal_client("test-query-execution-id");
        let current_query_id = Arc::new(Mutex::new(None));
        // A zero timeout makes the deadline fire on the first non-terminal
        // poll, so the loop terminates deterministically rather than hanging.
        let result = submit_and_wait_bounded(
            &client,
            &None,
            "primary",
            "AwsDataCatalog",
            "default",
            "SELECT 1 AS dummy_value",
            &CancellationToken::new(),
            &current_query_id,
            false,
            None,
            Duration::ZERO,
        )
        .await;
        let error = match result {
            Ok(_) => panic!("submit_and_wait should time out on a never-terminal query"),
            Err(error) => error,
        };
        assert_eq!(error.status, Status::Timeout);
        assert!(
            error.message.contains("did not reach a terminal state"),
            "unexpected timeout message: {}",
            error.message
        );
    }
}
