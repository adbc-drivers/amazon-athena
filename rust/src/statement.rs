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
use crate::engine::{EngineProfile, SqlDialect};
use crate::error::ErrorHelper;
use crate::partition::PartitionDescriptor;
use crate::results::{
    GetQueryResults, ResultFetcher, ResultStorage, is_update_count_statement, select_fetcher,
};
use crate::sql::{null_literals, placeholder_count, render_rows, schema_only_statement};
use crate::state::{AthenaState, ConnectionConfiguration, ExecutionMode};
use adbc_core::error::{Error, Result};
use adbc_core::options::{OptionStatement, OptionValue};
use adbc_core::{Optionable, PartitionedResult, Statement};
use arrow_array::{RecordBatch, RecordBatchIterator, RecordBatchReader};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use aws_sdk_athena::Client;
use aws_smithy_types::body::SdkBody;
use driverbase::error::ErrorHelper as _;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;

pub struct AthenaStatement {
    state: AthenaState,
    query: Option<String>,
    prepared_placeholders: Option<usize>,
    bound: Option<Box<dyn RecordBatchReader + Send>>,
    last_execution_mode: Option<ExecutionMode>,
    cancel_token: CancellationToken,
    current_query_id: Arc<Mutex<Option<String>>>,
}

impl AthenaStatement {
    pub(crate) fn new(state: AthenaState) -> Self {
        Self {
            state,
            query: None,
            prepared_placeholders: None,
            bound: None,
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
    /// S3 URI where Athena wrote the result CSV; populated for all query types.
    output_location: Option<String>,
    substatement_type: Option<String>,
}

impl QueryResult {
    fn storage(&self) -> ResultStorage {
        ResultStorage::from_output_location(self.output_location.as_deref())
    }
}

/// Submit a query to Athena and poll until it completes.
fn cancelled_by_caller(context: &str) -> Error {
    ErrorHelper::cancelled()
        .context(context)
        .message("cancelled")
        .to_adbc()
}

fn cancelled_by_athena() -> Error {
    ErrorHelper::cancelled()
        .context("execute query")
        .message("query cancelled by Athena")
        .to_adbc()
}

async fn submit_and_wait(
    client: &Client,
    connection_configuration: &ConnectionConfiguration,
    query: &str,
    parameters: &[String],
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

    if !parameters.is_empty() {
        start_query = start_query.set_execution_parameters(Some(parameters.to_vec()));
    }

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

    if cancel_token.is_cancelled() {
        return Err(cancelled_by_caller("start query execution"));
    }

    let mut start_query = start_query.customize();
    if let Some(engine) = connection_configuration.engine_version {
        let member = format!(",\"EngineVersion\":\"{}\"}}", engine.version_string());
        start_query = start_query.map_request(move |mut request| {
            let body = request
                .body()
                .bytes()
                .ok_or_else(|| std::io::Error::other("StartQueryExecution body is not buffered"))?;
            let end = body.iter().rposition(|byte| *byte == b'}').ok_or_else(|| {
                std::io::Error::other("StartQueryExecution body is not a JSON object")
            })?;
            let mut patched = body[..end].to_vec();
            patched.extend_from_slice(member.as_bytes());
            request
                .headers_mut()
                .insert("content-length", patched.len().to_string());
            *request.body_mut() = SdkBody::from(patched);
            Ok::<_, std::io::Error>(request)
        });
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
    if cancel_token.is_cancelled() {
        let _ = client
            .stop_query_execution()
            .query_execution_id(&query_id)
            .send()
            .await;
        return Err(cancelled_by_caller("start query execution"));
    }
    span.record("query_id", &query_id);
    tracing::debug!(
        elapsed_ms = submit_start.elapsed().as_millis(),
        parameters = parameters.len(),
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
                if let Some(engine) = connection_configuration.engine_version
                    && let Some(effective_engine_version) = execution
                        .engine_version()
                        .and_then(|ev| ev.effective_engine_version())
                    && EngineProfile::from_version_string(effective_engine_version)
                        .is_some_and(|ran_on| !std::ptr::eq(ran_on, engine))
                {
                    return Err(ErrorHelper::invalid_state()
                        .context("execute query")
                        .message(format!(
                            "query {query_id:?} ran on {effective_engine_version:?} instead of athena.engine_version {:?}",
                            engine.version_string()
                        ))
                        .to_adbc());
                }
                let output_location = execution
                    .result_configuration()
                    .and_then(|rc| rc.output_location())
                    .map(str::to_string);
                return Ok(QueryResult {
                    query_id,
                    output_location,
                    substatement_type: execution.substatement_type().map(str::to_string),
                });
            }
            aws_sdk_athena::types::QueryExecutionState::Failed => {
                return Err(ErrorHelper::from_query_execution_status(status)
                    .context("execute query")
                    .location(driverbase::location!())
                    .to_adbc());
            }
            aws_sdk_athena::types::QueryExecutionState::Cancelled => {
                return Err(cancelled_by_athena());
            }
            _ => {
                tokio::select! {
                    biased;
                    _ = cancel_token.cancelled() => {
                        return Err(cancelled_by_caller("execute query"));
                    }
                    _ = tokio::time::sleep(backoff.next_delay()) => {}
                }
            }
        }
    }
}

struct QueryRunner {
    state: AthenaState,
    cancel_token: CancellationToken,
    current_query_id: Arc<Mutex<Option<String>>>,
}

impl QueryRunner {
    fn run(
        &self,
        query: &str,
        parameters: &[String],
        reuse_results: bool,
    ) -> Result<(QueryResult, &'static dyn ResultFetcher)> {
        let result = self.state.rt.handle().block_on(submit_and_wait(
            &self.state.client,
            &self.state.connection_configuration,
            query,
            parameters,
            &self.cancel_token,
            &self.current_query_id,
            reuse_results,
        ))?;
        let fetcher = select_fetcher(&self.state, result.storage());
        Ok((result, fetcher))
    }

    fn fetch(
        &self,
        query: &str,
        parameters: &[String],
        reuse_results: bool,
    ) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        let (result, fetcher) = self.run(query, parameters, reuse_results)?;
        fetcher.fetch(
            &self.state,
            &result.query_id,
            result.storage(),
            self.cancel_token.clone(),
        )
    }
}

struct BoundRows {
    reader: Box<dyn RecordBatchReader + Send>,
    sql_dialect: &'static dyn SqlDialect,
    pending: VecDeque<Vec<String>>,
}

impl Iterator for BoundRows {
    type Item = Result<Vec<String>>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(row) = self.pending.pop_front() {
                return Some(Ok(row));
            }
            let batch = match self.reader.next()? {
                Ok(batch) => batch,
                Err(e) => {
                    return Some(Err(ErrorHelper::io()
                        .context("read the bound parameters")
                        .message(e.to_string())
                        .to_adbc()));
                }
            };
            match render_rows(self.sql_dialect, &batch) {
                Ok(rows) => self.pending = rows.into(),
                Err(e) => return Some(Err(e)),
            }
        }
    }
}

struct ChainedResults {
    runner: QueryRunner,
    query: String,
    reuse_results: bool,
    rows: BoundRows,
    current: Box<dyn RecordBatchReader + Send>,
    schema: SchemaRef,
    row_index: usize,
    finished: bool,
}

impl ChainedResults {
    fn open_next(&mut self) -> Result<bool> {
        let Some(parameters) = self.rows.next().transpose()? else {
            return Ok(false);
        };
        self.row_index += 1;
        let next = self
            .runner
            .fetch(&self.query, &parameters, self.reuse_results)?;
        let same_types = next
            .schema()
            .fields()
            .iter()
            .map(|field| field.data_type())
            .eq(self.schema.fields().iter().map(|field| field.data_type()));
        if !same_types {
            return Err(self.schema_mismatch("different column types"));
        }
        self.current = next;
        Ok(true)
    }

    fn schema_mismatch(&self, difference: &str) -> Error {
        ErrorHelper::invalid_state()
            .context("read the results of the bound parameter rows")
            .message(format!(
                "the result of parameter row {} has {difference} from the first row",
                self.row_index + 1
            ))
            .to_adbc()
    }
}

impl Iterator for ChainedResults {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        loop {
            if let Some(batch) = self.current.next() {
                let stamped = batch.and_then(|batch| {
                    RecordBatch::try_new(Arc::clone(&self.schema), batch.columns().to_vec())
                        .map_err(|e| {
                            ArrowError::ExternalError(Box::new(
                                ErrorHelper::internal(driverbase::location!())
                                    .context("read the results of the bound parameter rows")
                                    .message(e.to_string())
                                    .to_adbc(),
                            ))
                        })
                });
                self.finished = stamped.is_err();
                return Some(stamped);
            }
            match self.open_next() {
                Ok(true) => {}
                Ok(false) => {
                    self.finished = true;
                    return None;
                }
                Err(e) => {
                    self.finished = true;
                    return Some(Err(ArrowError::ExternalError(Box::new(e))));
                }
            }
        }
    }
}

impl RecordBatchReader for ChainedResults {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

fn column_count_mismatch(placeholders: usize, columns: usize) -> Error {
    ErrorHelper::invalid_argument()
        .context("execute the bound parameters")
        .message(format!(
            "statement has {placeholders} placeholders but {columns} columns are bound"
        ))
        .to_adbc()
}

fn no_bound_rows() -> Error {
    ErrorHelper::invalid_argument()
        .context("execute the bound parameters")
        .message("the bound parameters hold no rows")
        .to_adbc()
}

impl AthenaStatement {
    fn require_query(&self) -> Result<String> {
        self.query.clone().ok_or_else(|| {
            ErrorHelper::invalid_state()
                .message("No SQL query set")
                .to_adbc()
        })
    }

    fn runner(&self) -> QueryRunner {
        QueryRunner {
            state: self.state.clone(),
            cancel_token: self.cancel_token.clone(),
            current_query_id: Arc::clone(&self.current_query_id),
        }
    }

    fn run_query_and_select_fetcher(
        &mut self,
        query: &str,
        parameters: &[String],
        reuse_results: bool,
    ) -> Result<(QueryResult, &'static dyn ResultFetcher)> {
        self.last_execution_mode = None;
        let (result, fetcher) = self.runner().run(query, parameters, reuse_results)?;
        self.last_execution_mode = Some(fetcher.execution_mode());
        Ok((result, fetcher))
    }

    fn fetch_query(
        &mut self,
        query: &str,
        parameters: &[String],
        reuse_results: bool,
    ) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        let (result, fetcher) =
            self.run_query_and_select_fetcher(query, parameters, reuse_results)?;
        fetcher.fetch(
            &self.state,
            &result.query_id,
            result.storage(),
            self.cancel_token.clone(),
        )
    }

    fn placeholder_count(&self, query: &str) -> Result<usize> {
        match self.prepared_placeholders {
            Some(count) => Ok(count),
            None => placeholder_count(query, self.state.engine.sql_dialect().lexing_rules()),
        }
    }

    fn take_bound_rows(&mut self, query: &str) -> Result<Option<BoundRows>> {
        let Some(reader) = self.bound.as_ref() else {
            let placeholders = self.placeholder_count(query).unwrap_or(0);
            if placeholders > 0 {
                return Err(ErrorHelper::invalid_state()
                    .context("execute the statement")
                    .message(format!("{placeholders} parameters are not bound"))
                    .to_adbc());
            }
            return Ok(None);
        };
        let placeholders = self.placeholder_count(query)?;
        if placeholders == 0 {
            return Err(ErrorHelper::invalid_argument()
                .context("execute the bound parameters")
                .message("the statement has no placeholders but parameters are bound")
                .to_adbc());
        }
        let columns = reader.schema().fields().len();
        if columns != placeholders {
            return Err(column_count_mismatch(placeholders, columns));
        }
        Ok(self.bound.take().map(|reader| BoundRows {
            reader,
            sql_dialect: self.state.engine.sql_dialect(),
            pending: VecDeque::new(),
        }))
    }

    fn execute_partitions_csv(&self, query: &str) -> Result<PartitionedResult> {
        let (result, _) = self.runner().run(
            query,
            &[],
            self.state.connection_configuration.reuse_results,
        )?;
        let csv_location = result.output_location.ok_or_else(|| {
            ErrorHelper::not_supported()
                .context("partition query results")
                .message("partitioned reads are currently not supported when using managed query results")
                .to_adbc()
        })?;
        let schema = GetQueryResults
            .schema(
                &self.state,
                &result.query_id,
                ResultStorage::CustomerBucket,
                self.cancel_token.clone(),
            )?
            .as_ref()
            .clone();
        let query_id = result.query_id;

        let partition = PartitionDescriptor {
            location: csv_location,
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
    fn bind(&mut self, batch: RecordBatch) -> Result<()> {
        let schema = batch.schema();
        self.bound = Some(Box::new(RecordBatchIterator::new([Ok(batch)], schema)));
        Ok(())
    }

    fn bind_stream(&mut self, reader: Box<dyn RecordBatchReader + Send>) -> Result<()> {
        self.bound = Some(reader);
        Ok(())
    }

    fn execute(&mut self) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        self.reset_cancel_state();
        let query = self.require_query()?;
        let reuse_results = self.state.connection_configuration.reuse_results;
        let Some(mut rows) = self.take_bound_rows(&query)? else {
            return self.fetch_query(&query, &[], reuse_results);
        };
        let first = rows.next().ok_or_else(no_bound_rows)??;
        let current = self.fetch_query(&query, &first, reuse_results)?;
        Ok(Box::new(ChainedResults {
            runner: self.runner(),
            query,
            reuse_results,
            rows,
            schema: current.schema(),
            current,
            row_index: 0,
            finished: false,
        }))
    }

    fn execute_update(&mut self) -> Result<Option<i64>> {
        self.reset_cancel_state();
        let query = self.require_query()?;
        let reuse_results = self.state.connection_configuration.reuse_results;
        let Some(rows) = self.take_bound_rows(&query)? else {
            let (result, fetcher) =
                self.run_query_and_select_fetcher(&query, &[], reuse_results)?;
            if !is_update_count_statement(result.substatement_type.as_deref()) {
                return Ok(None);
            }
            return fetcher.update_count(&self.state, &result.query_id, self.cancel_token.clone());
        };
        let mut total: Option<i64> = Some(0);
        let mut executed = 0;
        for parameters in rows {
            let (result, fetcher) =
                self.run_query_and_select_fetcher(&query, &parameters?, reuse_results)?;
            executed += 1;
            let count = if is_update_count_statement(result.substatement_type.as_deref()) {
                fetcher.update_count(&self.state, &result.query_id, self.cancel_token.clone())?
            } else {
                None
            };
            total = total
                .zip(count)
                .and_then(|(total, count)| total.checked_add(count));
        }
        if executed == 0 {
            return Err(no_bound_rows());
        }
        tracing::debug!(rows = executed, "executed the bound parameter rows");
        Ok(total)
    }

    fn execute_schema(&mut self) -> Result<Schema> {
        self.reset_cancel_state();
        let query = self.require_query()?;
        match schema_only_statement(self.state.engine.sql_dialect(), &query)? {
            Some(schema_only) => {
                let placeholders = self.placeholder_count(&query).unwrap_or(0);
                let parameters = match &self.bound {
                    Some(reader) => {
                        let columns = reader.schema().fields().len();
                        if columns != placeholders {
                            return Err(column_count_mismatch(placeholders, columns));
                        }
                        null_literals(self.state.engine.sql_dialect(), &reader.schema())
                    }
                    None => vec!["NULL".to_string(); placeholders],
                };
                let (result, fetcher) =
                    self.run_query_and_select_fetcher(&schema_only, &parameters, false)?;
                let schema = fetcher.schema(
                    &self.state,
                    &result.query_id,
                    result.storage(),
                    self.cancel_token.clone(),
                )?;
                Ok(schema.as_ref().clone())
            }
            None => Ok(Schema::empty()),
        }
    }

    fn execute_partitions(&mut self) -> Result<PartitionedResult> {
        self.reset_cancel_state();
        let query = self.require_query()?;

        if self.bound.is_some() {
            return Err(ErrorHelper::not_supported()
                .context("partition query results")
                .message("partitioned reads are not supported with bound parameters")
                .to_adbc());
        }
        if self.state.connection_configuration.execution_mode == ExecutionMode::GetQueryResultStream
        {
            return Err(ErrorHelper::not_supported()
                .context("partition query results")
                .message(
                    "partitioned reads are currently not supported when using GetQueryResultStream",
                )
                .to_adbc());
        }
        self.execute_partitions_csv(&query)
    }

    fn get_parameter_schema(&self) -> Result<Schema> {
        let placeholders = self.prepared_placeholders.ok_or_else(|| {
            ErrorHelper::invalid_state()
                .context("get the parameter schema")
                .message("the statement is not prepared")
                .to_adbc()
        })?;
        Ok(Schema::new(
            (0..placeholders)
                .map(|_| Field::new("", DataType::Null, true))
                .collect::<Vec<_>>(),
        ))
    }

    fn prepare(&mut self) -> Result<()> {
        let query = self.require_query()?;
        let placeholders =
            placeholder_count(&query, self.state.engine.sql_dialect().lexing_rules()).map_err(
                |e| {
                    ErrorHelper::not_supported()
                        .context("prepare the statement")
                        .message(e.message)
                        .to_adbc()
                },
            )?;
        self.prepared_placeholders = Some(placeholders);
        Ok(())
    }

    fn set_sql_query(&mut self, query: impl AsRef<str>) -> Result<()> {
        self.query = Some(query.as_ref().to_string());
        self.prepared_placeholders = None;
        self.bound = None;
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

        Err(ErrorHelper::set_unknown_option(&key).to_adbc())
    }

    fn get_option_string(&self, key: Self::Option) -> Result<String> {
        match &key {
            OptionStatement::Other(k) if k.as_str() == "athena.statement.last_result_fetcher" => {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::EngineProfile;
    use crate::results::stream::ResultStreamClient;
    use crate::state::shared_examples::{
        accepts_the_stream_execution_mode_on_athena_duckdb,
        rejects_the_stream_execution_mode_on_engine_v3,
    };
    use adbc_core::error::{Error, Result, Status};
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{
        ArrayRef, Int32Array, Int64Array, RecordBatch, RecordBatchIterator, RecordBatchOptions,
        StringArray, new_null_array,
    };
    use arrow_ipc::writer::StreamWriter;
    use arrow_schema::Schema;
    use arrow_schema::{DataType, Field};
    use aws_credential_types::Credentials;
    use aws_credential_types::provider::SharedCredentialsProvider;
    use aws_credential_types::provider::{ProvideCredentials, future};
    use aws_sdk_athena::config::IdentityCache;
    use aws_sdk_athena::operation::get_query_execution::GetQueryExecutionOutput;
    use aws_sdk_athena::operation::get_query_results::{
        GetQueryResultsError, GetQueryResultsOutput,
    };
    use aws_sdk_athena::operation::start_query_execution::{
        StartQueryExecutionError, StartQueryExecutionOutput,
    };
    use aws_sdk_athena::operation::stop_query_execution::StopQueryExecutionOutput;
    use aws_sdk_athena::types::error::{InternalServerException, InvalidRequestException};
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
        let schema = Schema::new(vec![athena_field("c_int", DataType::Int32, "INTEGER")]);
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![Arc::new(Int32Array::from(vec![Some(3), None]))],
        )
        .unwrap_or_else(|e| panic!("could not build the test batch: {e}"));
        stream_body(&schema, &[batch])
    }

    fn count_response(batches: &[Vec<Option<i64>>]) -> Response {
        let schema = Schema::new(vec![
            Field::new("Count", DataType::Int64, true).with_metadata(HashMap::from([(
                "ATHENA:type".to_string(),
                "BIGINT".to_string(),
            )])),
        ]);
        let batches = batches
            .iter()
            .map(|counts| {
                RecordBatch::try_new(
                    Arc::new(schema.clone()),
                    vec![Arc::new(Int64Array::from(counts.clone()))],
                )
                .unwrap_or_else(|e| panic!("could not build the test batch: {e}"))
            })
            .collect::<Vec<_>>();
        arrow_response(stream_body(&schema, &batches))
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
        Field::new(name, data_type, true).with_metadata(HashMap::from([
            ("ATHENA:type".to_string(), athena_type.to_string()),
            ("ATHENA:type_details".to_string(), athena_type.to_string()),
        ]))
    }

    fn engine_v3() -> &'static EngineProfile {
        EngineProfile::from_version_string("Athena engine version 3")
            .expect("a known engine version is not recognized")
    }

    fn athena_duckdb() -> &'static EngineProfile {
        EngineProfile::from_version_string("DuckDB")
            .expect("a known engine version is not recognized")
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
            glue_client: mock_client!(aws_sdk_glue, RuleMode::Sequential, &[]),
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
        query_succeeds_with(None, None)
    }

    fn query_succeeds_with(
        output_location: Option<&str>,
        substatement_type: Option<&str>,
    ) -> [Rule; 2] {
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
            .set_substatement_type(substatement_type.map(str::to_string))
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

    fn update_count_result(update_count: Option<i64>) -> Rule {
        mock!(Client::get_query_results)
            .match_requests(|request| request.max_results() == Some(1))
            .sequence()
            .output(move || {
                GetQueryResultsOutput::builder()
                    .set_update_count(update_count)
                    .build()
            })
            .repeatedly()
            .build()
    }

    fn text_result_set(name: &str, athena_type: &str, value: &str) -> ResultSet {
        let metadata = ResultSetMetadata::builder()
            .column_info(column_info(name, athena_type))
            .build();
        ResultSet::builder()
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
            .build()
    }

    fn text_results_in_order(result_sets: &[ResultSet]) -> Rule {
        let mut results = mock!(Client::get_query_results).sequence();
        for result_set in result_sets {
            let result_set = result_set.clone();
            results = results.output(move || {
                GetQueryResultsOutput::builder()
                    .result_set(result_set.clone())
                    .build()
            });
        }
        results.build()
    }

    fn text_result(name: &str, athena_type: &str, value: &str) -> Rule {
        let result_set = text_result_set(name, athena_type, value);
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

    fn driver_error(e: ArrowError) -> Error {
        match e {
            ArrowError::ExternalError(source) => match source.downcast::<Error>() {
                Ok(driver) => *driver,
                Err(source) => ErrorHelper::internal(driverbase::location!())
                    .message(source.to_string())
                    .to_adbc(),
            },
            other => ErrorHelper::internal(driverbase::location!())
                .message(other.to_string())
                .to_adbc(),
        }
    }

    fn row_count(statement: &mut AthenaStatement) -> Result<usize> {
        let reader = statement.execute()?;
        reader
            .map(|b| b.map(|b| b.num_rows()))
            .sum::<std::result::Result<usize, ArrowError>>()
            .map_err(driver_error)
    }

    fn last_execution_mode(statement: &AthenaStatement) -> Result<String> {
        statement.get_option_string(OptionStatement::Other(
            "athena.statement.last_result_fetcher".to_string(),
        ))
    }

    fn set_stream_execution_mode(statement: &mut AthenaStatement) -> Result<()> {
        statement.set_option(
            OptionStatement::Other("athena.statement.result_fetcher".to_string()),
            OptionValue::String("GetQueryResultStream".to_string()),
        )
    }

    type RecordedRequests = Arc<Mutex<Vec<(String, Vec<String>)>>>;

    fn recorded_start_query_execution(requests: &RecordedRequests) -> Rule {
        let requests = Arc::clone(requests);
        mock!(Client::start_query_execution)
            .match_requests(move |request| {
                if let Ok(mut recorded) = requests.lock() {
                    recorded.push((
                        request.query_string().unwrap_or_default().to_string(),
                        request.execution_parameters().to_vec(),
                    ));
                }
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

    fn recorded(requests: &RecordedRequests) -> Vec<(String, Vec<String>)> {
        requests
            .lock()
            .map(|recorded| recorded.clone())
            .unwrap_or_else(|e| panic!("recorded requests poisoned: {e}"))
    }

    fn int32_column(values: Vec<Option<i32>>) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("0", DataType::Int32, true)])),
            vec![Arc::new(Int32Array::from(values))],
        )
        .unwrap_or_else(|e| panic!("could not build the parameter batch: {e}"))
    }

    fn parameter_stream(batches: Vec<RecordBatch>) -> Box<dyn RecordBatchReader + Send> {
        let schema = int32_column(vec![]).schema();
        Box::new(RecordBatchIterator::new(
            batches.into_iter().map(Ok),
            schema,
        ))
    }

    fn two_int_columns() -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("0", DataType::Int32, true),
                Field::new("1", DataType::Int32, true),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int32Array::from(vec![2])),
            ],
        )
        .unwrap_or_else(|e| panic!("could not build the parameter batch: {e}"))
    }

    fn strings(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| value.to_string()).collect()
    }

    mod execute {
        use super::*;

        #[rstest]
        #[case::insert(Some("INSERT"), "INSERT INTO t VALUES (1), (2)")]
        #[case::select(Some("SELECT"), "SELECT count(*) AS Count FROM t")]
        fn test_keeps_the_count_row_of_the_result(
            #[case] substatement_type: Option<&str>,
            #[case] sql: &str,
        ) -> Result<()> {
            let [start, poll] = query_succeeds_with(None, substatement_type);
            let requests = offline_stream_stub(vec![count_response(&[vec![Some(5)]])]);
            let mut statement = statement(athena_duckdb(), &[&start, &poll], &requests);
            statement.set_sql_query(sql)?;

            let counts = statement
                .execute()?
                .map(|batch| {
                    batch.map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
                })
                .collect::<std::result::Result<Vec<_>, arrow_schema::ArrowError>>()
                .map_err(|e| {
                    ErrorHelper::internal(driverbase::location!())
                        .message(e.to_string())
                        .to_adbc()
                })?;

            assert_that!(counts, elements_are![elements_are![eq(&5)]]);
            Ok(())
        }

        #[rstest]
        #[case::athena_duckdb_managed_results(athena_duckdb(), None, 2, "GetQueryResultStream", 1)]
        #[case::athena_duckdb_customer_bucket(
            athena_duckdb(),
            Some("s3://bucket/results/query-1.csv"),
            1,
            "GetQueryResults",
            0
        )]
        #[case::engine_v3(engine_v3(), None, 1, "GetQueryResults", 0)]
        fn test_reads_results_through_the_fetcher_auto_selects(
            #[case] engine: &'static EngineProfile,
            #[case] output_location: Option<&str>,
            #[case] rows: usize,
            #[case] mode: &str,
            #[case] stream_requests: usize,
            text_results_one_row: Rule,
        ) -> Result<()> {
            let [start, poll] = query_succeeds_with(output_location, None);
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
        fn test_does_not_remember_a_refusal_between_executions(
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
            set_stream_execution_mode(&mut statement)?;

            let first = statement.execute().map(|_| ());
            let second = statement.execute().map(|_| ());

            assert_that!(first, err(field!(&Error.status, eq(Status::Unauthorized))));
            assert_that!(second, err(field!(&Error.status, eq(Status::Unauthorized))));
            assert_that!(request_count(&requests), eq(2));
            assert_that!(text_results_one_row.num_calls(), eq(0));
            Ok(())
        }

        #[rstest]
        fn test_asks_the_stream_for_a_customer_bucket_result_in_stream_mode(
            text_results_one_row: Rule,
        ) -> Result<()> {
            let [start, poll] = query_succeeds_with(Some("s3://bucket/results/query-1.csv"), None);
            let requests = stream_refuses(400, "InvalidRequestException", MANAGED_RESULTS_REFUSAL);
            let mut statement = statement(
                athena_duckdb(),
                &[&start, &poll, &text_results_one_row],
                &requests,
            );
            set_stream_execution_mode(&mut statement)?;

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
            row_count(&mut statement)?;

            assert_that!(request_count(&requests), eq(2));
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
        }
    }

    mod set_option {
        use super::*;

        #[rstest]
        fn test_rejects_the_stream_execution_mode_on_engine_v3() {
            let mut statement = offline_statement(&[]);

            rejects_the_stream_execution_mode_on_engine_v3(
                &mut statement,
                OptionStatement::Other("athena.statement.result_fetcher".to_string()),
            );
        }

        #[rstest]
        fn test_accepts_the_stream_execution_mode_on_athena_duckdb() {
            let mut statement = AthenaStatement::new(offline_state(
                RuleMode::Sequential,
                &[],
                athena_duckdb(),
                &offline_stream_stub(vec![]),
                &Arc::default(),
            ));

            accepts_the_stream_execution_mode_on_athena_duckdb(
                &mut statement,
                OptionStatement::Other("athena.statement.result_fetcher".to_string()),
            );
        }
    }

    mod execute_update {
        use super::*;

        #[rstest]
        fn test_sends_a_prepare_statement_without_binding_its_placeholders(
            text_results_one_row: Rule,
        ) -> Result<()> {
            let requests = RecordedRequests::default();
            let [_, poll] = query_succeeds_with(None, Some("PREPARE"));
            let start = recorded_start_query_execution(&requests);
            let page = update_count_result(None);
            let mut statement = statement(
                engine_v3(),
                &[&start, &poll, &page, &text_results_one_row],
                &offline_stream_stub(vec![]),
            );
            statement.set_sql_query("PREPARE p FROM SELECT * FROM t WHERE x = ?")?;

            let affected = statement.execute_update();

            assert_that!(affected, ok(eq(&None)));
            assert_that!(
                recorded(&requests),
                elements_are![eq(&(
                    "PREPARE p FROM SELECT * FROM t WHERE x = ?".to_string(),
                    strings(&[])
                ))]
            );
            Ok(())
        }

        #[rstest]
        #[case::one_row(vec![vec![Some(2)]], Some(2))]
        #[case::after_an_empty_batch(vec![vec![], vec![Some(3)]], Some(3))]
        #[case::no_rows(vec![], None)]
        #[case::null_value(vec![vec![None]], None)]
        fn test_reports_the_count_the_stream_returns_on_athena_duckdb(
            #[case] batches: Vec<Vec<Option<i64>>>,
            #[case] expected: Option<i64>,
        ) -> Result<()> {
            let [start, poll] = query_succeeds_with(None, Some("INSERT"));
            let requests = offline_stream_stub(vec![count_response(&batches)]);
            let mut statement = statement(athena_duckdb(), &[&start, &poll], &requests);
            statement.set_sql_query("INSERT INTO t VALUES (1), (2)")?;

            let affected = statement.execute_update();

            assert_that!(affected, ok(eq(&expected)));
            assert_that!(request_count(&requests), eq(1));
            assert_that!(
                last_execution_mode(&statement),
                ok(eq("GetQueryResultStream"))
            );
            Ok(())
        }

        #[rstest]
        #[case::create_table_as_select("CREATE_TABLE_AS_SELECT")]
        #[case::insert("INSERT")]
        #[case::delete("DELETE")]
        #[case::update("UPDATE")]
        #[case::merge("MERGE")]
        #[case::create_materialized_view("CREATE_MATERIALIZED_VIEW")]
        #[case::refresh_materialized_view("REFRESH_MATERIALIZED_VIEW")]
        #[case::drop_materialized_view("DROP_MATERIALIZED_VIEW")]
        #[case::prepare("PREPARE")]
        #[case::deallocate("DEALLOCATE")]
        #[case::unload("UNLOAD")]
        #[case::optimize_compact("OPTIMIZE_COMPACT")]
        #[case::optimize_rewrite("OPTIMIZE_REWRITE")]
        #[case::vacuum_table("VACUUM_TABLE")]
        #[case::alter_table_rename("ALTER_TABLE_RENAME")]
        #[case::copy_to("COPY_TO")]
        #[case::copy_from("COPY_FROM")]
        #[case::load_data("LOAD_DATA")]
        #[case::insert_overwrite_directory("INSERT_OVERWRITE_DIRECTORY")]
        #[case::delta_vacuum("DELTA_VACUUM")]
        #[case::delta_optimize("DELTA_OPTIMIZE")]
        #[case::delta_reorg("DELTA_REORG")]
        #[case::hudi_compaction_table("HUDI_COMPACTION_TABLE")]
        #[case::hudi_compaction_path("HUDI_COMPACTION_PATH")]
        fn test_reports_the_count_of_each_update_count_statement_type(
            #[case] substatement_type: &str,
        ) -> Result<()> {
            let [start, poll] = query_succeeds_with(None, Some(substatement_type));
            let requests = offline_stream_stub(vec![count_response(&[vec![Some(2)]])]);
            let mut statement = statement(athena_duckdb(), &[&start, &poll], &requests);
            statement.set_sql_query("INSERT INTO t VALUES (1), (2)")?;

            assert_that!(statement.execute_update(), ok(eq(&Some(2))));
            Ok(())
        }

        #[rstest]
        #[case::select(Some("SELECT"))]
        #[case::summarize(Some("SUMMARIZE"))]
        #[case::no_substatement_type(None)]
        fn test_reports_no_row_count_for_a_statement_that_returns_a_result_set(
            #[case] substatement_type: Option<&str>,
        ) -> Result<()> {
            let [start, poll] = query_succeeds_with(None, substatement_type);
            let requests = offline_stream_stub(vec![count_response(&[vec![Some(5)]])]);
            let mut statement = statement(athena_duckdb(), &[&start, &poll], &requests);
            statement.set_sql_query("SELECT count(*) AS Count FROM t")?;

            let affected = statement.execute_update();

            assert_that!(affected, ok(eq(&None)));
            assert_that!(request_count(&requests), eq(0));
            Ok(())
        }

        #[rstest]
        fn test_rejects_a_count_result_with_more_than_one_row() -> Result<()> {
            let [start, poll] = query_succeeds_with(None, Some("INSERT"));
            let requests = offline_stream_stub(vec![count_response(&[vec![Some(1), Some(2)]])]);
            let mut statement = statement(athena_duckdb(), &[&start, &poll], &requests);
            statement.set_sql_query("INSERT INTO t VALUES (1), (2)")?;

            let affected = statement.execute_update();

            assert_that!(
                affected,
                err(all![
                    field!(&Error.status, eq(Status::InvalidData)),
                    displays_as(contains_substring("more than one row"))
                ])
            );
            Ok(())
        }

        #[rstest]
        fn test_reports_no_row_count_when_the_count_column_is_not_a_bigint() -> Result<()> {
            let [start, poll] = query_succeeds_with(None, Some("INSERT"));
            let schema = Schema::new(vec![
                Field::new("Count", DataType::Utf8, true).with_metadata(HashMap::from([(
                    "ATHENA:type".to_string(),
                    "VARCHAR".to_string(),
                )])),
            ]);
            let batch = RecordBatch::try_new(
                Arc::new(schema.clone()),
                vec![Arc::new(StringArray::from(vec![Some("2")]))],
            )
            .unwrap_or_else(|e| panic!("could not build the test batch: {e}"));
            let requests =
                offline_stream_stub(vec![arrow_response(stream_body(&schema, &[batch]))]);
            let mut statement = statement(athena_duckdb(), &[&start, &poll], &requests);
            statement.set_sql_query("INSERT INTO t VALUES (1), (2)")?;

            assert_that!(statement.execute_update(), ok(eq(&None)));
            Ok(())
        }

        #[rstest]
        #[case::success_column(stream_body(
            &Schema::new(vec![
                Field::new("Success", DataType::Boolean, true).with_metadata(HashMap::from([(
                    "ATHENA:type".to_string(),
                    "BOOLEAN".to_string(),
                )])),
            ]),
            &[]
        ))]
        #[case::result_set(two_row_body())]
        fn test_reports_no_row_count_when_the_stream_has_no_count_column(
            #[case] body: Bytes,
        ) -> Result<()> {
            let [start, poll] = query_succeeds_with(None, Some("INSERT"));
            let requests = offline_stream_stub(vec![arrow_response(body)]);
            let mut statement = statement(athena_duckdb(), &[&start, &poll], &requests);
            statement.set_sql_query("INSERT INTO t VALUES (1), (2)")?;

            let affected = statement.execute_update();

            assert_that!(affected, ok(eq(&None)));
            assert_that!(request_count(&requests), eq(1));
            Ok(())
        }

        #[rstest]
        #[case::athena_duckdb_customer_bucket(
            athena_duckdb(),
            Some("s3://bucket/results/query-1.csv"),
            Some(2)
        )]
        #[case::athena_duckdb_zero_rows(
            athena_duckdb(),
            Some("s3://bucket/results/query-1.csv"),
            Some(0)
        )]
        #[case::engine_v3(engine_v3(), None, Some(2))]
        #[case::engine_v3_without_a_count(engine_v3(), None, None)]
        fn test_reports_the_update_count_getqueryresults_returns(
            #[case] engine: &'static EngineProfile,
            #[case] output_location: Option<&str>,
            #[case] update_count: Option<i64>,
        ) -> Result<()> {
            let [start, poll] = query_succeeds_with(output_location, Some("INSERT"));
            let page = update_count_result(update_count);
            let stream = offline_stream_stub(vec![]);
            let mut statement = statement(engine, &[&start, &poll, &page], &stream);
            statement.set_sql_query("INSERT INTO t VALUES (1), (2)")?;

            let affected = statement.execute_update();

            assert_that!(affected, ok(eq(&update_count)));
            assert_that!(page.num_calls(), eq(1));
            assert_that!(request_count(&stream), eq(0));
            assert_that!(last_execution_mode(&statement), ok(eq("GetQueryResults")));
            Ok(())
        }

        #[rstest]
        fn test_reports_no_row_count_when_the_service_keeps_no_result() -> Result<()> {
            let [start, poll] =
                query_succeeds_with(Some("s3://bucket/results/query-1"), Some("COPY_TO"));
            let refusal = mock!(Client::get_query_results).then_error(|| {
                GetQueryResultsError::InvalidRequestException(
                    InvalidRequestException::builder()
                        .athena_error_code("RESULT_NOT_FOUND")
                        .message("Could not find results")
                        .meta(
                            ErrorMetadata::builder()
                                .code("InvalidRequestException")
                                .message("Could not find results")
                                .build(),
                        )
                        .build(),
                )
            });
            let mut statement = statement(
                athena_duckdb(),
                &[&start, &poll, &refusal],
                &offline_stream_stub(vec![]),
            );
            statement.set_sql_query("COPY (SELECT n FROM t) TO 's3://bucket/out.parquet'")?;

            let affected = statement.execute_update();

            assert_that!(affected, ok(eq(&None)));
            assert_that!(refusal.num_calls(), eq(1));
            Ok(())
        }

        #[rstest]
        #[case::another_code("INVALID_QUERY_ID", "Unknown query")]
        #[case::a_result_whose_key_is_gone("RESULT_NOT_FOUND", "The specified key does not exist.")]
        fn test_fails_when_getqueryresults_refuses_for_another_reason(
            #[case] code: &'static str,
            #[case] message: &'static str,
        ) -> Result<()> {
            let [start, poll] =
                query_succeeds_with(Some("s3://bucket/results/query-1"), Some("INSERT"));
            let refusal = mock!(Client::get_query_results).then_error(move || {
                GetQueryResultsError::InvalidRequestException(
                    InvalidRequestException::builder()
                        .athena_error_code(code)
                        .message(message)
                        .meta(
                            ErrorMetadata::builder()
                                .code("InvalidRequestException")
                                .message(message)
                                .build(),
                        )
                        .build(),
                )
            });
            let mut statement = statement(
                athena_duckdb(),
                &[&start, &poll, &refusal],
                &offline_stream_stub(vec![]),
            );
            statement.set_sql_query("INSERT INTO t VALUES (1), (2)")?;

            let affected = statement.execute_update();

            assert_that!(
                affected,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    displays_as(contains_substring("could not fetch query results"))
                ])
            );
            Ok(())
        }

        #[rstest]
        fn test_reports_no_row_count_for_a_result_set_read_through_getqueryresults() -> Result<()> {
            let [start, poll] =
                query_succeeds_with(Some("s3://bucket/results/query-1.csv"), Some("SELECT"));
            let text = text_result("Count", "BIGINT", "2");
            let mut statement = statement(
                athena_duckdb(),
                &[&start, &poll, &text],
                &offline_stream_stub(vec![]),
            );
            statement.set_sql_query("SELECT count(*) AS Count FROM t")?;

            let affected = statement.execute_update();

            assert_that!(affected, ok(eq(&None)));
            assert_that!(text.num_calls(), eq(0));
            Ok(())
        }
    }

    mod execute_partitions {
        use super::*;

        #[rstest]
        fn test_fails_as_not_supported_in_stream_execution_mode(
            query_succeeds: [Rule; 2],
        ) -> Result<()> {
            let [start, poll] = query_succeeds;
            let mut statement = statement(
                athena_duckdb(),
                &[&start, &poll],
                &offline_stream_stub(vec![]),
            );
            set_stream_execution_mode(&mut statement)?;

            let result = statement.execute_partitions().map(|_| ());

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::NotImplemented)),
                    displays_as(contains_substring(
                        "not supported when using GetQueryResultStream"
                    ))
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
                    displays_as(contains_substring(
                        "not supported when using managed query results"
                    ))
                ])
            );
            Ok(())
        }
    }

    mod bound_parameters {
        use super::*;

        mod execute {
            use super::*;

            #[rstest]
            fn test_starts_one_query_per_bound_row_after_prepare(
                text_results_one_row: Rule,
            ) -> Result<()> {
                let requests = RecordedRequests::default();
                let [_, poll] = query_succeeds_with(None, None);
                let start = recorded_start_query_execution(&requests);
                let mut statement = statement(
                    engine_v3(),
                    &[&start, &poll, &text_results_one_row],
                    &offline_stream_stub(vec![]),
                );
                statement.set_sql_query("SELECT 1 + ?")?;
                statement.bind(int32_column(vec![Some(1), None]))?;
                statement.prepare()?;

                row_count(&mut statement)?;

                assert_that!(
                    recorded(&requests),
                    elements_are![
                        eq(&("SELECT 1 + ?".to_string(), strings(&["INTEGER '1'"]))),
                        eq(&(
                            "SELECT 1 + ?".to_string(),
                            strings(&["CAST(NULL AS INTEGER)"])
                        )),
                    ]
                );
                Ok(())
            }

            #[rstest]
            fn test_concatenates_the_results_of_the_bound_rows(
                text_results_one_row: Rule,
            ) -> Result<()> {
                let [start, poll] = query_succeeds_with(None, None);
                let mut statement = statement(
                    engine_v3(),
                    &[&start, &poll, &text_results_one_row],
                    &offline_stream_stub(vec![]),
                );
                statement.set_sql_query("SELECT 1 + ?")?;
                statement.bind(int32_column(vec![Some(1), None]))?;

                let read = row_count(&mut statement);

                assert_that!(read, ok(eq(&2)));
                Ok(())
            }

            #[rstest]
            fn test_reads_each_bound_row_through_the_result_stream_on_duckdb(
                text_results_one_row: Rule,
            ) -> Result<()> {
                let [start, poll] = query_succeeds_with(None, None);
                let stream = offline_stream_stub(vec![
                    arrow_response(two_row_body()),
                    arrow_response(two_row_body()),
                ]);
                let mut statement = statement(
                    athena_duckdb(),
                    &[&start, &poll, &text_results_one_row],
                    &stream,
                );
                statement.set_sql_query("SELECT 1 + ?")?;
                statement.bind(int32_column(vec![Some(1), Some(2)]))?;

                let read = row_count(&mut statement);

                assert_that!(read, ok(eq(&4)));
                assert_that!(request_count(&stream), eq(2));
                assert_that!(text_results_one_row.num_calls(), eq(0));
                Ok(())
            }

            #[rstest]
            fn test_skips_empty_batches_in_a_bound_stream(
                text_results_one_row: Rule,
            ) -> Result<()> {
                let requests = RecordedRequests::default();
                let [_, poll] = query_succeeds_with(None, None);
                let start = recorded_start_query_execution(&requests);
                let mut statement = statement(
                    engine_v3(),
                    &[&start, &poll, &text_results_one_row],
                    &offline_stream_stub(vec![]),
                );
                statement.set_sql_query("SELECT ?")?;
                statement.bind_stream(parameter_stream(vec![
                    int32_column(vec![]),
                    int32_column(vec![Some(7)]),
                    int32_column(vec![]),
                    int32_column(vec![Some(8)]),
                    int32_column(vec![]),
                ]))?;

                let read = row_count(&mut statement);

                assert_that!(read, ok(eq(&2)));
                assert_that!(
                    recorded(&requests),
                    elements_are![
                        eq(&("SELECT ?".to_string(), strings(&["INTEGER '7'"]))),
                        eq(&("SELECT ?".to_string(), strings(&["INTEGER '8'"]))),
                    ]
                );
                Ok(())
            }

            #[rstest]
            fn test_starts_the_next_rows_query_only_after_the_previous_result_is_exhausted(
                text_results_one_row: Rule,
            ) -> Result<()> {
                let requests = RecordedRequests::default();
                let [_, poll] = query_succeeds_with(None, None);
                let start = recorded_start_query_execution(&requests);
                let mut statement = statement(
                    engine_v3(),
                    &[&start, &poll, &text_results_one_row],
                    &offline_stream_stub(vec![]),
                );
                statement.set_sql_query("SELECT ?")?;
                statement.bind(int32_column(vec![Some(1), Some(2)]))?;

                let mut reader = statement.execute()?;
                let first = reader.next().map(|batch| batch.map(|b| b.num_rows()));

                assert_that!(first, some(ok(eq(&1))));
                assert_that!(recorded(&requests), len(eq(1)));
                Ok(())
            }

            #[rstest]
            fn test_keeps_the_first_rows_column_names_when_a_later_row_renames_them() -> Result<()>
            {
                let requests = RecordedRequests::default();
                let [_, poll] = query_succeeds_with(None, None);
                let start = recorded_start_query_execution(&requests);
                let first = text_result_set("(1 + 1)", "integer", "2");
                let second = text_result_set("(1 + 2)", "integer", "3");
                let results =
                    text_results_in_order(&[first.clone(), first, second.clone(), second]);
                let mut statement = statement(
                    engine_v3(),
                    &[&start, &poll, &results],
                    &offline_stream_stub(vec![]),
                );
                statement.set_sql_query("SELECT 1 + ?")?;
                statement.bind(int32_column(vec![Some(1), Some(2)]))?;

                let reader = statement.execute()?;
                let schema = reader.schema();
                let names = reader
                    .map(|batch| batch.map(|b| b.schema().field(0).name().clone()))
                    .collect::<std::result::Result<Vec<_>, ArrowError>>();

                assert_that!(schema.field(0).name(), eq("(1 + 1)"));
                assert_that!(names, ok(elements_are![eq("(1 + 1)"), eq("(1 + 1)")]));
                Ok(())
            }

            #[rstest]
            fn test_does_not_start_the_next_rows_query_after_cancel(
                text_results_one_row: Rule,
            ) -> Result<()> {
                let [start, poll] = query_succeeds_with(None, None);
                let stop = mock!(Client::stop_query_execution)
                    .then_output(|| StopQueryExecutionOutput::builder().build());
                let mut statement = statement(
                    engine_v3(),
                    &[&start, &poll, &text_results_one_row, &stop],
                    &offline_stream_stub(vec![]),
                );
                statement.set_sql_query("SELECT ?")?;
                statement.bind(int32_column(vec![Some(1), Some(2)]))?;

                let mut reader = statement.execute()?;
                reader.next();
                statement.cancel()?;
                let rest = reader.next().map(|batch| batch.map(|_| ()));

                assert_that!(
                    rest,
                    some(err(displays_as(contains_substring("cancelled"))))
                );
                assert_that!(start.num_calls(), eq(1));
                Ok(())
            }

            #[rstest]
            fn test_ends_the_reader_after_a_failed_rows_query() -> Result<()> {
                let [_, poll] = query_succeeds_with(None, None);
                let start = mock!(Client::start_query_execution)
                    .sequence()
                    .output(|| {
                        StartQueryExecutionOutput::builder()
                            .query_execution_id("query-1")
                            .build()
                    })
                    .error(|| {
                        StartQueryExecutionError::InvalidRequestException(
                            InvalidRequestException::builder()
                                .message("bad parameter")
                                .meta(
                                    ErrorMetadata::builder()
                                        .code("InvalidRequestException")
                                        .message("bad parameter")
                                        .build(),
                                )
                                .build(),
                        )
                    })
                    .build();
                let first = text_result_set("n", "integer", "1");
                let results = text_results_in_order(&[first.clone(), first]);
                let mut statement = statement(
                    engine_v3(),
                    &[&start, &poll, &results],
                    &offline_stream_stub(vec![]),
                );
                statement.set_sql_query("SELECT ?")?;
                statement.bind(int32_column(vec![Some(1), Some(2), Some(3)]))?;

                let mut reader = statement.execute()?;
                let first_row = reader.next().map(|batch| batch.map(|b| b.num_rows()));
                let failure = reader
                    .next()
                    .map(|batch| batch.map(|_| ()).map_err(driver_error));
                let after = reader.next().map(|batch| batch.map(|_| ()));

                assert_that!(first_row, some(ok(eq(&1))));
                assert_that!(
                    failure,
                    some(err(field!(&Error.status, eq(Status::InvalidArguments))))
                );
                assert_that!(after, none());
                assert_that!(start.num_calls(), eq(2));
                Ok(())
            }

            #[rstest]
            fn test_fails_when_a_later_row_returns_a_different_schema() -> Result<()> {
                let requests = RecordedRequests::default();
                let [_, poll] = query_succeeds_with(None, None);
                let start = recorded_start_query_execution(&requests);
                let first = text_result_set("n", "integer", "1");
                let second = text_result_set("s", "varchar", "a");
                let results =
                    text_results_in_order(&[first.clone(), first, second.clone(), second]);
                let mut statement = statement(
                    engine_v3(),
                    &[&start, &poll, &results],
                    &offline_stream_stub(vec![]),
                );
                statement.set_sql_query("SELECT ?")?;
                statement.bind(int32_column(vec![Some(1), Some(2)]))?;

                let read = row_count(&mut statement);

                assert_that!(
                    read,
                    err(all![
                        field!(&Error.status, eq(Status::InvalidState)),
                        displays_as(contains_substring("row 2")),
                        displays_as(contains_substring("different column types")),
                    ])
                );
                Ok(())
            }

            fn two_rows_without_columns() -> RecordBatch {
                RecordBatch::try_new_with_options(
                    Arc::new(Schema::empty()),
                    vec![],
                    &RecordBatchOptions::new().with_row_count(Some(2)),
                )
                .unwrap_or_else(|e| panic!("could not build the parameter batch: {e}"))
            }

            #[rstest]
            #[case::unbound_placeholders("SELECT ?", None, Status::InvalidState, "not bound")]
            #[case::more_columns_than_placeholders(
                "SELECT ?",
                Some(two_int_columns()),
                Status::InvalidArguments,
                "1 placeholders but 2 columns"
            )]
            #[case::bound_data_without_placeholders(
                "SELECT 1",
                Some(int32_column(vec![Some(1)])),
                Status::InvalidArguments,
                "no placeholders"
            )]
            #[case::bound_rows_without_columns(
                "SELECT 1",
                Some(two_rows_without_columns()),
                Status::InvalidArguments,
                "no placeholders"
            )]
            #[case::no_rows(
                "SELECT ?",
                Some(int32_column(vec![])),
                Status::InvalidArguments,
                "no rows"
            )]
            fn test_fails_without_starting_a_query(
                #[case] sql: &str,
                #[case] bound: Option<RecordBatch>,
                #[case] status: Status,
                #[case] message: &str,
                refuses_start_query_execution: Rule,
            ) -> Result<()> {
                let mut statement = offline_statement(&[&refuses_start_query_execution]);
                statement.set_sql_query(sql)?;
                if let Some(batch) = bound {
                    statement.bind(batch)?;
                }

                let result = statement.execute().map(|_| ());

                assert_that!(
                    result,
                    err(all![
                        field!(&Error.status, eq(status)),
                        displays_as(contains_substring(message)),
                    ])
                );
                assert_that!(refuses_start_query_execution.num_calls(), eq(0));
                Ok(())
            }

            #[rstest]
            fn test_fails_without_starting_a_query_on_an_unterminated_token(
                refuses_start_query_execution: Rule,
            ) -> Result<()> {
                let mut statement = offline_statement(&[&refuses_start_query_execution]);
                statement.set_sql_query("SELECT ?, '")?;
                statement.bind(int32_column(vec![Some(1)]))?;

                let result = statement.execute().map(|_| ());

                assert_that!(
                    result,
                    err(field!(&Error.status, eq(Status::InvalidArguments)))
                );
                assert_that!(refuses_start_query_execution.num_calls(), eq(0));
                Ok(())
            }

            #[rstest]
            #[case::over_long_literal(
                Arc::new(StringArray::from(vec!["x".repeat(1023)])) as ArrayRef,
                Status::InvalidArguments
            )]
            #[case::unsupported_type(new_null_array(&DataType::Float16, 1), Status::NotImplemented)]
            fn test_fails_without_starting_a_query_when_a_value_cannot_be_rendered(
                #[case] column: ArrayRef,
                #[case] status: Status,
                refuses_start_query_execution: Rule,
            ) -> Result<()> {
                let mut statement = offline_statement(&[&refuses_start_query_execution]);
                statement.set_sql_query("SELECT ?")?;
                statement.bind(
                    RecordBatch::try_new(
                        Arc::new(Schema::new(vec![Field::new(
                            "0",
                            column.data_type().clone(),
                            true,
                        )])),
                        vec![column],
                    )
                    .unwrap_or_else(|e| panic!("could not build the parameter batch: {e}")),
                )?;

                let result = statement.execute().map(|_| ());

                assert_that!(result, err(field!(&Error.status, eq(status))));
                assert_that!(refuses_start_query_execution.num_calls(), eq(0));
                Ok(())
            }

            #[rstest]
            fn test_keeps_the_bound_parameters_when_a_check_fails(
                refuses_start_query_execution: Rule,
            ) -> Result<()> {
                let mut statement = offline_statement(&[&refuses_start_query_execution]);
                statement.set_sql_query("SELECT ?, ?")?;
                statement.bind(int32_column(vec![Some(1)]))?;
                let refused = statement.execute().map(|_| ());

                let partitions = statement.execute_partitions().map(|_| ());

                assert_that!(
                    refused,
                    err(field!(&Error.status, eq(Status::InvalidArguments)))
                );
                assert_that!(
                    partitions,
                    err(displays_as(contains_substring(
                        "not supported with bound parameters"
                    )))
                );
                Ok(())
            }

            #[rstest]
            fn test_consumes_the_bound_parameters_on_execute(
                text_results_one_row: Rule,
            ) -> Result<()> {
                let [start, poll] = query_succeeds_with(None, None);
                let mut statement = statement(
                    engine_v3(),
                    &[&start, &poll, &text_results_one_row],
                    &offline_stream_stub(vec![]),
                );
                statement.set_sql_query("SELECT ?")?;
                statement.bind(int32_column(vec![Some(1)]))?;
                row_count(&mut statement)?;

                let second = statement.execute().map(|_| ());

                assert_that!(
                    second,
                    err(all![
                        field!(&Error.status, eq(Status::InvalidState)),
                        displays_as(contains_substring("not bound")),
                    ])
                );
                assert_that!(start.num_calls(), eq(1));
                Ok(())
            }
        }

        mod execute_update {
            use super::*;

            #[rstest]
            fn test_sums_the_update_counts_of_the_bound_rows() -> Result<()> {
                let requests = RecordedRequests::default();
                let [_, poll] =
                    query_succeeds_with(Some("s3://bucket/results/query-1.csv"), Some("INSERT"));
                let start = recorded_start_query_execution(&requests);
                let page = update_count_result(Some(2));
                let mut statement = statement(
                    engine_v3(),
                    &[&start, &poll, &page],
                    &offline_stream_stub(vec![]),
                );
                statement.set_sql_query("INSERT INTO t VALUES (?)")?;
                statement.bind(int32_column(vec![Some(1), Some(2), Some(3)]))?;

                let affected = statement.execute_update();

                assert_that!(affected, ok(eq(&Some(6))));
                assert_that!(
                    recorded(&requests),
                    elements_are![
                        eq(&(
                            "INSERT INTO t VALUES (?)".to_string(),
                            strings(&["INTEGER '1'"])
                        )),
                        eq(&(
                            "INSERT INTO t VALUES (?)".to_string(),
                            strings(&["INTEGER '2'"])
                        )),
                        eq(&(
                            "INSERT INTO t VALUES (?)".to_string(),
                            strings(&["INTEGER '3'"])
                        )),
                    ]
                );
                Ok(())
            }

            #[rstest]
            fn test_reports_no_count_when_any_row_has_no_count() -> Result<()> {
                let [start, poll] =
                    query_succeeds_with(Some("s3://bucket/results/query-1.csv"), Some("INSERT"));
                let page = mock!(Client::get_query_results)
                    .sequence()
                    .output(|| GetQueryResultsOutput::builder().update_count(2).build())
                    .output(|| GetQueryResultsOutput::builder().build())
                    .build();
                let mut statement = statement(
                    engine_v3(),
                    &[&start, &poll, &page],
                    &offline_stream_stub(vec![]),
                );
                statement.set_sql_query("INSERT INTO t VALUES (?)")?;
                statement.bind(int32_column(vec![Some(1), Some(2)]))?;

                let affected = statement.execute_update();

                assert_that!(affected, ok(eq(&None)));
                assert_that!(start.num_calls(), eq(2));
                Ok(())
            }

            #[rstest]
            fn test_fails_without_starting_a_query_when_no_rows_are_bound(
                refuses_start_query_execution: Rule,
            ) -> Result<()> {
                let mut statement = offline_statement(&[&refuses_start_query_execution]);
                statement.set_sql_query("INSERT INTO t VALUES (?)")?;
                statement.bind_stream(parameter_stream(vec![
                    int32_column(vec![]),
                    int32_column(vec![]),
                ]))?;

                let affected = statement.execute_update();

                assert_that!(
                    affected,
                    err(all![
                        field!(&Error.status, eq(Status::InvalidArguments)),
                        displays_as(contains_substring("no rows")),
                    ])
                );
                assert_that!(refuses_start_query_execution.num_calls(), eq(0));
                Ok(())
            }
        }

        mod execute_schema {
            use super::*;

            #[rstest]
            fn test_sends_null_for_every_placeholder(text_results_one_row: Rule) -> Result<()> {
                let requests = RecordedRequests::default();
                let [_, poll] = query_succeeds_with(None, None);
                let start = recorded_start_query_execution(&requests);
                let mut statement = statement(
                    engine_v3(),
                    &[&start, &poll, &text_results_one_row],
                    &offline_stream_stub(vec![]),
                );
                statement.set_sql_query("SELECT ? + ? AS n")?;

                statement.execute_schema()?;

                assert_that!(
                    recorded(&requests),
                    elements_are![eq(&(
                        "SELECT * FROM (\nSELECT ? + ? AS n\n) AS _adbc_schema_only LIMIT 0"
                            .to_string(),
                        strings(&["NULL", "NULL"])
                    ))]
                );
                Ok(())
            }
        }

        mod execute_schema_with_bound_parameters {
            use super::*;

            #[rstest]
            fn test_sends_a_typed_null_per_bound_column(text_results_one_row: Rule) -> Result<()> {
                let requests = RecordedRequests::default();
                let [_, poll] = query_succeeds_with(None, None);
                let start = recorded_start_query_execution(&requests);
                let mut statement = statement(
                    engine_v3(),
                    &[&start, &poll, &text_results_one_row],
                    &offline_stream_stub(vec![]),
                );
                statement.set_sql_query("SELECT ? + ? AS n")?;
                statement.bind(two_int_columns())?;

                statement.execute_schema()?;

                assert_that!(
                    recorded(&requests),
                    elements_are![eq(&(
                        "SELECT * FROM (\nSELECT ? + ? AS n\n) AS _adbc_schema_only LIMIT 0"
                            .to_string(),
                        strings(&["CAST(NULL AS INTEGER)", "CAST(NULL AS INTEGER)"])
                    ))]
                );
                Ok(())
            }

            #[rstest]
            fn test_refuses_a_column_count_mismatch_before_any_query(
                refuses_start_query_execution: Rule,
            ) -> Result<()> {
                let mut statement = offline_statement(&[&refuses_start_query_execution]);
                statement.set_sql_query("SELECT ? + ? AS n")?;
                statement.bind(int32_column(vec![Some(1)]))?;

                let schema = statement.execute_schema();

                assert_that!(
                    schema,
                    err(all![
                        field!(&Error.status, eq(Status::InvalidArguments)),
                        displays_as(contains_substring("2 placeholders but 1 columns")),
                    ])
                );
                assert_that!(refuses_start_query_execution.num_calls(), eq(0));
                Ok(())
            }

            #[rstest]
            fn test_keeps_the_bound_parameters_bound_for_execute(
                text_results_one_row: Rule,
            ) -> Result<()> {
                let requests = RecordedRequests::default();
                let [_, poll] = query_succeeds_with(None, None);
                let start = recorded_start_query_execution(&requests);
                let mut statement = statement(
                    engine_v3(),
                    &[&start, &poll, &text_results_one_row],
                    &offline_stream_stub(vec![]),
                );
                statement.set_sql_query("SELECT ?")?;
                statement.bind(int32_column(vec![Some(4)]))?;
                statement.execute_schema()?;

                row_count(&mut statement)?;

                assert_that!(
                    recorded(&requests)
                        .last()
                        .map(|(_, parameters)| parameters.clone()),
                    some(eq(&strings(&["INTEGER '4'"])))
                );
                Ok(())
            }
        }

        mod execute_partitions {
            use super::*;

            #[rstest]
            fn test_fails_as_not_supported_with_bound_parameters(
                refuses_start_query_execution: Rule,
            ) -> Result<()> {
                let mut statement = offline_statement(&[&refuses_start_query_execution]);
                statement.set_sql_query("SELECT ?")?;
                statement.bind(int32_column(vec![Some(1)]))?;

                let result = statement.execute_partitions().map(|_| ());

                assert_that!(
                    result,
                    err(all![
                        field!(&Error.status, eq(Status::NotImplemented)),
                        displays_as(contains_substring("not supported with bound parameters")),
                    ])
                );
                assert_that!(refuses_start_query_execution.num_calls(), eq(0));
                Ok(())
            }
        }

        mod prepare {
            use super::*;

            #[rstest]
            #[case::no_placeholders("SELECT 1", Schema::empty())]
            #[case::skips_a_question_mark_inside_a_string(
                "SELECT ?, '?', ?",
                Schema::new(vec![
                    Field::new("", DataType::Null, true),
                    Field::new("", DataType::Null, true),
                ])
            )]
            fn test_reports_one_null_field_per_placeholder(
                #[case] sql: &str,
                #[case] expected: Schema,
                refuses_start_query_execution: Rule,
            ) -> Result<()> {
                let mut statement = offline_statement(&[&refuses_start_query_execution]);
                statement.set_sql_query(sql)?;

                statement.prepare()?;

                assert_that!(statement.get_parameter_schema(), ok(eq(&expected)));
                assert_that!(refuses_start_query_execution.num_calls(), eq(0));
                Ok(())
            }

            #[rstest]
            fn test_fails_without_a_query() {
                let mut statement = offline_statement(&[]);

                let result = statement.prepare();

                assert_that!(result, err(field!(&Error.status, eq(Status::InvalidState))));
            }

            #[rstest]
            fn test_fails_on_an_unterminated_token() -> Result<()> {
                let mut statement = offline_statement(&[]);
                statement.set_sql_query("SELECT /* ?")?;

                let result = statement.prepare();

                assert_that!(
                    result,
                    err(field!(&Error.status, eq(Status::NotImplemented)))
                );
                Ok(())
            }
        }

        mod get_parameter_schema {
            use super::*;

            #[rstest]
            fn test_fails_before_prepare() -> Result<()> {
                let mut statement = offline_statement(&[]);
                statement.set_sql_query("SELECT ?")?;

                let schema = statement.get_parameter_schema();

                assert_that!(
                    schema,
                    err(all![
                        field!(&Error.status, eq(Status::InvalidState)),
                        displays_as(contains_substring("not prepared")),
                    ])
                );
                Ok(())
            }
        }

        mod set_sql_query {
            use super::*;

            #[rstest]
            fn test_clears_the_prepared_state() -> Result<()> {
                let mut statement = offline_statement(&[]);
                statement.set_sql_query("SELECT ?")?;
                statement.prepare()?;

                statement.set_sql_query("SELECT ?, ?")?;

                assert_that!(
                    statement.get_parameter_schema(),
                    err(field!(&Error.status, eq(Status::InvalidState)))
                );
                Ok(())
            }

            #[rstest]
            fn test_clears_the_bound_parameters(text_results_one_row: Rule) -> Result<()> {
                let requests = RecordedRequests::default();
                let [_, poll] = query_succeeds_with(None, None);
                let start = recorded_start_query_execution(&requests);
                let mut statement = statement(
                    engine_v3(),
                    &[&start, &poll, &text_results_one_row],
                    &offline_stream_stub(vec![]),
                );
                statement.set_sql_query("SELECT ?")?;
                statement.bind(int32_column(vec![Some(1)]))?;

                statement.set_sql_query("SELECT 1")?;
                row_count(&mut statement)?;

                assert_that!(
                    recorded(&requests),
                    elements_are![eq(&("SELECT 1".to_string(), strings(&[])))]
                );
                Ok(())
            }
        }
    }
}
