// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

use crate::batch_reader::AthenaBatchReader;
use crate::error::ErrorHelper;
use adbc_core::error::{Error, Result};
use adbc_core::options::{OptionStatement, OptionValue};
use adbc_core::{Optionable, PartitionedResult, Statement};
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::Schema;
use aws_sdk_athena::Client;
use driverbase::error::ErrorHelper as _;
use tokio::runtime::Handle;

pub struct AdbcStatement {
    pub(crate) client: Client,
    pub(crate) rt_handle: Handle,
    pub(crate) query: Option<String>,
    pub(crate) output_location: Option<String>,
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

impl Statement for AdbcStatement {
    fn bind(&mut self, _batch: RecordBatch) -> Result<()> {
        Err(ErrorHelper::not_implemented()
            .message("bind not implemented")
            .to_adbc())
    }

    fn bind_stream(&mut self, _reader: Box<dyn RecordBatchReader + Send>) -> Result<()> {
        Err(ErrorHelper::not_implemented()
            .message("bind_stream not implemented")
            .to_adbc())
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

        let query_id = self.rt_handle.block_on(async move {
            let mut result_config_builder = aws_sdk_athena::types::ResultConfiguration::builder();
            if let Some(loc) = output_location {
                result_config_builder = result_config_builder.output_location(loc);
            }
            let result_config = result_config_builder.build();

            let start_resp = client
                .start_query_execution()
                .query_string(&query)
                .result_configuration(result_config)
                .send()
                .await
                .map_err(|e| {
                    ErrorHelper::internal("AdbcStatement::execute")
                        .message(format!("start_query_execution failed: {:?}", e))
                        .to_adbc()
                })?;

            let query_id = start_resp.query_execution_id().ok_or_else(|| {
                ErrorHelper::internal("AdbcStatement::execute")
                    .message("No query_execution_id returned")
                    .to_adbc()
            })?;
            let mut backoff = Backoff::new(100, 10000, 1.5);

            loop {
                let status_resp = client
                    .get_query_execution()
                    .query_execution_id(query_id)
                    .send()
                    .await
                    .map_err(|e| {
                        ErrorHelper::internal("AdbcStatement::execute")
                            .message(format!("get_query_execution failed: {:?}", e))
                            .to_adbc()
                    })?;

                let state = status_resp
                    .query_execution()
                    .ok_or_else(|| {
                        ErrorHelper::internal("AdbcStatement::execute")
                            .message("No query_execution returned")
                            .to_adbc()
                    })?
                    .status()
                    .ok_or_else(|| {
                        ErrorHelper::internal("AdbcStatement::execute")
                            .message("No status returned")
                            .to_adbc()
                    })?
                    .state()
                    .ok_or_else(|| {
                        ErrorHelper::internal("AdbcStatement::execute")
                            .message("No state returned")
                            .to_adbc()
                    })?;

                match state {
                    aws_sdk_athena::types::QueryExecutionState::Succeeded => break,
                    aws_sdk_athena::types::QueryExecutionState::Failed => {
                        let reason = status_resp
                            .query_execution()
                            .and_then(|qe| qe.status())
                            .and_then(|s| s.state_change_reason().map(|s| s.to_string()))
                            .unwrap_or_else(|| "Unknown failure".to_string());
                        return Err(ErrorHelper::internal("AdbcStatement::execute")
                            .message(format!("Query failed: {}", reason))
                            .to_adbc());
                    }
                    aws_sdk_athena::types::QueryExecutionState::Cancelled => {
                        return Err(ErrorHelper::internal("AdbcStatement::execute")
                            .message("Query cancelled")
                            .to_adbc());
                    }
                    _ => tokio::time::sleep(backoff.next_delay()).await,
                }
            }

            Ok::<_, Error>(query_id.to_string())
        })?;

        AthenaBatchReader::try_new(self.client.clone(), query_id, self.rt_handle.clone())
    }

    fn execute_update(&mut self) -> Result<Option<i64>> {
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

        self.rt_handle.block_on(async move {
            let mut result_config_builder = aws_sdk_athena::types::ResultConfiguration::builder();
            if let Some(loc) = output_location {
                result_config_builder = result_config_builder.output_location(loc);
            }
            let result_config = result_config_builder.build();

            let start_resp = client
                .start_query_execution()
                .query_string(&query)
                .result_configuration(result_config)
                .send()
                .await
                .map_err(|e| {
                    ErrorHelper::internal("AdbcStatement::execute_update")
                        .message(format!("start_query_execution failed: {:?}", e))
                        .to_adbc()
                })?;

            let query_id = start_resp.query_execution_id().ok_or_else(|| {
                ErrorHelper::internal("AdbcStatement::execute_update")
                    .message("No query_execution_id returned")
                    .to_adbc()
            })?;
            let mut backoff = Backoff::new(100, 10000, 1.5);

            loop {
                let status_resp = client
                    .get_query_execution()
                    .query_execution_id(query_id)
                    .send()
                    .await
                    .map_err(|e| {
                        ErrorHelper::internal("AdbcStatement::execute_update")
                            .message(format!("get_query_execution failed: {:?}", e))
                            .to_adbc()
                    })?;

                let state = status_resp
                    .query_execution()
                    .ok_or_else(|| {
                        ErrorHelper::internal("AdbcStatement::execute_update")
                            .message("No query_execution returned")
                            .to_adbc()
                    })?
                    .status()
                    .ok_or_else(|| {
                        ErrorHelper::internal("AdbcStatement::execute_update")
                            .message("No status returned")
                            .to_adbc()
                    })?
                    .state()
                    .ok_or_else(|| {
                        ErrorHelper::internal("AdbcStatement::execute_update")
                            .message("No state returned")
                            .to_adbc()
                    })?;

                match state {
                    aws_sdk_athena::types::QueryExecutionState::Succeeded => {
                        break;
                    }
                    aws_sdk_athena::types::QueryExecutionState::Failed => {
                        let reason = status_resp
                            .query_execution()
                            .and_then(|qe| qe.status())
                            .and_then(|s| s.state_change_reason().map(|s| s.to_string()))
                            .unwrap_or_else(|| "Unknown failure".to_string());
                        return Err(ErrorHelper::internal("AdbcStatement::execute_update")
                            .message(format!("Query failed: {}", reason))
                            .to_adbc());
                    }
                    aws_sdk_athena::types::QueryExecutionState::Cancelled => {
                        return Err(ErrorHelper::internal("AdbcStatement::execute_update")
                            .message("Query cancelled")
                            .to_adbc());
                    }
                    _ => tokio::time::sleep(backoff.next_delay()).await,
                }
            }

            Ok::<_, Error>(None)
        })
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

    fn set_option(&mut self, key: Self::Option, _value: OptionValue) -> Result<()> {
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
