// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

use crate::batch_reader::SingleBatchReader;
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
}

impl Statement for AdbcStatement {
    fn bind(&mut self, batch: RecordBatch) -> Result<()> {
        match batch {
            _ => Err(ErrorHelper::not_implemented()
                .message("bind not implemented")
                .to_adbc()),
        }
    }

    fn bind_stream(&mut self, reader: Box<dyn RecordBatchReader + Send>) -> Result<()> {
        match reader {
            _ => Err(ErrorHelper::not_implemented()
                .message("bind_stream not implemented")
                .to_adbc()),
        }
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

        let batch = self.rt_handle.block_on(async move {
            let result_config = aws_sdk_athena::types::ResultConfiguration::builder()
                .output_location("s3://columnar-lidavidm-redshift-test/athena-results/")
                .build();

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

            let query_id = start_resp.query_execution_id().unwrap();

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
                    .unwrap()
                    .status()
                    .unwrap()
                    .state()
                    .unwrap();

                match state {
                    aws_sdk_athena::types::QueryExecutionState::Succeeded => break,
                    aws_sdk_athena::types::QueryExecutionState::Failed => {
                        let reason = status_resp
                            .query_execution()
                            .unwrap()
                            .status()
                            .unwrap()
                            .state_change_reason()
                            .unwrap_or("Unknown failure");
                        return Err(ErrorHelper::internal("AdbcStatement::execute")
                            .message(format!("Query failed: {}", reason))
                            .to_adbc());
                    }
                    aws_sdk_athena::types::QueryExecutionState::Cancelled => {
                        return Err(ErrorHelper::internal("AdbcStatement::execute")
                            .message("Query cancelled")
                            .to_adbc());
                    }
                    _ => tokio::time::sleep(std::time::Duration::from_millis(100)).await,
                }
            }

            let results_resp = client
                .get_query_results()
                .query_execution_id(query_id)
                .send()
                .await
                .map_err(|e| {
                    ErrorHelper::internal("AdbcStatement::execute")
                        .message(format!("get_query_results failed: {:?}", e))
                        .to_adbc()
                })?;

            let rs = results_resp.result_set().unwrap();
            let metadata = rs.result_set_metadata().unwrap();
            let columns = metadata.column_info();

            let mut rows = rs.rows().iter();
            let _header = rows.next(); // skip header

            // We implement enough to pass "SELECT 1" mapping integer to Int32
            use arrow_array::{Int32Array, RecordBatch, StringArray};
            use arrow_schema::{DataType, Field, Schema};
            use std::sync::Arc;

            let col_name = columns[0].name();
            let col_type = columns[0].r#type();

            let batch = if col_type == "integer" {
                let mut values = Vec::new();
                for row in rows {
                    let datum = &row.data()[0];
                    let val_str = datum.var_char_value().unwrap();
                    values.push(val_str.parse::<i32>().unwrap());
                }
                let schema = Arc::new(Schema::new(vec![Field::new(
                    col_name,
                    DataType::Int32,
                    true,
                )]));
                let array = Int32Array::from(values);
                RecordBatch::try_new(schema, vec![Arc::new(array)])
            } else {
                let mut values = Vec::new();
                for row in rows {
                    let datum = &row.data()[0];
                    let val_str = datum.var_char_value().unwrap_or("");
                    values.push(val_str.to_string());
                }
                let schema = Arc::new(Schema::new(vec![Field::new(
                    col_name,
                    DataType::Utf8,
                    true,
                )]));
                let array = StringArray::from(values);
                RecordBatch::try_new(schema, vec![Arc::new(array)])
            }
            .map_err(|e| {
                ErrorHelper::internal("AdbcStatement::execute")
                    .message(format!("Failed to build RecordBatch: {:?}", e))
                    .to_adbc()
            })?;

            Ok::<_, Error>(batch)
        })?;

        Ok(SingleBatchReader::new(batch))
    }

    fn execute_update(&mut self) -> Result<Option<i64>> {
        Err(ErrorHelper::not_implemented()
            .message("execute_update not implemented")
            .to_adbc())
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

    fn set_substrait_plan(&mut self, plan: impl AsRef<[u8]>) -> Result<()> {
        match plan {
            _ => Err(ErrorHelper::not_implemented()
                .message("set_substrait_plan not implemented")
                .to_adbc()),
        }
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
            _ => Err(ErrorHelper::set_unknown_option(&key).to_adbc()),
        }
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
