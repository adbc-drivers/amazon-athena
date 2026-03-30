// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

use crate::batch_reader::SingleBatchReader;
use crate::error::ErrorHelper;
use crate::statement::AdbcStatement;
use adbc_core::error::{Error, Result};
use adbc_core::options::{InfoCode, ObjectDepth, OptionConnection, OptionValue};
use adbc_core::{Connection, Optionable};
use arrow_array::RecordBatchReader;
use arrow_schema::Schema;
use aws_sdk_athena::Client;
use driverbase::error::ErrorHelper as _;
use std::collections::HashSet;
use std::sync::Arc;
use tokio::runtime::Runtime;

pub struct AdbcConnection {
    pub(crate) rt: Arc<Runtime>,
    pub(crate) client: Client,
    pub(crate) s3_client: aws_sdk_s3::Client,
    pub(crate) output_location: Option<String>,
}

impl Connection for AdbcConnection {
    type StatementType = AdbcStatement;

    fn new_statement(&mut self) -> Result<Self::StatementType> {
        Ok(AdbcStatement {
            client: self.client.clone(),
            s3_client: self.s3_client.clone(),
            rt_handle: self.rt.handle().clone(),
            query: None,
            output_location: self.output_location.clone(),
            ingest_state: Default::default(),
            ingest_location: None,
            ingest_staging_location: None,
            bind_stream: None,
        })
    }

    fn cancel(&mut self) -> Result<()> {
        Err(ErrorHelper::not_implemented()
            .message("cancel not implemented")
            .to_adbc())
    }

    fn get_info(&self, _codes: Option<HashSet<InfoCode>>) -> Result<impl RecordBatchReader + Send> {
        Err::<SingleBatchReader, Error>(
            ErrorHelper::not_implemented()
                .message("get_info not implemented")
                .to_adbc(),
        )
    }

    fn get_objects(
        &self,
        _depth: ObjectDepth,
        _catalog: Option<&str>,
        _db_schema: Option<&str>,
        _table_name: Option<&str>,
        _table_type: Option<Vec<&str>>,
        _column_name: Option<&str>,
    ) -> Result<impl RecordBatchReader + Send> {
        Err::<SingleBatchReader, Error>(
            ErrorHelper::not_implemented()
                .message("get_objects not implemented")
                .to_adbc(),
        )
    }

    fn get_table_schema(
        &self,
        _catalog: Option<&str>,
        _db_schema: Option<&str>,
        _table_name: &str,
    ) -> Result<Schema> {
        Err(ErrorHelper::not_implemented()
            .message("get_table_schema not implemented")
            .to_adbc())
    }

    fn get_table_types(&self) -> Result<impl RecordBatchReader + Send> {
        Err::<SingleBatchReader, Error>(
            ErrorHelper::not_implemented()
                .message("get_table_types not implemented")
                .to_adbc(),
        )
    }

    fn get_statistic_names(&self) -> Result<impl RecordBatchReader + Send> {
        Err::<SingleBatchReader, Error>(
            ErrorHelper::not_implemented()
                .message("get_statistic_names not implemented")
                .to_adbc(),
        )
    }

    fn get_statistics(
        &self,
        _catalog: Option<&str>,
        _db_schema: Option<&str>,
        _table_name: Option<&str>,
        _approximate: bool,
    ) -> Result<impl RecordBatchReader + Send> {
        Err::<SingleBatchReader, Error>(
            ErrorHelper::not_implemented()
                .message("get_statistics not implemented")
                .to_adbc(),
        )
    }

    fn commit(&mut self) -> Result<()> {
        Err(ErrorHelper::not_implemented()
            .message("commit not implemented")
            .to_adbc())
    }

    fn rollback(&mut self) -> Result<()> {
        Err(ErrorHelper::not_implemented()
            .message("rollback not implemented")
            .to_adbc())
    }

    fn read_partition(
        &self,
        _partition: impl AsRef<[u8]>,
    ) -> Result<impl RecordBatchReader + Send> {
        Err::<SingleBatchReader, Error>(
            ErrorHelper::not_implemented()
                .message("read_partition not implemented")
                .to_adbc(),
        )
    }
}

impl Optionable for AdbcConnection {
    type Option = OptionConnection;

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
