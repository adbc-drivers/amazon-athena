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
            unload_select: false,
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

    fn get_info(&self, codes: Option<HashSet<InfoCode>>) -> Result<impl RecordBatchReader + Send> {
        let vendor_version = self
            .rt
            .block_on(async {
                self.client
                    .get_work_group()
                    .work_group("primary")
                    .send()
                    .await
                    .ok()
                    .and_then(|resp| {
                        resp.work_group()
                            .and_then(|wg| wg.configuration())
                            .and_then(|cfg| cfg.engine_version())
                            .and_then(|ev| ev.effective_engine_version())
                            .map(|s| s.to_string())
                    })
            })
            .unwrap_or_else(|| "unknown".to_string());

        let mut builder = driverbase::InfoBuilder::new();

        let requested = |code: InfoCode| codes.as_ref().map_or(true, |c| c.contains(&code));

        if requested(InfoCode::VendorName) {
            builder.add_string(adbc_core::constants::ADBC_INFO_VENDOR_NAME, "Amazon Athena");
        }
        if requested(InfoCode::VendorVersion) {
            builder.add_string(
                adbc_core::constants::ADBC_INFO_VENDOR_VERSION,
                &vendor_version,
            );
        }
        if requested(InfoCode::DriverName) {
            builder.add_string(
                adbc_core::constants::ADBC_INFO_DRIVER_NAME,
                "Columnar ADBC Driver for Amazon Athena",
            );
        }
        if requested(InfoCode::DriverVersion) {
            builder.add_string(
                adbc_core::constants::ADBC_INFO_DRIVER_VERSION,
                concat!("v", env!("CARGO_PKG_VERSION")),
            );
        }
        if requested(InfoCode::DriverArrowVersion) {
            builder.add_string(
                adbc_core::constants::ADBC_INFO_DRIVER_ARROW_VERSION,
                concat!("v", env!("DEP_ARROW_VERSION")),
            );
        }

        Ok(builder.build())
    }

    fn get_objects(
        &self,
        depth: ObjectDepth,
        catalog: Option<&str>,
        db_schema: Option<&str>,
        table_name: Option<&str>,
        table_type: Option<Vec<&str>>,
        column_name: Option<&str>,
    ) -> Result<impl RecordBatchReader + Send> {
        let inner = crate::get_objects::AthenaGetObjects {
            client: self.client.clone(),
            rt_handle: self.rt.handle().clone(),
        };
        Ok(driverbase::get_objects::get_objects(
            inner,
            depth,
            catalog,
            db_schema,
            table_name,
            table_type,
            column_name,
        ))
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
        match key {
            OptionConnection::CurrentCatalog => Ok("AwsDataCatalog".to_string()),
            OptionConnection::CurrentSchema => Ok("default".to_string()),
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
