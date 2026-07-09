// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

use crate::error::ErrorHelper;
use crate::partition::{FileType, PartitionDescriptor, parse_s3_prefix, read_parquet_file};
use crate::state::AthenaState;
use crate::statement::AthenaStatement;
use adbc_core::error::{Error, Result};
use adbc_core::options::{InfoCode, ObjectDepth, OptionConnection, OptionValue};
use adbc_core::{Connection, Optionable};
use arrow_array::RecordBatchReader;
use arrow_schema::Schema;
use driverbase::error::ErrorHelper as _;
use object_store::path::Path;
use std::collections::HashSet;
use tokio_util::sync::CancellationToken;
use url::Url;

pub struct AthenaConnection {
    state: AthenaState,
}

impl AthenaConnection {
    pub(crate) fn new(state: AthenaState) -> Self {
        Self { state }
    }

    /// Verify a data catalog exists, so `SetCurrentCatalog` fails fast on a
    /// nonexistent catalog. `ListDatabases` (rather than `GetDataCatalog`) is
    /// used because it resolves federated catalogs (e.g. S3 Tables) that are
    /// not registered as standalone Athena `DataCatalog`s. A missing catalog
    /// surfaces as an `InvalidRequestException` or `MetadataException`, which
    /// we map to `NOT_FOUND`; other failures are converted via
    /// [`ErrorHelper::from_aws`].
    fn validate_catalog(&self, catalog: &str) -> Result<()> {
        self.state.rt.block_on(async {
            self.state
                .client
                .list_databases()
                .catalog_name(catalog)
                .work_group(&self.state.workgroup)
                .max_results(1)
                .send()
                .await
                .map_err(|e| {
                    use aws_sdk_athena::operation::list_databases::ListDatabasesError;
                    match e.as_service_error() {
                        Some(
                            ListDatabasesError::InvalidRequestException(_)
                            | ListDatabasesError::MetadataException(_),
                        ) => ErrorHelper::not_found()
                            .context("set current catalog")
                            .message(format!("catalog {catalog:?} not found"))
                            .to_adbc(),
                        _ => ErrorHelper::from_aws(e)
                            .context("set current catalog")
                            .to_adbc(),
                    }
                })
        })?;
        Ok(())
    }

    /// Verify a database (schema) exists in the current catalog, so
    /// `SetCurrentDbSchema` fails fast on a nonexistent schema. A missing
    /// schema surfaces as an `InvalidRequestException` or `MetadataException`,
    /// which we map to `NOT_FOUND`; other failures are converted via
    /// [`ErrorHelper::from_aws`].
    fn validate_schema(&self, schema: &str) -> Result<()> {
        self.state.rt.block_on(async {
            self.state
                .client
                .get_database()
                .catalog_name(&self.state.catalog)
                .database_name(schema)
                .work_group(&self.state.workgroup)
                .send()
                .await
                .map_err(|e| {
                    use aws_sdk_athena::operation::get_database::GetDatabaseError;
                    match e.as_service_error() {
                        Some(
                            GetDatabaseError::InvalidRequestException(_)
                            | GetDatabaseError::MetadataException(_),
                        ) => ErrorHelper::not_found()
                            .context("set current schema")
                            .message(format!("schema {schema:?} not found"))
                            .to_adbc(),
                        _ => ErrorHelper::from_aws(e)
                            .context("set current schema")
                            .to_adbc(),
                    }
                })
        })?;
        Ok(())
    }
}

impl Connection for AthenaConnection {
    type StatementType = AthenaStatement;

    fn new_statement(&mut self) -> Result<Self::StatementType> {
        Ok(AthenaStatement::new(self.state.clone()))
    }

    fn cancel(&mut self) -> Result<()> {
        Err(ErrorHelper::not_implemented()
            .message("cancel not implemented")
            .to_adbc())
    }

    fn get_info(
        &self,
        codes: Option<HashSet<InfoCode>>,
    ) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        let vendor_version = self
            .state
            .rt
            .block_on(async {
                self.state
                    .client
                    .get_work_group()
                    .work_group(&self.state.workgroup)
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

        let requested = |code: InfoCode| codes.as_ref().is_none_or(|c| c.contains(&code));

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
    ) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        let inner = crate::get_objects::AthenaGetObjects::new(
            self.state.client.clone(),
            self.state.rt.handle().clone(),
        );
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

    fn get_table_types(&self) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        Err::<_, Error>(
            ErrorHelper::not_implemented()
                .message("get_table_types not implemented")
                .to_adbc(),
        )
    }

    fn get_statistic_names(&self) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        Err::<_, Error>(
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
    ) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        Err::<_, Error>(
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
        partition: impl AsRef<[u8]>,
    ) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        let desc = PartitionDescriptor::from_bytes(partition.as_ref())?;

        match desc.file_type {
            FileType::Csv => {
                let reader = crate::batch_reader::AthenaBatchReader::try_new(
                    self.state.client.clone(),
                    desc.query_id,
                    self.state.rt.handle().clone(),
                    self.state.read_batch_rows,
                    CancellationToken::new(),
                )?;
                Ok(Box::new(reader))
            }
            FileType::Parquet => {
                let s3_str = desc.location.strip_prefix("s3://").ok_or_else(|| {
                    ErrorHelper::invalid_argument()
                        .context("parse partition location")
                        .message("partition location must start with s3://")
                        .to_adbc()
                })?;
                let (bucket, _) = parse_s3_prefix(s3_str)?;
                let store = self.state.build_object_store(&bucket)?;
                let parsed = Url::parse(&desc.location).map_err(|e| {
                    ErrorHelper::invalid_argument()
                        .context("parse partition location")
                        .message(format!("{e}"))
                        .to_adbc()
                })?;
                let path = Path::from(parsed.path().trim_start_matches('/'));
                read_parquet_file(
                    self.state.rt.handle(),
                    store,
                    &path,
                    self.state.read_batch_rows as usize,
                )
            }
        }
    }
}

impl Optionable for AthenaConnection {
    type Option = OptionConnection;

    fn set_option(&mut self, key: Self::Option, value: OptionValue) -> Result<()> {
        match &key {
            OptionConnection::CurrentCatalog => {
                let catalog = ErrorHelper::option_as_string(&key, &value)?.to_string();
                self.validate_catalog(&catalog)?;
                self.state.catalog = catalog;
                Ok(())
            }
            OptionConnection::CurrentSchema => {
                let schema = ErrorHelper::option_as_string(&key, &value)?.to_string();
                self.validate_schema(&schema)?;
                self.state.schema = schema;
                Ok(())
            }
            OptionConnection::Other(k) if self.state.try_set_option(k.as_str(), &value)? => Ok(()),
            _ => Err(ErrorHelper::set_unknown_option(&key).to_adbc()),
        }
    }

    fn get_option_string(&self, key: Self::Option) -> Result<String> {
        match &key {
            OptionConnection::CurrentCatalog => Ok(self.state.catalog.clone()),
            OptionConnection::CurrentSchema => Ok(self.state.schema.clone()),
            OptionConnection::Other(k) => self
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
