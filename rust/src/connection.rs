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

use crate::error::ErrorHelper;
use crate::partition::PartitionDescriptor;
use crate::results::ResultStorage;
use crate::state::AthenaState;
use crate::statement::AthenaStatement;
use adbc_core::error::{Error, Result};
use adbc_core::options::{InfoCode, ObjectDepth, OptionConnection, OptionValue};
use adbc_core::{Connection, Optionable};
use arrow_array::{RecordBatch, RecordBatchReader, StringArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use driverbase::error::ErrorHelper as _;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

/// Map a Glue/Hive column type name (as returned by `GetTableMetadata`) to an
/// Arrow [`DataType`] and the canonical `ATHENA:type` metadata string.
///
/// `GetTableMetadata` reports Hive-style type names (e.g. `int`, `string`,
/// `varchar(10)`, `decimal(10,2)`), which differ from the Trino-style names the
/// query path receives via `ColumnInfo` (e.g. `integer`, `varchar`). For
/// primitive types the canonical name returned here matches the query path's
/// `ATHENA:type` metadata, so a table's schema is reported consistently
/// regardless of how it is fetched. Complex/unrecognized types fall back to the
/// uppercased raw Glue name (e.g. `array<int>` → `ARRAY<INT>`), which retains
/// the Hive spelling and may differ from the query path's Trino spelling (e.g.
/// `ARRAY`).
fn glue_type_to_arrow(raw: &str) -> (DataType, String) {
    let lower = raw.trim().to_ascii_lowercase();
    // The base type name precedes any parameters, e.g. `decimal` in
    // `decimal(10,2)` or `array` in `array<int>`.
    let base = lower
        .split(['(', '<'])
        .next()
        .unwrap_or(lower.as_str())
        .trim();
    match base {
        "boolean" => (DataType::Boolean, "BOOLEAN".to_string()),
        "tinyint" => (DataType::Int8, "TINYINT".to_string()),
        "smallint" => (DataType::Int16, "SMALLINT".to_string()),
        "int" | "integer" => (DataType::Int32, "INTEGER".to_string()),
        "bigint" => (DataType::Int64, "BIGINT".to_string()),
        "float" | "real" => (DataType::Float32, "FLOAT".to_string()),
        "double" => (DataType::Float64, "DOUBLE".to_string()),
        "date" => (DataType::Date32, "DATE".to_string()),
        "timestamp" => (
            DataType::Timestamp(TimeUnit::Millisecond, None),
            "TIMESTAMP".to_string(),
        ),
        "char" => (DataType::Utf8, "CHAR".to_string()),
        // Hive `string` and `varchar` both surface as VARCHAR in the query path.
        "varchar" | "string" => (DataType::Utf8, "VARCHAR".to_string()),
        "binary" | "varbinary" => (DataType::Binary, "VARBINARY".to_string()),
        "decimal" => {
            let (precision, scale) = parse_decimal_params(lower.as_str()).unwrap_or((38, 0));
            (
                DataType::Decimal128(precision, scale),
                format!("DECIMAL({precision},{scale})"),
            )
        }
        // Complex and otherwise-unhandled types are surfaced as Utf8, matching
        // the query (`GetQueryResults`) path, which serializes them as JSON
        // strings. The type name retains the raw Glue spelling (uppercased).
        _ => (DataType::Utf8, raw.trim().to_ascii_uppercase()),
    }
}

/// Parse the precision and scale out of a Hive `decimal(p,s)` type string.
fn parse_decimal_params(lower: &str) -> Option<(u8, i8)> {
    let start = lower.find('(')?;
    let end = lower.find(')')?;
    let inner = lower.get(start + 1..end)?;
    let mut parts = inner.split(',');
    let precision = parts.next()?.trim().parse::<u8>().ok()?;
    // Hive/Glue allows `decimal(p)` with an implicit scale of 0.
    let scale = match parts.next() {
        Some(s) => s.trim().parse::<i8>().ok()?,
        None => 0,
    };
    Some((precision, scale))
}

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
                .work_group(&self.state.connection_configuration.work_group)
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
                .catalog_name(&self.state.connection_configuration.catalog)
                .database_name(schema)
                .work_group(&self.state.connection_configuration.work_group)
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
        let mut builder = driverbase::InfoBuilder::new();

        let requested = |code: InfoCode| codes.as_ref().is_none_or(|c| c.contains(&code));

        if requested(InfoCode::VendorName) {
            builder.add_string(adbc_core::constants::ADBC_INFO_VENDOR_NAME, "Amazon Athena");
        }
        if requested(InfoCode::VendorVersion) {
            builder.add_string(
                adbc_core::constants::ADBC_INFO_VENDOR_VERSION,
                self.state.engine.version_string(),
            );
        }
        if requested(InfoCode::DriverName) {
            builder.add_string(
                adbc_core::constants::ADBC_INFO_DRIVER_NAME,
                "ADBC Driver Foundry Driver for Amazon Athena",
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
            self.state.glue_client.clone(),
            self.state.rt.handle().clone(),
            self.state.connection_configuration.work_group.clone(),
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
        catalog: Option<&str>,
        db_schema: Option<&str>,
        table_name: &str,
    ) -> Result<Schema> {
        let catalog = catalog.unwrap_or(&self.state.connection_configuration.catalog);
        let db_schema = db_schema.unwrap_or(&self.state.connection_configuration.schema);

        let metadata = self.state.rt.block_on(async {
            self.state
                .client
                .get_table_metadata()
                .catalog_name(catalog)
                .database_name(db_schema)
                .table_name(table_name)
                .work_group(&self.state.connection_configuration.work_group)
                .send()
                .await
                .map_err(|e| {
                    use aws_sdk_athena::operation::get_table_metadata::GetTableMetadataError;
                    match e.as_service_error() {
                        // A missing catalog, database, or table all surface as
                        // one of these; ADBC expects NOT_FOUND for a missing
                        // table.
                        Some(
                            GetTableMetadataError::InvalidRequestException(_)
                            | GetTableMetadataError::MetadataException(_),
                        ) => ErrorHelper::not_found()
                            .context("get table schema")
                            .message(format!(
                                "table {catalog}.{db_schema}.{table_name} not found"
                            ))
                            .to_adbc(),
                        _ => ErrorHelper::from_aws(e)
                            .context("get table schema")
                            .to_adbc(),
                    }
                })
        })?;

        let table_metadata = metadata.table_metadata().ok_or_else(|| {
            ErrorHelper::not_found()
                .context("get table schema")
                .message(format!(
                    "table {catalog}.{db_schema}.{table_name} not found"
                ))
                .to_adbc()
        })?;

        let fields: Vec<Field> = table_metadata
            .columns()
            .iter()
            .map(|col| {
                let (data_type, type_name) = glue_type_to_arrow(col.r#type().unwrap_or("string"));
                let mut meta = HashMap::new();
                meta.insert("ATHENA:type".to_string(), type_name);
                Field::new(col.name(), data_type, true).with_metadata(meta)
            })
            .collect();

        Ok(Schema::new(fields))
    }

    fn get_table_types(&self) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        let schema = adbc_core::schemas::GET_TABLE_TYPES_SCHEMA.clone();
        let types = StringArray::from(vec![
            crate::get_objects::TABLE_TYPE,
            crate::get_objects::VIEW_TYPE,
        ]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(types)]).map_err(|e| {
            ErrorHelper::internal(driverbase::location!())
                .context("build table types result")
                .message(format!("{e}"))
                .to_adbc()
        })?;
        Ok(Box::new(crate::batch_reader::SingleBatchReader::new(batch)))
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
        let reader = crate::batch_reader::AthenaBatchReader::try_new(
            self.state.client.clone(),
            desc.query_id,
            self.state.rt.handle().clone(),
            self.state.connection_configuration.read_batch_rows,
            self.state
                .engine
                .result_decoding(ResultStorage::CustomerBucket),
            CancellationToken::new(),
        )?;
        Ok(Box::new(reader))
    }
}

impl Optionable for AthenaConnection {
    type Option = OptionConnection;

    fn set_option(&mut self, key: Self::Option, value: OptionValue) -> Result<()> {
        match &key {
            OptionConnection::CurrentCatalog => {
                let catalog = ErrorHelper::option_as_string(&key, &value)?.to_string();
                self.validate_catalog(&catalog)?;
                self.state.connection_configuration.catalog = catalog;
                Ok(())
            }
            OptionConnection::CurrentSchema => {
                let schema = ErrorHelper::option_as_string(&key, &value)?.to_string();
                self.validate_schema(&schema)?;
                self.state.connection_configuration.schema = schema;
                Ok(())
            }
            OptionConnection::Other(k) if self.state.try_set_option(k.as_str(), &value)? => Ok(()),
            _ => Err(ErrorHelper::set_unknown_option(&key).to_adbc()),
        }
    }

    fn get_option_string(&self, key: Self::Option) -> Result<String> {
        match &key {
            OptionConnection::CurrentCatalog => {
                Ok(self.state.connection_configuration.catalog.clone())
            }
            OptionConnection::CurrentSchema => {
                Ok(self.state.connection_configuration.schema.clone())
            }
            OptionConnection::Other(k) => self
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
    use crate::state::ConnectionConfiguration;
    use arrow_schema::{DataType, TimeUnit};
    use aws_sdk_athena::Client;
    use aws_sdk_athena::operation::get_table_metadata::GetTableMetadataOutput;
    use aws_sdk_athena::types::{Column, TableMetadata};
    use aws_smithy_mocks::{RuleMode, mock, mock_client};
    use googletest::prelude::*;
    use rstest::rstest;

    fn table_schema_field(engine: &str, glue_type: Option<&'static str>) -> Field {
        let table_metadata = mock!(Client::get_table_metadata).then_output(move || {
            let column = Column::builder()
                .name("c")
                .set_type(glue_type.map(str::to_string))
                .build()
                .expect("column fixture");
            let table = TableMetadata::builder()
                .name("t")
                .columns(column)
                .build()
                .expect("table fixture");
            GetTableMetadataOutput::builder()
                .table_metadata(table)
                .build()
        });
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("test runtime");
        let connection = AthenaConnection::new(AthenaState {
            rt: Arc::new(rt),
            client: mock_client!(aws_sdk_athena, RuleMode::Sequential, &[&table_metadata]),
            glue_client: mock_client!(aws_sdk_glue, RuleMode::Sequential, &[]),
            connection_configuration: ConnectionConfiguration::default(),
            engine: EngineProfile::from_version_string(engine)
                .expect("a known engine version is not recognized"),
            result_stream: None,
        });
        connection
            .get_table_schema(None, None, "t")
            .map(|schema| schema.field(0).clone())
            .expect("get_table_schema")
    }

    fn field_with_athena_type(data_type: DataType, athena_type: &str) -> Field {
        Field::new("c", data_type, true).with_metadata(HashMap::from([(
            "ATHENA:type".to_string(),
            athena_type.to_string(),
        )]))
    }

    mod get_table_schema {
        use super::*;

        #[rstest]
        #[case::int("int", field_with_athena_type(DataType::Int32, "INTEGER"))]
        #[case::integer("integer", field_with_athena_type(DataType::Int32, "INTEGER"))]
        #[case::float("float", field_with_athena_type(DataType::Float32, "FLOAT"))]
        #[case::real("real", field_with_athena_type(DataType::Float32, "FLOAT"))]
        #[case::string("string", field_with_athena_type(DataType::Utf8, "VARCHAR"))]
        #[case::sized_varchar("varchar(255)", field_with_athena_type(DataType::Utf8, "VARCHAR"))]
        #[case::sized_char("char(3)", field_with_athena_type(DataType::Utf8, "CHAR"))]
        #[case::binary("binary", field_with_athena_type(DataType::Binary, "VARBINARY"))]
        #[case::varbinary("varbinary", field_with_athena_type(DataType::Binary, "VARBINARY"))]
        #[case::timestamp(
            "timestamp",
            field_with_athena_type(DataType::Timestamp(TimeUnit::Millisecond, None), "TIMESTAMP")
        )]
        #[case::decimal(
            "decimal(10,2)",
            field_with_athena_type(DataType::Decimal128(10, 2), "DECIMAL(10,2)")
        )]
        #[case::spaced_decimal(
            "decimal(18, 3)",
            field_with_athena_type(DataType::Decimal128(18, 3), "DECIMAL(18,3)")
        )]
        #[case::decimal_without_scale(
            "decimal(10)",
            field_with_athena_type(DataType::Decimal128(10, 0), "DECIMAL(10,0)")
        )]
        #[case::bare_decimal(
            "decimal",
            field_with_athena_type(DataType::Decimal128(38, 0), "DECIMAL(38,0)")
        )]
        #[case::empty_precision(
            "decimal(,2)",
            field_with_athena_type(DataType::Decimal128(38, 0), "DECIMAL(38,0)")
        )]
        #[case::unclosed_decimal(
            "decimal(10,2",
            field_with_athena_type(DataType::Decimal128(38, 0), "DECIMAL(38,0)")
        )]
        #[case::upper_case(
            "DECIMAL(10,2)",
            field_with_athena_type(DataType::Decimal128(10, 2), "DECIMAL(10,2)")
        )]
        #[case::surrounding_space(" Int ", field_with_athena_type(DataType::Int32, "INTEGER"))]
        #[case::array("array<int>", field_with_athena_type(DataType::Utf8, "ARRAY<INT>"))]
        #[case::nested_array(
            "array<struct<a:int>>",
            field_with_athena_type(DataType::Utf8, "ARRAY<STRUCT<A:INT>>")
        )]
        #[case::map(
            "map<string,int>",
            field_with_athena_type(DataType::Utf8, "MAP<STRING,INT>")
        )]
        #[case::struct_with_decimal(
            "struct<a:decimal(10,2)>",
            field_with_athena_type(DataType::Utf8, "STRUCT<A:DECIMAL(10,2)>")
        )]
        fn test_maps_a_glue_type_name_to_its_arrow_field_on_engine_version_3(
            #[case] glue_type: &'static str,
            #[case] expected: Field,
        ) {
            assert_that!(
                table_schema_field("Athena engine version 3", Some(glue_type)),
                eq(&expected)
            );
        }

        #[test]
        fn test_maps_a_column_without_a_type_to_varchar() {
            assert_that!(
                table_schema_field("Athena engine version 3", None),
                eq(&field_with_athena_type(DataType::Utf8, "VARCHAR"))
            );
        }
    }
}
