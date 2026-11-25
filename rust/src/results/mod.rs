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

use crate::batch_reader::{AthenaBatchReader, fetch_result_set_schema, fetch_update_count};
use crate::error::ErrorHelper;
use crate::state::{AthenaState, ExecutionMode};
use adbc_core::error::Result;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, RecordBatchReader};
use arrow_schema::{ArrowError, DataType, Schema, SchemaRef};
use driverbase::error::ErrorHelper as _;
use tokio_util::sync::CancellationToken;

pub(crate) mod stream;
pub(crate) mod wkb_from_wkt;

pub(crate) const ATHENA_TYPE: &str = "ATHENA:type";
pub(crate) const ATHENA_TYPE_DETAILS: &str = "ATHENA:type_details";
pub(crate) const ATHENA_TYPE_PRECISION: &str = "ATHENA:type_precision";
pub(crate) const ATHENA_TYPE_SCALE: &str = "ATHENA:type_scale";

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum ResultStorage {
    ManagedResults,
    CustomerBucket,
}

impl ResultStorage {
    pub(crate) fn from_output_location(output_location: Option<&str>) -> Self {
        match output_location {
            Some(_) => ResultStorage::CustomerBucket,
            None => ResultStorage::ManagedResults,
        }
    }
}

pub(crate) trait ResultFetcher {
    fn execution_mode(&self) -> ExecutionMode;

    fn fetch(
        &self,
        state: &AthenaState,
        query_id: &str,
        storage: ResultStorage,
        cancel_token: CancellationToken,
    ) -> Result<Box<dyn RecordBatchReader + Send + 'static>>;

    fn schema(
        &self,
        state: &AthenaState,
        query_id: &str,
        storage: ResultStorage,
        cancel_token: CancellationToken,
    ) -> Result<SchemaRef>;

    fn update_count(
        &self,
        state: &AthenaState,
        query_id: &str,
        cancel_token: CancellationToken,
    ) -> Result<Option<i64>>;
}

pub(crate) struct GetQueryResults;

impl ResultFetcher for GetQueryResults {
    fn execution_mode(&self) -> ExecutionMode {
        ExecutionMode::GetQueryResults
    }

    fn fetch(
        &self,
        state: &AthenaState,
        query_id: &str,
        storage: ResultStorage,
        cancel_token: CancellationToken,
    ) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        Ok(Box::new(AthenaBatchReader::try_new(
            state.client.clone(),
            query_id.to_string(),
            state.rt.handle().clone(),
            state.connection_configuration.read_batch_rows,
            state.engine.result_decoding(storage),
            cancel_token,
        )?))
    }

    fn schema(
        &self,
        state: &AthenaState,
        query_id: &str,
        storage: ResultStorage,
        _cancel_token: CancellationToken,
    ) -> Result<SchemaRef> {
        state.rt.handle().block_on(fetch_result_set_schema(
            &state.client,
            query_id,
            state.engine.result_decoding(storage),
        ))
    }

    fn update_count(
        &self,
        state: &AthenaState,
        query_id: &str,
        _cancel_token: CancellationToken,
    ) -> Result<Option<i64>> {
        state
            .rt
            .handle()
            .block_on(fetch_update_count(&state.client, query_id))
    }
}

pub(crate) struct GetQueryResultStream;

impl ResultFetcher for GetQueryResultStream {
    fn execution_mode(&self) -> ExecutionMode {
        ExecutionMode::GetQueryResultStream
    }

    fn fetch(
        &self,
        state: &AthenaState,
        query_id: &str,
        _storage: ResultStorage,
        cancel_token: CancellationToken,
    ) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        Ok(Box::new(stream::open_result_stream(
            state,
            query_id,
            cancel_token,
        )?))
    }

    fn schema(
        &self,
        state: &AthenaState,
        query_id: &str,
        _storage: ResultStorage,
        cancel_token: CancellationToken,
    ) -> Result<SchemaRef> {
        stream::open_result_stream(state, query_id, cancel_token).map(|reader| reader.schema())
    }

    fn update_count(
        &self,
        state: &AthenaState,
        query_id: &str,
        cancel_token: CancellationToken,
    ) -> Result<Option<i64>> {
        read_update_count(stream::open_result_stream(state, query_id, cancel_token)?)
    }
}

pub(crate) fn select_fetcher(
    state: &AthenaState,
    storage: ResultStorage,
) -> &'static dyn ResultFetcher {
    match state.connection_configuration.execution_mode {
        ExecutionMode::GetQueryResultStream => &GetQueryResultStream,
        ExecutionMode::GetQueryResults => &GetQueryResults,
        ExecutionMode::Auto => state.engine.result_routing().auto_fetcher(storage),
    }
}

const NO_RESULTS_SUBSTATEMENT_TYPES: &[&str] = &[
    "CREATE_TABLE_AS_SELECT",
    "INSERT",
    "DELETE",
    "UPDATE",
    "MERGE",
    "CREATE_MATERIALIZED_VIEW",
    "REFRESH_MATERIALIZED_VIEW",
    "DROP_MATERIALIZED_VIEW",
    "PREPARE",
    "DEALLOCATE",
    "UNLOAD",
    "OPTIMIZE_COMPACT",
    "OPTIMIZE_REWRITE",
    "VACUUM_TABLE",
    "ALTER_TABLE_RENAME",
    "COPY_TO",
    "COPY_FROM",
    "LOAD_DATA",
    "INSERT_OVERWRITE_DIRECTORY",
    "DELTA_VACUUM",
    "DELTA_OPTIMIZE",
    "DELTA_REORG",
    "HUDI_COMPACTION_TABLE",
    "HUDI_COMPACTION_PATH",
];

pub(crate) fn is_update_count_statement(substatement_type: Option<&str>) -> bool {
    substatement_type.is_some_and(|kind| NO_RESULTS_SUBSTATEMENT_TYPES.contains(&kind))
}

fn has_count_column(schema: &Schema) -> bool {
    schema.fields().len() == 1
        && schema.field(0).name() == "Count"
        && schema.field(0).data_type() == &DataType::Int64
}

fn read_update_count(reader: impl RecordBatchReader) -> Result<Option<i64>> {
    if !has_count_column(&reader.schema()) {
        return Ok(None);
    }
    let mut count = None;
    let mut rows = 0;
    for batch in reader {
        let batch = batch.map_err(read_error)?;
        rows += batch.num_rows();
        if rows > 1 {
            return Err(ErrorHelper::invalid_data()
                .context("read the update count")
                .message("the Count result has more than one row")
                .to_adbc());
        }
        if batch.num_rows() == 0 {
            continue;
        }
        count = batch
            .column(0)
            .as_primitive_opt::<Int64Type>()
            .filter(|values| !values.is_null(0))
            .map(|values| values.value(0));
    }
    Ok(count)
}

fn read_error(e: ArrowError) -> adbc_core::error::Error {
    let arrow = match e {
        ArrowError::ExternalError(source) => match source.downcast::<adbc_core::error::Error>() {
            Ok(driver) => return *driver,
            Err(source) => ArrowError::ExternalError(source),
        },
        other => other,
    };
    ErrorHelper::io()
        .context("read the update count")
        .message(arrow.to_string())
        .to_adbc()
}

#[cfg(test)]
mod tests {
    use super::*;
    use adbc_core::error::{Error, Status};
    use arrow_array::RecordBatchIterator;
    use arrow_schema::{DataType, Field, Schema};
    use googletest::prelude::*;
    use rstest::rstest;
    use std::sync::Arc;

    #[rstest]
    #[case::driver_error(
        ArrowError::ExternalError(Box::new(Error::with_message_and_status(
            "cancelled",
            Status::Cancelled
        ))),
        Status::Cancelled
    )]
    #[case::arrow_error(ArrowError::IpcError("truncated".to_string()), Status::IO)]
    fn test_reports_a_failed_read_with_the_status_of_its_cause(
        #[case] failure: ArrowError,
        #[case] expected: Status,
    ) {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "Count",
            DataType::Int64,
            true,
        )]));
        let reader = RecordBatchIterator::new(vec![Err(failure)], schema);

        let count = read_update_count(reader);

        assert_that!(count, err(field!(&Error.status, eq(expected))));
    }
}
