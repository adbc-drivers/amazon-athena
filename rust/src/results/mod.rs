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

use crate::batch_reader::{AthenaBatchReader, fetch_result_set_schema};
use crate::state::{AthenaState, ExecutionMode};
use adbc_core::error::Result;
use arrow_array::RecordBatchReader;
use arrow_schema::SchemaRef;
use tokio_util::sync::CancellationToken;

pub(crate) mod stream;

pub(crate) trait ResultFetcher {
    fn execution_mode(&self) -> ExecutionMode;

    fn fetch(
        &self,
        state: &AthenaState,
        query_id: &str,
        cancel_token: CancellationToken,
    ) -> Result<Box<dyn RecordBatchReader + Send + 'static>>;

    fn schema(
        &self,
        state: &AthenaState,
        query_id: &str,
        cancel_token: CancellationToken,
    ) -> Result<SchemaRef>;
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
        cancel_token: CancellationToken,
    ) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        Ok(Box::new(AthenaBatchReader::try_new(
            state.client.clone(),
            query_id.to_string(),
            state.rt.handle().clone(),
            state.connection_configuration.read_batch_rows,
            cancel_token,
        )?))
    }

    fn schema(
        &self,
        state: &AthenaState,
        query_id: &str,
        _cancel_token: CancellationToken,
    ) -> Result<SchemaRef> {
        state
            .rt
            .handle()
            .block_on(fetch_result_set_schema(&state.client, query_id))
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
        cancel_token: CancellationToken,
    ) -> Result<SchemaRef> {
        stream::open_result_stream(state, query_id, cancel_token).map(|reader| reader.schema())
    }
}

pub(crate) fn select_fetcher(
    state: &AthenaState,
    output_location: Option<&str>,
) -> &'static dyn ResultFetcher {
    match state.connection_configuration.execution_mode {
        ExecutionMode::GetQueryResultStream => &GetQueryResultStream,
        ExecutionMode::GetQueryResults | ExecutionMode::UnloadParquet => &GetQueryResults,
        ExecutionMode::Auto => state.engine.result_routing().auto_fetcher(output_location),
    }
}
