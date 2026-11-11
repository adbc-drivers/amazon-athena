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

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum ResultFetcher {
    GetQueryResults,
    GetQueryResultStream,
}

pub(crate) fn select_fetcher(state: &AthenaState, output_location: Option<&str>) -> ResultFetcher {
    match state.connection_configuration.execution_mode {
        ExecutionMode::GetQueryResultStream => ResultFetcher::GetQueryResultStream,
        ExecutionMode::GetQueryResults | ExecutionMode::UnloadParquet => {
            ResultFetcher::GetQueryResults
        }
        ExecutionMode::Auto => state.engine.result_routing().auto_fetcher(output_location),
    }
}

impl ResultFetcher {
    pub(crate) fn execution_mode(self) -> ExecutionMode {
        match self {
            Self::GetQueryResults => ExecutionMode::GetQueryResults,
            Self::GetQueryResultStream => ExecutionMode::GetQueryResultStream,
        }
    }

    pub(crate) fn fetch(
        self,
        state: &AthenaState,
        query_id: &str,
        cancel_token: CancellationToken,
    ) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        match self {
            Self::GetQueryResults => Ok(Box::new(AthenaBatchReader::try_new(
                state.client.clone(),
                query_id.to_string(),
                state.rt.handle().clone(),
                state.connection_configuration.read_batch_rows,
                cancel_token,
            )?)),
            Self::GetQueryResultStream => Ok(Box::new(stream::open_result_stream(
                state,
                query_id,
                cancel_token,
            )?)),
        }
    }

    pub(crate) fn schema(
        self,
        state: &AthenaState,
        query_id: &str,
        cancel_token: CancellationToken,
    ) -> Result<SchemaRef> {
        match self {
            Self::GetQueryResults => state
                .rt
                .handle()
                .block_on(fetch_result_set_schema(&state.client, query_id)),
            Self::GetQueryResultStream => stream::open_result_stream(state, query_id, cancel_token)
                .map(|reader| reader.schema()),
        }
    }
}
