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

use crate::results::{GetQueryResultStream, GetQueryResults, ResultFetcher};
use crate::state::ExecutionMode;

pub(crate) struct ResultRouting {
    supported_modes: &'static [ExecutionMode],
}

impl ResultRouting {
    pub(crate) fn supported_modes(&self) -> &'static [ExecutionMode] {
        self.supported_modes
    }

    pub(crate) fn supports(&self, mode: ExecutionMode) -> bool {
        self.supported_modes.contains(&mode)
    }

    pub(crate) fn auto_fetcher(&self, output_location: Option<&str>) -> &'static dyn ResultFetcher {
        if output_location.is_none() && self.supports(ExecutionMode::GetQueryResultStream) {
            &GetQueryResultStream
        } else {
            &GetQueryResults
        }
    }
}

pub(super) static TRINO_ROUTING: ResultRouting = ResultRouting {
    supported_modes: &[
        ExecutionMode::Auto,
        ExecutionMode::GetQueryResults,
        ExecutionMode::UnloadParquet,
    ],
};

pub(super) static DUCKDB_ROUTING: ResultRouting = ResultRouting {
    supported_modes: &[
        ExecutionMode::Auto,
        ExecutionMode::GetQueryResults,
        ExecutionMode::GetQueryResultStream,
        ExecutionMode::UnloadParquet,
    ],
};
