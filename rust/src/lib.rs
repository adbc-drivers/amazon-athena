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

mod auth;
mod backoff;
mod batch_reader;
mod column_types;
mod connection;
mod database;
mod driver;
mod engine;
mod error;
mod get_objects;
mod partition;
mod results;
mod sql;
mod state;
mod statement;

use adbc_ffi::export_driver;
use std::sync::OnceLock;

export_driver!(AdbcDriverAthenaInit, driver::AthenaDriver);

static TRACING_INIT: OnceLock<()> = OnceLock::new();

/// Initialize the tracing subscriber if `ADBC_DRIVER_ATHENA_LOG_LEVEL` is
/// set to `debug` or `trace`. Emits structured logs to stderr. Safe to call
/// multiple times — initialization happens at most once.
pub(crate) fn init_tracing() {
    TRACING_INIT.get_or_init(|| {
        let level = std::env::var("ADBC_DRIVER_ATHENA_LOG_LEVEL")
            .unwrap_or_default()
            .to_lowercase();
        if level == "debug" || level == "trace" {
            let filter = tracing_subscriber::EnvFilter::new(format!("adbc_driver_athena={level}"));
            let _ = tracing_subscriber::fmt()
                .with_ansi(false)
                .with_env_filter(filter)
                .with_writer(std::io::stderr)
                .try_init();
        }
    });
}
