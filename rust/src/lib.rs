// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

mod backoff;
mod batch_reader;
mod connection;
mod database;
mod driver;
mod error;
mod get_objects;
mod parquet_reader;
mod partition;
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
