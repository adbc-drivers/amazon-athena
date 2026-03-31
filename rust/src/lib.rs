// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

mod batch_reader;
mod connection;
mod database;
mod driver;
mod error;
mod get_objects;
mod statement;

use adbc_ffi::export_driver;

export_driver!(AdbcDriverAthenaInit, driver::AdbcDriver);
