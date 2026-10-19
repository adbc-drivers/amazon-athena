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

#![allow(dead_code)]
#![allow(unused_variables)]

use adbc_core::error::Result;
use adbc_core::options::{OptionDatabase, OptionValue};
use adbc_core::{Connection, Database, Driver, Statement};
use clap::Parser;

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

// Referenced as crate::init_tracing by the driver modules.
fn init_tracing() {}

#[derive(Parser)]
struct Args {
    query_string: String,
    #[arg(short, long)]
    work_group: Option<String>,
    #[arg(short, long)]
    profile_name: Option<String>,
    #[arg(short, long)]
    region: Option<String>,
    #[arg(short, long)]
    endpoint: Option<String>,
}

/// Helper that runs an Athena query
pub fn main() -> Result<()> {
    let args = Args::parse();
    let query_string = args.query_string.clone();

    let mut driver = driver::AthenaDriver::default();
    let database = driver.new_database_with_opts(args_to_opts(args))?;
    let mut connection = database.new_connection()?;
    let mut statement = connection.new_statement()?;
    statement.set_sql_query(&query_string)?;
    let result = statement.execute()?;

    let batches = result.collect::<std::result::Result<Vec<_>, _>>()?;
    arrow_cast::pretty::print_batches(&batches)?;

    Ok(())
}

fn args_to_opts(args: Args) -> Vec<(OptionDatabase, OptionValue)> {
    let mut opts = Vec::new();
    if let Some(work_group) = args.work_group {
        opts.push((
            OptionDatabase::Other("athena.work_group".to_string()),
            OptionValue::String(work_group),
        ));
    }
    if let Some(profile_name) = args.profile_name {
        opts.push((
            OptionDatabase::Other("athena.auth_type".to_string()),
            OptionValue::String("profile".to_string()),
        ));
        opts.push((
            OptionDatabase::Other("athena.aws.profile".to_string()),
            OptionValue::String(profile_name),
        ));
    }
    if let Some(region) = args.region {
        opts.push((
            OptionDatabase::Other("athena.region".to_string()),
            OptionValue::String(region),
        ));
    }
    if let Some(endpoint) = args.endpoint {
        opts.push((
            OptionDatabase::Other("athena.athena_endpoint".to_string()),
            OptionValue::String(endpoint),
        ));
    }
    opts
}
