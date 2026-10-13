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

use std::sync::Arc;

use object_store::aws::AmazonS3Builder;
use tokio::runtime::Runtime;

mod backoff;
mod error;
mod parquet_reader;
mod state;

struct Args {
    #[arg(short, long, default_value_t = 16)]
    parallelism: usize,
    #[arg(short, long, default_value_t = 16384)]
    batch_size: usize,
}

// Helper to be able to benchmark just reading an UNLOADed dataset
pub fn main() {
    let args = Args::parse();
    let runtime = Runtime::new().expect("create runtime");

    let (aws_config, credentials_provider) = {
        let mut builder = aws_config::defaults(aws_config::BehaviorVersion::latest());
        builder = builder.identity_cache(
            aws_sdk_s3::config::IdentityCache::lazy()
                .load_timeout(std::time::Duration::from_secs(30))
                .build(),
        );
        let config = runtime.block_on(builder.load());
        let credentials_provider = config.credentials_provider().clone();
        (config, credentials_provider)
    };

    let store = {
        let mut builder =
            AmazonS3Builder::from_env().with_bucket_name("columnar-lidavidm-athena-test");
        if let Some(creds) = credentials_provider {
            builder = builder.with_credentials(Arc::new(state::SdkCredentialProvider::new(creds)));
        }
        let store = builder.build().expect("build store");
        Arc::new(store)
    };

    let start = std::time::Instant::now();
    let mut total_rows = 0;
    {
        let reader = parquet_reader::AthenaParquetReader::try_new(
            store,
            runtime.handle().clone(),
            "s3://columnar-lidavidm-athena-test/unload-scan-test.csv",
            args.parallelism,
            args.batch_size,
            None,
            tokio_util::sync::CancellationToken::new(),
        )
        .expect("create reader");

        for maybe_batch in reader {
            let batch = maybe_batch.expect("read batch");
            total_rows += batch.num_rows();
        }
        // Force drop here
    }
    println!("{total_rows} rows in {:.2?}", start.elapsed());
}
