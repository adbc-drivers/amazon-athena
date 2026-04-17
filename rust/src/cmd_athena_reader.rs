// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

#![allow(dead_code)]
#![allow(unused_variables)]

use std::sync::Arc;

use object_store::aws::AmazonS3Builder;
use tokio::runtime::Runtime;

mod backoff;
mod error;
mod parquet_reader;
mod state;

// Helper to be able to benchmark just reading an UNLOADed dataset
pub fn main() {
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
    {
        let reader = parquet_reader::AthenaParquetReader::try_new(
            store,
            runtime.handle().clone(),
            "s3://columnar-lidavidm-athena-test/unload-scan-test.csv",
            16,
            16384,
            false,
        )
        .expect("create reader");

        for maybe_batch in reader {
            let batch = maybe_batch.expect("read batch");
            println!("Read batch with {} rows", batch.num_rows());
        }
        // Force drop here
    }
    println!("Elapsed: {:.2?}", start.elapsed());
}
