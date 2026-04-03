// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

use std::sync::Arc;
use tokio::runtime::Runtime;

/// Common state shared between a connection and the statements it creates.
///
/// All fields are cheap to clone: the AWS SDK clients use internal `Arc`
/// handles, and the runtime is wrapped in `Arc` so every clone shares the
/// same tokio `Runtime`.
#[derive(Clone)]
pub(crate) struct AthenaState {
    pub(crate) rt: Arc<Runtime>,
    pub(crate) client: aws_sdk_athena::Client,
    pub(crate) s3_client: aws_sdk_s3::Client,
    pub(crate) output_location: Option<String>,
}
