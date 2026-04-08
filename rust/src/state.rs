// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

use crate::error::ErrorHelper;
use adbc_core::error::Result;
use adbc_core::options::OptionValue;
use driverbase::error::ErrorHelper as _;
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use std::sync::Arc;
use tokio::runtime::Runtime;

/// How SELECT results are fetched from Athena.
#[derive(Clone, Default, PartialEq)]
pub(crate) enum ExecutionMode {
    /// Retrieve results page-by-page via `GetQueryResults`.
    GetQueryResults,
    /// Wrap SELECT in UNLOAD, write Parquet to S3, read it back (the default).
    #[default]
    UnloadParquet,
}

/// Common state shared between a connection and the statements it creates.
///
/// All fields are cheap to clone: the AWS SDK clients use internal `Arc`
/// handles, and the runtime is wrapped in `Arc` so every clone shares the
/// same tokio `Runtime`.
#[derive(Clone)]
pub(crate) struct AthenaState {
    pub(crate) rt: Arc<Runtime>,
    pub(crate) client: aws_sdk_athena::Client,
    // TODO (Approach C): consolidate all S3 operations onto ObjectStore,
    // eliminating aws_sdk_s3::Client from AthenaState entirely.
    pub(crate) s3_client: aws_sdk_s3::Client,
    pub(crate) output_location: Option<String>,
    pub(crate) ingest_location: Option<String>,
    pub(crate) ingest_staging_location: Option<String>,
    pub(crate) execution_mode: ExecutionMode,
    pub(crate) workgroup: String,
    // Credential fields used by build_object_store:
    pub(crate) aws_region: Option<String>,
    pub(crate) aws_access_key_id: Option<String>,
    pub(crate) aws_secret_access_key: Option<String>,
    pub(crate) aws_session_token: Option<String>,
}

/// Validate an S3 URI for a named option.
pub(crate) fn validate_s3_location(option_name: &str, value: &str) -> Result<()> {
    if !value.starts_with("s3://") {
        return Err(ErrorHelper::invalid_argument()
            .context(format!("set {option_name}"))
            .message("value must start with s3://")
            .to_adbc());
    }
    Ok(())
}

/// Validate a value for `athena.output_location`.
pub(crate) fn validate_output_location(value: &str) -> Result<()> {
    validate_s3_location("athena.output_location", value)
}

/// Parse `athena.statement.execution_mode` from a string value.
pub(crate) fn parse_execution_mode(v: &str) -> Result<ExecutionMode> {
    match v.to_lowercase().as_str() {
        "getqueryresults" => Ok(ExecutionMode::GetQueryResults),
        "unload_parquet" => Ok(ExecutionMode::UnloadParquet),
        _ => Err(ErrorHelper::invalid_argument()
            .context("set athena.statement.execution_mode")
            .message("value must be \"getqueryresults\" or \"unload_parquet\"")
            .to_adbc()),
    }
}

impl AthenaState {
    /// Try to handle a driver-specific option. Returns `Ok(true)` if the option
    /// was recognised and applied, `Ok(false)` if the caller should keep looking,
    /// or an error if the key is recognised but the value is invalid.
    pub(crate) fn try_set_option(&mut self, key: &str, value: &OptionValue) -> Result<bool> {
        match key {
            "athena.output_location" => {
                let v = ErrorHelper::option_as_string(&key, value)?;
                validate_output_location(v)?;
                self.output_location = Some(v.to_string());
                Ok(true)
            }
            "athena.ingest.location" => {
                let v = ErrorHelper::option_as_string(&key, value)?;
                validate_s3_location("athena.ingest.location", v)?;
                self.ingest_location = Some(v.to_string());
                Ok(true)
            }
            "athena.ingest.staging_location" => {
                let v = ErrorHelper::option_as_string(&key, value)?;
                validate_s3_location("athena.ingest.staging_location", v)?;
                self.ingest_staging_location = Some(v.to_string());
                Ok(true)
            }
            "athena.statement.execution_mode" => {
                let v = ErrorHelper::option_as_string(&key, value)?;
                self.execution_mode = parse_execution_mode(v)?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// Try to retrieve a driver-specific string option. Returns `Some(Ok(value))`
    /// if the option is recognised and has a value set, `None` otherwise (so the
    /// caller can fall through to its own unknown-option error).
    pub(crate) fn try_get_option(&self, key: &str) -> Option<Result<String>> {
        match key {
            "athena.output_location" => self.output_location.clone().map(Ok),
            "athena.ingest.location" => self.ingest_location.clone().map(Ok),
            "athena.ingest.staging_location" => self.ingest_staging_location.clone().map(Ok),
            "athena.statement.execution_mode" => Some(Ok(match self.execution_mode {
                ExecutionMode::GetQueryResults => "getqueryresults".to_string(),
                ExecutionMode::UnloadParquet => "unload_parquet".to_string(),
            })),
            "athena.workgroup" => Some(Ok(self.workgroup.clone())),
            _ => None,
        }
    }

    /// Build an ObjectStore for the given S3 bucket, starting from environment
    /// variables and applying any explicitly configured credential options on top.
    ///
    /// Note: `athena.aws.profile` is not forwarded here because `object_store` 0.11's
    /// `AmazonS3Builder` has no named-profile API. When no explicit credentials are set,
    /// `from_env()` still honours the `AWS_PROFILE` environment variable.
    pub(crate) fn build_object_store(
        &self,
        bucket: &str,
    ) -> Result<Arc<dyn ObjectStore>> {
        let mut builder = AmazonS3Builder::from_env().with_bucket_name(bucket);
        if let Some(region) = &self.aws_region {
            builder = builder.with_region(region);
        }
        if let Some(key_id) = &self.aws_access_key_id {
            builder = builder.with_access_key_id(key_id);
        }
        if let Some(secret) = &self.aws_secret_access_key {
            builder = builder.with_secret_access_key(secret);
        }
        if let Some(token) = &self.aws_session_token {
            builder = builder.with_token(token);
        }
        let store = builder.build().map_err(|e| {
            ErrorHelper::io()
                .context("build S3 object store")
                .message(format!("{e}"))
                .to_adbc()
        })?;
        Ok(Arc::new(store))
    }
}
