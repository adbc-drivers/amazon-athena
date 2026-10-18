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

use crate::error::ErrorHelper;
use adbc_core::error::Result;
use adbc_core::options::OptionValue;
use async_trait::async_trait;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use driverbase::error::ErrorHelper as _;
use object_store::CredentialProvider;
use object_store::ObjectStore;
use object_store::aws::{AmazonS3Builder, AwsCredential};
use std::sync::Arc;
use tokio::runtime::Runtime;

/// Bridges an AWS SDK [`SharedCredentialsProvider`] into the
/// [`CredentialProvider`] interface required by `object_store`.
#[derive(Debug)]
pub(crate) struct SdkCredentialProvider {
    inner: SharedCredentialsProvider,
}

impl SdkCredentialProvider {
    pub(crate) fn new(inner: SharedCredentialsProvider) -> Self {
        Self { inner }
    }
}

#[async_trait]
impl CredentialProvider for SdkCredentialProvider {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<Self::Credential>> {
        let creds =
            self.inner
                .provide_credentials()
                .await
                .map_err(|e| object_store::Error::Generic {
                    store: "S3",
                    source: Box::new(e),
                })?;
        Ok(Arc::new(AwsCredential {
            key_id: creds.access_key_id().to_string(),
            secret_key: creds.secret_access_key().to_string(),
            token: creds.session_token().map(ToString::to_string),
        }))
    }
}

/// How SELECT results are fetched from Athena.
#[derive(Clone, Default, PartialEq)]
pub(crate) enum ExecutionMode {
    /// Retrieve results page-by-page via `GetQueryResults` (the default).
    #[default]
    GetQueryResults,
    /// Wrap SELECT in UNLOAD, write Parquet to S3, read it back.
    UnloadParquet,
}

/// How AWS credentials are resolved for the connection.
#[derive(Clone, Copy, Default, PartialEq)]
pub(crate) enum AuthType {
    /// Use the default AWS credential provider chain (env vars, instance
    /// profile, SSO, ECS task role, etc.). This is the default.
    #[default]
    Iam,
    /// Use static credentials from `athena.aws.access_key_id` /
    /// `athena.aws.secret_access_key` (plus optional session token).
    AccessKey,
    /// Use a named shared-config profile from `athena.aws.profile`.
    Profile,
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
    /// Glue data catalog used as the query execution context. Per-connection
    /// copy so `SetCurrentCatalog` on one connection does not affect others.
    pub(crate) catalog: String,
    /// Glue database (schema) used as the query execution context.
    pub(crate) schema: String,
    /// Arrow record batch size for Parquet reads; also used as the API page
    /// size for `GetQueryResults` (clamped to 1000, Athena's maximum).
    pub(crate) read_batch_rows: u32,
    /// DataFusion target_partitions for the UNLOAD/Parquet path.
    pub(crate) unload_reader_target_partitions: usize,
    pub(crate) reuse_results: bool,
    pub(crate) reuse_results_max_age_minutes: Option<i32>,
    /// Initial delay in milliseconds between query-status polls while waiting
    /// for a query to finish. The delay grows geometrically (1.25x) up to
    /// `poll_max_interval_ms`.
    pub(crate) poll_initial_interval_ms: u64,
    /// Maximum delay in milliseconds between query-status polls.
    pub(crate) poll_max_interval_ms: u64,
    // Credential fields used by build_object_store:
    pub(crate) aws_region: Option<String>,
    pub(crate) aws_credentials: Option<SharedCredentialsProvider>,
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

/// Parse `athena.auth_type` from a string value. An empty value is treated as
/// the default (`iam`), matching the Go driver.
pub(crate) fn parse_auth_type(v: &str) -> Result<AuthType> {
    match v {
        "iam" | "" => Ok(AuthType::Iam),
        "access_key" => Ok(AuthType::AccessKey),
        "profile" => Ok(AuthType::Profile),
        _ => Err(ErrorHelper::invalid_argument()
            .context("set athena.auth_type")
            .message("value must be \"iam\", \"access_key\", or \"profile\"")
            .to_adbc()),
    }
}

/// Validate `athena.statement.poll.initial_interval_ms` (milliseconds). The
/// initial inter-poll delay must be a positive, modest value; an upper bound of
/// one minute guards against pathological configurations.
pub(crate) fn validate_poll_initial_interval_ms(n: i64) -> Result<u64> {
    if !(1..=60_000).contains(&n) {
        return Err(ErrorHelper::invalid_argument()
            .context("set athena.statement.poll.initial_interval_ms")
            .message("value must be between 1 and 60000 (inclusive)")
            .to_adbc());
    }
    Ok(n as u64)
}

/// Validate `athena.statement.poll.max_interval_ms` (milliseconds). This is the
/// ceiling the inter-poll delay backs off to; an upper bound of ten minutes
/// guards against pathological configurations.
pub(crate) fn validate_poll_max_interval_ms(n: i64) -> Result<u64> {
    if !(1..=600_000).contains(&n) {
        return Err(ErrorHelper::invalid_argument()
            .context("set athena.statement.poll.max_interval_ms")
            .message("value must be between 1 and 600000 (inclusive)")
            .to_adbc());
    }
    Ok(n as u64)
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
            "athena.statement.read_batch_rows" => {
                let v = ErrorHelper::option_as_string(&key, value)?;
                self.read_batch_rows = v.parse::<u32>().map_err(|e| {
                    ErrorHelper::invalid_argument()
                        .context("set athena.statement.read_batch_rows")
                        .message(format!("{e}"))
                        .to_adbc()
                })?;
                Ok(true)
            }
            "athena.statement.unload_reader.datafusion.target_partitions" => {
                let v = ErrorHelper::option_as_string(&key, value)?;
                self.unload_reader_target_partitions = v.parse::<usize>().map_err(|e| {
                    ErrorHelper::invalid_argument()
                        .context("set athena.statement.unload_reader.datafusion.target_partitions")
                        .message(format!("{e}"))
                        .to_adbc()
                })?;
                Ok(true)
            }
            "athena.query.reuse_results" => {
                self.reuse_results = ErrorHelper::option_as_bool(&key, value)?;
                Ok(true)
            }
            "athena.query.reuse_results.max_age_minutes" => {
                let n = ErrorHelper::option_as_int(&key, value)?;
                if !(1..=10080).contains(&n) {
                    return Err(ErrorHelper::invalid_argument()
                        .context("set athena.query.reuse_results.max_age_minutes")
                        .message("value must be between 1 and 10080 (inclusive)")
                        .to_adbc());
                }
                self.reuse_results_max_age_minutes = Some(n as i32);
                Ok(true)
            }
            "athena.statement.poll.initial_interval_ms" => {
                let n = ErrorHelper::option_as_int(&key, value)?;
                self.poll_initial_interval_ms = validate_poll_initial_interval_ms(n)?;
                Ok(true)
            }
            "athena.statement.poll.max_interval_ms" => {
                let n = ErrorHelper::option_as_int(&key, value)?;
                self.poll_max_interval_ms = validate_poll_max_interval_ms(n)?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// Try to retrieve a driver-specific string option. Returns `Some(Ok(value))`
    /// if the option is recognised and has a value set, `None` otherwise (so the
    /// caller can fall through to its own unknown-option error).
    pub(crate) fn try_get_option(&self, key: &str) -> Option<Result<String>> {
        // TODO(lidavidm): implement generic converter for OptionValue in
        // driverbase so we don't have to stringify here
        match key {
            "athena.output_location" => self.output_location.clone().map(Ok),
            "athena.ingest.location" => self.ingest_location.clone().map(Ok),
            "athena.ingest.staging_location" => self.ingest_staging_location.clone().map(Ok),
            "athena.statement.execution_mode" => Some(Ok(match self.execution_mode {
                ExecutionMode::GetQueryResults => "getqueryresults".to_string(),
                ExecutionMode::UnloadParquet => "unload_parquet".to_string(),
            })),
            "athena.work_group" => Some(Ok(self.workgroup.clone())),
            "athena.catalog" => Some(Ok(self.catalog.clone())),
            "athena.schema" => Some(Ok(self.schema.clone())),
            "athena.statement.read_batch_rows" => Some(Ok(self.read_batch_rows.to_string())),
            "athena.statement.unload_reader.datafusion.target_partitions" => {
                Some(Ok(self.unload_reader_target_partitions.to_string()))
            }
            "athena.query.reuse_results" => Some(Ok(self.reuse_results.to_string())),
            "athena.query.reuse_results.max_age_minutes" => self
                .reuse_results_max_age_minutes
                .map(|v| Ok(v.to_string())),
            "athena.statement.poll.initial_interval_ms" => {
                Some(Ok(self.poll_initial_interval_ms.to_string()))
            }
            "athena.statement.poll.max_interval_ms" => {
                Some(Ok(self.poll_max_interval_ms.to_string()))
            }
            _ => None,
        }
    }

    /// Build an ObjectStore for the given S3 bucket, starting from environment
    /// variables and overriding credentials with the resolved AWS SDK provider.
    ///
    /// Using `from_env()` picks up non-credential env config (custom endpoints,
    /// path-style access, etc.) while `with_credentials()` delegates actual
    /// credential resolution to the SDK provider chain, which honours named
    /// profiles, SSO, IMDS, ECS task roles, and AssumeRole.
    pub(crate) fn build_object_store(&self, bucket: &str) -> Result<Arc<dyn ObjectStore>> {
        let mut builder = AmazonS3Builder::from_env().with_bucket_name(bucket);
        if let Some(region) = &self.aws_region {
            builder = builder.with_region(region);
        }
        if let Some(creds) = &self.aws_credentials {
            builder = builder.with_credentials(Arc::new(SdkCredentialProvider::new(creds.clone())));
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

#[cfg(test)]
mod tests {
    use super::{
        parse_auth_type, parse_execution_mode, validate_poll_initial_interval_ms,
        validate_poll_max_interval_ms, validate_s3_location,
    };

    #[test]
    fn poll_initial_interval_accepts_in_range() {
        assert_eq!(validate_poll_initial_interval_ms(1).unwrap(), 1);
        assert_eq!(validate_poll_initial_interval_ms(100).unwrap(), 100);
        assert_eq!(validate_poll_initial_interval_ms(60_000).unwrap(), 60_000);
    }

    #[test]
    fn poll_initial_interval_rejects_out_of_range() {
        assert!(validate_poll_initial_interval_ms(0).is_err());
        assert!(validate_poll_initial_interval_ms(-1).is_err());
        assert!(validate_poll_initial_interval_ms(60_001).is_err());
    }

    #[test]
    fn poll_max_interval_accepts_in_range() {
        assert_eq!(validate_poll_max_interval_ms(1).unwrap(), 1);
        assert_eq!(validate_poll_max_interval_ms(750).unwrap(), 750);
        assert_eq!(validate_poll_max_interval_ms(600_000).unwrap(), 600_000);
    }

    #[test]
    fn poll_max_interval_rejects_out_of_range() {
        assert!(validate_poll_max_interval_ms(0).is_err());
        assert!(validate_poll_max_interval_ms(-5).is_err());
        assert!(validate_poll_max_interval_ms(600_001).is_err());
    }

    #[test]
    fn auth_type_round_trip_and_rejection() {
        assert!(parse_auth_type("iam").is_ok());
        assert!(parse_auth_type("").is_ok());
        assert!(parse_auth_type("access_key").is_ok());
        assert!(parse_auth_type("profile").is_ok());
        assert!(parse_auth_type("bogus").is_err());
    }

    #[test]
    fn execution_mode_rejection() {
        assert!(parse_execution_mode("getqueryresults").is_ok());
        assert!(parse_execution_mode("unload_parquet").is_ok());
        assert!(parse_execution_mode("nonsense").is_err());
    }

    #[test]
    fn s3_location_requires_scheme() {
        assert!(validate_s3_location("athena.output_location", "s3://bucket/x").is_ok());
        assert!(validate_s3_location("athena.output_location", "https://bucket/x").is_err());
    }
}
