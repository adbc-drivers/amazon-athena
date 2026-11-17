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

use crate::engine::EngineProfile;
use crate::error::ErrorHelper;
use crate::results::stream::ResultStreamClient;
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

/// How results are fetched from Athena.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) enum ExecutionMode {
    #[default]
    Auto,
    GetQueryResults,
    GetQueryResultStream,
    /// Wrap SELECT in UNLOAD, write Parquet to S3, read it back.
    UnloadParquet,
}

impl ExecutionMode {
    const ALL: [ExecutionMode; 4] = [
        ExecutionMode::Auto,
        ExecutionMode::GetQueryResults,
        ExecutionMode::GetQueryResultStream,
        ExecutionMode::UnloadParquet,
    ];
}

impl std::fmt::Display for ExecutionMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            ExecutionMode::Auto => "auto",
            ExecutionMode::GetQueryResults => "GetQueryResults",
            ExecutionMode::GetQueryResultStream => "GetQueryResultStream",
            ExecutionMode::UnloadParquet => "unload_parquet",
        })
    }
}

impl std::str::FromStr for ExecutionMode {
    type Err = adbc_core::error::Error;

    fn from_str(value: &str) -> Result<Self> {
        ExecutionMode::ALL
            .into_iter()
            .find(|mode| mode.to_string().eq_ignore_ascii_case(value))
            .ok_or_else(|| {
                ErrorHelper::invalid_argument()
                    .context("set athena.statement.execution_mode")
                    .message(format!(
                        "value must be one of {}",
                        quoted_mode_names(&ExecutionMode::ALL)
                    ))
                    .to_adbc()
            })
    }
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

#[derive(Clone)]
pub(crate) struct ConnectionConfiguration {
    pub(crate) output_location: Option<String>,
    pub(crate) ingest_location: Option<String>,
    pub(crate) ingest_staging_location: Option<String>,
    pub(crate) execution_mode: ExecutionMode,
    pub(crate) work_group: String,
    pub(crate) catalog: String,
    pub(crate) schema: String,
    pub(crate) read_batch_rows: u32,
    pub(crate) unload_reader_target_partitions: usize,
    pub(crate) reuse_results: bool,
    pub(crate) reuse_results_max_age_minutes: Option<i32>,
    pub(crate) aws_region: Option<String>,
}

impl Default for ConnectionConfiguration {
    fn default() -> Self {
        Self {
            output_location: None,
            ingest_location: None,
            ingest_staging_location: None,
            execution_mode: ExecutionMode::default(),
            work_group: "primary".to_string(),
            catalog: "AwsDataCatalog".to_string(),
            schema: "default".to_string(),
            read_batch_rows: 16384,
            unload_reader_target_partitions: 16,
            reuse_results: false,
            reuse_results_max_age_minutes: None,
            aws_region: None,
        }
    }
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
    pub(crate) glue_client: aws_sdk_glue::Client,
    pub(crate) credentials_provider: Option<SharedCredentialsProvider>,
    pub(crate) connection_configuration: ConnectionConfiguration,
    pub(crate) engine: &'static EngineProfile,
    pub(crate) result_stream: Option<ResultStreamClient>,
}

pub(crate) fn validate_execution_mode(
    configuration: &ConnectionConfiguration,
    engine: &EngineProfile,
) -> Result<()> {
    let routing = engine.result_routing();
    if routing.supports(configuration.execution_mode) {
        return Ok(());
    }
    Err(ErrorHelper::invalid_argument()
        .context("set athena.statement.execution_mode")
        .message(format!(
            "\"{}\" is not supported by {}; supported values are {}",
            configuration.execution_mode,
            engine.version_string(),
            quoted_mode_names(routing.supported_modes())
        ))
        .to_adbc())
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
fn quoted_mode_names(modes: &[ExecutionMode]) -> String {
    modes
        .iter()
        .map(|mode| format!("\"{mode}\""))
        .collect::<Vec<_>>()
        .join(", ")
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

impl ConnectionConfiguration {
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
                self.execution_mode = v.parse()?;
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
            "athena.statement.execution_mode" => Some(Ok(self.execution_mode.to_string())),
            "athena.work_group" => Some(Ok(self.work_group.clone())),
            "athena.catalog" => Some(Ok(self.catalog.clone())),
            "athena.schema" => Some(Ok(self.schema.clone())),
            "athena.statement.read_batch_rows" => Some(Ok(self.read_batch_rows.to_string())),
            "athena.statement.unload_reader.datafusion.target_partitions" => {
                Some(Ok(self.unload_reader_target_partitions.to_string()))
            }
            "athena.aws.region" => self.aws_region.clone().map(Ok),
            "athena.query.reuse_results" => Some(Ok(self.reuse_results.to_string())),
            "athena.query.reuse_results.max_age_minutes" => self
                .reuse_results_max_age_minutes
                .map(|v| Ok(v.to_string())),
            _ => None,
        }
    }
}

impl AthenaState {
    pub(crate) fn try_set_option(&mut self, key: &str, value: &OptionValue) -> Result<bool> {
        let previous_mode = self.connection_configuration.execution_mode;
        let handled = self.connection_configuration.try_set_option(key, value)?;
        if self.connection_configuration.execution_mode != previous_mode
            && let Err(e) = validate_execution_mode(&self.connection_configuration, self.engine)
        {
            self.connection_configuration.execution_mode = previous_mode;
            return Err(e);
        }
        Ok(handled)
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
        if let Some(region) = &self.connection_configuration.aws_region {
            builder = builder.with_region(region);
        }
        if let Some(creds) = &self.credentials_provider {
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
pub(crate) mod shared_examples {
    use adbc_core::Optionable;
    use adbc_core::error::{Error, Status};
    use adbc_core::options::OptionValue;
    use googletest::prelude::*;

    pub(crate) fn rejects_the_stream_execution_mode_on_engine_v3<T: Optionable>(
        target: &mut T,
        key: T::Option,
    ) where
        T::Option: Clone,
    {
        let result = target.set_option(
            key.clone(),
            OptionValue::String("GetQueryResultStream".to_string()),
        );

        assert_that!(
            result,
            err(all![
                field!(&Error.status, eq(Status::InvalidArguments)),
                displays_as(contains_substring(
                    "\"GetQueryResultStream\" is not supported by Athena engine version 3"
                )),
                displays_as(contains_substring(
                    "supported values are \"auto\", \"GetQueryResults\", \"unload_parquet\""
                ))
            ])
        );
        assert_that!(target.get_option_string(key), ok(eq("auto")));
    }

    pub(crate) fn accepts_the_stream_execution_mode_on_athena_duckdb<T: Optionable>(
        target: &mut T,
        key: T::Option,
    ) where
        T::Option: Clone,
    {
        target
            .set_option(
                key.clone(),
                OptionValue::String("GetQueryResultStream".to_string()),
            )
            .unwrap_or_else(|e| panic!("set_option failed: {e}"));

        assert_that!(
            target.get_option_string(key),
            ok(eq("GetQueryResultStream"))
        );
    }
}
