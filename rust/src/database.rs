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

use crate::connection::AthenaConnection;
use crate::error::ErrorHelper;
use crate::state::{
    AthenaState, AuthType, ExecutionMode, parse_auth_type, parse_execution_mode,
    validate_output_location, validate_s3_location,
};
use adbc_core::error::{Error, Result};
use adbc_core::options::{OptionConnection, OptionDatabase, OptionValue};
use adbc_core::{Database, Optionable};
use aws_credential_types::provider::SharedCredentialsProvider;
use aws_sdk_s3::config::IdentityCache;
use driverbase::error::ErrorHelper as _;
use iref::Uri;
use std::sync::{Arc, Mutex};
use tokio::runtime::Runtime;

pub struct AthenaDatabase {
    output_location: Option<String>,
    ingest_location: Option<String>,
    ingest_staging_location: Option<String>,
    execution_mode: ExecutionMode,
    aws_region: Option<String>,
    aws_profile: Option<String>,
    aws_access_key_id: Option<String>,
    aws_secret_access_key: Option<String>,
    aws_session_token: Option<String>,
    auth_type: AuthType,
    workgroup: String,
    catalog: String,
    schema: String,
    reuse_results: bool,
    reuse_results_max_age_minutes: Option<i32>,
    rt: Mutex<Option<Arc<Runtime>>>,
}

impl Default for AthenaDatabase {
    fn default() -> Self {
        Self {
            output_location: None,
            ingest_location: None,
            ingest_staging_location: None,
            execution_mode: ExecutionMode::default(),
            aws_region: None,
            aws_profile: None,
            aws_access_key_id: None,
            aws_secret_access_key: None,
            aws_session_token: None,
            auth_type: AuthType::default(),
            workgroup: "primary".to_string(),
            catalog: "AwsDataCatalog".to_string(),
            schema: "default".to_string(),
            reuse_results: false,
            reuse_results_max_age_minutes: None,
            rt: Mutex::new(None),
        }
    }
}

/// Parse an ADBC URI of the form `athena://[workgroup]`.
///
/// Returns the workgroup name, defaulting to `"primary"` when the host is
/// absent or empty.  Returns an error if the scheme is not `athena`.
fn parse_uri(uri: &str) -> Result<String> {
    let parsed = Uri::new(uri).map_err(|e| {
        ErrorHelper::invalid_argument()
            .context("parse URI")
            .message(format!("{e}"))
            .to_adbc()
    })?;

    if parsed.scheme().as_str() != "athena" {
        return Err(ErrorHelper::invalid_argument()
            .context("parse URI")
            .message(format!(
                "URI scheme must be \"athena\" (got {:?})",
                parsed.scheme().as_str()
            ))
            .to_adbc());
    }

    let host = parsed.host().map(|h| h.as_str()).unwrap_or("").trim();

    if host.is_empty() {
        Ok("primary".to_string())
    } else {
        Ok(host.to_string())
    }
}

/// Validate a caller-supplied `athena.region` value.
///
/// An AWS region code is a short token of ASCII lowercase letters, digits and
/// single hyphens that starts with a letter and ends with a digit (e.g.
/// `us-east-1`, `ap-southeast-2`, `us-gov-west-1`). Pinning the format keeps a
/// caller-supplied value from steering credentialed Athena/S3 calls to an
/// unintended target (confused-deputy / SSRF-adjacent); the AWS SDK still
/// resolves the concrete regional endpoint from this code via its standard
/// endpoint resolver, which the driver does not override.
fn validate_region(value: &str) -> Result<()> {
    const MAX_REGION_LEN: usize = 64;
    let well_formed = !value.is_empty()
        && value.len() <= MAX_REGION_LEN
        && value.starts_with(|c: char| c.is_ascii_lowercase())
        && value.ends_with(|c: char| c.is_ascii_digit())
        && value
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
        && !value.contains("--");
    if !well_formed {
        return Err(ErrorHelper::invalid_argument()
            .context("set athena.region")
            .message(
                "value must be an AWS region code: ASCII lowercase letters, \
                 digits and single hyphens, starting with a letter and ending \
                 with a digit (for example \"us-east-1\")",
            )
            .to_adbc());
    }
    Ok(())
}

/// Reject ambiguous or conflicting AWS auth-option combinations before a
/// connection is opened.
///
/// `athena.auth_type` selects exactly one credential source. Options that
/// belong to a different source are rejected rather than silently ignored, so a
/// connection can never be opened with a credential configuration the caller
/// did not intend (avoids a confusing or insecure default identity).
fn validate_auth_options(
    auth_type: AuthType,
    access_key_id: Option<&str>,
    secret_access_key: Option<&str>,
    session_token: Option<&str>,
    profile: Option<&str>,
) -> Result<()> {
    let has_static_key =
        access_key_id.is_some() || secret_access_key.is_some() || session_token.is_some();
    let conflict = |option: &str, auth_type: &str| {
        Err(ErrorHelper::invalid_argument()
            .context("configure credentials")
            .message(format!(
                "{option} conflicts with athena.auth_type={auth_type}; set \
                 athena.auth_type to match the credentials you provide, or \
                 remove the conflicting option"
            ))
            .to_adbc())
    };
    match auth_type {
        AuthType::Iam => {
            if has_static_key {
                return conflict(
                    "athena.aws.access_key_id/secret_access_key/session_token",
                    "\"iam\"",
                );
            }
            if profile.is_some() {
                return conflict("athena.aws.profile", "\"iam\"");
            }
        }
        AuthType::AccessKey => {
            if profile.is_some() {
                return conflict("athena.aws.profile", "\"access_key\"");
            }
        }
        AuthType::Profile => {
            if has_static_key {
                return conflict(
                    "athena.aws.access_key_id/secret_access_key/session_token",
                    "\"profile\"",
                );
            }
        }
    }
    Ok(())
}

impl Database for AthenaDatabase {
    type ConnectionType = AthenaConnection;

    fn new_connection(&self) -> Result<Self::ConnectionType> {
        self.new_connection_with_opts(vec![])
    }

    fn new_connection_with_opts(
        &self,
        _opts: impl IntoIterator<Item = (OptionConnection, OptionValue)>,
    ) -> Result<Self::ConnectionType> {
        let rt = {
            let mut guard = self.rt.lock().map_err(|e| {
                ErrorHelper::internal(driverbase::location!())
                    .context("lock tokio runtime")
                    .message(format!("{e}"))
                    .to_adbc()
            })?;
            if guard.is_none() {
                *guard = Some(Arc::new(Runtime::new().map_err(|e| {
                    ErrorHelper::internal(driverbase::location!())
                        .context("create tokio runtime")
                        .message(format!("{e}"))
                        .to_adbc()
                })?));
            }
            guard
                .as_ref()
                .expect("runtime was just initialised")
                .clone()
        };

        let aws_region = self.aws_region.clone();
        let aws_profile = self.aws_profile.clone();
        let aws_access_key_id = self.aws_access_key_id.clone();
        let aws_secret_access_key = self.aws_secret_access_key.clone();
        let aws_session_token = self.aws_session_token.clone();
        let auth_type = self.auth_type;
        let output_location = self.output_location.clone();
        let ingest_location = self.ingest_location.clone();
        let ingest_staging_location = self.ingest_staging_location.clone();
        let execution_mode = self.execution_mode.clone();
        let workgroup = self.workgroup.clone();
        let catalog = self.catalog.clone();
        let schema = self.schema.clone();
        let reuse_results = self.reuse_results;
        let reuse_results_max_age_minutes = self.reuse_results_max_age_minutes;

        validate_auth_options(
            auth_type,
            aws_access_key_id.as_deref(),
            aws_secret_access_key.as_deref(),
            aws_session_token.as_deref(),
            aws_profile.as_deref(),
        )?;

        let (athena_client, s3_client, credentials_provider, aws_region) = rt.block_on(async {
            let mut builder = aws_config::defaults(aws_config::BehaviorVersion::latest()).app_name(
                aws_config::AppName::new(format!(
                    "ColumnarAdbcDriverAthena{}",
                    env!("CARGO_PKG_VERSION")
                ))
                .map_err(|e| {
                    ErrorHelper::internal(driverbase::location!())
                        .context("set application name")
                        .message(e.to_string())
                        .to_adbc()
                })?,
            );
            if let Some(region) = aws_region {
                builder = builder.region(aws_sdk_athena::config::Region::new(region));
            }
            // Resolve credentials according to the selected auth type, mirroring
            // the dbt-labs/athena Go driver. Region is applied above in every
            // mode; here we only add explicit credentials or a named profile.
            match auth_type {
                AuthType::Iam => {}
                AuthType::AccessKey => {
                    let key_id = aws_access_key_id.ok_or_else(|| {
                        ErrorHelper::invalid_argument()
                            .context("configure credentials")
                            .message(
                                "athena.aws.access_key_id is required when \
                                 athena.auth_type is \"access_key\"",
                            )
                            .to_adbc()
                    })?;
                    let secret = aws_secret_access_key.ok_or_else(|| {
                        ErrorHelper::invalid_argument()
                            .context("configure credentials")
                            .message(
                                "athena.aws.secret_access_key is required when \
                                 athena.auth_type is \"access_key\"",
                            )
                            .to_adbc()
                    })?;
                    let creds = aws_sdk_athena::config::Credentials::new(
                        key_id,
                        secret,
                        aws_session_token,
                        None,
                        "explicit",
                    );
                    builder = builder.credentials_provider(creds);
                }
                AuthType::Profile => {
                    let profile = aws_profile.ok_or_else(|| {
                        ErrorHelper::invalid_argument()
                            .context("configure credentials")
                            .message(
                                "athena.aws.profile is required when \
                                 athena.auth_type is \"profile\"",
                            )
                            .to_adbc()
                    })?;
                    builder = builder.profile_name(profile);
                }
            }
            // XXX: it seems getting credentials can be very slow, and leads
            // to confusing errors:
            // https://github.com/awslabs/aws-sdk-rust/issues/1118
            builder = builder.identity_cache(
                IdentityCache::lazy()
                    .load_timeout(std::time::Duration::from_secs(30))
                    .build(),
            );
            let config = builder.load().await;
            let credentials_provider: Option<SharedCredentialsProvider> =
                config.credentials_provider();
            let resolved_region: Option<String> = config.region().map(|r| r.to_string());
            let athena_client = aws_sdk_athena::Client::new(&config);
            let s3_client = aws_sdk_s3::Client::new(&config);

            athena_client
                .get_work_group()
                .work_group(&workgroup)
                .send()
                .await
                .map_err(|e| {
                    use aws_sdk_athena::operation::get_work_group::GetWorkGroupError;
                    match e.as_service_error() {
                        Some(GetWorkGroupError::InvalidRequestException(_)) => {
                            ErrorHelper::invalid_argument()
                                .context("validate workgroup")
                                .message(format!("workgroup {:?} not found", workgroup))
                                .to_adbc()
                        }
                        _ => ErrorHelper::from_aws(e)
                            .context("validate credentials")
                            .to_adbc(),
                    }
                })?;

            Ok::<_, Error>((
                athena_client,
                s3_client,
                credentials_provider,
                resolved_region,
            ))
        })?;

        let state = AthenaState {
            rt,
            client: athena_client,
            s3_client,
            output_location,
            ingest_location,
            ingest_staging_location,
            execution_mode,
            workgroup,
            catalog,
            schema,
            read_batch_rows: 16384,
            unload_reader_target_partitions: 16,
            aws_region,
            aws_credentials: credentials_provider,
            reuse_results,
            reuse_results_max_age_minutes,
        };
        Ok(AthenaConnection::new(state))
    }
}

impl Optionable for AthenaDatabase {
    type Option = OptionDatabase;

    fn set_option(&mut self, key: Self::Option, value: OptionValue) -> Result<()> {
        match (&key, &value) {
            (OptionDatabase::Uri, _) => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.workgroup = parse_uri(v)?;
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.output_location" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                validate_output_location(v)?;
                self.output_location = Some(v.to_string());
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.ingest.location" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                validate_s3_location("athena.ingest.location", v)?;
                self.ingest_location = Some(v.to_string());
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.ingest.staging_location" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                validate_s3_location("athena.ingest.staging_location", v)?;
                self.ingest_staging_location = Some(v.to_string());
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.statement.execution_mode" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.execution_mode = parse_execution_mode(v)?;
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.region" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                validate_region(v)?;
                self.aws_region = Some(v.to_string());
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.auth_type" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.auth_type = parse_auth_type(v)?;
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.aws.profile" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.aws_profile = Some(v.to_string());
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.aws.access_key_id" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.aws_access_key_id = Some(v.to_string());
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.aws.secret_access_key" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.aws_secret_access_key = Some(v.to_string());
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.aws.session_token" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.aws_session_token = Some(v.to_string());
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.work_group" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.workgroup = v.to_string();
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.catalog" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.catalog = v.to_string();
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.schema" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.schema = v.to_string();
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.query.reuse_results" => {
                self.reuse_results = ErrorHelper::option_as_bool(&key, &value)?;
                Ok(())
            }
            (OptionDatabase::Other(k), _)
                if k.as_str() == "athena.query.reuse_results.max_age_minutes" =>
            {
                let n = ErrorHelper::option_as_int(&key, &value)?;
                if !(1..=10080).contains(&n) {
                    return Err(ErrorHelper::invalid_argument()
                        .context("set athena.query.reuse_results.max_age_minutes")
                        .message("value must be between 1 and 10080 (inclusive)")
                        .to_adbc());
                }
                self.reuse_results_max_age_minutes = Some(n as i32);
                Ok(())
            }
            _ => Err(ErrorHelper::set_unknown_option(&key).to_adbc()),
        }
    }

    fn get_option_string(&self, key: Self::Option) -> Result<String> {
        match &key {
            OptionDatabase::Other(k) => match k.as_str() {
                "athena.output_location" => self
                    .output_location
                    .clone()
                    .ok_or_else(|| ErrorHelper::get_unknown_option(&key).to_adbc()),
                "athena.ingest.location" => self
                    .ingest_location
                    .clone()
                    .ok_or_else(|| ErrorHelper::get_unknown_option(&key).to_adbc()),
                "athena.ingest.staging_location" => self
                    .ingest_staging_location
                    .clone()
                    .ok_or_else(|| ErrorHelper::get_unknown_option(&key).to_adbc()),
                "athena.statement.execution_mode" => Ok(match self.execution_mode {
                    ExecutionMode::GetQueryResults => "getqueryresults".to_string(),
                    ExecutionMode::UnloadParquet => "unload_parquet".to_string(),
                }),
                "athena.work_group" => Ok(self.workgroup.clone()),
                "athena.catalog" => Ok(self.catalog.clone()),
                "athena.schema" => Ok(self.schema.clone()),
                "athena.region" => self
                    .aws_region
                    .clone()
                    .ok_or_else(|| ErrorHelper::get_unknown_option(&key).to_adbc()),
                "athena.auth_type" => Ok(match self.auth_type {
                    AuthType::Iam => "iam".to_string(),
                    AuthType::AccessKey => "access_key".to_string(),
                    AuthType::Profile => "profile".to_string(),
                }),
                "athena.query.reuse_results" => Ok(self.reuse_results.to_string()),
                "athena.query.reuse_results.max_age_minutes" => self
                    .reuse_results_max_age_minutes
                    .map(|v| v.to_string())
                    .ok_or_else(|| ErrorHelper::get_unknown_option(&key).to_adbc()),
                _ => Err(ErrorHelper::get_unknown_option(&key).to_adbc()),
            },
            _ => Err(ErrorHelper::get_unknown_option(&key).to_adbc()),
        }
    }

    fn get_option_bytes(&self, key: Self::Option) -> Result<Vec<u8>> {
        Err(ErrorHelper::get_unknown_option(&key).to_adbc())
    }

    fn get_option_int(&self, key: Self::Option) -> Result<i64> {
        Err(ErrorHelper::get_unknown_option(&key).to_adbc())
    }

    fn get_option_double(&self, key: Self::Option) -> Result<f64> {
        Err(ErrorHelper::get_unknown_option(&key).to_adbc())
    }
}

#[cfg(test)]
mod tests {
    use super::{parse_uri, validate_auth_options, validate_region};
    use crate::state::AuthType;

    #[test]
    fn test_parse_uri_with_workgroup() {
        let result = parse_uri("athena://myworkgroup").unwrap();
        assert_eq!(result, "myworkgroup");
    }

    #[test]
    fn test_parse_uri_empty_host_defaults_to_primary() {
        let result = parse_uri("athena://").unwrap();
        assert_eq!(result, "primary");
    }

    #[test]
    fn test_parse_uri_wrong_scheme_errors() {
        assert!(parse_uri("jdbc:athena://myworkgroup").is_err());
        assert!(parse_uri("https://myworkgroup").is_err());
    }

    #[test]
    fn test_validate_region_accepts_real_region_codes() {
        for region in [
            "us-east-1",
            "ap-southeast-2",
            "eu-central-1",
            "us-gov-west-1",
            "cn-north-1",
            "us-iso-east-1",
        ] {
            assert!(
                validate_region(region).is_ok(),
                "{region:?} should be accepted"
            );
        }
    }

    #[test]
    fn test_validate_region_rejects_malformed_values() {
        for region in [
            "",
            "US-EAST-1",
            "us_east_1",
            "us-east-1/",
            "https://evil.example.com",
            "evil.example.com",
            "us--east-1",
            "-us-east-1",
            "us-east-",
            "region",
        ] {
            assert!(
                validate_region(region).is_err(),
                "{region:?} should be rejected"
            );
        }
    }

    #[test]
    fn test_validate_auth_options_accepts_matching_configs() {
        assert!(validate_auth_options(AuthType::Iam, None, None, None, None).is_ok());
        assert!(
            validate_auth_options(
                AuthType::AccessKey,
                Some("AKIA"),
                Some("secret"),
                Some("token"),
                None,
            )
            .is_ok()
        );
        assert!(validate_auth_options(AuthType::Profile, None, None, None, Some("dev")).is_ok());
    }

    #[test]
    fn test_validate_auth_options_rejects_conflicts() {
        // iam (default chain) must not carry static keys or a named profile.
        assert!(validate_auth_options(AuthType::Iam, Some("AKIA"), None, None, None).is_err());
        assert!(validate_auth_options(AuthType::Iam, None, Some("secret"), None, None).is_err());
        assert!(validate_auth_options(AuthType::Iam, None, None, None, Some("dev")).is_err());
        // access_key must not also name a profile.
        assert!(
            validate_auth_options(
                AuthType::AccessKey,
                Some("AKIA"),
                Some("secret"),
                None,
                Some("dev"),
            )
            .is_err()
        );
        // profile must not also carry static keys.
        assert!(
            validate_auth_options(AuthType::Profile, Some("AKIA"), None, None, Some("dev"))
                .is_err()
        );
    }
}
