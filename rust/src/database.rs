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
use aws_config::ConfigLoader;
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
    athena_endpoint: Option<String>,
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
            athena_endpoint: None,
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

impl AthenaDatabase {
    fn create_connection(
        &self,
        _opts: impl IntoIterator<Item = (OptionConnection, OptionValue)>,
        mut builder: ConfigLoader,
    ) -> Result<AthenaConnection> {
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
        let athena_endpoint = self.athena_endpoint.clone();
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
            builder = builder.app_name(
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
            let mut athena_config = aws_sdk_athena::config::Builder::from(&config);
            if let Some(endpoint_url) = athena_endpoint {
                athena_config = athena_config.endpoint_url(endpoint_url);
            }
            let athena_client = aws_sdk_athena::Client::from_conf(athena_config.build());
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

impl Database for AthenaDatabase {
    type ConnectionType = AthenaConnection;

    fn new_connection(&self) -> Result<Self::ConnectionType> {
        self.new_connection_with_opts(vec![])
    }

    fn new_connection_with_opts(
        &self,
        opts: impl IntoIterator<Item = (OptionConnection, OptionValue)>,
    ) -> Result<Self::ConnectionType> {
        let builder = aws_config::defaults(aws_config::BehaviorVersion::latest());
        self.create_connection(opts, builder)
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
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.aws.region" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.aws_region = Some(v.to_string());
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.aws.athena_endpoint" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                if v.is_empty() {
                    Err(ErrorHelper::invalid_argument()
                        .context("set option")
                        .message("Athena endpoint cannot be empty")
                        .to_adbc())
                } else {
                    self.athena_endpoint = Some(v.to_string());
                    Ok(())
                }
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
                "athena.aws.region" => self
                    .aws_region
                    .clone()
                    .ok_or_else(|| ErrorHelper::get_unknown_option(&key).to_adbc()),
                "athena.aws.athena_endpoint" => self
                    .athena_endpoint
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
    use super::*;
    use adbc_core::options::{IngestMode, OptionDatabase, OptionStatement, OptionValue};
    use adbc_core::{Connection, Optionable, Statement};
    use arrow_array::{Int32Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use asserting::prelude::*;
    use aws_smithy_http_client::test_util::{capture_request, infallible_client_fn};

    mod parse_uri {
        use super::*;

        #[test]
        fn test_with_workgroup() {
            let result = parse_uri("athena://myworkgroup").unwrap();
            assert_that!(result).is_equal_to("myworkgroup");
        }

        #[test]
        fn test_empty_host_defaults_to_primary() {
            let result = parse_uri("athena://").unwrap();
            assert_that!(result).is_equal_to("primary");
        }

        #[test]
        fn test_wrong_scheme_errors() {
            assert_that!(parse_uri("jdbc:athena://myworkgroup")).is_err();
            assert_that!(parse_uri("https://myworkgroup")).is_err();
        }
    }

    mod validate_auth_options {
        use super::*;

        #[test]
        fn test_default_chain() {
            assert_that!(validate_auth_options(AuthType::Iam, None, None, None, None)).is_ok();
        }

        #[test]
        fn test_access_key() {
            assert_that!(validate_auth_options(
                AuthType::AccessKey,
                Some("AKIA"),
                Some("secret"),
                Some("token"),
                None,
            ))
            .is_ok();
        }

        #[test]
        fn test_profile() {
            assert_that!(validate_auth_options(
                AuthType::Profile,
                None,
                None,
                None,
                Some("dev")
            ))
            .is_ok();
        }

        #[test]
        fn test_default_chain_does_not_accept_access_keys() {
            assert_that!(validate_auth_options(
                AuthType::Iam,
                Some("AKIA"),
                None,
                None,
                None
            ))
            .is_err();
            assert_that!(validate_auth_options(
                AuthType::Iam,
                None,
                Some("secret"),
                None,
                None
            ))
            .is_err();
        }

        #[test]
        fn test_default_chain_does_not_accept_a_profile() {
            assert_that!(validate_auth_options(
                AuthType::Iam,
                None,
                None,
                None,
                Some("dev")
            ))
            .is_err();
        }

        #[test]
        fn test_access_key_does_not_accept_a_profile() {
            assert_that!(validate_auth_options(
                AuthType::AccessKey,
                Some("AKIA"),
                Some("secret"),
                None,
                Some("dev"),
            ))
            .is_err();
        }

        #[test]
        fn test_profile_does_not_accept_access_keys() {
            assert_that!(validate_auth_options(
                AuthType::Profile,
                Some("AKIA"),
                None,
                None,
                Some("dev")
            ))
            .is_err();
            assert_that!(validate_auth_options(
                AuthType::Profile,
                None,
                Some("secret"),
                None,
                Some("dev")
            ))
            .is_err();
        }
    }

    #[test]
    fn test_has_no_initial_endpoint() {
        let db = AthenaDatabase::default();
        let err = db
            .get_option_string(OptionDatabase::Other(
                "athena.aws.athena_endpoint".to_string(),
            ))
            .expect_err("athena.aws.athena_endpoint should be unset by default");
        assert_eq!(err.status, adbc_core::error::Status::NotFound);
        assert!(
            err.message.contains("unknown option")
                && err.message.contains("athena.aws.athena_endpoint"),
            "unexpected error message: {}",
            err.message
        );
    }

    #[test]
    fn test_can_get_configured_endpoint() {
        let opt = OptionDatabase::Other("athena.aws.athena_endpoint".to_string());
        let mut db = AthenaDatabase::default();
        db.set_option(
            opt.clone(),
            OptionValue::String("http://localhost:1234".to_string()),
        )
        .expect("the athena.aws.athena_endpoint option to be set");
        let actual_value = db
            .get_option_string(opt)
            .expect("the athena.aws.athena_endpoint option to be returned");
        assert_eq!("http://localhost:1234".to_string(), actual_value);
    }

    #[test]
    fn test_connection_uses_default_athena_endpoint() {
        let mut db = AthenaDatabase::default();
        for (key, value) in [
            ("athena.aws.region", "us-east-1"),
            ("athena.auth_type", "access_key"),
            ("athena.aws.access_key_id", "AKIDEXAMPLE"),
            ("athena.aws.secret_access_key", "secret"),
        ] {
            db.set_option(
                OptionDatabase::Other(key.to_string()),
                OptionValue::String(value.to_string()),
            )
            .unwrap();
        }

        let (http_client, rx) = capture_request(None);
        let builder =
            aws_config::defaults(aws_config::BehaviorVersion::latest()).http_client(http_client);
        let _ = db.create_connection(vec![], builder);

        let request = rx.expect_request();
        assert!(
            request.uri().contains("athena.us-east-1"),
            "expected request to default Athena endpoint, got {}",
            request.uri()
        );
    }

    #[test]
    fn test_connection_uses_overridden_athena_endpoint() {
        let endpoint = "http://localhost:1234";
        let mut db = AthenaDatabase::default();
        for (key, value) in [
            ("athena.aws.athena_endpoint", endpoint),
            ("athena.aws.region", "us-east-1"),
            ("athena.auth_type", "access_key"),
            ("athena.aws.access_key_id", "AKIDEXAMPLE"),
            ("athena.aws.secret_access_key", "secret"),
        ] {
            db.set_option(
                OptionDatabase::Other(key.to_string()),
                OptionValue::String(value.to_string()),
            )
            .unwrap();
        }

        // create_connection validates the workgroup with GetWorkGroup, which is
        // the first request sent by the Athena client.
        let (http_client, rx) = capture_request(None);
        let builder =
            aws_config::defaults(aws_config::BehaviorVersion::latest()).http_client(http_client);
        let _ = db.create_connection(vec![], builder);

        let request = rx.expect_request();
        assert!(
            request.uri().starts_with(endpoint),
            "expected request to {endpoint}, got {}",
            request.uri()
        );
    }

    #[test]
    fn test_connection_rejects_empty_athena_endpoint() {
        let mut db = AthenaDatabase::default();
        let err = db
            .set_option(
                OptionDatabase::Other("athena.aws.athena_endpoint".to_string()),
                OptionValue::String("".to_string()),
            )
            .expect_err("empty endpoint should error");
        assert_eq!(err.status, adbc_core::error::Status::InvalidArguments);
        assert!(err.message.contains("Athena endpoint cannot be empty"));
    }

    #[test]
    fn test_athena_endpoint_is_not_used_for_s3() {
        let endpoint = "http://localhost:1234";
        let mut db = AthenaDatabase::default();
        for (key, value) in [
            ("athena.aws.athena_endpoint", endpoint),
            ("athena.aws.region", "us-east-1"),
            ("athena.auth_type", "access_key"),
            ("athena.aws.access_key_id", "AKIDEXAMPLE"),
            ("athena.aws.secret_access_key", "secret"),
            (
                "athena.ingest.staging_location",
                "s3://staging-bucket/staging/",
            ),
        ] {
            db.set_option(
                OptionDatabase::Other(key.to_string()),
                OptionValue::String(value.to_string()),
            )
            .unwrap();
        }

        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        let http_client = infallible_client_fn(move |req| {
            if !req
                .headers()
                .get("x-amz-target")
                .is_some_and(|t| t.as_bytes().starts_with(b"AmazonAthena."))
            {
                recorded.lock().unwrap().push(req.uri().to_string());
            }
            http::Response::builder().status(200).body("").unwrap()
        });

        // ensure an S3 API call by initiating a bulk ingest
        let builder =
            aws_config::defaults(aws_config::BehaviorVersion::latest()).http_client(http_client);
        let mut conn = db.create_connection(vec![], builder).unwrap();
        let mut stmt = conn.new_statement().unwrap();
        stmt.set_option(
            OptionStatement::TargetTable,
            OptionValue::String("target_table".to_string()),
        )
        .unwrap();
        stmt.set_option(OptionStatement::IngestMode, IngestMode::Create.into())
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1, 2, 3]))]).unwrap();
        stmt.bind(batch).unwrap();
        // the statement will fail because of the faked HTTP responses
        // but that is ok, we are only interested in the S3 calls
        let _ = stmt.execute_update();

        let requests = requests.lock().unwrap();
        let s3_uris: Vec<&String> = requests.iter().collect();
        assert!(
            !s3_uris.is_empty(),
            "expected bulk ingest to send an S3 request, got {requests:?}"
        );
        for uri in s3_uris {
            assert!(
                !uri.contains("localhost:1234"),
                "S3 request should not use the Athena endpoint {endpoint}, got {uri}"
            );
        }
    }
}
