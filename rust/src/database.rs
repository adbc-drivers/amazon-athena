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
use crate::engine::EngineProfile;
use crate::error::ErrorHelper;
use crate::results::stream::ResultStreamClient;
use crate::state::{
    AthenaState, AuthType, ConnectionConfiguration, ExecutionMode, parse_auth_type,
    reject_unsupported_execution_mode,
};
use adbc_core::error::{Error, Result};
use adbc_core::options::{OptionConnection, OptionDatabase, OptionValue};
use adbc_core::{Database, Optionable};
use aws_config::ConfigLoader;
use aws_config::SdkConfig;
use aws_credential_types::provider::SharedCredentialsProvider;
use aws_sdk_athena::config::endpoint::{DefaultResolver, Params, ResolveEndpoint};
use aws_sdk_athena::operation::get_work_group::GetWorkGroupError;
use aws_sdk_s3::config::IdentityCache;
use aws_types::service_config::ServiceConfigKey;
use driverbase::error::ErrorHelper as _;
use iref::Uri;
use std::sync::{Arc, Mutex};
use tokio::runtime::Runtime;

pub struct AthenaDatabase {
    aws_profile: Option<String>,
    aws_access_key_id: Option<String>,
    aws_secret_access_key: Option<String>,
    aws_session_token: Option<String>,
    auth_type: AuthType,
    athena_endpoint: Option<String>,
    glue_endpoint: Option<String>,
    rt: Mutex<Option<Arc<Runtime>>>,
    connection_configuration: ConnectionConfiguration,
}

impl Default for AthenaDatabase {
    fn default() -> Self {
        Self {
            rt: Mutex::new(None),
            aws_profile: None,
            aws_access_key_id: None,
            aws_secret_access_key: None,
            aws_session_token: None,
            athena_endpoint: None,
            glue_endpoint: None,
            auth_type: AuthType::default(),
            connection_configuration: ConnectionConfiguration::default(),
        }
    }
}

/// Parse an ADBC URI of the form `athena://[work-group]`.
///
/// Returns the work group name, defaulting to `"primary"` when the host is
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

async fn stream_endpoint(option: Option<&str>, config: &SdkConfig) -> Result<String> {
    let service_endpoint = ServiceConfigKey::builder()
        .service_id("Athena")
        .env("AWS_ENDPOINT_URL")
        .profile("endpoint_url")
        .build()
        .ok()
        .and_then(|key| config.service_config()?.load_config(key));
    if let Some(url) = option
        .map(str::to_string)
        .or(service_endpoint)
        .or_else(|| config.endpoint_url().map(str::to_string))
    {
        return Ok(url);
    }
    let resolve = async {
        let params = Params::builder()
            .set_region(config.region().map(|r| r.to_string()))
            .set_use_fips(config.use_fips())
            .set_use_dual_stack(config.use_dual_stack())
            .build()
            .map_err(|e| e.to_string())?;
        DefaultResolver::new()
            .resolve_endpoint(&params)
            .await
            .map(|endpoint| endpoint.url().to_string())
            .map_err(|e| e.to_string())
    };
    resolve.await.map_err(|message| {
        ErrorHelper::invalid_argument()
            .context("resolve the Athena endpoint")
            .message(message)
            .to_adbc()
    })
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
            match guard.as_ref() {
                Some(rt) => Arc::clone(rt),
                None => {
                    let rt = Arc::new(Runtime::new().map_err(|e| {
                        ErrorHelper::internal(driverbase::location!())
                            .context("create tokio runtime")
                            .message(format!("{e}"))
                            .to_adbc()
                    })?);
                    *guard = Some(Arc::clone(&rt));
                    rt
                }
            }
        };

        let aws_profile = self.aws_profile.clone();
        let aws_access_key_id = self.aws_access_key_id.clone();
        let aws_secret_access_key = self.aws_secret_access_key.clone();
        let aws_session_token = self.aws_session_token.clone();
        let auth_type = self.auth_type;
        let athena_endpoint = self.athena_endpoint.clone();
        let glue_endpoint = self.glue_endpoint.clone();
        let connection_configuration = &self.connection_configuration;

        validate_auth_options(
            auth_type,
            aws_access_key_id.as_deref(),
            aws_secret_access_key.as_deref(),
            aws_session_token.as_deref(),
            aws_profile.as_deref(),
        )?;

        let (athena_client, s3_client, glue_client, credentials_provider, config) =
            rt.block_on(async {
                builder = builder.framework_metadata(
                    aws_config::FrameworkMetadata::new(
                        "AthenaADBC",
                        Some(env!("CARGO_PKG_VERSION")),
                    )
                    .map_err(|e| {
                        ErrorHelper::internal(driverbase::location!())
                            .context("set framework metadata")
                            .message(e.to_string())
                            .to_adbc()
                    })?,
                );
                if let Some(region) = connection_configuration.aws_region.as_ref() {
                    builder =
                        builder.region(aws_sdk_athena::config::Region::new(region.to_string()));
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
                let mut athena_config = aws_sdk_athena::config::Builder::from(&config);
                if let Some(endpoint_url) = &athena_endpoint {
                    athena_config = athena_config.endpoint_url(endpoint_url);
                }
                let athena_client = aws_sdk_athena::Client::from_conf(athena_config.build());
                let s3_client = aws_sdk_s3::Client::new(&config);
                let mut glue_config = aws_sdk_glue::config::Builder::from(&config);
                if let Some(endpoint_url) = glue_endpoint {
                    glue_config = glue_config.endpoint_url(endpoint_url);
                }
                let glue_client = aws_sdk_glue::Client::from_conf(glue_config.build());

                Ok::<_, Error>((
                    athena_client,
                    s3_client,
                    glue_client,
                    credentials_provider,
                    config,
                ))
            })?;
        let aws_region: Option<String> = config.region().map(|r| r.to_string());

        let engine =
            rt.block_on(self.load_engine(&athena_client, &connection_configuration.work_group))?;
        tracing::debug!(
            work_group = connection_configuration.work_group.as_str(),
            engine_version = engine.version_string(),
            "connected"
        );
        reject_unsupported_execution_mode(&self.connection_configuration, engine)?;

        let result_stream = match &credentials_provider {
            Some(credentials)
                if engine
                    .result_routing()
                    .supports(ExecutionMode::GetQueryResultStream) =>
            {
                Some(ResultStreamClient::new(
                    &rt.block_on(stream_endpoint(athena_endpoint.as_deref(), &config))?,
                    athena_client.config(),
                    credentials.clone(),
                )?)
            }
            _ => None,
        };

        let state = AthenaState {
            rt,
            client: athena_client,
            s3_client,
            glue_client,
            credentials_provider,
            connection_configuration: ConnectionConfiguration {
                aws_region,
                ..self.connection_configuration.clone()
            },
            engine,
            result_stream,
        };
        Ok(AthenaConnection::new(state))
    }

    /// Loads the specified work group and returns the engine it runs on.
    async fn load_engine(
        &self,
        athena_client: &aws_sdk_athena::Client,
        work_group: &str,
    ) -> Result<&'static EngineProfile> {
        athena_client
            .get_work_group()
            .work_group(work_group)
            .send()
            .await
            .map_err(|e| match e.as_service_error() {
                Some(GetWorkGroupError::InvalidRequestException(_)) => {
                    ErrorHelper::invalid_argument()
                        .context("validate work group")
                        .message(format!("work group {:?} not found", work_group))
                        .to_adbc()
                }
                _ => ErrorHelper::from_aws(e)
                    .context("validate credentials")
                    .to_adbc(),
            })
            .and_then(|response| {
                response
                    .work_group
                    .and_then(|wg| wg.configuration)
                    .and_then(|c| c.engine_version)
                    .and_then(|ev| ev.effective_engine_version)
                    .ok_or_else(|| {
                        ErrorHelper::invalid_state()
                            .context("determine work group engine version")
                            .message(format!(
                                "engine version could not be determined from the work group {:?}",
                                work_group
                            ))
                            .to_adbc()
                    })
            })
            .and_then(|effective_engine_version| {
                EngineProfile::from_version_string(&effective_engine_version).ok_or_else(|| {
                    ErrorHelper::invalid_argument()
                        .context("determine work group engine version")
                        .message(format!(
                            "unsupported engine version {effective_engine_version:?} in work group {work_group:?}"
                        ))
                        .to_adbc()
                })
            })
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

/// Returns the endpoint, or an error if the endpoint is empty
fn validate_endpoint(
    endpoint_type: &str,
    key: &OptionDatabase,
    value: &OptionValue,
) -> Result<String> {
    let v = ErrorHelper::option_as_string(key, value)?;
    if v.is_empty() {
        Err(ErrorHelper::invalid_argument()
            .context("set option")
            .message(format!("{} endpoint cannot be empty", endpoint_type))
            .to_adbc())
    } else {
        Ok(v.to_string())
    }
}

impl Optionable for AthenaDatabase {
    type Option = OptionDatabase;

    fn set_option(&mut self, key: Self::Option, value: OptionValue) -> Result<()> {
        match (&key, &value) {
            (OptionDatabase::Uri, _) => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.connection_configuration.work_group = parse_uri(v)?;
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.aws.athena_endpoint" => {
                self.athena_endpoint = Some(validate_endpoint("Athena", &key, &value)?);
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.aws.glue_endpoint" => {
                self.glue_endpoint = Some(validate_endpoint("Glue", &key, &value)?);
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
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.aws.region" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.connection_configuration.aws_region = Some(v.to_string());
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.work_group" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.connection_configuration.work_group = v.to_string();
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.catalog" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.connection_configuration.catalog = v.to_string();
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.schema" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.connection_configuration.schema = v.to_string();
                Ok(())
            }
            (OptionDatabase::Other(k), _)
                if self.connection_configuration.try_set_option(k, &value)? =>
            {
                Ok(())
            }
            _ => Err(ErrorHelper::set_unknown_option(&key).to_adbc()),
        }
    }

    fn get_option_string(&self, key: Self::Option) -> Result<String> {
        match &key {
            OptionDatabase::Other(k) => match k.as_str() {
                "athena.aws.athena_endpoint" => self
                    .athena_endpoint
                    .clone()
                    .ok_or_else(|| ErrorHelper::get_unknown_option(&key).to_adbc()),
                "athena.aws.glue_endpoint" => self
                    .glue_endpoint
                    .clone()
                    .ok_or_else(|| ErrorHelper::get_unknown_option(&key).to_adbc()),
                "athena.auth_type" => Ok(match self.auth_type {
                    AuthType::Iam => "iam".to_string(),
                    AuthType::AccessKey => "access_key".to_string(),
                    AuthType::Profile => "profile".to_string(),
                }),
                _ => self
                    .connection_configuration
                    .try_get_option(k)
                    .unwrap_or_else(|| Err(ErrorHelper::get_unknown_option(&key).to_adbc())),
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
    use adbc_core::error::{Error, Result};
    use adbc_core::options::InfoCode;
    use adbc_core::{
        Connection, Statement,
        error::Status,
        options::{IngestMode, OptionStatement},
    };
    use arrow_array::cast::AsArray;
    use arrow_array::{Int32Array, RecordBatch, UnionArray};
    use arrow_schema::{DataType, Field, Schema};
    use aws_smithy_http_client::test_util::{capture_request, infallible_client_fn};
    use aws_smithy_types::body::SdkBody;
    use googletest::prelude::*;
    use rstest::*;
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Creates a response looking like a valid work group response with a name
    /// and an effective engine version.
    fn valid_work_group_response(
        req: &http::Request<SdkBody>,
        effective_engine_version: &str,
    ) -> http::Response<String> {
        let body = match req.headers().get("x-amz-target") {
            Some(target) if target == "AmazonAthena.GetWorkGroup" => format!(
                r#"{{"WorkGroup": {{"Name": "my_work_group", "Configuration": {{"EngineVersion": {{"EffectiveEngineVersion": {effective_engine_version:?}}}}}}}}}"#
            ),
            _ => String::new(),
        };
        http::Response::builder().status(200).body(body).unwrap()
    }

    #[fixture]
    fn configured_db() -> AthenaDatabase {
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
        db
    }

    mod stream_endpoint {
        use super::*;
        use aws_sdk_athena::config::Region;
        use aws_types::service_config::LoadServiceConfig;

        fn resolve(option: Option<&str>, config: SdkConfig) -> Result<String> {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap_or_else(|e| panic!("could not build test runtime: {e}"));
            rt.block_on(stream_endpoint(option, &config))
        }

        fn us_east_1() -> aws_types::sdk_config::Builder {
            SdkConfig::builder().region(Region::new("us-east-1"))
        }

        #[derive(Debug)]
        struct OfflineServiceConfig(&'static str);

        impl LoadServiceConfig for OfflineServiceConfig {
            fn load_config(&self, key: ServiceConfigKey<'_>) -> Option<String> {
                assert_eq!(key.service_id(), "Athena");
                assert_eq!(key.env(), "AWS_ENDPOINT_URL");
                assert_eq!(key.profile(), "endpoint_url");
                Some(self.0.to_string())
            }
        }

        #[rstest]
        #[case::regional(None, us_east_1(), "https://athena.us-east-1.amazonaws.com")]
        #[case::global_endpoint_url(
            None,
            us_east_1().endpoint_url("https://aws.example.test"),
            "https://aws.example.test"
        )]
        #[case::service_over_global(
            None,
            us_east_1()
                .endpoint_url("https://aws.example.test")
                .service_config(OfflineServiceConfig("https://athena-service.example.test")),
            "https://athena-service.example.test"
        )]
        #[case::option_over_global(
            Some("https://athena.example.test/"),
            us_east_1().endpoint_url("https://aws.example.test"),
            "https://athena.example.test/"
        )]
        fn test_resolves_the_stream_endpoint_by_precedence(
            #[case] option: Option<&str>,
            #[case] config: aws_types::sdk_config::Builder,
            #[case] expected: &str,
        ) {
            assert_that!(resolve(option, config.build()), ok(eq(expected)));
        }

        #[test]
        fn test_fails_without_a_region() {
            let result = resolve(None, SdkConfig::builder().build());

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        starts_with("[athena] could not resolve the Athena endpoint: ")
                    )
                ])
            );
        }
    }

    mod set_option {
        use super::*;

        #[test]
        fn test_rejects_an_unknown_option() {
            let mut db = AthenaDatabase::default();

            let result = db.set_option(
                OptionDatabase::Other("athena.unknown".to_string()),
                OptionValue::String("value".to_string()),
            );

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::NotImplemented)),
                    field!(Error.message, contains_substring("athena.unknown")),
                ])
            );
        }

        #[rstest]
        #[case("athena.aws.region", "eu-west-1")]
        #[case("athena.work_group", "my_work_group")]
        #[case("athena.catalog", "my_catalog")]
        #[case("athena.schema", "my_schema")]
        #[case("athena.auth_type", "profile")]
        #[case("athena.output_location", "s3://bucket/prefix/")]
        fn test_can_get_a_set_option(#[case] key: &str, #[case] value: &str) {
            let mut db = AthenaDatabase::default();
            db.set_option(
                OptionDatabase::Other(key.to_string()),
                OptionValue::String(value.to_string()),
            )
            .unwrap();

            let result = db.get_option_string(OptionDatabase::Other(key.to_string()));

            assert_that!(result, ok(eq(value)));
        }
    }

    mod get_option {
        use super::*;

        #[rstest]
        #[case("athena.statement.read_batch_rows", "16384")]
        #[case("athena.statement.unload_reader.datafusion.target_partitions", "16")]
        #[case("athena.work_group", "primary")]
        #[case("athena.auth_type", "iam")]
        fn test_returns_the_default(#[case] key: &str, #[case] expected: &str) {
            let db = AthenaDatabase::default();

            let result = db.get_option_string(OptionDatabase::Other(key.to_string()));

            assert_that!(result, ok(eq(expected)));
        }
    }

    mod set_work_group_option {
        use super::*;

        mod uri {
            use super::*;

            fn workgroup_option_value_after_setting_uri(uri: &str) -> Result<String> {
                let mut database = AthenaDatabase::default();
                database.set_option(OptionDatabase::Uri, OptionValue::String(uri.to_string()))?;
                database.get_option_string(OptionDatabase::Other("athena.work_group".to_string()))
            }

            #[test]
            fn test_sets_the_workgroup_from_the_host() {
                let workgroup = workgroup_option_value_after_setting_uri("athena://myworkgroup");

                assert_that!(workgroup, ok(eq("myworkgroup")));
            }

            #[test]
            fn test_empty_host_sets_the_primary_workgroup() {
                let workgroup = workgroup_option_value_after_setting_uri("athena://");

                assert_that!(workgroup, ok(eq("primary")));
            }

            #[rstest]
            #[case("jdbc:athena://myworkgroup")]
            #[case("https://myworkgroup")]
            fn test_rejects_a_non_athena_scheme(#[case] uri: &str) {
                let mut database = AthenaDatabase::default();

                let result =
                    database.set_option(OptionDatabase::Uri, OptionValue::String(uri.to_string()));

                assert_that!(
                    result,
                    err(field!(&Error.status, eq(Status::InvalidArguments)))
                );
            }
        }
    }

    mod validate_auth_options {
        use super::*;

        mod when_auth_type_is_iam {
            use super::*;

            #[test]
            fn test_accepts_no_credential_options() {
                let result = validate_auth_options(AuthType::Iam, None, None, None, None);

                assert_that!(result, ok(anything()));
            }

            #[rstest]
            #[case(Some("AKIA"), None, None)]
            #[case(None, Some("secret"), None)]
            #[case(None, None, Some("token"))]
            fn test_does_not_accept_access_keys(
                #[case] access_key_id: Option<&str>,
                #[case] secret_access_key: Option<&str>,
                #[case] session_token: Option<&str>,
            ) {
                let result = validate_auth_options(
                    AuthType::Iam,
                    access_key_id,
                    secret_access_key,
                    session_token,
                    None,
                );

                assert_that!(
                    result,
                    err(field!(&Error.status, eq(Status::InvalidArguments)))
                );
            }

            #[test]
            fn test_does_not_accept_a_profile() {
                let result = validate_auth_options(AuthType::Iam, None, None, None, Some("dev"));

                assert_that!(
                    result,
                    err(field!(&Error.status, eq(Status::InvalidArguments)))
                );
            }
        }

        mod when_auth_type_is_access_key {
            use super::*;

            #[test]
            fn test_accepts_access_keys() {
                let result = validate_auth_options(
                    AuthType::AccessKey,
                    Some("AKIA"),
                    Some("secret"),
                    Some("token"),
                    None,
                );

                assert_that!(result, ok(anything()));
            }

            #[test]
            fn test_does_not_accept_a_profile() {
                let result = validate_auth_options(
                    AuthType::AccessKey,
                    Some("AKIA"),
                    Some("secret"),
                    None,
                    Some("dev"),
                );

                assert_that!(
                    result,
                    err(field!(&Error.status, eq(Status::InvalidArguments)))
                );
            }
        }

        mod when_auth_type_is_profile {
            use super::*;

            #[test]
            fn test_accepts_a_profile() {
                let result =
                    validate_auth_options(AuthType::Profile, None, None, None, Some("dev"));

                assert_that!(result, ok(anything()));
            }

            #[rstest]
            #[case(Some("AKIA"), None, None)]
            #[case(None, Some("secret"), None)]
            #[case(None, None, Some("token"))]
            fn test_does_not_accept_access_keys(
                #[case] access_key_id: Option<&str>,
                #[case] secret_access_key: Option<&str>,
                #[case] session_token: Option<&str>,
            ) {
                let result = validate_auth_options(
                    AuthType::Profile,
                    access_key_id,
                    secret_access_key,
                    session_token,
                    Some("dev"),
                );

                assert_that!(
                    result,
                    err(field!(&Error.status, eq(Status::InvalidArguments)))
                );
            }
        }
    }

    mod set_glue_endpoint_option {
        use super::*;
        use adbc_core::options::ObjectDepth;
        use arrow_array::RecordBatchReader;

        const GLUE_ENDPOINT: &str = "http://glue.localhost:1234";
        const ATHENA_ENDPOINT: &str = "http://athena.localhost:1234";

        fn set(db: &mut AthenaDatabase, key: &str, value: &str) {
            db.set_option(
                OptionDatabase::Other(key.to_string()),
                OptionValue::String(value.to_string()),
            )
            .unwrap();
        }

        /// Lists catalogs, which calls both Athena and Glue, and returns the
        /// URIs of the Athena and Glue requests.
        fn request_uris_when_listing_catalogs(db: AthenaDatabase) -> (Vec<String>, Vec<String>) {
            let requests = Arc::new(Mutex::new(Vec::new()));
            let recorded = Arc::clone(&requests);
            let http_client = infallible_client_fn(move |req| {
                let target = req
                    .headers()
                    .get("x-amz-target")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_string();
                recorded
                    .lock()
                    .unwrap()
                    .push((target.clone(), req.uri().to_string()));
                let body = match target.as_str() {
                    "AmazonAthena.GetWorkGroup" => {
                        return valid_work_group_response(&req, "Athena engine version 3");
                    }
                    "AmazonAthena.ListDataCatalogs" => r#"{"DataCatalogsSummary": []}"#,
                    "AWSGlue.GetCatalogs" => r#"{"CatalogList": []}"#,
                    _ => "",
                };
                http::Response::builder()
                    .status(200)
                    .body(body.to_string())
                    .unwrap()
            });
            let builder = aws_config::defaults(aws_config::BehaviorVersion::latest())
                .http_client(http_client);
            let conn = db.create_connection(vec![], builder).unwrap();

            let reader = conn
                .get_objects(ObjectDepth::Catalogs, None, None, None, None, None)
                .unwrap();
            let _ = reader.schema();
            for batch in reader {
                batch.unwrap();
            }

            let requests = requests.lock().unwrap();
            let uris_for = |prefix: &str| {
                requests
                    .iter()
                    .filter(|(target, _)| target.starts_with(prefix))
                    .map(|(_, uri)| uri.clone())
                    .collect::<Vec<_>>()
            };
            (uris_for("AmazonAthena."), uris_for("AWSGlue."))
        }

        #[test]
        fn test_has_no_initial_endpoint() {
            let db = AthenaDatabase::default();

            let res = db.get_option_string(OptionDatabase::Other(
                "athena.aws.glue_endpoint".to_string(),
            ));

            assert_that!(
                res,
                err(all![
                    field!(&Error.status, eq(Status::NotFound)),
                    field!(
                        Error.message,
                        contains_substring("athena.aws.glue_endpoint")
                    ),
                ])
            );
        }

        #[test]
        fn test_can_get_configured_endpoint() {
            let mut db = AthenaDatabase::default();
            set(&mut db, "athena.aws.glue_endpoint", GLUE_ENDPOINT);

            let res = db.get_option_string(OptionDatabase::Other(
                "athena.aws.glue_endpoint".to_string(),
            ));

            assert_that!(res, ok(eq(GLUE_ENDPOINT)));
        }

        #[test]
        fn test_rejects_an_empty_endpoint() {
            let mut db = AthenaDatabase::default();

            let res = db.set_option(
                OptionDatabase::Other("athena.aws.glue_endpoint".to_string()),
                OptionValue::String("".to_string()),
            );

            assert_that!(
                res,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        contains_substring("Glue endpoint cannot be empty")
                    ),
                ])
            );
        }

        #[rstest]
        fn test_glue_requests_use_the_glue_endpoint(mut configured_db: AthenaDatabase) {
            set(
                &mut configured_db,
                "athena.aws.glue_endpoint",
                GLUE_ENDPOINT,
            );

            let (_, glue_uris) = request_uris_when_listing_catalogs(configured_db);

            assert_that!(
                glue_uris,
                all![not(is_empty()), each(starts_with(GLUE_ENDPOINT))]
            );
        }

        #[rstest]
        fn test_athena_requests_do_not_use_the_glue_endpoint(mut configured_db: AthenaDatabase) {
            set(
                &mut configured_db,
                "athena.aws.glue_endpoint",
                GLUE_ENDPOINT,
            );

            let (athena_uris, _) = request_uris_when_listing_catalogs(configured_db);

            assert_that!(
                athena_uris,
                all![
                    not(is_empty()),
                    each(contains_substring("athena.us-east-1"))
                ]
            );
        }

        #[rstest]
        fn test_glue_requests_do_not_use_the_athena_endpoint(mut configured_db: AthenaDatabase) {
            set(
                &mut configured_db,
                "athena.aws.athena_endpoint",
                ATHENA_ENDPOINT,
            );

            let (_, glue_uris) = request_uris_when_listing_catalogs(configured_db);

            assert_that!(
                glue_uris,
                all![not(is_empty()), each(contains_substring("glue.us-east-1"))]
            );
        }
    }

    mod set_athena_endpoint_option {
        use super::*;

        #[test]
        fn test_has_no_initial_endpoint() {
            let db = AthenaDatabase::default();
            let res = db.get_option_string(OptionDatabase::Other(
                "athena.aws.athena_endpoint".to_string(),
            ));
            assert_that!(
                res,
                err(all![
                    field!(&Error.status, eq(adbc_core::error::Status::NotFound)),
                    field!(
                        Error.message,
                        all![
                            contains_substring("unknown option"),
                            contains_substring("athena.aws.athena_endpoint")
                        ]
                    ),
                ])
            );
        }

        #[test]
        fn test_can_get_configured_endpoint() {
            let mut db = AthenaDatabase::default();
            let opt = OptionDatabase::Other("athena.aws.athena_endpoint".to_string());
            db.set_option(
                opt.clone(),
                OptionValue::String("http://localhost:1234".to_string()),
            )
            .expect("the athena.aws.athena_endpoint option to be set");

            assert_that!(db.get_option_string(opt), ok(eq("http://localhost:1234")));
        }

        #[rstest]
        fn test_connection_uses_default_athena_endpoint(configured_db: AthenaDatabase) {
            let (http_client, rx) = capture_request(None);
            let builder = aws_config::defaults(aws_config::BehaviorVersion::latest())
                .http_client(http_client);
            let _ = configured_db.create_connection(vec![], builder);

            let request = rx.expect_request();
            assert_that!(request.uri(), contains_substring("athena.us-east-1"));
        }

        #[rstest]
        fn test_connection_uses_overridden_athena_endpoint(mut configured_db: AthenaDatabase) {
            let endpoint = "http://localhost:1234";
            configured_db
                .set_option(
                    OptionDatabase::Other("athena.aws.athena_endpoint".to_string()),
                    OptionValue::String(endpoint.to_string()),
                )
                .expect("the athena.aws.athena_endpoint option to be set");

            // create_connection validates the workgroup with GetWorkGroup, which is
            // the first request sent by the Athena client.
            let (http_client, rx) = capture_request(None);
            let builder = aws_config::defaults(aws_config::BehaviorVersion::latest())
                .http_client(http_client);
            let _ = configured_db.create_connection(vec![], builder);

            let request = rx.expect_request();
            assert_that!(request.uri(), starts_with(endpoint));
        }

        #[test]
        fn test_connection_rejects_empty_athena_endpoint() {
            let mut db = AthenaDatabase::default();
            let res = db.set_option(
                OptionDatabase::Other("athena.aws.athena_endpoint".to_string()),
                OptionValue::String("".to_string()),
            );
            assert_that!(
                res,
                err(all![
                    field!(
                        &Error.status,
                        eq(adbc_core::error::Status::InvalidArguments)
                    ),
                    field!(
                        Error.message,
                        contains_substring("Athena endpoint cannot be empty")
                    )
                ])
            );
        }

        #[rstest]
        fn test_athena_endpoint_is_not_used_for_s3(mut configured_db: AthenaDatabase) {
            let endpoint = "http://localhost:1234";
            configured_db
                .set_option(
                    OptionDatabase::Other("athena.aws.athena_endpoint".to_string()),
                    OptionValue::String(endpoint.to_string()),
                )
                .expect("the athena.aws.athena_endpoint option to be set");
            configured_db
                .set_option(
                    OptionDatabase::Other("athena.ingest.staging_location".to_string()),
                    OptionValue::String("s3://staging-bucket/staging/".to_string()),
                )
                .expect("the athena.ingest.staging_location option to be set");
            let requests = Arc::new(Mutex::new(Vec::new()));
            let recorded = Arc::clone(&requests);
            let http_client = infallible_client_fn(move |req| {
                let target = req
                    .headers()
                    .get("x-amz-target")
                    .and_then(|v| v.to_str().ok());
                let is_athena_request = target.map_or(false, |v| v.starts_with("AmazonAthena"));
                let is_work_group_request =
                    target.map_or(false, |v| v == "AmazonAthena.GetWorkGroup");
                if !is_athena_request {
                    recorded.lock().unwrap().push(req.uri().to_string());
                }
                if is_work_group_request {
                    valid_work_group_response(&req, "Athena engine version 3")
                } else {
                    http::Response::builder()
                        .status(200)
                        .body(String::new())
                        .unwrap()
                }
            });

            // ensure an S3 API call by initiating a bulk ingest
            let builder = aws_config::defaults(aws_config::BehaviorVersion::latest())
                .http_client(http_client);
            let mut conn = configured_db.create_connection(vec![], builder).unwrap();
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
                RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1, 2, 3]))])
                    .unwrap();
            stmt.bind(batch).unwrap();
            // the statement will fail because of the faked HTTP responses
            // but that is ok, we are only interested in the S3 calls
            let _ = stmt.execute_update();

            let requests = requests.lock().unwrap();
            assert_that!(
                *requests,
                all![
                    not(is_empty()),
                    each(not(contains_substring("localhost:1234")))
                ]
            );
        }
    }

    mod connecting {
        use super::*;
        use tracing_test::traced_test;

        #[rstest]
        fn test_loads_the_work_group(mut configured_db: AthenaDatabase) {
            configured_db
                .set_option(
                    OptionDatabase::Other("athena.work_group".to_string()),
                    OptionValue::String("my_work_group".to_string()),
                )
                .unwrap();
            let (http_client, rx) = capture_request(None);
            let builder = aws_config::defaults(aws_config::BehaviorVersion::latest())
                .http_client(http_client);

            let _ = configured_db.create_connection(vec![], builder);

            let request = rx.expect_request();
            assert_that!(
                request.headers().get("x-amz-target"),
                some(eq("AmazonAthena.GetWorkGroup"))
            );
            let body: serde_json::Value =
                serde_json::from_slice(request.body().bytes().unwrap()).unwrap();
            assert_that!(body["WorkGroup"], eq("my_work_group"));
        }

        #[rstest]
        fn test_user_agent(configured_db: AthenaDatabase) {
            let (http_client, rx) = capture_request(None);
            let builder = aws_config::defaults(aws_config::BehaviorVersion::latest())
                .http_client(http_client);
            let _ = configured_db.create_connection(vec![], builder);

            let request = rx.expect_request();
            let user_agent = request
                .headers()
                .get("User-Agent")
                .expect("User-Agent header to be set");
            assert_that!(user_agent, contains_regex(r"lib/AthenaADBC/\d+\.\d+\.\d+"));
        }

        /// Connects `configured_db` through an http client whose work group reports
        /// `effective_engine_version`, counting every request it receives.
        const STREAM_NOT_SUPPORTED_ON_ENGINE_V3: &str = "[athena] could not set athena.statement.execution_mode: \"getqueryresultstream\" is not supported by Athena engine version 3; supported values are \"auto\", \"getqueryresults\", \"unload_parquet\"";

        fn connect_counting_requests(
            configured_db: &AthenaDatabase,
            effective_engine_version: &'static str,
        ) -> (AthenaConnection, Arc<AtomicUsize>) {
            let requests = Arc::new(AtomicUsize::new(0));
            let http_client = infallible_client_fn({
                let requests = Arc::clone(&requests);
                move |req| {
                    requests.fetch_add(1, Ordering::SeqCst);
                    valid_work_group_response(&req, effective_engine_version)
                }
            });
            let builder = aws_config::defaults(aws_config::BehaviorVersion::latest())
                .http_client(http_client);
            let connection = configured_db
                .create_connection(vec![], builder)
                .unwrap_or_else(|e| panic!("create_connection failed: {e}"));
            (connection, requests)
        }

        fn vendor_version(connection: &AthenaConnection) -> String {
            let mut info = connection
                .get_info(Some(HashSet::from([InfoCode::VendorVersion])))
                .unwrap_or_else(|e| panic!("get_info failed: {e}"));
            let batch = info
                .next()
                .unwrap_or_else(|| panic!("get_info returned no batch"))
                .unwrap_or_else(|e| panic!("get_info batch failed: {e}"));
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<UnionArray>()
                .unwrap_or_else(|| panic!("info_value is not a union"));
            values.child(0).as_string::<i32>().value(0).to_string()
        }

        #[rstest]
        #[case("Athena engine version 3")]
        #[case("Athena DuckDB")]
        fn test_reports_the_engine_version_loaded_at_connect_as_the_vendor_version(
            configured_db: AthenaDatabase,
            #[case] effective_engine_version: &'static str,
        ) {
            let (connection, _) =
                connect_counting_requests(&configured_db, effective_engine_version);

            assert_that!(vendor_version(&connection), eq(effective_engine_version));
        }

        #[rstest]
        fn test_rejects_the_stream_execution_mode_on_an_engine_v3_work_group(
            mut configured_db: AthenaDatabase,
        ) {
            configured_db
                .set_option(
                    OptionDatabase::Other("athena.statement.execution_mode".to_string()),
                    OptionValue::String("getqueryresultstream".to_string()),
                )
                .unwrap_or_else(|e| panic!("set_option failed: {e}"));
            let http_client = infallible_client_fn(|req| {
                valid_work_group_response(&req, "Athena engine version 3")
            });
            let builder = aws_config::defaults(aws_config::BehaviorVersion::latest())
                .http_client(http_client);

            let result = configured_db.create_connection(vec![], builder).map(|_| ());

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(Error.message, eq(STREAM_NOT_SUPPORTED_ON_ENGINE_V3))
                ])
            );
        }

        #[rstest]
        fn test_rejects_the_stream_execution_mode_on_an_engine_v3_connection(
            configured_db: AthenaDatabase,
        ) {
            let (mut connection, _) =
                connect_counting_requests(&configured_db, "Athena engine version 3");
            let option = OptionConnection::Other("athena.statement.execution_mode".to_string());

            let result = connection.set_option(
                option.clone(),
                OptionValue::String("getqueryresultstream".to_string()),
            );

            assert_that!(
                result,
                err(field!(Error.message, eq(STREAM_NOT_SUPPORTED_ON_ENGINE_V3)))
            );
            assert_that!(connection.get_option_string(option), ok(eq("auto")));
        }

        #[rstest]
        fn test_accepts_the_stream_execution_mode_on_an_athena_duckdb_connection(
            configured_db: AthenaDatabase,
        ) {
            let (mut connection, _) = connect_counting_requests(&configured_db, "Athena DuckDB");
            let option = OptionConnection::Other("athena.statement.execution_mode".to_string());

            connection
                .set_option(
                    option.clone(),
                    OptionValue::String("getqueryresultstream".to_string()),
                )
                .unwrap_or_else(|e| panic!("set_option failed: {e}"));

            assert_that!(
                connection.get_option_string(option),
                ok(eq("getqueryresultstream"))
            );
        }

        #[rstest]
        fn test_get_info_does_not_read_the_work_group_again(configured_db: AthenaDatabase) {
            let (connection, requests) =
                connect_counting_requests(&configured_db, "Athena engine version 3");

            vendor_version(&connection);

            assert_that!(requests.load(Ordering::SeqCst), eq(1));
        }

        #[rstest]
        #[traced_test]
        fn test_logs_the_work_group_and_engine_version_when_connected(
            mut configured_db: AthenaDatabase,
        ) {
            configured_db
                .set_option(
                    OptionDatabase::Other("athena.work_group".to_string()),
                    OptionValue::String("my_work_group".to_string()),
                )
                .unwrap();
            let http_client = infallible_client_fn(|req| {
                valid_work_group_response(&req, "Athena engine version 3")
            });
            let builder = aws_config::defaults(aws_config::BehaviorVersion::latest())
                .http_client(http_client);

            configured_db.create_connection(vec![], builder).unwrap();

            assert!(logs_contain("connected"));
            assert!(logs_contain(r#"work_group="my_work_group""#));
            assert!(logs_contain(r#"engine_version="Athena engine version 3""#));
        }

        #[rstest]
        fn test_keeps_one_runtime_for_later_connections(configured_db: AthenaDatabase) {
            let builder = || {
                aws_config::defaults(aws_config::BehaviorVersion::latest()).http_client(
                    infallible_client_fn(|req| {
                        valid_work_group_response(&req, "Athena engine version 3")
                    }),
                )
            };
            configured_db.create_connection(vec![], builder()).unwrap();
            let first = Arc::clone(configured_db.rt.lock().unwrap().as_ref().unwrap());

            configured_db.create_connection(vec![], builder()).unwrap();

            let second = Arc::clone(configured_db.rt.lock().unwrap().as_ref().unwrap());
            assert_that!(Arc::as_ptr(&first), eq(Arc::as_ptr(&second)));
        }

        mod when_loading_the_engine_version {
            use super::*;

            fn connect_with_work_group_response(
                configured_db: &AthenaDatabase,
                status: u16,
                body: &'static str,
            ) -> Result<AthenaConnection> {
                let http_client = infallible_client_fn(move |req| {
                    let body = match req.headers().get("x-amz-target") {
                        Some(target) if target == "AmazonAthena.GetWorkGroup" => body,
                        _ => "",
                    };
                    http::Response::builder()
                        .status(status)
                        .header("x-amzn-ErrorType", error_type(status, body))
                        .body(body.to_string())
                        .unwrap_or_else(|e| panic!("could not build response: {e}"))
                });
                let builder = aws_config::defaults(aws_config::BehaviorVersion::latest())
                    .http_client(http_client)
                    .retry_config(aws_config::retry::RetryConfig::disabled());
                configured_db.create_connection(vec![], builder)
            }

            fn error_type(status: u16, body: &str) -> &'static str {
                if status == 200 {
                    return "";
                }
                for code in [
                    "InvalidRequestException",
                    "UnrecognizedClientException",
                    "AccessDeniedException",
                    "InternalServerException",
                    "TooManyRequestsException",
                ] {
                    if body.contains(code) {
                        return code;
                    }
                }
                ""
            }

            fn work_group_with(effective_engine_version: &str) -> String {
                format!(
                    r#"{{"WorkGroup": {{"Name": "my_work_group", "Configuration": {{"EngineVersion": {{"EffectiveEngineVersion": {effective_engine_version:?}}}}}}}}}"#
                )
            }

            #[rstest]
            #[case("Athena engine version 3")]
            #[case("Athena DuckDB")]
            fn test_connects_when_the_engine_version_is_recognized(
                configured_db: AthenaDatabase,
                #[case] effective_engine_version: &str,
            ) {
                let body: &'static str =
                    Box::leak(work_group_with(effective_engine_version).into_boxed_str());

                let res = connect_with_work_group_response(&configured_db, 200, body);

                assert_that!(res.map(|_| ()), ok(eq(&())));
            }

            #[rstest]
            fn test_rejects_an_unrecognized_engine_version(configured_db: AthenaDatabase) {
                let body: &'static str =
                    Box::leak(work_group_with("Athena engine version 4").into_boxed_str());

                let res = connect_with_work_group_response(&configured_db, 200, body);

                assert_that!(
                    res.map(|_| ()),
                    err(all![
                        field!(&Error.status, eq(Status::InvalidArguments)),
                        field!(
                            Error.message,
                            contains_substring(
                                "unsupported engine version \"Athena engine version 4\" in work group \"primary\""
                            )
                        )
                    ])
                );
            }

            #[rstest]
            #[case::without_a_work_group(r#"{}"#)]
            #[case::without_a_configuration(r#"{"WorkGroup": {"Name": "primary"}}"#)]
            #[case::without_an_engine_version(
                r#"{"WorkGroup": {"Name": "primary", "Configuration": {}}}"#
            )]
            #[case::without_an_effective_engine_version(
                r#"{"WorkGroup": {"Name": "primary", "Configuration": {"EngineVersion": {"SelectedEngineVersion": "AUTO"}}}}"#
            )]
            fn test_rejects_a_work_group_without_an_effective_engine_version(
                configured_db: AthenaDatabase,
                #[case] body: &'static str,
            ) {
                let res = connect_with_work_group_response(&configured_db, 200, body);

                assert_that!(
                    res.map(|_| ()),
                    err(all![
                        field!(&Error.status, eq(Status::InvalidState)),
                        field!(
                            Error.message,
                            contains_substring(
                                "engine version could not be determined from the work group \"primary\""
                            )
                        )
                    ])
                );
            }

            #[rstest]
            fn test_rejects_an_unknown_work_group(configured_db: AthenaDatabase) {
                let res = connect_with_work_group_response(
                    &configured_db,
                    400,
                    r#"{"__type": "InvalidRequestException", "Message": "WorkGroup primary is not found."}"#,
                );

                assert_that!(
                    res.map(|_| ()),
                    err(all![
                        field!(&Error.status, eq(Status::InvalidArguments)),
                        field!(
                            Error.message,
                            contains_substring("work group \"primary\" not found")
                        )
                    ])
                );
            }

            #[rstest]
            #[case("UnrecognizedClientException", 400, Status::Unauthenticated)]
            #[case("AccessDeniedException", 400, Status::Unauthorized)]
            #[case("InternalServerException", 500, Status::Internal)]
            #[case("TooManyRequestsException", 400, Status::IO)]
            fn test_reports_other_service_errors_with_a_matching_status(
                configured_db: AthenaDatabase,
                #[case] code: &'static str,
                #[case] http_status: u16,
                #[case] expected_status: Status,
            ) {
                let body: &'static str = Box::leak(
                    format!(r#"{{"__type": {code:?}, "Message": "request failed"}}"#)
                        .into_boxed_str(),
                );

                let res = connect_with_work_group_response(&configured_db, http_status, body);

                assert_that!(
                    res.map(|_| ()),
                    err(all![
                        field!(&Error.status, eq(expected_status)),
                        field!(
                            Error.message,
                            all![
                                contains_substring("validate credentials"),
                                contains_substring(code)
                            ]
                        )
                    ])
                );
            }
        }
    }
}
