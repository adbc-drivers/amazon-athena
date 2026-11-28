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

use crate::auth::options::AuthOptions;
use crate::auth::registry::{self, AUTH_TYPE, AuthInputs, AuthType};
use crate::connection::AthenaConnection;
use crate::engine::{DUCKDB, EngineProfile, V3};
use crate::error::ErrorHelper;
use crate::results::stream::ResultStreamClient;
use crate::state::{AthenaState, ConnectionConfiguration, validate_execution_mode};
use adbc_core::error::{Error, Result};
use adbc_core::options::{OptionConnection, OptionDatabase, OptionValue};
use adbc_core::{Database, Optionable};
use aws_config::{ConfigLoader, SdkConfig};
use aws_runtime::env_config::file::EnvConfigFiles;
use aws_sdk_athena::config::IdentityCache;
use aws_sdk_athena::operation::get_work_group::GetWorkGroupError;
use driverbase::error::ErrorHelper as _;
use iref::Uri;
use std::sync::{Arc, Mutex};
use tokio::runtime::Runtime;

pub struct AthenaDatabase {
    auth_type: &'static AuthType,
    auth_options: AuthOptions,
    athena_endpoint: Option<String>,
    glue_endpoint: Option<String>,
    rt: Mutex<Option<Arc<Runtime>>>,
    connection_configuration: ConnectionConfiguration,
    profile_files: EnvConfigFiles,
    /// Whether `athena.work_group` was set, which takes precedence over the
    /// work group in the URI whichever is set first.
    work_group_set: bool,
    /// Whether `athena.aws.region` was set, which takes precedence over the
    /// region in the URI whichever is set first.
    region_set: bool,
}

impl Default for AthenaDatabase {
    fn default() -> Self {
        Self {
            rt: Mutex::new(None),
            auth_type: registry::DEFAULT,
            auth_options: AuthOptions::default(),
            athena_endpoint: None,
            glue_endpoint: None,
            connection_configuration: ConnectionConfiguration::default(),
            profile_files: EnvConfigFiles::default(),
            work_group_set: false,
            region_set: false,
        }
    }
}

const URI_FORM: &str = "athena://[region][/work_group]";

/// The settings an `athena://[region][/work_group]` URI carries.
#[derive(Debug, PartialEq)]
struct UriSettings {
    region: Option<String>,
    work_group: String,
}

fn uri_error(message: impl Into<String>) -> adbc_core::error::Error {
    ErrorHelper::invalid_argument()
        .context("parse URI")
        .message(message.into())
        .to_adbc()
}

/// Whether `name` has the shape of an AWS region name, such as `us-east-1`,
/// `us-gov-west-1` or `eusc-de-east-1`: two or more lowercase words, then a
/// number.
fn is_region_name(name: &str) -> bool {
    let parts: Vec<&str> = name.split('-').collect();
    let [first, middle @ .., last] = parts.as_slice() else {
        return false;
    };
    first.len() >= 2
        && first.chars().all(|c| c.is_ascii_lowercase())
        && !middle.is_empty()
        && middle
            .iter()
            .all(|part| !part.is_empty() && part.chars().all(|c| c.is_ascii_lowercase()))
        && !last.is_empty()
        && last.chars().all(|c| c.is_ascii_digit())
}

/// Parse an ADBC URI of the form `athena://[region][/work_group]`. The work
/// group defaults to `"primary"`; without a region, the AWS SDK's default
/// region applies.
fn parse_uri(uri: &str) -> Result<UriSettings> {
    let parsed = Uri::new(uri).map_err(|e| uri_error(e.to_string()))?;
    if parsed.scheme().as_str() != "athena" {
        return Err(uri_error(format!(
            "URI scheme must be \"athena\" (got {:?})",
            parsed.scheme().as_str()
        )));
    }
    if parsed.user_info().is_some()
        || parsed.port().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(uri_error(format!(
            "the URI takes only a region and a work group: {URI_FORM}"
        )));
    }
    let host = parsed.host().map(|h| h.as_str()).unwrap_or("");
    let region = if host.is_empty() {
        None
    } else if is_region_name(host) {
        Some(host.to_string())
    } else {
        return Err(uri_error(format!(
            "{host:?} is not an AWS region name; the URI form is {URI_FORM}"
        )));
    };
    let path = parsed.path().as_str();
    let path = path.strip_prefix('/').unwrap_or(path);
    let path = path.strip_suffix('/').unwrap_or(path);
    if path.contains('/') {
        return Err(uri_error(format!(
            "the URI path takes only a work group: {URI_FORM}"
        )));
    }
    let work_group = if path.is_empty() { "primary" } else { path };
    Ok(UriSettings {
        region,
        work_group: work_group.to_string(),
    })
}

impl AthenaDatabase {
    fn auth_inputs<'a>(&'a self, base: &'a SdkConfig) -> AuthInputs<'a> {
        AuthInputs {
            options: &self.auth_options,
            base,
            profile_files: &self.profile_files,
            work_group: &self.connection_configuration.work_group,
        }
    }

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

        let auth_type = self.auth_type;
        let auth_options = &self.auth_options;
        let athena_endpoint = self.athena_endpoint.clone();
        let glue_endpoint = self.glue_endpoint.clone();
        let connection_configuration = &self.connection_configuration;

        auth_type.validate(auth_options)?;

        let (athena_client, glue_client, credentials_provider, config) = rt.block_on(async {
            builder = builder.framework_metadata(
                aws_config::FrameworkMetadata::new("AthenaADBC", Some(env!("CARGO_PKG_VERSION")))
                    .map_err(|e| {
                    ErrorHelper::internal(driverbase::location!())
                        .context("set framework metadata")
                        .message(e.to_string())
                        .to_adbc()
                })?,
            );
            if let Some(region) = connection_configuration.aws_region.as_ref() {
                builder = builder.region(aws_sdk_athena::config::Region::new(region.to_string()));
            }
            builder = auth_type.configure_base(
                builder.profile_files(self.profile_files.clone()),
                auth_options,
            );
            builder = builder.identity_cache(
                IdentityCache::lazy()
                    .load_timeout(auth_type.load_timeout())
                    .build(),
            );
            let base = builder.load().await;
            let provider = auth_type.build(self.auth_inputs(&base))?;
            let config = base.to_builder().credentials_provider(provider).build();
            let credentials_provider = config.credentials_provider();
            let mut athena_config = aws_sdk_athena::config::Builder::from(&config);
            if let Some(endpoint_url) = &athena_endpoint {
                athena_config = athena_config.endpoint_url(endpoint_url);
            }
            let athena_client = aws_sdk_athena::Client::from_conf(athena_config.build());
            let mut glue_config = aws_sdk_glue::config::Builder::from(&config);
            if let Some(endpoint_url) = glue_endpoint {
                glue_config = glue_config.endpoint_url(endpoint_url);
            }
            let glue_client = aws_sdk_glue::Client::from_conf(glue_config.build());

            Ok::<_, Error>((athena_client, glue_client, credentials_provider, config))
        })?;
        let aws_region: Option<String> = config.region().map(|r| r.to_string());

        let engine = rt.block_on(self.load_engine(&athena_client, connection_configuration))?;
        tracing::debug!(
            work_group = connection_configuration.work_group.as_str(),
            engine_version = engine.version_string(),
            "connected"
        );
        validate_execution_mode(&self.connection_configuration, engine)?;

        let result_stream = rt.block_on(ResultStreamClient::for_connection(
            engine,
            athena_endpoint.as_deref(),
            &config,
            athena_client.config(),
            credentials_provider.clone(),
        ))?;

        let state = AthenaState {
            rt,
            client: athena_client,
            glue_client,
            connection_configuration: ConnectionConfiguration {
                aws_region,
                ..self.connection_configuration.clone()
            },
            engine,
            result_stream,
        };
        Ok(AthenaConnection::new(state))
    }

    /// Loads the specified work group and returns the engine the connection runs on.
    async fn load_engine(
        &self,
        athena_client: &aws_sdk_athena::Client,
        configuration: &ConnectionConfiguration,
    ) -> Result<&'static EngineProfile> {
        let work_group = configuration.work_group.as_str();
        let work_group_configuration = athena_client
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
            })?
            .work_group
            .and_then(|wg| wg.configuration);
        let enforces_configuration = work_group_configuration
            .as_ref()
            .and_then(|c| c.enforce_work_group_configuration)
            .unwrap_or(false);
        let effective_engine_version = work_group_configuration
            .and_then(|c| c.engine_version)
            .and_then(|ev| ev.effective_engine_version);
        let work_group_engine = effective_engine_version
            .as_deref()
            .and_then(EngineProfile::from_version_string);
        match configuration.engine_version {
            Some(engine)
                if enforces_configuration
                    && work_group_engine.is_none_or(|current| !std::ptr::eq(current, engine)) =>
            {
                Err(ErrorHelper::invalid_argument()
                    .context("set athena.engine_version")
                    .message(format!(
                        "work group {work_group:?} has EnforceWorkGroupConfiguration enabled, which allows only its own engine"
                    ))
                    .to_adbc())
            }
            Some(engine) => Ok(engine),
            None => {
                let effective_engine_version = effective_engine_version.ok_or_else(|| {
                    ErrorHelper::invalid_state()
                        .context("determine work group engine version")
                        .message(format!(
                            "engine version could not be determined from the work group {:?}",
                            work_group
                        ))
                        .to_adbc()
                })?;
                work_group_engine.ok_or_else(|| {
                    ErrorHelper::invalid_argument()
                        .context("determine work group engine version")
                        .message(format!(
                            "unsupported engine version {effective_engine_version:?} in work group {work_group:?}"
                        ))
                        .to_adbc()
                })
            }
        }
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
                let settings = parse_uri(v)?;
                if !self.work_group_set {
                    self.connection_configuration.work_group = settings.work_group;
                }
                if !self.region_set {
                    self.connection_configuration.aws_region = settings.region;
                }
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
            (OptionDatabase::Other(k), _) if k.as_str() == AUTH_TYPE => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.auth_type = registry::lookup(v)?;
                Ok(())
            }
            (OptionDatabase::Other(k), _) if registry::find_option(k).is_some() => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.auth_options.set(k, v);
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.aws.region" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.connection_configuration.aws_region = Some(v.to_string());
                self.region_set = true;
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.work_group" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.connection_configuration.work_group = v.to_string();
                self.work_group_set = true;
                Ok(())
            }
            (OptionDatabase::Other(k), _) if k.as_str() == "athena.engine_version" => {
                let v = ErrorHelper::option_as_string(&key, &value)?;
                self.connection_configuration.engine_version =
                    Some(EngineProfile::from_version_string(v).ok_or_else(|| {
                        ErrorHelper::invalid_argument()
                            .context("set athena.engine_version")
                            .message(format!(
                                "value must be one of {:?}, {:?}",
                                V3.version_string(),
                                DUCKDB.version_string()
                            ))
                            .to_adbc()
                    })?);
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
                AUTH_TYPE => Ok(self.auth_type.name().to_string()),
                k if registry::find_option(k).is_some_and(|spec| !spec.is_sensitive()) => self
                    .auth_options
                    .get(k)
                    .map(str::to_string)
                    .ok_or_else(|| ErrorHelper::get_unknown_option(&key).to_adbc()),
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
    use crate::auth::test_support::{build_empty_profile_files, conflicts_with};
    use crate::auth::types::profile::PROFILE;
    use crate::state::shared_examples::{
        accepts_the_stream_execution_mode_on_athena_duckdb,
        rejects_the_stream_execution_mode_on_engine_v3,
    };
    use adbc_core::error::{Error, Result};
    use adbc_core::options::InfoCode;
    use adbc_core::{Connection, error::Status};
    use arrow_array::UnionArray;
    use arrow_array::cast::AsArray;
    use aws_smithy_http_client::test_util::{capture_request, infallible_client_fn};
    use aws_smithy_types::body::SdkBody;
    use aws_types::os_shim_internal::{Env, Fs};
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
        db.profile_files = build_empty_profile_files();
        for (key, value) in [
            ("athena.aws.region", "us-east-1"),
            ("athena.auth.type", "access_key"),
            ("athena.auth.access_key.access_key_id", "AKIDEXAMPLE"),
            ("athena.auth.access_key.secret_access_key", "secret"),
        ] {
            db.set_option(
                OptionDatabase::Other(key.to_string()),
                OptionValue::String(value.to_string()),
            )
            .unwrap();
        }
        db
    }

    /// One request the fake AWS endpoint received.
    #[derive(Clone, Debug)]
    struct SentRequest {
        target: String,
        uri: String,
        authorization: String,
        content_length: String,
        body: String,
    }

    /// An HTTP client that answers Athena and Glue requests with minimal valid
    /// bodies, every other request with an empty 200, and records each request.
    fn build_fake_aws() -> (
        impl aws_smithy_runtime_api::client::http::HttpClient + 'static,
        Arc<Mutex<Vec<SentRequest>>>,
    ) {
        let sent = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&sent);
        let client = infallible_client_fn(move |req| {
            let header = |name: &str| {
                req.headers()
                    .get(name)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_string()
            };
            let target = header("x-amz-target");
            recorded.lock().unwrap().push(SentRequest {
                target: target.clone(),
                uri: req.uri().to_string(),
                authorization: header("authorization"),
                content_length: header("content-length"),
                body: String::from_utf8_lossy(req.body().bytes().unwrap_or_default()).to_string(),
            });
            let response = match target.as_str() {
                "AmazonAthena.GetWorkGroup" => {
                    return valid_work_group_response(&req, "Athena engine version 3");
                }
                "AmazonAthena.ListDataCatalogs" => r#"{"DataCatalogsSummary": []}"#,
                "AWSGlue.GetCatalogs" => r#"{"CatalogList": []}"#,
                _ => "",
            };
            http::Response::builder()
                .status(200)
                .body(response.to_string())
                .unwrap()
        });
        (client, sent)
    }

    /// A config loader that sees no environment variables and no files.
    /// `ProfileChain` still sees the process environment.
    fn build_loader() -> ConfigLoader {
        aws_config::defaults(aws_config::BehaviorVersion::latest())
            .env(Env::from_slice(&[]))
            .fs(Fs::from_slice(&[]))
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
        #[case("athena.auth.type", "profile")]
        #[case("athena.statement.output_location", "s3://bucket/prefix/")]
        #[case("athena.engine_version", "Athena engine version 3")]
        #[case("athena.engine_version", "DuckDB")]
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

        #[rstest]
        #[case::engine_version_4("Athena engine version 4")]
        #[case::old_duckdb_name("Athena DuckDB")]
        #[case::auto("AUTO")]
        #[case::lowercase("duckdb")]
        fn test_rejects_an_unknown_engine_version(#[case] value: &str) {
            let mut db = AthenaDatabase::default();

            let result = db.set_option(
                OptionDatabase::Other("athena.engine_version".to_string()),
                OptionValue::String(value.to_string()),
            );

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(
                        Error.message,
                        contains_substring("\"Athena engine version 3\", \"DuckDB\"")
                    ),
                ])
            );
            assert_that!(
                db.get_option_string(OptionDatabase::Other("athena.engine_version".to_string())),
                err(field!(&Error.status, eq(Status::NotFound)))
            );
        }
    }

    mod get_option {
        use super::*;

        #[rstest]
        #[case("athena.work_group", "primary")]
        #[case("athena.auth.type", "iam")]
        fn test_returns_the_default(#[case] key: &str, #[case] expected: &str) {
            let db = AthenaDatabase::default();

            let result = db.get_option_string(OptionDatabase::Other(key.to_string()));

            assert_that!(result, ok(eq(expected)));
        }

        #[test]
        fn test_returns_the_canonical_auth_type_name() {
            let mut db = AthenaDatabase::default();
            db.set_option(
                OptionDatabase::Other("athena.auth.type".to_string()),
                OptionValue::String("PROFILE".to_string()),
            )
            .unwrap();

            let result =
                db.get_option_string(OptionDatabase::Other("athena.auth.type".to_string()));

            assert_that!(result, ok(eq("profile")));
        }

        #[test]
        fn test_returns_a_non_sensitive_auth_option() {
            let key = "athena.auth.access_key.access_key_id";
            let mut db = AthenaDatabase::default();
            db.set_option(
                OptionDatabase::Other(key.to_string()),
                OptionValue::String("AKIDEXAMPLE".to_string()),
            )
            .unwrap();

            let result = db.get_option_string(OptionDatabase::Other(key.to_string()));

            assert_that!(result, ok(eq("AKIDEXAMPLE")));
        }

        #[test]
        fn test_does_not_return_a_sensitive_auth_option() {
            let key = "athena.auth.access_key.secret_access_key";
            let mut db = AthenaDatabase::default();
            db.set_option(
                OptionDatabase::Other(key.to_string()),
                OptionValue::String("SECRETVALUE".to_string()),
            )
            .unwrap();

            let result = db.get_option_string(OptionDatabase::Other(key.to_string()));

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::NotFound)),
                    field!(Error.message, contains_substring(key)),
                    field!(Error.message, not(contains_substring("SECRETVALUE")))
                ])
            );
        }
    }

    mod set_uri_option {
        use super::*;

        fn uri(value: &str) -> (OptionDatabase, String) {
            (OptionDatabase::Uri, value.to_string())
        }

        fn option(key: &str, value: &str) -> (OptionDatabase, String) {
            (OptionDatabase::Other(key.to_string()), value.to_string())
        }

        fn database_with(options: Vec<(OptionDatabase, String)>) -> Result<AthenaDatabase> {
            let mut database = AthenaDatabase::default();
            for (key, value) in options {
                database.set_option(key, OptionValue::String(value))?;
            }
            Ok(database)
        }

        fn value_of(database: &AthenaDatabase, key: &str) -> Option<String> {
            database
                .get_option_string(OptionDatabase::Other(key.to_string()))
                .ok()
        }

        #[rstest]
        #[case::nothing("athena://", None, "primary")]
        #[case::a_region("athena://us-east-1", Some("us-east-1"), "primary")]
        #[case::a_region_and_a_slash("athena://us-east-1/", Some("us-east-1"), "primary")]
        #[case::a_work_group("athena:///my_work_group", None, "my_work_group")]
        #[case::both(
            "athena://eu-north-1/my_work_group",
            Some("eu-north-1"),
            "my_work_group"
        )]
        #[case::a_trailing_slash(
            "athena://eu-north-1/my_work_group/",
            Some("eu-north-1"),
            "my_work_group"
        )]
        #[case::a_gov_cloud_region("athena://us-gov-west-1/wg", Some("us-gov-west-1"), "wg")]
        #[case::a_sovereign_cloud_region(
            "athena://eusc-de-east-1/wg",
            Some("eusc-de-east-1"),
            "wg"
        )]
        fn test_sets_the_region_and_work_group(
            #[case] value: &str,
            #[case] region: Option<&str>,
            #[case] work_group: &str,
        ) -> Result<()> {
            let database = database_with(vec![uri(value)])?;

            assert_that!(
                value_of(&database, "athena.aws.region").as_deref(),
                eq(region)
            );
            assert_that!(
                value_of(&database, "athena.work_group").as_deref(),
                some(eq(work_group))
            );
            Ok(())
        }

        #[test]
        fn test_a_later_uri_replaces_an_earlier_one() -> Result<()> {
            let database = database_with(vec![
                uri("athena://us-east-1/first"),
                uri("athena:///second"),
            ])?;

            assert_that!(value_of(&database, "athena.aws.region"), none());
            assert_that!(
                value_of(&database, "athena.work_group").as_deref(),
                some(eq("second"))
            );
            Ok(())
        }

        #[rstest]
        #[case::option_first(true)]
        #[case::uri_first(false)]
        fn test_the_options_take_precedence(#[case] option_first: bool) -> Result<()> {
            let options = vec![
                option("athena.aws.region", "eu-west-1"),
                option("athena.work_group", "from_option"),
            ];
            let from_uri = uri("athena://us-east-1/from_uri");
            let all = if option_first {
                options.into_iter().chain([from_uri]).collect()
            } else {
                [from_uri].into_iter().chain(options).collect()
            };

            let database = database_with(all)?;

            assert_that!(
                value_of(&database, "athena.aws.region").as_deref(),
                some(eq("eu-west-1"))
            );
            assert_that!(
                value_of(&database, "athena.work_group").as_deref(),
                some(eq("from_option"))
            );
            Ok(())
        }

        #[rstest]
        #[case::another_scheme("jdbc:athena://us-east-1", "URI scheme must be \"athena\"")]
        #[case::https("https://us-east-1", "URI scheme must be \"athena\"")]
        #[case::a_work_group_as_host(
            "athena://my-work-group",
            "\"my-work-group\" is not an AWS region name"
        )]
        #[case::an_upper_case_region("athena://US-EAST-1", "is not an AWS region name")]
        #[case::two_path_segments("athena://us-east-1/a/b", "the URI path takes only a work group")]
        #[case::a_query(
            "athena://us-east-1/wg?catalog=c",
            "the URI takes only a region and a work group"
        )]
        #[case::a_port(
            "athena://us-east-1:443/wg",
            "the URI takes only a region and a work group"
        )]
        #[case::user_info(
            "athena://user@us-east-1/wg",
            "the URI takes only a region and a work group"
        )]
        fn test_rejects(#[case] value: &str, #[case] message: &str) {
            let result = database_with(vec![uri(value)]);

            assert_that!(
                result.map(|_| ()),
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(Error.message, contains_substring(message))
                ])
            );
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
            let (http_client, sent) = build_fake_aws();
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

            let sent = sent.lock().unwrap();
            let uris_for = |prefix: &str| {
                sent.iter()
                    .filter(|r| r.target.starts_with(prefix))
                    .map(|r| r.uri.clone())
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
    }

    mod resolving_credentials {
        use super::*;
        use adbc_core::options::ObjectDepth;
        use aws_credential_types::Credentials;
        use aws_credential_types::credential_fn::provide_credentials_fn;
        use aws_runtime::env_config::file::EnvConfigFileKind;
        use aws_smithy_runtime_api::http::Request as HttpRequest;

        fn service(request: &SentRequest) -> &'static str {
            match request.target.split_once('.') {
                Some(("AmazonAthena", _)) => "athena",
                Some(("AWSGlue", _)) => "glue",
                _ => "other",
            }
        }

        fn access_key_id(request: &SentRequest) -> String {
            request
                .authorization
                .split_once("Credential=")
                .and_then(|(_, rest)| rest.split_once('/'))
                .map(|(key, _)| key.to_string())
                .unwrap_or_default()
        }

        fn services(requests: &[SentRequest]) -> Vec<&'static str> {
            requests.iter().map(service).collect()
        }

        fn access_key_ids_sent_to(requests: &[SentRequest], to: &str) -> Vec<String> {
            requests
                .iter()
                .filter(|r| service(r) == to)
                .map(access_key_id)
                .collect()
        }

        /// Connects and lists catalogs, returning every request sent.
        fn connect_and_list_catalogs(
            db: AthenaDatabase,
            builder: ConfigLoader,
        ) -> Vec<SentRequest> {
            let (http_client, sent) = build_fake_aws();
            let conn = db
                .create_connection(vec![], builder.http_client(http_client))
                .unwrap_or_else(|e| panic!("create_connection failed: {e}"));
            let reader = conn
                .get_objects(ObjectDepth::Catalogs, None, None, None, None, None)
                .unwrap();
            for batch in reader {
                batch.unwrap();
            }

            sent.lock().unwrap().clone()
        }

        fn build_loader_credentials(access_key_id: &str) -> Credentials {
            Credentials::new(access_key_id, "secret", None, None, "test")
        }

        fn build_db_in_us_east_1() -> AthenaDatabase {
            let mut db = AthenaDatabase::default();
            db.set_option(
                OptionDatabase::Other("athena.aws.region".to_string()),
                OptionValue::String("us-east-1".to_string()),
            )
            .unwrap();
            db
        }

        // access_key is the vehicle: its key differs from the loader's.
        #[rstest]
        #[case("athena")]
        #[case("glue")]
        fn test_signs_every_client_with_the_auth_type_credentials(
            configured_db: AthenaDatabase,
            #[case] to: &str,
        ) {
            let builder =
                build_loader().credentials_provider(build_loader_credentials("AKIDLOADER"));

            let requests = connect_and_list_catalogs(configured_db, builder);

            assert_that!(services(&requests), each(not(eq(&"other"))));
            assert_that!(
                access_key_ids_sent_to(&requests, to),
                all![not(is_empty()), each(eq("AKIDEXAMPLE"))]
            );
        }

        // iam is the vehicle: it resolves through the loader's provider, which counts loads.
        #[test]
        fn test_shares_one_credentials_cache_across_clients() {
            let loads = Arc::new(AtomicUsize::new(0));
            let counted = Arc::clone(&loads);
            let builder = build_loader().credentials_provider(provide_credentials_fn(move || {
                counted.fetch_add(1, Ordering::SeqCst);
                async { Ok(build_loader_credentials("AKIDLOADER")) }
            }));

            let requests = connect_and_list_catalogs(build_db_in_us_east_1(), builder);

            let services: HashSet<&str> = services(&requests).into_iter().collect();
            assert_that!(services, eq(&HashSet::from(["athena", "glue"])));
            assert_that!(loads.load(Ordering::SeqCst), eq(1));
        }

        fn build_db_with_profile(profile: &str) -> AthenaDatabase {
            let mut db = AthenaDatabase::default();
            for (key, value) in [
                ("athena.auth.type", "profile"),
                ("athena.auth.profile.profile_name", profile),
            ] {
                db.set_option(
                    OptionDatabase::Other(key.to_string()),
                    OptionValue::String(value.to_string()),
                )
                .unwrap();
            }
            db
        }

        fn build_dev_profile_files() -> EnvConfigFiles {
            EnvConfigFiles::builder()
                .with_contents(
                    EnvConfigFileKind::Config,
                    "[profile dev]\nregion = eu-west-3\n",
                )
                .with_contents(
                    EnvConfigFileKind::Credentials,
                    "[dev]\naws_access_key_id = AKIDPROFILE\naws_secret_access_key = secret\n",
                )
                .build()
        }

        /// Connects with profile `dev` and returns the first Athena request.
        fn first_request_with_the_dev_profile() -> HttpRequest {
            let (http_client, rx) = capture_request(None);
            let builder = build_loader().http_client(http_client);

            let mut db = build_db_with_profile("dev");
            db.profile_files = build_dev_profile_files();

            let _ = db.create_connection(vec![], builder);

            rx.expect_request()
        }

        fn authorization(request: &HttpRequest) -> String {
            request
                .headers()
                .get("authorization")
                .unwrap_or_default()
                .to_string()
        }

        /// Connects in us-east-1 with `profile` and `profile_files`, and returns
        /// the result and every request sent.
        fn connect_with_profile(
            profile: &str,
            profile_files: EnvConfigFiles,
        ) -> (Result<()>, Vec<SentRequest>) {
            let (http_client, sent) = build_fake_aws();
            let mut db = build_db_with_profile(profile);
            db.profile_files = profile_files;
            db.set_option(
                OptionDatabase::Other("athena.aws.region".to_string()),
                OptionValue::String("us-east-1".to_string()),
            )
            .unwrap();

            let result = db
                .create_connection(vec![], build_loader().http_client(http_client))
                .map(|_| ());

            (result, sent.lock().unwrap().clone())
        }

        // profile is the vehicle: an undefined profile fails when credentials are first resolved.
        #[test]
        fn test_fails_connect_when_the_auth_type_credentials_cannot_be_resolved() {
            let (result, requests) = connect_with_profile("missing", build_dev_profile_files());

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::Unauthenticated)),
                    field!(
                        Error.message,
                        contains_substring("profile `missing` was not defined")
                    )
                ])
            );
            assert_that!(requests.len(), eq(0));
        }

        // profile is the vehicle: its configure_base selects the profile's region.
        #[test]
        fn test_applies_the_auth_type_settings_to_the_athena_client() {
            let request = first_request_with_the_dev_profile();

            assert_that!(
                authorization(&request),
                contains_substring("/eu-west-3/athena/aws4_request")
            );
        }
    }

    mod auth_inputs_test {
        use super::*;

        #[test]
        fn test_passes_the_work_group_to_the_auth_type() {
            let mut db = AthenaDatabase::default();
            db.set_option(
                OptionDatabase::Other("athena.work_group".to_string()),
                OptionValue::String("analytics".to_string()),
            )
            .unwrap();
            let base = SdkConfig::builder().build();

            let inputs = db.auth_inputs(&base);

            assert_that!(inputs.work_group, eq("analytics"));
        }
    }

    mod connecting {
        use super::*;
        use tracing_test::traced_test;

        // access_key is the vehicle: a profile option is invalid for it.
        #[rstest]
        fn test_fails_connect_before_any_request_when_auth_options_are_invalid(
            mut configured_db: AthenaDatabase,
        ) {
            configured_db
                .set_option(
                    OptionDatabase::Other("athena.auth.profile.profile_name".to_string()),
                    OptionValue::String("dev".to_string()),
                )
                .unwrap();
            let (http_client, sent) = build_fake_aws();

            let result = configured_db
                .create_connection(vec![], build_loader().http_client(http_client))
                .map(|_| ());

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(Error.message, conflicts_with(PROFILE, "access_key"))
                ])
            );
            assert_that!(sent.lock().unwrap().len(), eq(0));
        }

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
        #[case("DuckDB")]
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
                    OptionDatabase::Other("athena.statement.result_fetcher".to_string()),
                    OptionValue::String("GetQueryResultStream".to_string()),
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
                    displays_as(contains_substring(
                        "not supported by Athena engine version 3"
                    ))
                ])
            );
        }

        #[rstest]
        fn test_rejects_the_stream_execution_mode_on_an_engine_v3_connection(
            configured_db: AthenaDatabase,
        ) {
            let (mut connection, _) =
                connect_counting_requests(&configured_db, "Athena engine version 3");

            rejects_the_stream_execution_mode_on_engine_v3(
                &mut connection,
                OptionConnection::Other("athena.statement.result_fetcher".to_string()),
            );
        }

        #[rstest]
        fn test_accepts_the_stream_execution_mode_on_an_athena_duckdb_connection(
            configured_db: AthenaDatabase,
        ) {
            let (mut connection, _) = connect_counting_requests(&configured_db, "DuckDB");

            accepts_the_stream_execution_mode_on_athena_duckdb(
                &mut connection,
                OptionConnection::Other("athena.statement.result_fetcher".to_string()),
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
            #[case("DuckDB")]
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

        mod with_an_engine_version_override {
            use super::*;
            use adbc_core::Statement;
            use adbc_core::options::OptionStatement;

            fn work_group_body(
                enforces_configuration: bool,
                effective_engine_version: &str,
            ) -> String {
                format!(
                    r#"{{"WorkGroup": {{"Name": "primary", "Configuration": {{"EnforceWorkGroupConfiguration": {enforces_configuration}, "EngineVersion": {{"EffectiveEngineVersion": {effective_engine_version:?}}}}}}}}}"#
                )
            }

            fn connect(
                configured_db: &AthenaDatabase,
                work_group_body: String,
                ran_on: &'static str,
            ) -> (Result<AthenaConnection>, Arc<Mutex<Vec<SentRequest>>>) {
                let sent = Arc::new(Mutex::new(Vec::new()));
                let recorded = Arc::clone(&sent);
                let http_client = infallible_client_fn(move |req| {
                    let header = |name: &str| {
                        req.headers()
                            .get(name)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default()
                            .to_string()
                    };
                    let target = header("x-amz-target");
                    recorded
                        .lock()
                        .expect("recorded requests poisoned")
                        .push(SentRequest {
                            target: target.clone(),
                            uri: req.uri().to_string(),
                            authorization: header("authorization"),
                            content_length: header("content-length"),
                            body: String::from_utf8_lossy(req.body().bytes().unwrap_or_default())
                                .to_string(),
                        });
                    let body = match target.as_str() {
                        "AmazonAthena.GetWorkGroup" => work_group_body.clone(),
                        "AmazonAthena.StartQueryExecution" => {
                            r#"{"QueryExecutionId": "query-1"}"#.to_string()
                        }
                        "AmazonAthena.GetQueryExecution" if ran_on.is_empty() => {
                            r#"{"QueryExecution": {"QueryExecutionId": "query-1", "SubstatementType": "INSERT", "Status": {"State": "SUCCEEDED"}}}"#.to_string()
                        }
                        "AmazonAthena.GetQueryExecution" => format!(
                            r#"{{"QueryExecution": {{"QueryExecutionId": "query-1", "SubstatementType": "INSERT", "Status": {{"State": "SUCCEEDED"}}, "EngineVersion": {{"EffectiveEngineVersion": {ran_on:?}}}}}}}"#
                        ),
                        "AmazonAthena.GetQueryResults" => r#"{"UpdateCount": 3}"#.to_string(),
                        _ => String::new(),
                    };
                    http::Response::builder()
                        .status(200)
                        .body(body)
                        .expect("could not build response")
                });
                let builder = aws_config::defaults(aws_config::BehaviorVersion::latest())
                    .http_client(http_client)
                    .retry_config(aws_config::retry::RetryConfig::disabled());
                (configured_db.create_connection(vec![], builder), sent)
            }

            fn connected(
                configured_db: &AthenaDatabase,
                work_group_body: String,
            ) -> AthenaConnection {
                connect(configured_db, work_group_body, "")
                    .0
                    .expect("create_connection failed")
            }

            fn set_engine_version(db: &mut AthenaDatabase, engine_version: &str) {
                db.set_option(
                    OptionDatabase::Other("athena.engine_version".to_string()),
                    OptionValue::String(engine_version.to_string()),
                )
                .expect("set_option failed");
            }

            fn engine_version_option(connection: &AthenaConnection) -> Result<String> {
                connection
                    .get_option_string(OptionConnection::Other("athena.engine_version".to_string()))
            }

            fn requests(sent: &Arc<Mutex<Vec<SentRequest>>>) -> Vec<SentRequest> {
                sent.lock()
                    .map(|recorded| recorded.clone())
                    .expect("recorded requests poisoned")
            }

            fn insert_count_and_fetcher(
                connection: &mut AthenaConnection,
            ) -> (Result<Option<i64>>, String) {
                let mut statement = connection.new_statement().expect("new_statement failed");
                statement
                    .set_sql_query("INSERT INTO t VALUES (1)")
                    .expect("set_sql_query failed");
                let count = statement.execute_update();
                let fetcher = statement
                    .get_option_string(OptionStatement::Other(
                        "athena.statement.last_result_fetcher".to_string(),
                    ))
                    .unwrap_or_default();
                (count, fetcher)
            }

            #[rstest]
            #[case::engine_version_3_on_a_duckdb_work_group("DuckDB", "Athena engine version 3")]
            #[case::duckdb_on_an_engine_version_3_work_group("Athena engine version 3", "DuckDB")]
            fn test_reports_the_override_as_the_vendor_version(
                mut configured_db: AthenaDatabase,
                #[case] effective_engine_version: &str,
                #[case] engine_version: &str,
            ) {
                set_engine_version(&mut configured_db, engine_version);

                let connection = connected(
                    &configured_db,
                    work_group_body(false, effective_engine_version),
                );

                assert_that!(vendor_version(&connection), eq(engine_version));
                assert_that!(engine_version_option(&connection), ok(eq(engine_version)));
            }

            #[rstest]
            fn test_connects_when_the_work_group_engine_is_unrecognized(
                mut configured_db: AthenaDatabase,
            ) {
                set_engine_version(&mut configured_db, "Athena engine version 3");

                let connection = connected(
                    &configured_db,
                    work_group_body(false, "Athena engine version 4"),
                );

                assert_that!(vendor_version(&connection), eq("Athena engine version 3"));
            }

            #[rstest]
            #[case::another_engine("DuckDB")]
            #[case::an_unrecognized_engine("Athena engine version 4")]
            fn test_rejects_the_override_when_the_work_group_enforces_another_engine(
                mut configured_db: AthenaDatabase,
                #[case] effective_engine_version: &str,
            ) {
                set_engine_version(&mut configured_db, "Athena engine version 3");

                let (result, _) = connect(
                    &configured_db,
                    work_group_body(true, effective_engine_version),
                    "",
                );

                assert_that!(
                    result.map(|_| ()),
                    err(all![
                        field!(&Error.status, eq(Status::InvalidArguments)),
                        field!(
                            Error.message,
                            contains_substring(
                                "work group \"primary\" has EnforceWorkGroupConfiguration enabled"
                            )
                        )
                    ])
                );
            }

            #[rstest]
            fn test_accepts_the_override_when_the_work_group_does_not_report_enforcement(
                mut configured_db: AthenaDatabase,
            ) {
                set_engine_version(&mut configured_db, "Athena engine version 3");

                let connection = connected(
                    &configured_db,
                    r#"{"WorkGroup": {"Name": "primary", "Configuration": {"EngineVersion": {"EffectiveEngineVersion": "DuckDB"}}}}"#.to_string(),
                );

                assert_that!(vendor_version(&connection), eq("Athena engine version 3"));
            }

            #[rstest]
            fn test_accepts_the_override_naming_the_engine_of_a_work_group_enforcing_its_configuration(
                mut configured_db: AthenaDatabase,
            ) {
                set_engine_version(&mut configured_db, "DuckDB");

                let connection = connected(&configured_db, work_group_body(true, "DuckDB"));

                assert_that!(engine_version_option(&connection), ok(eq("DuckDB")));
            }

            #[rstest]
            fn test_sends_the_override_as_the_engine_version_of_a_query(
                mut configured_db: AthenaDatabase,
            ) {
                set_engine_version(&mut configured_db, "Athena engine version 3");
                let (connection, sent) = connect(
                    &configured_db,
                    work_group_body(false, "DuckDB"),
                    "Athena engine version 3",
                );
                let mut connection = connection.expect("create_connection failed");

                let _ = insert_count_and_fetcher(&mut connection);

                let started = requests(&sent)
                    .into_iter()
                    .filter(|request| request.target == "AmazonAthena.StartQueryExecution")
                    .collect::<Vec<_>>();
                assert_that!(started, len(eq(1)));
                let body: serde_json::Value = serde_json::from_str(&started[0].body)
                    .expect("StartQueryExecution body is not JSON");
                assert_that!(body["EngineVersion"], eq("Athena engine version 3"));
                assert_that!(body["WorkGroup"], eq("primary"));
                assert_that!(body["QueryString"], eq("INSERT INTO t VALUES (1)"));
                assert_that!(
                    started[0].content_length,
                    eq(&started[0].body.len().to_string())
                );
            }

            #[rstest]
            fn test_fetches_results_the_way_the_override_engine_does(
                mut configured_db: AthenaDatabase,
            ) {
                set_engine_version(&mut configured_db, "Athena engine version 3");
                let (connection, sent) = connect(
                    &configured_db,
                    work_group_body(false, "DuckDB"),
                    "Athena engine version 3",
                );
                let mut connection = connection.expect("create_connection failed");

                let (count, fetcher) = insert_count_and_fetcher(&mut connection);

                assert_that!(count, ok(some(eq(&3))));
                assert_that!(fetcher, eq("GetQueryResults"));
                assert_that!(
                    requests(&sent)
                        .into_iter()
                        .map(|request| request.uri)
                        .collect::<Vec<_>>(),
                    not(contains(contains_substring("result-stream")))
                );
            }

            #[rstest]
            fn test_fails_a_query_the_service_ran_on_another_engine(
                mut configured_db: AthenaDatabase,
            ) {
                set_engine_version(&mut configured_db, "Athena engine version 3");
                let (connection, _) =
                    connect(&configured_db, work_group_body(false, "DuckDB"), "DuckDB");
                let mut connection = connection.expect("create_connection failed");

                let (count, _) = insert_count_and_fetcher(&mut connection);

                assert_that!(
                    count,
                    err(all![
                        field!(&Error.status, eq(Status::InvalidState)),
                        field!(
                            Error.message,
                            contains_substring(
                                "ran on \"DuckDB\" instead of athena.engine_version"
                            )
                        )
                    ])
                );
            }

            #[rstest]
            fn test_reads_results_when_the_service_reports_no_engine_version(
                mut configured_db: AthenaDatabase,
            ) {
                set_engine_version(&mut configured_db, "Athena engine version 3");
                let (connection, _) = connect(&configured_db, work_group_body(false, "DuckDB"), "");
                let mut connection = connection.expect("create_connection failed");

                let (count, _) = insert_count_and_fetcher(&mut connection);

                assert_that!(count, ok(some(eq(&3))));
            }
        }
    }
}
