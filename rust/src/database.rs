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
use crate::engine::EngineProfile;
use crate::error::ErrorHelper;
use crate::results::stream::ResultStreamClient;
use crate::state::{AthenaState, ConnectionConfiguration, validate_execution_mode};
use adbc_core::error::{Error, Result};
use adbc_core::options::{OptionConnection, OptionDatabase, OptionValue};
use adbc_core::{Database, Optionable};
use aws_config::ConfigLoader;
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
            // XXX: it seems getting credentials can be very slow, and leads
            // to confusing errors:
            // https://github.com/awslabs/aws-sdk-rust/issues/1118
            builder = builder.identity_cache(
                IdentityCache::lazy()
                    .load_timeout(std::time::Duration::from_secs(30))
                    .build(),
            );
            let base = builder.load().await;
            let provider = auth_type.build(AuthInputs {
                options: auth_options,
                base: &base,
                profile_files: &self.profile_files,
            })?;
            // Set the provider once on the shared config so every client shares one
            // cached copy of the credentials. A service builder's `credentials_provider(..)`
            // rewraps its argument in a new cache partition and would fetch separately.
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

        let engine =
            rt.block_on(self.load_engine(&athena_client, &connection_configuration.work_group))?;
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
    #[derive(Clone)]
    struct SentRequest {
        target: String,
        uri: String,
        authorization: String,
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
        #[case("athena.work_group", "primary")]
        #[case("athena.auth.type", "iam")]
        fn test_returns_the_default(#[case] key: &str, #[case] expected: &str) {
            let db = AthenaDatabase::default();

            let result = db.get_option_string(OptionDatabase::Other(key.to_string()));

            assert_that!(result, ok(eq(expected)));
        }

        #[test]
        fn test_returns_iam_for_an_empty_auth_type() {
            let mut db = AthenaDatabase::default();
            db.set_option(
                OptionDatabase::Other("athena.auth.type".to_string()),
                OptionValue::String(String::new()),
            )
            .unwrap();

            let result =
                db.get_option_string(OptionDatabase::Other("athena.auth.type".to_string()));

            assert_that!(result, ok(eq("iam")));
        }

        #[test]
        fn test_returns_the_auth_type_name_whatever_case_was_set() {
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

        #[rstest]
        #[case("athena.auth.access_key.access_key_id", "AKIDEXAMPLE")]
        #[case("athena.auth.profile.name", "dev")]
        fn test_returns_a_non_sensitive_auth_option(#[case] key: &str, #[case] value: &str) {
            let mut db = AthenaDatabase::default();
            db.set_option(
                OptionDatabase::Other(key.to_string()),
                OptionValue::String(value.to_string()),
            )
            .unwrap();

            let result = db.get_option_string(OptionDatabase::Other(key.to_string()));

            assert_that!(result, ok(eq(value)));
        }

        #[test]
        fn test_does_not_return_an_unset_auth_option() {
            let db = AthenaDatabase::default();

            let result = db.get_option_string(OptionDatabase::Other(
                "athena.auth.profile.name".to_string(),
            ));

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::NotFound)),
                    field!(
                        Error.message,
                        contains_substring("athena.auth.profile.name")
                    )
                ])
            );
        }

        #[rstest]
        #[case("athena.auth.access_key.secret_access_key")]
        #[case("athena.auth.access_key.session_token")]
        fn test_does_not_return_a_sensitive_option(#[case] key: &str) {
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

        #[rstest]
        #[case("athena")]
        #[case("glue")]
        fn test_access_key_signs_every_client_with_the_access_key(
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

        #[test]
        fn test_iam_signs_with_the_loader_credentials() {
            let builder =
                build_loader().credentials_provider(build_loader_credentials("AKIDLOADER"));

            let requests = connect_and_list_catalogs(build_db_in_us_east_1(), builder);

            assert_that!(services(&requests), each(not(eq(&"other"))));
            assert_that!(
                access_key_ids_sent_to(&requests, "athena"),
                all![not(is_empty()), each(eq("AKIDLOADER"))]
            );
        }

        #[test]
        fn test_iam_signs_with_the_profile_named_by_aws_profile() {
            let (http_client, rx) = capture_request(None);
            let builder = build_loader()
                .env(Env::from_slice(&[
                    ("AWS_PROFILE", "dev"),
                    ("AWS_SHARED_CREDENTIALS_FILE", "/fake/credentials"),
                ]))
                .fs(Fs::from_slice(&[(
                    "/fake/credentials",
                    "[default]\naws_access_key_id = AKIDDEFAULT\naws_secret_access_key = secret\n\
                     [dev]\naws_access_key_id = AKIDNAMED\naws_secret_access_key = secret\n",
                )]))
                .http_client(http_client);

            let _ = build_db_in_us_east_1().create_connection(vec![], builder);

            assert_that!(
                rx.expect_request()
                    .headers()
                    .get("authorization")
                    .unwrap_or_default(),
                contains_substring("Credential=AKIDNAMED/")
            );
        }

        #[test]
        fn test_every_client_shares_one_credentials_cache_entry() {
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
                ("athena.auth.profile.name", profile),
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
                    "[profile dev]\nregion = eu-west-3\nendpoint_url = http://dev-profile.localhost:1234\n",
                )
                .with_contents(
                    EnvConfigFileKind::Credentials,
                    "[dev]\naws_access_key_id = AKIDPROFILE\naws_secret_access_key = secret\n",
                )
                .build()
        }

        /// Connects with profile `dev` and returns the first Athena request.
        /// `env` is the only environment the loader sees; `ProfileChain` still
        /// sees the process environment.
        fn first_request_with_the_dev_profile(env: &[(&str, &str)]) -> HttpRequest {
            let (http_client, rx) = capture_request(None);
            let builder = build_loader()
                .env(Env::from_slice(env))
                .http_client(http_client);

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

        #[test]
        fn test_profile_applies_the_profile_settings_to_the_athena_client() {
            let request = first_request_with_the_dev_profile(&[]);

            assert_that!(
                request.uri(),
                starts_with("http://dev-profile.localhost:1234")
            );
        }

        #[test]
        fn test_profile_signs_with_the_profile_credentials() {
            let request = first_request_with_the_dev_profile(&[]);

            assert_that!(
                authorization(&request),
                contains_substring("Credential=AKIDPROFILE/")
            );
        }

        #[test]
        fn test_profile_ignores_credentials_in_the_environment() {
            let request = first_request_with_the_dev_profile(&[
                ("AWS_ACCESS_KEY_ID", "AKIDENV"),
                ("AWS_SECRET_ACCESS_KEY", "secret"),
            ]);

            assert_that!(
                authorization(&request),
                contains_substring("Credential=AKIDPROFILE/")
            );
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

        #[test]
        fn test_profile_rejects_an_undefined_profile() {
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

        #[test]
        fn test_profile_rejects_a_profile_when_no_profiles_are_defined() {
            let empty = EnvConfigFiles::builder()
                .with_contents(EnvConfigFileKind::Config, "")
                .with_contents(EnvConfigFileKind::Credentials, "")
                .build();

            let (result, requests) = connect_with_profile("dev", empty);

            assert_that!(
                result,
                err(all![
                    field!(&Error.status, eq(Status::Unauthenticated)),
                    field!(
                        Error.message,
                        contains_substring("the credential provider was not enabled")
                    )
                ])
            );
            assert_that!(requests.len(), eq(0));
        }

        #[test]
        fn test_profile_signs_for_the_profile_region() {
            let request = first_request_with_the_dev_profile(&[]);

            assert_that!(
                authorization(&request),
                contains_substring("/eu-west-3/athena/aws4_request")
            );
        }
    }

    mod connecting {
        use super::*;
        use tracing_test::traced_test;

        #[rstest]
        fn test_rejects_an_option_of_another_auth_type(mut configured_db: AthenaDatabase) {
            configured_db
                .set_option(
                    OptionDatabase::Other("athena.auth.profile.name".to_string()),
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
            let (mut connection, _) = connect_counting_requests(&configured_db, "Athena DuckDB");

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
