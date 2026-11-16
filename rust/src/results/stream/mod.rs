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
use crate::error::{ErrorHelper, format_service_error};
use crate::state::{AthenaState, ExecutionMode};
use adbc_core::error::Result;
use arrow_array::RecordBatchReader;
use aws_config::SdkConfig;
use aws_credential_types::provider::SharedCredentialsProvider;
use aws_runtime::auth::SigV4OperationSigningConfig;
use aws_runtime::auth::sigv4::{SCHEME_ID, SigV4AuthScheme};
use aws_runtime::invocation_id::InvocationIdInterceptor;
use aws_runtime::request_info::RequestInfoInterceptor;
use aws_runtime::retries::classifiers::AwsErrorCodeClassifier;
use aws_runtime::service_clock_skew::ServiceClockSkewInterceptor;
use aws_runtime::user_agent::{ApiMetadata, UserAgentInterceptor};
use aws_sdk_athena::config::endpoint::{DefaultResolver, Params, ResolveEndpoint};
use aws_smithy_runtime::client::orchestrator::operation::Operation;
use aws_smithy_runtime::client::retries::classifiers::{
    HttpStatusCodeClassifier, TransientErrorClassifier,
};
use aws_smithy_runtime::client::stalled_stream_protection::StalledStreamProtectionInterceptor;
use aws_smithy_runtime_api::client::auth::static_resolver::StaticAuthSchemeOptionResolver;
use aws_smithy_runtime_api::client::auth::{
    AuthSchemeOptionResolverParams, SharedAuthScheme, SharedAuthSchemeOptionResolver,
};
use aws_smithy_runtime_api::client::behavior_version::BehaviorVersion;
use aws_smithy_runtime_api::client::identity::SharedIdentityResolver;
use aws_smithy_runtime_api::client::interceptors::context::{Error, Output};
use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse, OrchestratorError};
use aws_smithy_runtime_api::client::result::SdkError;
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponentsBuilder;
use aws_smithy_runtime_api::client::runtime_plugin::StaticRuntimePlugin;
use aws_smithy_runtime_api::client::ser_de::DeserializeResponse;
use aws_smithy_types::body::SdkBody;
use aws_smithy_types::byte_stream::ByteStream;
use aws_smithy_types::config_bag::{ConfigBag, Layer};
use aws_smithy_types::error::metadata::{ErrorMetadata, ProvideErrorMetadata};
use aws_types::service_config::ServiceConfigKey;
use driverbase::error::ErrorHelper as _;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

mod ipc_reader;

const ARROW_STREAM_CONTENT_TYPE: &str = "application/vnd.apache.arrow.stream";
const ERROR_BODY_IN_MESSAGE: usize = 256;
const SILENCE_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) fn open_result_stream(
    state: &AthenaState,
    query_id: &str,
    cancel_token: CancellationToken,
) -> Result<impl RecordBatchReader + Send + 'static> {
    let client = state.result_stream.as_ref().ok_or_else(|| {
        ErrorHelper::internal(driverbase::location!())
            .context("open query result stream")
            .message("the result stream client was not built for this connection")
            .to_adbc()
    })?;
    ipc_reader::IpcReader::connect(
        state.rt.handle().clone(),
        client,
        query_id,
        SILENCE_TIMEOUT,
        cancel_token,
    )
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

#[derive(Clone)]
pub(crate) struct ResultStreamClient {
    operation: Operation<String, SdkBody, ResultStreamError>,
}

impl ResultStreamClient {
    pub(crate) async fn for_connection(
        engine: &EngineProfile,
        athena_endpoint: Option<&str>,
        config: &SdkConfig,
        athena: &aws_sdk_athena::Config,
        credentials: Option<SharedCredentialsProvider>,
    ) -> Result<Option<Self>> {
        let Some(credentials) = credentials else {
            return Ok(None);
        };
        if !engine
            .result_routing()
            .supports(ExecutionMode::GetQueryResultStream)
        {
            return Ok(None);
        }
        let endpoint = stream_endpoint(athena_endpoint, config).await?;
        Self::new(&endpoint, athena, credentials).map(Some)
    }

    pub(crate) fn new(
        endpoint: &str,
        sdk: &aws_sdk_athena::Config,
        credentials: SharedCredentialsProvider,
    ) -> Result<Self> {
        let region = sdk.region().ok_or_else(|| {
            ErrorHelper::invalid_argument()
                .context("build GetQueryResultStream client")
                .message("an AWS region is required to sign GetQueryResultStream")
                .to_adbc()
        })?;
        HttpRequest::empty()
            .uri_mut()
            .set_endpoint(endpoint)
            .map_err(|e| {
                ErrorHelper::invalid_argument()
                    .context("build GetQueryResultStream client")
                    .message(format!("endpoint {endpoint:?}: {e}"))
                    .to_adbc()
            })?;
        let mut config = Layer::new("GetQueryResultStream");
        config.store_put(AuthSchemeOptionResolverParams::new(()));
        config.store_put(SigV4OperationSigningConfig {
            name: Some("athena".into()),
            region: Some(region.clone().into()),
            ..Default::default()
        });
        config.store_put(ApiMetadata::new(
            "athena",
            aws_sdk_athena::meta::PKG_VERSION,
        ));
        if let Some(app_name) = sdk.app_name() {
            config.store_put(app_name.clone());
        }
        for metadata in sdk.framework_metadata() {
            config.store_append(metadata.clone());
        }
        let mut components = RuntimeComponentsBuilder::new("GetQueryResultStream");
        components.set_auth_scheme_option_resolver(Some(SharedAuthSchemeOptionResolver::new(
            StaticAuthSchemeOptionResolver::new(vec![SCHEME_ID]),
        )));
        components.push_auth_scheme(SharedAuthScheme::new(SigV4AuthScheme::new()));
        components.set_identity_resolver(SCHEME_ID, SharedIdentityResolver::new(credentials));
        components.set_identity_cache(sdk.identity_cache());
        components.set_http_client(sdk.http_client());
        components.set_sleep_impl(sdk.sleep_impl());
        components.set_time_source(sdk.time_source());
        let mut operation = Operation::builder()
            .service_name("athena")
            .operation_name("GetQueryResultStream")
            .behavior_version(BehaviorVersion::latest())
            .endpoint_url(endpoint)
            .retry_classifier(HttpStatusCodeClassifier::default())
            .retry_classifier(TransientErrorClassifier::<ResultStreamError>::new())
            .retry_classifier(AwsErrorCodeClassifier::<ResultStreamError>::new())
            .interceptor(UserAgentInterceptor::new())
            .interceptor(RequestInfoInterceptor::new())
            .interceptor(InvocationIdInterceptor::new())
            .interceptor(ServiceClockSkewInterceptor::new())
            .interceptor(StalledStreamProtectionInterceptor::default())
            .runtime_plugin(
                StaticRuntimePlugin::new()
                    .with_config(config.freeze())
                    .with_runtime_components(components),
            )
            .serializer(|query_id: String| {
                let mut request = HttpRequest::new(SdkBody::empty());
                request.set_uri(format!("/query-executions/{query_id}/result-stream"))?;
                Ok(request)
            })
            .deserializer_impl::<SdkBody, ResultStreamError>(ResultStreamDeserializer);
        if let Some(retry) = sdk.retry_config() {
            operation = operation.standard_retry(retry);
        }
        if let Some(timeouts) = sdk.timeout_config() {
            operation = operation.timeout_config(timeouts.clone());
        }
        if let Some(protection) = sdk.stalled_stream_protection() {
            operation = operation.stalled_stream_protection(protection.clone());
        }
        Ok(Self {
            operation: operation.build(),
        })
    }

    pub(crate) async fn get_query_result_stream(&self, query_id: &str) -> Result<ByteStream> {
        if query_id.is_empty()
            || !query_id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-')
        {
            return Err(ErrorHelper::invalid_argument()
                .context("call GetQueryResultStream")
                .message(format!("{query_id:?} is not a query execution id"))
                .to_adbc());
        }
        let body = self
            .operation
            .invoke(query_id.to_string())
            .await
            .map_err(sdk_error)?;
        Ok(ByteStream::new(body))
    }
}

fn sdk_error(e: SdkError<ResultStreamError, HttpResponse>) -> adbc_core::error::Error {
    let athena_error = match &e {
        SdkError::ServiceError(service) => service.err().athena_error(),
        _ => None,
    };
    athena_error
        .unwrap_or_else(|| ErrorHelper::from_aws(e))
        .context("call GetQueryResultStream")
        .to_adbc()
}

#[derive(Debug)]
struct ResultStreamDeserializer;

fn header(response: &HttpResponse, name: &str) -> String {
    response.headers().get(name).unwrap_or_default().to_string()
}

impl DeserializeResponse for ResultStreamDeserializer {
    fn deserialize_streaming_with_config(
        &self,
        response: &mut HttpResponse,
        _cfg: &ConfigBag,
    ) -> Option<std::result::Result<Output, OrchestratorError<Error>>> {
        if u16::from(response.status()) != 200 {
            return None;
        }
        if !header(response, "content-type")
            .to_ascii_lowercase()
            .starts_with(ARROW_STREAM_CONTENT_TYPE)
        {
            return None;
        }
        let body = std::mem::replace(response.body_mut(), SdkBody::taken());
        Some(Ok(Output::erase(body)))
    }

    fn deserialize_nonstreaming(
        &self,
        response: &HttpResponse,
    ) -> std::result::Result<Output, OrchestratorError<Error>> {
        Err(OrchestratorError::operation(Error::erase(
            ResultStreamError::from_response(response),
        )))
    }
}

#[derive(Debug)]
struct ResultStreamError {
    http_status: u16,
    athena_error_code: String,
    meta: ErrorMetadata,
}

impl ResultStreamError {
    fn from_response(response: &HttpResponse) -> Self {
        let body = response
            .body()
            .bytes()
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .unwrap_or_default();
        let detail: serde_json::Value = serde_json::from_str(&body).unwrap_or_default();
        let error_type = match header(response, "x-amzn-errortype") {
            named if !named.is_empty() => named,
            _ => detail["__type"].as_str().unwrap_or_default().to_string(),
        };
        let mut meta = ErrorMetadata::builder();
        if let Some(code) = error_type
            .split(':')
            .next()
            .and_then(|code| code.rsplit('#').next())
            .filter(|code| !code.is_empty())
        {
            meta = meta.code(code);
        }
        meta = meta.message(match detail["Message"].as_str() {
            Some(message) => message.to_string(),
            None => format!(
                "HTTP {} with Content-Type {:?}: {}",
                u16::from(response.status()),
                header(response, "content-type"),
                body.chars().take(ERROR_BODY_IN_MESSAGE).collect::<String>()
            ),
        });
        let request_id = header(response, "x-amzn-requestid");
        if !request_id.is_empty() {
            meta = meta.custom("aws_request_id", request_id);
        }
        Self {
            http_status: u16::from(response.status()),
            athena_error_code: detail["AthenaErrorCode"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            meta: meta.build(),
        }
    }

    fn athena_error(&self) -> Option<driverbase::error::Error<ErrorHelper>> {
        let message = self.message().unwrap_or_default();
        let error = match (self.http_status, self.athena_error_code.as_str()) {
            (_, "QUERY_EXECUTION_NOT_FOUND") => ErrorHelper::not_found(),
            (400, "INVALID_INPUT") if message.contains("managed query results") => {
                ErrorHelper::not_supported()
            }
            (401 | 403, _) if self.code().is_none() => ErrorHelper::unauthorized(),
            (200..=299, _) => ErrorHelper::io(),
            (500..=599, _) if self.code() != Some("InternalServerException") => ErrorHelper::io(),
            _ => return None,
        };
        Some(error.message(format_service_error(self)))
    }
}

impl ProvideErrorMetadata for ResultStreamError {
    fn meta(&self) -> &ErrorMetadata {
        &self.meta
    }
}

impl std::fmt::Display for ResultStreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&format_service_error(self))
    }
}

impl std::error::Error for ResultStreamError {}

#[cfg(test)]
pub(crate) use get_query_result_stream::MANAGED_RESULTS_REFUSAL;

#[cfg(test)]
mod get_query_result_stream {
    use super::*;
    use adbc_core::error::{Error, Result, Status};
    use aws_credential_types::Credentials;
    use aws_credential_types::provider::error::CredentialsError;
    use aws_credential_types::provider::{ProvideCredentials, future};
    use aws_sdk_athena::config::Region;
    use aws_smithy_http_client::test_util::{ReplayEvent, StaticReplayClient};
    use aws_smithy_types::error::display::DisplayErrorContext;
    use aws_smithy_types::retry::RetryConfig;
    use googletest::prelude::*;
    use rstest::rstest;

    const ARROW_STREAM: &[u8] = b"opaque arrow bytes";
    pub(crate) const MANAGED_RESULTS_REFUSAL: &str = r#"{"AthenaErrorCode":"INVALID_INPUT","Message":"GetQueryResultStream is supported only for queries that run on Athena DuckDB in a workgroup with managed query results enabled. Use GetQueryResults instead."}"#;
    const REQUEST_ID: &str = "11111111-2222-3333-4444-555555555555";

    #[derive(Debug)]
    struct OfflineMissingCredentials;

    impl ProvideCredentials for OfflineMissingCredentials {
        fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            future::ProvideCredentials::ready(Err(CredentialsError::not_loaded(
                "no credentials in the offline chain",
            )))
        }
    }

    fn offline_answer(status: u16, headers: &[(&str, &str)], body: &'static [u8]) -> ReplayEvent {
        let request = http::Request::builder()
            .uri("https://athena.test/query-executions/q/result-stream")
            .body(SdkBody::empty())
            .unwrap_or_else(|e| panic!("invalid test request: {e}"));
        let mut response = http::Response::builder().status(status);
        for (name, value) in headers {
            response = response.header(*name, *value);
        }
        let response = response
            .body(SdkBody::from(body))
            .unwrap_or_else(|e| panic!("invalid test response: {e}"));
        ReplayEvent::new(request, response)
    }

    fn offline_service_stub(
        status: u16,
        content_type: &str,
        body: &'static [u8],
    ) -> StaticReplayClient {
        StaticReplayClient::new(vec![offline_answer(
            status,
            &[("content-type", content_type)],
            body,
        )])
    }

    fn offline_error_answer(status: u16, error_type: &str, body: &'static [u8]) -> ReplayEvent {
        offline_answer(
            status,
            &[
                ("content-type", "application/json"),
                (
                    "x-amzn-errortype",
                    &format!("{error_type}:http://internal.amazon.com/coral/com.amazonaws.athena/"),
                ),
                ("x-amzn-requestid", REQUEST_ID),
            ],
            body,
        )
    }

    fn offline_sdk_config(service: &StaticReplayClient) -> aws_sdk_athena::Config {
        aws_sdk_athena::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .http_client(service.clone())
            .retry_config(RetryConfig::standard().with_max_attempts(3))
            .build()
    }

    fn collect_result_stream_as_test_user(
        service: &StaticReplayClient,
        session_token: Option<&str>,
    ) -> Result<Vec<u8>> {
        collect_result_stream(
            "https://athena.test/",
            service,
            test_credentials(session_token),
        )
    }

    fn test_credentials(session_token: Option<&str>) -> Credentials {
        Credentials::new(
            "key",
            "secret",
            session_token.map(str::to_string),
            None,
            "test",
        )
    }

    fn collect_result_stream(
        endpoint: &str,
        service: &StaticReplayClient,
        credentials: impl ProvideCredentials + 'static,
    ) -> Result<Vec<u8>> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap_or_else(|e| panic!("could not build test runtime: {e}"));
        rt.block_on(async {
            let client = ResultStreamClient::new(
                endpoint,
                &offline_sdk_config(service),
                SharedCredentialsProvider::new(credentials),
            )?;
            client
                .get_query_result_stream("q")
                .await?
                .collect()
                .await
                .map(|bytes| bytes.to_vec())
                .map_err(|e| {
                    ErrorHelper::io()
                        .context("read the result stream")
                        .message(DisplayErrorContext(&e).to_string())
                        .to_adbc()
                })
        })
    }

    #[test]
    fn test_returns_the_body_of_a_signed_get_for_the_result_stream() -> Result<()> {
        let service = offline_service_stub(200, ARROW_STREAM_CONTENT_TYPE, ARROW_STREAM);

        let body = collect_result_stream_as_test_user(&service, Some("session"))?;

        assert_that!(body, eq(ARROW_STREAM));
        let requests: Vec<_> = service.actual_requests().collect();
        assert_that!(requests, len(eq(1)));
        assert_that!(
            requests[0].uri(),
            eq("https://athena.test/query-executions/q/result-stream")
        );
        assert_that!(
            requests[0].headers().get("authorization"),
            some(all![
                starts_with("AWS4-HMAC-SHA256 Credential=key/"),
                contains_substring("/us-east-1/athena/aws4_request")
            ])
        );
        assert_that!(
            requests[0].headers().get("x-amz-security-token"),
            some(eq("session"))
        );
        assert_that!(
            requests[0].headers().get("x-amz-date"),
            some(matches_regex(r"^\d{8}T\d{6}Z$"))
        );
        assert_that!(
            requests[0].headers().get("user-agent"),
            some(contains_substring(format!(
                "api/athena/{}",
                aws_sdk_athena::meta::PKG_VERSION
            )))
        );
        Ok(())
    }

    #[rstest]
    #[case::access_denied(
        403,
        "AccessDeniedException",
        b"{\"Message\":\"denied\"}",
        Status::Unauthorized
    )]
    #[case::expired_token(
        403,
        "ExpiredTokenException",
        b"{\"Message\":\"expired\"}",
        Status::Unauthenticated
    )]
    #[case::unknown_query(
        400,
        "InvalidRequestException",
        b"{\"AthenaErrorCode\":\"QUERY_EXECUTION_NOT_FOUND\",\"Message\":\"not found\"}",
        Status::NotFound
    )]
    #[case::not_managed(
        400,
        "InvalidRequestException",
        MANAGED_RESULTS_REFUSAL.as_bytes(),
        Status::NotImplemented
    )]
    #[case::bad_request(
        400,
        "InvalidRequestException",
        b"{\"AthenaErrorCode\":\"INVALID_INPUT\",\"Message\":\"bad\"}",
        Status::InvalidArguments
    )]
    #[case::internal(500, "InternalServerException", b"{}", Status::Internal)]
    #[case::unavailable(503, "ServiceUnavailableException", b"{}", Status::IO)]
    #[case::forbidden_without_code(403, "", b"<html>denied</html>", Status::Unauthorized)]
    fn test_maps_service_errors_to_adbc_statuses(
        #[case] http_status: u16,
        #[case] error_type: &str,
        #[case] body: &'static [u8],
        #[case] expected: Status,
    ) {
        let service = StaticReplayClient::new(
            (0..3)
                .map(|_| offline_error_answer(http_status, error_type, body))
                .collect(),
        );

        let result = collect_result_stream_as_test_user(&service, None);

        assert_that!(result, err(field!(&Error.status, eq(expected))));
    }

    #[test]
    fn test_a_non_arrow_200_is_io() {
        let service = offline_service_stub(200, "text/csv", b"\"n\"\n\"1\"\n");

        let result = collect_result_stream_as_test_user(&service, None);

        assert_that!(
            result,
            err(all![
                field!(&Error.status, eq(Status::IO)),
                field!(
                    Error.message,
                    contains_substring("HTTP 200 with Content-Type \"text/csv\"")
                )
            ])
        );
        assert_that!(service.actual_requests().count(), eq(1));
    }

    #[test]
    fn test_the_error_message_names_the_code_and_request_id() {
        let service = StaticReplayClient::new(vec![offline_error_answer(
            400,
            "InvalidRequestException",
            b"{\"AthenaErrorCode\":\"INVALID_INPUT\",\"Message\":\"bad request\"}",
        )]);

        let result = collect_result_stream_as_test_user(&service, None);

        assert_that!(
            result,
            err(field!(
                Error.message,
                ends_with(format!(
                    "InvalidRequestException: bad request (request ID: {REQUEST_ID})"
                ))
            ))
        );
    }

    #[rstest]
    #[case::service_unavailable(offline_answer(503, &[("content-type", "application/json")], b"{}"))]
    #[case::throttled(offline_error_answer(
        400,
        "TooManyRequestsException",
        b"{\"Message\":\"slow down\"}"
    ))]
    fn test_a_transient_failure_is_retried(#[case] first: ReplayEvent) -> Result<()> {
        let service = StaticReplayClient::new(vec![
            first,
            offline_answer(
                200,
                &[("content-type", ARROW_STREAM_CONTENT_TYPE)],
                ARROW_STREAM,
            ),
        ]);

        let body = collect_result_stream_as_test_user(&service, None)?;

        assert_that!(body, eq(ARROW_STREAM));
        assert_that!(service.actual_requests().count(), eq(2));
        Ok(())
    }

    #[test]
    fn test_a_persistent_server_error_is_io_after_the_configured_attempts() {
        let service = StaticReplayClient::new(
            (0..3)
                .map(|_| offline_answer(503, &[("content-type", "application/json")], b"{}"))
                .collect(),
        );

        let result = collect_result_stream_as_test_user(&service, None);

        assert_that!(
            result,
            err(all![
                field!(&Error.status, eq(Status::IO)),
                field!(Error.message, contains_substring("HTTP 503"))
            ])
        );
        assert_that!(service.actual_requests().count(), eq(3));
    }

    #[test]
    fn test_a_body_shorter_than_its_content_length_is_an_error() {
        let service = StaticReplayClient::new(vec![offline_answer(
            200,
            &[
                ("content-type", ARROW_STREAM_CONTENT_TYPE),
                ("content-length", "100"),
            ],
            ARROW_STREAM,
        )]);

        let result = collect_result_stream_as_test_user(&service, None);

        assert_that!(
            result,
            err(field!(
                Error.message,
                contains_substring("Expected 100 bytes but 18 bytes were received")
            ))
        );
    }

    #[test]
    fn test_an_endpoint_without_scheme_or_host_is_rejected_before_any_request() {
        let service = offline_service_stub(200, ARROW_STREAM_CONTENT_TYPE, ARROW_STREAM);

        let result = collect_result_stream("/athena", &service, test_credentials(None));

        assert_that!(
            result,
            err(all![
                field!(&Error.status, eq(Status::InvalidArguments)),
                field!(Error.message, contains_substring("endpoint must contain"))
            ])
        );
        assert_that!(service.actual_requests().count(), eq(0));
    }

    #[test]
    fn test_a_query_id_that_is_not_an_execution_id_is_rejected_before_any_request() {
        let service = offline_service_stub(200, ARROW_STREAM_CONTENT_TYPE, ARROW_STREAM);
        let client = ResultStreamClient::new(
            "https://athena.test/",
            &offline_sdk_config(&service),
            SharedCredentialsProvider::new(test_credentials(None)),
        );
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap_or_else(|e| panic!("could not build test runtime: {e}"));

        let result = rt.block_on(async { client?.get_query_result_stream("a/../b").await });

        assert_that!(
            result,
            err(all![
                field!(&Error.status, eq(Status::InvalidArguments)),
                field!(
                    Error.message,
                    contains_substring("is not a query execution id")
                )
            ])
        );
        assert_that!(service.actual_requests().count(), eq(0));
    }

    #[test]
    fn test_a_failed_credential_lookup_is_unauthenticated_before_any_request() {
        let service = offline_service_stub(200, ARROW_STREAM_CONTENT_TYPE, ARROW_STREAM);

        let result =
            collect_result_stream("https://athena.test/", &service, OfflineMissingCredentials);

        assert_that!(
            result,
            err(all![
                field!(&Error.status, eq(Status::Unauthenticated)),
                field!(
                    Error.message,
                    contains_substring("no credentials in the offline chain")
                )
            ])
        );
        assert_that!(service.actual_requests().count(), eq(0));
    }

    #[test]
    fn test_a_refusal_carries_the_not_supported_sqlstate() {
        let service = StaticReplayClient::new(vec![offline_error_answer(
            400,
            "InvalidRequestException",
            MANAGED_RESULTS_REFUSAL.as_bytes(),
        )]);

        let result = collect_result_stream_as_test_user(&service, None);

        assert_that!(
            result,
            err(all![
                field!(&Error.status, eq(Status::NotImplemented)),
                field!(&Error.sqlstate, eq(b"0A000".map(|b| b as std::ffi::c_char)))
            ])
        );
    }
}

#[cfg(test)]
mod stream_endpoint {
    use super::*;
    use adbc_core::error::{Error, Result, Status};
    use aws_sdk_athena::config::Region;
    use aws_types::service_config::LoadServiceConfig;
    use googletest::prelude::*;
    use rstest::*;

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
