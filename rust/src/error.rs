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

use adbc_core::error::Status;
use aws_credential_types::provider::error::{CredentialsError, TokenError};
use aws_smithy_json::deserialize::error::DeserializeError;
use aws_smithy_runtime_api::client::result::SdkError;
use aws_smithy_types::error::display::DisplayErrorContext;
use aws_smithy_types::error::metadata::ProvideErrorMetadata;

/// Environment variable that opts caller-facing error messages back into the
/// verbose SDK/backend source chain. Unset (or any non-truthy value) keeps the
/// sanitized default; a truthy value (`1`, `true`, `yes`, `on`,
/// case-insensitive) restores the full [`DisplayErrorContext`] detail.
const VERBOSE_ERRORS_ENV_VAR: &str = "ATHENA_ADBC_VERBOSE_ERRORS";

#[derive(Clone, Copy, Debug)]
pub(crate) struct ErrorHelper {}

impl driverbase::error::ErrorHelper for ErrorHelper {
    const NAME: &'static str = "athena";
}

impl ErrorHelper {
    /// Convert a failed query execution status into a driver error.
    /// Add the call site's context and location to the result.
    pub(crate) fn from_query_execution_status(
        query_status: &aws_sdk_athena::types::QueryExecutionStatus,
    ) -> driverbase::error::Error<Self> {
        use driverbase::error::ErrorHelper as EH;

        let reason = query_status
            .state_change_reason()
            .unwrap_or("Unknown failure");
        let status = match reason.split_once(':').map(|(code, _)| code) {
            Some("TABLE_ALREADY_EXISTS") => Status::AlreadyExists,
            Some("TYPE_MISMATCH") => Status::InvalidArguments,
            _ => Status::Internal,
        };
        <Self as EH>::status(status).message(reason)
    }

    /// Convert an AWS SDK [`SdkError`] into a driver error with a clean, human-readable message.
    ///
    /// The error status is inferred from the error type:
    /// - [`SdkError::ConstructionFailure`] → `InvalidArguments`
    /// - [`SdkError::TimeoutError`] → `Timeout`
    /// - [`SdkError::DispatchFailure`] with a timeout connector error → `Timeout`
    /// - [`SdkError::DispatchFailure`] with a user connector error → `InvalidArguments`
    /// - [`SdkError::DispatchFailure`] with an I/O connector error → `IO`
    /// - [`SdkError::DispatchFailure`] where the source chain contains a
    ///   [`CredentialsError`] or [`TokenError`]:
    ///   - `ProviderTimedOut` variant → `Timeout`
    ///   - `InvalidConfiguration` variant → `InvalidArguments`
    ///   - all other variants → `Unauthenticated`
    /// - [`SdkError::ResponseError`] → `Internal` (protocol violation)
    /// - [`SdkError::ServiceError`] → classified via [`classify_service_error`]
    /// - Everything else → `Unknown`
    ///
    /// Call `.context("verb phrase")` on the result to add context, then `.to_adbc()` to
    /// convert to an ADBC error.  For example:
    ///
    /// ```rust,ignore
    /// ErrorHelper::from_aws(e).context("validate credentials").to_adbc()
    /// ```
    pub(crate) fn from_aws<E, R>(e: SdkError<E, R>) -> driverbase::error::Error<Self>
    where
        E: std::error::Error + ProvideErrorMetadata + Send + Sync + 'static,
        R: std::fmt::Debug + Send + Sync + 'static,
    {
        Self::from_aws_with_verbose(e, verbose_errors_enabled())
    }

    /// [`from_aws`](Self::from_aws) with the verbose flag supplied explicitly,
    /// so tests can exercise both the sanitized and verbose renderings without
    /// mutating the process-global [`VERBOSE_ERRORS_ENV_VAR`].
    fn from_aws_with_verbose<E, R>(
        e: SdkError<E, R>,
        verbose: bool,
    ) -> driverbase::error::Error<Self>
    where
        E: std::error::Error + ProvideErrorMetadata + Send + Sync + 'static,
        R: std::fmt::Debug + Send + Sync + 'static,
    {
        use driverbase::error::ErrorHelper as EH;

        let (status, message) = match &e {
            SdkError::ConstructionFailure(_) => {
                (Status::InvalidArguments, sdk_error_message(&e, verbose))
            }
            SdkError::TimeoutError(_) => (Status::Timeout, sdk_error_message(&e, verbose)),
            SdkError::DispatchFailure(d) => {
                let status = if let Some(conn) = d.as_connector_error() {
                    if conn.is_timeout() {
                        Status::Timeout
                    } else if conn.is_user() {
                        Status::InvalidArguments
                    } else if conn.is_io() {
                        Status::IO
                    } else {
                        classify_error_chain(conn as &(dyn std::error::Error + 'static))
                            .unwrap_or(Status::Unknown)
                    }
                } else {
                    Status::Unknown
                };
                (status, sdk_error_message(&e, verbose))
            }
            SdkError::ResponseError(_) => (Status::Internal, sdk_error_message(&e, verbose)),
            SdkError::ServiceError(s) => (
                classify_service_error(s.err()),
                format_service_error(s.err(), verbose),
            ),
            _ => (Status::Unknown, sdk_error_message(&e, verbose)),
        };

        <Self as EH>::status(status).message(message)
    }
}

/// Classify a service error by its error code, using [`ProvideErrorMetadata`].
///
/// Maps well-known Athena and S3 error codes to appropriate [`Status`] values.
fn classify_service_error<E>(err: &E) -> Status
where
    E: ProvideErrorMetadata + std::error::Error + 'static,
{
    match err.code() {
        Some(
            "InvalidRequestException"
            | "InvalidRequest"
            | "MalformedQueryException"
            | "EncryptionTypeMismatch"
            | "InvalidWriteOffset",
        ) => Status::InvalidArguments,
        Some("InternalServerException") => Status::Internal,
        Some("TooManyRequestsException" | "TooManyParts") => Status::IO,
        Some("AccessDenied" | "AccessDeniedException") => Status::Unauthorized,
        Some("ResourceNotFoundException" | "NoSuchBucket" | "NoSuchKey") => Status::NotFound,
        Some(
            "UnrecognizedClientException"
            | "InvalidClientTokenId"
            | "ExpiredTokenException"
            | "AuthFailure"
            | "InvalidSignatureException"
            | "SignatureDoesNotMatch",
        ) => Status::Unauthenticated,
        _ => classify_error_chain(err).unwrap_or(Status::Unknown),
    }
}

/// Format a service error for a caller-facing message.
///
/// By default only the non-sensitive error code (the exception shape name) is
/// returned, dropping the service message and request ID to avoid information
/// disclosure. When `verbose` is set, the full
/// `"ErrorCode: message (request ID: ...)"` detail is returned, still omitting
/// the raw HTTP response details that [`DisplayErrorContext`] would include.
/// The error classification ([`Status`]) is unaffected either way.
fn format_service_error<E>(err: &E, verbose: bool) -> String
where
    E: ProvideErrorMetadata + std::error::Error + 'static,
{
    let code = err.code().unwrap_or("unknown error");
    if !verbose {
        return code.to_string();
    }
    let msg = err
        .message()
        .map(str::to_owned)
        .or_else(|| format_deserialize_error(err))
        .unwrap_or_else(|| "(no message)".to_string());
    match err.meta().extra("aws_request_id") {
        Some(request_id) => format!("{code}: {msg} (request ID: {request_id})"),
        None => format!("{code}: {msg}"),
    }
}

fn format_deserialize_error(err: &(dyn std::error::Error + 'static)) -> Option<String> {
    let mut current = err.source();
    while let Some(source) = current {
        if let Some(err) = source.downcast_ref::<DeserializeError>() {
            return Some(format!(
                "{err} (this is a problem with the driver or SDK, please file a bug report)"
            ));
        }
        current = source.source();
    }
    None
}

/// Walk the error source chain looking for a [`CredentialsError`] or [`TokenError`] and
/// return the [`Status`] that best describes the failure, or `None` if neither is found.
///
/// Variant-level mapping:
/// - `ProviderTimedOut` → [`Status::Timeout`]
/// - `InvalidConfiguration` → [`Status::InvalidArguments`]
/// - all other variants → [`Status::Unauthenticated`]
fn classify_error_chain(err: &(dyn std::error::Error + 'static)) -> Option<Status> {
    let mut current: &(dyn std::error::Error + 'static) = err;
    loop {
        if let Some(cred_err) = current.downcast_ref::<CredentialsError>() {
            return Some(match cred_err {
                CredentialsError::ProviderTimedOut(_) => Status::Timeout,
                CredentialsError::InvalidConfiguration(_) => Status::InvalidArguments,
                _ => Status::Unauthenticated,
            });
        }
        if let Some(token_err) = current.downcast_ref::<TokenError>() {
            return Some(match token_err {
                TokenError::ProviderTimedOut(_) => Status::Timeout,
                TokenError::InvalidConfiguration(_) => Status::InvalidArguments,
                _ => Status::Unauthenticated,
            });
        }
        if current.downcast_ref::<DeserializeError>().is_some() {
            return Some(Status::Internal);
        }
        let source = current.source()?;
        current = source;
    }
}

/// Whether verbose SDK error detail is enabled via [`VERBOSE_ERRORS_ENV_VAR`].
fn verbose_errors_enabled() -> bool {
    verbose_errors_from(std::env::var(VERBOSE_ERRORS_ENV_VAR).ok())
}

/// Parses a raw [`VERBOSE_ERRORS_ENV_VAR`] value: truthy iff it is `1`, `true`,
/// `yes` or `on` (case-insensitive, surrounding whitespace ignored).
fn verbose_errors_from(raw: Option<String>) -> bool {
    raw.is_some_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

/// Render an AWS SDK error for a caller-facing message.
///
/// By default the verbose [`DisplayErrorContext`] source chain (endpoints,
/// request IDs, backend detail) is dropped to avoid information disclosure,
/// keeping only the SDK error's top-level `Display` plus its non-sensitive
/// error code. When `verbose` is set, the full `DisplayErrorContext` detail is
/// returned instead. The error classification ([`Status`]) is unaffected.
fn sdk_error_message<E, R>(e: &SdkError<E, R>, verbose: bool) -> String
where
    E: std::error::Error + ProvideErrorMetadata + Send + Sync + 'static,
    R: std::fmt::Debug + Send + Sync + 'static,
{
    if verbose {
        format!("{}", DisplayErrorContext(e))
    } else {
        match e.code() {
            Some(code) => format!("{e} ({code})"),
            None => e.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_athena::error::ErrorMetadata;
    use aws_sdk_athena::error::SdkError;
    use aws_sdk_athena::operation::get_query_execution::GetQueryExecutionError;
    use aws_sdk_athena::types::error::InternalServerException;
    use aws_smithy_mocks::{RuleMode, mock, mock_client};
    use tokio::runtime::Runtime;

    /// SDK source-chain detail that must never appear in a sanitized message.
    const LEAK_MARKER: &str = "verbose-backend-detail host ip-10-0-0-1 internal";
    const ERROR_CODE: &str = "InternalServerException";
    /// Request ID carried in the service error metadata: must never appear in a
    /// sanitized message, but should surface in the verbose rendering.
    const REQUEST_ID: &str = "req-id-deadbeef-0000";

    /// Produce a real [`SdkError`] whose verbose rendering contains
    /// [`LEAK_MARKER`] and whose metadata carries [`ERROR_CODE`].
    fn sample_sdk_error() -> SdkError<GetQueryExecutionError> {
        let rule = mock!(aws_sdk_athena::Client::get_query_execution).then_error(|| {
            GetQueryExecutionError::InternalServerException(
                InternalServerException::builder()
                    .message(LEAK_MARKER)
                    .meta(
                        ErrorMetadata::builder()
                            .code(ERROR_CODE)
                            .message(LEAK_MARKER)
                            .custom("aws_request_id", REQUEST_ID)
                            .build(),
                    )
                    .build(),
            )
        });
        let client = mock_client!(aws_sdk_athena, RuleMode::MatchAny, &[rule]);
        Runtime::new()
            .expect("failed to create tokio runtime")
            .block_on(
                client
                    .get_query_execution()
                    .query_execution_id("qid")
                    .send(),
            )
            .expect_err("the mock is configured to return an error")
    }

    #[test]
    fn sdk_error_message_sanitizes_but_keeps_the_code() {
        let message = sdk_error_message(&sample_sdk_error(), false);
        assert!(
            !message.contains(LEAK_MARKER),
            "default message must not leak the SDK source chain: {message}"
        );
        assert!(
            message.contains(ERROR_CODE),
            "default message should keep the non-sensitive SDK error code: {message}"
        );
    }

    #[test]
    fn sdk_error_message_includes_detail_when_verbose() {
        let message = sdk_error_message(&sample_sdk_error(), true);
        assert!(
            message.contains(LEAK_MARKER),
            "verbose message should include the full SDK source chain: {message}"
        );
    }

    #[test]
    fn verbose_errors_from_parses_the_flag() {
        for raw in ["1", "true", "TRUE", "yes", "on", "  on  "] {
            assert!(
                verbose_errors_from(Some(raw.to_string())),
                "{raw:?} should enable verbose errors"
            );
        }
        for raw in ["0", "false", "no", "off", "", "2", "enabled"] {
            assert!(
                !verbose_errors_from(Some(raw.to_string())),
                "{raw:?} should not enable verbose errors"
            );
        }
        assert!(
            !verbose_errors_from(None),
            "an absent value must default to sanitized errors"
        );
    }

    /// Construction-failure source detail that must never appear in a sanitized
    /// message, but should surface in the verbose rendering.
    const CONSTRUCTION_DETAIL: &str = "verbose-construction-detail socket /tmp/leak.sock";

    /// A non-`ServiceError` [`SdkError`] whose verbose rendering contains
    /// [`CONSTRUCTION_DETAIL`]. Used to confirm the non-service arms stay gated.
    fn sample_construction_error() -> SdkError<GetQueryExecutionError> {
        SdkError::construction_failure(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            CONSTRUCTION_DETAIL,
        ))
    }

    /// Lower a driver error to its caller-facing message and status, matching
    /// what an ADBC consumer ultimately sees.
    fn render(error: driverbase::error::Error<ErrorHelper>) -> (String, Status) {
        let adbc: adbc_core::error::Error = error.into();
        (adbc.message, adbc.status)
    }

    #[test]
    fn from_aws_service_error_is_sanitized_by_default() {
        let (message, status) = render(ErrorHelper::from_aws_with_verbose(
            sample_sdk_error(),
            false,
        ));
        assert_eq!(
            status,
            Status::Internal,
            "InternalServerException must still classify as Internal: {message}"
        );
        assert!(
            !message.contains(LEAK_MARKER),
            "default ServiceError message must not leak the service message: {message}"
        );
        assert!(
            !message.contains(REQUEST_ID),
            "default ServiceError message must not leak the request ID: {message}"
        );
        assert!(
            message.contains(ERROR_CODE),
            "default ServiceError message should keep the error code / exception name: {message}"
        );
    }

    #[test]
    fn from_aws_service_error_includes_detail_when_verbose() {
        let (message, status) =
            render(ErrorHelper::from_aws_with_verbose(sample_sdk_error(), true));
        assert_eq!(
            status,
            Status::Internal,
            "verbose rendering must not change classification: {message}"
        );
        assert!(
            message.contains(LEAK_MARKER),
            "verbose ServiceError message should include the service message: {message}"
        );
        assert!(
            message.contains(REQUEST_ID),
            "verbose ServiceError message should include the request ID: {message}"
        );
    }

    #[test]
    fn from_aws_non_service_error_remains_gated() {
        let (default_message, default_status) = render(ErrorHelper::from_aws_with_verbose(
            sample_construction_error(),
            false,
        ));
        assert_eq!(
            default_status,
            Status::InvalidArguments,
            "construction failure must classify as InvalidArguments: {default_message}"
        );
        assert!(
            !default_message.contains(CONSTRUCTION_DETAIL),
            "default message must not leak the construction source: {default_message}"
        );

        let (verbose_message, verbose_status) = render(ErrorHelper::from_aws_with_verbose(
            sample_construction_error(),
            true,
        ));
        assert_eq!(
            verbose_status,
            Status::InvalidArguments,
            "verbose rendering must not change classification: {verbose_message}"
        );
        assert!(
            verbose_message.contains(CONSTRUCTION_DETAIL),
            "verbose message should include the construction source: {verbose_message}"
        );
    }
}
