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
use std::os::raw::c_char;

#[derive(Clone, Copy, Debug)]
pub(crate) struct ErrorHelper {}

impl driverbase::error::ErrorHelper for ErrorHelper {
    const NAME: &'static str = "athena";
}

impl ErrorHelper {
    pub(crate) fn not_supported() -> driverbase::error::Error<Self> {
        use driverbase::error::ErrorHelper as EH;

        let feature_not_supported = b"0A000".map(|byte| byte as c_char);
        <Self as EH>::not_implemented().sqlstate(feature_not_supported)
    }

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
        use driverbase::error::ErrorHelper as EH;

        let (status, message) = match &e {
            SdkError::ConstructionFailure(_) => (
                Status::InvalidArguments,
                format!("{}", DisplayErrorContext(&e)),
            ),
            SdkError::TimeoutError(_) => (Status::Timeout, format!("{}", DisplayErrorContext(&e))),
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
                (status, format!("{}", DisplayErrorContext(&e)))
            }
            SdkError::ResponseError(_) => {
                (Status::Internal, format!("{}", DisplayErrorContext(&e)))
            }
            SdkError::ServiceError(s) => (
                classify_service_error(s.err()),
                format_service_error(s.err()),
            ),
            _ => (Status::Unknown, format!("{}", DisplayErrorContext(&e))),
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

/// Format a service error as `"ErrorCode: message (request ID: ...)"`, omitting the raw
/// HTTP response details that [`DisplayErrorContext`] would include.
pub(crate) fn format_service_error<E>(err: &E) -> String
where
    E: ProvideErrorMetadata + std::error::Error + 'static,
{
    let code = err.code().unwrap_or("unknown error");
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
