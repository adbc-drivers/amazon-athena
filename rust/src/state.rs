// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

use crate::error::ErrorHelper;
use adbc_core::error::Result;
use adbc_core::options::OptionValue;
use driverbase::error::ErrorHelper as _;
use std::sync::Arc;
use tokio::runtime::Runtime;

/// Common state shared between a connection and the statements it creates.
///
/// All fields are cheap to clone: the AWS SDK clients use internal `Arc`
/// handles, and the runtime is wrapped in `Arc` so every clone shares the
/// same tokio `Runtime`.
#[derive(Clone)]
pub(crate) struct AthenaState {
    pub(crate) rt: Arc<Runtime>,
    pub(crate) client: aws_sdk_athena::Client,
    pub(crate) s3_client: aws_sdk_s3::Client,
    pub(crate) output_location: Option<String>,
}

/// Validate a value for `athena.output_location`.
pub(crate) fn validate_output_location(value: &str) -> Result<()> {
    if !value.starts_with("s3://") {
        return Err(ErrorHelper::invalid_argument()
            .context("set athena.output_location")
            .message("value must start with s3://")
            .to_adbc());
    }
    Ok(())
}

impl AthenaState {
    /// Try to handle a driver-specific option. Returns `Ok(true)` if the option
    /// was recognised and applied, `Ok(false)` if the caller should keep looking,
    /// or an error if the key is recognised but the value is invalid.
    pub(crate) fn try_set_option(&mut self, key: &str, value: &OptionValue) -> Result<bool> {
        match key {
            "athena.output_location" => match value {
                OptionValue::String(v) => {
                    validate_output_location(v)?;
                    self.output_location = Some(v.clone());
                    Ok(true)
                }
                _ => Err(ErrorHelper::invalid_argument()
                    .context("set athena.output_location")
                    .message("value must be a string")
                    .to_adbc()),
            },
            _ => Ok(false),
        }
    }

    /// Try to retrieve a driver-specific string option. Returns `Some(Ok(value))`
    /// if the option is recognised and has a value set, `None` otherwise (so the
    /// caller can fall through to its own unknown-option error).
    pub(crate) fn try_get_option(&self, key: &str) -> Option<Result<String>> {
        match key {
            "athena.output_location" => self.output_location.clone().map(Ok),
            _ => None,
        }
    }
}
