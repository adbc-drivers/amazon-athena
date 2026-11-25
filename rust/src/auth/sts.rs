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

use aws_credential_types::Credentials;
use aws_credential_types::provider::{self, error::CredentialsError};
use std::time::SystemTime;

pub(in crate::auth) fn into_credentials(
    issued: Option<aws_sdk_sts::types::Credentials>,
    provider_name: &'static str,
) -> provider::Result {
    let Some(issued) = issued else {
        return Err(CredentialsError::provider_error(
            "STS returned no credentials",
        ));
    };
    let expiry =
        SystemTime::try_from(issued.expiration).map_err(CredentialsError::provider_error)?;
    Ok(Credentials::new(
        issued.access_key_id,
        issued.secret_access_key,
        Some(issued.session_token),
        Some(expiry),
        provider_name,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_smithy_types::DateTime;
    use googletest::prelude::*;
    use std::error::Error as _;
    use std::time::{Duration, UNIX_EPOCH};

    fn build_issued(expiration: DateTime) -> aws_sdk_sts::types::Credentials {
        aws_sdk_sts::types::Credentials::builder()
            .access_key_id("ASIAROLE")
            .secret_access_key("role-secret")
            .session_token("role-token")
            .expiration(expiration)
            .build()
            .expect("issued credentials")
    }

    fn message(error: &CredentialsError) -> String {
        error.source().map(ToString::to_string).unwrap_or_default()
    }

    #[test]
    fn test_returns_the_issued_credentials() {
        let creds = into_credentials(
            Some(build_issued(DateTime::from_secs(1_794_571_200))),
            "WebIdentityToken",
        )
        .expect("credentials");

        assert_that!(creds.access_key_id(), eq("ASIAROLE"));
        assert_that!(creds.secret_access_key(), eq("role-secret"));
        assert_that!(creds.session_token(), some(eq("role-token")));
        assert_that!(
            creds.expiry(),
            some(eq(UNIX_EPOCH + Duration::from_secs(1_794_571_200)))
        );
    }

    #[test]
    fn test_rejects_a_response_without_credentials() {
        let error = into_credentials(None, "WebIdentityToken").expect_err("no credentials");

        assert_that!(error, pat!(CredentialsError::ProviderError(anything())));
        assert_that!(message(&error), eq("STS returned no credentials"));
    }
}
