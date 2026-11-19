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

use crate::auth::pipeline::AuthStage;
use adbc_core::error::Result;
use aws_credential_types::Credentials;
use aws_credential_types::provider::SharedCredentialsProvider;

pub(crate) struct StaticKeys<'a> {
    pub(crate) access_key_id: &'a str,
    pub(crate) secret_access_key: &'a str,
    pub(crate) session_token: Option<&'a str>,
}

impl AuthStage<()> for StaticKeys<'_> {
    type Out = SharedCredentialsProvider;

    fn run(&self, (): ()) -> Result<SharedCredentialsProvider> {
        Ok(SharedCredentialsProvider::new(Credentials::new(
            self.access_key_id,
            self.secret_access_key,
            self.session_token.map(str::to_string),
            None,
            "explicit",
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::test_support::{resolve, run_stage};
    use googletest::prelude::*;

    #[test]
    fn test_provides_the_given_keys() {
        let provider = run_stage(StaticKeys {
            access_key_id: "AKIA",
            secret_access_key: "secret",
            session_token: Some("token"),
        });

        let creds = resolve(provider);

        assert_that!(creds.access_key_id(), eq("AKIA"));
        assert_that!(creds.secret_access_key(), eq("secret"));
        assert_that!(creds.session_token(), some(eq("token")));
        assert_that!(creds.expiry(), none());
    }
}
