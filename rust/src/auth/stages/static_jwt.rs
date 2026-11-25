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

use crate::auth::jwt::Jwt;
use crate::auth::pipeline::AuthStage;
use adbc_core::error::Result;

pub(crate) struct StaticJwt<'a> {
    pub(crate) token: &'a str,
}

impl AuthStage<()> for StaticJwt<'_> {
    type Out = Jwt;

    fn run(&self, (): ()) -> Result<Jwt> {
        Ok(Jwt::new(self.token.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use googletest::prelude::*;

    #[test]
    fn test_provides_the_given_token() {
        let jwt = StaticJwt {
            token: "header.payload.signature",
        }
        .run(())
        .unwrap_or_else(|e| panic!("stage failed: {e}"));

        assert_that!(jwt.as_str(), eq("header.payload.signature"));
    }
}
