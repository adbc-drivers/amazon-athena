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

use std::fmt;

/// A raw JSON Web Token. Its `Debug` output never shows the token.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct Jwt(String);

impl Jwt {
    pub(in crate::auth) fn new(token: String) -> Self {
        Self(token)
    }

    pub(in crate::auth) fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Jwt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Jwt(** redacted **)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use googletest::prelude::*;

    #[test]
    fn test_debug_output_hides_the_token() {
        let jwt = Jwt::new("header.payload.signature".to_string());

        assert_that!(format!("{jwt:?}"), eq("Jwt(** redacted **)"));
    }
}
