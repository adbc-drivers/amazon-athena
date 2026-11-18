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

use crate::error::ErrorHelper;
use adbc_core::error::Result;
use driverbase::error::ErrorHelper as _;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct PartitionDescriptor {
    pub location: String,
    pub query_id: String,
}

impl PartitionDescriptor {
    pub(crate) fn to_bytes(&self) -> Result<Vec<u8>> {
        serde_json::to_vec(self).map_err(|e| {
            ErrorHelper::internal(driverbase::location!())
                .context("serialize partition descriptor")
                .message(format!("{e}"))
                .to_adbc()
        })
    }

    pub(crate) fn from_bytes(bytes: &[u8]) -> Result<Self> {
        serde_json::from_slice(bytes).map_err(|e| {
            ErrorHelper::invalid_argument()
                .context("deserialize partition descriptor")
                .message(format!("{e}"))
                .to_adbc()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adbc_core::error::Error;
    use googletest::prelude::*;

    fn descriptor() -> PartitionDescriptor {
        PartitionDescriptor {
            location: "s3://bucket/prefix/file".to_string(),
            query_id: "abc123".to_string(),
        }
    }

    mod to_bytes {
        use super::*;

        #[test]
        fn test_serializes_as_json() {
            let bytes = descriptor().to_bytes();

            assert_that!(
                bytes.map(String::from_utf8),
                ok(ok(eq(
                    "{\"location\":\"s3://bucket/prefix/file\",\"query_id\":\"abc123\"}"
                )))
            );
        }
    }

    mod from_bytes {
        use adbc_core::error::Status;

        use super::*;

        #[test]
        fn test_decodes_the_output_of_to_bytes() -> adbc_core::error::Result<()> {
            let bytes = descriptor().to_bytes()?;

            let decoded = PartitionDescriptor::from_bytes(&bytes);

            assert_that!(
                decoded,
                ok(matches_pattern!(PartitionDescriptor {
                    location: eq("s3://bucket/prefix/file"),
                    query_id: eq("abc123"),
                }))
            );
            Ok(())
        }

        #[test]
        fn test_rejects_invalid_json() {
            let result = PartitionDescriptor::from_bytes(b"not json");

            assert_that!(
                result,
                err(field!(&Error.status, eq(Status::InvalidArguments)))
            );
        }
    }
}
