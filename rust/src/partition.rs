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
use arrow_array::RecordBatchReader;
use arrow_schema::Schema;
use driverbase::error::ErrorHelper as _;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::arrow::async_reader::ParquetObjectReader;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::runtime::Handle;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum FileType {
    Parquet,
    Csv,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct PartitionDescriptor {
    pub location: String,
    pub file_type: FileType,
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

/// Parse an S3 prefix string (without the "s3://" scheme) into (bucket, key_prefix).
/// The key_prefix is guaranteed to end with '/' if non-empty.
pub(crate) fn parse_s3_prefix(s3_prefix_str: &str) -> Result<(String, String)> {
    let mut parts = s3_prefix_str.splitn(2, '/');
    let bucket = parts
        .next()
        .ok_or_else(|| {
            ErrorHelper::invalid_argument()
                .message("location must contain a bucket name")
                .to_adbc()
        })?
        .to_string();
    let mut key_prefix = parts.next().unwrap_or("").to_string();
    if !key_prefix.is_empty() && !key_prefix.ends_with('/') {
        key_prefix.push('/');
    }
    Ok((bucket, key_prefix))
}

/// Read the Arrow schema from a single Parquet file's footer without downloading
/// any row data. Uses the parquet-rs async API with object_store.
pub(crate) fn read_parquet_schema(
    rt: &Handle,
    store: Arc<dyn ObjectStore>,
    path: &Path,
) -> Result<Schema> {
    rt.block_on(async move {
        let path = path.clone();
        let mut reader = ParquetObjectReader::new(store, path);
        let metadata = ArrowReaderMetadata::load_async(&mut reader, ArrowReaderOptions::default())
            .await
            .map_err(|e| {
                ErrorHelper::io()
                    .context("read parquet schema")
                    .message(format!("{e}"))
                    .to_adbc()
            })?;
        Ok(metadata.schema().as_ref().clone())
    })
}

/// Download a single Parquet file from S3 and return a sync RecordBatchReader
/// over its contents. The entire file is buffered in memory.
pub(crate) fn read_parquet_file(
    rt: &Handle,
    store: Arc<dyn ObjectStore>,
    path: &Path,
    batch_size: usize,
) -> Result<Box<dyn RecordBatchReader + Send>> {
    let path = path.clone();
    let bytes = rt
        .block_on(async { store.get(&path).await?.bytes().await })
        .map_err(|e| {
            ErrorHelper::io()
                .context("read parquet file")
                .message(format!("{e}"))
                .to_adbc()
        })?;

    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .map_err(|e| {
            ErrorHelper::io()
                .context("read parquet file")
                .message(format!("{e}"))
                .to_adbc()
        })?
        .with_batch_size(batch_size)
        .build()
        .map_err(|e| {
            ErrorHelper::io()
                .context("read parquet file")
                .message(format!("{e}"))
                .to_adbc()
        })?;

    Ok(Box::new(reader))
}

#[cfg(test)]
mod tests {
    use super::*;
    use adbc_core::error::Error;
    use googletest::prelude::*;
    use rstest::rstest;

    fn descriptor(file_type: FileType) -> PartitionDescriptor {
        PartitionDescriptor {
            location: "s3://bucket/prefix/file".to_string(),
            file_type,
            query_id: "abc123".to_string(),
        }
    }

    mod to_bytes {
        use super::*;

        #[rstest]
        #[case(FileType::Parquet, "\"parquet\"")]
        #[case(FileType::Csv, "\"csv\"")]
        fn test_serializes_file_type_as_snake_case(
            #[case] file_type: FileType,
            #[case] expected: &str,
        ) {
            let desc = descriptor(file_type);

            let bytes = desc.to_bytes().unwrap();

            assert_that!(String::from_utf8(bytes), ok(contains_substring(expected)));
        }
    }

    mod from_bytes {
        use adbc_core::error::Status;

        use super::*;

        #[rstest]
        #[case(FileType::Parquet)]
        #[case(FileType::Csv)]
        fn test_decodes_the_output_of_to_bytes(#[case] file_type: FileType) {
            let desc = descriptor(file_type.clone());
            let bytes = desc.to_bytes().unwrap();

            let decoded = PartitionDescriptor::from_bytes(&bytes);

            assert_that!(
                decoded,
                ok(matches_pattern!(PartitionDescriptor {
                    location: eq("s3://bucket/prefix/file"),
                    file_type: eq(&file_type),
                    query_id: eq("abc123"),
                }))
            );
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
