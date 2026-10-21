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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct PartitionDescriptor {
    pub location: String,
    pub file_type: FileType,
    pub query_id: String,
}

impl PartitionDescriptor {
    pub(crate) fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("PartitionDescriptor serialization is infallible")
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
    use asserting::prelude::*;

    #[test]
    fn test_round_trip_parquet() {
        let desc = PartitionDescriptor {
            location: "s3://bucket/prefix/file.parquet".to_string(),
            file_type: FileType::Parquet,
            query_id: "abc123".to_string(),
        };
        let bytes = desc.to_bytes();
        let decoded = PartitionDescriptor::from_bytes(&bytes).unwrap();
        assert_that!(decoded).is_equal_to(desc);
    }

    #[test]
    fn test_round_trip_csv() {
        let bytes = PartitionDescriptor {
            location: "s3://bucket/query.csv".to_string(),
            file_type: FileType::Csv,
            query_id: "def456".to_string(),
        }
        .to_bytes();
        let decoded = PartitionDescriptor::from_bytes(&bytes).unwrap();
        assert_that!(decoded)
            .extracting_ref("file type", |d| &d.file_type)
            .is_equal_to(FileType::Csv)
            .and()
            .extracting_ref("query ID", |d| &d.query_id)
            .is_equal_to("def456");
    }

    #[test]
    fn test_from_bytes_invalid() {
        let result = PartitionDescriptor::from_bytes(b"not json");
        assert_that!(result).is_err();
    }

    #[test]
    fn test_file_type_serialized_as_snake_case() {
        let desc1 = PartitionDescriptor {
            location: "s3://b/f".to_string(),
            file_type: FileType::Parquet,
            query_id: "q".to_string(),
        };
        let desc2 = PartitionDescriptor {
            location: "s3://b/f".to_string(),
            file_type: FileType::Csv,
            query_id: "q".to_string(),
        };
        let json1 = String::from_utf8(desc1.to_bytes()).unwrap();
        let json2 = String::from_utf8(desc2.to_bytes()).unwrap();
        assert_that!(json1).contains("\"parquet\"");
        assert_that!(json2).contains("\"csv\"");
    }
}
