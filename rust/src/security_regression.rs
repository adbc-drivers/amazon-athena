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

//! Security regression tests covering the driver's current (base) behavior.
//!
//! These are offline, dependency-free black-box tests over the driver's own
//! option validators and Arrow schema mapping. They assert three security
//! properties:
//!
//! 1. Option-validation safety — unrecognised authentication types, execution
//!    modes, and non-`s3://` locations are rejected with `InvalidArguments`
//!    rather than silently accepted.
//! 2. Error-message non-reflection — rejection messages do not echo the
//!    caller-supplied (potentially attacker-controlled) value back, so a bad
//!    value cannot smuggle content into an error surface.
//! 3. Arrow schema panic-safety — mapping Athena column metadata to an Arrow
//!    schema never panics, including on unknown/complex type names.
//!
//! The tests exercise only behavior present on the current base; they do not
//! depend on any in-flight fix branches.

use crate::batch_reader::column_info_to_schema;
use crate::state::{
    parse_auth_type, parse_execution_mode, validate_output_location, validate_s3_location,
};
use adbc_core::error::Status;
use arrow_schema::DataType;
use aws_sdk_athena::types::ColumnInfo;

/// Values a caller might supply for `athena.auth_type` that must be rejected,
/// including SQL/path-injection-flavoured strings.
const BOGUS_AUTH_TYPES: &[&str] = &[
    "root",
    "IAM",
    "access_key ",
    "iam; DROP TABLE users",
    "../admin",
    "profile\n",
];

#[test]
fn auth_type_rejects_unknown_values() {
    for bad in BOGUS_AUTH_TYPES {
        let err = parse_auth_type(bad)
            .err()
            .unwrap_or_else(|| panic!("auth_type {bad:?} should have been rejected"));
        assert_eq!(err.status, Status::InvalidArguments, "input {bad:?}");
    }
}

/// Rejection messages are static and must not echo distinctive, potentially
/// attacker-controlled tokens from the supplied value.
#[test]
fn error_messages_do_not_reflect_injected_values() {
    let auth_err = parse_auth_type("iam'; DROP TABLE users; --").err().unwrap();
    assert!(
        !auth_err.message.contains("DROP TABLE"),
        "auth error reflected input: {}",
        auth_err.message
    );

    let path_err = validate_s3_location("athena.output_location", "file:///etc/passwd")
        .err()
        .unwrap();
    assert!(
        !path_err.message.contains("etc/passwd"),
        "location error reflected input: {}",
        path_err.message
    );

    let ssrf_err = validate_s3_location(
        "athena.output_location",
        "http://169.254.169.254/latest/meta-data/",
    )
    .err()
    .unwrap();
    assert!(
        !ssrf_err.message.contains("169.254"),
        "location error reflected input: {}",
        ssrf_err.message
    );
}

#[test]
fn auth_type_accepts_known_values() {
    for good in ["iam", "", "access_key", "profile"] {
        assert!(parse_auth_type(good).is_ok(), "auth_type {good:?}");
    }
}

#[test]
fn execution_mode_rejects_unknown_values() {
    for bad in ["", "parquet", "unload", "GETQUERYRESULTS; --"] {
        let err = parse_execution_mode(bad)
            .err()
            .unwrap_or_else(|| panic!("execution_mode {bad:?} should have been rejected"));
        assert_eq!(err.status, Status::InvalidArguments, "input {bad:?}");
    }
}

#[test]
fn execution_mode_accepts_known_values_case_insensitively() {
    for good in [
        "getqueryresults",
        "GetQueryResults",
        "unload_parquet",
        "UNLOAD_PARQUET",
    ] {
        assert!(
            parse_execution_mode(good).is_ok(),
            "execution_mode {good:?}"
        );
    }
}

#[test]
fn s3_location_rejects_non_s3_schemes() {
    let bad_locations = [
        "file:///etc/passwd",
        "https://example.com/results/",
        "http://169.254.169.254/latest/meta-data/",
        "javascript:alert(1)",
        "S3://wrong-case/",
        "/local/path",
        "",
    ];
    for bad in bad_locations {
        let err = validate_s3_location("athena.output_location", bad)
            .err()
            .unwrap_or_else(|| panic!("location {bad:?} should have been rejected"));
        assert_eq!(err.status, Status::InvalidArguments, "input {bad:?}");
    }
}

#[test]
fn output_location_rejects_non_s3_schemes() {
    assert_eq!(
        validate_output_location("file:///etc/shadow")
            .err()
            .map(|e| e.status),
        Some(Status::InvalidArguments)
    );
    assert_eq!(
        validate_output_location("ftp://host/x")
            .err()
            .map(|e| e.status),
        Some(Status::InvalidArguments)
    );
}

#[test]
fn s3_location_accepts_valid_uris() {
    assert!(validate_s3_location("athena.output_location", "s3://bucket/prefix/").is_ok());
    assert!(validate_output_location("s3://bucket/").is_ok());
}

#[test]
fn column_info_to_schema_is_panic_safe_on_unknown_types() {
    // Empty metadata maps to an empty schema without panicking.
    assert_eq!(column_info_to_schema(&[]).fields().len(), 0);

    // Unknown and complex/nested type names fall back to Utf8 rather than
    // panicking or producing an invalid Arrow type.
    let columns = vec![
        ColumnInfo::builder()
            .name("a")
            .r#type("array<int>")
            .build()
            .unwrap(),
        ColumnInfo::builder()
            .name("b")
            .r#type("totally_unknown_type")
            .build()
            .unwrap(),
        ColumnInfo::builder()
            .name("c")
            .r#type("integer")
            .build()
            .unwrap(),
    ];
    let schema = column_info_to_schema(&columns);
    assert_eq!(schema.fields().len(), 3);
    assert_eq!(schema.field(0).data_type(), &DataType::Utf8);
    assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
    assert_eq!(schema.field(2).data_type(), &DataType::Int32);
}
