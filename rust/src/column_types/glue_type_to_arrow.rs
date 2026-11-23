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

use super::TypeName;
use arrow_schema::{DataType, TimeUnit};

pub(crate) fn glue_type_to_arrow(raw: &str) -> (DataType, String) {
    let type_name = TypeName::parse(raw);
    let as_text = || (DataType::Utf8, raw.trim().to_ascii_uppercase());
    if !type_name.suffix.is_empty() {
        return as_text();
    }
    match type_name.base.as_str() {
        "boolean" => (DataType::Boolean, "BOOLEAN".to_string()),
        "tinyint" => (DataType::Int8, "TINYINT".to_string()),
        "smallint" => (DataType::Int16, "SMALLINT".to_string()),
        "int" | "integer" => (DataType::Int32, "INTEGER".to_string()),
        "bigint" => (DataType::Int64, "BIGINT".to_string()),
        "float" | "real" => (DataType::Float32, "FLOAT".to_string()),
        "double" => (DataType::Float64, "DOUBLE".to_string()),
        "date" => (DataType::Date32, "DATE".to_string()),
        "timestamp" => (
            DataType::Timestamp(TimeUnit::Millisecond, None),
            "TIMESTAMP".to_string(),
        ),
        "char" => (DataType::Utf8, "CHAR".to_string()),
        "varchar" | "string" => (DataType::Utf8, "VARCHAR".to_string()),
        "binary" | "varbinary" => (DataType::Binary, "VARBINARY".to_string()),
        "decimal" => {
            let (precision, scale) = type_name.precision_and_scale().unwrap_or((38, 0));
            (
                DataType::Decimal128(precision, scale),
                format!("DECIMAL({precision},{scale})"),
            )
        }
        _ => as_text(),
    }
}
