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
use aws_sdk_athena::types::ColumnInfo;

pub(crate) struct ColumnType {
    pub(crate) name: TypeName,
    pub(crate) text: String,
    pub(crate) precision: u8,
    pub(crate) scale: i8,
}

impl ColumnType {
    pub(crate) fn parse(text: &str, precision: u8, scale: i8) -> Self {
        let name = TypeName::parse(text);
        let (precision, scale) = name.precision_and_scale().unwrap_or((precision, scale));
        Self {
            name,
            text: text.to_string(),
            precision,
            scale,
        }
    }
}

impl From<&ColumnInfo> for ColumnType {
    fn from(column: &ColumnInfo) -> Self {
        Self::parse(
            column.r#type(),
            column.precision() as u8,
            column.scale() as i8,
        )
    }
}
