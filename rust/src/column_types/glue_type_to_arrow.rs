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
use crate::engine::{ResultDecoding, bare_type_name};
use crate::error::ErrorHelper;
use crate::results::{ATHENA_TYPE, ATHENA_TYPE_DETAILS};
use adbc_core::error::Result;
use arrow_schema::DataType;
use aws_sdk_athena::types::ColumnInfo;
use driverbase::error::ErrorHelper as _;
use std::collections::HashMap;

pub(crate) fn glue_type_to_arrow(
    raw: &str,
    decoding: &dyn ResultDecoding,
) -> Result<(DataType, HashMap<String, String>)> {
    let type_name = TypeName::parse(raw);
    let (data_type, mut metadata) = if type_name.suffix.is_empty() {
        let (precision, scale) = type_name.precision_and_scale().unwrap_or((38, 0));
        let column = ColumnInfo::builder()
            .name("")
            .r#type(decoding.result_type_name(&type_name.base))
            .precision(i32::from(precision))
            .scale(i32::from(scale))
            .build()
            .map_err(|e| {
                ErrorHelper::internal(driverbase::location!())
                    .context("describe a Glue column type")
                    .message(format!("{e}"))
                    .to_adbc()
            })?;
        let decoder = decoding.column_decoder(&column);
        (decoder.data_type, decoder.metadata)
    } else {
        (
            DataType::Utf8,
            HashMap::from([(ATHENA_TYPE.to_string(), bare_type_name(&type_name))]),
        )
    };
    metadata.insert(
        ATHENA_TYPE_DETAILS.to_string(),
        raw.trim().to_ascii_uppercase(),
    );
    Ok((data_type, metadata))
}
