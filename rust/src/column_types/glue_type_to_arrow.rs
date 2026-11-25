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

use super::{ColumnType, TypeName};
use crate::engine::ResultDecoding;
use crate::results::{ATHENA_TYPE, ATHENA_TYPE_DETAILS};
use arrow_schema::DataType;
use std::collections::HashMap;

pub(crate) fn glue_type_to_arrow(
    raw: &str,
    decoding: &dyn ResultDecoding,
) -> (DataType, HashMap<String, String>) {
    let glue = TypeName::parse(raw);
    let (data_type, mut metadata) = if glue.suffix.is_empty() {
        let (precision, scale) = glue.precision_and_scale().unwrap_or((38, 0));
        let column = ColumnType::parse(&decoding.result_type_name(&glue.base), precision, scale);
        let decoder = decoding.column_decoder(&column);
        (decoder.data_type, decoder.metadata)
    } else {
        (
            DataType::Utf8,
            HashMap::from([(ATHENA_TYPE.to_string(), glue.bare_name())]),
        )
    };
    metadata.insert(
        ATHENA_TYPE_DETAILS.to_string(),
        raw.trim().to_ascii_uppercase(),
    );
    (data_type, metadata)
}
