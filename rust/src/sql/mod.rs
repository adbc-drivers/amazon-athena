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

mod execution_parameters;
mod lexer;
mod text;
mod tokenizer;

pub(crate) use execution_parameters::{null_literals, render_rows};
pub(crate) use lexer::LexingRules;
pub(crate) use text::{placeholder_count, schema_only_statement};

#[cfg(test)]
mod test_support {
    use super::lexer::LexingRules;

    pub(super) const TRINO: LexingRules = LexingRules {
        nested_block_comments: false,
        escape_strings: false,
        dollar_quoted_strings: false,
    };

    pub(super) const DUCKDB: LexingRules = LexingRules {
        nested_block_comments: true,
        escape_strings: true,
        dollar_quoted_strings: true,
    };
}
