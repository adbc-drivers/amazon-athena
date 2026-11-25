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

use crate::sql::{LexingRules, Token, TokenKind, tokens};

pub(crate) struct TypeName {
    pub(crate) base: String,
    pub(crate) parameters: Vec<String>,
    pub(crate) suffix: String,
}

impl TypeName {
    pub(crate) fn parse(text: &str) -> Self {
        let text = text.trim();
        let tokens: Vec<Token> = tokens(text, LexingRules::default()).collect();
        let open = tokens.iter().position(|token| nesting(token, text) > 0);
        let base = match open {
            Some(open) => text[..tokens[open].start].trim_end(),
            None => text,
        }
        .to_ascii_lowercase();
        let (parameters, suffix) = match open {
            None => (Vec::new(), ""),
            Some(open) if tokens[open].kind == TokenKind::LeftBracket => {
                (Vec::new(), &text[tokens[open].start..])
            }
            Some(open) => match matching_close(&tokens[open..], text) {
                Some(at) => (
                    top_level_parameters(&tokens[open + 1..open + at], text),
                    &text[tokens[open + at].end..],
                ),
                None => (Vec::new(), ""),
            },
        };
        Self {
            base,
            parameters,
            suffix: suffix.trim().to_string(),
        }
    }

    pub(crate) fn bare_name(&self) -> String {
        if self.suffix.ends_with(']') {
            "ARRAY".to_string()
        } else {
            self.base.to_uppercase()
        }
    }

    pub(crate) fn precision_and_scale(&self) -> Option<(u8, i8)> {
        let precision = self.parameters.first()?.parse().ok()?;
        let scale = match self.parameters.get(1) {
            Some(scale) => scale.parse().ok()?,
            None => 0,
        };
        Some((precision, scale))
    }
}

fn nesting(token: &Token, text: &str) -> i32 {
    match token.kind {
        TokenKind::LeftParenthesis | TokenKind::LeftBracket => 1,
        TokenKind::RightParenthesis | TokenKind::RightBracket => -1,
        TokenKind::Punctuation => match token.text(text) {
            "<" => 1,
            ">" => -1,
            _ => 0,
        },
        _ => 0,
    }
}

fn matching_close(group: &[Token], text: &str) -> Option<usize> {
    let mut depth = 0;
    group.iter().position(|token| {
        depth += nesting(token, text);
        depth <= 0
    })
}

fn top_level_parameters(inner: &[Token], text: &str) -> Vec<String> {
    let (first, last) = match (inner.first(), inner.last()) {
        (Some(first), Some(last)) => (first, last),
        _ => return Vec::new(),
    };
    let mut depth = 0;
    let mut start = first.start;
    let mut parameters = Vec::new();
    for token in inner {
        depth += nesting(token, text);
        if token.kind == TokenKind::Comma && depth == 0 {
            parameters.push(text[start..token.start].trim().to_string());
            start = token.end;
        }
    }
    parameters.push(text[start..last.end].trim().to_string());
    parameters
}

#[cfg(test)]
mod tests {
    use super::*;
    use googletest::prelude::*;
    use rstest::rstest;

    fn parts(base: &str, parameters: &[&str], suffix: &str) -> (String, Vec<String>, String) {
        (
            base.to_string(),
            parameters.iter().map(|p| p.to_string()).collect(),
            suffix.to_string(),
        )
    }

    mod parse {
        use super::*;

        #[rstest]
        #[case::bare("integer", parts("integer", &[], ""))]
        #[case::upper_case("INTEGER", parts("integer", &[], ""))]
        #[case::words("timestamp with time zone", parts("timestamp with time zone", &[], ""))]
        #[case::surrounding_space(" Int ", parts("int", &[], ""))]
        #[case::precision_and_scale("decimal(10,2)", parts("decimal", &["10", "2"], ""))]
        #[case::spaced_parameters("DECIMAL(18, 3)", parts("decimal", &["18", "3"], ""))]
        #[case::one_parameter("varchar(255)", parts("varchar", &["255"], ""))]
        #[case::empty_parameters("decimal()", parts("decimal", &[], ""))]
        #[case::angle_brackets("array<int>", parts("array", &["int"], ""))]
        #[case::nested_angle_brackets(
            "map<string,array<int>>",
            parts("map", &["string", "array<int>"], "")
        )]
        #[case::nested_parentheses(
            "STRUCT(a INTEGER, d DECIMAL(18,3))",
            parts("struct", &["a INTEGER", "d DECIMAL(18,3)"], "")
        )]
        #[case::quoted_name_with_a_bracket(
            r#"STRUCT("a)" INTEGER)"#,
            parts("struct", &[r#""a)" INTEGER"#], "")
        )]
        #[case::list_suffix("INTEGER[]", parts("integer", &[], "[]"))]
        #[case::list_suffix_after_parameters("DECIMAL(18,3)[]", parts("decimal", &["18", "3"], "[]"))]
        #[case::sized_list_suffix("DECIMAL(18,3)[2]", parts("decimal", &["18", "3"], "[2]"))]
        #[case::words_after_parameters(
            "timestamp(3) with time zone",
            parts("timestamp", &["3"], "with time zone")
        )]
        #[case::unclosed_parameters("decimal(10,2", parts("decimal", &[], ""))]
        #[case::empty("", parts("", &[], ""))]
        fn test_splits_a_type_name_into_base_parameters_and_suffix(
            #[case] text: &str,
            #[case] expected: (String, Vec<String>, String),
        ) {
            let type_name = TypeName::parse(text);

            assert_that!(
                (type_name.base, type_name.parameters, type_name.suffix),
                eq(&expected)
            );
        }
    }

    mod precision_and_scale {
        use super::*;

        #[rstest]
        #[case::both("decimal(10,2)", Some((10, 2)))]
        #[case::precision_only("decimal(10)", Some((10, 0)))]
        #[case::none("decimal", None)]
        #[case::not_a_number("decimal(abc)", None)]
        #[case::empty_precision("decimal(,2)", None)]
        #[case::precision_over_u8("decimal(300,2)", None)]
        fn test_reads_the_numeric_parameters_of_a_decimal(
            #[case] text: &str,
            #[case] expected: Option<(u8, i8)>,
        ) {
            assert_that!(TypeName::parse(text).precision_and_scale(), eq(expected));
        }
    }
}
