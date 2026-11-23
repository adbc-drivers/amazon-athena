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
