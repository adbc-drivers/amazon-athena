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

use super::lexer::{LexingRules, Token, TokenKind, tokens};

pub(crate) struct TokenizedSql<'a> {
    sql: &'a str,
    tokens: Vec<Token>,
}

pub(crate) fn tokenize(sql: &str, rules: LexingRules) -> TokenizedSql<'_> {
    TokenizedSql {
        sql,
        tokens: tokens(sql, rules).collect(),
    }
}

impl<'a> TokenizedSql<'a> {
    pub(crate) fn first_unterminated(&self) -> Option<Token> {
        self.tokens.iter().copied().find(|token| !token.terminated)
    }

    pub(crate) fn placeholder_count(&self) -> usize {
        self.tokens
            .iter()
            .filter(|token| token.kind == TokenKind::Placeholder)
            .count()
    }

    pub(crate) fn leading_keyword(&self) -> (String, &'a str) {
        let head = self
            .tokens
            .iter()
            .find(|token| token.kind != TokenKind::LeftParenthesis && !token.is_trivia());
        match head {
            Some(token) if token.kind == TokenKind::Word => (
                token.text(self.sql).to_ascii_uppercase(),
                &self.sql[token.end..],
            ),
            Some(token) => (String::new(), &self.sql[token.start..]),
            None => (String::new(), ""),
        }
    }

    pub(crate) fn char_offset(&self, token: Token) -> usize {
        self.sql[..token.start].chars().count()
    }
}
