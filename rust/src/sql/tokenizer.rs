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

#[cfg(test)]
mod tests {
    use super::super::test_support::{DUCKDB, TRINO};
    use super::*;
    use googletest::prelude::*;
    use rstest::rstest;

    mod tokenize {
        use super::*;

        #[rstest]
        #[case("SELECT a FROM t", "SELECT", " a FROM t")]
        #[case("  (select 1) union (select 2)", "SELECT", " 1) union (select 2)")]
        #[case(
            "-- note\n/* hint */ WITH c AS (SELECT 1) SELECT * FROM c",
            "WITH",
            " c AS (SELECT 1) SELECT * FROM c"
        )]
        fn test_finds_the_leading_keyword_after_trivia_and_parentheses(
            #[case] sql: &str,
            #[case] keyword: &str,
            #[case] rest: &str,
        ) {
            let actual = tokenize(sql, TRINO).leading_keyword();

            assert_that!(actual, eq(&(keyword.to_string(), rest)));
        }

        #[rstest]
        #[case("\"SELECT\" 1", "\"SELECT\" 1")]
        #[case("1 + 1", "1 + 1")]
        fn test_reports_no_keyword_when_the_statement_starts_with_another_token(
            #[case] sql: &str,
            #[case] rest: &str,
        ) {
            let actual = tokenize(sql, TRINO).leading_keyword();

            assert_that!(actual, eq(&(String::new(), rest)));
        }

        #[rstest]
        #[case("")]
        #[case("-- only a comment")]
        #[case("/* a */ ( ")]
        fn test_reports_no_keyword_for_trivia_only_text(#[case] sql: &str) {
            let actual = tokenize(sql, TRINO).leading_keyword();

            assert_that!(actual, eq(&(String::new(), "")));
        }

        #[rstest]
        #[case("SELECT ?, '?', ? -- ?", TRINO, 2)]
        #[case("SELECT $$?$$, ?", DUCKDB, 1)]
        fn test_counts_the_placeholder_tokens(
            #[case] sql: &str,
            #[case] rules: LexingRules,
            #[case] expected: usize,
        ) {
            let actual = tokenize(sql, rules).placeholder_count();

            assert_that!(actual, eq(expected));
        }

        #[rstest]
        #[case("SELECT 'a' /* b", 11)]
        #[case("é'", 1)]
        fn test_reports_the_first_unterminated_token_at_its_character_offset(
            #[case] sql: &str,
            #[case] offset: usize,
        ) {
            let tokenized = tokenize(sql, TRINO);

            let actual = tokenized
                .first_unterminated()
                .map(|token| tokenized.char_offset(token));

            assert_that!(actual, some(eq(offset)));
        }

        #[test]
        fn test_reports_no_unterminated_token_for_complete_text() {
            let actual = tokenize("SELECT 'a' /* b */ \"c\"", TRINO).first_unterminated();

            assert_that!(actual, none());
        }
    }
}
