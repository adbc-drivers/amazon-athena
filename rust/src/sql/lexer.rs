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

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct LexingRules {
    pub(crate) nested_block_comments: bool,
    pub(crate) escape_strings: bool,
    pub(crate) dollar_quoted_strings: bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum TokenKind {
    Whitespace,
    Word,
    Number,
    String,
    QuotedIdentifier,
    LineComment,
    BlockComment,
    Placeholder,
    LeftParenthesis,
    RightParenthesis,
    LeftBracket,
    RightBracket,
    LeftBrace,
    RightBrace,
    Comma,
    Colon,
    DoubleColon,
    Semicolon,
    Punctuation,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Token {
    pub(crate) kind: TokenKind,
    pub(crate) start: usize,
    pub(crate) end: usize,
    pub(crate) terminated: bool,
}

impl Token {
    pub(crate) fn text<'a>(&self, sql: &'a str) -> &'a str {
        &sql[self.start..self.end]
    }

    pub(crate) fn is_trivia(&self) -> bool {
        matches!(
            self.kind,
            TokenKind::Whitespace | TokenKind::LineComment | TokenKind::BlockComment
        )
    }
}

pub(crate) struct Tokens<'a> {
    sql: &'a str,
    rules: LexingRules,
    index: usize,
}

pub(crate) fn tokens(sql: &str, rules: LexingRules) -> Tokens<'_> {
    Tokens {
        sql,
        rules,
        index: 0,
    }
}

impl Iterator for Tokens<'_> {
    type Item = Token;

    fn next(&mut self) -> Option<Token> {
        let c = self.peek()?;
        let start = self.index;
        let escape_string = self.rules.escape_strings
            && (c == 'e' || c == 'E')
            && self.rest()[1..].starts_with('\'');
        let line_comment = self.rest().starts_with("--");
        let block_comment = self.rest().starts_with("/*");
        let (kind, terminated) = if c.is_whitespace() {
            self.take_while(char::is_whitespace);
            (TokenKind::Whitespace, true)
        } else if escape_string {
            self.advance(c);
            (TokenKind::String, self.quoted('\'', true))
        } else if let Some(delimiter) = self.dollar_quote_delimiter(start) {
            (TokenKind::String, self.dollar_quoted(delimiter))
        } else if c.is_alphabetic() || c == '_' {
            let dollar_in_words = self.rules.dollar_quoted_strings;
            self.take_while(|c| c.is_alphanumeric() || c == '_' || (dollar_in_words && c == '$'));
            (TokenKind::Word, true)
        } else if c.is_ascii_digit() {
            self.take_while(|c| c.is_ascii_digit());
            (TokenKind::Number, true)
        } else if c == '\'' {
            (TokenKind::String, self.quoted('\'', false))
        } else if c == '"' || c == '`' {
            (TokenKind::QuotedIdentifier, self.quoted(c, false))
        } else if line_comment {
            self.line_comment();
            (TokenKind::LineComment, true)
        } else if block_comment {
            (TokenKind::BlockComment, self.block_comment())
        } else if c == ':' && self.rest()[1..].starts_with(':') {
            self.index += 2;
            (TokenKind::DoubleColon, true)
        } else {
            self.advance(c);
            (punctuation_kind(c), true)
        };
        Some(Token {
            kind,
            start,
            end: self.index,
            terminated,
        })
    }
}

fn punctuation_kind(c: char) -> TokenKind {
    match c {
        '?' => TokenKind::Placeholder,
        '(' => TokenKind::LeftParenthesis,
        ')' => TokenKind::RightParenthesis,
        '[' => TokenKind::LeftBracket,
        ']' => TokenKind::RightBracket,
        '{' => TokenKind::LeftBrace,
        '}' => TokenKind::RightBrace,
        ',' => TokenKind::Comma,
        ':' => TokenKind::Colon,
        ';' => TokenKind::Semicolon,
        _ => TokenKind::Punctuation,
    }
}

impl<'a> Tokens<'a> {
    fn rest(&self) -> &str {
        &self.sql[self.index..]
    }

    fn peek(&self) -> Option<char> {
        self.rest().chars().next()
    }

    fn advance(&mut self, c: char) {
        self.index += c.len_utf8();
    }

    fn take_while(&mut self, accept: impl Fn(char) -> bool) {
        while let Some(c) = self.peek().filter(|c| accept(*c)) {
            self.advance(c);
        }
    }

    fn quoted(&mut self, delimiter: char, backslash_escapes: bool) -> bool {
        self.advance(delimiter);
        while let Some(c) = self.peek() {
            self.advance(c);
            if backslash_escapes && c == '\\' {
                match self.peek() {
                    Some(escaped) => self.advance(escaped),
                    None => return false,
                }
            } else if c == delimiter {
                if self.peek() == Some(delimiter) {
                    self.advance(delimiter);
                } else {
                    return true;
                }
            }
        }
        false
    }

    fn dollar_quote_delimiter(&self, start: usize) -> Option<&'a str> {
        if !self.rules.dollar_quoted_strings || !self.sql[start..].starts_with('$') {
            return None;
        }
        let after_dollar = &self.sql[start + 1..];
        let tag_len = after_dollar
            .chars()
            .take_while(|c| c.is_alphanumeric() || *c == '_' || !c.is_ascii())
            .map(char::len_utf8)
            .sum::<usize>();
        if after_dollar.starts_with(|c: char| c.is_ascii_digit())
            || !after_dollar[tag_len..].starts_with('$')
        {
            return None;
        }
        Some(&self.sql[start..start + tag_len + 2])
    }

    fn dollar_quoted(&mut self, delimiter: &str) -> bool {
        self.index += delimiter.len();
        match self.rest().find(delimiter) {
            Some(offset) => {
                self.index += offset + delimiter.len();
                true
            }
            None => {
                self.index = self.sql.len();
                false
            }
        }
    }

    fn line_comment(&mut self) {
        self.index += 2;
        while let Some(c) = self.peek() {
            self.advance(c);
            if c == '\n' {
                return;
            }
            if c == '\r' {
                if self.peek() == Some('\n') {
                    self.advance('\n');
                }
                return;
            }
        }
    }

    fn block_comment(&mut self) -> bool {
        self.index += 2;
        let mut depth = 1;
        while let Some(c) = self.peek() {
            if self.rest().starts_with("*/") {
                self.index += 2;
                depth -= 1;
                if depth == 0 {
                    return true;
                }
            } else if self.rules.nested_block_comments && self.rest().starts_with("/*") {
                self.index += 2;
                depth += 1;
            } else {
                self.advance(c);
            }
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use googletest::prelude::*;
    use rstest::rstest;

    mod tokens {
        use super::*;

        fn texts(sql: &str, rules: LexingRules) -> Vec<(TokenKind, &str)> {
            tokens(sql, rules)
                .map(|token| (token.kind, &sql[token.start..token.end]))
                .collect()
        }

        #[test]
        fn test_splits_sql_into_words_strings_identifiers_comments_and_placeholders() {
            let actual = texts(
                "SELECT 'it''s', \"q\"\"i\" -- c\n/* b */ 12 FROM t WHERE a = ?",
                LexingRules::default(),
            );

            assert_that!(
                actual,
                elements_are![
                    eq(&(TokenKind::Word, "SELECT")),
                    eq(&(TokenKind::Whitespace, " ")),
                    eq(&(TokenKind::String, "'it''s'")),
                    eq(&(TokenKind::Comma, ",")),
                    eq(&(TokenKind::Whitespace, " ")),
                    eq(&(TokenKind::QuotedIdentifier, "\"q\"\"i\"")),
                    eq(&(TokenKind::Whitespace, " ")),
                    eq(&(TokenKind::LineComment, "-- c\n")),
                    eq(&(TokenKind::BlockComment, "/* b */")),
                    eq(&(TokenKind::Whitespace, " ")),
                    eq(&(TokenKind::Number, "12")),
                    eq(&(TokenKind::Whitespace, " ")),
                    eq(&(TokenKind::Word, "FROM")),
                    eq(&(TokenKind::Whitespace, " ")),
                    eq(&(TokenKind::Word, "t")),
                    eq(&(TokenKind::Whitespace, " ")),
                    eq(&(TokenKind::Word, "WHERE")),
                    eq(&(TokenKind::Whitespace, " ")),
                    eq(&(TokenKind::Word, "a")),
                    eq(&(TokenKind::Whitespace, " ")),
                    eq(&(TokenKind::Punctuation, "=")),
                    eq(&(TokenKind::Whitespace, " ")),
                    eq(&(TokenKind::Placeholder, "?")),
                ]
            );
        }

        #[rstest]
        #[case("-- c\rSELECT", "-- c\r")]
        #[case("-- c\r\nSELECT", "-- c\r\n")]
        #[case("-- c", "-- c")]
        fn test_ends_a_line_comment_at_the_line_break(#[case] sql: &str, #[case] comment: &str) {
            let actual = texts(sql, LexingRules::default());

            assert_that!(actual.first(), some(eq(&(TokenKind::LineComment, comment))));
        }

        #[test]
        fn test_nests_block_comments_on_duckdb() {
            let actual = texts(
                "/* a /* b */ c */",
                LexingRules {
                    nested_block_comments: true,
                    escape_strings: true,
                    dollar_quoted_strings: true,
                },
            );

            assert_that!(
                actual,
                elements_are![eq(&(TokenKind::BlockComment, "/* a /* b */ c */"))]
            );
        }

        #[test]
        fn test_does_not_nest_block_comments_on_trino() {
            let actual = texts("/* a /* b */ c */", LexingRules::default());

            assert_that!(
                actual.first(),
                some(eq(&(TokenKind::BlockComment, "/* a /* b */")))
            );
        }

        #[rstest]
        #[case("E'it\\'s'")]
        #[case("e'a''b'")]
        fn test_reads_an_escape_string_on_duckdb(#[case] sql: &str) {
            let actual = texts(
                sql,
                LexingRules {
                    nested_block_comments: true,
                    escape_strings: true,
                    dollar_quoted_strings: true,
                },
            );

            assert_that!(actual, elements_are![eq(&(TokenKind::String, sql))]);
        }

        #[test]
        fn test_reads_the_e_prefix_as_a_word_on_trino() {
            let actual = texts("E'a'", LexingRules::default());

            assert_that!(
                actual,
                elements_are![eq(&(TokenKind::Word, "E")), eq(&(TokenKind::String, "'a'"))]
            );
        }

        #[rstest]
        #[case("$$ ? $$")]
        #[case("$tag$ ? $tag$")]
        #[case("$t_1$'$t_1$")]
        #[case("$é$ ? $é$")]
        fn test_reads_a_dollar_quoted_string_on_duckdb(#[case] sql: &str) {
            let actual = texts(
                sql,
                LexingRules {
                    nested_block_comments: true,
                    escape_strings: true,
                    dollar_quoted_strings: true,
                },
            );

            assert_that!(actual, elements_are![eq(&(TokenKind::String, sql))]);
        }

        #[test]
        fn test_keeps_a_dollar_sign_inside_a_word_on_duckdb() {
            let actual = texts(
                "a$b$ ?",
                LexingRules {
                    nested_block_comments: true,
                    escape_strings: true,
                    dollar_quoted_strings: true,
                },
            );

            assert_that!(
                actual,
                elements_are![
                    eq(&(TokenKind::Word, "a$b$")),
                    eq(&(TokenKind::Whitespace, " ")),
                    eq(&(TokenKind::Placeholder, "?")),
                ]
            );
        }

        #[rstest]
        #[case("`a?b`")]
        #[case("`a``b`")]
        fn test_reads_a_backtick_quoted_identifier(#[case] sql: &str) {
            let actual = texts(sql, LexingRules::default());

            assert_that!(
                actual,
                elements_are![eq(&(TokenKind::QuotedIdentifier, sql))]
            );
        }

        #[rstest]
        #[case("(", TokenKind::LeftParenthesis)]
        #[case(")", TokenKind::RightParenthesis)]
        #[case("[", TokenKind::LeftBracket)]
        #[case("]", TokenKind::RightBracket)]
        #[case("{", TokenKind::LeftBrace)]
        #[case("}", TokenKind::RightBrace)]
        #[case(",", TokenKind::Comma)]
        #[case(":", TokenKind::Colon)]
        #[case("::", TokenKind::DoubleColon)]
        #[case(";", TokenKind::Semicolon)]
        #[case("?", TokenKind::Placeholder)]
        #[case("=", TokenKind::Punctuation)]
        #[case("$", TokenKind::Punctuation)]
        fn test_reads_each_punctuation_mark_as_its_own_kind(
            #[case] sql: &str,
            #[case] kind: TokenKind,
        ) {
            let actual = texts(sql, LexingRules::default());

            assert_that!(actual, elements_are![eq(&(kind, sql))]);
        }

        #[test]
        fn test_reads_a_cast_operator_as_one_token() {
            let actual = texts(
                "x::INT",
                LexingRules {
                    nested_block_comments: true,
                    escape_strings: true,
                    dollar_quoted_strings: true,
                },
            );

            assert_that!(
                actual,
                elements_are![
                    eq(&(TokenKind::Word, "x")),
                    eq(&(TokenKind::DoubleColon, "::")),
                    eq(&(TokenKind::Word, "INT")),
                ]
            );
        }

        #[rstest]
        #[case("$1", LexingRules { nested_block_comments: true, escape_strings: true, dollar_quoted_strings: true })]
        #[case("$1$ x $1$", LexingRules { nested_block_comments: true, escape_strings: true, dollar_quoted_strings: true })]
        #[case("$$ x $$", LexingRules::default())]
        #[case("$a", LexingRules::default())]
        fn test_reads_a_dollar_sign_as_punctuation_otherwise(
            #[case] sql: &str,
            #[case] rules: LexingRules,
        ) {
            let actual = texts(sql, rules);

            assert_that!(actual.first(), some(eq(&(TokenKind::Punctuation, "$"))));
        }

        #[rstest]
        #[case("'abc", TokenKind::String)]
        #[case("'ab''", TokenKind::String)]
        #[case("\"abc", TokenKind::QuotedIdentifier)]
        #[case("`abc", TokenKind::QuotedIdentifier)]
        #[case("/* abc", TokenKind::BlockComment)]
        #[case("/* a /* b */", TokenKind::BlockComment)]
        fn test_marks_an_open_token_as_unterminated(#[case] sql: &str, #[case] kind: TokenKind) {
            let actual: Vec<Token> = tokens(
                sql,
                LexingRules {
                    nested_block_comments: true,
                    escape_strings: true,
                    dollar_quoted_strings: true,
                },
            )
            .collect();

            assert_that!(
                actual,
                elements_are![all![
                    field!(&Token.kind, eq(kind)),
                    field!(&Token.terminated, eq(false)),
                    field!(&Token.end, eq(sql.len())),
                ]]
            );
        }

        #[rstest]
        #[case("E'a\\", LexingRules { nested_block_comments: true, escape_strings: true, dollar_quoted_strings: true })]
        #[case("$$ a $", LexingRules { nested_block_comments: true, escape_strings: true, dollar_quoted_strings: true })]
        fn test_marks_an_open_duckdb_string_as_unterminated(
            #[case] sql: &str,
            #[case] rules: LexingRules,
        ) {
            let actual: Vec<Token> = tokens(sql, rules).collect();

            assert_that!(
                actual,
                elements_are![all![
                    field!(&Token.kind, eq(TokenKind::String)),
                    field!(&Token.terminated, eq(false)),
                ]]
            );
        }
    }
}
