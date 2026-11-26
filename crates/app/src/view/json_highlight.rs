//! Line-by-line JSON highlighting for the detail view, coloured from the
//! current theme's palette so it reads in both light and dark mode.
//! Pretty-printed JSON keeps every string on one line, so no state is
//! carried between lines.

use std::ops::Range;

use iced::advanced::text::highlighter::{Format, Highlighter};
use iced::{Color, Font, Theme};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Token {
    Key,
    Str,
    Number,
    Literal,
}

pub struct JsonHighlighter {
    current_line: usize,
}

impl Highlighter for JsonHighlighter {
    type Settings = ();
    type Highlight = Token;
    type Iterator<'a> = std::vec::IntoIter<(Range<usize>, Token)>;

    fn new(_settings: &()) -> Self {
        JsonHighlighter { current_line: 0 }
    }

    fn update(&mut self, _settings: &()) {
        self.current_line = 0;
    }

    fn change_line(&mut self, line: usize) {
        self.current_line = self.current_line.min(line);
    }

    fn highlight_line(&mut self, line: &str) -> Self::Iterator<'_> {
        self.current_line += 1;
        tokens(line).into_iter()
    }

    fn current_line(&self) -> usize {
        self.current_line
    }
}

/// The colour of a token in `theme`; the text view and the field tree share it.
pub fn color(token: Token, theme: &Theme) -> Color {
    let p = theme.extended_palette();
    match token {
        Token::Key => p.primary.strong.color,
        Token::Str => p.success.strong.color,
        Token::Number => p.danger.base.color,
        Token::Literal => p.warning.strong.color,
    }
}

/// The format of a token in `theme`, for the editor's highlighter.
pub fn format(token: &Token, theme: &Theme) -> Format<Font> {
    Format {
        color: Some(color(*token, theme)),
        font: None,
    }
}

/// The token of a scalar as JSON writes it: a string, a number or a literal.
pub fn scalar_token(written: &str) -> Token {
    match written.as_bytes().first() {
        Some(b'"') => Token::Str,
        Some(b'-' | b'0'..=b'9') => Token::Number,
        _ => Token::Literal,
    }
}

/// Byte ranges of the coloured tokens of one line; punctuation stays plain.
pub fn tokens(line: &str) -> Vec<(Range<usize>, Token)> {
    let bytes = line.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let start = i;
        match bytes[i] {
            b'"' => {
                i += 1;
                while i < bytes.len() && bytes[i] != b'"' {
                    i += if bytes[i] == b'\\' { 2 } else { 1 };
                }
                i = (i + 1).min(bytes.len());
                let rest = line.get(i..).unwrap_or("").trim_start();
                let token = if rest.starts_with(':') {
                    Token::Key
                } else {
                    Token::Str
                };
                out.push((start..i, token));
            }
            b'-' | b'0'..=b'9' => {
                while i < bytes.len()
                    && matches!(bytes[i], b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-')
                {
                    i += 1;
                }
                out.push((start..i, Token::Number));
            }
            b'a'..=b'z' => {
                while i < bytes.len() && bytes[i].is_ascii_lowercase() {
                    i += 1;
                }
                // The JSON grammar keyword (serde always writes it), not a display text.
                if matches!(&line[start..i], "true" | "false" | "null") {
                    out.push((start..i, Token::Literal));
                }
            }
            _ => i += 1,
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kinds(line: &str) -> Vec<(&str, Token)> {
        tokens(line)
            .into_iter()
            .map(|(r, t)| (&line[r], t))
            .collect()
    }

    #[test]
    fn keys_strings_numbers_and_literals() {
        assert_eq!(
            kinds(r#"  "id": 17,"#),
            vec![(r#""id""#, Token::Key), ("17", Token::Number)]
        );
        assert_eq!(
            kinds(r#"  "a \"q\"" : "x\\", -1.5e3, true, null"#),
            vec![
                (r#""a \"q\"""#, Token::Key),
                (r#""x\\""#, Token::Str),
                ("-1.5e3", Token::Number),
                ("true", Token::Literal),
                ("null", Token::Literal),
            ]
        );
        assert_eq!(kinds("  ],"), vec![]);
    }

    #[test]
    fn scalars_take_the_token_of_their_kind() {
        assert_eq!(scalar_token(r#""x""#), Token::Str);
        assert_eq!(scalar_token("-1.5"), Token::Number);
        assert_eq!(scalar_token("400"), Token::Number);
        assert_eq!(scalar_token("true"), Token::Literal);
        assert_eq!(scalar_token(""), Token::Literal);
    }

    #[test]
    fn json_null_keyword_is_a_literal_token() {
        assert_eq!(kinds("null"), vec![("null", Token::Literal)]);
    }

    #[test]
    fn cut_lines_do_not_panic() {
        assert_eq!(
            kinds(r#"  "unterminated"#),
            vec![(r#""unterminated"#, Token::Str)]
        );
        assert_eq!(kinds(r#"""#), vec![(r#"""#, Token::Str)]);
        assert_eq!(kinds(r#""\"#), vec![(r#""\"#, Token::Str)]);
        assert_eq!(kinds(r#""ключ": "значение""#).len(), 2);
    }
}
