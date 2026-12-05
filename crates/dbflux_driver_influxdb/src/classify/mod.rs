//! Fail-closed lexical classification of InfluxQL and Flux text.
//!
//! Both dialects are lexed with the same scanner. A `/` is a regular
//! expression in some positions and a division in others, and the lexer does
//! not parse, so every text is lexed both ways and rated by the stricter
//! reading. Text that no reading can lex (an unterminated string or comment)
//! is refused.
//!
//! This is a lexer, not a parser, and the database role remains the boundary.

use dbflux_core::ExecutionClassification;

mod flux;
mod influxql;

#[cfg(test)]
mod tests;

pub(crate) use flux::classify_flux;
pub(crate) use influxql::classify_influxql;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Token {
    /// An unquoted word, lowercased.
    Word(String),
    Number,
    /// A string literal or a quoted identifier, with its raw content.
    Text(String),
    Regex,
    Symbol(char),
}

impl Token {
    fn word(&self) -> Option<&str> {
        match self {
            Self::Word(word) => Some(word),
            _ => None,
        }
    }

    fn is_symbol(&self, symbol: char) -> bool {
        *self == Self::Symbol(symbol)
    }
}

#[derive(Debug, Clone, Copy)]
struct LexRules {
    dash_comments: bool,
    slash_comments: bool,
    block_comments: bool,
    regex_literals: bool,
}

const INFLUXQL_RULES: LexRules = LexRules {
    dash_comments: true,
    slash_comments: false,
    block_comments: true,
    regex_literals: false,
};

const FLUX_RULES: LexRules = LexRules {
    dash_comments: false,
    slash_comments: true,
    block_comments: false,
    regex_literals: false,
};

fn with_regex_literals(rules: LexRules) -> LexRules {
    LexRules {
        regex_literals: true,
        ..rules
    }
}

/// Rates `text` under both readings of `/` and keeps the stricter one.
/// `rate` receives the tokens of one reading. Text that neither reading can
/// lex is `unreadable`.
fn rate_both_readings(
    text: &str,
    rules: LexRules,
    unreadable: ExecutionClassification,
    rate: impl Fn(&[Token]) -> ExecutionClassification,
) -> ExecutionClassification {
    [rules, with_regex_literals(rules)]
        .into_iter()
        .filter_map(|reading| tokenize(text, reading))
        .map(|tokens| rate(&tokens))
        .reduce(ExecutionClassification::max)
        .unwrap_or(unreadable)
}

fn tokenize(text: &str, rules: LexRules) -> Option<Vec<Token>> {
    let characters: Vec<char> = text.chars().collect();
    let mut tokens = Vec::new();
    let mut index = 0;

    while let Some(&character) = characters.get(index) {
        let next = characters.get(index + 1).copied();

        if character.is_whitespace() {
            index += 1;
        } else if (rules.dash_comments && character == '-' && next == Some('-'))
            || (rules.slash_comments && character == '/' && next == Some('/'))
        {
            index = skip_line_comment(&characters, index + 2);
        } else if rules.block_comments && character == '/' && next == Some('*') {
            index = skip_block_comment(&characters, index + 2)?;
        } else if matches!(character, '\'' | '"') {
            let (content, end) = read_delimited(&characters, index + 1, character)?;

            tokens.push(Token::Text(content));
            index = end;
        } else if character == '/' && rules.regex_literals {
            let (_, end) = read_delimited(&characters, index + 1, '/')?;

            tokens.push(Token::Regex);
            index = end;
        } else if character.is_ascii_digit() {
            while characters
                .get(index)
                .is_some_and(|digit| digit.is_ascii_digit())
            {
                index += 1;
            }

            tokens.push(Token::Number);
        } else if character.is_alphabetic() || character == '_' {
            let start = index;

            while characters
                .get(index)
                .is_some_and(|part| part.is_alphanumeric() || *part == '_')
            {
                index += 1;
            }

            let word: String = characters.get(start..index)?.iter().collect();
            tokens.push(Token::Word(word.to_lowercase()));
        } else {
            tokens.push(Token::Symbol(character));
            index += 1;
        }
    }

    Some(tokens)
}

fn skip_line_comment(characters: &[char], mut index: usize) -> usize {
    while characters.get(index).is_some_and(|character| {
        !matches!(character, '\n' | '\r' | '\u{85}' | '\u{2028}' | '\u{2029}')
    }) {
        index += 1;
    }

    index
}

fn skip_block_comment(characters: &[char], mut index: usize) -> Option<usize> {
    loop {
        let current = *characters.get(index)?;

        if current == '*' && characters.get(index + 1) == Some(&'/') {
            return Some(index + 2);
        }

        index += 1;
    }
}

/// The content and the index after the `close` of a region whose body starts
/// at `index`. A backslash escapes the next character.
fn read_delimited(characters: &[char], mut index: usize, close: char) -> Option<(String, usize)> {
    let mut content = String::new();

    loop {
        let current = *characters.get(index)?;

        if current == close {
            return Some((content, index + 1));
        }

        content.push(current);

        if current == '\\' {
            content.push(*characters.get(index + 1)?);
            index += 1;
        }

        index += 1;
    }
}

/// Splits a token stream at `;` symbols, dropping empty statements.
fn split_statements(tokens: &[Token]) -> Vec<&[Token]> {
    tokens
        .split(|token| token.is_symbol(';'))
        .filter(|statement| !statement.is_empty())
        .collect()
}
