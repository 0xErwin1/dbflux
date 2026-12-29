//! Fail-closed lexical classification of InfluxQL and Flux text.
//!
//! Both dialects are lexed with the same scanner. A `/` is a regular
//! expression in some positions and a division in others, and the lexer does
//! not parse, so every text is lexed both ways and rated by the stricter
//! reading. Text that either reading cannot lex (an unterminated string or comment, or
//! a regex holding a quote) is refused.
//!
//! This is a lexer, not a parser, and the database role remains the boundary.

use dbflux_policy::ExecutionClassification;

mod flux;
mod influxql;

#[cfg(test)]
mod tests;

use flux::classify_flux;
use influxql::classify_influxql;

/// The words an InfluxQL statement can start with.
const INFLUXQL_STATEMENTS: &[&str] = &[
    "alter", "create", "delete", "drop", "explain", "grant", "insert", "kill", "revoke", "select",
    "set", "show",
];

/// Whether `query` is shaped like Flux: a pipeline, or a script that opens with
/// its source or an import.
pub fn is_flux_query(query: &str) -> bool {
    let trimmed = query.trim_start();
    trimmed.starts_with("import ") || trimmed.starts_with("from(") || trimmed.contains("|>")
}

/// Whether `query` could be run as InfluxQL even though it is shaped like Flux:
/// its first word starts an InfluxQL statement, or it cannot be read at all.
pub fn may_be_influxql(query: &str) -> bool {
    tokenize(query, INFLUXQL_RULES).is_none_or(|tokens| {
        tokens
            .iter()
            .find_map(Token::word)
            .is_some_and(|word| INFLUXQL_STATEMENTS.contains(&word))
    })
}

/// Rates a query of either InfluxDB dialect from its text alone. Text that
/// could be either is rated by the stricter reading, so a `|>` inside an
/// InfluxQL string cannot turn a write into a read.
pub fn classify_influx_query(query: &str) -> ExecutionClassification {
    if !is_flux_query(query) {
        return classify_influxql(query);
    }

    let flux = classify_flux(query);
    if may_be_influxql(query) {
        flux.max(classify_influxql(query))
    } else {
        flux
    }
}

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
    slash: Slash,
}

/// How a `/` outside a comment is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Slash {
    Division,
    /// A regex literal where an operand is expected, a division after one.
    Contextual,
}

const INFLUXQL_RULES: LexRules = LexRules {
    dash_comments: true,
    slash_comments: false,
    block_comments: true,
    slash: Slash::Division,
};

const FLUX_RULES: LexRules = LexRules {
    dash_comments: false,
    slash_comments: true,
    block_comments: false,
    slash: Slash::Division,
};

fn with_contextual_slash(rules: LexRules) -> LexRules {
    LexRules {
        slash: Slash::Contextual,
        ..rules
    }
}

/// Words after which an operand starts, so a `/` there opens a regex.
const OPERAND_KEYWORDS: &[&str] = &[
    "and", "as", "by", "from", "in", "into", "not", "on", "or", "return", "select", "where",
];

/// Whether a `/` after `previous` is a division. A name, number, literal or
/// closing bracket ends an operand; anything else expects one.
fn ends_operand(previous: Option<&Token>) -> bool {
    match previous {
        Some(Token::Word(word)) => !OPERAND_KEYWORDS.contains(&word.as_str()),
        Some(Token::Number | Token::Text(_) | Token::Regex) => true,
        Some(Token::Symbol(symbol)) => matches!(symbol, ')' | ']'),
        None => false,
    }
}

/// Rates `text` with `/` read as a division everywhere and with `/` read from
/// its position, and keeps the stricter rating. `rate` receives the tokens of
/// one reading. Text that either reading cannot lex is `unreadable`: a regex
/// literal holding a quote lexes only one way, and the reading that survives
/// must not be trusted to have seen everything.
fn rate_both_readings(
    text: &str,
    rules: LexRules,
    unreadable: ExecutionClassification,
    rate: impl Fn(&[Token]) -> ExecutionClassification,
) -> ExecutionClassification {
    let readings = [rules, with_contextual_slash(rules)]
        .into_iter()
        .map(|reading| tokenize(text, reading))
        .collect::<Option<Vec<_>>>();

    readings
        .into_iter()
        .flatten()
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
        } else if character == '/'
            && rules.slash == Slash::Contextual
            && !ends_operand(tokens.last())
        {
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
