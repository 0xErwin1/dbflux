//! Fail-closed lexical classification of InfluxQL and Flux text.
//!
//! Both dialects are lexed with the same scanner. A `/` is a regular
//! expression in some positions and a division in others, and the lexer does
//! not parse, so every text is lexed both ways, and with each place a line
//! comment may end, and rated by the strictest reading. A reading that cannot
//! lex it (an unterminated string or comment, or a regex holding a quote) is
//! never a read.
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
/// its first token starts an InfluxQL statement, or it cannot be read at all.
pub fn may_be_influxql(query: &str) -> bool {
    // InfluxQL has no `//` comment, so the words of one start no statement.
    let mut code = query.trim_start();
    while let Some(comment) = code.strip_prefix("//") {
        code = comment
            .split_once('\n')
            .map_or("", |(_, rest)| rest.trim_start());
    }

    comment_readings(INFLUXQL_RULES).into_iter().any(|rules| {
        tokenize(code, rules).is_none_or(|tokens| {
            tokens
                .iter()
                .find(|token| !token.is_symbol(';'))
                .and_then(Token::word)
                .is_some_and(|word| INFLUXQL_STATEMENTS.contains(&word))
        })
    })
}

/// The query modes of the two InfluxDB dialects.
pub const INFLUXQL_MODE: &str = "influxql";
pub const FLUX_MODE: &str = "flux";

/// Rates a query as the dialect of the query mode it runs in. `None` for a
/// mode that is neither dialect's.
pub fn classify_influx_query_in_mode(query: &str, mode: &str) -> Option<ExecutionClassification> {
    match mode {
        INFLUXQL_MODE => Some(classify_influxql(query)),
        FLUX_MODE => Some(classify_flux(query)),
        _ => None,
    }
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
    /// The server may end a line comment only at a line feed, not at every
    /// character this lexer otherwise ends it at.
    comments_end_at_line_feed: bool,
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
    comments_end_at_line_feed: false,
};

const FLUX_RULES: LexRules = LexRules {
    dash_comments: false,
    slash_comments: true,
    block_comments: false,
    slash: Slash::Division,
    comments_end_at_line_feed: false,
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

/// Rates `text` under every reading of where a comment ends and of what a `/`
/// is, and keeps the strictest rating. `rate` receives the tokens of one
/// reading. A reading that cannot be lexed counts as `unreadable`: a regex
/// literal holding a quote lexes only one way, and the reading that survives
/// must not be trusted to have seen everything.
fn rate_all_readings(
    text: &str,
    rules: LexRules,
    unreadable: ExecutionClassification,
    rate: impl Fn(&[Token]) -> ExecutionClassification,
) -> ExecutionClassification {
    comment_readings(rules)
        .into_iter()
        .flat_map(|reading| [reading, with_contextual_slash(reading)])
        .map(|reading| tokenize(text, reading).map_or(unreadable, |tokens| rate(&tokens)))
        .fold(
            ExecutionClassification::Metadata,
            ExecutionClassification::max,
        )
}

fn comment_readings(rules: LexRules) -> [LexRules; 2] {
    [
        rules,
        LexRules {
            comments_end_at_line_feed: true,
            ..rules
        },
    ]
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
            index = skip_line_comment(&characters, index + 2, rules);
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

fn skip_line_comment(characters: &[char], mut index: usize, rules: LexRules) -> usize {
    let ends = |character: char| {
        character == '\n'
            || (!rules.comments_end_at_line_feed
                && matches!(character, '\r' | '\u{85}' | '\u{2028}' | '\u{2029}'))
    };

    while characters
        .get(index)
        .is_some_and(|&character| !ends(character))
    {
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
