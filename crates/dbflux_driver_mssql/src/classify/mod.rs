//! Fail-closed lexical classification of a T-SQL batch.
//!
//! T-SQL needs no `;` between statements, and an unknown first word is a
//! procedure call that fails and lets the rest of the batch run. The shared SQL
//! classifier cannot tell a second statement from an alias, so SQL Server gets
//! its own rule: a batch is a read only when it is one `SELECT`/`WITH`
//! statement and no word that starts another statement, or that writes, appears
//! anywhere outside comments, strings and quoted names.
//!
//! This is a lexer, not a parser. It cannot see what a called procedure does,
//! and a column spelled like a statement keyword is refused on purpose. The
//! database role remains the boundary.

use dbflux_core::ExecutionClassification;

#[cfg(test)]
mod tests;

#[derive(Debug, PartialEq, Eq)]
enum Token {
    /// An unquoted word, uppercased: keywords, names and `@variables`.
    Word(String),
    Number,
    /// A string literal or a quoted name; its content is never code.
    Quoted,
    Symbol(char),
}

/// Characters that end a `--` comment. T-SQL ends it at CR or LF; the other
/// line breaks are included so a comment never extends past where the server
/// might end it.
fn ends_line_comment(character: char) -> bool {
    matches!(
        character,
        '\n' | '\r' | '\u{b}' | '\u{c}' | '\u{85}' | '\u{2028}' | '\u{2029}'
    )
}

/// Characters the lexer cannot place with confidence, such as control and
/// zero-width format characters. A batch holding one is refused.
fn is_unplaceable(character: char) -> bool {
    (character.is_control() && !character.is_whitespace())
        || matches!(
            character,
            '\u{200b}'..='\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2060}'..='\u{2064}' | '\u{feff}'
        )
}

fn is_word_start(character: char) -> bool {
    character.is_alphabetic() || matches!(character, '_' | '@' | '#' | '$')
}

fn is_word_part(character: char) -> bool {
    character.is_alphanumeric() || matches!(character, '_' | '@' | '#' | '$')
}

/// Splits `sql` into tokens, or returns `None` when it holds an unterminated
/// comment, string or quoted name, or a character the lexer cannot place.
fn tokenize(sql: &str) -> Option<Vec<Token>> {
    let characters: Vec<char> = sql.chars().collect();
    let mut tokens = Vec::new();
    let mut index = 0;

    while let Some(&character) = characters.get(index) {
        let next = characters.get(index + 1).copied();

        if is_unplaceable(character) {
            return None;
        }

        if character.is_whitespace() {
            index += 1;
        } else if character == '-' && next == Some('-') {
            index += 2;

            while characters
                .get(index)
                .is_some_and(|&comment| !ends_line_comment(comment))
            {
                index += 1;
            }
        } else if character == '/' && next == Some('*') {
            index = skip_block_comment(&characters, index + 2)?;
        } else if matches!(character, '\'' | '"' | '[') {
            let close = if character == '[' { ']' } else { character };

            index = skip_quoted(&characters, index + 1, close)?;
            tokens.push(Token::Quoted);
        } else if character.is_ascii_digit() {
            let start = index;

            index = skip_number(&characters, index);
            tokens.push(Token::Number);

            if is_hex_literal(&characters, start) {
                push_hex_run_suffixes(&characters, start + 2, &mut tokens)?;
            }
        } else if is_word_start(character) {
            let start = index;

            while characters.get(index).copied().is_some_and(is_word_part) {
                index += 1;
            }

            let word: String = characters.get(start..index)?.iter().collect();
            tokens.push(Token::Word(word.to_uppercase()));
        } else {
            tokens.push(Token::Symbol(character));
            index += 1;
        }
    }

    Some(tokens)
}

/// Index after the `*/` that closes a block comment whose body starts at
/// `index`; block comments nest in T-SQL.
fn skip_block_comment(characters: &[char], mut index: usize) -> Option<usize> {
    let mut depth = 1_usize;

    while depth > 0 {
        let current = *characters.get(index)?;
        let next = characters.get(index + 1).copied();

        if current == '/' && next == Some('*') {
            depth += 1;
            index += 2;
        } else if current == '*' && next == Some('/') {
            depth -= 1;
            index += 2;
        } else {
            index += 1;
        }
    }

    Some(index)
}

/// Index after the `close` that ends a quoted region whose body starts at
/// `index`. A doubled `close` is an escaped one (`''`, `""`, `]]`).
fn skip_quoted(characters: &[char], mut index: usize, close: char) -> Option<usize> {
    loop {
        let current = *characters.get(index)?;

        if current != close {
            index += 1;
        } else if characters.get(index + 1) == Some(&close) {
            index += 2;
        } else {
            return Some(index + 1);
        }
    }
}

const LONGEST_KEYWORD: usize = 64;

fn is_hex_literal(characters: &[char], index: usize) -> bool {
    characters.get(index) == Some(&'0') && matches!(characters.get(index + 1), Some('x' | 'X'))
}

/// A hex literal takes every hex digit, so `0x1FDELETE` is `0x1FDE` and
/// `LETE`. Where the server stops a hex literal is not certain, so every
/// suffix of the glued run is also read as a word. A suffix longer than
/// [`LONGEST_KEYWORD`] cannot be a keyword, so only the tail is read, which
/// keeps a long run linear.
fn push_hex_run_suffixes(
    characters: &[char],
    digits_start: usize,
    tokens: &mut Vec<Token>,
) -> Option<()> {
    let mut run_end = digits_start;

    while characters.get(run_end).copied().is_some_and(is_word_part) {
        run_end += 1;
    }

    for start in digits_start.max(run_end.saturating_sub(LONGEST_KEYWORD))..run_end {
        let suffix: String = characters.get(start..run_end)?.iter().collect();

        tokens.push(Token::Word(suffix.to_uppercase()));
    }

    Some(())
}

/// Index after the numeric literal starting at `index`. Letters glued to the
/// literal are not part of it: `1DELETE` is `1` and `DELETE`.
fn skip_number(characters: &[char], mut index: usize) -> usize {
    let digits_end = |mut index: usize, accepts: fn(char) -> bool| {
        while characters.get(index).copied().is_some_and(accepts) {
            index += 1;
        }

        index
    };

    if is_hex_literal(characters, index) {
        return digits_end(index + 2, |character| character.is_ascii_hexdigit());
    }

    index = digits_end(index, |character| character.is_ascii_digit());

    if characters.get(index) == Some(&'.') {
        index = digits_end(index + 1, |character| character.is_ascii_digit());
    }

    if matches!(characters.get(index), Some('e' | 'E')) {
        let mut exponent = index + 1;

        if matches!(characters.get(exponent), Some('+' | '-')) {
            exponent += 1;
        }

        if characters
            .get(exponent)
            .is_some_and(|character| character.is_ascii_digit())
        {
            index = digits_end(exponent, |character| character.is_ascii_digit());
        }
    }

    index
}

/// Words that start a statement other than a query, or that change state.
const STATEMENT_KEYWORDS: &[&str] = &[
    "ALTER",
    "BACKUP",
    "BEGIN",
    "BREAK",
    "CHECKPOINT",
    "CLOSE",
    "COMMIT",
    "CONTINUE",
    "CREATE",
    "DBCC",
    "DEALLOCATE",
    "DECLARE",
    "DENY",
    "DISABLE",
    "DROP",
    "ENABLE",
    "EXEC",
    "EXECUTE",
    "GET",
    "GOTO",
    "GRANT",
    "IF",
    "KILL",
    "MOVE",
    "OPEN",
    "PRINT",
    "RAISERROR",
    "READTEXT",
    "RECEIVE",
    "RECONFIGURE",
    "RESTORE",
    "RETURN",
    "REVERT",
    "REVOKE",
    "ROLLBACK",
    "SAVE",
    "SEND",
    "SET",
    "SETUSER",
    "SHUTDOWN",
    "THROW",
    "TRUNCATE",
    "USE",
    "WAITFOR",
    "WHILE",
];

/// Words that write data, in a statement of their own or inside a query
/// (`SELECT ... INTO`, a data-modifying statement after a `WITH` clause).
const WRITE_KEYWORDS: &[&str] = &[
    "BULK",
    "DELETE",
    "INSERT",
    "INTO",
    "MERGE",
    "UPDATE",
    "UPDATETEXT",
    "WRITETEXT",
];

/// Functions that reach other servers or files.
const ADMIN_FUNCTIONS: &[&str] = &["OPENDATASOURCE", "OPENQUERY", "OPENROWSET"];

fn classify_word(word: &str, next: Option<&Token>) -> ExecutionClassification {
    match word {
        "DROP" | "TRUNCATE" | "ALTER" => ExecutionClassification::Destructive,
        "NEXT" if matches!(next, Some(Token::Word(value)) if value == "VALUE") => {
            ExecutionClassification::Write
        }
        word if WRITE_KEYWORDS.contains(&word) => ExecutionClassification::Write,
        word if STATEMENT_KEYWORDS.contains(&word) || ADMIN_FUNCTIONS.contains(&word) => {
            ExecutionClassification::Admin
        }
        _ => ExecutionClassification::Read,
    }
}

fn classify_statement(tokens: &[Token]) -> ExecutionClassification {
    let head = tokens
        .iter()
        .find(|token| !matches!(token, Token::Symbol('(')));

    let head_class = match head {
        Some(Token::Word(word)) if matches!(word.as_str(), "SELECT" | "WITH") => {
            ExecutionClassification::Read
        }
        // Any other first word is a procedure call (`EXPLAIN x` fails with
        // error 2812 and the batch goes on), a statement or a name.
        _ => ExecutionClassification::Admin,
    };

    tokens
        .iter()
        .enumerate()
        .filter_map(|(index, token)| match token {
            Token::Word(word) => Some(classify_word(word, tokens.get(index + 1))),
            _ => None,
        })
        .fold(head_class, ExecutionClassification::max)
}

/// Classifies a T-SQL batch. A batch is `Read` only when it is a single
/// `SELECT` or `WITH` statement with no statement keyword, write keyword or
/// side-effect function anywhere outside comments, strings and quoted names.
/// Anything the lexer cannot read is `Admin`.
pub(crate) fn classify_tsql_execution(sql: &str) -> ExecutionClassification {
    let Some(tokens) = tokenize(sql) else {
        return ExecutionClassification::Admin;
    };

    let statements: Vec<&[Token]> = tokens
        .split(|token| *token == Token::Symbol(';'))
        .filter(|statement| !statement.is_empty())
        .collect();

    let classification = statements
        .iter()
        .map(|statement| classify_statement(statement))
        .fold(
            ExecutionClassification::Metadata,
            ExecutionClassification::max,
        );

    if statements.len() > 1 {
        classification.max(ExecutionClassification::Write)
    } else {
        classification
    }
}
