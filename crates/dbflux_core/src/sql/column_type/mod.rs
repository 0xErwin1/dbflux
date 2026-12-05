//! Grammar gate for column type names that drivers interpolate into DDL.
//!
//! `validate_ddl_fragment` only blocks statement terminators and comments,
//! which still lets `int, DROP COLUMN x` ride into an `ALTER TABLE`. A column
//! type has a far narrower shape, so it is parsed instead of pattern-filtered.

use super::code_generation::{DdlRejection, validate_ddl_fragment};

/// Words that start a new clause or action. A type never contains them, and
/// accepting one would let a type name carry extra DDL.
const CLAUSE_KEYWORDS: &[&str] = &[
    "ADD",
    "AFTER",
    "ALTER",
    "AS",
    "CHECK",
    "COLLATE",
    "COMMENT",
    "CONSTRAINT",
    "CREATE",
    "DEFAULT",
    "DELETE",
    "DROP",
    "EXEC",
    "EXECUTE",
    "FIRST",
    "FOREIGN",
    "FROM",
    "GENERATED",
    "GRANT",
    "INDEX",
    "INSERT",
    "INTO",
    "KEY",
    "NOT",
    "NULL",
    "ON",
    "PRIMARY",
    "REFERENCES",
    "RENAME",
    "REVOKE",
    "SELECT",
    "SET",
    "TO",
    "TRUNCATE",
    "UNION",
    "UNIQUE",
    "UPDATE",
    "USING",
    "VALUES",
    "WHERE",
];

/// Validate a column type such as `numeric(10,2)`, `enum('a','b')`,
/// `timestamp with time zone`, `"Schema"."Type"` or `int[]`.
///
/// Accepted: one or more type words (letters, digits, `_`, optionally
/// schema-qualified or a double-quoted identifier), each optionally followed
/// by one flat parenthesised list of integers, identifiers or simple
/// single-quoted literals, then optional `[]` / `[n]` array suffixes.
/// Rejected: top-level commas, terminators, comments, unbalanced or nested
/// parentheses and any clause-starting keyword.
pub fn validate_column_type(value: &str, field: &str) -> Result<(), DdlRejection> {
    validate_ddl_fragment(value, field)?;

    ColumnTypeParser::new(value)
        .parse()
        .map_err(|problem| DdlRejection {
            reason: format!("{field} {value:?} is not a valid column type: {problem}"),
            followup: None,
        })
}

struct ColumnTypeParser<'a> {
    chars: std::iter::Peekable<std::str::Chars<'a>>,
}

impl<'a> ColumnTypeParser<'a> {
    fn new(value: &'a str) -> Self {
        Self {
            chars: value.chars().peekable(),
        }
    }

    fn parse(mut self) -> Result<(), String> {
        let mut words = 0usize;

        loop {
            self.skip_whitespace();

            match self.chars.peek() {
                None => break,
                Some('[') => break,
                Some(_) => {}
            }

            self.parse_word()?;
            words += 1;

            self.skip_whitespace();
            if self.chars.peek() == Some(&'(') {
                self.parse_arguments()?;
            }
        }

        if words == 0 {
            return Err("a type name is required".to_string());
        }

        self.parse_array_suffixes()?;

        match self.chars.next() {
            None => Ok(()),
            Some(unexpected) => Err(format!("unexpected {unexpected:?}")),
        }
    }

    fn skip_whitespace(&mut self) {
        while self.chars.next_if(|c| c.is_whitespace()).is_some() {}
    }

    /// One word, or a dotted chain of them (`schema.type`).
    fn parse_word(&mut self) -> Result<(), String> {
        loop {
            if self.chars.peek() == Some(&'"') {
                self.parse_quoted_identifier()?;
            } else {
                let word = self.take_while(|c| c.is_ascii_alphanumeric() || c == '_');

                if word.is_empty() {
                    return Err(match self.chars.peek() {
                        Some(c) => format!("unexpected {c:?}"),
                        None => "a type name is required".to_string(),
                    });
                }

                let upper = word.to_ascii_uppercase();
                if CLAUSE_KEYWORDS.contains(&upper.as_str()) {
                    return Err(format!("keyword {upper} is not allowed in a column type"));
                }
            }
            if self.chars.next_if_eq(&'.').is_none() {
                return Ok(());
            }
        }
    }

    fn parse_quoted_identifier(&mut self) -> Result<(), String> {
        self.chars.next();
        let name = self.take_while(|c| c != '"');

        if self.chars.next_if_eq(&'"').is_none() {
            return Err("unterminated quoted identifier".to_string());
        }
        if name.is_empty() {
            return Err("empty quoted identifier".to_string());
        }
        if self.chars.peek() == Some(&'"') {
            return Err("embedded quotes in a quoted identifier are not allowed".to_string());
        }

        Ok(())
    }

    fn parse_arguments(&mut self) -> Result<(), String> {
        self.chars.next();

        loop {
            self.skip_whitespace();
            self.parse_argument()?;
            self.skip_whitespace();

            match self.chars.next() {
                Some(',') => continue,
                Some(')') => return Ok(()),
                Some('(') => return Err("nested parentheses are not allowed".to_string()),
                Some(other) => return Err(format!("unexpected {other:?} in argument list")),
                None => return Err("unbalanced parentheses".to_string()),
            }
        }
    }

    fn parse_argument(&mut self) -> Result<(), String> {
        match self.chars.peek().copied() {
            Some('\'') => {
                self.chars.next();
                let literal = self.take_while(|c| c != '\'');

                if self.chars.next_if_eq(&'\'').is_none() {
                    return Err("unterminated string literal".to_string());
                }
                if !literal.chars().all(is_simple_literal_char) {
                    return Err("string literals may only hold simple characters".to_string());
                }
                if self.chars.peek() == Some(&'\'') {
                    return Err("embedded quotes in a string literal are not allowed".to_string());
                }
                Ok(())
            }
            Some(c) if c.is_ascii_digit() || c == '-' => {
                self.chars.next();
                let digits = self.take_while(|c| c.is_ascii_digit());

                if c == '-' && digits.is_empty() {
                    return Err("a sign must be followed by digits".to_string());
                }
                Ok(())
            }
            Some(c) if c.is_ascii_alphabetic() || c == '_' => {
                let word = self.take_while(|c| c.is_ascii_alphanumeric() || c == '_');
                let upper = word.to_ascii_uppercase();

                if CLAUSE_KEYWORDS.contains(&upper.as_str()) {
                    return Err(format!("keyword {upper} is not allowed in a column type"));
                }
                Ok(())
            }
            Some(other) => Err(format!("unexpected {other:?} in argument list")),
            None => Err("unbalanced parentheses".to_string()),
        }
    }

    fn parse_array_suffixes(&mut self) -> Result<(), String> {
        self.skip_whitespace();

        while self.chars.next_if_eq(&'[').is_some() {
            self.take_while(|c| c.is_ascii_digit());

            if self.chars.next_if_eq(&']').is_none() {
                return Err("malformed array suffix".to_string());
            }
            self.skip_whitespace();
        }

        Ok(())
    }

    fn take_while(&mut self, predicate: impl Fn(char) -> bool) -> String {
        let mut taken = String::new();

        while let Some(c) = self.chars.next_if(|c| predicate(*c)) {
            taken.push(c);
        }

        taken
    }
}

fn is_simple_literal_char(c: char) -> bool {
    c.is_alphanumeric() || matches!(c, ' ' | '_' | '-' | '.' | ':' | '/' | '+')
}

#[cfg(test)]
mod tests;
