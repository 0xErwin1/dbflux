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
    "PARTITION",
    "PARTITIONING",
    "PARTITIONS",
    "PRIMARY",
    "REMOVE",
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

/// Deepest parenthesis nesting accepted in a type, e.g. `Array(Nullable(String))`.
const MAX_ARGUMENT_DEPTH: usize = 4;

/// Interval fields; `TO` is only valid right after one (`day to second`).
const INTERVAL_FIELDS: &[&str] = &["YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND"];

/// Validate a column type such as `numeric(10,2)`, `enum('a','b')`,
/// `timestamp with time zone`, `"Schema"."Type"` or `int[]`.
///
/// Accepted: one or more type words (letters, digits, `_`, optionally
/// schema-qualified or a double-quoted identifier), each optionally followed
/// by a parenthesised argument list, then optional `[]` / `[n]` array
/// suffixes. Argument lists nest up to `MAX_ARGUMENT_DEPTH` levels and hold
/// comma-separated items made of identifiers, integers, simple single-quoted
/// literals, `=` and nested lists (`Map(String, UInt64)`, `Enum8('a' = 1)`,
/// `STRUCT(a INT, b VARCHAR)`). At the top level `TO` is accepted after an
/// interval field, and `CHARACTER SET <name>`, `CHARSET <name>` and
/// `COLLATE <name>` are accepted as modifiers.
/// Rejected: top-level commas, terminators, comments, unbalanced
/// parentheses and any clause-starting keyword, at any depth.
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
        let mut previous = String::new();
        let mut name_required = false;

        loop {
            self.skip_whitespace();

            match self.chars.peek() {
                None => break,
                Some('[') => break,
                Some(_) => {}
            }

            let word = self.parse_word(Some(&previous), words == 0)?;
            words += 1;
            name_required = matches!(word.as_str(), "COLLATE" | "CHARSET" | "TO")
                || (word == "SET" && matches!(previous.as_str(), "CHARACTER" | "CHAR"));
            previous = word;

            self.skip_whitespace();
            if self.chars.peek() == Some(&'(') {
                self.parse_arguments(1)?;
            }
        }

        if name_required {
            return Err(
                "a name is required after TO, COLLATE, CHARSET and CHARACTER SET".to_string(),
            );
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

    /// One word, or a dotted chain of them (`schema.type`). Returns the last
    /// segment upper-cased (empty for a quoted identifier).
    ///
    /// `previous` is the preceding top-level word, which decides whether `TO`
    /// and `SET` are the dialect words they appear to be; `None` means inside
    /// an argument list, where neither is allowed. `type_position` is true
    /// for the first word of the type, the only place `SET(...)` (the MySQL
    /// set type) is a type rather than a clause.
    fn parse_word(
        &mut self,
        previous: Option<&str>,
        type_position: bool,
    ) -> Result<String, String> {
        let mut last = String::new();
        let mut segment = 0usize;

        loop {
            if self.chars.peek() == Some(&'"') {
                self.parse_quoted_identifier()?;
                last.clear();
            } else {
                let word = self.take_while(|c| c.is_ascii_alphanumeric() || c == '_');

                if word.is_empty() {
                    return Err(match self.chars.peek() {
                        Some(c) => format!("unexpected {c:?}"),
                        None => "a type name is required".to_string(),
                    });
                }

                let upper = word.to_ascii_uppercase();
                let contextual = match (upper.as_str(), previous) {
                    ("TO", Some(prev)) => INTERVAL_FIELDS.contains(&prev),
                    ("SET", Some(prev)) => {
                        matches!(prev, "CHARACTER" | "CHAR")
                            || (type_position && segment == 0 && self.argument_list_follows())
                    }
                    _ => false,
                };
                if !contextual && CLAUSE_KEYWORDS.contains(&upper.as_str()) {
                    return Err(format!("keyword {upper} is not allowed in a column type"));
                }
                last = upper;
            }
            if self.chars.next_if_eq(&'.').is_none() {
                return Ok(last);
            }
            segment += 1;
        }
    }

    /// Whether the next non-blank character opens an argument list.
    fn argument_list_follows(&self) -> bool {
        self.chars
            .clone()
            .find(|c| !c.is_whitespace())
            .is_some_and(|c| c == '(')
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

    /// A parenthesised list: comma-separated, non-empty items.
    fn parse_arguments(&mut self, depth: usize) -> Result<(), String> {
        if depth > MAX_ARGUMENT_DEPTH {
            return Err(format!(
                "parentheses nest deeper than {MAX_ARGUMENT_DEPTH} levels"
            ));
        }

        self.chars.next();

        loop {
            self.parse_item(depth)?;

            match self.chars.next() {
                Some(',') => continue,
                Some(')') => return Ok(()),
                Some(other) => return Err(format!("unexpected {other:?} in argument list")),
                None => return Err("unbalanced parentheses".to_string()),
            }
        }
    }

    /// One list item: identifiers, numbers, literals, `=` and nested lists,
    /// up to the next `,` or `)` (left unconsumed).
    fn parse_item(&mut self, depth: usize) -> Result<(), String> {
        let mut tokens = 0usize;

        loop {
            self.skip_whitespace();

            match self.chars.peek().copied() {
                Some(',') | Some(')') | None if tokens > 0 => return Ok(()),
                Some(',') | Some(')') => return Err("empty argument".to_string()),
                None => return Err("unbalanced parentheses".to_string()),
                Some('=') => {
                    self.chars.next();
                }
                Some('[') => self.parse_array_suffixes()?,
                Some('\'') => self.parse_literal()?,
                Some(c) if c.is_ascii_digit() || c == '-' => {
                    self.chars.next();
                    let digits = self.take_while(|c| c.is_ascii_digit());

                    if c == '-' && digits.is_empty() {
                        return Err("a sign must be followed by digits".to_string());
                    }
                }
                Some(c) if c.is_ascii_alphabetic() || c == '_' || c == '"' => {
                    self.parse_word(None, false)?;
                    self.skip_whitespace();
                    if self.chars.peek() == Some(&'(') {
                        self.parse_arguments(depth + 1)?;
                    }
                }
                Some(other) => return Err(format!("unexpected {other:?} in argument list")),
            }

            tokens += 1;
        }
    }

    fn parse_literal(&mut self) -> Result<(), String> {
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
    c.is_alphanumeric()
        || matches!(
            c,
            ' ' | '_'
                | '-'
                | '.'
                | ':'
                | '/'
                | '+'
                | ','
                | '('
                | ')'
                | '['
                | ']'
                | '{'
                | '}'
                | '!'
                | '@'
                | '#'
                | '%'
                | '&'
                | '*'
                | '='
                | '<'
                | '>'
                | '?'
                | '|'
                | '~'
                | '^'
                | '$'
        )
}

/// Validate the `condition` of a `CHECK (...)` constraint that a generator
/// wraps in its own parentheses.
///
/// The condition is free-form SQL, so it is not parsed; it only has to be
/// unable to leave the wrapper. Parentheses must balance and never close
/// below depth 0 (`x > 0), DROP COLUMN y, ADD CHECK (true`), and a comma
/// outside any parentheses is rejected. Single-quoted strings, double-quoted
/// and backtick identifiers are skipped while counting, and so are
/// `[bracketed]` identifiers when `bracket_identifiers` is set (SQL Server).
/// Backslashes are rejected everywhere because dialects disagree on whether
/// they escape a quote, and `$` outside quoted text is rejected because
/// PostgreSQL dollar quotes (`$$ ... $$`) open strings this scanner does not
/// track. Either would let the validator and the server read the same text
/// differently.
pub fn validate_check_condition(
    value: &str,
    field: &str,
    bracket_identifiers: bool,
) -> Result<(), DdlRejection> {
    validate_ddl_fragment(value, field)?;

    scan_check_condition(value, bracket_identifiers).map_err(|problem| DdlRejection {
        reason: format!("{field} {value:?} is not a valid check condition: {problem}"),
        followup: None,
    })
}

fn scan_check_condition(value: &str, bracket_identifiers: bool) -> Result<(), &'static str> {
    if value.trim().is_empty() {
        return Err("a condition is required");
    }

    if value.contains('\\') {
        return Err("backslashes are not allowed");
    }

    let mut depth = 0usize;
    let mut chars = value.chars();

    while let Some(c) = chars.next() {
        match c {
            '$' => return Err("dollar signs are not allowed outside quoted text"),
            '\'' | '"' | '`' if !chars.by_ref().any(|inner| inner == c) => {
                return Err("unterminated quoted text");
            }
            '[' if bracket_identifiers => skip_bracket_identifier(&mut chars)?,
            '(' => depth += 1,
            ')' => {
                depth = depth
                    .checked_sub(1)
                    .ok_or("a closing parenthesis has no matching opening one")?;
            }
            ',' if depth == 0 => return Err("a comma outside parentheses is not allowed"),
            _ => {}
        }
    }

    if depth != 0 {
        return Err("unbalanced parentheses");
    }

    Ok(())
}

/// Skip the rest of a SQL Server `[identifier]`, where `]]` is an escaped `]`.
/// A nested `[` is rejected rather than interpreted, so the scanner cannot
/// disagree with the server about where the identifier ends.
fn skip_bracket_identifier(chars: &mut std::str::Chars<'_>) -> Result<(), &'static str> {
    loop {
        match chars.next() {
            None => return Err("unterminated bracketed identifier"),
            Some('[') => return Err("a nested opening bracket is not allowed"),
            Some(']') => {
                if chars.clone().next() == Some(']') {
                    chars.next();
                } else {
                    return Ok(());
                }
            }
            Some(_) => {}
        }
    }
}

#[cfg(test)]
mod tests;
