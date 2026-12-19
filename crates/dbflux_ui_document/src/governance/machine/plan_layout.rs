//! Lays a one-line SQL statement out on lines for the approval's plan box.
//!
//! The machine sends the statement it would run on a single line. Reflowing
//! it with the editor's formatter would change the text it shows (keywords
//! are upper-cased, so a column named `status` would read `STATUS`), and an
//! approval must show what runs. This only turns spaces between clauses into
//! line breaks and never touches a character that is not whitespace.

/// Clauses that start a line, at the top level of a statement.
const CLAUSES: [&str; 9] = [
    "SET",
    "WHERE",
    "VALUES",
    "RETURNING",
    "USING",
    "GROUP",
    "ORDER",
    "HAVING",
    "LIMIT",
];

/// The statement with a line break before each top-level clause and before
/// each `AND` / `OR` of a condition, which is indented two spaces. A statement
/// that already has line breaks is returned as it is.
pub(super) fn lay_out(statement: &str) -> String {
    if statement.contains('\n') {
        return statement.to_string();
    }

    let mut layout = Layout::default();
    let mut run = String::new();
    for character in statement.chars() {
        if layout.quote.is_none() && is_word_part(character) {
            run.push(character);
            continue;
        }
        layout.word(&run);
        run.clear();
        layout.character(character);
    }
    layout.word(&run);
    layout.out
}

#[derive(Default)]
struct Layout {
    out: String,
    quote: Option<char>,
    depth: i32,
    first_word: Option<String>,
    in_condition: bool,
    between_open: bool,
}

impl Layout {
    fn character(&mut self, character: char) {
        match self.quote {
            Some(open) if character == open => self.quote = None,
            Some(_) => {}
            None => match character {
                '\'' | '"' | '`' => self.quote = Some(character),
                '(' => self.depth += 1,
                ')' => self.depth -= 1,
                _ => {}
            },
        }
        self.out.push(character);
    }

    /// A run of word characters outside a quote: a keyword, a name or a
    /// number.
    fn word(&mut self, word: &str) {
        if word.is_empty() {
            return;
        }
        if !word.starts_with(char::is_alphabetic) {
            self.out.push_str(word);
            return;
        }
        let upper = word.to_ascii_uppercase();
        if self.first_word.is_none() {
            self.first_word = Some(upper.clone());
        }

        if self.depth == 0 {
            let breaks_clause = CLAUSES.contains(&upper.as_str())
                || (upper == "FROM" && self.first_word.as_deref() == Some("SELECT"));
            let breaks_condition = self.in_condition
                && (upper == "OR" || (upper == "AND" && !std::mem::take(&mut self.between_open)));
            if breaks_clause || breaks_condition {
                self.out.truncate(self.out.trim_end_matches(' ').len());
                self.out.push('\n');
                if breaks_condition {
                    self.out.push_str("  ");
                }
            }
            match upper.as_str() {
                "WHERE" | "HAVING" | "ON" => self.in_condition = true,
                "BETWEEN" => self.between_open = true,
                _ if breaks_clause => self.in_condition = false,
                _ => {}
            }
        }
        self.out.push_str(word);
    }
}

fn is_word_part(character: char) -> bool {
    character.is_alphanumeric() || matches!(character, '_' | '$' | '.')
}
