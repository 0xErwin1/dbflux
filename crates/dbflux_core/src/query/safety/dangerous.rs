//! Finds the statements the editor confirms before running, over the same
//! tokens the execution classifier reads.

use super::{
    DIALECT_RULES, LexRules, SERVER_RULES, ScanState, Token, explained_statement, scan,
    skip_leading_symbols, tokenize,
};
use crate::query::DangerousQueryKind;

/// Whether any dialect reads something other than comments in `sql`.
pub(in crate::query) fn holds_code(sql: &str) -> bool {
    DIALECT_RULES
        .iter()
        .any(|rules| !tokenize(sql, rules).is_empty())
}

/// The danger of one statement in the first dialect that finds any.
///
/// The dialect is unknown here. One that leaves a quote open would reject the
/// statement, so its reading counts only when every dialect leaves one open.
pub(in crate::query) fn detect_dangerous_statement(sql: &str) -> Option<DangerousQueryKind> {
    danger_in_readings(sql, &DIALECT_RULES).or_else(|| danger_in_readings(sql, &SERVER_RULES))
}

fn danger_in_readings(sql: &str, dialects: &[LexRules]) -> Option<DangerousQueryKind> {
    let readings: Vec<(Vec<Token>, bool)> = dialects
        .iter()
        .map(|rules| {
            let (tokens, state) = scan(sql, &without_operator_comments(sql, rules));
            let open_quote = matches!(
                state,
                ScanState::Quoted { .. } | ScanState::DollarQuoted { .. }
            );
            (tokens, open_quote)
        })
        .collect();
    let every_reading_is_open = readings.iter().all(|(_, open_quote)| *open_quote);

    readings
        .iter()
        .filter(|(_, open_quote)| every_reading_is_open || !open_quote)
        .find_map(|(tokens, _)| danger_of(tokens))
}

/// `#>` and `#-` are PostgreSQL JSON operators. Reading them as the start of a
/// MySQL comment would hide the `WHERE` of an ordinary JSON update.
fn without_operator_comments(sql: &str, rules: &LexRules) -> LexRules {
    LexRules {
        hash_line_comments: rules.hash_line_comments && !sql.contains("#>") && !sql.contains("#-"),
        ..*rules
    }
}

fn danger_of(tokens: &[Token]) -> Option<DangerousQueryKind> {
    let mut statement = skip_leading_symbols(tokens);

    while matches!(head(statement), Some("EXPLAIN" | "DESC" | "DESCRIBE")) {
        let (executes, target) = explained_statement(statement.get(1..).unwrap_or_default());
        if !executes {
            return None;
        }
        statement = skip_leading_symbols(target);
    }

    match head(statement)? {
        "TRUNCATE" => Some(DangerousQueryKind::Truncate),
        "DROP" => Some(DangerousQueryKind::Drop),
        "ALTER" => Some(DangerousQueryKind::Alter),
        _ => unrestricted_write(statement),
    }
}

fn head(statement: &[Token]) -> Option<&str> {
    statement.first().and_then(Token::word)
}

/// The first `DELETE` or `UPDATE` with no `WHERE` at its own parenthesis
/// level: the statement itself, the one after its CTEs, or one inside
/// parentheses, such as a CTE body.
fn unrestricted_write(statement: &[Token]) -> Option<DangerousQueryKind> {
    let mut awaits_main_statement = head(statement) == Some("WITH");
    let mut outer_levels: Vec<Option<DangerousQueryKind>> = Vec::new();
    let mut level = write_kind(head(statement));
    let mut previous: Option<&Token> = None;

    for (index, token) in statement.iter().enumerate() {
        if token.is_symbol('(') {
            outer_levels.push(level.take());
        } else if token.is_symbol(')') {
            if let Some(outer) = outer_levels.pop() {
                if level.is_some() {
                    return level;
                }
                level = outer;
            }
        } else if token.word() == Some("WHERE") {
            level = None;
        } else if previous.is_some_and(|previous| previous.is_symbol('(')) {
            // `(update, name)` is a column list, not a statement.
            let is_name = statement
                .get(index + 1)
                .is_none_or(|next| next.is_symbol(',') || next.is_symbol(')'));
            if !is_name {
                level = write_kind(token.word());
            }
        } else if awaits_main_statement
            && outer_levels.is_empty()
            && matches!(
                token.word(),
                Some("DELETE" | "UPDATE" | "INSERT" | "SELECT" | "MERGE" | "VALUES" | "TABLE")
            )
        {
            awaits_main_statement = false;
            level = write_kind(token.word());
        }

        previous = Some(token);
    }

    level.or_else(|| outer_levels.into_iter().flatten().next())
}

fn write_kind(keyword: Option<&str>) -> Option<DangerousQueryKind> {
    match keyword {
        Some("DELETE") => Some(DangerousQueryKind::DeleteNoWhere),
        Some("UPDATE") => Some(DangerousQueryKind::UpdateNoWhere),
        _ => None,
    }
}
