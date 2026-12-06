//! How a refusal or a failure reads in the Review: a sentence with its
//! punctuation, and tables named without a schema the diagram does not show.

/// `text` as a sentence: its first letter capitalized and a full stop at the
/// end unless it already ends with a stop, a question or an exclamation mark.
/// A reason from a driver or from the designer is a clause, not always a
/// sentence. This is the one helper every issue and refusal a user reads goes
/// through (the inspector, the error chip's tooltip and the callouts).
pub(in crate::schema_viz) fn sentence(text: &str) -> String {
    let trimmed = text.trim();
    let mut letters = trimmed.chars();
    let mut sentence: String = match letters.next() {
        Some(first) => first.to_uppercase().chain(letters).collect(),
        None => String::new(),
    };
    if !sentence.is_empty() && !sentence.ends_with(['.', '!', '?']) {
        sentence.push('.');
    }
    sentence
}

/// Whether a driver warning is its planner talking to the code, not to the
/// user: the lifecycle of the statements it lists, which are illustrative and
/// never run as written. Such a warning is kept for the plan behind the Review
/// row's toggle and never shown as a note of the row.
pub(in crate::schema_viz) fn is_planner_wording(warning: &str) -> bool {
    let lowered = warning.to_lowercase();
    [
        "not executable",
        "illustrative",
        "preparation remains read-only",
    ]
    .iter()
    .any(|marker| lowered.contains(marker))
}

/// Whether a driver warning says the table is rebuilt (copied, filled and
/// swapped in), which the row then says in plain words.
pub(in crate::schema_viz) fn says_table_is_rebuilt(warning: &str) -> bool {
    warning.to_lowercase().contains("not executable")
}

/// `text` without the `schema.` prefix of the tables it names. Only a prefix
/// that starts a word is dropped, so `other_main.orders` and `x.main.y` keep
/// theirs.
pub(in crate::schema_viz) fn without_schema_prefix(text: &str, schema: &str) -> String {
    if schema.is_empty() {
        return text.to_owned();
    }
    let needle = format!("{schema}.");
    let mut shown = String::with_capacity(text.len());
    let mut index = 0;
    while let Some(found) = text[index..].find(&needle) {
        let start = index + found;
        let starts_word = text[..start]
            .chars()
            .next_back()
            .is_none_or(|before| !(before.is_alphanumeric() || before == '_' || before == '.'));
        shown.push_str(&text[index..start]);
        if !starts_word {
            shown.push_str(&needle);
        }
        index = start + needle.len();
    }
    shown.push_str(&text[index..]);
    shown
}

#[cfg(test)]
mod tests {
    use super::{is_planner_wording, says_table_is_rebuilt, sentence, without_schema_prefix};

    #[test]
    fn planner_wording_is_told_apart_from_a_note_for_the_user() {
        assert!(is_planner_wording(
            "NOT EXECUTABLE: driver-managed illustrative lifecycle intent only; do not submit preview statements as apply SQL."
        ));
        assert!(is_planner_wording(
            "Statements are illustrative; the driver executes the prepared plan."
        ));
        assert!(is_planner_wording(
            "Preparation remains read-only; driver-managed execution validates and copies data."
        ));
        assert!(!is_planner_wording(
            "Column additions and renames run after the table change in a separate transaction."
        ));
        assert!(says_table_is_rebuilt(
            "NOT EXECUTABLE: driver-managed lifecycle intent"
        ));
        assert!(!says_table_is_rebuilt("Statements are illustrative."));
    }

    #[test]
    fn a_clause_gets_its_capital_and_its_full_stop() {
        assert_eq!(sentence("orders cannot rebuild"), "Orders cannot rebuild.");
        assert_eq!(sentence("1 table"), "1 table.");
        assert_eq!(sentence("Done."), "Done.");
        assert_eq!(sentence("  why?  "), "Why?");
        assert_eq!(sentence("  "), "");
    }

    #[test]
    fn only_a_prefix_that_starts_a_word_is_dropped() {
        assert_eq!(
            without_schema_prefix("main.orders and main.items; other_main.x, a.main.y", "main"),
            "orders and items; other_main.x, a.main.y"
        );
        assert_eq!(without_schema_prefix("main.", "main"), "");
        assert_eq!(without_schema_prefix("keep main.x", ""), "keep main.x");
    }
}
