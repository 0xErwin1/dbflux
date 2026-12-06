//! How a refusal or a failure reads in the Review: a sentence with its
//! punctuation, and tables named without a schema the diagram does not show.

/// `text` with a full stop at the end unless it already ends with a stop, a
/// question or an exclamation mark. A reason from a driver or from the
/// designer is a clause, not always a sentence. The start is left alone: it
/// often is a table or column name, which is not ours to capitalize.
pub(in crate::schema_viz) fn sentence(text: &str) -> String {
    let mut sentence = text.trim().to_owned();
    if !sentence.is_empty() && !sentence.ends_with(['.', '!', '?']) {
        sentence.push('.');
    }
    sentence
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
    use super::{sentence, without_schema_prefix};

    #[test]
    fn a_clause_gets_its_full_stop_and_keeps_its_first_letter() {
        assert_eq!(sentence("orders cannot rebuild"), "orders cannot rebuild.");
        assert_eq!(sentence("Done."), "Done.");
        assert_eq!(sentence("  why?  "), "why?");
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
