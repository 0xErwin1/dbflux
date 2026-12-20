//! The product half of the dialog body blocks: which words a code preview
//! highlights. The rendering itself lives in `bolt::modals::parts`.

use std::ops::Range;

use gpui::{App, Div, Font, SharedString, Styled as _, StyledText, TextRun, Window, div};
use gpui_component::ActiveTheme as _;

use crate::tokens::ModalMetrics;

pub use bolt::modals::parts::{
    inline_code, modal_field, modal_form_row, modal_frame, modal_hint, modal_lead,
    modal_value_field,
};

/// The 2 px warning edge along the top of a modal card, for a dialog that
/// says a step is needed first (approvals to decide, a store to unlock) rather
/// than that something failed. `Modal` draws only the red edge of
/// `ModalVariant::Danger`; add this with `Modal::child` on a default modal.
pub fn modal_warning_edge(cx: &App) -> Div {
    div()
        .absolute()
        .top_0()
        .left_0()
        .right_0()
        .h(ModalMetrics::DANGER_EDGE)
        .bg(cx.theme().warning)
}

/// Words drawn as keywords in a [`modal_code`] statement.
const SQL_KEYWORDS: &[&str] = &[
    "ADD", "ALTER", "AND", "AS", "BY", "CASCADE", "COLUMN", "CREATE", "DATABASE", "DELETE", "DROP",
    "EXISTS", "FROM", "GROUP", "IF", "IN", "INDEX", "INSERT", "INTO", "IS", "JOIN", "LIMIT", "NOT",
    "NULL", "ON", "OR", "ORDER", "RENAME", "SELECT", "SET", "TABLE", "TO", "TRUNCATE", "UPDATE",
    "VALUES", "VIEW", "WHERE",
];

/// Byte ranges of the SQL keywords in `text`, outside quoted strings and
/// identifiers and outside `--` line comments.
fn sql_keyword_ranges(text: &str) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let mut quote: Option<char> = None;
    let mut word_start: Option<usize> = None;
    let mut comment = false;

    let close_word = |start: Option<usize>, end: usize, ranges: &mut Vec<Range<usize>>| {
        if let Some(start) = start {
            let word = &text[start..end];

            if SQL_KEYWORDS
                .iter()
                .any(|keyword| keyword.eq_ignore_ascii_case(word))
            {
                ranges.push(start..end);
            }
        }
    };

    for (index, character) in text.char_indices() {
        if comment {
            comment = character != '\n';
            continue;
        }

        if let Some(open) = quote {
            if character == open {
                quote = None;
            }
            continue;
        }

        if character == '-' && text[index..].starts_with("--") {
            close_word(word_start.take(), index, &mut ranges);
            comment = true;
            continue;
        }

        if character.is_alphanumeric() || character == '_' {
            if word_start.is_none() {
                word_start = Some(index);
            }
            continue;
        }

        close_word(word_start.take(), index, &mut ranges);

        if matches!(character, '\'' | '"' | '`') {
            quote = Some(character);
        }
    }

    if quote.is_none() && !comment {
        close_word(word_start, text.len(), &mut ranges);
    }

    ranges
}

/// A statement block with this product's SQL keywords highlighted.
pub fn modal_code(code: impl Into<SharedString>, cx: &App) -> Div {
    let code: SharedString = code.into();
    let ranges = sql_keyword_ranges(&code);

    bolt::modals::parts::modal_code(code, &ranges, cx)
}

/// Where `subject` first appears in `text`, so a sentence can set it apart.
fn subject_range(text: &str, subject: &str) -> Option<Range<usize>> {
    if subject.is_empty() {
        return None;
    }
    text.find(subject).map(|start| start..start + subject.len())
}

/// A sentence in muted body text with `subject` set apart in the foreground
/// color, in the editor's monospace face when `monospace` is set. It carries
/// the typed-confirmation label ("Type <phrase> to confirm") and the line that
/// names the machine, so a name inside a translated sentence stands out wherever
/// the translation puts it. A sentence that does not contain `subject` draws
/// plain.
pub fn modal_emphasised(
    text: impl Into<SharedString>,
    subject: &str,
    monospace: bool,
    window: &Window,
    cx: &App,
) -> StyledText {
    let text: SharedString = text.into();
    let Some(range) = subject_range(&text, subject) else {
        return StyledText::new(text);
    };

    let theme = cx.theme();
    let base: Font = window.text_style().font();
    let mut emphasised = base.clone();
    if monospace {
        emphasised.family = crate::fonts::editor_family(cx);
    }

    let run = |len: usize, font: &Font, color| TextRun {
        len,
        font: font.clone(),
        color,
        background_color: None,
        underline: None,
        strikethrough: None,
    };
    let runs = [
        (range.start, &base, theme.muted_foreground),
        (range.len(), &emphasised, theme.foreground),
        (text.len() - range.end, &base, theme.muted_foreground),
    ]
    .into_iter()
    .filter(|(len, _, _)| *len > 0)
    .map(|(len, font, color)| run(len, font, color))
    .collect();

    StyledText::new(text).with_runs(runs)
}

#[cfg(test)]
mod tests {
    use super::{sql_keyword_ranges, subject_range};

    fn keywords(text: &str) -> Vec<&str> {
        sql_keyword_ranges(text)
            .into_iter()
            .map(|range| &text[range])
            .collect()
    }

    #[test]
    fn keywords_are_found_in_any_case() {
        assert_eq!(keywords("DELETE FROM sessions;"), vec!["DELETE", "FROM"]);
        assert_eq!(
            keywords("drop table public.orders cascade;"),
            vec!["drop", "table", "cascade"]
        );
    }

    #[test]
    fn quoted_text_and_identifiers_are_skipped() {
        assert_eq!(
            keywords("UPDATE t SET note = 'delete from' WHERE \"table\" = 1"),
            vec!["UPDATE", "SET", "WHERE"]
        );
    }

    #[test]
    fn a_line_comment_has_no_keywords_and_the_next_line_does() {
        assert_eq!(
            keywords(
                "ALTER TABLE a;\n-- orders: rebuilt by the driver, to drop in the table\nDROP TABLE b;"
            ),
            vec!["ALTER", "TABLE", "DROP", "TABLE"]
        );
        assert_eq!(keywords("DROP TABLE a; -- drop it"), vec!["DROP", "TABLE"]);
        assert_eq!(
            keywords("SELECT 'a--b' FROM t"),
            vec!["SELECT", "FROM"],
            "two dashes inside a string are not a comment"
        );
        assert_eq!(keywords("SELECT 1 - 2 FROM t"), vec!["SELECT", "FROM"]);
    }

    #[test]
    fn words_containing_a_keyword_are_not_keywords() {
        assert!(keywords("deleted_at fromage").is_empty());
    }

    #[test]
    fn the_subject_is_found_wherever_the_translation_puts_it() {
        let en = "Type shop-eu to confirm";
        assert_eq!(
            subject_range(en, "shop-eu").map(|r| &en[r]),
            Some("shop-eu")
        );

        let es = "Escribe shop-eu para confirmar";
        assert_eq!(
            subject_range(es, "shop-eu").map(|r| &es[r]),
            Some("shop-eu")
        );

        let ko = "확인하려면 shop-eu 를 입력하세요";
        assert_eq!(
            subject_range(ko, "shop-eu").map(|r| &ko[r]),
            Some("shop-eu")
        );
    }

    #[test]
    fn a_missing_or_empty_subject_leaves_the_sentence_plain() {
        assert_eq!(subject_range("Type the name", "shop-eu"), None);
        assert_eq!(subject_range("Type the name", ""), None);
    }
}
