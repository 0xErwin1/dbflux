use std::sync::Arc;

use super::super::{CellKind, CellValue};

/// The full text a text or JSON cell holds, as the allocation it lives in.
fn held_text(cell: &CellValue) -> &Arc<str> {
    match &cell.kind {
        CellKind::Text(text) | CellKind::Json(text) => text,
        other => panic!("expected a text or JSON cell, got {other:?}"),
    }
}

#[test]
fn text_drawn_as_it_is_held_is_allocated_once() {
    for cell in [
        CellValue::text("Lovelace"),
        CellValue::text(""),
        CellValue::text("María López"),
        CellValue::json(r#"{"a":1}"#),
    ] {
        assert!(
            Arc::ptr_eq(held_text(&cell), &cell.display_text()),
            "{cell:?} holds its text twice"
        );
    }
}

#[test]
fn text_drawn_differently_keeps_its_full_value() {
    let long = "x".repeat(500);

    for (value, drawn) in [
        ("first\nsecond", "first second".to_string()),
        ("a\tb", "a b".to_string()),
        (long.as_str(), format!("{}…", "x".repeat(200))),
    ] {
        for cell in [CellValue::text(value), CellValue::json(value)] {
            assert_eq!(cell.edit_text(), value);
            assert_eq!(cell.display_text().as_ref(), drawn);
        }
    }
}

#[test]
fn repeated_fixed_labels_share_one_allocation() {
    for build in [
        CellValue::null as fn() -> CellValue,
        || CellValue::bool(true),
        || CellValue::bool(false),
        CellValue::missing,
    ] {
        let (first, second) = (build(), build());

        assert!(
            Arc::ptr_eq(&first.display_text(), &second.display_text()),
            "{first:?} allocates its label for every cell"
        );
    }
}

/// A grid builds one cell per value of the result, so every byte here is
/// paid millions of times.
#[test]
fn a_cell_stays_within_seven_words() {
    assert!(
        size_of::<CellValue>() <= 7 * size_of::<usize>(),
        "CellValue is {} bytes",
        size_of::<CellValue>()
    );
}
