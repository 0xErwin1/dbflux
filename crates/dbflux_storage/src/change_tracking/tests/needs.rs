//! What the loop of the engine reads in one go: versions, delete marks, the
//! kinds it only previews, the stored form of a snippet and the body of the
//! preferences record.

use super::apply::{put, query_content, snippet_content};
use super::*;
use crate::repositories::snp_snippets::SnippetError;

const BOTH: [SyncCollection; 2] = SyncCollection::FIRST;

fn versions(snapshot: &Snapshot) -> Vec<(String, i64)> {
    snapshot
        .items
        .iter()
        .map(|item| (item.record.id.clone(), item.version))
        .collect()
}

fn mark(collection: SyncCollection, id: &str, version: i64) -> DeleteMark {
    DeleteMark {
        collection,
        record_id: id.into(),
        version,
        digest: None,
    }
}

#[test]
fn a_snapshot_gives_the_synced_version_of_each_item() {
    let fixture = Fixture::enabled();
    fixture.sql("INSERT INTO st_saved_queries (id, name, sql) VALUES ('new', 'n', 's')");
    fixture
        .apply(1, vec![put("synced", 4, query_content("a", "b"))])
        .expect("apply");
    fixture.sql("UPDATE st_saved_queries SET sql = 'edited' WHERE id = 'synced'");

    let snapshot = fixture.tracking.snapshot(&[]).expect("snapshot");

    assert_eq!(
        versions(&snapshot),
        [("new".to_string(), 0), ("synced".to_string(), 4)]
    );
}

#[test]
fn a_snapshot_gives_the_delete_marks_that_are_not_pending() {
    let fixture = Fixture::enabled();
    let (snippet, _) = fixture.snippet();
    fixture.sql(
        "INSERT INTO st_saved_queries (id, name, sql)
         VALUES ('pushed', 'n', 's'), ('unpushed', 'n', 's')",
    );
    fixture.settle();
    fixture.sql(&format!("DELETE FROM snp_snippets WHERE id = '{snippet}'"));
    fixture.settle();
    fixture
        .apply(
            1,
            vec![RemoteOp::Delete {
                collection: QUERY,
                id: "theirs".into(),
                version: 7,
            }],
        )
        .expect("apply");
    fixture.sql("DELETE FROM st_saved_queries WHERE id = 'unpushed'");

    let snapshot = fixture.tracking.snapshot(&[]).expect("snapshot");

    assert_eq!(
        snapshot.delete_marks,
        [mark(QUERY, "theirs", 7), mark(SNIPPET, &snippet, 2)]
    );
    fixture.settle();
    assert_eq!(
        fixture
            .tracking
            .snapshot(&[])
            .expect("snapshot")
            .delete_marks
            .len(),
        3
    );
}

#[test]
fn the_digest_of_a_delete_mark_is_the_one_stored() {
    let fixture = Fixture::enabled();
    fixture
        .apply(
            1,
            vec![RemoteOp::Delete {
                collection: QUERY,
                id: "q".into(),
                version: 2,
            }],
        )
        .expect("delete");
    fixture
        .apply(
            2,
            vec![RemoteOp::Raise {
                collection: QUERY,
                id: "q".into(),
                version: 3,
                digest: Some([5; 32]),
            }],
        )
        .expect("raise");

    let marks = fixture
        .tracking
        .snapshot(&[])
        .expect("snapshot")
        .delete_marks;

    assert_eq!(
        marks,
        [DeleteMark {
            digest: Some([5; 32]),
            ..mark(QUERY, "q", 3)
        }]
    );
}

#[test]
fn kinds_that_are_off_are_previewed_without_tracking_them() {
    let fixture = Fixture::new();
    fixture.query();
    fixture.snippet();

    assert_eq!(
        fixture.tracking.snapshot(&[]).expect("snapshot"),
        Snapshot::default()
    );
    let preview = fixture.tracking.snapshot(&BOTH).expect("preview");

    assert_eq!(fixture.tracking_objects(), 0);
    assert_eq!(preview.pending, Vec::new());
    assert_eq!(preview.delete_marks, Vec::new());
    assert!(!preview.built_ins.is_empty());
    assert_eq!(preview.items.len(), 2);
    assert!(
        preview
            .items
            .iter()
            .all(|item| item.version == 0 && item.digest.is_none())
    );
    fixture.enable("space-a").expect("enable");
    let enabled = fixture.tracking.snapshot(&[]).expect("snapshot");
    assert_eq!(preview.items, enabled.items);
    assert_eq!(preview.built_ins, enabled.built_ins);
}

#[test]
fn only_the_kinds_that_are_asked_for_are_previewed() {
    let fixture = Fixture::new();
    fixture.query();
    fixture.snippet();

    let queries = fixture.tracking.snapshot(&[QUERY]).expect("queries");
    let snippets = fixture.tracking.snapshot(&[SNIPPET]).expect("snippets");

    assert_eq!(queries.items.len(), 1);
    assert_eq!(queries.items[0].record.content.collection(), QUERY);
    assert_eq!(queries.built_ins, Vec::new());
    assert_eq!(snippets.items.len(), 1);
    assert_eq!(snippets.items[0].record.content.collection(), SNIPPET);
    assert!(!snippets.built_ins.is_empty());
}

#[test]
fn a_preview_next_to_a_tracked_kind_keeps_what_is_known_of_it() {
    let fixture = Fixture::new();
    fixture.snippet();
    fixture
        .tracking
        .enable("space-a", QUERY, 0)
        .expect("enable");
    fixture
        .apply(1, vec![put("synced", 4, query_content("a", "b"))])
        .expect("apply");
    let tracked = fixture.tracking.snapshot(&[]).expect("tracked");

    let both = fixture.tracking.snapshot(&BOTH).expect("both");

    assert_eq!(both.items.len(), 2);
    assert_eq!(both.items[0], tracked.items[0]);
    assert_eq!(both.items[1].version, 0);
    assert_eq!(both.pending, tracked.pending);
    assert!(!both.built_ins.is_empty());
    assert_eq!(fixture.tracking.enabled().expect("enabled").len(), 1);
}

#[test]
fn the_stored_form_of_a_snippet_is_what_a_batch_stores() {
    let draft = SnippetDraft {
        name: " n ".into(),
        prefix: " p ".into(),
        language: " SQL ".into(),
        body: " b ".into(),
    };
    let fixture = Fixture::enabled();

    let stored = draft.validate().expect("storable");
    fixture
        .apply(1, vec![put("s", 1, RecordContent::Snippet(draft))])
        .expect("apply");

    let rows = fixture.tracking.rows(SNIPPET).expect("rows");
    assert_eq!(rows[0].content, RecordContent::Snippet(stored));
    assert_eq!(rows[0].content, snippet_content("n", "p", " b "));
    let empty = SnippetDraft {
        name: "n".into(),
        prefix: " ".into(),
        language: "sql".into(),
        body: "b".into(),
    };
    assert!(matches!(empty.validate(), Err(SnippetError::EmptyPrefix)));
}

fn preferences(version: i64, byte: u8, body: &str) -> PreferencesState {
    PreferencesState {
        version,
        digest: [byte; 32],
        body: body.into(),
    }
}

#[test]
fn the_body_of_the_preferences_record_goes_with_its_version() {
    let fixture = Fixture::enabled();
    let save = |state: &PreferencesState| {
        fixture
            .tracking
            .choose("space-a", &[], Some(state.clone()))
            .expect("choose");
        fixture.tracking.preferences().expect("preferences")
    };
    // Opaque: not JSON, and with what SQL would have to quote.
    let first = preferences(4, 1, "'; --\n{ñ");

    assert_eq!(save(&first), Some(first.clone()));
    assert_eq!(save(&preferences(3, 2, "older")), Some(first.clone()));
    let reopened = fixture.reopen().change_tracking().expect("tracking");
    assert_eq!(reopened.preferences().expect("preferences"), Some(first));
    let newer = preferences(5, 3, "");
    assert_eq!(save(&newer), Some(newer.clone()));
}
