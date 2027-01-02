//! The descriptor of each kind, asked the way the engine asks it.

use std::collections::BTreeSet;

use dbflux_storage::{
    BuiltInPrefix, RecordContent, SavedQueryContent, Snapshot, SnippetDraft, SyncCollection,
};

use super::*;
use crate::body::{Body, FORMAT, NotUnderstood, check_header};
use crate::kind;

/// A content of each kind of today.
fn each_kind() -> [(SyncCollection, RecordContent); 2] {
    [
        (
            SyncCollection::SavedSqlQuery,
            RecordContent::SavedSqlQuery(SavedQueryContent {
                name: "n".into(),
                sql: "SELECT 1".into(),
                is_favorite: true,
                created_at: "2026-01-01T00:00:00Z".into(),
            }),
        ),
        (
            SyncCollection::Snippet,
            RecordContent::Snippet(SnippetDraft {
                name: "n".into(),
                prefix: "p".into(),
                language: "sql".into(),
                body: "SELECT 1".into(),
            }),
        ),
    ]
}

#[test]
fn every_collection_of_storage_has_one_descriptor() {
    let described: BTreeSet<SyncCollection> =
        [SavedQueryContent::COLLECTION, SnippetDraft::COLLECTION]
            .into_iter()
            .collect();
    let of_storage: BTreeSet<SyncCollection> = SyncCollection::ALL.into_iter().collect();

    assert_eq!(described, of_storage, "one descriptor per kind");
}

/// No path reaches a kind by an else: the kind of a record is the collection
/// that names it, the body of a kind is read by that kind only, and a
/// collection no kind names is refused as unknown, whatever body it holds.
#[test]
fn a_body_is_read_by_the_kind_of_its_collection_and_by_no_other() {
    for (collection, content) in each_kind() {
        let body = Body::Item(content.clone());
        let bytes = body.encode().expect("encode");

        // The kind of the collection reads its own body.
        assert_eq!(
            Body::decode_record(collection.name(), "x", FORMAT, &bytes),
            Ok(body),
            "{collection:?}"
        );

        // Another kind is never read in its place.
        for other in SyncCollection::ALL
            .into_iter()
            .filter(|other| *other != collection)
        {
            assert_eq!(
                Body::decode_record(other.name(), "x", FORMAT, &bytes),
                Err(NotUnderstood::Invalid),
                "the body of {collection:?} under {other:?}"
            );
        }

        // A collection no kind names is refused as unknown, even with the body
        // of a kind: never read as another kind's.
        for unknown in ["saved_chart", "dream"] {
            assert_eq!(
                check_header(unknown, FORMAT),
                Err(NotUnderstood::UnknownCollection),
                "{unknown}"
            );
            assert_eq!(kind::read(unknown, &bytes), None, "{unknown}");
            assert!(
                kind::kept_out(unknown, "x", &Snapshot::default()),
                "{unknown}"
            );
        }
    }
}

#[test]
fn what_a_kind_keeps_out_of_the_sync_is_of_the_kind() {
    let snapshot = Snapshot {
        built_ins: vec![BuiltInPrefix {
            id: "bi".into(),
            language: "sql".into(),
            prefix: "p".into(),
        }],
        ..Snapshot::default()
    };
    let snippet = SyncCollection::Snippet.name();
    let query = SyncCollection::SavedSqlQuery.name();

    // A built-in snippet is kept out of the sync: it never goes up or down.
    assert!(kind::kept_out(snippet, "bi", &snapshot));
    assert!(!kind::kept_out(snippet, "mine", &snapshot));
    // No saved query is.
    assert!(!kind::kept_out(query, "bi", &snapshot));
}

/// The stand-in of a kind whose items name records of other kinds by id: what
/// the connection kind will be. Every rule of a kind is asked of its
/// descriptor, so what its items name is asked there too.
#[test]
fn what_a_kind_names_is_asked_of_its_descriptor() {
    let connection = crate::refs::ConnectionStandIn::naming(&[
        (SyncCollection::Snippet, "s1"),
        (SyncCollection::SavedSqlQuery, "q1"),
    ]);

    assert_eq!(
        Kind::names(&connection),
        vec![
            crate::refs::Ref {
                kind: SyncCollection::Snippet,
                id: "s1".into(),
            },
            crate::refs::Ref {
                kind: SyncCollection::SavedSqlQuery,
                id: "q1".into(),
            },
        ]
    );
}

/// No kind of today names another record, so none of its items can lack one.
#[test]
fn the_kinds_of_today_name_nothing() {
    for (collection, content) in each_kind() {
        assert!(
            kind::names(&content).is_empty(),
            "{collection:?} names no record"
        );
    }
}
