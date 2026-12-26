//! A version of the feed that holds what was last synced.

use super::apply::put;
use super::apply::query_content;
use super::*;

const A: Digest = [1; 32];
const B: Digest = [2; 32];

fn raise(collection: SyncCollection, id: &str, version: i64) -> RemoteOp {
    RemoteOp::Raise {
        collection,
        id: id.into(),
        version,
        digest: Some(B),
    }
}

/// The query `q`, synced at version 2 with digest `A`.
fn synced_query() -> Fixture {
    let fixture = Fixture::enabled();
    fixture.sql("INSERT INTO st_saved_queries (id, name, sql) VALUES ('q', 'n', 'one')");
    fixture
        .tracking
        .mark_synced(&fixture.pending()[0], 2, Some(A))
        .expect("synced");
    fixture
}

#[derive(Debug, Clone, Copy)]
enum Local {
    Unchanged,
    Edited,
    Deleted,
}

fn change_locally(fixture: &Fixture, local: Local) {
    match local {
        Local::Unchanged => {}
        Local::Edited => fixture.sql("UPDATE st_saved_queries SET sql = 'two'"),
        Local::Deleted => fixture.sql("DELETE FROM st_saved_queries"),
    }
}

#[test]
fn a_raise_moves_the_version_and_digest_and_nothing_else() {
    for local in [Local::Unchanged, Local::Edited, Local::Deleted] {
        let fixture = synced_query();
        change_locally(&fixture, local);
        let rows = fixture.tracking.rows(QUERY).expect("rows");
        let state = fixture.state(QUERY, "q");
        let pending = fixture.pending();

        fixture
            .apply(7, vec![raise(QUERY, "q", 5)])
            .expect("no resolution needed");

        assert_eq!(fixture.tracking.rows(QUERY).expect("rows"), rows);
        assert_eq!(
            fixture.state(QUERY, "q"),
            RecordState {
                synced_version: 5,
                digest: Some(B),
                ..state
            },
            "{local:?}"
        );
        // The life is part of the comparison, so a change read before matches.
        let raised: Vec<_> = pending
            .into_iter()
            .map(|change| PendingChange {
                synced_version: 5,
                digest: Some(B),
                ..change
            })
            .collect();
        assert_eq!(fixture.pending(), raised, "{local:?}");
        assert_eq!(fixture.tracking.feed_position().expect("position"), 7);
    }
}

#[test]
fn a_raise_is_refused_like_any_other_operation() {
    let refused = |fixture: &Fixture, operations: Vec<RemoteOp>| {
        let state = fixture.tracking.state(QUERY, "q").expect("state");
        let error = fixture.apply(9, operations).expect_err("refused");
        assert_eq!(fixture.tracking.state(QUERY, "q").expect("state"), state);
        assert_eq!(fixture.tracking.feed_position().expect("position"), 0);
        error
    };
    let fixture = synced_query();

    let older = refused(&fixture, vec![raise(QUERY, "q", 1)]);
    assert!(
        matches!(older, StorageError::StaleRemoteVersion { .. }),
        "{older}"
    );
    for operations in [
        vec![raise(QUERY, "q", 3), raise(QUERY, "q", 3)],
        vec![put("q", 3, query_content("a", "b")), raise(QUERY, "q", 3)],
    ] {
        let repeated = refused(&fixture, operations);
        assert!(matches!(repeated, StorageError::Data(_)), "{repeated}");
    }

    let unknown = refused(&fixture, vec![raise(QUERY, "nobody", 3)]);
    assert!(matches!(unknown, StorageError::Data(_)), "{unknown}");
    fixture.sql("DELETE FROM syn_records");
    let untracked = refused(&fixture, vec![raise(QUERY, "q", 3)]);
    assert!(matches!(untracked, StorageError::Data(_)), "{untracked}");

    let built_in = refused(&fixture, vec![raise(SNIPPET, BUILT_IN_ID, 3)]);
    assert!(
        matches!(built_in, StorageError::BuiltInSnippet { .. }),
        "{built_in}"
    );

    fixture.tracking.disable(QUERY).expect("disable");
    let off = refused(&fixture, vec![raise(QUERY, "q", 3)]);
    assert!(matches!(off, StorageError::TrackingOff { .. }), "{off}");
}

#[test]
fn a_change_read_before_a_raise_settles_after_it() {
    for local in [Local::Edited, Local::Deleted] {
        for sent in [false, true] {
            for changed_again in [false, true] {
                let case = format!("{local:?}, sent {sent}, changed again {changed_again}");
                let fixture = synced_query();
                change_locally(&fixture, local);
                let read = fixture.pending().remove(0);
                let commit = sent.then(|| {
                    let change = SentChange {
                        change: read.clone(),
                        version: 6,
                        digest: None,
                    };
                    fixture
                        .tracking
                        .save_sent("commit", &[change])
                        .expect("save")
                });

                fixture.apply(1, vec![raise(QUERY, "q", 5)]).expect("raise");
                if changed_again {
                    fixture.sql(
                        "INSERT OR REPLACE INTO st_saved_queries (id, name, sql)
                         VALUES ('q', 'n', 'three')",
                    );
                }
                match commit {
                    Some(id) => fixture.tracking.settle_sent(id).expect("settle"),
                    None => fixture
                        .tracking
                        .mark_synced(&read, 6, None)
                        .expect("acknowledge"),
                }

                let state = fixture.state(QUERY, "q");
                assert_eq!((state.synced_version, state.digest), (6, None), "{case}");
                assert_eq!(state.dirty, changed_again, "{case}");
            }
        }
    }
}

/// Another device put the old content back over the pushed one: the answer to
/// the push says nothing about what the feed holds now.
#[test]
fn an_answer_older_than_a_raise_leaves_the_change_pending() {
    for local in [Local::Edited, Local::Deleted] {
        let fixture = synced_query();
        change_locally(&fixture, local);
        let pushed = fixture.pending().remove(0);

        fixture.apply(1, vec![raise(QUERY, "q", 4)]).expect("raise");
        fixture
            .tracking
            .mark_synced(&pushed, 3, None)
            .expect("acknowledge");

        let state = fixture.state(QUERY, "q");
        assert_eq!((state.synced_version, state.digest), (4, Some(B)));
        assert!(state.dirty, "{local:?}");
    }
}
