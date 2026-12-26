//! What the engine keeps between two runs: digests, unread records, first
//! syncs, sent commits and the preferences record.

use super::apply::{put, query_content, rename, upload};
use super::*;

const A: Digest = [1; 32];
const B: Digest = [2; 32];
const C: Digest = [3; 32];

const PREFERENCES: PreferencesState = PreferencesState {
    version: 4,
    digest: A,
};

fn insert(fixture: &Fixture, id: &str) {
    fixture.sql(&format!(
        "INSERT INTO st_saved_queries (id, name, sql) VALUES ('{id}', 'n', 's')"
    ));
}

fn edit(fixture: &Fixture, id: &str, sql: &str) {
    fixture.sql(&format!(
        "UPDATE st_saved_queries SET sql = '{sql}' WHERE id = '{id}'"
    ));
}

fn remove(fixture: &Fixture, id: &str) {
    fixture.sql(&format!("DELETE FROM st_saved_queries WHERE id = '{id}'"));
}

fn change_of(fixture: &Fixture, id: &str) -> PendingChange {
    fixture
        .pending()
        .into_iter()
        .find(|change| change.record_id == id)
        .expect("pending")
}

fn synced(fixture: &Fixture, id: &str) -> (i64, Option<Digest>) {
    let state = fixture.state(QUERY, id);
    (state.synced_version, state.digest)
}

/// The digest of every item of the snapshot.
fn item_digests(fixture: &Fixture) -> Vec<Option<Digest>> {
    fixture
        .tracking
        .snapshot()
        .expect("snapshot")
        .items
        .into_iter()
        .map(|item| item.digest)
        .collect()
}

fn put_with(id: &str, version: i64, digest: Digest, upload: bool) -> RemoteOp {
    RemoteOp::Put {
        id: id.into(),
        version,
        content: query_content("remote", "remote"),
        digest: Some(digest),
        upload,
    }
}

fn delete_of(id: &str, version: i64) -> RemoteOp {
    RemoteOp::Delete {
        collection: QUERY,
        id: id.into(),
        version,
    }
}

#[test]
fn an_acknowledgement_keeps_the_digest_of_what_was_pushed() {
    let fixture = Fixture::enabled();
    insert(&fixture, "q");
    assert_eq!(change_of(&fixture, "q").digest, None);
    assert_eq!(item_digests(&fixture), [None]);

    fixture
        .tracking
        .mark_synced(&change_of(&fixture, "q"), 3, Some(A))
        .expect("current");
    assert_eq!(synced(&fixture, "q"), (3, Some(A)));
    assert_eq!(item_digests(&fixture), [Some(A)]);

    edit(&fixture, "q", "two");
    let pushed = change_of(&fixture, "q");
    assert_eq!(pushed.digest, Some(A));
    edit(&fixture, "q", "three");
    fixture
        .tracking
        .mark_synced(&pushed, 4, Some(B))
        .expect("edited meanwhile");
    assert_eq!(synced(&fixture, "q"), (4, Some(B)));
    assert!(fixture.state(QUERY, "q").dirty);

    fixture
        .tracking
        .mark_synced(&pushed, 3, Some(C))
        .expect("older answer");
    assert_eq!(synced(&fixture, "q"), (4, Some(B)));

    remove(&fixture, "q");
    let deletion = change_of(&fixture, "q");
    assert_eq!((deletion.deleted, deletion.digest), (true, Some(B)));
    fixture
        .tracking
        .mark_synced(&deletion, 5, None)
        .expect("deletion");
    assert_eq!(synced(&fixture, "q"), (5, None));
}

#[test]
fn remote_operations_keep_the_digest_with_the_version() {
    let fixture = Fixture::enabled();

    fixture
        .apply(1, vec![put_with("q", 2, A, false)])
        .expect("put");
    assert_eq!(synced(&fixture, "q"), (2, Some(A)));
    assert_eq!(item_digests(&fixture), [Some(A)]);

    fixture
        .apply(2, vec![put_with("q", 3, B, true)])
        .expect("put to upload");
    assert_eq!(synced(&fixture, "q"), (3, Some(B)));
    assert_eq!(change_of(&fixture, "q").digest, Some(B));

    fixture
        .resolve(3, vec![delete_of("q", 4)], fixture.pending())
        .expect("delete");
    assert_eq!(synced(&fixture, "q"), (4, None));

    insert(&fixture, "kept");
    fixture
        .tracking
        .mark_synced(&change_of(&fixture, "kept"), 2, Some(C))
        .expect("synced");
    remove(&fixture, "kept");
    let add = RemoteOp::Add {
        id: "kept".into(),
        content: query_content("again", "again"),
        local_values_of: None,
    };
    fixture
        .resolve(4, vec![add], fixture.pending())
        .expect("add");
    assert_eq!(
        synced(&fixture, "kept"),
        (2, Some(C)),
        "Add keeps the version"
    );
}

#[test]
fn a_rename_and_forgetting_clear_the_digest() {
    let fixture = Fixture::enabled();
    fixture
        .apply(1, vec![put_with("q", 2, A, false)])
        .expect("put");

    fixture
        .apply(2, vec![rename(QUERY, "q", "new")])
        .expect("rename");
    assert_eq!(synced(&fixture, "new"), (0, None));

    fixture
        .resolve(
            3,
            vec![rename(QUERY, "new", "acct"), put_with("acct", 5, B, false)],
            fixture.pending(),
        )
        .expect("rename and put");
    assert_eq!(synced(&fixture, "acct"), (5, Some(B)));

    fixture.tracking.forget(QUERY, 1).expect("forget");
    assert_eq!(synced(&fixture, "acct"), (0, None));
}

fn unread_batch(position: i64, unread: &[&str], settled: &[&str]) -> RemoteBatch {
    let owned = |ids: &[&str]| ids.iter().map(|id| id.to_string()).collect();
    RemoteBatch {
        space_id: "space-a".into(),
        feed_position: position,
        unread: owned(unread),
        settled: owned(settled),
        ..RemoteBatch::default()
    }
}

fn unread(fixture: &Fixture) -> Vec<String> {
    fixture.tracking.unread(None, 100).expect("unread")
}

#[test]
fn a_batch_keeps_its_unread_records_with_the_position() {
    let fixture = Fixture::enabled();
    let first = unread_batch(3, &["c", "a", "b"], &[]);
    fixture.tracking.apply(&first).expect("apply");
    let second = unread_batch(5, &["d", "a"], &["b", "never"]);
    fixture.tracking.apply(&second).expect("apply");

    assert_eq!(unread(&fixture), ["a", "c", "d"]);
    let piece = |after| fixture.tracking.unread(after, 2).expect("piece");
    assert_eq!(piece(None), ["a", "c"]);
    assert_eq!(piece(Some("c")), ["d"]);
    assert_eq!(piece(Some("d")), Vec::<String>::new());

    let reopened = fixture.reopen().change_tracking().expect("tracking");
    assert_eq!(reopened.unread(None, 100).expect("unread"), ["a", "c", "d"]);

    let both = unread_batch(6, &["a"], &["a"]);
    fixture.tracking.apply(&both).expect("apply");
    assert_eq!(
        unread(&fixture),
        ["a", "c", "d"],
        "in doubt it is asked again"
    );
}

#[test]
fn a_batch_that_fails_on_its_unread_records_applies_nothing() {
    let fixture = Fixture::enabled();
    fixture.sql(
        "CREATE TRIGGER refuse BEFORE INSERT ON syn_unread BEGIN SELECT RAISE(ABORT, 'no'); END",
    );
    let batch = RemoteBatch {
        operations: vec![put("q", 1, query_content("a", "b"))],
        ..unread_batch(3, &["a"], &[])
    };

    fixture.tracking.apply(&batch).expect_err("refused");

    assert_eq!(fixture.tracking.rows(QUERY).expect("rows"), Vec::new());
    assert_eq!(fixture.tracking.feed_position().expect("position"), 0);
}

fn first_sync_done(fixture: &Fixture) -> Vec<(SyncCollection, bool)> {
    fixture
        .tracking
        .enabled()
        .expect("enabled")
        .into_iter()
        .map(|kind| (kind.collection, kind.first_sync_done))
        .collect()
}

fn finish(fixture: &Fixture, position: i64, collection: SyncCollection) {
    let batch = RemoteBatch {
        space_id: "space-a".into(),
        feed_position: position,
        first_sync_done: vec![collection],
        ..RemoteBatch::default()
    };
    fixture.tracking.apply(&batch).expect("finish");
}

#[test]
fn a_first_sync_is_finished_only_when_a_batch_says_so() {
    let fixture = Fixture::new();
    fixture
        .tracking
        .enable("space-a", QUERY, 0)
        .expect("enable");
    fixture.apply(9, vec![]).expect("apply");
    finish(&fixture, 9, QUERY);
    fixture
        .tracking
        .enable("space-a", SNIPPET, 0)
        .expect("enable");
    assert_eq!(first_sync_done(&fixture), [(QUERY, true), (SNIPPET, false)]);

    let below = put("s", 1, super::apply::snippet_content("n", "one", "b"));
    fixture.apply(2, vec![below]).expect("below the position");
    assert_eq!(first_sync_done(&fixture), [(QUERY, true), (SNIPPET, false)]);
    finish(&fixture, 4, SNIPPET);

    assert_eq!(first_sync_done(&fixture), [(QUERY, true), (SNIPPET, true)]);
    assert_eq!(fixture.tracking.feed_position().expect("position"), 9);
    let reopened = fixture.reopen().change_tracking().expect("tracking");
    assert!(
        reopened
            .enabled()
            .expect("enabled")
            .iter()
            .all(|kind| kind.first_sync_done)
    );
}

#[test]
fn forgetting_and_turning_off_take_back_the_first_sync() {
    let fixture = Fixture::enabled();
    finish(&fixture, 1, QUERY);
    finish(&fixture, 1, SNIPPET);

    fixture.tracking.forget(QUERY, 1).expect("forget");
    assert_eq!(first_sync_done(&fixture), [(QUERY, false), (SNIPPET, true)]);

    fixture.tracking.disable(SNIPPET).expect("disable");
    fixture
        .tracking
        .enable("space-a", SNIPPET, 1)
        .expect("enable");
    assert_eq!(
        first_sync_done(&fixture),
        [(QUERY, false), (SNIPPET, false)]
    );
}

#[test]
fn a_first_sync_of_a_kind_that_is_off_cannot_end() {
    let fixture = Fixture::new();
    fixture
        .tracking
        .enable("space-a", QUERY, 0)
        .expect("enable");
    let batch = RemoteBatch {
        space_id: "space-a".into(),
        feed_position: 3,
        operations: vec![put("q", 1, query_content("a", "b"))],
        first_sync_done: vec![SNIPPET],
        ..RemoteBatch::default()
    };

    let error = fixture.tracking.apply(&batch);

    assert!(
        matches!(error, Err(StorageError::TrackingOff { .. })),
        "{error:?}"
    );
    assert_eq!(fixture.tracking.feed_position().expect("position"), 0);
    assert_eq!(fixture.tracking.rows(QUERY).expect("rows"), Vec::new());
}

fn sent(change: PendingChange, version: i64, digest: Option<Digest>) -> SentChange {
    SentChange {
        change,
        version,
        digest,
    }
}

/// Three queries synced at version 1 and then: `current` edited, `later` edited
/// and `gone` deleted, all three in one saved commit.
fn three_sent(fixture: &Fixture) -> i64 {
    for id in ["current", "later", "gone"] {
        insert(fixture, id);
    }
    fixture.settle();
    edit(fixture, "current", "two");
    edit(fixture, "later", "two");
    remove(fixture, "gone");

    fixture
        .tracking
        .save_sent(
            "the commit",
            &[
                sent(change_of(fixture, "current"), 2, Some(A)),
                sent(change_of(fixture, "later"), 2, Some(B)),
                sent(change_of(fixture, "gone"), 2, None),
            ],
        )
        .expect("save")
}

#[test]
fn a_sent_commit_survives_a_restart_and_settles_change_by_change() {
    let fixture = Fixture::enabled();
    let id = three_sent(&fixture);
    edit(&fixture, "later", "three");

    let reopened = fixture.reopen().change_tracking().expect("tracking");
    assert_eq!(
        reopened.sent().expect("sent"),
        [SentCommit {
            id,
            commit: "the commit".into()
        }]
    );
    reopened.settle_sent(id).expect("settle");

    assert_eq!(
        fixture.marked(),
        vec![change(QUERY, "later", false)],
        "only the edited one stays"
    );
    assert_eq!(synced(&fixture, "current"), (2, Some(A)));
    assert_eq!(synced(&fixture, "later"), (2, Some(B)));
    assert_eq!(synced(&fixture, "gone"), (2, None));
    assert_eq!(reopened.sent().expect("sent"), []);
    reopened.settle_sent(id).expect("settling again");
}

#[test]
fn a_change_of_an_ended_life_is_skipped_without_failing_the_others() {
    let fixture = Fixture::enabled();
    insert(&fixture, "q");
    fixture.snippet();
    let changes = fixture
        .pending()
        .into_iter()
        .map(|change| sent(change, 7, Some(A)))
        .collect::<Vec<_>>();
    let id = fixture
        .tracking
        .save_sent("commit", &changes)
        .expect("save");
    fixture.tracking.forget(QUERY, 1).expect("forget");

    fixture.tracking.settle_sent(id).expect("settle");

    assert_eq!(synced(&fixture, "q"), (0, None));
    assert_eq!(fixture.marked(), vec![change(QUERY, "q", false)]);
    assert_eq!(
        fixture.count("SELECT synced_version FROM syn_records WHERE collection = 'snippet'"),
        7
    );
    assert_eq!(fixture.tracking.sent().expect("sent"), []);
}

#[test]
fn a_dropped_commit_changes_no_state() {
    let fixture = Fixture::enabled();
    let id = three_sent(&fixture);
    let other = fixture
        .tracking
        .save_sent("other", &[])
        .expect("a commit of the preferences alone");
    let pending = fixture.pending();

    fixture.tracking.drop_sent(id).expect("drop");

    assert_eq!(fixture.pending(), pending);
    assert_eq!(
        fixture.tracking.sent().expect("sent"),
        [SentCommit {
            id: other,
            commit: "other".into()
        }]
    );
}

#[test]
fn a_settlement_that_fails_changes_nothing() {
    let fixture = Fixture::enabled();
    let id = three_sent(&fixture);
    let pending = fixture.pending();
    fixture.sql(
        "CREATE TRIGGER refuse BEFORE DELETE ON syn_sent BEGIN SELECT RAISE(ABORT, 'no'); END",
    );

    fixture.tracking.settle_sent(id).expect_err("refused");

    assert_eq!(fixture.pending(), pending);
    assert_eq!(fixture.tracking.sent().expect("sent").len(), 1);
}

#[test]
fn a_commit_is_not_saved_while_tracking_is_off_and_is_gone_with_it() {
    let fixture = Fixture::new();
    let off = fixture.tracking.save_sent("commit", &[]);
    assert!(
        matches!(off, Err(StorageError::TrackingOff { .. })),
        "{off:?}"
    );

    fixture.enable("space-a").expect("enable");
    three_sent(&fixture);
    let batch = unread_batch(3, &["a"], &[]);
    fixture.tracking.apply(&batch).expect("apply");
    for collection in SyncCollection::ALL {
        fixture.tracking.disable(collection).expect("disable");
    }
    assert_eq!(fixture.tracking_objects(), 0);
    assert_eq!(fixture.tracking.sent().expect("sent"), []);

    fixture.enable("space-a").expect("enable");
    assert_eq!(fixture.tracking.sent().expect("sent"), []);
    assert_eq!(unread(&fixture), Vec::<String>::new());
}

fn preferences(fixture: &Fixture) -> Option<PreferencesState> {
    fixture.tracking.preferences().expect("preferences")
}

fn generations(fixture: &Fixture) -> Vec<(SyncCollection, i64)> {
    fixture
        .tracking
        .enabled()
        .expect("enabled")
        .into_iter()
        .map(|kind| (kind.collection, kind.generation))
        .collect()
}

#[test]
fn a_choice_is_saved_with_the_preferences_record() {
    let fixture = Fixture::enabled();
    fixture.apply(9, vec![]).expect("apply");
    assert_eq!(preferences(&fixture), None);

    fixture
        .tracking
        .choose(
            "space-a",
            &[
                KindChoice::Forget {
                    collection: QUERY,
                    generation: 1,
                },
                KindChoice::Disable {
                    collection: SNIPPET,
                },
            ],
            Some(PREFERENCES),
        )
        .expect("choose");

    assert_eq!(generations(&fixture), [(QUERY, 1)]);
    let reopened = fixture.reopen().change_tracking().expect("tracking");
    assert_eq!(
        reopened.preferences().expect("preferences"),
        Some(PREFERENCES)
    );

    let older = PreferencesState {
        version: 3,
        digest: B,
    };
    fixture
        .tracking
        .choose("space-a", &[], Some(older))
        .expect("older");
    assert_eq!(preferences(&fixture), Some(PREFERENCES));
}

#[test]
fn a_choice_and_its_record_are_saved_together_or_not_at_all() {
    let fixture = Fixture::enabled();
    let disable = KindChoice::Disable {
        collection: SNIPPET,
    };
    let other_generation = KindChoice::Enable {
        collection: QUERY,
        generation: 2,
    };

    let error = fixture
        .tracking
        .choose("space-a", &[disable, other_generation], Some(PREFERENCES));
    assert!(error.is_err(), "{error:?}");
    let other_space = fixture
        .tracking
        .choose("space-b", &[disable], Some(PREFERENCES));
    assert!(
        matches!(other_space, Err(StorageError::TrackingSpaceMismatch { .. })),
        "{other_space:?}"
    );

    fixture.sql(
        "CREATE TRIGGER refuse BEFORE UPDATE OF preferences_version ON syn_meta
         BEGIN SELECT RAISE(ABORT, 'no'); END",
    );
    fixture
        .tracking
        .choose("space-a", &[disable], Some(PREFERENCES))
        .expect_err("refused");

    assert_eq!(generations(&fixture), [(QUERY, 0), (SNIPPET, 0)]);
    assert_eq!(preferences(&fixture), None);
}

#[test]
fn a_choice_that_swaps_the_only_kind_keeps_what_is_known() {
    let fixture = Fixture::new();
    fixture
        .tracking
        .enable("space-a", QUERY, 0)
        .expect("enable");
    fixture.apply(9, vec![]).expect("apply");

    let choices = [
        KindChoice::Disable { collection: QUERY },
        KindChoice::Enable {
            collection: SNIPPET,
            generation: 1,
        },
    ];
    fixture
        .tracking
        .choose("space-a", &choices, Some(PREFERENCES))
        .expect("choose");

    assert_eq!(generations(&fixture), [(SNIPPET, 1)]);
    assert_eq!(fixture.tracking.feed_position().expect("position"), 9);
    assert_eq!(preferences(&fixture), Some(PREFERENCES));
}

#[test]
fn a_choice_that_turns_everything_off_leaves_nothing() {
    let fixture = Fixture::enabled();

    let choices = SyncCollection::ALL.map(|collection| KindChoice::Disable { collection });
    fixture
        .tracking
        .choose("space-a", &choices, Some(PREFERENCES))
        .expect("choose");

    assert_eq!(fixture.tracking_objects(), 0);
    assert_eq!(preferences(&fixture), None);
}

#[test]
fn enabling_with_another_generation_is_an_error() {
    let fixture = Fixture::enabled();
    let query = fixture.query();
    let pending = fixture.pending();

    let error = fixture.tracking.enable("space-a", QUERY, 1);

    assert_eq!(
        error.expect_err("refused").to_string(),
        "saved_sql_query is synced with generation 0, not 1"
    );
    assert_eq!(generations(&fixture), [(QUERY, 0), (SNIPPET, 0)]);
    assert_eq!(fixture.pending(), pending);
    assert_eq!(synced(&fixture, &query.id), (0, None));
}

#[test]
fn a_sent_commit_of_an_upload_settles_on_an_upgraded_database() {
    let fixture = Fixture::new();
    fixture.sql(
        "CREATE TABLE syn_meta (
             id INTEGER NOT NULL PRIMARY KEY CHECK (id = 1),
             space_id TEXT NOT NULL,
             applying_remote INTEGER NOT NULL DEFAULT 0);
         CREATE TABLE syn_records (
             space_id TEXT NOT NULL, collection TEXT NOT NULL, record_id TEXT NOT NULL,
             synced_version INTEGER NOT NULL DEFAULT 0, dirty INTEGER NOT NULL,
             deleted INTEGER NOT NULL, change_counter INTEGER NOT NULL,
             PRIMARY KEY (space_id, collection, record_id));
         INSERT INTO syn_meta (id, space_id) VALUES (1, 'space-a');",
    );
    let _reopened = fixture.reopen();

    fixture
        .apply(1, vec![upload("q", 1, query_content("a", "b"))])
        .expect("apply");
    let id = fixture
        .tracking
        .save_sent("commit", &[sent(change_of(&fixture, "q"), 2, Some(A))])
        .expect("save");
    fixture.tracking.settle_sent(id).expect("settle");
    let batch = unread_batch(2, &["a"], &[]);
    fixture.tracking.apply(&batch).expect("unread");
    finish(&fixture, 2, QUERY);
    fixture
        .tracking
        .choose("space-a", &[], Some(PREFERENCES))
        .expect("preferences");

    assert_eq!(synced(&fixture, "q"), (2, Some(A)));
    assert_eq!(unread(&fixture), ["a"]);
    assert_eq!(preferences(&fixture), Some(PREFERENCES));
}
