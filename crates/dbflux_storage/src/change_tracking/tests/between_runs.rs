//! What the engine keeps between two runs: digests, unread records, first
//! syncs, sent commits and the preferences record.

use super::apply::{put, query_content, rename, upload};
use super::*;

const A: Digest = [1; 32];
const B: Digest = [2; 32];
const C: Digest = [3; 32];

fn account_preferences() -> PreferencesState {
    PreferencesState {
        version: 4,
        digest: A,
        body: "body".into(),
    }
}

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
        .snapshot(&[])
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

fn generation_of(fixture: &Fixture, collection: SyncCollection) -> i64 {
    generations(fixture)
        .into_iter()
        .find(|(kind, _)| *kind == collection)
        .map_or(0, |(_, generation)| generation)
}

fn finish(fixture: &Fixture, position: i64, collection: SyncCollection) {
    let batch = RemoteBatch {
        space_id: "space-a".into(),
        feed_position: position,
        first_sync_done: vec![(collection, generation_of(fixture, collection))],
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
        first_sync_done: vec![(SNIPPET, 0)],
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
    for collection in SyncCollection::FIRST {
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
            Some(account_preferences()),
        )
        .expect("choose");

    assert_eq!(generations(&fixture), [(QUERY, 1)]);
    let reopened = fixture.reopen().change_tracking().expect("tracking");
    assert_eq!(
        reopened.preferences().expect("preferences"),
        Some(account_preferences())
    );

    let older = PreferencesState {
        version: 3,
        digest: B,
        body: "older".into(),
    };
    fixture
        .tracking
        .choose("space-a", &[], Some(older))
        .expect("older");
    assert_eq!(preferences(&fixture), Some(account_preferences()));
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

    let error = fixture.tracking.choose(
        "space-a",
        &[disable, other_generation],
        Some(account_preferences()),
    );
    assert!(error.is_err(), "{error:?}");
    let other_space = fixture
        .tracking
        .choose("space-b", &[disable], Some(account_preferences()));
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
        .choose("space-a", &[disable], Some(account_preferences()))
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
        .choose("space-a", &choices, Some(account_preferences()))
        .expect("choose");

    assert_eq!(generations(&fixture), [(SNIPPET, 1)]);
    assert_eq!(fixture.tracking.feed_position().expect("position"), 9);
    assert_eq!(preferences(&fixture), Some(account_preferences()));
}

#[test]
fn a_choice_that_turns_everything_off_leaves_nothing() {
    let fixture = Fixture::enabled();

    let choices = SyncCollection::FIRST.map(|collection| KindChoice::Disable { collection });
    fixture
        .tracking
        .choose("space-a", &choices, Some(account_preferences()))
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
        .choose("space-a", &[], Some(account_preferences()))
        .expect("preferences");

    assert_eq!(synced(&fixture, "q"), (2, Some(A)));
    assert_eq!(unread(&fixture), ["a"]);
    assert_eq!(preferences(&fixture), Some(account_preferences()));
}

#[test]
fn a_choice_record_of_its_own_is_saved_apart_from_the_shared_one() {
    let fixture = Fixture::enabled();
    let shared = PreferencesState {
        version: 2,
        digest: [1; 32],
        body: "shared".into(),
    };
    let own = |version, digest, body: &str| PreferenceRecord {
        record_id: "sync:dream".into(),
        state: PreferencesState {
            version,
            digest: [digest; 32],
            body: body.into(),
        },
    };
    fixture
        .tracking
        .choose("space-a", &[], Some(shared.clone()))
        .expect("shared");
    fixture
        .tracking
        .choose_records("space-a", &[], &[own(3, 2, "own")], &[])
        .expect("own");

    assert_eq!(
        fixture.tracking.preferences().expect("shared"),
        Some(shared.clone())
    );
    assert_eq!(
        fixture.tracking.preference("sync:dream").expect("own"),
        Some(own(3, 2, "own").state)
    );
    let reopened = fixture.reopen().change_tracking().expect("tracking");
    assert_eq!(reopened.preferences().expect("shared"), Some(shared));
    assert_eq!(
        reopened.preference("sync:dream").expect("own"),
        Some(own(3, 2, "own").state)
    );

    // Older and equal versions never replace it.
    fixture
        .tracking
        .choose_records("space-a", &[], &[own(2, 9, "older")], &[])
        .expect("older");
    assert_eq!(
        fixture.tracking.preference("sync:dream").expect("own"),
        Some(own(3, 2, "own").state)
    );
    let stale = fixture
        .tracking
        .choose_records(
            "space-a",
            &[KindChoice::Disable { collection: QUERY }],
            &[own(1, 9, "stale")],
            &[],
        )
        .expect_err("stale");
    assert!(
        matches!(stale, StorageError::StaleRemoteVersion { ref id, version: 1, .. } if id == "sync:dream"),
        "{stale:?}"
    );
    assert_eq!(generations(&fixture), [(QUERY, 0), (SNIPPET, 0)]);
}

#[test]
fn choice_records_are_saved_together_with_the_choices_and_go_with_the_last_kind() {
    let fixture = Fixture::enabled();
    let own = PreferenceRecord {
        record_id: "sync:dream".into(),
        state: PreferencesState {
            version: 1,
            digest: [1; 32],
            body: "own".into(),
        },
    };
    // The first later kind moves the database to format 3 in this transaction.
    fixture
        .tracking
        .choose_records("space-a", &[], &[own], &[])
        .expect("save");
    fixture.sql(
        "CREATE TRIGGER refuse BEFORE INSERT ON syn_preferences
         BEGIN SELECT RAISE(ABORT, 'no'); END",
    );
    let another = PreferenceRecord {
        record_id: "sync:other".into(),
        state: PreferencesState {
            version: 1,
            digest: [2; 32],
            body: "other".into(),
        },
    };
    let refused = fixture.tracking.choose_records(
        "space-a",
        &[KindChoice::Disable {
            collection: SNIPPET,
        }],
        std::slice::from_ref(&another),
        &[],
    );
    assert!(refused.is_err());
    assert_eq!(generations(&fixture), [(QUERY, 0), (SNIPPET, 0)]);
    assert_eq!(
        fixture.tracking.preference("sync:other").expect("other"),
        None
    );

    fixture.sql("DROP TRIGGER refuse");
    let choices = SyncCollection::FIRST.map(|collection| KindChoice::Disable { collection });
    fixture
        .tracking
        .choose("space-a", &choices, None)
        .expect("off");
    assert_eq!(fixture.tracking_objects(), 0);
    assert_eq!(
        fixture.tracking.preference("sync:dream").expect("off"),
        None
    );
}

#[test]
fn a_late_settlement_or_drop_never_reaches_a_later_commit() {
    let fixture = Fixture::enabled();
    insert(&fixture, "q");
    let save = |name: &str| {
        let change = sent(change_of(&fixture, "q"), 2, Some(A));
        fixture.tracking.save_sent(name, &[change]).expect("save")
    };
    let later_is_untouched = |later: i64, case: &str| {
        let open = fixture.tracking.sent().expect("sent");
        assert_eq!(open.len(), 1, "{case}");
        assert_eq!(open[0].id, later, "{case}");
        assert_eq!(synced(&fixture, "q"), (0, None), "{case}");
    };

    let settled = save("settled elsewhere");
    fixture.tracking.drop_sent(settled).expect("drop");
    let later = save("after a drop");
    fixture.tracking.settle_sent(settled).expect("late settle");
    fixture.tracking.drop_sent(settled).expect("late drop");
    later_is_untouched(later, "after a drop");

    for collection in SyncCollection::FIRST {
        fixture.tracking.disable(collection).expect("disable");
    }
    fixture.enable("space-a").expect("enable");
    let again = save("after everything was off");
    fixture.tracking.settle_sent(later).expect("late settle");
    fixture.tracking.drop_sent(later).expect("late drop");
    later_is_untouched(again, "after everything was off");
}

#[test]
fn sent_commits_are_listed_in_the_order_they_were_saved() {
    let fixture = Fixture::enabled();
    let save = |name: &str| fixture.tracking.save_sent(name, &[]).expect("save");
    let names = ["0", "1", "2", "3", "4", "5", "6", "7"];
    let ids = names.map(save);
    fixture.tracking.drop_sent(ids[3]).expect("drop");
    save("8");

    let listed: Vec<String> = fixture
        .tracking
        .sent()
        .expect("sent")
        .into_iter()
        .map(|sent| sent.commit)
        .collect();

    assert_eq!(listed, ["0", "1", "2", "4", "5", "6", "7", "8"]);
}

#[test]
fn the_end_of_a_first_sync_of_another_generation_is_refused() {
    let fixture = Fixture::enabled();
    let batch = RemoteBatch {
        space_id: "space-a".into(),
        feed_position: 9,
        operations: vec![put("q", 1, query_content("a", "b"))],
        first_sync_done: vec![(SNIPPET, 0), (QUERY, 0)],
        ..RemoteBatch::default()
    };
    fixture.tracking.forget(QUERY, 1).expect("forget");

    let error = fixture.tracking.apply(&batch);

    assert!(
        matches!(
            error,
            Err(StorageError::TrackingGenerationMismatch {
                enabled: 1,
                requested: 0,
                ..
            })
        ),
        "{error:?}"
    );
    assert_eq!(
        first_sync_done(&fixture),
        [(QUERY, false), (SNIPPET, false)]
    );
    assert_eq!(fixture.tracking.rows(QUERY).expect("rows"), Vec::new());
    assert_eq!(fixture.tracking.feed_position().expect("position"), 0);
}

#[test]
fn a_choice_of_an_older_record_is_refused() {
    let fixture = Fixture::enabled();
    fixture
        .tracking
        .choose("space-a", &[], Some(account_preferences()))
        .expect("save");
    let older = PreferencesState {
        version: 3,
        digest: B,
        body: "older".into(),
    };
    let disable = KindChoice::Disable {
        collection: SNIPPET,
    };

    let error = fixture.tracking.choose("space-a", &[disable], Some(older));

    assert!(
        matches!(
            error,
            Err(StorageError::StaleRemoteVersion {
                version: 3,
                applied: 4,
                ..
            })
        ),
        "{error:?}"
    );
    assert_eq!(generations(&fixture), [(QUERY, 0), (SNIPPET, 0)]);
    fixture
        .tracking
        .choose("space-a", &[disable], Some(account_preferences()))
        .expect("the same version");
    assert_eq!(generations(&fixture), [(QUERY, 0)]);
}

#[test]
fn a_choice_cannot_forget_a_kind_that_is_off() {
    let forget = KindChoice::Forget {
        collection: SNIPPET,
        generation: 2,
    };
    let enable = KindChoice::Enable {
        collection: QUERY,
        generation: 0,
    };
    for on in [false, true] {
        let fixture = Fixture::new();
        if on {
            fixture
                .tracking
                .enable("space-a", QUERY, 0)
                .expect("enable");
        }

        let error =
            fixture
                .tracking
                .choose("space-a", &[enable, forget], Some(account_preferences()));

        assert!(
            matches!(
                error,
                Err(StorageError::TrackingOff {
                    collection: "snippet"
                })
            ),
            "{error:?}"
        );
        assert_eq!(generations(&fixture).len(), usize::from(on));
        assert_eq!(preferences(&fixture), None);
    }
}

#[test]
fn a_commit_with_a_change_of_an_ended_life_is_not_saved() {
    for disable in [false, true] {
        let fixture = Fixture::enabled();
        insert(&fixture, "q");
        fixture.snippet();
        let changes: Vec<_> = fixture
            .pending()
            .into_iter()
            .rev()
            .map(|change| sent(change, 1, Some(A)))
            .collect();
        if disable {
            fixture.tracking.disable(QUERY).expect("disable");
        } else {
            fixture.tracking.forget(QUERY, 1).expect("forget");
        }

        let error = fixture.tracking.save_sent("commit", &changes);

        assert!(
            matches!(&error, Err(StorageError::StaleChange { id, .. }) if id == "q"),
            "{error:?}"
        );
        assert_eq!(fixture.tracking.sent().expect("sent"), []);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM syn_sent_changes"), 0);
    }
}

#[test]
fn settling_and_dropping_leave_nothing_of_the_commit() {
    let fixture = Fixture::enabled();
    let settled = three_sent(&fixture);
    edit(&fixture, "current", "three");
    let dropped = fixture
        .tracking
        .save_sent("other", &[sent(change_of(&fixture, "current"), 3, Some(C))])
        .expect("save");
    let left = "SELECT COUNT(*) FROM syn_sent_changes";

    fixture.tracking.settle_sent(settled).expect("settle");
    assert_eq!(fixture.count(left), 1);
    fixture.tracking.drop_sent(dropped).expect("drop");
    assert_eq!(fixture.count(left), 0);
}

#[test]
fn the_same_version_again_brings_its_digest() {
    let fixture = Fixture::enabled();
    insert(&fixture, "q");
    let read = change_of(&fixture, "q");
    fixture
        .tracking
        .mark_synced(&read, 2, Some(A))
        .expect("first answer");
    fixture
        .tracking
        .mark_synced(&read, 2, Some(B))
        .expect("the same version");
    assert_eq!(synced(&fixture, "q"), (2, Some(B)));

    fixture
        .apply(1, vec![put_with("q", 2, C, false)])
        .expect("put");
    assert_eq!(synced(&fixture, "q"), (2, Some(C)));
    fixture.apply(2, vec![delete_of("q", 2)]).expect("delete");
    assert_eq!(synced(&fixture, "q"), (2, None));

    for digest in [A, B] {
        let saved = PreferencesState {
            version: 4,
            digest,
            body: "again".into(),
        };
        fixture
            .tracking
            .choose("space-a", &[], Some(saved.clone()))
            .expect("save");
        assert_eq!(preferences(&fixture), Some(saved));
    }
}

/// Another process can drop the deletion of an item that never went up while
/// the commit that made it is on its way.
#[test]
fn an_answer_for_a_record_that_changed_since_leaves_it_pending_also_once_it_was_clean() {
    let fixture = Fixture::enabled();
    insert(&fixture, "q");
    let made = change_of(&fixture, "q");
    fixture.sql("DELETE FROM st_saved_queries WHERE id = 'q'");
    fixture
        .tracking
        .mark_synced(&change_of(&fixture, "q"), 0, None)
        .expect("dropped");
    assert_eq!(fixture.pending(), []);

    fixture
        .tracking
        .mark_synced(&made, 1, Some(A))
        .expect("answer");

    let change = change_of(&fixture, "q");
    assert!(change.deleted);
    assert_eq!(synced(&fixture, "q"), (1, Some(A)));
}

#[test]
fn only_what_others_write_changes_the_number_of_the_database() {
    let fixture = Fixture::enabled();
    let number = || fixture.tracking.data_version().expect("number");
    let start = number();

    fixture.settle();
    assert_eq!(number(), start, "what tracking writes itself");

    insert(&fixture, "from-elsewhere");
    let after = number();
    assert_ne!(after, start);
    assert_eq!(number(), after);
}

fn renaming(id: &str, from: &str, to: &str) -> QueryRename {
    QueryRename {
        id: id.into(),
        from: from.into(),
        to: to.into(),
    }
}

fn query_names(fixture: &Fixture) -> Vec<String> {
    fixture
        .tracking
        .rows(QUERY)
        .expect("rows")
        .into_iter()
        .filter_map(|record| match record.content {
            RecordContent::SavedSqlQuery(query) => Some(query.name),
            RecordContent::Snippet(_) | RecordContent::SshTunnel(_) => None,
        })
        .collect()
}

/// While the gate of the interface is closed too, as the engine writes.
#[test]
fn a_choice_renames_what_still_has_the_name_and_records_it() {
    let fixture = Fixture::new();
    let kept = fixture.query();
    let renamed = fixture.query();
    fixture.runtime.sync_gate().set(GateState::Closed {
        reason: crate::sync_gate::GateReason::Offline,
        open_kinds: Vec::new(),
    });

    fixture
        .tracking
        .choose_records(
            "space-a",
            &[KindChoice::Enable {
                collection: QUERY,
                generation: 0,
            }],
            &[],
            &[
                renaming(&renamed.id, "name", "name (desk)"),
                renaming(&kept.id, "another", "another (desk)"),
                renaming("gone", "name", "name (desk)"),
            ],
        )
        .expect("choose");

    let mut names = query_names(&fixture);
    names.sort();
    assert_eq!(names, ["name", "name (desk)"]);
    let pending: Vec<String> = fixture
        .pending()
        .into_iter()
        .map(|change| change.record_id)
        .collect();
    assert!(pending.contains(&renamed.id), "{pending:?}");
}

#[test]
fn a_rename_that_fails_leaves_the_names_and_the_kinds_as_they_were() {
    let fixture = Fixture::new();
    let query = fixture.query();
    fixture.sql(
        "CREATE TRIGGER refuses BEFORE UPDATE OF name ON st_saved_queries
         BEGIN SELECT RAISE(ABORT, 'refused'); END",
    );

    let written = fixture.tracking.choose_records(
        "space-a",
        &[KindChoice::Enable {
            collection: QUERY,
            generation: 0,
        }],
        &[],
        &[renaming(&query.id, "name", "name (desk)")],
    );

    assert!(written.is_err());
    assert_eq!(query_names(&fixture), ["name"]);
    assert_eq!(generations(&fixture), []);
}

#[test]
fn a_rename_prints_no_name() {
    let printed = format!("{:?}", renaming("q1", "salaries", "salaries (desk)"));

    assert!(!printed.contains("salaries"), "{printed}");
    assert!(printed.contains("q1"), "{printed}");
}

/// What the database and its log hold on disk.
fn on_disk(path: &std::path::Path) -> Vec<u8> {
    let mut bytes = std::fs::read(path).expect("database");
    let mut log = path.to_path_buf().into_os_string();
    log.push("-wal");
    bytes.extend(std::fs::read(log).unwrap_or_default());
    bytes
}

fn found(bytes: &[u8], what: &str) -> usize {
    bytes
        .windows(what.len())
        .filter(|at| *at == what.as_bytes())
        .count()
}

fn delete_queries(fixture: &Fixture, ids: Vec<String>) {
    fixture
        .tracking
        .apply(&RemoteBatch {
            space_id: "space-a".into(),
            operations: ids
                .into_iter()
                .map(|id| RemoteOp::Delete {
                    collection: QUERY,
                    id,
                    version: 2,
                })
                .collect(),
            resolved: fixture.pending(),
            ..RemoteBatch::default()
        })
        .expect("deleted");
}

/// Rows of different sizes, inserted out of order, some kept: a delete alone
/// leaves copies of them inside pages.
#[test]
fn what_is_erased_is_left_nowhere_in_the_database_files() {
    for (total, kept, edited) in [
        (400_usize, 80_usize, false),
        (400, 80, true),
        (400, 0, false),
        (400, 1, false),
        (100, 1, false),
        (40, 1, false),
        (40, 8, false),
    ] {
        let fixture = Fixture::enabled();
        let id = |n: usize| {
            let kind = if n < kept { "keep" } else { "gone" };
            format!("{:04}-{n}-{kind}", (n * 193) % total)
        };
        for n in 0..total {
            let kind = if n < kept { "keep" } else { "gone" };
            let pad = "x".repeat((n * 37) % 700);
            fixture.sql(&format!(
                "INSERT INTO st_saved_queries (id, name, sql) VALUES ('{}', 'n', 'zq-{kind}-old-{pad}')",
                id(n)
            ));
        }
        if edited {
            fixture.sql("UPDATE st_saved_queries SET sql = replace(sql, '-old-', '-new-longer-')");
            fixture.sql("UPDATE st_saved_queries SET sql = substr(sql, 1, 25)");
        }
        fixture.settle();
        delete_queries(&fixture, (kept..total).map(id).collect());

        fixture.tracking.erase_free_space().expect("erased");

        let left = found(&on_disk(fixture.runtime.dbflux_db_path()), "zq-gone");
        assert_eq!(left, 0, "{total} rows, {kept} kept, edited {edited}");
    }
}

#[test]
fn a_rewrite_that_fails_does_not_leave_the_log_full() {
    let fixture = Fixture::enabled();
    let pad = "x".repeat(100_000);
    fixture.sql(&format!(
        "INSERT INTO st_saved_queries (id, name, sql) VALUES ('q', 'n', '{pad}')"
    ));
    let mut log = fixture
        .runtime
        .dbflux_db_path()
        .to_path_buf()
        .into_os_string();
    log.push("-wal");
    let size = || std::fs::metadata(&log).expect("log").len();
    assert!(size() > 100_000);
    // Stands for a disk with no room: only the rewrite fails.
    fixture
        .tracking
        .conn
        .pragma_update(None, "query_only", 1)
        .expect("pragma");

    fixture.tracking.erase_free_space().expect_err("no rewrite");

    assert_eq!(size(), 0);
}

/// An earlier version of a row is in free space before anything is wiped.
#[test]
fn what_was_edited_away_is_erased_too() {
    let fixture = Fixture::enabled();
    fixture.sql("INSERT INTO st_saved_queries (id, name, sql) VALUES ('a', 'n', 'keep')");
    fixture.sql(
        "INSERT INTO st_saved_queries (id, name, sql) VALUES ('b', 'n', 'zq-first-version of it')",
    );
    fixture.sql("UPDATE st_saved_queries SET sql = 'short' WHERE id = 'b'");
    fixture.settle();
    delete_queries(&fixture, vec!["b".into()]);

    fixture.tracking.erase_free_space().expect("erased");

    let bytes = on_disk(fixture.runtime.dbflux_db_path());
    assert_eq!(found(&bytes, "zq-first-version"), 0);
}

#[test]
fn a_reader_fails_the_erasing_quickly_and_it_can_be_tried_again() {
    let fixture = Fixture::enabled();
    fixture.sql(
        "INSERT INTO st_saved_queries (id, name, sql) VALUES ('a', 'n', 'keep'), ('b', 'n', 'zq-gone')",
    );
    fixture.settle();
    let reader = fixture.runtime.change_tracking().expect("reader");
    reader.hold_read().expect("held");
    delete_queries(&fixture, vec!["b".into()]);
    let busy_timeout = || {
        fixture
            .tracking
            .conn
            .query_row("PRAGMA busy_timeout", [], |row| row.get::<_, i64>(0))
            .expect("pragma")
    };
    let before = busy_timeout();
    let started = std::time::Instant::now();

    let erased = fixture.tracking.erase_free_space();

    assert!(erased.is_err());
    // The write lock is not held for the wait of other writes.
    assert!(started.elapsed() < std::time::Duration::from_secs(2));
    assert_eq!(busy_timeout(), before);
    drop(reader);
    fixture.tracking.erase_free_space().expect("erased");
    let bytes = on_disk(fixture.runtime.dbflux_db_path());
    assert_eq!(found(&bytes, "zq-gone"), 0);
}

#[test]
fn the_space_is_told_while_tracking_is_on() {
    let fixture = Fixture::new();
    assert_eq!(fixture.tracking.space_id().expect("space"), None);

    fixture.enable("space-a").expect("enable");

    let space = fixture.tracking.space_id().expect("space");
    assert_eq!(space.as_deref(), Some("space-a"));
}
