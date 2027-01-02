//! What a change read earlier may still settle or overwrite.

use rusqlite::trace::{TraceEvent, TraceEventCodes};
use std::cell::{Cell, RefCell};

use super::apply::{put, query_content};
use super::*;

fn insert(fixture: &Fixture, sql: &str) {
    fixture.sql(&format!(
        "INSERT INTO st_saved_queries (id, name, sql) VALUES ('q', 'q', '{sql}')"
    ));
}

fn edit(fixture: &Fixture, sql: &str) {
    fixture.sql(&format!(
        "UPDATE st_saved_queries SET sql = '{sql}' WHERE id = 'q'"
    ));
}

#[test]
fn an_acknowledgement_from_before_off_and_on_does_not_settle_a_newer_edit() {
    let fixture = Fixture::enabled();
    insert(&fixture, "one");
    let pushed = fixture.pending();

    fixture.tracking.disable(QUERY).expect("disable");
    edit(&fixture, "two");
    fixture
        .tracking
        .enable("space-a", QUERY, 1)
        .expect("enable");

    let error = fixture.tracking.mark_synced(&pushed[0], 1, None);
    assert!(error.is_err(), "{error:?}");
    assert_eq!(fixture.pending().len(), 1);
}

#[test]
fn a_resolution_from_before_off_and_on_does_not_overwrite_a_newer_edit() {
    let fixture = Fixture::enabled();
    insert(&fixture, "one");
    let read = fixture.pending();

    fixture.tracking.disable(QUERY).expect("disable");
    edit(&fixture, "two");
    fixture
        .tracking
        .enable("space-a", QUERY, 1)
        .expect("enable");

    let error = fixture.resolve(
        5,
        vec![put("q", 2, query_content("remote", "remote"))],
        read,
    );
    assert!(
        matches!(error, Err(StorageError::UnsyncedChange { .. })),
        "{error:?}"
    );
}

#[test]
fn an_acknowledgement_from_before_forgetting_settles_nothing() {
    let fixture = Fixture::enabled();
    insert(&fixture, "one");
    let pushed = fixture.pending();

    fixture.tracking.forget(QUERY, 1).expect("forget");

    let error = fixture.tracking.mark_synced(&pushed[0], 4, None);
    assert!(error.is_err(), "{error:?}");
    assert_eq!(fixture.pending()[0].synced_version, 0);
}

#[test]
fn an_acknowledged_delete_from_before_forgetting_does_not_settle_a_new_row() {
    let fixture = Fixture::enabled();
    insert(&fixture, "one");
    fixture.sql("DELETE FROM st_saved_queries");
    let pushed = fixture.pending();

    fixture.tracking.forget(QUERY, 1).expect("forget");
    insert(&fixture, "two");
    edit(&fixture, "three");

    let error = fixture.tracking.mark_synced(&pushed[0], 4, None);
    assert!(error.is_err(), "{error:?}");
    assert_eq!(fixture.pending().len(), 1);
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Step {
    Edit,
    Disable,
    Enable,
    Forget,
}

#[derive(Debug, Clone, Copy)]
enum Settle {
    Acknowledge,
    Resolve,
    /// Saved before the steps as a sent commit, and known to be stored after.
    Stored,
}

const STEPS: [Step; 4] = [Step::Edit, Step::Disable, Step::Enable, Step::Forget];

/// Every sequence of at most `length` steps.
fn orders(length: usize) -> Vec<Vec<Step>> {
    let mut all: Vec<Vec<Step>> = vec![Vec::new()];
    let mut last = all.clone();
    for _ in 0..length {
        last = last
            .iter()
            .flat_map(|order| {
                STEPS.map(|step| order.iter().copied().chain([step]).collect::<Vec<_>>())
            })
            .collect();
        all.extend_from_slice(last.as_slice());
    }
    all
}

/// Every order of up to three steps between a read and what uses it, on the
/// reading connection and on a second one, with one kind tracked and with two.
/// The generation given is always the same.
#[test]
fn a_change_read_earlier_settles_only_in_the_life_and_state_it_was_read_in() {
    let fixture = Fixture::new();
    let second = fixture
        .runtime
        .change_tracking()
        .expect("second connection");

    for two_connections in [false, true] {
        let other = if two_connections {
            &second
        } else {
            &fixture.tracking
        };

        for both_kinds in [false, true] {
            for order in orders(3) {
                for settle in [Settle::Acknowledge, Settle::Resolve, Settle::Stored] {
                    let case = format!(
                        "{order:?} then {settle:?}, second connection {two_connections}, \
                         both kinds {both_kinds}"
                    );
                    play(&fixture, other, &order, settle, both_kinds, &case);
                }
            }
        }
    }
}

fn play(
    fixture: &Fixture,
    other: &ChangeTracking,
    order: &[Step],
    settle: Settle,
    both_kinds: bool,
    case: &str,
) {
    for collection in SyncCollection::FIRST {
        fixture.tracking.disable(collection).expect("reset");
    }
    fixture.sql("DELETE FROM st_saved_queries");
    insert(fixture, "one");
    fixture
        .tracking
        .enable("space-a", QUERY, 0)
        .expect("enable");
    if both_kinds {
        fixture
            .tracking
            .enable("space-a", SNIPPET, 0)
            .expect("enable");
    }
    let read = fixture.pending();
    let sent = matches!(settle, Settle::Stored).then(|| {
        let change = SentChange {
            change: read[0].clone(),
            version: 1,
            digest: Some([1; 32]),
        };
        fixture
            .tracking
            .save_sent("commit", &[change])
            .expect("save")
    });

    let (mut on, mut stale, mut ended) = (true, false, false);
    for (index, step) in order.iter().enumerate() {
        match step {
            Step::Edit => {
                edit(fixture, &format!("edit {index}"));
                stale |= on;
            }
            Step::Disable => {
                other.disable(QUERY).expect("disable");
                stale |= on;
                ended |= on;
                on = false;
            }
            Step::Enable => {
                other.enable("space-a", QUERY, 0).expect("enable");
                on = true;
            }
            Step::Forget => {
                other.forget(QUERY, 0).expect("forget");
                stale |= on;
                ended |= on;
            }
        }
    }
    other
        .enable("space-a", QUERY, 0)
        .expect("enable at the end");

    let settled = match settle {
        Settle::Acknowledge => {
            fixture.tracking.mark_synced(&read[0], 1, None).is_ok() && fixture.pending().is_empty()
        }
        Settle::Resolve => fixture
            .resolve(
                1,
                vec![put("q", 1, query_content("remote", "remote"))],
                read,
            )
            .is_ok(),
        Settle::Stored => {
            other
                .settle_sent(sent.expect("saved"))
                .expect("settle the commit");

            let expected = if ended { (0, None) } else { (1, Some([1; 32])) };
            let state = fixture.state(QUERY, "q");
            assert_eq!((state.synced_version, state.digest), expected, "{case}");
            !fixture
                .pending()
                .iter()
                .any(|change| change.record_id == "q")
        }
    };

    assert_eq!(settled, !stale, "{case}");
}

thread_local! {
    static BETWEEN_READS: RefCell<Option<rusqlite::Connection>> = const { RefCell::new(None) };
    static READS: Cell<u32> = const { Cell::new(0) };
    /// rusqlite swallows a panic of the callback, so the test checks this.
    static EDITED: RefCell<Option<rusqlite::Result<()>>> = const { RefCell::new(None) };
}

fn edit_before_the_second_read(event: TraceEvent<'_>) {
    let TraceEvent::Stmt(_, sql) = event else {
        return;
    };
    if !sql.contains("FROM st_saved_queries") && !sql.contains("FROM syn_records") {
        return;
    }

    READS.set(READS.get() + 1);
    if READS.get() == 2
        && let Some(writer) = BETWEEN_READS.take()
    {
        EDITED.set(Some(
            writer.execute_batch("UPDATE st_saved_queries SET sql = 'two'"),
        ));
    }
}

#[test]
fn an_edit_between_the_reads_of_a_snapshot_is_not_acknowledged() {
    let mut fixture = Fixture::new();
    fixture
        .tracking
        .enable("space-a", QUERY, 0)
        .expect("enable");
    insert(&fixture, "one");
    BETWEEN_READS.set(Some(fixture.runtime.open_dbflux_db().expect("writer")));

    fixture
        .tracking
        .conn
        .trace_v2(
            TraceEventCodes::SQLITE_TRACE_STMT,
            Some(edit_before_the_second_read),
        )
        .expect("trace");
    let snapshot = fixture.tracking.snapshot(&[]).expect("snapshot");
    fixture
        .tracking
        .conn
        .trace_v2(TraceEventCodes::empty(), None::<fn(TraceEvent<'_>)>)
        .expect("untrace");

    assert_eq!(READS.get(), 3);
    EDITED
        .take()
        .expect("the edit ran")
        .expect("edit between the reads");
    fixture
        .tracking
        .mark_synced(&snapshot.pending[0], 1, None)
        .expect("acknowledge");
    assert_eq!(snapshot.items.len(), 1);
    assert_eq!(
        fixture.pending().len(),
        1,
        "the edit that was not read goes up"
    );
}

/// Takes the item `q` away to another id and brings an item back under `q`, so
/// that its state looks as it did when `read` was taken, and then edits it.
fn leave_and_come_back(fixture: &Fixture, read: Vec<PendingChange>) {
    let content = || query_content("one", "one");
    fixture
        .resolve(
            1,
            vec![
                RemoteOp::Rename {
                    collection: QUERY,
                    from: "q".into(),
                    to: "acct".into(),
                },
                put("acct", 1, content()),
            ],
            read,
        )
        .expect("rename away");
    fixture
        .apply(2, vec![put("q", 1, content())])
        .expect("another item under the old id");
    edit(fixture, "two");
}

#[test]
fn an_acknowledgement_from_before_a_rename_does_not_settle_the_id_that_came_back() {
    let fixture = Fixture::enabled();
    insert(&fixture, "one");
    let pushed = fixture.pending();
    leave_and_come_back(&fixture, pushed.clone());

    let error = fixture.tracking.mark_synced(&pushed[0], 1, None);

    assert!(
        matches!(error, Err(StorageError::StaleChange { .. })),
        "{error:?}"
    );
    assert_eq!(fixture.pending().len(), 1);
}

#[test]
fn a_resolution_from_before_a_rename_does_not_overwrite_the_id_that_came_back() {
    let fixture = Fixture::enabled();
    insert(&fixture, "one");
    let read = fixture.pending();
    leave_and_come_back(&fixture, read.clone());

    let error = fixture.resolve(
        3,
        vec![put("q", 2, query_content("remote", "remote"))],
        read,
    );

    assert!(
        matches!(error, Err(StorageError::UnsyncedChange { .. })),
        "{error:?}"
    );
}

fn account_preferences() -> PreferencesState {
    PreferencesState {
        version: 1,
        digest: [7; 32],
        body: "body".into(),
    }
}

thread_local! {
    static TURN_OFF: RefCell<Option<ChangeTracking>> = const { RefCell::new(None) };
    static STATEMENTS_BEFORE: Cell<u32> = const { Cell::new(0) };
    // SQLite swallows a panic of the callback, so the test looks at this.
    static TURNED_OFF: RefCell<Option<Result<(), StorageError>>> = const { RefCell::new(None) };
}

fn turn_off_when_due(_: TraceEvent<'_>) {
    if let Some(left) = STATEMENTS_BEFORE.get().checked_sub(1) {
        STATEMENTS_BEFORE.set(left);
    } else if let Some(other) = TURN_OFF.take() {
        TURNED_OFF.set(Some(
            SyncCollection::FIRST
                .into_iter()
                .try_for_each(|collection| other.disable(collection)),
        ));
    }
}

/// Runs `read` once for each statement it issues, with a second connection
/// turning the last kind off just before that statement. What it gives has to
/// be what was there before or what is there after, never an error.
fn turn_off_during<T: PartialEq + std::fmt::Debug>(
    read: impl Fn(&ChangeTracking) -> Result<T, StorageError>,
) {
    let mut fixture = Fixture::new();
    fixture.query();

    for statements in 0.. {
        fixture.enable("space-a").expect("enable");
        fixture.apply(7, Vec::new()).expect("position");
        fixture.tracking.save_sent("commit", &[]).expect("sent");
        fixture
            .tracking
            .choose("space-a", &[], Some(account_preferences()))
            .expect("preferences");
        fixture.sql("INSERT INTO syn_unread (record_id) VALUES ('r')");
        let before = read(&fixture.tracking).expect("before");

        STATEMENTS_BEFORE.set(statements);
        TURN_OFF.set(Some(fixture.runtime.change_tracking().expect("second")));
        fixture
            .tracking
            .conn
            .trace_v2(TraceEventCodes::SQLITE_TRACE_STMT, Some(turn_off_when_due))
            .expect("trace");
        let during = read(&fixture.tracking);
        fixture
            .tracking
            .conn
            .trace_v2(TraceEventCodes::empty(), None::<fn(TraceEvent<'_>)>)
            .expect("untrace");

        if TURN_OFF.take().is_some() {
            assert!(statements > 0, "the read issued no statement");
            break;
        }
        TURNED_OFF
            .take()
            .expect("tracking was turned off")
            .expect("turn off");
        let after = read(&fixture.tracking).expect("after");
        let during = during
            .unwrap_or_else(|error| panic!("turned off before statement {statements}: {error}"));
        assert!(
            during == before || during == after,
            "turned off before statement {statements}: {during:?}"
        );
    }
}

/// Opening a `StorageRuntime` checks the tracking tables with this.
#[test]
fn opening_survives_tracking_turned_off_between_its_reads() {
    turn_off_during(|tracking| restore_triggers(&tracking.conn));
}

#[test]
fn the_enabled_kinds_are_read_at_one_moment() {
    turn_off_during(ChangeTracking::enabled);
}

#[test]
fn a_state_is_read_at_one_moment() {
    turn_off_during(|tracking| {
        let id: String = tracking
            .conn
            .query_row("SELECT id FROM st_saved_queries", [], |row| row.get(0))?;
        tracking.state(QUERY, &id)
    });
}

#[test]
fn the_feed_position_is_read_at_one_moment() {
    turn_off_during(ChangeTracking::feed_position);
}

#[test]
fn a_snapshot_and_the_rows_are_read_at_one_moment() {
    turn_off_during(|tracking| tracking.snapshot(&[]));
    turn_off_during(|tracking| tracking.snapshot(&SyncCollection::FIRST));
    turn_off_during(|tracking| tracking.rows(QUERY));
}

#[test]
fn what_is_kept_between_runs_is_read_at_one_moment() {
    turn_off_during(|tracking| tracking.unread(None, 9));
    turn_off_during(ChangeTracking::sent);
    turn_off_during(ChangeTracking::preferences);
}

#[test]
fn an_acknowledgement_from_before_a_snippet_was_built_in_does_not_settle_it() {
    let fixture = Fixture::enabled();
    let (id, _) = fixture.snippet();
    let read = fixture.pending();

    fixture.sql(&format!(
        "UPDATE snp_snippets SET builtin_key = 'sql.mine' WHERE id = '{id}';
         UPDATE snp_snippets SET builtin_key = NULL, body = 'two' WHERE id = '{id}'"
    ));
    let error = fixture.tracking.mark_synced(&read[0], 1, None);

    assert!(
        matches!(error, Err(StorageError::StaleChange { .. })),
        "{error:?}"
    );
    assert_eq!(fixture.pending().len(), 1);
    fixture.settle();
    assert_eq!(fixture.pending(), Vec::new());
}

fn rename_built_in_before_it_is_read(event: TraceEvent<'_>) {
    if let TraceEvent::Stmt(_, sql) = event
        && sql.contains("builtin_key IS NOT NULL")
        && let Some(writer) = BETWEEN_READS.take()
    {
        EDITED.set(Some(writer.execute_batch(
            "UPDATE snp_snippets SET prefix = 'moved' WHERE prefix = 'sel' AND language = 'sql'",
        )));
    }
}

#[test]
fn the_built_in_prefixes_of_a_snapshot_are_of_the_moment_of_its_items() {
    let mut fixture = Fixture::enabled();
    fixture.snippet();
    BETWEEN_READS.set(Some(fixture.runtime.open_dbflux_db().expect("writer")));

    fixture
        .tracking
        .conn
        .trace_v2(
            TraceEventCodes::SQLITE_TRACE_STMT,
            Some(rename_built_in_before_it_is_read),
        )
        .expect("trace");
    let snapshot = fixture.tracking.snapshot(&[]).expect("snapshot");
    fixture
        .tracking
        .conn
        .trace_v2(TraceEventCodes::empty(), None::<fn(TraceEvent<'_>)>)
        .expect("untrace");

    EDITED
        .take()
        .expect("the edit ran")
        .expect("edit between the reads");
    let prefix_of_built_in = |snapshot: Snapshot| {
        snapshot
            .built_ins
            .into_iter()
            .find(|built_in| built_in.id == BUILT_IN_ID)
            .map(|built_in| built_in.prefix)
    };
    assert_eq!(prefix_of_built_in(snapshot), Some("sel".into()));
    let later = fixture.tracking.snapshot(&[]).expect("snapshot");
    assert_eq!(prefix_of_built_in(later), Some("moved".into()));
}
