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

    let error = fixture.tracking.mark_synced(&pushed[0], 1);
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

    let error = fixture.tracking.mark_synced(&pushed[0], 4);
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

    let error = fixture.tracking.mark_synced(&pushed[0], 4);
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
                for settle in [Settle::Acknowledge, Settle::Resolve] {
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
    for collection in SyncCollection::ALL {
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

    let (mut on, mut stale) = (true, false);
    for (index, step) in order.iter().enumerate() {
        match step {
            Step::Edit => {
                edit(fixture, &format!("edit {index}"));
                stale |= on;
            }
            Step::Disable => {
                other.disable(QUERY).expect("disable");
                stale |= on;
                on = false;
            }
            Step::Enable => {
                other.enable("space-a", QUERY, 0).expect("enable");
                on = true;
            }
            Step::Forget => {
                other.forget(QUERY, 0).expect("forget");
                stale |= on;
            }
        }
    }
    other
        .enable("space-a", QUERY, 0)
        .expect("enable at the end");

    let settled = match settle {
        Settle::Acknowledge => {
            fixture.tracking.mark_synced(&read[0], 1).is_ok() && fixture.pending().is_empty()
        }
        Settle::Resolve => fixture
            .resolve(
                1,
                vec![put("q", 1, query_content("remote", "remote"))],
                read,
            )
            .is_ok(),
    };

    assert_eq!(settled, !stale, "{case}");
}

thread_local! {
    static BETWEEN_READS: RefCell<Option<rusqlite::Connection>> = const { RefCell::new(None) };
    static READS: Cell<u32> = const { Cell::new(0) };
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
        writer
            .execute_batch("UPDATE st_saved_queries SET sql = 'two'")
            .expect("edit between the reads");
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
    let snapshot = fixture.tracking.snapshot().expect("snapshot");
    fixture
        .tracking
        .conn
        .trace_v2(TraceEventCodes::empty(), None::<fn(TraceEvent<'_>)>)
        .expect("untrace");

    assert_eq!(READS.get(), 2);
    fixture
        .tracking
        .mark_synced(&snapshot.pending[0], 1)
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

    let error = fixture.tracking.mark_synced(&pushed[0], 1);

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
