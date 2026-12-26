use super::*;

#[derive(Debug, Clone, Copy)]
enum Here {
    NoItem,
    /// A delete mark that is synced.
    Gone,
    Clean,
    Edited,
    /// Edited and back to the synced content.
    Back,
    Deleted,
    NeverSynced,
    /// Made and deleted before it ever went up.
    DeletedNew,
}

#[derive(Debug, Clone, Copy)]
enum Feed {
    LastSynced,
    AsHere,
    Different,
    Deletion,
    NotNewer,
}

/// The item under the id afterwards, its copy, whether the id is pending, and
/// the operations.
type Outcome = (
    Option<&'static str>,
    Option<&'static str>,
    bool,
    &'static str,
);

const HERE: [Here; 8] = [
    Here::NoItem,
    Here::Gone,
    Here::Clean,
    Here::Edited,
    Here::Back,
    Here::Deleted,
    Here::NeverSynced,
    Here::DeletedNew,
];

const FEED: [Feed; 5] = [
    Feed::LastSynced,
    Feed::AsHere,
    Feed::Different,
    Feed::Deletion,
    Feed::NotNewer,
];

/// One row for each of `HERE`, one column for each of `FEED`. The content last
/// synced is `a`, an edit makes it `b`, another device writes `c`.
#[rustfmt::skip]
const TABLE: [[Outcome; 5]; 8] = {
    const N: Option<&str> = None;
    const A: Option<&str> = Some("a");
    const B: Option<&str> = Some("b");
    const C: Option<&str> = Some("c");
    [
        // NoItem: nothing was synced, so every version is newer.
        [(A, N, false, "put"), (A, N, false, "put"), (C, N, false, "put"), (N, N, false, ""), (C, N, false, "put")],
        // Gone
        [(A, N, false, "put"), (A, N, false, "put"), (C, N, false, "put"), (N, N, false, "raise"), (N, N, false, "")],
        // Clean
        [(A, N, false, "raise"), (A, N, false, "raise"), (C, N, false, "put"), (N, N, false, "delete"), (A, N, false, "")],
        // Edited
        [(B, N, true, "raise"), (B, N, false, "put"), (C, B, false, "add put"), (B, N, true, "raise"), (B, N, true, "")],
        // Back
        [(A, N, true, "raise"), (A, N, true, "raise"), (C, N, false, "put"), (N, N, false, "delete"), (A, N, true, "")],
        // Deleted
        [(N, N, true, "raise"), (N, N, true, "raise"), (C, N, false, "put"), (N, N, false, "delete"), (N, N, true, "")],
        // NeverSynced: any version is newer.
        [(A, N, false, "put"), (A, N, false, "put"), (C, A, false, "add put"), (A, N, true, "raise"), (C, A, false, "add put")],
        // DeletedNew: any version is newer.
        [(A, N, false, "put"), (A, N, false, "put"), (C, N, false, "put"), (N, N, false, "delete"), (C, N, false, "put")],
    ]
};

fn here(state: Here) -> Device {
    let device = Device::on();
    let synced = || device.synced("x", 2, query_content("n", "a"));

    match state {
        Here::NoItem => {}
        Here::Gone => {
            synced();
            device.apply(&RemoteBatch {
                space_id: SPACE.into(),
                operations: vec![RemoteOp::Delete {
                    collection: QUERY,
                    id: "x".into(),
                    version: 2,
                }],
                ..RemoteBatch::default()
            });
        }
        Here::Clean => synced(),
        Here::Edited => {
            synced();
            device.set_sql("x", "b");
        }
        Here::Back => {
            synced();
            device.set_sql("x", "b");
            device.set_sql("x", "a");
        }
        Here::Deleted => {
            synced();
            device.delete_query("x");
        }
        Here::NeverSynced => device.query("x", "n", "a"),
        Here::DeletedNew => {
            device.query("x", "n", "a");
            device.delete_query("x");
        }
    }

    device
}

fn feed(state: Here, column: Feed) -> Record {
    let as_here = if matches!(state, Here::Edited) {
        "b"
    } else {
        "a"
    };
    let content = |sql: &str, version| record("x", version, &query_body("n", sql));

    match column {
        Feed::LastSynced => content("a", 3),
        Feed::AsHere => content(as_here, 3),
        Feed::Different => content("c", 3),
        Feed::Deletion => tombstone(QUERY, "x", 3),
        Feed::NotNewer => content("c", 2),
    }
}

fn labels(batch: &RemoteBatch) -> String {
    let mut labels: Vec<&str> = batch
        .operations
        .iter()
        .map(|operation| match operation {
            RemoteOp::Put { .. } => "put",
            RemoteOp::Delete { .. } => "delete",
            RemoteOp::Rename { .. } => "rename",
            RemoteOp::Add { .. } => "add",
            RemoteOp::Raise { .. } => "raise",
            RemoteOp::RenameBuiltIn { .. } => "built-in",
        })
        .collect();
    labels.sort_unstable();
    labels.join(" ")
}

#[test]
fn every_state_here_against_every_incoming_version() {
    let mut failures = Vec::new();

    for (state, row) in HERE.into_iter().zip(TABLE) {
        for (column, expected) in FEED.into_iter().zip(row) {
            let mut device = here(state);
            let incoming = [feed(state, column)];
            let plan = device.pull(&incoming);

            let mut queries = device.queries();
            let item = queries.remove("x").map(|(_, sql)| sql);
            let copy = queries.into_values().next().map(|(name, sql)| {
                assert_eq!(name, "n (laptop)");
                sql
            });
            let seen = (
                item.as_deref(),
                copy.as_deref(),
                device.dirty(QUERY, "x"),
                labels(&plan.batch),
            );
            let expected = (expected.0, expected.1, expected.2, expected.3.to_string());
            if seen != expected {
                failures.push(format!("{state:?} x {column:?}: {seen:?} != {expected:?}"));
            }

            let again = device.plan_of(&incoming, &[], 7);
            if !again.batch.operations.is_empty() {
                failures.push(format!("{state:?} x {column:?}: not idempotent"));
            }
        }
    }

    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn a_raise_moves_the_version_to_the_incoming_one_and_keeps_the_edit() {
    let mut device = here(Here::Edited);
    device.pull(&[record("x", 9, &query_body("n", "a"))]);

    let pending = device.snapshot().pending;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].synced_version, 9);
}

#[test]
fn a_deletion_under_an_edit_is_the_version_the_edit_goes_up_over() {
    let mut device = here(Here::Edited);
    device.pull(&[tombstone(QUERY, "x", 3)]);

    let pending = device.snapshot().pending;
    assert_eq!((pending[0].synced_version, pending[0].digest), (3, None));

    // A rotation of that tombstone is not a deletion of the edit.
    let plan = device.pull(&[tombstone(QUERY, "x", 4)]);
    assert_eq!(labels(&plan.batch), "raise");
    assert_eq!(device.queries()["x"].1, "b");
}

#[test]
fn content_over_an_edit_on_top_of_a_deletion_is_a_conflict() {
    let mut device = here(Here::Edited);
    device.pull(&[tombstone(QUERY, "x", 3)]);

    device.pull(&[record("x", 4, &query_body("n", "c"))]);

    assert_eq!(device.queries()["x"].1, "c");
    assert_eq!(device.queries()["laptop-1"].1, "b");
}

#[test]
fn a_delete_mark_of_the_snapshot_is_the_state_of_an_item_that_is_gone() {
    let mut device = here(Here::Gone);
    let marks = device.snapshot().delete_marks;
    assert_eq!((marks[0].record_id.as_str(), marks[0].version), ("x", 2));

    let old = device.plan_of(&[feed(Here::Gone, Feed::NotNewer)], &[], 7);
    assert_eq!(labels(&old.batch), "");

    let again = device.plan_of(&[feed(Here::Gone, Feed::Deletion)], &[], 7);
    assert_eq!(labels(&again.batch), "raise");
}
