#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use super::*;
use crate::repositories::snp_snippets::{SnippetDraft, SnippetError, SnippetRecord, SnippetRepo};
use crate::repositories::state::saved_queries::{SavedQueriesRepository, SavedQueryDto};
use crate::test_support;
use crate::{ChangeTracking, StorageRuntime};

const QUERY: SyncCollection = SyncCollection::SavedSqlQuery;
const SNIPPET: SyncCollection = SyncCollection::Snippet;

struct Fixture {
    queries: SavedQueriesRepository,
    snippets: SnippetRepo,
    tracking: ChangeTracking,
    gate: SyncGate,
    /// Last, so that the other connections are closed before it goes.
    runtime: StorageRuntime,
}

impl Fixture {
    fn new() -> Self {
        let runtime = StorageRuntime::in_memory().expect("runtime");

        Self {
            queries: runtime.saved_queries(),
            snippets: runtime.shared_repositories().expect("repos").snippets,
            tracking: runtime.change_tracking().expect("tracking"),
            gate: runtime.sync_gate(),
            runtime,
        }
    }

    fn track(&self, collection: SyncCollection) {
        self.tracking
            .enable("space", collection, 0)
            .expect("enable");
    }

    fn close(&self, reason: GateReason) {
        self.gate.set(GateState::Closed {
            reason,
            open_kinds: Vec::new(),
        });
    }

    fn query(&self) -> SavedQueryDto {
        let dto = SavedQueryDto::new("name".into(), "SELECT 1".into(), None);
        self.queries.insert(&dto).expect("insert");
        self.queries.get(&dto.id).expect("get").expect("row")
    }

    fn snippet(&self, prefix: &str) -> SnippetRecord {
        self.snippets.insert(&draft(prefix)).expect("insert")
    }

    fn built_in(&self) -> SnippetRecord {
        self.snippets
            .list_all()
            .expect("list")
            .into_iter()
            .find(|snippet| snippet.builtin_key.is_some())
            .expect("built-in")
    }

    /// The two tables and what tracking recorded of them.
    fn stored(&self) -> String {
        format!(
            "{:?}\n{:?}\n{:?}",
            self.queries.all().expect("queries"),
            self.snippets.list_all().expect("snippets"),
            self.tracking.snapshot(&[]).expect("snapshot").pending,
        )
    }
}

fn draft(prefix: &str) -> SnippetDraft {
    SnippetDraft {
        name: prefix.into(),
        prefix: prefix.into(),
        language: "sql".into(),
        body: "SELECT 1".into(),
    }
}

fn refused<T: std::fmt::Debug>(result: Result<T, StorageError>) -> GateReason {
    match result {
        Err(StorageError::SyncGateClosed { reason }) => reason,
        other => panic!("not refused: {other:?}"),
    }
}

fn refused_snippet<T: std::fmt::Debug>(result: Result<T, SnippetError>) -> GateReason {
    match result {
        Err(SnippetError::Storage(StorageError::SyncGateClosed { reason })) => reason,
        other => panic!("not refused: {other:?}"),
    }
}

fn every_query_write_works(fixture: &Fixture) {
    let queries = &fixture.queries;
    let row = fixture.query();

    queries.rename(&row.id, "renamed").expect("rename");
    queries.set_sql(&row.id, "SELECT 2").expect("sql");
    queries.set_favorite(&row.id, true).expect("favorite");
    queries.touch(&row.id).expect("touch");
    let read = queries.get(&row.id).expect("get").expect("row");
    queries.update(&read).expect("update");
    let read = queries.get(&row.id).expect("get").expect("row");
    let mut next = read.clone();
    next.name = "again".into();
    assert!(queries.update_if_unchanged(&read, &next).expect("update"));
    queries.delete(&row.id).expect("delete");
    queries.clear().expect("clear");
    assert!(queries.all().expect("all").is_empty());
}

fn every_snippet_write_works(fixture: &Fixture) {
    let snippets = &fixture.snippets;
    let row = fixture.snippet("own");

    let updated = snippets.update(&row.id, &draft("own2")).expect("update");
    snippets
        .update_if_unchanged(&updated, &draft("own3"))
        .expect("update");
    assert!(snippets.delete(&row.id).expect("delete"));
    assert!(!snippets.delete(&row.id).expect("delete a gone one"));
}

#[test]
fn every_write_is_as_before_while_nothing_is_tracked() {
    let fixture = Fixture::new();
    assert_eq!(
        fixture.gate.state().closes(QUERY),
        Some(GateReason::NotStarted)
    );

    every_query_write_works(&fixture);
    every_snippet_write_works(&fixture);
}

#[test]
fn a_closed_gate_refuses_every_write_of_a_tracked_saved_query() {
    let fixture = Fixture::new();
    let row = fixture.query();
    fixture.track(QUERY);
    fixture.close(GateReason::Offline);
    let before = fixture.stored();
    let queries = &fixture.queries;
    let new = SavedQueryDto::new("new".into(), "SELECT 2".into(), None);
    let mut next = row.clone();
    next.name = "other".into();
    let offline = GateReason::Offline;

    assert_eq!(refused(queries.insert(&new)), offline);
    assert_eq!(refused(queries.rename(&row.id, "other")), offline);
    assert_eq!(refused(queries.set_sql(&row.id, "SELECT 2")), offline);
    assert_eq!(refused(queries.set_favorite(&row.id, true)), offline);
    assert_eq!(refused(queries.update(&next)), offline);
    assert_eq!(refused(queries.update_if_unchanged(&row, &next)), offline);
    assert_eq!(refused(queries.delete(&row.id)), offline);
    assert_eq!(refused(queries.clear()), offline);
    assert_eq!(fixture.stored(), before);
}

#[test]
fn a_closed_gate_refuses_every_write_of_a_tracked_snippet() {
    let fixture = Fixture::new();
    let row = fixture.snippet("own");
    fixture.track(SNIPPET);
    fixture.close(GateReason::ReadOnlyAccount);
    let before = fixture.stored();
    let snippets = &fixture.snippets;
    let account = GateReason::ReadOnlyAccount;

    assert_eq!(refused_snippet(snippets.insert(&draft("new"))), account);
    assert_eq!(
        refused_snippet(snippets.update(&row.id, &draft("other"))),
        account
    );
    assert_eq!(
        refused_snippet(snippets.update_if_unchanged(&row, &draft("other"))),
        account
    );
    assert_eq!(refused_snippet(snippets.delete(&row.id)), account);
    assert_eq!(fixture.stored(), before);
}

#[test]
fn the_date_of_use_folders_and_built_in_snippets_are_not_asked() {
    let fixture = Fixture::new();
    let row = fixture.query();
    fixture.track(QUERY);
    fixture.track(SNIPPET);
    fixture.close(GateReason::Stopped);
    let built_in = fixture.built_in();

    fixture.queries.touch(&row.id).expect("touch");
    fixture
        .queries
        .create_folder(
            &crate::repositories::state::saved_queries::SavedQueryFolderDto {
                id: "folder".into(),
                parent_id: None,
                name: "f".into(),
                position: 0,
                created_at: String::new(),
                updated_at: String::new(),
            },
        )
        .expect("create folder");
    fixture
        .queries
        .delete_folder("folder")
        .expect("delete folder");

    let edited = fixture
        .snippets
        .update(&built_in.id, &draft("mine"))
        .expect("update a built-in");
    fixture
        .snippets
        .update_if_unchanged(&edited, &draft("mine2"))
        .expect("update a built-in");
    assert!(fixture.snippets.delete(&built_in.id).expect("delete"));
    assert!(matches!(
        fixture.snippets.update("missing", &draft("x")),
        Err(SnippetError::NotFound(_))
    ));
    assert!(!fixture.snippets.delete("missing").expect("delete"));
}

#[test]
fn only_the_tracked_kind_is_refused() {
    let fixture = Fixture::new();
    fixture.track(SNIPPET);
    every_query_write_works(&fixture);
    refused_snippet(fixture.snippets.insert(&draft("new")));

    let fixture = Fixture::new();
    fixture.track(QUERY);
    every_snippet_write_works(&fixture);
    refused(fixture.queries.clear());
}

#[test]
fn a_kind_that_another_process_turned_off_is_edited_again() {
    let fixture = Fixture::new();
    fixture.track(QUERY);
    fixture.track(SNIPPET);
    refused(fixture.queries.clear());

    fixture.tracking.disable(QUERY).expect("disable");

    every_query_write_works(&fixture);
    refused_snippet(fixture.snippets.insert(&draft("new")));
}

#[test]
fn an_open_gate_writes_and_the_write_is_tracked() {
    let fixture = Fixture::new();
    fixture.track(QUERY);
    fixture.track(SNIPPET);
    fixture.gate.set(GateState::Open);

    let query = fixture.query();
    let snippet = fixture.snippet("own");

    let pending: Vec<_> = fixture
        .tracking
        .snapshot(&[])
        .expect("snapshot")
        .pending
        .into_iter()
        .map(|change| change.record_id)
        .collect();
    assert_eq!(pending, [query.id, snippet.id]);
}

#[test]
fn a_kind_the_gate_leaves_open_is_edited_while_the_other_is_refused() {
    let fixture = Fixture::new();
    fixture.track(QUERY);
    fixture.track(SNIPPET);
    fixture.gate.set(GateState::Closed {
        reason: GateReason::Offline,
        open_kinds: vec![QUERY],
    });

    every_query_write_works(&fixture);
    refused_snippet(fixture.snippets.insert(&draft("new")));
}

/// What cannot be read is taken as tracked, and the gate decides.
#[test]
fn tables_of_a_newer_build_count_as_tracked() {
    let fixture = Fixture::new();
    fixture.track(SNIPPET);
    test_support::execute_batch(&fixture.runtime, "UPDATE syn_meta SET format = 99")
        .expect("newer");

    assert_eq!(refused(fixture.queries.clear()), GateReason::NotStarted);
    refused_snippet(fixture.snippets.insert(&draft("new")));

    fixture.gate.set(GateState::Open);
    every_query_write_works(&fixture);
    every_snippet_write_works(&fixture);
}

#[test]
fn a_refused_write_leaves_the_connection_out_of_a_transaction() {
    let fixture = Fixture::new();
    let row = fixture.query();
    fixture.track(QUERY);
    refused(fixture.queries.rename(&row.id, "other"));

    fixture.queries.touch(&row.id).expect("touch");
    let other = fixture.runtime.open_dbflux_db().expect("second connection");
    other
        .execute_batch("BEGIN IMMEDIATE; COMMIT")
        .expect("nobody holds the write lock");
}

/// Turns saved queries on in a transaction that commits after `write` started.
fn while_another_process_enables_saved_queries<T>(
    fixture: &Fixture,
    write: impl FnOnce() -> T,
) -> T {
    let other = fixture.runtime.open_dbflux_db().expect("second connection");
    let (locked, wait) = mpsc::channel();
    let writer = std::thread::spawn(move || {
        other
            .execute_batch(
                "BEGIN IMMEDIATE;
                 INSERT INTO syn_kinds (collection, generation, life)
                     VALUES ('saved_sql_query', 0, 1);",
            )
            .expect("enable");
        locked.send(()).expect("send");
        std::thread::sleep(Duration::from_millis(300));
        other.execute_batch("COMMIT").expect("commit");
    });
    wait.recv().expect("locked");

    let result = write();
    writer.join().expect("writer");
    result
}

#[test]
fn the_check_of_a_saved_query_and_its_write_are_one_transaction() {
    let fixture = Fixture::new();
    fixture.track(SNIPPET);
    let dto = SavedQueryDto::new("new".into(), "SELECT 1".into(), None);

    let result =
        while_another_process_enables_saved_queries(&fixture, || fixture.queries.insert(&dto));

    refused(result);
    assert!(fixture.queries.all().expect("rows").is_empty());
}

#[test]
fn the_check_of_a_snippet_and_its_write_are_one_transaction() {
    let fixture = Fixture::new();
    fixture.track(QUERY);
    let other = fixture.runtime.open_dbflux_db().expect("second connection");
    let (locked, wait) = mpsc::channel();
    let writer = std::thread::spawn(move || {
        other
            .execute_batch(
                "BEGIN IMMEDIATE;
                 INSERT INTO syn_kinds (collection, generation, life) VALUES ('snippet', 0, 1);",
            )
            .expect("enable");
        locked.send(()).expect("send");
        std::thread::sleep(Duration::from_millis(300));
        other.execute_batch("COMMIT").expect("commit");
    });
    wait.recv().expect("locked");

    let before = fixture.snippets.list_all().expect("rows");
    let result = fixture.snippets.insert(&draft("new"));
    writer.join().expect("writer");

    refused_snippet(result);
    assert_eq!(fixture.snippets.list_all().expect("rows"), before);
}

#[test]
fn a_watcher_is_told_of_each_change_and_reads_it() {
    let fixture = Fixture::new();
    let seen = Arc::new(AtomicUsize::new(0));
    let counter = seen.clone();
    let gate = fixture.gate.clone();
    fixture.runtime.sync_gate().watch(move || {
        // Reading inside the call must not wait for the call to end.
        let open = gate.state() == GateState::Open;
        counter.fetch_add(if open { 100 } else { 1 }, Ordering::SeqCst);
    });

    fixture.close(GateReason::NotStarted);
    assert_eq!(seen.load(Ordering::SeqCst), 0, "nothing changed");
    fixture.close(GateReason::OtherProcess);
    assert_eq!(seen.load(Ordering::SeqCst), 1);
    fixture.gate.set(GateState::Open);
    fixture.gate.set(GateState::Open);
    assert_eq!(seen.load(Ordering::SeqCst), 101);
}

/// The person reads this text in the notice of a write that failed.
#[test]
fn a_write_while_the_database_is_locked_names_the_database() {
    let fixture = Fixture::new();
    fixture
        .runtime
        .dbflux_db()
        .busy_timeout(Duration::ZERO)
        .expect("no wait");
    let _lock =
        test_support::ExclusiveWriteLock::hold(fixture.runtime.dbflux_db_path()).expect("lock");

    let error = fixture.queries.rename("any", "other").expect_err("locked");

    assert_eq!(
        error.to_string(),
        "storage sqlite error for dbflux.db: database is locked"
    );
}
