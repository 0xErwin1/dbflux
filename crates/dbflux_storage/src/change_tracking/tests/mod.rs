use super::collections::COLLECTIONS;
use super::*;

mod apply;
mod between_runs;
mod directions;
mod kinds;
mod lives;
mod needs;
mod raise;
mod references;
mod rename;
mod renames;
mod ssh_tunnels;
use crate::bootstrap::StorageRuntime;
use crate::migrations::{Migration, MigrationError, MigrationRegistry};
use crate::repositories::snp_snippets::{SnippetDraft, SnippetRepo};
use crate::repositories::state::saved_queries::{
    SavedQueriesRepository, SavedQueryDto, SavedQueryFolderDto,
};
use crate::sync_gate::{GateReason, GateState};
use crate::test_support;

const SNIPPET: SyncCollection = SyncCollection::Snippet;
const QUERY: SyncCollection = SyncCollection::SavedSqlQuery;
const BUILT_IN_ID: &str = "0196a000-0000-7000-8000-000000000001";

struct Fixture {
    tracking: ChangeTracking,
    snippets: SnippetRepo,
    queries: SavedQueriesRepository,
    /// Last, so that the other connections are closed when it removes its
    /// directory: Windows refuses to remove an open file.
    runtime: StorageRuntime,
}

impl Fixture {
    fn new() -> Self {
        let runtime = StorageRuntime::in_memory().expect("runtime");
        let tracking = runtime.change_tracking().expect("tracking");
        let snippets = runtime.shared_repositories().expect("repos").snippets;
        let queries = runtime.saved_queries();
        // As while sync runs: the closed gate has its own tests.
        runtime.sync_gate().set(GateState::Open);

        Self {
            runtime,
            tracking,
            snippets,
            queries,
        }
    }

    fn enabled() -> Self {
        let fixture = Self::new();
        fixture.enable("space-a").expect("enable");
        fixture
    }

    fn enable(&self, space: &str) -> Result<(), StorageError> {
        for collection in SyncCollection::FIRST {
            self.tracking.enable(space, collection, 0)?;
        }
        Ok(())
    }

    fn pending(&self) -> Vec<PendingChange> {
        self.tracking.pending().expect("pending")
    }

    /// `(collection, record_id, deleted)` of every pending change.
    fn marked(&self) -> Vec<(SyncCollection, String, bool)> {
        self.pending()
            .into_iter()
            .map(|change| (change.collection, change.record_id, change.deleted))
            .collect()
    }

    fn settle(&self) {
        for change in self.pending() {
            self.tracking
                .mark_synced(&change, change.synced_version + 1, None)
                .expect("mark synced");
        }
    }

    fn query(&self) -> SavedQueryDto {
        let dto = SavedQueryDto::new("name".into(), "SELECT 1".into(), None);
        self.queries.insert(&dto).expect("insert query");
        dto
    }

    fn snippet(&self) -> (String, SnippetDraft) {
        let draft = SnippetDraft {
            name: "name".into(),
            prefix: "pre".into(),
            language: "sql".into(),
            body: "SELECT 1".into(),
        };
        let record = self.snippets.insert(&draft).expect("insert snippet");
        (record.id, draft)
    }

    fn sql(&self, sql: &str) {
        test_support::execute_batch(&self.runtime, sql).expect("sql");
    }

    fn count(&self, sql: &str) -> i64 {
        test_support::query_i64(&self.runtime, sql, &[]).expect("count")
    }

    fn tracking_objects(&self) -> i64 {
        self.count("SELECT COUNT(*) FROM sqlite_master WHERE name GLOB 'syn_*'")
    }

    fn migrate(&self, migration: Rewrite) {
        let mut registry = MigrationRegistry::new();
        registry.register(migration);
        let conn = self.runtime.open_dbflux_db().expect("connection");
        crate::sqlite::set_foreign_keys(&conn, false).expect("foreign keys off");
        registry.run_all(&conn).expect("migrate");
    }

    fn reopen(&self) -> StorageRuntime {
        let runtime =
            StorageRuntime::for_path(self.runtime.dbflux_db_path().to_path_buf()).expect("reopen");
        runtime.sync_gate().set(GateState::Open);
        runtime
    }
}

/// A later migration running `.0`.
struct Rewrite(&'static str);

impl Migration for Rewrite {
    fn name(&self) -> &str {
        "999_test_rewrite"
    }

    fn run(&self, tx: &Transaction) -> Result<(), MigrationError> {
        Ok(tx.execute_batch(self.0)?)
    }
}

fn change(collection: SyncCollection, id: &str, deleted: bool) -> (SyncCollection, String, bool) {
    (collection, id.to_string(), deleted)
}

#[test]
fn a_fresh_database_has_no_tracking_objects_and_writes_work() {
    let fixture = Fixture::new();

    let query = fixture.query();
    let (snippet_id, _) = fixture.snippet();
    fixture.queries.delete(&query.id).expect("delete query");
    assert!(
        fixture
            .snippets
            .delete(&snippet_id)
            .expect("delete snippet")
    );

    assert_eq!(fixture.tracking_objects(), 0);
    assert_eq!(fixture.pending(), Vec::new());
}

#[test]
fn enabling_marks_existing_rows_but_not_built_in_snippets() {
    let fixture = Fixture::new();
    let query = fixture.query();
    let (snippet_id, _) = fixture.snippet();

    fixture.enable("space-a").expect("enable");

    assert_eq!(
        fixture.marked(),
        vec![
            change(QUERY, &query.id, false),
            change(SNIPPET, &snippet_id, false),
        ]
    );
    assert!(
        fixture
            .pending()
            .iter()
            .all(|change| change.synced_version == 0 && change.change_counter == 1)
    );
}

#[test]
fn enabling_the_same_space_again_changes_nothing() {
    let fixture = Fixture::enabled();
    fixture.query();
    let before = fixture.pending();

    fixture.enable("space-a").expect("enable again");

    assert_eq!(before.len(), 1);
    assert_eq!(fixture.pending(), before);
}

#[test]
fn enabling_a_different_space_is_rejected_without_changes() {
    let fixture = Fixture::enabled();
    fixture.query();
    let before = fixture.pending();

    let error = fixture.enable("space-b").expect_err("other space");

    assert_eq!(
        error.to_string(),
        "change tracking is enabled for space space-a, not space-b"
    );
    assert_eq!(fixture.pending(), before);
    assert_eq!(
        fixture.count("SELECT COUNT(*) FROM syn_records WHERE space_id <> 'space-a'"),
        0
    );
    assert_eq!(
        fixture.count("SELECT COUNT(*) FROM syn_meta WHERE space_id = 'space-a'"),
        1
    );
}

#[test]
fn inserts_updates_and_deletes_are_recorded() {
    let fixture = Fixture::enabled();

    let mut query = fixture.query();
    let (snippet_id, mut draft) = fixture.snippet();
    let inserted = vec![
        change(QUERY, &query.id, false),
        change(SNIPPET, &snippet_id, false),
    ];
    assert_eq!(fixture.marked(), inserted);
    fixture.settle();

    query.sql = "SELECT 2".into();
    fixture.queries.update(&query).expect("update query");
    draft.body = "SELECT 2".into();
    fixture
        .snippets
        .update(&snippet_id, &draft)
        .expect("update snippet");
    assert_eq!(fixture.marked(), inserted);
    fixture.settle();

    fixture.queries.delete(&query.id).expect("delete query");
    fixture
        .snippets
        .delete(&snippet_id)
        .expect("delete snippet");
    assert_eq!(
        fixture.marked(),
        vec![
            change(QUERY, &query.id, true),
            change(SNIPPET, &snippet_id, true),
        ]
    );
}

#[test]
fn inserting_a_deleted_id_again_clears_the_delete_and_keeps_the_version() {
    let fixture = Fixture::enabled();
    let query = fixture.query();
    let (snippet_id, _) = fixture.snippet();
    for pending in fixture.pending() {
        fixture
            .tracking
            .mark_synced(&pending, 7, None)
            .expect("sync");
    }

    fixture.queries.delete(&query.id).expect("delete query");
    fixture
        .snippets
        .delete(&snippet_id)
        .expect("delete snippet");
    fixture.queries.insert(&query).expect("insert query again");
    fixture.sql(&format!(
        "INSERT INTO snp_snippets (id, name, prefix, language, body, created_at, updated_at)
         VALUES ('{snippet_id}', 'n', 'p', 'sql', 'b', 0, 0)"
    ));

    let pending = fixture.pending();
    assert_eq!(pending.len(), 2);
    assert!(
        pending
            .iter()
            .all(|change| !change.deleted && change.synced_version == 7)
    );
}

#[test]
fn a_replacing_insert_keeps_the_version() {
    let fixture = Fixture::enabled();
    let query = fixture.query();
    fixture.settle();

    fixture.sql(&format!(
        "INSERT OR REPLACE INTO st_saved_queries (id, name, sql) VALUES ('{}', 'n', 's')",
        query.id
    ));

    let pending = fixture.pending();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].synced_version, 1);
    assert_eq!(pending[0].change_counter, 2);
}

#[test]
fn a_rolled_back_write_leaves_no_trace() {
    let fixture = Fixture::enabled();
    let query = fixture.query();
    fixture.settle();

    fixture.sql(&format!(
        "BEGIN;
         DELETE FROM st_saved_queries WHERE id = '{}';
         INSERT INTO st_saved_queries (id, name, sql) VALUES ('other', 'n', 's');
         ROLLBACK;",
        query.id
    ));

    assert_eq!(fixture.pending(), Vec::new());
    assert_eq!(
        fixture.count("SELECT COUNT(*) FROM syn_records WHERE deleted = 1 OR record_id = 'other'"),
        0
    );
}

#[test]
fn writes_from_another_connection_are_recorded() {
    let fixture = Fixture::enabled();
    let other = fixture.reopen();

    let dto = SavedQueryDto::new("name".into(), "SELECT 1".into(), None);
    other.saved_queries().insert(&dto).expect("insert");

    assert_eq!(fixture.marked(), vec![change(QUERY, &dto.id, false)]);
}

#[test]
fn connection_changes_are_not_tracked() {
    let fixture = Fixture::enabled();
    let profile = uuid::Uuid::new_v4();
    test_support::insert_connection_profile(&fixture.runtime, &profile.to_string(), "p")
        .expect("profile");
    let dto = SavedQueryDto::new("name".into(), "SELECT 1".into(), Some(profile));
    fixture.queries.insert(&dto).expect("insert");
    fixture.settle();

    fixture
        .runtime
        .connection_profiles()
        .delete(&profile.to_string())
        .expect("delete profile");

    assert_eq!(fixture.pending(), Vec::new());
}

#[test]
fn clearing_saved_queries_records_every_delete() {
    let fixture = Fixture::enabled();
    let mut ids = [fixture.query().id, fixture.query().id];
    ids.sort();
    fixture.settle();

    fixture.queries.clear().expect("clear");

    assert_eq!(
        fixture.marked(),
        ids.map(|id| change(QUERY, &id, true)).to_vec()
    );
}

#[test]
fn untracked_columns_and_equal_values_do_not_mark() {
    let fixture = Fixture::enabled();
    let mut query = fixture.query();
    let (snippet_id, draft) = fixture.snippet();
    fixture
        .queries
        .create_folder(&SavedQueryFolderDto {
            id: "folder".into(),
            parent_id: None,
            name: "f".into(),
            position: 0,
            created_at: String::new(),
            updated_at: String::new(),
        })
        .expect("folder");
    fixture.settle();

    fixture.queries.touch(&query.id).expect("touch");
    fixture.queries.update(&query).expect("equal update");
    query.folder_id = Some("folder".into());
    fixture.queries.update(&query).expect("folder update");
    fixture
        .snippets
        .update(&snippet_id, &draft)
        .expect("equal snippet update");
    fixture.sql(
        "UPDATE st_saved_queries SET last_used_at = '2000-01-01', created_at = '2000-01-01';
         UPDATE snp_snippets SET updated_at = 1, created_at = 1 WHERE builtin_key IS NULL;",
    );

    assert_eq!(fixture.pending(), Vec::new());
}

#[test]
fn each_tracked_saved_query_column_marks_on_its_own() {
    let fixture = Fixture::enabled();
    let mut query = fixture.query();
    fixture.settle();

    let edits: [fn(&mut SavedQueryDto); 3] = [
        |query| query.name = "other".into(),
        |query| query.sql = "SELECT 2".into(),
        |query| query.is_favorite = true,
    ];

    for (index, edit) in edits.into_iter().enumerate() {
        edit(&mut query);
        fixture.queries.update(&query).expect("update");

        assert_eq!(
            fixture.marked(),
            vec![change(QUERY, &query.id, false)],
            "edit {index}"
        );
        fixture.settle();
    }
}

#[test]
fn each_tracked_snippet_column_marks_on_its_own() {
    let fixture = Fixture::enabled();
    let (snippet_id, mut draft) = fixture.snippet();
    fixture.settle();

    let edits: [fn(&mut SnippetDraft); 4] = [
        |draft| draft.name = "other".into(),
        |draft| draft.prefix = "oth".into(),
        |draft| draft.language = "lua".into(),
        |draft| draft.body = "SELECT 2".into(),
    ];

    for (index, edit) in edits.into_iter().enumerate() {
        edit(&mut draft);
        fixture
            .snippets
            .update(&snippet_id, &draft)
            .expect("update");

        assert_eq!(
            fixture.marked(),
            vec![change(SNIPPET, &snippet_id, false)],
            "edit {index}"
        );
        fixture.settle();
    }
}

#[test]
fn built_in_snippets_are_never_marked() {
    let fixture = Fixture::enabled();
    let draft = SnippetDraft {
        name: "edited".into(),
        prefix: "edt".into(),
        language: "sql".into(),
        body: "SELECT 2".into(),
    };

    fixture
        .snippets
        .update(BUILT_IN_ID, &draft)
        .expect("edit built-in");
    assert!(fixture.snippets.delete(BUILT_IN_ID).expect("delete"));

    assert_eq!(fixture.pending(), Vec::new());
}

#[test]
fn a_change_made_during_a_push_stays_pending_with_the_new_version() {
    let fixture = Fixture::enabled();
    let mut query = fixture.query();
    let pushed = fixture.pending();

    query.sql = "SELECT 2".into();
    fixture.queries.update(&query).expect("update");
    fixture
        .tracking
        .mark_synced(&pushed[0], 3, None)
        .expect("sync");

    let pending = fixture.pending();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].synced_version, 3);
    assert_eq!(pending[0].change_counter, 2);
}

#[test]
fn a_synced_delete_keeps_its_row_and_is_no_longer_pending() {
    let fixture = Fixture::enabled();
    let query = fixture.query();
    fixture.queries.delete(&query.id).expect("delete");
    let pending = fixture.pending();

    fixture
        .tracking
        .mark_synced(&pending[0], 4, None)
        .expect("sync");

    assert_eq!(fixture.pending(), Vec::new());
    assert_eq!(
        fixture.count("SELECT synced_version FROM syn_records WHERE deleted = 1"),
        4
    );
}

#[test]
fn applying_remote_changes_does_not_mark_and_tracking_resumes() {
    let fixture = Fixture::enabled();
    let query = fixture.query();
    fixture.settle();

    fixture
        .tracking
        .apply_remote(|conn| {
            conn.execute_batch(
                "UPDATE st_saved_queries SET sql = 'SELECT 9';
                 INSERT INTO st_saved_queries (id, name, sql) VALUES ('remote', 'n', 's');
                 DELETE FROM st_saved_queries WHERE id = 'remote';
                 DELETE FROM st_saved_queries;",
            )?;
            Ok(())
        })
        .expect("apply");

    assert_eq!(fixture.pending(), Vec::new());
    assert!(fixture.queries.get(&query.id).expect("get").is_none());

    let local = fixture.query();
    assert_eq!(fixture.marked(), vec![change(QUERY, &local.id, false)]);
}

#[test]
fn a_failed_remote_apply_rolls_back_writes_and_mark() {
    let fixture = Fixture::enabled();
    let query = fixture.query();
    fixture.settle();

    let result: Result<(), StorageError> = fixture.tracking.apply_remote(|conn| {
        conn.execute_batch("DELETE FROM st_saved_queries")?;
        Err(StorageError::Data("boom".into()))
    });

    assert_eq!(
        result.expect_err("failure").to_string(),
        "storage data error: boom"
    );
    assert!(fixture.queries.get(&query.id).expect("get").is_some());
    assert_eq!(
        fixture.count("SELECT applying_remote FROM syn_meta"),
        0,
        "the mark must not survive"
    );

    let local = fixture.query();
    assert_eq!(fixture.marked(), vec![change(QUERY, &local.id, false)]);
}

#[test]
fn opening_restores_the_triggers_a_table_rebuild_dropped() {
    let fixture = Fixture::enabled();
    let query = fixture.query();
    for pending in fixture.pending() {
        fixture
            .tracking
            .mark_synced(&pending, 5, None)
            .expect("sync");
    }
    let installed = fixture.tracking_objects();

    fixture.sql(
        "CREATE TABLE rebuilt (
             id TEXT PRIMARY KEY, folder_id TEXT, name TEXT NOT NULL, sql TEXT NOT NULL,
             is_favorite INTEGER NOT NULL DEFAULT 0, connection_id TEXT,
             created_at TEXT NOT NULL DEFAULT (datetime('now')),
             last_used_at TEXT NOT NULL DEFAULT (datetime('now')));
         INSERT INTO rebuilt SELECT * FROM st_saved_queries;
         DROP TABLE st_saved_queries;
         ALTER TABLE rebuilt RENAME TO st_saved_queries;",
    );
    assert_eq!(fixture.tracking_objects(), installed - 3);

    let reopened = fixture.reopen();

    assert_eq!(fixture.tracking_objects(), installed);
    assert_eq!(fixture.pending(), Vec::new());
    reopened.saved_queries().delete(&query.id).expect("delete");
    let pending = fixture.pending();
    assert_eq!(pending.len(), 1);
    assert!(pending[0].deleted);
    assert_eq!(pending[0].synced_version, 5);
}

#[test]
fn opening_replaces_an_outdated_trigger() {
    let fixture = Fixture::enabled();
    let (snippet_id, mut draft) = fixture.snippet();
    fixture.settle();
    fixture.sql(
        "DROP TRIGGER syn_snippet_update;
         CREATE TRIGGER syn_snippet_update AFTER UPDATE ON snp_snippets BEGIN SELECT 1; END;",
    );

    let _reopened = fixture.reopen();
    draft.body = "SELECT 2".into();
    fixture
        .snippets
        .update(&snippet_id, &draft)
        .expect("update");

    assert_eq!(fixture.marked(), vec![change(SNIPPET, &snippet_id, false)]);
}

#[test]
fn opening_with_current_triggers_does_not_rewrite_the_schema() {
    let fixture = Fixture::enabled();
    let before = fixture.count("PRAGMA schema_version");

    let _reopened = fixture.reopen();

    assert!(fixture.tracking_objects() > 0);
    assert_eq!(fixture.count("PRAGMA schema_version"), before);
}

#[test]
fn opening_with_tracking_off_creates_nothing() {
    let fixture = Fixture::new();

    let _reopened = fixture.reopen();

    assert_eq!(fixture.tracking_objects(), 0);
}

#[test]
fn a_delete_made_during_a_push_stays_pending() {
    let fixture = Fixture::enabled();
    let query = fixture.query();
    let pushed = fixture.pending();

    fixture.queries.delete(&query.id).expect("delete");
    fixture
        .tracking
        .mark_synced(&pushed[0], 3, None)
        .expect("sync");

    let pending = fixture.pending();
    assert_eq!(pending.len(), 1);
    assert!(pending[0].deleted);
    assert_eq!(pending[0].synced_version, 3);
}

#[test]
fn an_older_acknowledgement_does_not_lower_the_synced_version() {
    let fixture = Fixture::enabled();
    let query = fixture.query();
    let pushed = fixture.pending();
    fixture
        .tracking
        .mark_synced(&pushed[0], 2, None)
        .expect("sync");
    fixture
        .tracking
        .mark_synced(&pushed[0], 1, None)
        .expect("sync");

    fixture.queries.delete(&query.id).expect("delete");
    assert_eq!(fixture.pending()[0].synced_version, 2);
}

#[test]
fn acknowledging_an_unknown_record_is_an_error() {
    let fixture = Fixture::enabled();
    fixture.query();
    let mut unknown = fixture.pending().remove(0);
    unknown.record_id = "unknown".to_string();

    let error = fixture.tracking.mark_synced(&unknown, 1, None);

    assert!(
        matches!(&error, Err(StorageError::StaleChange { id, .. }) if id == "unknown"),
        "{error:?}"
    );
}

#[test]
fn inserting_a_built_in_snippet_is_not_recorded() {
    let fixture = Fixture::enabled();
    fixture.sql(
        "INSERT INTO snp_snippets
             (id, name, prefix, language, body, builtin_key, created_at, updated_at)
         VALUES ('b', 'n', 'newp', 'sql', 'b', 'sql.new', 0, 0)",
    );
    assert_eq!(fixture.pending(), Vec::new());
}

#[test]
fn opening_with_current_triggers_does_not_wait_for_a_writer() {
    let fixture = Fixture::enabled();
    let writer = fixture.runtime.open_dbflux_db().expect("writer");
    writer.execute_batch("BEGIN IMMEDIATE").expect("lock");
    let _reopened = fixture.reopen();
}
