#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use super::{HistoryManager, parse_stored_timestamp};
use dbflux_core::SavedQuery;
use dbflux_storage::{bootstrap::StorageRuntime, test_support};

/// 2025-01-02 03:04:05 UTC, in the form `datetime('now')` stores.
const STORED: &str = "2025-01-02 03:04:05";
const STORED_UNIX: i64 = 1_735_787_045;

#[test]
fn saved_query_timestamps_survive_a_reload() {
    let runtime = StorageRuntime::in_memory().unwrap();
    let query = SavedQuery::new("users".to_owned(), "SELECT 1".to_owned(), None);
    HistoryManager::new(&runtime)
        .add_saved_query(query)
        .unwrap();

    test_support::execute_batch(
        &runtime,
        &format!("UPDATE st_saved_queries SET created_at = '{STORED}', last_used_at = '{STORED}'"),
    )
    .unwrap();

    let reloaded = HistoryManager::new(&runtime);
    let loaded = &reloaded.saved_queries_list()[0];
    assert_eq!(loaded.created_at, STORED_UNIX);
    assert_eq!(loaded.last_used_at, STORED_UNIX);
}

#[test]
fn recent_file_timestamps_survive_a_reload() {
    let runtime = StorageRuntime::in_memory().unwrap();
    HistoryManager::new(&runtime).record_recent_file("/tmp/report.sql".into());

    test_support::execute_batch(
        &runtime,
        &format!("UPDATE st_recent_items SET accessed_at = '{STORED}'"),
    )
    .unwrap();

    let reloaded = HistoryManager::new(&runtime);
    assert_eq!(reloaded.recent_files_entries()[0].last_opened, STORED_UNIX);
}

#[test]
fn rfc3339_timestamps_still_parse() {
    assert_eq!(
        parse_stored_timestamp("2025-01-02T03:04:05+00:00"),
        STORED_UNIX
    );
    assert_eq!(
        parse_stored_timestamp("2025-01-02T05:04:05.250+02:00"),
        STORED_UNIX
    );
}

fn query(name: &str) -> SavedQuery {
    SavedQuery::new(name.to_owned(), "SELECT 1".to_owned(), None)
}

fn run(runtime: &StorageRuntime, sql: &str) {
    test_support::execute_batch(runtime, sql).unwrap();
}

fn refuse(runtime: &StorageRuntime, operation: &str) {
    run(
        runtime,
        &format!(
            "CREATE TRIGGER refuse_{operation} BEFORE {operation} ON st_saved_queries
             BEGIN SELECT RAISE(ABORT, 'refused'); END"
        ),
    );
}

#[test]
fn a_query_that_could_not_be_inserted_is_not_listed() {
    let runtime = StorageRuntime::in_memory().unwrap();
    let mut manager = HistoryManager::new(&runtime);
    refuse(&runtime, "INSERT");

    assert!(manager.add_saved_query(query("users")).is_err());

    assert!(manager.saved_queries_list().is_empty());
}

#[test]
fn a_rename_keeps_the_folder_and_what_another_process_wrote() {
    let runtime = StorageRuntime::in_memory().unwrap();
    let mut manager = HistoryManager::new(&runtime);
    let saved = query("users");
    let id = saved.id;
    manager.add_saved_query(saved).unwrap();
    run(
        &runtime,
        "INSERT INTO st_saved_query_folders (id, name, position) VALUES ('f', 'f', 0);
         UPDATE st_saved_queries SET folder_id = 'f', sql = 'SELECT 2', is_favorite = 1",
    );

    manager.update_saved_query_name(id, "renamed").unwrap();

    let row = runtime
        .saved_queries()
        .get(&id.to_string())
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            row.name.as_str(),
            row.folder_id.as_deref(),
            row.sql.as_str(),
            row.is_favorite
        ),
        ("renamed", Some("f"), "SELECT 2", true)
    );
}

#[test]
fn a_row_whose_id_is_not_a_uuid_gets_no_other_id_and_stays_stored() {
    let runtime = StorageRuntime::in_memory().unwrap();
    run(
        &runtime,
        "INSERT INTO st_saved_queries (id, name, sql) VALUES ('legacy-1', 'old', 'SELECT 1')",
    );

    let manager = HistoryManager::new(&runtime);

    assert!(manager.saved_queries_list().is_empty());
    assert!(runtime.saved_queries().get("legacy-1").unwrap().is_some());
}

#[test]
fn a_refused_change_or_delete_leaves_the_cache_and_the_row_as_they_were() {
    let runtime = StorageRuntime::in_memory().unwrap();
    let mut manager = HistoryManager::new(&runtime);
    let saved = query("users");
    let id = saved.id;
    manager.add_saved_query(saved).unwrap();
    run(
        &runtime,
        "UPDATE st_saved_queries SET last_used_at = '2001-01-01 00:00:00'",
    );
    let mut manager = HistoryManager::new(&runtime);
    let cached = |manager: &HistoryManager| {
        let entry = manager.get_saved_query(id).unwrap();
        (
            entry.name.clone(),
            entry.sql.clone(),
            entry.is_favorite,
            entry.last_used_at,
        )
    };
    let before = cached(&manager);
    refuse(&runtime, "UPDATE");
    refuse(&runtime, "DELETE");

    assert!(manager.update_saved_query_name(id, "renamed").is_err());
    assert!(manager.update_saved_query_sql(id, "SELECT 2").is_err());
    assert!(manager.set_saved_query_favorite(id, true).is_err());
    assert!(manager.update_saved_query_last_used(id).is_err());
    assert!(manager.remove_saved_query(id).is_err());

    assert_eq!(cached(&manager), before);
}

#[test]
fn a_favorite_takes_the_asked_value_even_when_the_row_already_has_it() {
    let runtime = StorageRuntime::in_memory().unwrap();
    let mut manager = HistoryManager::new(&runtime);
    let saved = query("users");
    let id = saved.id;
    manager.add_saved_query(saved).unwrap();
    run(&runtime, "UPDATE st_saved_queries SET is_favorite = 1");

    manager.set_saved_query_favorite(id, true).unwrap();

    assert!(manager.get_saved_query(id).unwrap().is_favorite);
    let row = runtime
        .saved_queries()
        .get(&id.to_string())
        .unwrap()
        .unwrap();
    assert!(row.is_favorite);
}

#[test]
fn reading_again_lists_what_another_process_wrote() {
    let runtime = StorageRuntime::in_memory().unwrap();
    let mut manager = HistoryManager::new(&runtime);
    HistoryManager::new(&runtime)
        .add_saved_query(query("elsewhere"))
        .unwrap();

    let read = manager.saved_queries_reload().read().unwrap();
    assert!(manager.apply_saved_queries(read));

    assert_eq!(manager.saved_queries_list()[0].name, "elsewhere");
}

#[test]
fn a_read_older_than_a_write_is_not_adopted() {
    let runtime = StorageRuntime::in_memory().unwrap();
    let mut manager = HistoryManager::new(&runtime);
    let read = manager.saved_queries_reload().read().unwrap();
    manager.add_saved_query(query("after the read")).unwrap();

    assert!(!manager.apply_saved_queries(read));

    assert_eq!(manager.saved_queries_list().len(), 1);
}
