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
    HistoryManager::new(&runtime).add_saved_query(query);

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
