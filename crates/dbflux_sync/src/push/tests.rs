use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::{SyncCollection, test_support};

use super::*;

#[test]
fn records_the_feed_has_go_before_new_ones() {
    let runtime = StorageRuntime::in_memory().expect("runtime");
    let tracking = runtime.change_tracking().expect("tracking");
    let query = SyncCollection::SavedSqlQuery;
    tracking.enable("s", query, 0).expect("enable");
    let insert = |id: &str| {
        let sql = "INSERT INTO st_saved_queries (id, name, sql) VALUES (?1, 'n', 's')";
        test_support::execute(&runtime, sql, &[id.into()]).expect("insert");
    };
    insert("b");
    insert("d");
    for change in tracking.snapshot(&[]).expect("snapshot").pending {
        tracking.mark_synced(&change, 1, None).expect("synced");
    }
    test_support::execute(&runtime, "UPDATE st_saved_queries SET name = 'm'", &[]).expect("edit");
    insert("a");
    insert("c");

    let order = push_order(&tracking.snapshot(&[]).expect("snapshot").pending);

    let ids = |changes: &[PendingChange]| -> Vec<String> {
        changes
            .iter()
            .map(|change| change.record_id.clone())
            .collect()
    };
    assert_eq!(ids(&order.first), ["b", "d"]);
    assert_eq!(ids(&order.then), ["a", "c"]);
}
