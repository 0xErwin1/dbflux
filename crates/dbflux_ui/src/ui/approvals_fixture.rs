//! Test fixture for approval requests the app did not create itself.

use dbflux_ui_base::AppStateEntity;
use gpui::{App, Entity};

/// Queues a pending execution the way the separate `dbflux mcp` process does:
/// through a second app state on the same database file, with no call into
/// `app_state`. Returns the request id.
pub(crate) fn queue_from_another_process(
    app_state: &Entity<AppStateEntity>,
    tool_id: &str,
    cx: &App,
) -> String {
    let path = app_state
        .read(cx)
        .storage_runtime()
        .dbflux_db_path()
        .to_path_buf();
    let runtime =
        dbflux_storage::bootstrap::StorageRuntime::for_path(path).expect("reopen the database");
    let mut other_process =
        AppStateEntity::new_with_storage_runtime(runtime).expect("second app state");

    other_process
        .request_mcp_execution(
            "agent-b".to_string(),
            "conn-b".to_string(),
            tool_id.to_string(),
            serde_json::from_value(serde_json::json!("write")).expect("write classification"),
            serde_json::json!({ "table": "orders" }),
        )
        .expect("queue a pending execution out of band")
        .id
}
