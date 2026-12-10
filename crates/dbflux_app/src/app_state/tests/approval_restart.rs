use super::super::*;
use dbflux_policy::ExecutionClassification;

fn payload() -> serde_json::Value {
    serde_json::json!({ "query": "UPDATE t SET a = 1" })
}

/// Rebuilds the app state over the database file `first` runs on, as an
/// application restart does. `first` stays alive so its scratch directory does.
fn restarted(first: &AppState) -> AppState {
    let runtime = dbflux_storage::bootstrap::StorageRuntime::for_path(
        first.storage_runtime().dbflux_db_path().to_path_buf(),
    )
    .expect("reopen the database");

    AppState::new_with_storage_runtime(runtime).expect("rebuild the app state")
}

#[test]
fn an_approval_granted_before_a_restart_lets_the_run_proceed_once() {
    let runtime =
        dbflux_storage::bootstrap::StorageRuntime::in_memory().expect("in-memory storage runtime");
    let mut first = AppState::new_with_storage_runtime(runtime).expect("build app state");

    let queued = first
        .queue_environment_approval(
            "conn-a".to_string(),
            "query.run".to_string(),
            ExecutionClassification::Write,
            payload(),
        )
        .expect("queue");
    assert!(
        !first
            .has_approved_mcp_execution("conn-a", "query.run", &payload())
            .expect("lookup"),
        "nothing is approved yet"
    );
    first
        .approve_mcp_pending_execution(&queued.id)
        .expect("a person approves it");

    let mut second = restarted(&first);

    assert!(
        second
            .has_approved_mcp_execution("conn-a", "query.run", &payload())
            .expect("lookup"),
        "the approval survives the restart"
    );
    assert!(
        !second
            .has_approved_mcp_execution("conn-a", "query.run", &serde_json::json!({ "query": "x" }))
            .expect("lookup"),
        "another payload is not approved"
    );
    assert!(
        second
            .consume_approved_mcp_execution(
                "user".to_string(),
                "conn-a".to_string(),
                "query.run".to_string(),
                ExecutionClassification::Write,
                payload(),
            )
            .expect("consume"),
        "the run uses it"
    );
    assert!(
        !second
            .has_approved_mcp_execution("conn-a", "query.run", &payload())
            .expect("lookup"),
        "and it authorizes no second run"
    );
}
