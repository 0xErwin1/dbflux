use super::super::*;
use dbflux_approval::{ExecutionPlan, PendingExecutionStore};
use dbflux_policy::ExecutionClassification;

fn state() -> AppState {
    let runtime =
        dbflux_storage::bootstrap::StorageRuntime::in_memory().expect("in-memory storage runtime");
    AppState::new_with_storage_runtime(runtime).expect("build app state")
}

fn local_request(state: &mut AppState, tool_id: &str) -> PendingExecutionSummary {
    state
        .request_mcp_execution(
            "agent-a".to_string(),
            "conn-a".to_string(),
            tool_id.to_string(),
            ExecutionClassification::Write,
            serde_json::json!({ "table": "items" }),
        )
        .expect("queue a pending execution")
}

/// What the standalone `dbflux mcp` process does: a second handle on the same
/// database file creates the request, with no call into this `AppState`.
fn request_from_another_process(state: &AppState, tool_id: &str) {
    let store = state
        .storage_runtime()
        .pending_executions()
        .expect("second store handle on the same database");

    store
        .create_pending(
            &ExecutionPlan {
                connection_id: "conn-b".to_string(),
                actor_id: "agent-b".to_string(),
                tool_id: tool_id.to_string(),
                classification: ExecutionClassification::Write,
                payload: serde_json::json!({ "table": "orders" }),
            },
            None,
        )
        .expect("create a pending execution out of band");
}

fn cached_ids(state: &AppState) -> Vec<String> {
    state
        .cached_mcp_pending_executions()
        .expect("snapshot holds a list")
        .iter()
        .map(|pending| pending.id.clone())
        .collect()
}

fn stored_ids(state: &AppState) -> Vec<String> {
    state
        .list_mcp_pending_executions()
        .expect("store lists the queue")
        .into_iter()
        .map(|pending| pending.id)
        .collect()
}

#[test]
fn a_request_from_another_process_shows_in_the_snapshot_only_after_a_refresh() {
    let mut state = state();
    assert!(cached_ids(&state).is_empty());

    request_from_another_process(&state, "delete_records");

    assert_eq!(stored_ids(&state).len(), 1, "the store has the request");
    assert!(
        cached_ids(&state).is_empty(),
        "reading the snapshot must not read the store"
    );

    state.refresh_pending_approvals_snapshot();

    assert_eq!(cached_ids(&state), stored_ids(&state));
    assert_eq!(cached_ids(&state).len(), 1);
}

#[test]
fn a_local_request_updates_the_snapshot_before_it_returns() {
    let mut state = state();

    let pending = local_request(&mut state, "update_records");

    assert_eq!(cached_ids(&state), vec![pending.id]);
    assert_eq!(cached_ids(&state), stored_ids(&state));
}

#[test]
fn a_local_approve_updates_the_snapshot_before_it_returns() {
    let mut state = state();
    let kept = local_request(&mut state, "update_records");
    let approved = local_request(&mut state, "delete_records");

    state
        .approve_mcp_pending_execution(&approved.id)
        .expect("approve");

    assert_eq!(cached_ids(&state), vec![kept.id]);
    assert_eq!(cached_ids(&state), stored_ids(&state));
}

#[test]
fn a_local_reject_updates_the_snapshot_before_it_returns() {
    let mut state = state();
    let kept = local_request(&mut state, "update_records");
    let rejected = local_request(&mut state, "delete_records");

    state
        .reject_mcp_pending_execution(&rejected.id, Some("not now"))
        .expect("reject");

    assert_eq!(cached_ids(&state), vec![kept.id]);
    assert_eq!(cached_ids(&state), stored_ids(&state));
}

#[test]
fn a_failed_store_read_is_kept_in_the_snapshot_as_the_store_error() {
    let mut state = state();
    local_request(&mut state, "update_records");

    dbflux_storage::test_support::execute_batch(
        state.storage_runtime(),
        "DROP TABLE app_pending_executions",
    )
    .expect("drop the pending executions table");
    let store_error = state
        .list_mcp_pending_executions()
        .expect_err("the store can no longer be read");

    state.refresh_pending_approvals_snapshot();

    assert_eq!(
        state.cached_mcp_pending_executions().map(<[_]>::len),
        Err(store_error.as_str())
    );
}

fn approve_decision(pending_id: &str) -> dbflux_mcp::PendingDecision {
    dbflux_mcp::PendingDecision::Approve {
        pending_id: pending_id.to_string(),
        approver_actor_id: "local".to_string(),
        origin: dbflux_core::observability::EventOrigin::local(),
    }
}

#[test]
fn a_second_decision_for_the_same_request_is_refused_until_the_first_completes() {
    let mut state = state();
    let pending = local_request(&mut state, "update_records");

    assert!(state.begin_pending_decision(&pending.id));
    assert!(
        !state.begin_pending_decision(&pending.id),
        "the slot is taken while the decision is on its way"
    );
    assert!(
        state.begin_pending_decision("another-request"),
        "another request has its own slot"
    );

    let queue = state.pending_approvals_queue();
    let decided = queue.decide(approve_decision(&pending.id));
    let queue_after = queue.list().map_err(|error| error.to_string());
    state
        .complete_pending_decision(&pending.id, decided, queue_after)
        .expect("the decision completes");

    assert!(
        state.begin_pending_decision(&pending.id),
        "completing releases the slot"
    );
}

#[test]
fn a_decision_completed_from_a_background_read_audits_and_replaces_the_snapshot() {
    let mut state = state();
    let kept = local_request(&mut state, "update_records");
    let approved = local_request(&mut state, "delete_records");
    state.drain_mcp_runtime_events();

    let queue = state.pending_approvals_queue();
    assert!(state.begin_pending_decision(&approved.id));
    let decided = queue.decide(approve_decision(&approved.id));
    let queue_after = queue.list().map_err(|error| error.to_string());

    assert_eq!(
        cached_ids(&state).len(),
        2,
        "the snapshot waits for the foreground step"
    );

    let outcome = state
        .complete_pending_decision(&approved.id, decided, queue_after)
        .expect("the decision completes");

    assert_eq!(outcome.status, "approved");
    assert_eq!(cached_ids(&state), vec![kept.id]);
    assert!(
        state
            .drain_mcp_runtime_events()
            .contains(&McpRuntimeEvent::PendingExecutionsUpdated)
    );
}

#[test]
fn a_refused_decision_replaces_the_snapshot_and_audits_nothing() {
    let mut state = state();
    let pending = local_request(&mut state, "update_records");
    state.drain_mcp_runtime_events();

    let queue = state.pending_approvals_queue();
    assert!(state.begin_pending_decision(&pending.id));
    queue
        .decide(dbflux_mcp::PendingDecision::Reject {
            pending_id: pending.id.clone(),
            rejector_actor_id: "other".to_string(),
            reason: None,
            origin: dbflux_core::observability::EventOrigin::local(),
        })
        .expect("another owner decides first");
    let decided = queue.decide(approve_decision(&pending.id));
    let queue_after = queue.list().map_err(|error| error.to_string());

    let error = state
        .complete_pending_decision(&pending.id, decided, queue_after)
        .expect_err("the losing decision fails");

    assert!(error.contains("pending execution not found"), "{error}");
    assert!(
        cached_ids(&state).is_empty(),
        "the snapshot follows the queue"
    );
    assert!(state.drain_mcp_runtime_events().is_empty());
}
