use dbflux_approval::{ExecutionPlan, PendingExecutionStore, PendingStatus};
use dbflux_policy::ExecutionClassification;
use dbflux_storage::StorageRuntime;

fn sample_plan() -> ExecutionPlan {
    ExecutionPlan {
        connection_id: "conn-test".to_string(),
        actor_id: "agent-a".to_string(),
        tool_id: "delete_rows".to_string(),
        classification: ExecutionClassification::Destructive,
        payload: serde_json::json!({"table": "users", "where": "id = 1"}),
    }
}

#[expect(
    clippy::expect_used,
    reason = "non-#[test] fixture helper: setup failures must abort the test run with context"
)]
fn runtime() -> StorageRuntime {
    StorageRuntime::in_memory().expect("in_memory runtime should succeed")
}

#[test]
fn create_and_get_round_trip() {
    let rt = runtime();
    let store = rt.pending_executions().expect("store should open");

    let entry = store
        .create_pending(&sample_plan(), None)
        .expect("create_pending should succeed");

    assert_eq!(entry.status, PendingStatus::Pending);
    assert!(entry.created_at > 0);
    assert!(entry.expires_at.is_none());
    assert_eq!(entry.plan.tool_id, "delete_rows");
    assert_eq!(
        entry.plan.classification,
        ExecutionClassification::Destructive
    );

    let fetched = store
        .get_pending(entry.id)
        .expect("get_pending should succeed")
        .expect("entry should be found");

    assert_eq!(fetched.id, entry.id);
    assert_eq!(fetched.plan.connection_id, "conn-test");
    assert_eq!(
        fetched.plan.payload,
        serde_json::json!({"table": "users", "where": "id = 1"})
    );
}

#[test]
fn update_status_changes_stored_row() {
    let rt = runtime();
    let store = rt.pending_executions().expect("store should open");

    let entry = store
        .create_pending(&sample_plan(), None)
        .expect("create_pending should succeed");

    let updated = store
        .update_status(entry.id, PendingStatus::Approved)
        .expect("update_status should succeed")
        .expect("entry should be found after update");

    assert_eq!(updated.status, PendingStatus::Approved);

    // get_pending only returns entries that are still in Pending status and not expired.
    // A row whose status was just set to Approved must no longer be returned.
    let re_fetched = store
        .get_pending(entry.id)
        .expect("get_pending should succeed");
    assert!(
        re_fetched.is_none(),
        "approved entry must not be returned by get_pending"
    );
}

#[test]
fn list_pending_excludes_expired_entries() {
    let rt = runtime();
    let store = rt.pending_executions().expect("store should open");

    let past_ms = 1_000i64;
    store
        .create_pending(&sample_plan(), Some(past_ms))
        .expect("create_pending should succeed");

    let list = store.list_pending().expect("list_pending should succeed");
    assert!(
        list.is_empty(),
        "expired entry must not appear in list_pending"
    );
}

#[test]
fn list_pending_excludes_non_pending_status() {
    let rt = runtime();
    let store = rt.pending_executions().expect("store should open");

    let entry = store
        .create_pending(&sample_plan(), None)
        .expect("create_pending should succeed");
    store
        .update_status(entry.id, PendingStatus::Rejected)
        .expect("update_status should succeed");

    let list = store.list_pending().expect("list_pending should succeed");
    assert!(
        list.is_empty(),
        "rejected entry must not appear in list_pending"
    );
}

#[test]
fn list_pending_includes_non_expired_entries() {
    let rt = runtime();
    let store = rt.pending_executions().expect("store should open");

    let far_future_ms = i64::MAX;
    store
        .create_pending(&sample_plan(), Some(far_future_ms))
        .expect("create_pending should succeed");

    let list = store.list_pending().expect("list_pending should succeed");
    assert_eq!(list.len(), 1, "non-expired pending entry must be listed");
}

#[test]
fn restart_survival_same_db_retains_pending_entry() {
    let rt = StorageRuntime::in_memory().expect("in_memory runtime should succeed");

    let entry = {
        let store_a = rt.pending_executions().expect("store A should open");
        store_a
            .create_pending(&sample_plan(), None)
            .expect("create_pending should succeed")
    };

    // Simulate restart: open a second store over the same underlying DB path.
    // Both stores open independent connections to the same file, verifying
    // that the row survives across store-instance boundaries.
    let store_b = rt.pending_executions().expect("store B should open");
    let list = store_b
        .list_pending()
        .expect("list_pending on store B should succeed");

    assert_eq!(
        list.len(),
        1,
        "pending entry must survive store-instance restart"
    );
    assert_eq!(list[0].id, entry.id);
    assert_eq!(list[0].plan.tool_id, "delete_rows");
}

#[test]
fn get_pending_returns_none_for_unknown_id() {
    let rt = runtime();
    let store = rt.pending_executions().expect("store should open");
    let result = store
        .get_pending(uuid::Uuid::new_v4())
        .expect("get_pending should succeed for unknown id");
    assert!(result.is_none());
}

#[test]
fn payload_with_nested_json_survives_round_trip() {
    let rt = runtime();
    let store = rt.pending_executions().expect("store should open");

    let plan = ExecutionPlan {
        connection_id: "conn-a".to_string(),
        actor_id: "agent".to_string(),
        tool_id: "complex_tool".to_string(),
        classification: ExecutionClassification::Write,
        payload: serde_json::json!({
            "nested": {"key": "value", "arr": [1, 2, 3]},
            "flag": true
        }),
    };

    let entry = store
        .create_pending(&plan, None)
        .expect("create_pending should succeed");
    let fetched = store
        .get_pending(entry.id)
        .expect("get_pending should succeed")
        .expect("entry should be found");

    assert_eq!(fetched.plan.payload, plan.payload);
}

#[test]
fn approved_plan_is_consumed_exactly_once() {
    let rt = runtime();
    let store = rt.pending_executions().expect("store should open");

    let entry = store
        .create_pending(&sample_plan(), None)
        .expect("create_pending should succeed");
    store
        .update_status(entry.id, PendingStatus::Approved)
        .expect("update_status should succeed");

    let consumed = store
        .consume_approved(&sample_plan())
        .expect("consume_approved should succeed")
        .expect("the approved row should match the plan");

    assert_eq!(consumed.id, entry.id);
    assert_eq!(consumed.status, PendingStatus::Consumed);
    assert!(
        store
            .consume_approved(&sample_plan())
            .expect("consume_approved should succeed")
            .is_none(),
        "a consumed approval must not authorize a second call"
    );
}

#[test]
fn consume_approved_skips_pending_rejected_and_other_payloads() {
    let rt = runtime();
    let store = rt.pending_executions().expect("store should open");

    store
        .create_pending(&sample_plan(), None)
        .expect("create_pending should succeed");
    let rejected = store
        .create_pending(&sample_plan(), None)
        .expect("create_pending should succeed");
    store
        .update_status(rejected.id, PendingStatus::Rejected)
        .expect("update_status should succeed");

    let mut other = sample_plan();
    other.payload = serde_json::json!({"table": "users", "where": "id = 2"});
    let approved_other = store
        .create_pending(&other, None)
        .expect("create_pending should succeed");
    store
        .update_status(approved_other.id, PendingStatus::Approved)
        .expect("update_status should succeed");

    assert!(
        store
            .consume_approved(&sample_plan())
            .expect("consume_approved should succeed")
            .is_none()
    );
}

#[test]
fn find_approved_reports_a_matching_approval_without_consuming_it() {
    let rt = runtime();
    let store = rt.pending_executions().expect("store should open");
    let entry = store
        .create_pending(&sample_plan(), None)
        .expect("create_pending should succeed");

    assert!(
        store
            .find_approved(&sample_plan())
            .expect("find_approved should succeed")
            .is_none(),
        "a pending entry is not an approval"
    );

    store
        .update_status(entry.id, PendingStatus::Approved)
        .expect("update_status should succeed");

    for _ in 0..2 {
        let found = store
            .find_approved(&sample_plan())
            .expect("find_approved should succeed")
            .expect("the approval matches");
        assert_eq!(found.id, entry.id);
        assert_eq!(found.status, PendingStatus::Approved);
    }

    let mut other = sample_plan();
    other.payload = serde_json::json!({"table": "users", "where": "id = 2"});
    assert!(
        store
            .find_approved(&other)
            .expect("find_approved")
            .is_none()
    );

    store
        .consume_approved(&sample_plan())
        .expect("consume_approved should succeed")
        .expect("still approved after being found");
    assert!(
        store
            .find_approved(&sample_plan())
            .expect("find_approved should succeed")
            .is_none(),
        "a consumed approval is gone"
    );
}

#[test]
fn purge_keeps_live_approvals_and_drops_consumed_and_rejected_rows() {
    let rt = runtime();
    let store = rt.pending_executions().expect("store should open");

    let approved = store
        .create_pending(&sample_plan(), None)
        .expect("create_pending should succeed");
    store
        .update_status(approved.id, PendingStatus::Approved)
        .expect("update_status should succeed");
    let rejected = store
        .create_pending(&sample_plan(), None)
        .expect("create_pending should succeed");
    store
        .update_status(rejected.id, PendingStatus::Rejected)
        .expect("update_status should succeed");
    let consumed = store
        .create_pending(&sample_plan(), None)
        .expect("create_pending should succeed");
    store
        .update_status(consumed.id, PendingStatus::Consumed)
        .expect("update_status should succeed");

    let purged = store
        .purge_terminal_and_expired(i64::MAX - 1)
        .expect("purge should succeed");

    assert_eq!(purged, 2);
    assert!(
        store
            .consume_approved(&sample_plan())
            .expect("consume_approved should succeed")
            .is_some(),
        "the approved row must survive the purge"
    );
}

#[test]
fn approval_given_by_one_process_is_consumed_by_another() {
    let path = std::env::temp_dir().join(format!(
        "dbflux_pending_cross_process_{}_{}.sqlite",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));

    let app_runtime = StorageRuntime::for_path(path.clone()).expect("app runtime should open");
    let server_runtime =
        StorageRuntime::for_path(path.clone()).expect("server runtime should open");
    let app_store = app_runtime
        .pending_executions()
        .expect("app store should open");
    let server_store = server_runtime
        .pending_executions()
        .expect("server store should open");

    let queued = server_store
        .create_pending(&sample_plan(), None)
        .expect("create_pending should succeed");
    let listed = app_store
        .list_pending()
        .expect("list_pending should succeed");
    assert!(listed.iter().any(|entry| entry.id == queued.id));

    app_store
        .update_status(queued.id, PendingStatus::Approved)
        .expect("update_status should succeed");

    let consumed = server_store
        .consume_approved(&sample_plan())
        .expect("consume_approved should succeed")
        .expect("the server should see the approval given by the app");
    assert_eq!(consumed.id, queued.id);

    for suffix in ["", "-wal", "-shm"] {
        let file = std::path::PathBuf::from(format!("{}{suffix}", path.display()));
        match std::fs::remove_file(&file) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => panic!("failed to remove {}: {error}", file.display()),
        }
    }
}

#[test]
fn record_rejection_stores_the_reason_for_the_requester() {
    let rt = runtime();
    let store = rt.pending_executions().expect("store should open");

    let entry = store
        .create_pending(&sample_plan(), None)
        .expect("create_pending should succeed");
    let rejected = store
        .record_rejection(entry.id, Some("wrong table"))
        .expect("record_rejection should succeed")
        .expect("entry should be found");

    assert_eq!(rejected.status, PendingStatus::Rejected);
    assert_eq!(rejected.rejection_reason.as_deref(), Some("wrong table"));

    let fetched = store
        .get_execution(entry.id)
        .expect("get_execution should succeed")
        .expect("a rejected entry stays readable");
    assert_eq!(fetched.status, PendingStatus::Rejected);
    assert_eq!(fetched.rejection_reason.as_deref(), Some("wrong table"));
    assert!(
        store
            .get_pending(entry.id)
            .expect("get_pending should succeed")
            .is_none(),
        "a rejected entry is no longer pending"
    );
}

#[test]
fn record_rejection_without_reason_keeps_it_empty() {
    let rt = runtime();
    let store = rt.pending_executions().expect("store should open");

    let entry = store
        .create_pending(&sample_plan(), None)
        .expect("create_pending should succeed");
    let rejected = store
        .record_rejection(entry.id, None)
        .expect("record_rejection should succeed")
        .expect("entry should be found");

    assert_eq!(rejected.status, PendingStatus::Rejected);
    assert!(rejected.rejection_reason.is_none());
}

#[test]
fn concurrent_consume_approved_across_two_handles_yields_exactly_one_winner() {
    const THREADS: usize = 8;

    let path = std::env::temp_dir().join(format!(
        "dbflux_pending_concurrent_consume_{}_{}.sqlite",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));

    let first_runtime = StorageRuntime::for_path(path.clone()).expect("first runtime should open");
    let second_runtime =
        StorageRuntime::for_path(path.clone()).expect("second runtime should open");
    let first = std::sync::Arc::new(first_runtime.pending_executions().expect("first store"));
    let second = std::sync::Arc::new(second_runtime.pending_executions().expect("second store"));

    let entry = first
        .create_pending(&sample_plan(), None)
        .expect("create_pending should succeed");
    second
        .update_status(entry.id, PendingStatus::Approved)
        .expect("update_status should succeed");

    let barrier = std::sync::Arc::new(std::sync::Barrier::new(THREADS));
    let workers: Vec<_> = (0..THREADS)
        .map(|index| {
            let store = if index % 2 == 0 {
                std::sync::Arc::clone(&first)
            } else {
                std::sync::Arc::clone(&second)
            };
            let barrier = std::sync::Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                store.consume_approved(&sample_plan())
            })
        })
        .collect();

    let mut winners = 0;
    for worker in workers {
        let outcome = worker
            .join()
            .expect("worker must not panic")
            .expect("consume_approved should succeed");
        if outcome.is_some() {
            winners += 1;
        }
    }
    assert_eq!(winners, 1, "one approval must authorize exactly one call");

    let stored = first
        .get_execution(entry.id)
        .expect("get_execution should succeed")
        .expect("entry must still exist");
    assert_eq!(stored.status, PendingStatus::Consumed);

    for suffix in ["", "-wal", "-shm"] {
        let file = std::path::PathBuf::from(format!("{}{suffix}", path.display()));
        match std::fs::remove_file(&file) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => panic!("failed to remove {}: {error}", file.display()),
        }
    }
}

#[test]
fn concurrent_decide_pending_across_two_handles_yields_exactly_one_winner() {
    const THREADS: usize = 4;
    const ROUNDS: usize = 25;

    let path = std::env::temp_dir().join(format!(
        "dbflux_pending_concurrent_decide_{}_{}.sqlite",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));

    let first_runtime = StorageRuntime::for_path(path.clone()).expect("first runtime should open");
    let second_runtime =
        StorageRuntime::for_path(path.clone()).expect("second runtime should open");
    let first = std::sync::Arc::new(first_runtime.pending_executions().expect("first store"));
    let second = std::sync::Arc::new(second_runtime.pending_executions().expect("second store"));

    for _ in 0..ROUNDS {
        let entry = first
            .create_pending(&sample_plan(), None)
            .expect("create_pending should succeed");

        let barrier = std::sync::Arc::new(std::sync::Barrier::new(THREADS));
        let workers: Vec<_> = (0..THREADS)
            .map(|index| {
                let store = if index % 2 == 0 {
                    std::sync::Arc::clone(&first)
                } else {
                    std::sync::Arc::clone(&second)
                };
                let status = if index < THREADS / 2 {
                    PendingStatus::Approved
                } else {
                    PendingStatus::Rejected
                };
                let barrier = std::sync::Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    store
                        .decide_pending(entry.id, status, Some("no"))
                        .map(|outcome| (status, outcome))
                })
            })
            .collect();

        let mut winners = Vec::new();
        for worker in workers {
            let (status, outcome) = worker
                .join()
                .expect("worker must not panic")
                .expect("decide_pending should succeed");
            if let Some(decided) = outcome {
                assert_eq!(decided.status, status);
                winners.push(status);
            }
        }
        assert_eq!(winners.len(), 1, "exactly one decider may win");

        let stored = first
            .get_execution(entry.id)
            .expect("get_execution should succeed")
            .expect("entry must still exist");
        assert_eq!(stored.status, winners[0]);
        assert_eq!(
            stored.rejection_reason.is_some(),
            winners[0] == PendingStatus::Rejected,
            "a reason is stored only when a reject won"
        );
    }

    for suffix in ["", "-wal", "-shm"] {
        let file = std::path::PathBuf::from(format!("{}{suffix}", path.display()));
        match std::fs::remove_file(&file) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => panic!("failed to remove {}: {error}", file.display()),
        }
    }
}

#[test]
fn decide_pending_ignores_expired_unknown_and_decided_rows() {
    let rt = runtime();
    let store = rt.pending_executions().expect("store should open");

    let expired = store
        .create_pending(&sample_plan(), Some(1_000))
        .expect("create_pending should succeed");
    assert!(
        store
            .decide_pending(expired.id, PendingStatus::Approved, None)
            .expect("decide_pending should not error")
            .is_none()
    );
    let stored = store
        .get_execution(expired.id)
        .expect("get_execution should succeed")
        .expect("row must still exist");
    assert_eq!(stored, expired, "an expired row must stay unchanged");

    assert!(
        store
            .decide_pending(uuid::Uuid::new_v4(), PendingStatus::Approved, None)
            .expect("decide_pending should not error")
            .is_none()
    );

    let live = store
        .create_pending(&sample_plan(), None)
        .expect("create_pending should succeed");
    let rejected = store
        .decide_pending(live.id, PendingStatus::Rejected, Some("unsafe"))
        .expect("decide_pending should succeed")
        .expect("a live pending row can be decided");
    assert_eq!(rejected.status, PendingStatus::Rejected);
    assert_eq!(rejected.rejection_reason.as_deref(), Some("unsafe"));
    assert!(
        store
            .decide_pending(live.id, PendingStatus::Approved, None)
            .expect("decide_pending should not error")
            .is_none()
    );
    let stored = store
        .get_execution(live.id)
        .expect("get_execution should succeed")
        .expect("row must still exist");
    assert_eq!(stored, rejected, "a decided row must stay unchanged");
}
