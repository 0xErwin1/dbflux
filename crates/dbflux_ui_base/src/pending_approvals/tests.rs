use std::cell::RefCell;
use std::rc::Rc;

use dbflux_core::observability::EventOrigin;
use dbflux_mcp::{ApprovalOutcome, PendingDecision};
use gpui::{AppContext as _, Entity, TestAppContext};

use super::{decide_pending_execution, load_pending_execution, read_pending_approvals};
use crate::app_state_entity::AppStateEntity;

fn app_state_with_one_request(cx: &mut TestAppContext) -> (Entity<AppStateEntity>, String) {
    let app_state = cx.update(|cx| {
        cx.new(|_| {
            let runtime = dbflux_storage::bootstrap::StorageRuntime::in_memory()
                .expect("in-memory storage runtime");
            AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
        })
    });
    let id = app_state.update(cx, |state, _| {
        state
            .request_mcp_execution(
                "agent-a".to_string(),
                "conn-a".to_string(),
                "delete_records".to_string(),
                serde_json::from_value(serde_json::json!("destructive"))
                    .expect("destructive classification"),
                serde_json::json!({ "table": "items" }),
            )
            .expect("queue a pending execution")
            .id
    });

    (app_state, id)
}

fn approve(pending_id: &str) -> PendingDecision {
    PendingDecision::Approve {
        pending_id: pending_id.to_string(),
        approver_actor_id: "local".to_string(),
        origin: EventOrigin::local(),
    }
}

#[gpui::test]
fn a_decision_reports_once_through_on_done_and_a_duplicate_is_refused(cx: &mut TestAppContext) {
    let (app_state, id) = app_state_with_one_request(cx);
    let outcomes: Rc<RefCell<Vec<Result<ApprovalOutcome, String>>>> = Rc::default();
    let decide = |cx: &mut TestAppContext| {
        let outcomes = outcomes.clone();

        cx.update(|cx| {
            decide_pending_execution(&app_state, approve(&id), cx, move |result, _| {
                outcomes.borrow_mut().push(result)
            })
        })
    };

    assert!(decide(cx), "the first decision starts");
    assert!(!decide(cx), "a second one for the same request is refused");
    cx.run_until_parked();

    let outcomes = outcomes.borrow();
    assert_eq!(outcomes.len(), 1, "only the first decision reports");
    assert!(
        matches!(&outcomes[0], Ok(outcome) if outcome.status == "approved"),
        "{outcomes:?}"
    );
}

#[gpui::test]
fn a_read_replaces_the_snapshot_only_when_it_lands(cx: &mut TestAppContext) {
    let (app_state, id) = app_state_with_one_request(cx);
    app_state.update(cx, |state, _| {
        let ticket = state.begin_pending_approvals_read();

        state.store_pending_approvals_snapshot(ticket, Ok(Vec::new()))
    });

    let read = cx.update(|cx| read_pending_approvals(&app_state, cx));
    let cached = |cx: &mut TestAppContext| {
        app_state.read_with(cx, |state, _| {
            state
                .cached_mcp_pending_executions()
                .map(<[_]>::len)
                .map_err(str::to_string)
        })
    };
    assert_eq!(
        cached(cx),
        Ok(0),
        "nothing changes before the executor runs"
    );

    cx.run_until_parked();

    assert_eq!(cached(cx), Ok(1));
    let listed = cx.foreground_executor().block_test(read);
    assert_eq!(
        listed.map(|queue| queue.map(|queue| queue.len())),
        Some(Ok(1)),
        "a read that was stored reports its list"
    );

    let detail = cx
        .foreground_executor()
        .block_test(cx.update(|cx| load_pending_execution(&app_state, id.clone(), cx)));
    assert_eq!(
        detail.map(|detail| detail.summary.id),
        Ok(id),
        "the detail of one request loads through the same handle"
    );
}

fn cached_ids(app_state: &Entity<AppStateEntity>, cx: &mut TestAppContext) -> Vec<String> {
    app_state.read_with(cx, |state, _| {
        state
            .cached_mcp_pending_executions()
            .expect("snapshot holds a list")
            .iter()
            .map(|pending| pending.id.clone())
            .collect()
    })
}

/// The verifier's interleaving (a poll lists, a decision completes, then the
/// poll's continuation runs) cannot be produced through the public APIs: the
/// test executor runs foreground tasks in the order their background work was
/// queued, so a poll that listed first also continues first. The ordering rule
/// is pinned at `AppState` level in
/// `dbflux_app::app_state::tests::pending_approvals`; this test pins that the
/// async read honors it: a result newer than the read's start wins and the
/// read reports that it was discarded.
#[gpui::test]
fn a_poll_read_overtaken_by_a_newer_snapshot_is_discarded(cx: &mut TestAppContext) {
    let (app_state, _id) = app_state_with_one_request(cx);
    let updates: Rc<RefCell<usize>> = Rc::default();
    let _subscription = cx.update(|cx| {
        let updates = updates.clone();

        cx.subscribe(
            &app_state,
            move |_, _: &crate::app_state_entity::McpRuntimeEventRaised, _| {
                *updates.borrow_mut() += 1;
            },
        )
    });

    let read = cx.update(|cx| read_pending_approvals(&app_state, cx));
    app_state.update(cx, |state, _| {
        let newer = state.begin_pending_approvals_read();

        assert!(state.store_pending_approvals_snapshot(newer, Ok(Vec::new())));
    });
    cx.run_until_parked();

    assert_eq!(
        cached_ids(&app_state, cx),
        Vec::<String>::new(),
        "the older read must not replace the newer snapshot"
    );
    assert!(cx.foreground_executor().block_test(read).is_none());
    assert_eq!(*updates.borrow(), 0, "a discarded read raises no event");
}

#[gpui::test]
fn a_poll_read_that_nothing_overtook_is_stored_and_reported(cx: &mut TestAppContext) {
    let (app_state, id) = app_state_with_one_request(cx);
    app_state.update(cx, |state, _| {
        let ticket = state.begin_pending_approvals_read();

        state.store_pending_approvals_snapshot(ticket, Ok(Vec::new()));
    });

    let read = cx.update(|cx| read_pending_approvals(&app_state, cx));
    cx.run_until_parked();

    assert_eq!(cached_ids(&app_state, cx), vec![id]);
    let listed = cx.foreground_executor().block_test(read);
    assert!(matches!(listed, Some(Ok(queue)) if queue.len() == 1));
}
