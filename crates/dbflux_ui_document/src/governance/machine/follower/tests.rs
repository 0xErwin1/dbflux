use std::sync::{Arc, Mutex};

use dbflux_app::machine_links::{LinkState, MachinesHost};
use dbflux_ipc::daemon_socket::{OperatorEvent, OperatorOp, OperatorReply, PendingApprovalSummary};
use dbflux_machine_link::scripted::{ScriptedMachine, fleet, unscripted};
use dbflux_ui_base::AppStateEntity;
use gpui::{AnyEntity, AppContext as _, Entity, TestAppContext};

use crate::governance::McpApprovalsView;

fn summary(pending_id: &str, created_at: i64) -> PendingApprovalSummary {
    PendingApprovalSummary {
        pending_id: pending_id.to_string(),
        actor_id: "claude".to_string(),
        connection_id: "profile-1".to_string(),
        tool_id: "update_records".to_string(),
        classification: "Write".to_string(),
        status: "pending".to_string(),
        created_at_epoch_ms: created_at,
    }
}

type Held = Arc<Mutex<Vec<PendingApprovalSummary>>>;

fn machine_holding(held: Held) -> ScriptedMachine {
    ScriptedMachine::new(move |op| match op {
        OperatorOp::ListPendingApprovals => OperatorReply::PendingApprovals {
            pending: held.lock().expect("held").clone(),
        },
        OperatorOp::ListProfiles => OperatorReply::Profiles {
            profiles: Vec::new(),
        },
        other => unscripted(other),
    })
}

struct Followed {
    app_state: Entity<AppStateEntity>,
    host: Arc<MachinesHost>,
    machines: Vec<ScriptedMachine>,
    held: Vec<Held>,
    ids: Vec<String>,
    _follower: AnyEntity,
    _directory: tempfile::TempDir,
}

fn follow(cx: &mut TestAppContext, lists: Vec<Vec<PendingApprovalSummary>>) -> Followed {
    // The host's runtime answers from its own threads as soon as a link
    // starts, so waiting must be allowed before any link exists.
    cx.executor().allow_parking();
    let app_state = cx.update(|cx| {
        cx.new(|_| {
            let storage_runtime = dbflux_storage::bootstrap::StorageRuntime::in_memory()
                .expect("isolated storage runtime");
            AppStateEntity::new_with_storage_runtime(storage_runtime).expect("test storage setup")
        })
    });
    let held: Vec<Held> = lists
        .into_iter()
        .map(|list| Arc::new(Mutex::new(list)))
        .collect();
    let machines: Vec<ScriptedMachine> = held.iter().cloned().map(machine_holding).collect();
    let names = ["vps-agents", "staging"];
    let directory = tempfile::tempdir().expect("temp dir");
    let entries: Vec<(&str, &ScriptedMachine)> = machines
        .iter()
        .enumerate()
        .map(|(index, machine)| (names[index], machine))
        .collect();
    let fleet = fleet(directory.path(), &entries);
    let host = Arc::new(MachinesHost::new(fleet.links.clone()).expect("host"));
    let ids: Vec<String> = fleet
        .records
        .iter()
        .map(|record| record.id().to_string())
        .collect();
    for id in &ids {
        host.connect(id).expect("the link starts");
    }

    let follower = cx.update(|cx| {
        McpApprovalsView::follow_machine_approvals_on(app_state.clone(), Some(host.clone()), cx)
    });
    Followed {
        app_state,
        host,
        machines,
        held,
        ids,
        _follower: follower,
        _directory: directory,
    }
}

/// Lets the host's runtime answer: it wakes the test from other threads.
fn wait_until(
    cx: &mut TestAppContext,
    followed: &Followed,
    mut done: impl FnMut(&dbflux_ui_base::machine_approvals::MachineApprovals) -> bool,
) {
    cx.executor().allow_parking();
    for _ in 0..500 {
        cx.run_until_parked();
        if cx.update(|cx| done(&followed.app_state.read(cx).machine_approvals)) {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    panic!("the machine approvals did not settle");
}

fn count(cx: &mut TestAppContext, followed: &Followed) -> usize {
    cx.update(|cx| followed.app_state.read(cx).machine_approvals.count())
}

#[gpui::test]
fn a_machines_pending_calls_are_counted_without_any_approvals_tab(cx: &mut TestAppContext) {
    let followed = follow(cx, vec![vec![summary("a", 100), summary("b", 200)]]);

    wait_until(cx, &followed, |approvals| approvals.count() == 2);

    cx.update(|cx| {
        let approvals = followed.app_state.read(cx).machine_approvals.approvals();
        assert_eq!(approvals[0].machine_name, "vps-agents");
        assert_eq!(approvals[0].pending_id, "a");
        assert!(!approvals[0].stale);
    });
}

#[gpui::test]
fn a_pushed_call_adds_one_and_a_decision_or_expiry_removes_one(cx: &mut TestAppContext) {
    let followed = follow(cx, vec![vec![summary("a", 100)]]);
    wait_until(cx, &followed, |approvals| approvals.count() == 1);

    followed.held[0]
        .lock()
        .expect("held")
        .push(summary("b", 200));
    followed.machines[0].push(OperatorEvent::ApprovalPending {
        approval: summary("b", 200),
    });
    wait_until(cx, &followed, |approvals| approvals.count() == 2);

    followed.held[0]
        .lock()
        .expect("held")
        .retain(|item| item.pending_id != "a");
    followed.machines[0].push(OperatorEvent::ApprovalDecided {
        approval: summary("a", 100),
    });
    wait_until(cx, &followed, |approvals| approvals.count() == 1);

    followed.held[0].lock().expect("held").clear();
    followed.machines[0].push(OperatorEvent::ApprovalExpired {
        approval: summary("b", 200),
    });
    wait_until(cx, &followed, |approvals| approvals.count() == 0);
}

#[gpui::test]
fn the_machines_count_together(cx: &mut TestAppContext) {
    let followed = follow(
        cx,
        vec![
            vec![summary("a", 100)],
            vec![summary("x", 150), summary("y", 250)],
        ],
    );

    wait_until(cx, &followed, |approvals| approvals.count() == 3);

    followed.held[1]
        .lock()
        .expect("held")
        .retain(|item| item.pending_id != "x");
    followed.machines[1].push(OperatorEvent::ApprovalDecided {
        approval: summary("x", 150),
    });
    wait_until(cx, &followed, |approvals| approvals.count() == 2);
    cx.update(|cx| {
        let names: Vec<String> = followed
            .app_state
            .read(cx)
            .machine_approvals
            .approvals()
            .into_iter()
            .map(|approval| approval.machine_name)
            .collect();
        assert_eq!(names, ["vps-agents", "staging"]);
    });
}

#[gpui::test]
fn losing_the_link_keeps_the_last_known_count_marked_stale_and_reconnecting_resyncs(
    cx: &mut TestAppContext,
) {
    let followed = follow(cx, vec![vec![summary("a", 100), summary("b", 200)]]);
    wait_until(cx, &followed, |approvals| approvals.count() == 2);

    followed.host.disconnect(&followed.ids[0]);
    wait_until(cx, &followed, |approvals| {
        approvals.approvals().iter().all(|approval| approval.stale)
    });
    assert_eq!(count(cx, &followed), 2, "the last known calls stay counted");

    followed.held[0]
        .lock()
        .expect("held")
        .retain(|item| item.pending_id != "a");
    followed
        .host
        .reconnect(&followed.ids[0])
        .expect("the link restarts");
    wait_until(cx, &followed, |approvals| {
        approvals.count() == 1 && approvals.approvals().iter().all(|approval| !approval.stale)
    });
}

#[gpui::test]
fn an_unlinked_machine_stops_counting(cx: &mut TestAppContext) {
    let followed = follow(cx, vec![vec![summary("a", 100)]]);
    wait_until(cx, &followed, |approvals| approvals.count() == 1);

    followed.host.unlink(&followed.ids[0]).expect("unlinks");
    followed.app_state.update(cx, |_, cx| cx.notify());
    wait_until(cx, &followed, |approvals| approvals.count() == 0);
}

fn list_reads(machine: &ScriptedMachine) -> usize {
    machine
        .requests()
        .iter()
        .filter(|op| matches!(op, OperatorOp::ListPendingApprovals))
        .count()
}

#[gpui::test]
fn a_list_requested_before_a_push_does_not_undo_it(cx: &mut TestAppContext) {
    let followed = follow(cx, vec![Vec::new()]);
    wait_until(cx, &followed, |approvals| approvals.count() == 0);
    followed.host.disconnect(&followed.ids[0]);
    wait_until(cx, &followed, |_| {
        followed.host.link_state(&followed.ids[0]) == Some(LinkState::Stopped)
    });
    followed.machines[0].hold(|op| matches!(op, OperatorOp::ListPendingApprovals));
    let before = list_reads(&followed.machines[0]);
    followed
        .host
        .reconnect(&followed.ids[0])
        .expect("the link restarts");
    wait_until(cx, &followed, |_| {
        list_reads(&followed.machines[0]) > before
    });

    followed.machines[0].push(OperatorEvent::ApprovalPending {
        approval: summary("b", 200),
    });
    wait_until(cx, &followed, |approvals| approvals.count() == 1);
    followed.machines[0].release(OperatorReply::PendingApprovals {
        pending: vec![summary("a", 100)],
    });
    wait_until(cx, &followed, |approvals| {
        approvals
            .approvals()
            .iter()
            .any(|approval| approval.pending_id == "a")
    });

    assert_eq!(count(cx, &followed), 2, "the pushed call is still there");
}
