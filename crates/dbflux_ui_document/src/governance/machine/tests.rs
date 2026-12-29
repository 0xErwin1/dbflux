use std::sync::{Arc, Mutex};

use dbflux_app::machine_links::MachinesHost;
use dbflux_ipc::daemon_socket::{
    ApprovalClient, ApprovalConnection, ApprovalDetail, ApprovalPlan, ApprovalRule, OperatorEvent,
    OperatorOp, OperatorReply, PendingApprovalSummary, RowEstimate, RowSample, error_code,
};
use dbflux_machine_link::Decision;
use dbflux_machine_link::scripted::{ScriptedMachine, fleet, unscripted};
use gpui::{AppContext, Entity, TestAppContext, VisualTestContext};

use super::{DetailState, Note, Origin, Reach, RowKey, SourceFilter};
use crate::governance::McpApprovalsView;

fn summary(pending_id: &str, tool: &str, created_at: i64) -> PendingApprovalSummary {
    PendingApprovalSummary {
        pending_id: pending_id.to_string(),
        actor_id: "dbflux-agent-claude".to_string(),
        connection_id: "profile-1".to_string(),
        tool_id: tool.to_string(),
        classification: "Write".to_string(),
        status: "pending".to_string(),
        created_at_epoch_ms: created_at,
    }
}

fn detail_of(pending: &PendingApprovalSummary) -> ApprovalDetail {
    ApprovalDetail {
        approval: pending.clone(),
        expires_at_epoch_ms: None,
        client: ApprovalClient {
            id: "dbflux-agent-claude".to_string(),
            label: Some("claude-desktop".to_string()),
        },
        connection: ApprovalConnection {
            id: "profile-1".to_string(),
            profile_name: Some("shop-eu".to_string()),
            driver: Some("postgres".to_string()),
            environment: Some("production".to_string()),
        },
        rule: ApprovalRule {
            kind: "policy".to_string(),
            policy_ids: vec!["analyst".to_string()],
            summary: "the policy vm-ask-writes asks for approval of Write calls on every connection of vps-agents, so a person decides before they run".to_string(),
        },
        runs_as: Some("app_rw".to_string()),
        transaction_mode: "single_statement".to_string(),
        plan: ApprovalPlan {
            language: Some("sql".to_string()),
            text: Some("UPDATE public.orders SET status = 'refunded'".to_string()),
            arguments: serde_json::json!({}),
            redactions: 0,
        },
        estimate: RowEstimate::Available {
            rows: 1204,
            exact: false,
            method: "count".to_string(),
        },
        sample: RowSample::Available {
            columns: vec!["id".to_string(), "status".to_string()],
            rows: vec![vec![
                dbflux_core::Value::Int(47120),
                dbflux_core::Value::Text("failed".to_string()),
            ]],
            truncated: true,
            redacted_columns: Vec::new(),
        },
    }
}

/// What the scripted machine holds: its pending calls, which a decision
/// removes.
struct Held {
    pending: Mutex<Vec<PendingApprovalSummary>>,
    decision: Mutex<Option<OperatorReply>>,
}

fn machine_holding(held: Arc<Held>) -> ScriptedMachine {
    ScriptedMachine::new(move |op| match op {
        OperatorOp::ListPendingApprovals => OperatorReply::PendingApprovals {
            pending: held.pending.lock().expect("pending").clone(),
        },
        OperatorOp::ListProfiles => OperatorReply::Profiles {
            profiles: Vec::new(),
        },
        OperatorOp::GetPendingApproval { pending_id } => {
            let pending = held.pending.lock().expect("pending");
            match pending.iter().find(|item| &item.pending_id == pending_id) {
                Some(item) => OperatorReply::PendingApprovalDetail {
                    detail: Box::new(detail_of(item)),
                },
                None => OperatorReply::Error {
                    code: error_code::PENDING_NOT_FOUND.to_string(),
                    message: "gone".to_string(),
                    confirmation: None,
                    file_kind: None,
                },
            }
        }
        OperatorOp::ApproveExecution { pending_id }
        | OperatorOp::RejectExecution { pending_id, .. } => {
            if let Some(reply) = held.decision.lock().expect("decision").clone() {
                return reply;
            }
            held.pending
                .lock()
                .expect("pending")
                .retain(|item| &item.pending_id != pending_id);
            OperatorReply::ExecutionDecided {
                pending_id: pending_id.clone(),
                status: "approved".to_string(),
            }
        }
        other => unscripted(other),
    })
}

struct Opened {
    view: Entity<McpApprovalsView>,
    machine: ScriptedMachine,
    held: Arc<Held>,
    host: Arc<MachinesHost>,
    machine_id: String,
    _directory: tempfile::TempDir,
}

fn open_view(
    cx: &mut TestAppContext,
    pending: Vec<PendingApprovalSummary>,
) -> (Opened, &mut VisualTestContext) {
    use crate::keyboard_test_support::{host_document, init_keyboard_runtime};

    init_keyboard_runtime(cx);
    // The host's runtime answers from its own threads, starting with the
    // requests the view sends as it is built, so waiting must be allowed
    // before any of that exists.
    cx.executor().allow_parking();
    cx.update(|cx| {
        let host = cx.new(|_| dbflux_ui_base::toast::ToastHost::new());
        cx.set_global(dbflux_ui_base::toast::ToastGlobal { host });
    });
    let app_state = cx.update(|cx| {
        cx.new(|_| {
            let storage_runtime = dbflux_storage::bootstrap::StorageRuntime::in_memory()
                .expect("isolated storage runtime");
            dbflux_ui_base::AppStateEntity::new_with_storage_runtime(storage_runtime)
                .expect("test storage setup")
        })
    });

    let held = Arc::new(Held {
        pending: Mutex::new(pending),
        decision: Mutex::new(None),
    });
    let machine = machine_holding(held.clone());
    let directory = tempfile::tempdir().expect("temp dir");
    let machines = fleet(directory.path(), &[("vps-agents", &machine)]);
    let host = Arc::new(MachinesHost::new(machines.links.clone()).expect("host"));
    let machine_id = machines.records[0].id().to_string();
    host.connect(&machine_id).expect("the link starts");

    let (document, window) = host_document(
        cx,
        {
            let app_state = app_state.clone();
            let host = host.clone();
            move |window, cx| {
                cx.new(|cx| McpApprovalsView::with_machines_host(app_state, Some(host), window, cx))
            }
        },
        |view, _cx| view.active_context(),
        |view, command, window, cx| view.dispatch_command(command, window, cx),
    );
    let view = window.update(|_, cx| document.read(cx).document.clone());
    let opened = Opened {
        view,
        machine,
        held,
        host,
        machine_id,
        _directory: directory,
    };
    wait_for(window, &opened, |view| {
        view.machines
            .source(&opened.machine_id)
            .is_some_and(|source| source.reachable() && !source.book.items().is_empty())
    });
    (opened, window)
}

/// Lets the host's runtime answer: it wakes the test from other threads.
fn wait_for(
    window: &mut VisualTestContext,
    opened: &Opened,
    mut done: impl FnMut(&McpApprovalsView) -> bool,
) {
    window.executor().allow_parking();
    for _ in 0..500 {
        window.run_until_parked();
        if window.update(|_, cx| done(opened.view.read(cx))) {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    panic!("the approvals view did not settle");
}

fn machine_key(opened: &Opened, pending_id: &str) -> RowKey {
    RowKey::Machine {
        machine_id: opened.machine_id.clone(),
        pending_id: pending_id.to_string(),
    }
}

fn row_ids(opened: &Opened, window: &mut VisualTestContext) -> Vec<String> {
    window.update(|_, cx| {
        opened
            .view
            .read(cx)
            .merged_rows(cx)
            .into_iter()
            .map(|row| match row.key {
                RowKey::Local(id) => format!("local:{id}"),
                RowKey::Machine { pending_id, .. } => pending_id,
            })
            .collect()
    })
}

fn requests(opened: &Opened) -> Vec<OperatorOp> {
    opened.machine.requests()
}

fn select(opened: &Opened, window: &mut VisualTestContext, pending_id: &str) {
    let key = machine_key(opened, pending_id);
    opened
        .view
        .update(window, |view, cx| view.select_key(&key, cx));
    wait_for(window, opened, |view| {
        matches!(
            view.machines
                .selected_source()
                .and_then(|source| source.details.get(pending_id)),
            Some(DetailState::Loaded(_)) | Some(DetailState::Failed(_))
        )
    });
}

#[gpui::test]
fn the_calls_of_a_machine_join_the_list_oldest_first_tagged_with_the_machine(
    cx: &mut TestAppContext,
) {
    let (opened, window) = open_view(
        cx,
        vec![
            summary("b", "delete_records", 200),
            summary("a", "update_records", 100),
        ],
    );

    assert_eq!(row_ids(&opened, window), ["a", "b"]);
    window.update(|_, cx| {
        let view = opened.view.read(cx);
        let rows = view.merged_rows(cx);
        assert_eq!(rows[0].machine_name.as_deref(), Some("vps-agents"));
        assert_eq!(rows[0].connection, "profile-1");
        assert_eq!(
            view.live_text().as_deref(),
            Some("Live from this computer and 1 machine")
        );
        assert_eq!(view.pending_header_text(rows.len()), "Pending · 2");
    });
}

#[gpui::test]
fn selecting_a_machine_call_reads_its_full_detail_from_the_machine(cx: &mut TestAppContext) {
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);

    select(&opened, window, "a");

    window.update(|_, cx| {
        let view = opened.view.read(cx);
        let Some(DetailState::Loaded(detail)) = view
            .machines
            .selected_source()
            .and_then(|source| source.details.get("a"))
        else {
            panic!("the detail did not load");
        };
        assert_eq!(detail.runs_as.as_deref(), Some("app_rw"));
        assert_eq!(detail.transaction_mode, "single_statement");
        assert_eq!(view.selected_key(), Some(machine_key(&opened, "a")));
    });
    assert!(requests(&opened).iter().any(|op| matches!(
        op,
        OperatorOp::GetPendingApproval { pending_id } if pending_id == "a"
    )));
}

#[gpui::test]
fn approving_sends_the_decision_to_the_machine_and_the_call_leaves_the_list(
    cx: &mut TestAppContext,
) {
    let (opened, window) = open_view(
        cx,
        vec![
            summary("a", "update_records", 100),
            summary("b", "delete_records", 200),
        ],
    );
    select(&opened, window, "a");

    window.update(|window, cx| {
        opened
            .view
            .update(cx, |view, cx| view.approve_selected(window, cx));
    });
    wait_for(window, &opened, |view| {
        view.machines
            .source(&opened.machine_id)
            .is_some_and(|source| source.book.items().len() == 1)
    });

    assert!(requests(&opened).iter().any(|op| matches!(
        op,
        OperatorOp::ApproveExecution { pending_id } if pending_id == "a"
    )));
    assert_eq!(row_ids(&opened, window), ["b"]);
    window.update(|_, cx| {
        assert_eq!(
            opened.view.read(cx).selected_key(),
            Some(machine_key(&opened, "b")),
            "the selection moves on to the next call"
        );
    });
}

#[gpui::test]
fn rejecting_sends_the_typed_reason(cx: &mut TestAppContext) {
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);
    select(&opened, window, "a");
    let reason = window.update(|_, cx| opened.view.read(cx).reject_reason.clone());
    reason.update_in(window, |input, window, cx| {
        input.set_value("hold until the close", window, cx)
    });

    window.update(|window, cx| {
        opened
            .view
            .update(cx, |view, cx| view.reject_selected(window, cx));
    });
    wait_for(window, &opened, |view| {
        view.machines
            .source(&opened.machine_id)
            .is_some_and(|source| source.book.items().is_empty())
    });

    assert!(requests(&opened).iter().any(|op| matches!(
        op,
        OperatorOp::RejectExecution { pending_id, reason }
            if pending_id == "a" && reason.as_deref() == Some("hold until the close")
    )));
}

#[gpui::test]
fn a_pushed_approval_is_added_and_marked_new_without_moving_the_selection(cx: &mut TestAppContext) {
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);
    select(&opened, window, "a");
    let arrived = summary("c", "create_index", 300);

    opened.machine.push(OperatorEvent::ApprovalPending {
        approval: arrived.clone(),
    });
    wait_for(window, &opened, |view| {
        view.machines
            .source(&opened.machine_id)
            .is_some_and(|source| source.book.items().len() == 2)
    });

    assert_eq!(row_ids(&opened, window), ["a", "c"]);
    window.update(|_, cx| {
        let view = opened.view.read(cx);
        let fresh = view
            .merged_rows(cx)
            .into_iter()
            .map(|row| (row.tool_id, row.fresh))
            .collect::<Vec<_>>();
        assert_eq!(
            fresh,
            [
                ("update_records".to_string(), false),
                ("create_index".to_string(), true)
            ]
        );
        assert_eq!(view.selected_key(), Some(machine_key(&opened, "a")));
    });
}

#[gpui::test]
fn a_call_decided_elsewhere_leaves_the_list_and_moves_a_selection_that_stood_on_it(
    cx: &mut TestAppContext,
) {
    let (opened, window) = open_view(
        cx,
        vec![
            summary("a", "update_records", 100),
            summary("b", "delete_records", 200),
        ],
    );
    select(&opened, window, "a");

    opened.machine.push(OperatorEvent::ApprovalDecided {
        approval: summary("a", "update_records", 100),
    });
    wait_for(window, &opened, |view| {
        view.machines
            .source(&opened.machine_id)
            .is_some_and(|source| source.book.items().len() == 1)
    });

    assert_eq!(row_ids(&opened, window), ["b"]);
    window.update(|_, cx| {
        assert_eq!(
            opened.view.read(cx).selected_key(),
            Some(machine_key(&opened, "b"))
        );
    });
}

#[gpui::test]
fn a_missing_audit_row_keeps_the_call_on_screen_and_blocks_a_second_decision(
    cx: &mut TestAppContext,
) {
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);
    select(&opened, window, "a");
    *opened.held.decision.lock().expect("decision") = Some(OperatorReply::Error {
        code: error_code::AUDIT_UNAVAILABLE.to_string(),
        message: "no audit row".to_string(),
        confirmation: None,
        file_kind: None,
    });

    window.update(|window, cx| {
        opened
            .view
            .update(cx, |view, cx| view.approve_selected(window, cx));
    });
    wait_for(window, &opened, |view| {
        view.machines
            .source(&opened.machine_id)
            .is_some_and(|source| source.notes.contains_key("a"))
    });
    window.update(|window, cx| {
        opened
            .view
            .update(cx, |view, cx| view.approve_selected(window, cx));
    });
    window.run_until_parked();

    window.update(|_, cx| {
        let view = opened.view.read(cx);
        let source = view.machines.source(&opened.machine_id).expect("source");
        assert_eq!(
            source.notes.get("a"),
            Some(&Note::NotAudited {
                decision: Decision::Approve,
                message: "no audit row".to_string()
            })
        );
        assert_eq!(source.book.items().len(), 1, "it stays listed");
    });
    let approvals = requests(&opened)
        .iter()
        .filter(|op| matches!(op, OperatorOp::ApproveExecution { .. }))
        .count();
    assert_eq!(approvals, 1, "the decision is not sent twice");
}

#[gpui::test]
fn a_call_that_is_no_longer_pending_says_so_and_leaves_the_list(cx: &mut TestAppContext) {
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);
    select(&opened, window, "a");
    *opened.held.decision.lock().expect("decision") = Some(OperatorReply::Error {
        code: error_code::PENDING_NOT_FOUND.to_string(),
        message: "gone".to_string(),
        confirmation: None,
        file_kind: None,
    });

    window.update(|window, cx| {
        opened
            .view
            .update(cx, |view, cx| view.reject_selected(window, cx));
    });
    wait_for(window, &opened, |view| {
        view.machines
            .source(&opened.machine_id)
            .is_some_and(|source| source.notes.get("a") == Some(&Note::Gone))
    });

    assert!(row_ids(&opened, window).is_empty());
}

#[gpui::test]
fn a_machine_that_cannot_be_reached_blocks_decisions_and_marks_its_rows(cx: &mut TestAppContext) {
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);
    select(&opened, window, "a");

    opened.host.disconnect(&opened.machine_id);
    wait_for(window, &opened, |view| {
        view.machines
            .source(&opened.machine_id)
            .is_some_and(|source| matches!(source.reach, Reach::Down { .. }))
    });
    window.update(|window, cx| {
        opened
            .view
            .update(cx, |view, cx| view.approve_selected(window, cx));
    });
    window.run_until_parked();

    assert!(
        !requests(&opened)
            .iter()
            .any(|op| matches!(op, OperatorOp::ApproveExecution { .. })),
        "nothing is sent to a machine that is not there"
    );
    window.update(|_, cx| {
        let view = opened.view.read(cx);
        assert!(view.merged_rows(cx)[0].stale);
        assert_eq!(
            view.pending_header_text(1),
            "Pending · 1 · vps-agents not reachable"
        );
    });
}

#[gpui::test]
fn the_source_chips_narrow_the_list_and_toggle_back(cx: &mut TestAppContext) {
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);
    let id = opened.machine_id.clone();

    opened.view.update(window, |view, cx| {
        view.set_filter(SourceFilter::Only(Origin::ThisComputer), cx);
    });
    assert!(row_ids(&opened, window).is_empty());

    opened.view.update(window, |view, cx| {
        view.set_filter(SourceFilter::Only(Origin::ThisComputer), cx);
    });
    assert_eq!(row_ids(&opened, window), ["a"]);

    opened.view.update(window, |view, cx| {
        view.set_filter(SourceFilter::Only(Origin::Machine { id }), cx);
    });
    assert_eq!(row_ids(&opened, window), ["a"]);
}

#[gpui::test]
fn the_keys_move_over_the_merged_list(cx: &mut TestAppContext) {
    let (opened, window) = open_view(
        cx,
        vec![
            summary("a", "update_records", 100),
            summary("b", "delete_records", 200),
        ],
    );
    select(&opened, window, "a");

    opened
        .view
        .update(window, |view, cx| view.move_selection(1, cx));
    window.run_until_parked();

    window.update(|_, cx| {
        assert_eq!(
            opened.view.read(cx).selected_key(),
            Some(machine_key(&opened, "b"))
        );
    });
}

#[gpui::test]
fn the_approvals_tab_with_machine_calls_is_covered(cx: &mut TestAppContext) {
    use crate::keyboard_coverage::MCP_APPROVALS;
    use dbflux_ui_base::keyboard_coverage::{Coverage, FrameCapture};

    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);
    select(&opened, window, "a");
    let menu: Vec<String> = window.update(|_, cx| {
        opened
            .view
            .read(cx)
            .pane_actions(&opened.view)
            .into_iter()
            .map(|action| action.id.to_string())
            .collect()
    });
    assert!(menu.iter().any(|id| id == "approval-filter-local"));

    let capture = FrameCapture::observe(window);
    let checked = Coverage::new(MCP_APPROVALS)
        .with_menu_entries(menu)
        .assert_covered(&capture.frame(window));

    assert!(
        checked.iter().any(|id| id.starts_with("approvals-filter-")),
        "{checked:?}"
    );
}

fn frame_of(window: &mut VisualTestContext) -> gpui::AccessibilityFrame {
    dbflux_ui_base::keyboard_coverage::FrameCapture::observe(window).frame(window)
}

fn bounds_of(frame: &gpui::AccessibilityFrame, id: &str) -> gpui::Bounds<gpui::Pixels> {
    frame
        .nodes()
        .find(|(_, node)| node.id() == id)
        .map(|(_, node)| node.bounds())
        .unwrap_or_else(|| panic!("{id} was not drawn"))
}

#[gpui::test]
fn the_reason_field_says_what_the_text_is_for(cx: &mut TestAppContext) {
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);
    select(&opened, window, "a");

    let frame = frame_of(window);
    let placeholder = frame
        .nodes()
        .find(|(_, node)| node.id() == "approval-reject-reason")
        .and_then(|(_, node)| frame.accessibility_node(node))
        .and_then(|node| node.placeholder().map(str::to_string));

    assert_eq!(
        placeholder.as_deref(),
        Some("Reason (sent back to the agent when rejecting)")
    );
}

#[gpui::test]
fn the_detail_lays_its_seven_fields_out_in_rows_of_four(cx: &mut TestAppContext) {
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);
    select(&opened, window, "a");

    let frame = frame_of(window);
    let client = bounds_of(&frame, "approval-field-client");
    let classification = bounds_of(&frame, "approval-field-classification");
    let policy = bounds_of(&frame, "approval-field-policy");
    let rows = bounds_of(&frame, "approval-field-rows-affected");
    let transaction = bounds_of(&frame, "approval-field-transaction");

    assert_eq!(client.origin.y, classification.origin.y);
    assert!(classification.origin.x > client.origin.x);
    assert_eq!(policy.origin.y, client.origin.y);
    assert!(rows.origin.y > client.origin.y);
    assert_eq!(rows.origin.x, client.origin.x);
    assert_eq!(rows.origin.y, transaction.origin.y);
    assert!(transaction.origin.x > rows.origin.x);
}

#[gpui::test]
fn the_classification_chip_keeps_its_own_width(cx: &mut TestAppContext) {
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);
    select(&opened, window, "a");

    let frame = frame_of(window);
    let field = bounds_of(&frame, "approval-field-classification");
    let chip = bounds_of(&frame, "approval-classification");

    assert!(
        chip.size.width < field.size.width / 2.0,
        "the chip is {:?} wide in a field {:?} wide",
        chip.size.width,
        field.size.width
    );
}

#[gpui::test]
fn a_long_policy_wraps_instead_of_being_cut_off(cx: &mut TestAppContext) {
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);
    select(&opened, window, "a");

    let frame = frame_of(window);
    let policy = bounds_of(&frame, "approval-field-policy");
    let transaction = bounds_of(&frame, "approval-field-transaction");

    assert!(
        policy.size.height > transaction.size.height,
        "the policy ({:?}) is no taller than a one-line field ({:?})",
        policy.size.height,
        transaction.size.height
    );
}

#[gpui::test]
fn the_sample_is_a_framed_table_with_its_header(cx: &mut TestAppContext) {
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);
    select(&opened, window, "a");

    let frame = frame_of(window);
    let table = frame
        .nodes()
        .find(|(_, node)| node.id() == "approval-sample")
        .map(|(_, node)| node.content_text().to_string())
        .expect("the sample table is drawn");

    for expected in ["id", "status", "47120", "failed"] {
        assert!(table.contains(expected), "{expected} is not in {table:?}");
    }
    let frame_bounds = bounds_of(&frame, "approval-sample");
    assert!(
        frame_bounds.size.height >= gpui::px(60.0),
        "a header row and a row: {frame_bounds:?}"
    );
}

#[gpui::test]
fn the_plan_block_is_drawn_as_code(cx: &mut TestAppContext) {
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);
    select(&opened, window, "a");

    let frame = frame_of(window);
    let plan = frame
        .nodes()
        .find(|(_, node)| node.id() == "approval-plan")
        .map(|(_, node)| node.content_text().to_string())
        .expect("the plan is drawn");

    assert!(plan.contains("UPDATE"), "{plan:?}");
    assert!(plan.contains("public.orders"), "{plan:?}");
}

#[test]
fn the_plan_is_colored_in_the_language_the_machine_names() {
    let mut detail = detail_of(&summary("a", "update_records", 100));
    let (statement, language) = super::detail::plan_source(&detail);
    assert_eq!(
        language.as_deref(),
        Some("sql"),
        "the machine names the language by its editor mode"
    );
    assert_eq!(statement, "UPDATE public.orders\nSET status = 'refunded'");

    detail.plan.language = Some("javascript".to_string());
    let (shown, language) = super::detail::plan_source(&detail);
    assert_eq!(language.as_deref(), Some("javascript"));
    assert_eq!(
        shown, "UPDATE public.orders SET status = 'refunded'",
        "only a SQL statement is laid out"
    );

    for not_canonical in ["Sql", "MongoQuery", "Klingon"] {
        detail.plan.language = Some(not_canonical.to_string());
        assert_eq!(
            super::detail::plan_source(&detail).1,
            None,
            "{not_canonical} is not a grammar the machine names"
        );
    }

    detail.plan.text = None;
    detail.plan.arguments = serde_json::json!({ "table": "orders" });
    let (statement, language) = super::detail::plan_source(&detail);
    assert!(statement.contains("\"table\": \"orders\""), "{statement}");
    assert_eq!(language.as_deref(), Some("json"));
}

#[gpui::test]
fn the_plan_statement_gets_syntax_colors_from_the_sql_grammar(cx: &mut TestAppContext) {
    let (_opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);
    let detail = detail_of(&summary("a", "update_records", 100));
    let (statement, language) = super::detail::plan_source(&detail);
    let language = language.expect("the plan has a grammar");

    dbflux_components::highlighting::register_languages();
    let runs = window.update(|_, cx| bolt::syntax::highlight(&language, &statement, cx));

    assert!(
        runs.iter().any(|(_, style)| style.color.is_some()),
        "the highlighter colors the statement: {runs:?}"
    );
}

#[test]
fn an_environment_takes_the_tone_the_sidebar_gives_it() {
    use dbflux_components::primitives::BadgeTone;

    let tone = super::detail::environment_tone;
    assert_eq!(tone("development"), BadgeTone::Info);
    assert_eq!(tone("staging"), BadgeTone::Warning);
    assert_eq!(tone("production"), BadgeTone::Danger);
    assert_eq!(tone("qa-lab"), BadgeTone::Neutral);
}

#[test]
fn an_environment_is_known_only_by_its_id() {
    for environment in dbflux_core::ConnectionEnvironment::ALL {
        assert_eq!(
            super::detail::known_environment(environment.as_str()),
            Some(environment)
        );
    }
    for not_an_id in ["Development", "Staging", "Production", "Qa-Lab"] {
        assert_eq!(
            super::detail::known_environment(not_an_id),
            None,
            "{not_an_id} is not an environment id"
        );
    }
}

#[gpui::test]
fn the_status_bar_counts_every_call_that_waits(cx: &mut TestAppContext) {
    let (opened, window) = open_view(
        cx,
        vec![
            summary("a", "update_records", 100),
            summary("b", "delete_records", 200),
        ],
    );

    window.update(|_, cx| {
        let view = opened.view.read(cx);
        assert_eq!(view.pending_total(), 2);
        assert_eq!(view.status_segments().len(), 1);
    });
    opened.view.update(window, |view, cx| {
        view.set_filter(SourceFilter::Only(Origin::ThisComputer), cx);
    });
    window.update(|_, cx| {
        assert_eq!(
            opened.view.read(cx).pending_total(),
            2,
            "a filter does not change how many wait"
        );
    });
}

#[gpui::test]
fn clicking_a_source_chip_narrows_the_list(cx: &mut TestAppContext) {
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);

    let chip = bounds_of(&frame_of(window), "approvals-filter-local");
    window.simulate_click(chip.center(), gpui::Modifiers::default());

    assert!(row_ids(&opened, window).is_empty());
}

#[gpui::test]
fn a_machine_notification_selects_its_call_in_the_open_view(cx: &mut TestAppContext) {
    let (opened, window) = open_view(
        cx,
        vec![
            summary("a", "update_records", 100),
            summary("b", "delete_records", 200),
        ],
    );
    window.update(|_, cx| {
        let app_state = opened.view.read(cx).app_state.clone();
        app_state.update(cx, |state, cx| {
            state.pending_machine_approval_focus =
                Some((opened.machine_id.clone(), "b".to_string()));
            cx.notify();
        });
    });

    wait_for(window, &opened, |view| {
        view.selected_key() == Some(machine_key(&opened, "b"))
    });

    window.update(|_, cx| {
        let view = opened.view.read(cx);
        let leftover = view
            .app_state
            .read(cx)
            .pending_machine_approval_focus
            .clone();
        assert_eq!(leftover, None, "the view consumed the request");
    });
}

#[gpui::test]
fn a_request_to_show_a_machine_selects_its_source_in_the_open_view(cx: &mut TestAppContext) {
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);

    window.update(|_, cx| McpApprovalsView::request_machine_source(opened.machine_id.clone(), cx));
    window.run_until_parked();

    window.update(|_, cx| {
        assert_eq!(
            opened.view.read(cx).machines.filter,
            SourceFilter::Only(Origin::Machine {
                id: opened.machine_id.clone()
            })
        );
    });
}

#[gpui::test]
fn a_view_opened_after_the_request_starts_on_the_machines_source(cx: &mut TestAppContext) {
    use crate::keyboard_test_support::init_keyboard_runtime;

    init_keyboard_runtime(cx);
    cx.update(|cx| McpApprovalsView::request_machine_source("machine-7".to_string(), cx));
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);

    window.update(|_, cx| {
        assert_eq!(
            opened.view.read(cx).machines.filter,
            SourceFilter::Only(Origin::Machine {
                id: "machine-7".to_string()
            })
        );
    });
}

#[gpui::test]
fn a_request_to_show_a_machine_is_taken_once(cx: &mut TestAppContext) {
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);
    window.update(|_, cx| McpApprovalsView::request_machine_source(opened.machine_id.clone(), cx));
    window.run_until_parked();
    window.update(|_, cx| {
        opened
            .view
            .update(cx, |view, cx| view.set_filter(SourceFilter::All, cx));
    });
    window.run_until_parked();

    window.update(|_, cx| {
        assert_eq!(
            opened.view.read(cx).machines.filter,
            SourceFilter::All,
            "the chosen filter is not reset by a request already followed"
        );
    });
}

#[test]
fn a_statement_is_laid_out_on_lines_without_changing_a_character() {
    use super::plan_layout::lay_out;

    let one_line = "UPDATE public.orders SET status = 'refunded', note = 'a WHERE b', \
        updated_at = now() WHERE status = 'failed' AND created_at BETWEEN 'a' AND 'b' \
        OR id IN (SELECT id FROM t WHERE x = 1 AND y = 2)";
    let laid_out = lay_out(one_line);

    assert_eq!(
        laid_out,
        "UPDATE public.orders\n\
         SET status = 'refunded', note = 'a WHERE b', updated_at = now()\n\
         WHERE status = 'failed'\n  \
         AND created_at BETWEEN 'a' AND 'b'\n  \
         OR id IN (SELECT id FROM t WHERE x = 1 AND y = 2)"
    );
    let squeezed = |text: &str| text.split_whitespace().collect::<Vec<_>>().join(" ");
    assert_eq!(
        squeezed(&laid_out),
        squeezed(one_line),
        "only whitespace moved"
    );

    assert_eq!(
        lay_out("DELETE FROM public.sessions WHERE id = 1"),
        "DELETE FROM public.sessions\nWHERE id = 1"
    );
    assert_eq!(
        lay_out("SELECT a FROM t WHERE b = 1"),
        "SELECT a\nFROM t\nWHERE b = 1"
    );
    assert_eq!(lay_out("UPDATE t\nSET a = 1"), "UPDATE t\nSET a = 1");
    assert_eq!(
        lay_out("TRUNCATE TABLE public.orders"),
        "TRUNCATE TABLE public.orders"
    );
}

#[cfg(feature = "telemetry")]
fn enable_basic_telemetry(
    state: &Entity<dbflux_ui_base::AppStateEntity>,
    cx: &mut impl AppContext,
) {
    state.update(cx, |app, _| {
        let now = chrono::Utc::now();
        app.initialize_telemetry(dbflux_app::telemetry::TelemetryConfig::default(), now)
            .expect("telemetry");
        app.set_telemetry_level(dbflux_app::telemetry::TelemetryLevel::Basic, now)
            .expect("basic");
        app.telemetry_mut()
            .expect("scheduler")
            .disclosure_dismissed(now)
            .expect("disclosure");
    });
}

#[cfg(feature = "telemetry")]
fn usage_counters(
    state: &Entity<dbflux_ui_base::AppStateEntity>,
    cx: &mut impl AppContext,
) -> serde_json::Value {
    state.update(cx, |app, _| {
        let scheduler = app.telemetry_mut().expect("scheduler");
        scheduler
            .prepare(chrono::Utc::now(), "en")
            .expect("prepare");
        serde_json::to_value(scheduler.state()).expect("state")["counters"].clone()
    })
}

#[cfg(feature = "telemetry")]
#[gpui::test]
fn a_decision_the_machine_applied_counts_machine_approval(cx: &mut TestAppContext) {
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);
    let state = window.update(|_, cx| opened.view.read(cx).app_state.clone());
    enable_basic_telemetry(&state, window);
    select(&opened, window, "a");

    window.update(|window, cx| {
        opened
            .view
            .update(cx, |view, cx| view.approve_selected(window, cx));
    });
    wait_for(window, &opened, |view| {
        view.machines
            .source(&opened.machine_id)
            .is_some_and(|source| source.book.items().is_empty())
    });

    assert_eq!(usage_counters(&state, window)["machine_approval"], 1);
}

#[cfg(feature = "telemetry")]
#[gpui::test]
fn nothing_is_counted_when_no_decision_was_sent(cx: &mut TestAppContext) {
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);
    let state = window.update(|_, cx| opened.view.read(cx).app_state.clone());
    enable_basic_telemetry(&state, window);

    select(&opened, window, "a");

    assert!(
        usage_counters(&state, window)
            .get("machine_approval")
            .is_none()
    );
}

#[gpui::test]
fn a_list_requested_before_a_push_does_not_undo_it(cx: &mut TestAppContext) {
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);
    let list_reads = |opened: &Opened| {
        requests(opened)
            .iter()
            .filter(|op| matches!(op, OperatorOp::ListPendingApprovals))
            .count()
    };
    opened.host.disconnect(&opened.machine_id);
    wait_for(window, &opened, |_| {
        opened.host.link_state(&opened.machine_id) == Some(dbflux_machine_link::LinkState::Stopped)
    });
    opened
        .machine
        .hold(|op| matches!(op, OperatorOp::ListPendingApprovals));
    let before = list_reads(&opened);
    opened
        .host
        .reconnect(&opened.machine_id)
        .expect("the link restarts");
    wait_for(window, &opened, |_| list_reads(&opened) > before);

    let arrived = summary("c", "create_index", 300);
    opened.machine.push(OperatorEvent::ApprovalPending {
        approval: arrived.clone(),
    });
    wait_for(window, &opened, |view| {
        view.machines
            .source(&opened.machine_id)
            .is_some_and(|source| source.book.items().len() == 2)
    });
    opened.machine.release(OperatorReply::PendingApprovals {
        pending: vec![summary("b", "delete_records", 200)],
    });
    wait_for(window, &opened, |view| {
        view.machines
            .source(&opened.machine_id)
            .is_some_and(|source| {
                source
                    .book
                    .items()
                    .iter()
                    .any(|item| item.pending_id == "b")
            })
    });

    assert_eq!(row_ids(&opened, window), ["b", "c"]);
}

#[gpui::test]
fn a_replaced_link_is_followed_again_and_decisions_come_back(cx: &mut TestAppContext) {
    let (opened, window) = open_view(cx, vec![summary("a", "update_records", 100)]);
    select(&opened, window, "a");
    opened.host.disconnect(&opened.machine_id);
    wait_for(window, &opened, |view| {
        view.machines
            .source(&opened.machine_id)
            .is_some_and(|source| !source.reachable())
    });

    opened
        .host
        .reconnect(&opened.machine_id)
        .expect("the link restarts");
    let reachable = |view: &McpApprovalsView| {
        view.machines
            .source(&opened.machine_id)
            .is_some_and(|source| source.reachable())
    };
    for _ in 0..300 {
        // The view looks for the new link on a timer.
        window
            .executor()
            .advance_clock(std::time::Duration::from_secs(1));
        window.run_until_parked();
        if window.update(|_, cx| reachable(opened.view.read(cx))) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(window.update(|_, cx| reachable(opened.view.read(cx))));

    select(&opened, window, "a");
    window.update(|window, cx| {
        opened
            .view
            .update(cx, |view, cx| view.approve_selected(window, cx));
    });
    wait_for(window, &opened, |_| {
        requests(&opened)
            .iter()
            .any(|op| matches!(op, OperatorOp::ApproveExecution { .. }))
    });
}
