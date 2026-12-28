//! The removal and replacement dialogs against a scripted machine: what they
//! ask, what they send, what they show for each answer, and that no value
//! outlives the request that carried it.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::{Arc, Mutex};

use dbflux_app::keymap::{Command, ContextId};
use dbflux_ipc::daemon_socket::{
    BoundAgent, ConfirmationChallenge, OperatorOp, OperatorReply, PendingApprovalSummary,
    ProfileImpact, ProfileSecretSlot, SecretKind, error_code,
};
use dbflux_machine_link::scripted::{ScriptedMachine, unscripted};
use dbflux_machine_link::{AdminRefusal, ShapeProblem};
use dbflux_ui_base::keyboard_coverage::{
    Coverage, FrameCapture, KeyboardPath, MODAL_CHROME, SurfaceRegistry,
};
use dbflux_ui_base::modals::test_host::host_modal;
use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};

use super::remove::Phase as RemovePhase;
use super::replace::Phase as ReplacePhase;
use super::{AdminTarget, RemoteAdminEvent, RemoveRemoteProfileDialog, ReplaceRemoteSecretDialog};
use crate::machines::panel::MachinesPanel;
use crate::machines::test_support::{enrolled_machine, test_host_with_connector, wait_until};

const REMOVE_DIALOG: SurfaceRegistry = SurfaceRegistry {
    name: "remove a connection from a machine dialog",
    contexts: &[ContextId::Modal],
    entries: &[
        (
            "remove-remote-profile-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
        (
            "remove-remote-profile-confirm",
            KeyboardPath::Command(Command::Execute),
        ),
        ("remove-remote-profile-follow-up", KeyboardPath::TabStop),
    ],
};

const REPLACE_DIALOG: SurfaceRegistry = SurfaceRegistry {
    name: "replace a secret of a machine's connection dialog",
    contexts: &[ContextId::Modal],
    entries: &[
        (
            "replace-remote-secret-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
        (
            "replace-remote-secret-confirm",
            KeyboardPath::Command(Command::Execute),
        ),
        ("replace-remote-secret-follow-up", KeyboardPath::TabStop),
        ("replace-remote-secret-kind-*", KeyboardPath::TabStop),
        ("replace-remote-secret-reveal", KeyboardPath::TabStop),
        (
            "replace-remote-secret-passphrase-reveal",
            KeyboardPath::TabStop,
        ),
    ],
};

fn challenge(token: &str) -> ConfirmationChallenge {
    ConfirmationChallenge {
        token: token.to_string(),
        phrase: "shop-eu".to_string(),
        reasons: vec!["production_removal".to_string()],
        expires_in_ms: 120_000,
    }
}

fn pending(tool: &str) -> PendingApprovalSummary {
    PendingApprovalSummary {
        pending_id: format!("pending-{tool}"),
        actor_id: "dbflux-agent-claude".to_string(),
        connection_id: "remote-1".to_string(),
        tool_id: tool.to_string(),
        classification: "Write".to_string(),
        status: "pending".to_string(),
        created_at_epoch_ms: 0,
    }
}

fn slot(kind: SecretKind) -> ProfileSecretSlot {
    ProfileSecretSlot {
        kind,
        stored: Some(true),
        detail: Some("app_rw on db-eu.example.com".to_string()),
    }
}

fn impact(production: bool, secrets: Vec<SecretKind>) -> ProfileImpact {
    ProfileImpact {
        profile_id: "remote-1".to_string(),
        name: "shop-eu".to_string(),
        driver: "postgres".to_string(),
        environment: production.then(|| "production".to_string()),
        requires_typed_confirmation: production,
        confirmation: production.then(|| challenge("first")),
        pending_approvals: Vec::new(),
        bound_agents: vec![BoundAgent {
            actor_id: "dbflux-agent-claude".to_string(),
            label: Some("Claude".to_string()),
            role_ids: Vec::new(),
            policy_ids: vec!["ask".to_string()],
            asks_approval: true,
        }],
        secrets: secrets.into_iter().map(slot).collect(),
        tunnel_host: Some("bastion-eu".to_string()),
        open_sessions: 0,
    }
}

fn error(code: &str, confirmation: Option<ConfirmationChallenge>) -> OperatorReply {
    OperatorReply::Error {
        code: code.to_string(),
        message: format!("{code} from the machine"),
        confirmation,
        file_kind: None,
    }
}

/// Answers `profile_impact` with `impact`, a removal or a replacement with the
/// scripted answers (the last repeats), and the listing with nothing.
fn machine(
    impact: ProfileImpact,
    removals: Vec<OperatorReply>,
    replacements: Vec<OperatorReply>,
) -> ScriptedMachine {
    let calls = Arc::new(Mutex::new((0usize, 0usize)));
    ScriptedMachine::new(move |op| match op {
        OperatorOp::ProfileImpact { .. } => OperatorReply::ProfileImpact {
            impact: Box::new(impact.clone()),
        },
        OperatorOp::RemoveProfile { .. } => {
            let mut calls = calls.lock().expect("calls");
            let reply = removals.get(calls.0).or_else(|| removals.last()).cloned();
            calls.0 += 1;
            reply.unwrap_or_else(|| unscripted(op))
        }
        OperatorOp::ReplaceSecret { .. } => {
            let mut calls = calls.lock().expect("calls");
            let reply = replacements
                .get(calls.1)
                .or_else(|| replacements.last())
                .cloned();
            calls.1 += 1;
            reply.unwrap_or_else(|| unscripted(op))
        }
        OperatorOp::ListProfiles => OperatorReply::Profiles {
            profiles: Vec::new(),
        },
        OperatorOp::StoreStatus => OperatorReply::StoreStatus {
            state: dbflux_ipc::daemon_socket::StoreState::Unlocked,
            started_at_epoch_ms: 0,
            unavailable_profiles: 0,
            agent_calls_refused: 0,
        },
        other => unscripted(other),
    })
}

fn removed() -> OperatorReply {
    OperatorReply::ProfileRemoved {
        profile_id: "remote-1".to_string(),
        agents_bound: 1,
        warning: None,
    }
}

fn replaced(kind: SecretKind) -> OperatorReply {
    OperatorReply::SecretReplaced {
        profile_id: "remote-1".to_string(),
        kind,
        sessions_closed: 1,
        warning: None,
    }
}

struct Opened<D> {
    dialog: Entity<D>,
    machine: ScriptedMachine,
    target: AdminTarget,
    events: Rc<RefCell<Vec<RemoteAdminEvent>>>,
    _subscription: gpui::Subscription,
    _directory: tempfile::TempDir,
}

fn open<D: gpui::EventEmitter<RemoteAdminEvent> + gpui::Render + 'static>(
    cx: &mut TestAppContext,
    machine: ScriptedMachine,
    connect: bool,
    build: impl FnOnce(Entity<MachinesPanel>, &mut gpui::Window, &mut gpui::Context<D>) -> D + 'static,
    show: impl FnOnce(&Entity<D>, AdminTarget, &mut VisualTestContext),
) -> (Opened<D>, &mut VisualTestContext) {
    cx.update(|cx| {
        let host = cx.new(|_| dbflux_ui_base::toast::ToastHost::new());
        cx.set_global(dbflux_ui_base::toast::ToastGlobal { host });
    });
    let (host, directory, _keyring) = test_host_with_connector(machine.connector());
    let panel_host = host.clone();
    let panel_slot: Rc<RefCell<Option<Entity<MachinesPanel>>>> = Rc::new(RefCell::new(None));
    let slot = panel_slot.clone();
    let (dialog, _outside, window) = host_modal(cx, move |window, cx| {
        let panel = cx.new(|cx| MachinesPanel::with_host(Ok(panel_host), cx));
        *slot.borrow_mut() = Some(panel.clone());
        build(panel, window, cx)
    });
    let record = enrolled_machine(&host, window);
    if let Some(panel) = panel_slot.borrow().clone() {
        panel.update(window, |panel, cx| panel.refresh(cx));
    }
    if connect {
        host.connect(record.id()).expect("the link starts");
        wait_until(window, |_| host.store_view(record.id()).is_some());
    }
    let target = AdminTarget {
        local_id: uuid::Uuid::new_v4(),
        machine_id: record.id().to_string(),
        machine_name: "vps-agents".to_string(),
        remote_id: "remote-1".to_string(),
        name: "shop-eu".to_string(),
    };
    let events = Rc::new(RefCell::new(Vec::new()));
    let sink = events.clone();
    let subscription = window.update(|_, cx| {
        cx.subscribe(&dialog, move |_, event: &RemoteAdminEvent, _| {
            sink.borrow_mut().push(event.clone());
        })
    });
    show(&dialog, target.clone(), window);
    window.run_until_parked();
    (
        Opened {
            dialog,
            machine,
            target,
            events,
            _subscription: subscription,
            _directory: directory,
        },
        window,
    )
}

fn open_remove(
    cx: &mut TestAppContext,
    impact: ProfileImpact,
    removals: Vec<OperatorReply>,
) -> (Opened<RemoveRemoteProfileDialog>, &mut VisualTestContext) {
    let (opened, window) = open(
        cx,
        machine(impact, removals, Vec::new()),
        true,
        RemoveRemoteProfileDialog::new,
        |dialog, target, window| {
            dialog.update_in(window, |dialog, window, cx| dialog.open(target, window, cx));
        },
    );
    // The impact answer comes from the machine's own thread; the dialog is
    // only asked about once it has left Loading.
    wait_until(window, |window| {
        remove_phase(&opened, window) != RemovePhase::Loading
    });
    (opened, window)
}

fn open_replace(
    cx: &mut TestAppContext,
    impact: ProfileImpact,
    replacements: Vec<OperatorReply>,
) -> (Opened<ReplaceRemoteSecretDialog>, &mut VisualTestContext) {
    let (opened, window) = open(
        cx,
        machine(impact, Vec::new(), replacements),
        true,
        ReplaceRemoteSecretDialog::new,
        |dialog, target, window| {
            dialog.update_in(window, |dialog, window, cx| dialog.open(target, window, cx));
        },
    );
    // The impact answer comes from the machine's own thread; the dialog is
    // only asked about once it has left Loading.
    wait_until(window, |window| {
        replace_phase(&opened, window) != ReplacePhase::Loading
    });
    (opened, window)
}

fn remove_phase(
    opened: &Opened<RemoveRemoteProfileDialog>,
    window: &mut VisualTestContext,
) -> RemovePhase {
    opened
        .dialog
        .read_with(window, |dialog, _| dialog.phase().clone())
}

fn replace_phase(
    opened: &Opened<ReplaceRemoteSecretDialog>,
    window: &mut VisualTestContext,
) -> ReplacePhase {
    opened
        .dialog
        .read_with(window, |dialog, _| dialog.phase().clone())
}

fn type_name(
    opened: &Opened<RemoveRemoteProfileDialog>,
    window: &mut VisualTestContext,
    value: &str,
) {
    let input = opened
        .dialog
        .read_with(window, |dialog, _| dialog.typed.clone());
    input.update_in(window, |input, window, cx| {
        input.set_value(value, window, cx)
    });
    window.run_until_parked();
}

fn removals(machine: &ScriptedMachine) -> Vec<OperatorOp> {
    machine
        .requests()
        .into_iter()
        .filter(|op| matches!(op, OperatorOp::RemoveProfile { .. }))
        .collect()
}

fn replacements(machine: &ScriptedMachine) -> Vec<OperatorOp> {
    machine
        .requests()
        .into_iter()
        .filter(|op| matches!(op, OperatorOp::ReplaceSecret { .. }))
        .collect()
}

fn visible<D: 'static>(
    dialog: &Entity<D>,
    window: &mut VisualTestContext,
    is_visible: impl Fn(&D) -> bool,
) -> bool {
    dialog.read_with(window, |dialog, _| is_visible(dialog))
}

// ---------------------------------------------------------------------------
// Removal
// ---------------------------------------------------------------------------

#[gpui::test]
fn the_removal_dialog_asks_the_machine_what_it_touches_before_it_offers_the_button(
    cx: &mut TestAppContext,
) {
    let (opened, window) = open_remove(
        cx,
        impact(false, vec![SecretKind::DatabasePassword]),
        vec![],
    );

    assert_eq!(remove_phase(&opened, window), RemovePhase::Confirm);
    opened.dialog.read_with(window, |dialog, cx| {
        assert!(
            dialog.can_confirm(cx),
            "a development connection needs no phrase"
        );
        assert!(!dialog.needs_typed_name());
    });
    assert!(opened.machine.requests().iter().any(
        |op| matches!(op, OperatorOp::ProfileImpact { profile_id } if profile_id == "remote-1")
    ),);
    assert!(
        removals(&opened.machine).is_empty(),
        "nothing is removed by opening"
    );
}

#[gpui::test]
fn a_production_connection_needs_its_exact_name_before_the_button_works(cx: &mut TestAppContext) {
    let (opened, window) = open_remove(
        cx,
        impact(true, vec![SecretKind::DatabasePassword]),
        vec![removed()],
    );

    opened.dialog.read_with(window, |dialog, cx| {
        assert!(dialog.needs_typed_name());
        assert!(!dialog.can_confirm(cx));
    });
    type_name(&opened, window, "shop-us");
    opened
        .dialog
        .read_with(window, |dialog, cx| assert!(!dialog.can_confirm(cx)));
    type_name(&opened, window, "shop-eu ");
    opened
        .dialog
        .read_with(window, |dialog, cx| assert!(!dialog.can_confirm(cx)));
    opened
        .dialog
        .update(window, |dialog, cx| dialog.confirm(cx));
    window.run_until_parked();
    assert!(
        removals(&opened.machine).is_empty(),
        "a wrong name sends nothing"
    );

    type_name(&opened, window, "shop-eu");
    opened
        .dialog
        .read_with(window, |dialog, cx| assert!(dialog.can_confirm(cx)));
}

#[gpui::test]
fn confirming_sends_the_challenge_token_with_the_typed_name_and_closes_on_removal(
    cx: &mut TestAppContext,
) {
    let (opened, window) = open_remove(
        cx,
        impact(true, vec![SecretKind::DatabasePassword]),
        vec![removed()],
    );
    type_name(&opened, window, "shop-eu");

    opened
        .dialog
        .update(window, |dialog, cx| dialog.confirm(cx));
    wait_until(window, |window| {
        !visible(&opened.dialog, window, |dialog| dialog.is_visible())
    });

    let sent = removals(&opened.machine);
    let [
        OperatorOp::RemoveProfile {
            profile_id,
            confirmation: Some(confirmation),
        },
    ] = sent.as_slice()
    else {
        panic!("one removal with its confirmation: {sent:?}");
    };
    assert_eq!(profile_id, "remote-1");
    assert_eq!(confirmation.token, "first");
    assert_eq!(confirmation.phrase, "shop-eu");
    // The machine's connections are listed again after it confirmed.
    wait_until(window, |_| {
        let requests = opened.machine.requests();
        requests
            .iter()
            .position(|op| matches!(op, OperatorOp::RemoveProfile { .. }))
            .is_some_and(|removed| {
                requests[removed..]
                    .iter()
                    .any(|op| matches!(op, OperatorOp::ListProfiles))
            })
    });
}

#[gpui::test]
fn a_turned_away_name_keeps_the_confirmation_with_the_machines_fresh_challenge(
    cx: &mut TestAppContext,
) {
    let (opened, window) = open_remove(
        cx,
        impact(true, vec![SecretKind::DatabasePassword]),
        vec![
            error("confirmation_refused", Some(challenge("second"))),
            removed(),
        ],
    );
    type_name(&opened, window, "shop-eu");
    opened
        .dialog
        .update(window, |dialog, cx| dialog.confirm(cx));
    wait_until(window, |window| {
        remove_phase(&opened, window) == RemovePhase::Confirm
            && opened
                .dialog
                .read_with(window, |dialog, _| dialog.name_refused)
    });

    // The refused token is spent: the dialog sends the fresh one next time.
    type_name(&opened, window, "shop-eu");
    opened
        .dialog
        .update(window, |dialog, cx| dialog.confirm(cx));
    wait_until(window, |window| {
        !visible(&opened.dialog, window, |dialog| dialog.is_visible())
    });

    let tokens: Vec<String> = removals(&opened.machine)
        .into_iter()
        .filter_map(|op| match op {
            OperatorOp::RemoveProfile {
                confirmation: Some(confirmation),
                ..
            } => Some(confirmation.token),
            _ => None,
        })
        .collect();
    assert_eq!(tokens, ["first", "second"]);
}

#[gpui::test]
fn pending_approvals_refuse_the_removal_and_lead_to_the_approvals(cx: &mut TestAppContext) {
    let (opened, window) = open_remove(
        cx,
        impact(false, vec![SecretKind::DatabasePassword]),
        vec![OperatorReply::RemovalRefused {
            code: error_code::APPROVALS_PENDING.to_string(),
            message: "two calls".to_string(),
            pending: vec![pending("update_records"), pending("alter_table")],
        }],
    );
    opened
        .dialog
        .update(window, |dialog, cx| dialog.confirm(cx));
    wait_until(window, |window| {
        matches!(
            remove_phase(&opened, window),
            RemovePhase::Refused(AdminRefusal::ApprovalsPending { .. })
        )
    });

    assert!(visible(&opened.dialog, window, |dialog| dialog.is_visible()));
    opened
        .dialog
        .update(window, |dialog, cx| dialog.retry_or_follow_up(cx));
    window.run_until_parked();
    assert_eq!(
        *opened.events.borrow(),
        vec![
            RemoteAdminEvent::Closed,
            RemoteAdminEvent::OpenApprovals {
                machine_id: opened.target.machine_id.clone()
            }
        ]
    );
}

#[gpui::test]
fn a_locked_store_refuses_the_removal_and_leads_to_the_unlock(cx: &mut TestAppContext) {
    let (opened, window) = open_remove(
        cx,
        impact(false, vec![SecretKind::DatabasePassword]),
        vec![error("secrets_locked", None)],
    );
    opened
        .dialog
        .update(window, |dialog, cx| dialog.confirm(cx));
    wait_until(window, |window| {
        remove_phase(&opened, window) == RemovePhase::Refused(AdminRefusal::StoreLocked)
    });

    opened
        .dialog
        .update(window, |dialog, cx| dialog.retry_or_follow_up(cx));
    window.run_until_parked();

    assert!(
        opened
            .events
            .borrow()
            .contains(&RemoteAdminEvent::OpenUnlock {
                machine_id: opened.target.machine_id.clone()
            })
    );
}

#[gpui::test]
fn a_machine_without_a_store_is_not_called_locked(cx: &mut TestAppContext) {
    let (opened, window) = open_remove(
        cx,
        impact(false, vec![SecretKind::DatabasePassword]),
        vec![error("store_not_initialized", None)],
    );
    opened
        .dialog
        .update(window, |dialog, cx| dialog.confirm(cx));
    wait_until(window, |window| {
        remove_phase(&opened, window) == RemovePhase::Refused(AdminRefusal::StoreNotInitialized)
    });

    let frame = frame_of(window);
    assert!(drawn(&frame, "remove-remote-profile-no-store"));
    assert!(!drawn(&frame, "remove-remote-profile-locked"));
}

#[gpui::test]
fn an_audit_failure_keeps_the_connection_and_offers_another_try(cx: &mut TestAppContext) {
    let (opened, window) = open_remove(
        cx,
        impact(false, vec![SecretKind::DatabasePassword]),
        vec![error("audit_unavailable", None), removed()],
    );
    opened
        .dialog
        .update(window, |dialog, cx| dialog.confirm(cx));
    wait_until(window, |window| {
        matches!(
            remove_phase(&opened, window),
            RemovePhase::Refused(AdminRefusal::AuditUnavailable { .. })
        )
    });

    opened
        .dialog
        .update(window, |dialog, cx| dialog.retry_or_follow_up(cx));
    wait_until(window, |window| {
        remove_phase(&opened, window) == RemovePhase::Confirm
    });
    assert_eq!(
        removals(&opened.machine).len(),
        1,
        "asking again sends nothing by itself"
    );
}

#[gpui::test]
fn a_machine_that_cannot_be_reached_is_reported_and_nothing_is_sent(cx: &mut TestAppContext) {
    let (opened, window) = open(
        cx,
        machine(impact(false, vec![]), vec![removed()], Vec::new()),
        false,
        RemoveRemoteProfileDialog::new,
        |dialog, target, window| {
            dialog.update_in(window, |dialog, window, cx| dialog.open(target, window, cx));
        },
    );

    wait_until(window, |window| {
        matches!(
            remove_phase(&opened, window),
            RemovePhase::Refused(AdminRefusal::Unreachable { .. })
        )
    });
    assert!(
        !opened.machine.requests().iter().any(|op| matches!(
            op,
            OperatorOp::ProfileImpact { .. } | OperatorOp::RemoveProfile { .. }
        )),
        "the dialog's own requests never reached the machine"
    );
}

#[gpui::test]
fn closing_the_dialog_ends_it_without_sending_a_removal(cx: &mut TestAppContext) {
    let (opened, window) = open_remove(cx, impact(false, vec![]), vec![removed()]);

    opened.dialog.update(window, |dialog, cx| dialog.cancel(cx));
    window.run_until_parked();

    assert!(!visible(&opened.dialog, window, |dialog| dialog.is_visible()));
    assert!(removals(&opened.machine).is_empty());
    assert_eq!(*opened.events.borrow(), vec![RemoteAdminEvent::Closed]);
}

#[gpui::test]
fn every_clickable_element_of_the_removal_dialog_has_a_keyboard_path(cx: &mut TestAppContext) {
    let (opened, window) = open_remove(
        cx,
        impact(true, vec![SecretKind::DatabasePassword]),
        vec![error("secrets_locked", None)],
    );
    let capture = FrameCapture::observe(window);
    let coverage = || Coverage::new(REMOVE_DIALOG).with_surface(MODAL_CHROME);
    window.run_until_parked();
    coverage().assert_covered(&capture.frame(window));

    type_name(&opened, window, "shop-eu");
    opened
        .dialog
        .update(window, |dialog, cx| dialog.confirm(cx));
    wait_until(window, |window| {
        matches!(remove_phase(&opened, window), RemovePhase::Refused(_))
    });
    coverage().assert_covered(&capture.frame(window));
}

// ---------------------------------------------------------------------------
// Replacement
// ---------------------------------------------------------------------------

fn type_into(
    opened: &Opened<ReplaceRemoteSecretDialog>,
    window: &mut VisualTestContext,
    pick: impl Fn(&ReplaceRemoteSecretDialog) -> Entity<dbflux_components::controls::InputState>,
    value: &str,
) {
    let input = opened.dialog.read_with(window, |dialog, _| pick(dialog));
    input.update_in(window, |input, window, cx| {
        input.set_value(value, window, cx)
    });
    window.run_until_parked();
}

fn type_block(
    opened: &Opened<ReplaceRemoteSecretDialog>,
    window: &mut VisualTestContext,
    pick: impl Fn(&ReplaceRemoteSecretDialog) -> Entity<gpui_component::input::TextareaState>,
    value: &str,
) {
    let input = opened.dialog.read_with(window, |dialog, _| pick(dialog));
    input.update_in(window, |input, window, cx| {
        input.set_value(value, window, cx)
    });
    window.run_until_parked();
}

fn all_inputs_empty(
    opened: &Opened<ReplaceRemoteSecretDialog>,
    window: &mut VisualTestContext,
) -> bool {
    opened.dialog.read_with(window, |dialog, cx| {
        [&dialog.line, &dialog.passphrase]
            .iter()
            .all(|input| input.read(cx).value().is_empty())
            && [&dialog.block, &dialog.second_block]
                .iter()
                .all(|input| input.read(cx).value().is_empty())
    })
}

const CERTIFICATE: &str = "-----BEGIN CERTIFICATE-----\nMIID\n-----END CERTIFICATE-----";
const TLS_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIIE\n-----END PRIVATE KEY-----";

#[gpui::test]
fn the_replacement_dialog_lists_what_the_connection_carries_and_picks_the_first(
    cx: &mut TestAppContext,
) {
    let (opened, window) = open_replace(
        cx,
        impact(
            false,
            vec![SecretKind::DatabasePassword, SecretKind::TunnelPassword],
        ),
        vec![],
    );

    assert_eq!(replace_phase(&opened, window), ReplacePhase::Pick);
    opened.dialog.read_with(window, |dialog, cx| {
        assert_eq!(dialog.selected, Some(SecretKind::DatabasePassword));
        assert!(!dialog.can_submit(cx), "nothing is typed");
    });
}

#[gpui::test]
fn picking_another_secret_discards_what_was_typed_for_the_first(cx: &mut TestAppContext) {
    let (opened, window) = open_replace(
        cx,
        impact(
            false,
            vec![SecretKind::DatabasePassword, SecretKind::TunnelPassword],
        ),
        vec![],
    );
    type_into(
        &opened,
        window,
        |dialog| dialog.line.clone(),
        "typed-for-the-database",
    );

    opened.dialog.update_in(window, |dialog, window, cx| {
        dialog.select(SecretKind::TunnelPassword, window, cx)
    });
    window.run_until_parked();

    assert!(all_inputs_empty(&opened, window));
    opened.dialog.update_in(window, |dialog, window, cx| {
        dialog.select(SecretKind::ProxyPassword, window, cx)
    });
    opened.dialog.read_with(window, |dialog, _| {
        assert_eq!(
            dialog.selected,
            Some(SecretKind::TunnelPassword),
            "a secret the connection does not carry cannot be picked"
        );
    });
}

#[gpui::test]
fn sending_a_password_clears_every_input_and_closes_when_the_machine_confirms(
    cx: &mut TestAppContext,
) {
    let (opened, window) = open_replace(
        cx,
        impact(false, vec![SecretKind::DatabasePassword]),
        vec![replaced(SecretKind::DatabasePassword)],
    );
    type_into(
        &opened,
        window,
        |dialog| dialog.line.clone(),
        "new-password-4c1d",
    );

    opened
        .dialog
        .update_in(window, |dialog, window, cx| dialog.submit(window, cx));
    // Cleared at the moment of sending, not when the machine answers.
    assert!(all_inputs_empty(&opened, window));
    wait_until(window, |window| {
        !visible(&opened.dialog, window, |dialog| dialog.is_visible())
    });

    let sent = replacements(&opened.machine);
    let [
        OperatorOp::ReplaceSecret {
            kind,
            value,
            second_value,
            ..
        },
    ] = sent.as_slice()
    else {
        panic!("one replacement: {sent:?}");
    };
    assert_eq!(*kind, SecretKind::DatabasePassword);
    assert_eq!(value.expose(), "new-password-4c1d");
    assert!(second_value.is_none());
}

#[gpui::test]
fn a_value_of_the_wrong_shape_is_refused_here_and_nothing_is_sent(cx: &mut TestAppContext) {
    let (opened, window) = open_replace(
        cx,
        impact(false, vec![SecretKind::TlsClientCertificate]),
        vec![replaced(SecretKind::TlsClientCertificate)],
    );
    type_block(&opened, window, |dialog| dialog.block.clone(), CERTIFICATE);
    type_block(
        &opened,
        window,
        |dialog| dialog.second_block.clone(),
        "-----BEGIN OPENSSH PRIVATE KEY-----\nb3Bl\n-----END OPENSSH PRIVATE KEY-----",
    );

    opened
        .dialog
        .update_in(window, |dialog, window, cx| dialog.submit(window, cx));
    window.run_until_parked();

    opened.dialog.read_with(window, |dialog, _| {
        assert_eq!(dialog.shape, Some(ShapeProblem::NotATlsKey));
        assert_eq!(*dialog.phase(), ReplacePhase::Pick);
    });
    assert!(replacements(&opened.machine).is_empty());
    assert!(
        !all_inputs_empty(&opened, window),
        "the typed text stays for a correction"
    );

    type_block(
        &opened,
        window,
        |dialog| dialog.second_block.clone(),
        TLS_KEY,
    );
    opened
        .dialog
        .update_in(window, |dialog, window, cx| dialog.submit(window, cx));
    wait_until(window, |window| {
        !visible(&opened.dialog, window, |dialog| dialog.is_visible())
    });
    let sent = replacements(&opened.machine);
    let [
        OperatorOp::ReplaceSecret {
            value,
            second_value: Some(key),
            ..
        },
    ] = sent.as_slice()
    else {
        panic!("the certificate and its key travel together: {sent:?}");
    };
    assert_eq!((value.expose(), key.expose()), (CERTIFICATE, TLS_KEY));
}

#[gpui::test]
fn a_refused_replacement_keeps_nothing_of_the_value_and_asks_for_it_again(cx: &mut TestAppContext) {
    let (opened, window) = open_replace(
        cx,
        impact(false, vec![SecretKind::DatabasePassword]),
        vec![error("secrets_locked", None)],
    );
    type_into(
        &opened,
        window,
        |dialog| dialog.line.clone(),
        "refused-value-4c1d",
    );

    opened
        .dialog
        .update_in(window, |dialog, window, cx| dialog.submit(window, cx));
    wait_until(window, |window| {
        replace_phase(&opened, window) == ReplacePhase::Refused(AdminRefusal::StoreLocked)
    });

    assert!(
        all_inputs_empty(&opened, window),
        "the refused value is discarded"
    );
    opened.dialog.update_in(window, |dialog, window, cx| {
        dialog.retry_or_follow_up(window, cx)
    });
    window.run_until_parked();
    assert!(
        opened
            .events
            .borrow()
            .contains(&RemoteAdminEvent::OpenUnlock {
                machine_id: opened.target.machine_id.clone()
            })
    );
}

#[gpui::test]
fn after_an_audit_refusal_the_operator_enters_the_value_again_from_nothing(
    cx: &mut TestAppContext,
) {
    let (opened, window) = open_replace(
        cx,
        impact(false, vec![SecretKind::DatabasePassword]),
        vec![error("audit_unavailable", None)],
    );
    type_into(
        &opened,
        window,
        |dialog| dialog.line.clone(),
        "refused-value-4c1d",
    );
    opened
        .dialog
        .update_in(window, |dialog, window, cx| dialog.submit(window, cx));
    wait_until(window, |window| {
        matches!(
            replace_phase(&opened, window),
            ReplacePhase::Refused(AdminRefusal::AuditUnavailable { .. })
        )
    });

    opened.dialog.update_in(window, |dialog, window, cx| {
        dialog.retry_or_follow_up(window, cx)
    });
    window.run_until_parked();

    assert_eq!(replace_phase(&opened, window), ReplacePhase::Pick);
    assert!(all_inputs_empty(&opened, window));
}

#[gpui::test]
fn every_clickable_element_of_the_replacement_dialog_has_a_keyboard_path(cx: &mut TestAppContext) {
    let (opened, window) = open_replace(
        cx,
        impact(
            false,
            vec![SecretKind::DatabasePassword, SecretKind::TunnelPassword],
        ),
        vec![error("secrets_locked", None)],
    );
    let capture = FrameCapture::observe(window);
    let coverage = || Coverage::new(REPLACE_DIALOG).with_surface(MODAL_CHROME);
    window.run_until_parked();
    coverage().assert_covered(&capture.frame(window));

    type_into(&opened, window, |dialog| dialog.line.clone(), "value");
    opened
        .dialog
        .update_in(window, |dialog, window, cx| dialog.submit(window, cx));
    wait_until(window, |window| {
        matches!(replace_phase(&opened, window), ReplacePhase::Refused(_))
    });
    coverage().assert_covered(&capture.frame(window));
}

// ---------------------------------------------------------------------------
// Refusals are shown in the dialog, not as notifications
// ---------------------------------------------------------------------------

fn toasts_raised(window: &mut VisualTestContext) -> usize {
    window.update(|_, cx| {
        cx.global::<dbflux_ui_base::toast::ToastGlobal>()
            .host
            .read(cx)
            .toast_count()
    })
}

fn frame_of(window: &mut VisualTestContext) -> gpui::AccessibilityFrame {
    FrameCapture::observe(window).frame(window)
}

fn drawn(frame: &gpui::AccessibilityFrame, id: &str) -> bool {
    frame.nodes().any(|(_, node)| node.id() == id)
}

fn placeholder_of(frame: &gpui::AccessibilityFrame, id: &str) -> Option<String> {
    frame
        .nodes()
        .find(|(_, node)| node.id() == id)
        .and_then(|(_, node)| frame.accessibility_node(node))
        .and_then(|node| node.placeholder().map(str::to_string))
}

#[gpui::test]
fn a_removal_refusal_shown_in_the_dialog_raises_no_toast(cx: &mut TestAppContext) {
    let (opened, window) = open_remove(
        cx,
        impact(false, vec![SecretKind::DatabasePassword]),
        vec![error("audit_unavailable", None)],
    );
    opened
        .dialog
        .update(window, |dialog, cx| dialog.confirm(cx));
    wait_until(window, |window| {
        matches!(remove_phase(&opened, window), RemovePhase::Refused(_))
    });

    assert_eq!(toasts_raised(window), 0, "the dialog is the surface");
}

#[gpui::test]
fn pending_approvals_shown_in_the_dialog_raise_no_toast(cx: &mut TestAppContext) {
    let (opened, window) = open_remove(
        cx,
        impact(false, vec![SecretKind::DatabasePassword]),
        vec![OperatorReply::RemovalRefused {
            code: error_code::APPROVALS_PENDING.to_string(),
            message: "two calls".to_string(),
            pending: vec![pending("update_records")],
        }],
    );
    opened
        .dialog
        .update(window, |dialog, cx| dialog.confirm(cx));
    wait_until(window, |window| {
        matches!(remove_phase(&opened, window), RemovePhase::Refused(_))
    });

    assert_eq!(toasts_raised(window), 0);
}

#[gpui::test]
fn a_replacement_refusal_shown_in_the_dialog_raises_no_toast(cx: &mut TestAppContext) {
    let (opened, window) = open_replace(
        cx,
        impact(false, vec![SecretKind::DatabasePassword]),
        vec![error("secrets_locked", None)],
    );
    type_into(&opened, window, |dialog| dialog.line.clone(), "value");
    opened
        .dialog
        .update_in(window, |dialog, window, cx| dialog.submit(window, cx));
    wait_until(window, |window| {
        matches!(replace_phase(&opened, window), ReplacePhase::Refused(_))
    });

    assert_eq!(toasts_raised(window), 0, "the dialog is the surface");
}

#[gpui::test]
fn a_refusal_that_arrives_after_the_dialog_closed_is_still_reported(cx: &mut TestAppContext) {
    let (opened, window) = open_remove(
        cx,
        impact(false, vec![SecretKind::DatabasePassword]),
        vec![],
    );
    let target = opened.target.clone();
    opened.dialog.update(window, |dialog, cx| {
        dialog.finish(
            &target,
            0,
            u64::MAX,
            dbflux_machine_link::RemovalResult::Refused(AdminRefusal::StoreLocked),
            cx,
        )
    });

    assert_eq!(
        toasts_raised(window),
        1,
        "no dialog shows it, so a toast does"
    );
}

// ---------------------------------------------------------------------------
// What the boards draw
// ---------------------------------------------------------------------------

#[gpui::test]
fn the_replacement_dialog_lists_pending_approvals_among_what_it_affects(cx: &mut TestAppContext) {
    let mut with_pending = impact(false, vec![SecretKind::DatabasePassword]);
    with_pending.pending_approvals = vec![pending("update_records"), pending("alter_table")];
    let (_opened, window) = open_replace(cx, with_pending, vec![]);
    let frame = frame_of(window);

    assert!(drawn(&frame, "replace-remote-secret-pending"));
    assert!(!drawn(&frame, "replace-remote-secret-no-pending"));
}

#[gpui::test]
fn the_replacement_dialog_says_nothing_waits_when_no_approval_is_pending(cx: &mut TestAppContext) {
    let (_opened, window) = open_replace(
        cx,
        impact(false, vec![SecretKind::DatabasePassword]),
        vec![],
    );
    let frame = frame_of(window);

    assert!(drawn(&frame, "replace-remote-secret-no-pending"));
    assert!(!drawn(&frame, "replace-remote-secret-pending"));
}

#[gpui::test]
fn the_new_value_fields_say_what_to_type(cx: &mut TestAppContext) {
    let (_opened, window) = open_replace(
        cx,
        impact(false, vec![SecretKind::DatabasePassword]),
        vec![],
    );
    let frame = frame_of(window);

    assert_eq!(
        placeholder_of(&frame, "replace-remote-secret-value").as_deref(),
        Some("Type or paste the new password")
    );
}

#[gpui::test]
fn the_kind_list_marks_each_row_stored_or_not_set(cx: &mut TestAppContext) {
    let (_opened, window) = open_replace(
        cx,
        impact(false, vec![SecretKind::DatabasePassword]),
        vec![],
    );
    let frame = frame_of(window);

    assert!(drawn(
        &frame,
        "replace-remote-secret-status-database-password"
    ));
    assert!(drawn(&frame, "replace-remote-secret-status-proxy-password"));
}

#[gpui::test]
fn the_server_not_changed_note_is_a_callout(cx: &mut TestAppContext) {
    let (_opened, window) = open_replace(
        cx,
        impact(false, vec![SecretKind::DatabasePassword]),
        vec![],
    );

    assert!(drawn(
        &frame_of(window),
        "replace-remote-secret-not-the-server"
    ));
}

#[gpui::test]
fn the_production_name_field_says_to_type_the_name(cx: &mut TestAppContext) {
    let (_opened, window) =
        open_remove(cx, impact(true, vec![SecretKind::DatabasePassword]), vec![]);

    assert_eq!(
        placeholder_of(&frame_of(window), "remove-remote-profile-name").as_deref(),
        Some("Type shop-eu")
    );
}

#[gpui::test]
fn each_pending_call_of_the_refusal_is_its_own_row(cx: &mut TestAppContext) {
    let (opened, window) = open_remove(
        cx,
        impact(false, vec![SecretKind::DatabasePassword]),
        vec![OperatorReply::RemovalRefused {
            code: error_code::APPROVALS_PENDING.to_string(),
            message: "two calls".to_string(),
            pending: vec![pending("update_records"), pending("alter_table")],
        }],
    );
    opened
        .dialog
        .update(window, |dialog, cx| dialog.confirm(cx));
    wait_until(window, |window| {
        matches!(remove_phase(&opened, window), RemovePhase::Refused(_))
    });
    let frame = frame_of(window);

    assert!(drawn(&frame, "remove-remote-profile-pending-0"));
    assert!(drawn(&frame, "remove-remote-profile-pending-1"));
}

#[test]
fn the_removal_notice_names_the_agents_only_when_some_are_bound() {
    use super::remove::removed_body;

    assert_eq!(
        removed_body(0),
        "The connection and its stored secrets are deleted. The removal is in the machine's audit log."
    );
    assert_eq!(
        removed_body(1),
        "The connection and its stored secrets are deleted. 1 agent bound to it by policy is refused on its next call. The removal is in the machine's audit log."
    );
    assert_eq!(
        removed_body(2),
        "The connection and its stored secrets are deleted. 2 agents bound to it by policy are refused on their next call. The removal is in the machine's audit log."
    );
}

#[gpui::test]
fn the_eye_shows_the_typed_value_and_picking_another_kind_hides_it_again(cx: &mut TestAppContext) {
    let (opened, window) = open_replace(
        cx,
        impact(
            false,
            vec![SecretKind::DatabasePassword, SecretKind::TunnelPassword],
        ),
        vec![],
    );
    assert!(drawn(&frame_of(window), "replace-remote-secret-reveal"));

    opened.dialog.update_in(window, |dialog, window, cx| {
        dialog.toggle_reveal(window, cx)
    });
    assert!(opened.dialog.read_with(window, |dialog, _| dialog.revealed));

    opened.dialog.update_in(window, |dialog, window, cx| {
        dialog.select(SecretKind::TunnelPassword, window, cx)
    });
    assert!(!opened.dialog.read_with(window, |dialog, _| dialog.revealed));
}

#[gpui::test]
fn the_approvals_follow_up_points_with_an_arrow(cx: &mut TestAppContext) {
    let (opened, window) = open_remove(
        cx,
        impact(false, vec![SecretKind::DatabasePassword]),
        vec![OperatorReply::RemovalRefused {
            code: error_code::APPROVALS_PENDING.to_string(),
            message: "two calls".to_string(),
            pending: vec![pending("update_records")],
        }],
    );
    opened
        .dialog
        .update(window, |dialog, cx| dialog.confirm(cx));
    wait_until(window, |window| {
        matches!(
            remove_phase(&opened, window),
            RemovePhase::Refused(AdminRefusal::ApprovalsPending { .. })
        )
    });

    let (label, icon) = opened
        .dialog
        .read_with(window, |dialog, _| dialog.follow_up(&opened.target));
    assert_eq!(label, "Open approvals from vps-agents");
    assert_eq!(icon, dbflux_components::icons::AppIcon::ArrowRight);
}

#[test]
fn each_refusal_body_names_its_error_code_as_a_monospace_span() {
    use dbflux_components::primitives::BodySegment;

    for (key, code) in [
        ("machines.admin.remove.store_locked_body", "secrets_locked"),
        ("machines.admin.replace.store_locked_body", "secrets_locked"),
        ("machines.admin.remove.audit_body", "audit_unavailable"),
        ("machines.admin.replace.audit_body", "audit_unavailable"),
    ] {
        let body = dbflux_i18n::t!(key, machine = "vps-agents");
        let codes: Vec<_> = BodySegment::split_code(&body, code)
            .into_iter()
            .filter(BodySegment::is_code)
            .collect();
        assert_eq!(codes, vec![BodySegment::code(code)], "{key}: {body}");
    }
}

#[test]
fn the_pending_approvals_row_of_the_replacement_agrees_in_number() {
    use super::shared::replace_pending_title;

    assert_eq!(
        replace_pending_title(1),
        "1 pending approval runs with the new value"
    );
    assert_eq!(
        replace_pending_title(3),
        "3 pending approvals run with the new value"
    );
}
