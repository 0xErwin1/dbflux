use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use dbflux_app::keymap::{Command, ContextId};
use dbflux_ipc::daemon_socket::{OperatorEvent, OperatorOp, OperatorReply, StoreState, error_code};
use dbflux_machine_link::UnlockPhase;
use dbflux_machine_link::scripted::{ScriptedMachine, unscripted};
use dbflux_ui_base::keyboard_coverage::{
    Coverage, FrameCapture, KeyboardPath, MODAL_CHROME, SurfaceRegistry,
};
use dbflux_ui_base::modals::test_host::host_modal;
use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};

use super::UnlockMachineDialog;
use crate::machines::panel::MachinesPanel;
use crate::machines::test_support::{enrolled_machine, test_host_with_connector, wait_until};

const UNLOCK_DIALOG: SurfaceRegistry = SurfaceRegistry {
    name: "unlock a machine dialog",
    contexts: &[ContextId::Modal],
    entries: &[
        (
            "unlock-machine-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
        (
            "unlock-machine-confirm",
            KeyboardPath::Command(Command::Execute),
        ),
        ("unlock-machine-reveal", KeyboardPath::TabStop),
        ("unlock-machine-copy-command", KeyboardPath::TabStop),
    ],
};

/// What the scripted machine answers to each unlock, in order; the last
/// answer repeats.
fn machine_with(store: StoreState, unlocks: Vec<OperatorReply>) -> ScriptedMachine {
    let calls = Arc::new(AtomicUsize::new(0));
    ScriptedMachine::new(move |op| match op {
        OperatorOp::StoreStatus => OperatorReply::StoreStatus {
            state: store,
            started_at_epoch_ms: 0,
            unavailable_profiles: 3,
            agent_calls_refused: 2,
        },
        OperatorOp::UnlockStore { .. } => {
            let call = calls.fetch_add(1, Ordering::SeqCst);
            unlocks
                .get(call)
                .or_else(|| unlocks.last())
                .cloned()
                .unwrap_or(OperatorReply::StoreUnlocked)
        }
        OperatorOp::ListProfiles => OperatorReply::Profiles {
            profiles: Vec::new(),
        },
        OperatorOp::ListPendingApprovals => OperatorReply::PendingApprovals {
            pending: Vec::new(),
        },
        other => unscripted(other),
    })
}

fn refused(code: &str, attempts_left: u32, retry_after_ms: u64) -> OperatorReply {
    OperatorReply::UnlockRefused {
        code: code.to_string(),
        message: "refused".to_string(),
        attempts_left,
        retry_after_ms,
    }
}

struct Opened {
    dialog: Entity<UnlockMachineDialog>,
    machine: ScriptedMachine,
    _directory: tempfile::TempDir,
}

fn open_dialog(
    cx: &mut TestAppContext,
    store: StoreState,
    unlocks: Vec<OperatorReply>,
) -> (Opened, &mut VisualTestContext) {
    cx.update(|cx| {
        let host = cx.new(|_| dbflux_ui_base::toast::ToastHost::new());
        cx.set_global(dbflux_ui_base::toast::ToastGlobal { host });
    });
    let machine = machine_with(store, unlocks);
    let (host, directory, _keyring) = test_host_with_connector(machine.connector());
    let panel_host = host.clone();
    let (dialog, _outside, window) = host_modal(cx, move |window, cx| {
        let panel = cx.new(|cx| MachinesPanel::with_host(Ok(panel_host), cx));
        UnlockMachineDialog::new(panel, window, cx)
    });
    let record = enrolled_machine(&host, window);
    host.connect(record.id()).expect("the link starts");
    let panel = dialog.read_with(window, |dialog, _| dialog.panel.clone());
    panel.update(window, |panel, cx| panel.refresh(cx));
    wait_until(window, |_| host.store_view(record.id()).is_some());
    let machine_id = record.id().to_string();
    dialog.update_in(window, |dialog, window, cx| {
        dialog.open(&machine_id, window, cx)
    });
    window.run_until_parked();
    (
        Opened {
            dialog,
            machine,
            _directory: directory,
        },
        window,
    )
}

fn type_passphrase(opened: &Opened, window: &mut VisualTestContext, value: &str) {
    let input = opened
        .dialog
        .read_with(window, |dialog, _| dialog.passphrase.clone());
    input.update_in(window, |input, window, cx| {
        input.set_value(value, window, cx)
    });
    window.run_until_parked();
}

fn phase(opened: &Opened, window: &mut VisualTestContext) -> UnlockPhase {
    opened
        .dialog
        .read_with(window, |dialog, _| dialog.prompt().phase().clone())
}

fn unlock_requests(machine: &ScriptedMachine) -> usize {
    machine
        .requests()
        .iter()
        .filter(|op| matches!(op, OperatorOp::UnlockStore { .. }))
        .count()
}

#[gpui::test]
fn the_prompt_opens_on_a_locked_store_with_nothing_to_submit(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(cx, StoreState::Locked, vec![]);

    opened.dialog.read_with(window, |dialog, cx| {
        assert!(dialog.is_visible());
        assert_eq!(dialog.machine_name(), "vps-agents");
        assert_eq!(*dialog.prompt().phase(), UnlockPhase::Idle);
        assert!(!dialog.can_submit(cx), "an empty passphrase is not sent");
    });
}

#[gpui::test]
fn a_wrong_passphrase_shows_the_attempts_the_machine_counted(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(
        cx,
        StoreState::Locked,
        vec![refused(error_code::WRONG_PASSPHRASE, 2, 0)],
    );
    type_passphrase(&opened, window, "nope");

    opened.dialog.update(window, |dialog, cx| dialog.submit(cx));
    wait_until(window, |window| {
        matches!(
            phase(&opened, window),
            UnlockPhase::WrongPassphrase { attempts_left: 2 }
        )
    });

    assert_eq!(unlock_requests(&opened.machine), 1);
    opened.dialog.read_with(window, |dialog, cx| {
        assert!(dialog.is_visible(), "the prompt stays open");
        assert_eq!(
            dialog.passphrase.read(cx).value().as_ref(),
            "nope",
            "what was typed stays for a correction"
        );
    });
}

#[gpui::test]
fn a_throttle_disables_unlock_and_counts_the_machines_wait_down(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(
        cx,
        StoreState::Locked,
        vec![refused(error_code::UNLOCK_THROTTLED, 0, 24_000)],
    );
    type_passphrase(&opened, window, "again");

    opened.dialog.update(window, |dialog, cx| dialog.submit(cx));
    wait_until(window, |window| {
        phase(&opened, window) == UnlockPhase::Throttled
    });

    opened.dialog.read_with(window, |dialog, cx| {
        let seconds = dialog
            .prompt()
            .retry_seconds(std::time::Instant::now())
            .expect("a wait");
        assert!((23..=24).contains(&seconds), "{seconds}");
        assert!(!dialog.can_submit(cx));
    });
    let capture = FrameCapture::observe(window);
    window.run_until_parked();
    assert!(
        node_ids(&capture.frame(window)).contains(&"unlock-machine-passphrase-warning".to_string()),
        "the wait is a warning caption of the field"
    );
    opened.dialog.update(window, |dialog, cx| dialog.submit(cx));
    window.run_until_parked();
    assert_eq!(
        unlock_requests(&opened.machine),
        1,
        "a throttled prompt sends nothing"
    );
}

#[gpui::test]
fn an_audit_failure_keeps_the_store_locked_and_says_so(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(
        cx,
        StoreState::Locked,
        vec![OperatorReply::Error {
            code: error_code::AUDIT_UNAVAILABLE.to_string(),
            message: "no audit row".to_string(),
            confirmation: None,
            file_kind: None,
        }],
    );
    type_passphrase(&opened, window, "right");

    opened.dialog.update(window, |dialog, cx| dialog.submit(cx));
    wait_until(window, |window| {
        matches!(phase(&opened, window), UnlockPhase::AuditUnavailable { .. })
    });

    assert!(
        opened
            .dialog
            .read_with(window, |dialog, _| dialog.is_visible())
    );
}

#[gpui::test]
fn a_right_passphrase_closes_the_prompt(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(cx, StoreState::Locked, vec![OperatorReply::StoreUnlocked]);
    type_passphrase(&opened, window, "right");

    opened.dialog.update(window, |dialog, cx| dialog.submit(cx));
    wait_until(window, |window| {
        !opened
            .dialog
            .read_with(window, |dialog, _| dialog.is_visible())
    });

    assert_eq!(unlock_requests(&opened.machine), 1);
}

#[gpui::test]
fn a_store_unlocked_elsewhere_closes_the_prompt_without_a_request(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(cx, StoreState::Locked, vec![]);

    opened.machine.push(OperatorEvent::StoreStatusChanged {
        state: StoreState::Unlocked,
        unavailable_profiles: 0,
        agent_calls_refused: 2,
    });
    wait_until(window, |window| {
        !opened
            .dialog
            .read_with(window, |dialog, _| dialog.is_visible())
    });

    assert_eq!(unlock_requests(&opened.machine), 0);
}

#[gpui::test]
fn a_machine_without_a_store_says_how_to_make_one_and_cannot_submit(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(cx, StoreState::NotInitialized, vec![]);
    type_passphrase(&opened, window, "anything");

    opened.dialog.read_with(window, |dialog, cx| {
        assert_eq!(
            dialog.store_kind(),
            Some(crate::machines::model::StoreKind::NotInitialized)
        );
        assert!(!dialog.can_submit(cx));
    });
}

#[gpui::test]
fn a_store_created_on_the_machine_turns_the_prompt_into_an_unlock_prompt(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(cx, StoreState::NotInitialized, vec![]);

    opened.machine.push(OperatorEvent::StoreStatusChanged {
        state: StoreState::Locked,
        unavailable_profiles: 3,
        agent_calls_refused: 0,
    });
    wait_until(window, |window| {
        opened.dialog.read_with(window, |dialog, _| {
            dialog.store_kind() == Some(crate::machines::model::StoreKind::Locked)
        })
    });
    type_passphrase(&opened, window, "now");

    opened
        .dialog
        .read_with(window, |dialog, cx| assert!(dialog.can_submit(cx)));
}

#[gpui::test]
fn revealing_the_passphrase_toggles_the_mask(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(cx, StoreState::Locked, vec![]);

    opened.dialog.update_in(window, |dialog, window, cx| {
        dialog.toggle_reveal(window, cx)
    });
    assert!(opened.dialog.read_with(window, |dialog, _| dialog.revealed));
    opened.dialog.update_in(window, |dialog, window, cx| {
        dialog.toggle_reveal(window, cx)
    });
    assert!(!opened.dialog.read_with(window, |dialog, _| dialog.revealed));
}

#[gpui::test]
fn every_clickable_element_has_a_keyboard_path_in_each_state(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(cx, StoreState::Locked, vec![]);
    let capture = FrameCapture::observe(window);
    let coverage = || Coverage::new(UNLOCK_DIALOG).with_surface(MODAL_CHROME);

    coverage().assert_covered(&capture.frame(window));

    opened.machine.push(OperatorEvent::StoreStatusChanged {
        state: StoreState::NotInitialized,
        unavailable_profiles: 3,
        agent_calls_refused: 0,
    });
    wait_until(window, |window| {
        opened.dialog.read_with(window, |dialog, _| {
            dialog.store_kind() == Some(crate::machines::model::StoreKind::NotInitialized)
        })
    });
    coverage().assert_covered(&capture.frame(window));
}

fn node_ids(frame: &gpui::AccessibilityFrame) -> Vec<String> {
    frame
        .nodes()
        .map(|(_, node)| node.id().to_string())
        .collect()
}

#[gpui::test]
fn a_wrong_passphrase_is_a_message_under_the_field_not_a_banner(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(
        cx,
        StoreState::Locked,
        vec![refused(error_code::WRONG_PASSPHRASE, 2, 0)],
    );
    let capture = FrameCapture::observe(window);
    type_passphrase(&opened, window, "nope");
    assert!(
        !node_ids(&capture.frame(window)).contains(&"unlock-machine-passphrase-error".to_string())
    );

    opened.dialog.update(window, |dialog, cx| dialog.submit(cx));
    wait_until(window, |window| {
        matches!(
            phase(&opened, window),
            UnlockPhase::WrongPassphrase { attempts_left: 2 }
        )
    });

    let ids = node_ids(&capture.frame(window));
    assert!(ids.contains(&"unlock-machine-passphrase-error".to_string()));
    assert!(!ids.contains(&"unlock-machine-wrong".to_string()));
}

#[test]
fn the_toast_after_an_unlock_counts_the_connections_that_are_back() {
    assert_eq!(
        super::unlocked_body(3),
        "3 connections are available again. Refused agents resume on their next call, under their own policy and approvals."
    );
    assert!(super::unlocked_body(1).starts_with("1 connection is available again."));
    assert!(
        !super::unlocked_body(0).contains('0'),
        "none waiting says nothing of a count"
    );
}

#[test]
fn names_read_as_a_sentence() {
    let names = |of: &[&str]| of.iter().map(|name| name.to_string()).collect::<Vec<_>>();

    assert_eq!(super::join_names(&[]), "");
    assert_eq!(super::join_names(&names(&["staging-pg"])), "staging-pg");
    assert_eq!(
        super::join_names(&names(&["staging-pg", "staging-mongo"])),
        "staging-pg and staging-mongo"
    );
    assert_eq!(
        super::join_names(&names(&["staging-pg", "staging-mongo", "staging-redis"])),
        "staging-pg, staging-mongo and staging-redis"
    );
}

#[gpui::test]
fn the_count_the_machine_gave_while_locked_survives_the_report_that_it_opened(
    cx: &mut TestAppContext,
) {
    let (opened, window) = open_dialog(cx, StoreState::Locked, vec![]);

    opened.machine.push(OperatorEvent::StoreStatusChanged {
        state: StoreState::Unlocked,
        unavailable_profiles: 0,
        agent_calls_refused: 2,
    });
    wait_until(window, |window| {
        !opened
            .dialog
            .read_with(window, |dialog, _| dialog.is_visible())
    });

    opened.dialog.read_with(window, |dialog, _| {
        assert_eq!(dialog.prompt().waiting_while_locked(), Some(3));
    });
}

#[gpui::test]
fn enter_right_after_opening_sends_what_was_typed_once(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(
        cx,
        StoreState::Locked,
        vec![refused(error_code::WRONG_PASSPHRASE, 2, 0)],
    );

    window.simulate_input("nope");
    window.simulate_keystrokes("enter");
    wait_until(window, |window| {
        matches!(
            phase(&opened, window),
            UnlockPhase::WrongPassphrase { attempts_left: 2 }
        )
    });

    assert_eq!(unlock_requests(&opened.machine), 1);
}

#[gpui::test]
fn a_store_that_appears_takes_the_focus_to_the_passphrase(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(cx, StoreState::NotInitialized, vec![]);

    opened.machine.push(OperatorEvent::StoreStatusChanged {
        state: StoreState::Locked,
        unavailable_profiles: 3,
        agent_calls_refused: 0,
    });
    wait_until(window, |window| {
        opened.dialog.read_with(window, |dialog, _| {
            dialog.store_kind() == Some(crate::machines::model::StoreKind::Locked)
        })
    });
    window.simulate_input("now");

    opened.dialog.read_with(window, |dialog, cx| {
        assert_eq!(dialog.passphrase.read(cx).value().as_ref(), "now");
    });
}

#[gpui::test]
fn escape_closes_the_prompt_with_and_without_a_store(cx: &mut TestAppContext) {
    for store in [StoreState::Locked, StoreState::NotInitialized] {
        let (opened, window) = open_dialog(cx, store, vec![]);

        window.simulate_keystrokes("escape");

        assert!(
            !opened
                .dialog
                .read_with(window, |dialog, _| dialog.is_visible()),
            "{store:?}"
        );
        assert_eq!(unlock_requests(&opened.machine), 0);
    }
}

#[gpui::test]
fn the_typed_passphrase_stays_out_of_the_element_tree_even_when_shown(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(cx, StoreState::Locked, vec![]);
    let capture = FrameCapture::observe(window);
    type_passphrase(&opened, window, "correct-horse-battery");

    opened.dialog.update_in(window, |dialog, window, cx| {
        dialog.toggle_reveal(window, cx)
    });
    window.run_until_parked();

    let frame = format!("{:?}", capture.frame(window));
    assert!(frame.contains("unlock-machine-passphrase"), "{frame}");
    assert!(!frame.contains("correct-horse-battery"));
}
