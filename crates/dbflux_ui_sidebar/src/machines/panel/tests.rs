use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use dbflux_machine_link::{LinkState, MachineRecord, NewMachine, PinProblem, UnreachableReason};
use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};

use super::{MachinesPanel, MachinesPanelEvent};
use crate::machines::model::{MachineAction, MachineRow};

fn record(id: &str, name: &str) -> MachineRecord {
    MachineRecord::restore(
        id.to_string(),
        NewMachine {
            display_name: name.to_string(),
            host: "203.0.113.42".to_string(),
            port: 22,
            user: "dbflux-operator".to_string(),
            identity_file: None,
            remote_socket_path: "/run/dbflux/operator.sock".to_string(),
        },
        None,
        dbflux_machine_link::EnrollmentState::Unenrolled,
    )
    .expect("a valid record")
}

fn rows_in_every_state() -> Vec<MachineRow> {
    let pinned = |id: &str| {
        MachineRecord::restore(
            id.to_string(),
            NewMachine {
                display_name: id.to_string(),
                host: "203.0.113.42".to_string(),
                port: 22,
                user: "dbflux-operator".to_string(),
                identity_file: None,
                remote_socket_path: "/run/dbflux/operator.sock".to_string(),
            },
            Some("SHA256:q3n7Wc2vJm8pLxT4bR6sYd1kHf5aEgUoZ9rPiNv0XwQ".to_string()),
            dbflux_machine_link::EnrollmentState::Pinned,
        )
        .expect("a valid record")
    };
    let states = [
        None,
        Some(LinkState::Connecting { attempt: 2 }),
        Some(LinkState::Connected {
            server_version: "1.0.0".to_string(),
            capabilities: Vec::new(),
        }),
        Some(LinkState::Stopped),
        Some(LinkState::Unreachable {
            reason: UnreachableReason::Handshake("version mismatch".to_string()),
            attempt: 2,
            retry_in: Duration::from_secs(2),
        }),
        Some(LinkState::PinMismatch(PinProblem::HostKeyRejected)),
        Some(LinkState::PinMismatch(PinProblem::HostKeyTypeUnsupported)),
        Some(LinkState::PinMismatch(PinProblem::KeyringUnavailable)),
        Some(LinkState::PinMismatch(PinProblem::KeyringMismatch)),
        Some(LinkState::PinMismatch(PinProblem::RecordDisagrees)),
    ];
    let mut rows = vec![MachineRow::new(&record("unenrolled", "unenrolled"), None)];
    for (index, state) in states.into_iter().enumerate().skip(1) {
        rows.push(MachineRow::new(&pinned(&format!("m{index}")), state));
    }
    rows
}

fn open_panel(
    cx: &mut TestAppContext,
    rows: Vec<MachineRow>,
) -> (Entity<MachinesPanel>, &mut VisualTestContext) {
    let (panel, window) = cx.add_window_view(|_, _| gpui::Empty);
    let panel = panel.update(window, |_, cx| {
        cx.new(|cx| MachinesPanel::with_host(Err("no host in this test".to_string()), cx))
    });
    panel.update(window, |panel, cx| panel.set_rows_for_test(rows, cx));
    window.run_until_parked();
    (panel, window)
}

#[gpui::test]
fn actions_ask_the_workspace_for_the_dialogs(cx: &mut TestAppContext) {
    let (panel, window) = open_panel(cx, rows_in_every_state());
    let events: Rc<RefCell<Vec<MachinesPanelEvent>>> = Rc::default();
    window.update(|_, cx| {
        let sink = events.clone();
        cx.subscribe(&panel, move |_, event: &MachinesPanelEvent, _| {
            sink.borrow_mut().push(event.clone());
        })
        .detach();
    });

    panel.update(window, |panel, cx| {
        panel.run_action("unenrolled", MachineAction::Enroll, cx);
        panel.run_action("m5", MachineAction::Details, cx);
        panel.run_action("m4", MachineAction::Unlink, cx);
    });

    assert_eq!(
        events.borrow().as_slice(),
        [
            MachinesPanelEvent::EnrollRequested {
                machine_id: "unenrolled".to_string()
            },
            MachinesPanelEvent::DetailsRequested {
                machine_id: "m5".to_string()
            },
            MachinesPanelEvent::UnlinkRequested {
                machine_id: "m4".to_string()
            },
        ]
    );
}

#[test]
fn every_text_the_panel_draws_exists_in_every_shipped_locale() {
    let keys = [
        "machines.section.link",
        "machines.row.attempt",
        "machines.row.attempt_retry",
        "machines.state.not_enrolled",
        "machines.state.connecting",
        "machines.state.disconnected",
        "machines.state.unreachable",
        "machines.state.host_key_changed",
        "machines.state.no_ed25519_key",
        "machines.state.keyring_locked",
        "machines.state.pin_altered",
        "machines.state.pin_file_unsafe",
        "machines.hint.not_enrolled",
        "machines.hint.disconnected",
        "machines.action.enroll",
        "machines.action.unlink",
        "machines.menu.unlink",
    ];

    for key in keys {
        for locale in ["en", "es", "ko", "zh_Hans"] {
            let text = dbflux_i18n::t!(key, locale = locale);
            assert!(!text.is_empty() && text != key, "{locale} lacks {key}");
        }
    }
}
