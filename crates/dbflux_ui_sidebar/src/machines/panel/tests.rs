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
            server_id: None,
            egress_mode: None,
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
        "machines.profiles.listing_failed",
        "machines.profiles.list_failed_detail",
        "machines.profiles.unexpected_reply",
        "machines.confirm.confirmed_on",
        "machines.editor.runs_on",
        "machines.editor.runs_on_detail",
        "machines.result.footer.stopped_at_rows",
        "machines.result.footer.stopped_at_bytes",
        "machines.result.footer.first_page_only",
        "machines.result.footer.loading_rows",
    ];

    for key in keys {
        for locale in ["en", "es", "ko", "zh_Hans"] {
            let text = dbflux_i18n::t!(key, locale = locale);
            assert!(!text.is_empty() && text != key, "{locale} lacks {key}");
        }
    }
}

fn panel_over_unreachable_machine(
    cx: &mut TestAppContext,
) -> (
    Entity<MachinesPanel>,
    std::sync::Arc<dbflux_app::machine_links::MachinesHost>,
    tempfile::TempDir,
    String,
    &mut VisualTestContext,
) {
    use crate::machines::test_support::{enrolled_machine, test_host, wait_until};

    let (host, directory) = test_host();
    let (panel, window) = cx.add_window_view(|_, _| gpui::Empty);
    let machine = enrolled_machine(&host, window);
    let panel_host = host.clone();
    let panel = panel.update(window, |_, cx| {
        cx.new(|cx| MachinesPanel::with_host(Ok(panel_host), cx))
    });
    let id = machine.id().to_string();
    wait_until(window, |window| {
        panel.read_with(window, |panel, _| panel.retry_deadlines.contains_key(&id))
    });
    (panel, host, directory, id, window)
}

#[gpui::test]
fn refreshing_keeps_the_retry_moment_of_a_link_that_did_not_change(cx: &mut TestAppContext) {
    let (panel, _host, _directory, id, window) = panel_over_unreachable_machine(cx);
    let before = panel.read_with(window, |panel, _| panel.retry_deadlines[&id]);
    std::thread::sleep(Duration::from_millis(30));

    panel.update(window, |panel, cx| {
        let machines = panel.records.clone();
        panel.apply(machines, cx);
    });

    let after = panel.read_with(window, |panel, _| panel.retry_deadlines[&id]);
    assert_eq!(after, before);
}

#[gpui::test]
fn watching_a_replaced_link_forgets_the_old_retry_moment(cx: &mut TestAppContext) {
    let (panel, _host, _directory, id, window) = panel_over_unreachable_machine(cx);
    panel.update(window, |panel, _| {
        let (_, deadline) = panel.retry_deadlines[&id];
        panel
            .retry_deadlines
            .insert(id.clone(), (u32::MAX, deadline + Duration::from_secs(3600)));
    });

    panel.update(window, |panel, cx| panel.watch(&id, cx));

    let (attempt, deadline) = panel.read_with(window, |panel, _| panel.retry_deadlines[&id]);
    assert_ne!(attempt, u32::MAX);
    assert!(deadline < std::time::Instant::now() + Duration::from_secs(3000));
}

#[gpui::test]
fn disconnect_stops_the_link_without_waiting_on_the_ui_thread(cx: &mut TestAppContext) {
    use crate::machines::test_support::wait_until;

    let (panel, host, _directory, id, window) = panel_over_unreachable_machine(cx);

    panel.update(window, |panel, cx| {
        panel.run_action(&id, MachineAction::Disconnect, cx)
    });

    wait_until(window, |_| host.link_state(&id) == Some(LinkState::Stopped));
}

fn summary(id: &str, name: &str) -> dbflux_ipc::daemon_socket::ProfileSummary {
    dbflux_ipc::daemon_socket::ProfileSummary {
        id: id.to_string(),
        name: name.to_string(),
        driver: "postgres".to_string(),
        environment: Some("production".to_string()),
        read_only: false,
        secret_source: "store".to_string(),
        driver_metadata: None,
    }
}

#[gpui::test]
fn a_listing_puts_the_machines_profiles_in_its_row_and_unlinking_forgets_them(
    cx: &mut TestAppContext,
) {
    let (panel, window) = cx.add_window_view(|_, _| gpui::Empty);
    let panel = panel.update(window, |_, cx| {
        cx.new(|cx| MachinesPanel::with_host(Err("no host in this test".to_string()), cx))
    });
    panel.update(window, |panel, cx| {
        panel.records = vec![record("m1", "vps-agents")];
        panel.apply_listing("m1", "vps-agents", vec![summary("p1", "shop-eu")], cx);
    });

    let rows = panel.update(window, |panel, _| panel.rows());
    assert_eq!(rows[0].profiles.len(), 1);
    assert_eq!(rows[0].profiles[0].name, "shop-eu");

    panel.update(window, |panel, cx| panel.apply(Vec::new(), cx));
    assert!(panel.update(window, |panel, _| panel.listings.is_empty()));
}

#[gpui::test]
fn a_machine_whose_link_leaves_connected_is_asked_again_for_its_profiles_when_it_returns(
    cx: &mut TestAppContext,
) {
    let (panel, window) = cx.add_window_view(|_, _| gpui::Empty);
    let panel = panel.update(window, |_, cx| {
        cx.new(|cx| MachinesPanel::with_host(Err("no host in this test".to_string()), cx))
    });
    let connected = LinkState::Connected {
        server_version: "1.0.0".to_string(),
        capabilities: Vec::new(),
        server_id: None,
        egress_mode: None,
    };

    panel.update(window, |panel, cx| {
        panel.listed_for_link.insert("m1".to_string());
        panel.note_listing("m1", Some(&connected), cx);
        assert!(
            panel.listed_for_link.contains("m1"),
            "still connected: not asked twice"
        );

        panel.note_listing("m1", Some(&LinkState::Stopped), cx);
        assert!(
            !panel.listed_for_link.contains("m1"),
            "the link left: forgotten"
        );
    });
}

fn connected_panel(cx: &mut TestAppContext) -> (Entity<MachinesPanel>, &mut VisualTestContext) {
    let (panel, window) = cx.add_window_view(|_, _| gpui::Empty);
    let panel = panel.update(window, |_, cx| {
        cx.new(|cx| MachinesPanel::with_host(Err("no host in this test".to_string()), cx))
    });
    panel.update(window, |panel, cx| {
        panel.records = vec![record("m1", "vps-agents")];
        panel.apply_listing("m1", "vps-agents", vec![summary("p1", "shop-eu")], cx);
        panel.listed_for_link.insert("m1".to_string());
    });
    (panel, window)
}

#[gpui::test]
fn a_machine_that_cannot_list_its_profiles_keeps_what_it_answered_and_loses_its_profiles(
    cx: &mut TestAppContext,
) {
    let (panel, window) = connected_panel(cx);

    panel.update(window, |panel, cx| {
        panel.fail_listing(
            "m1",
            "internal: profile file /etc/dbflux/profiles.toml, line 14: expected a string"
                .to_string(),
            cx,
        );
    });

    let rows = panel.update(window, |panel, _| panel.rows());
    assert_eq!(
        rows[0].listing_failure.as_deref(),
        Some("internal: profile file /etc/dbflux/profiles.toml, line 14: expected a string")
    );
    assert!(rows[0].profiles.is_empty(), "no profile rows appear");
    assert!(
        panel.update(window, |panel, _| panel.listed_for_link.contains("m1")),
        "nothing asks again by itself"
    );
}

#[gpui::test]
fn check_again_on_a_failed_listing_asks_for_the_list_and_does_not_reconnect(
    cx: &mut TestAppContext,
) {
    let (panel, window) = connected_panel(cx);
    panel.update(window, |panel, cx| {
        panel.fail_listing("m1", "internal: x".to_string(), cx);
        panel.run_action("m1", MachineAction::CheckAgain, cx);
    });

    assert!(
        panel.update(window, |panel, _| panel.listing_failures.is_empty()),
        "the failure is cleared while the list is asked for again"
    );
}

#[gpui::test]
fn a_failed_listing_is_forgotten_when_the_link_leaves_connected_and_when_the_machine_is_unlinked(
    cx: &mut TestAppContext,
) {
    let (panel, window) = connected_panel(cx);

    panel.update(window, |panel, cx| {
        panel.fail_listing("m1", "internal: x".to_string(), cx);
        panel.note_listing("m1", Some(&LinkState::Stopped), cx);
        assert!(panel.listing_failures.is_empty(), "the link left");

        panel.fail_listing("m1", "internal: x".to_string(), cx);
        panel.apply(Vec::new(), cx);
        assert!(
            panel.listing_failures.is_empty(),
            "the machine was unlinked"
        );
    });
}

#[gpui::test]
fn a_machine_text_with_control_characters_cannot_reach_the_row(cx: &mut TestAppContext) {
    let (panel, window) = connected_panel(cx);

    panel.update(window, |panel, cx| {
        panel.fail_listing(
            "m1",
            dbflux_driver_remote::sanitize_machine_text("bad\u{1b}[31m\u{202e}text"),
            cx,
        );
    });

    let failure = panel.update(window, |panel, _| panel.rows()[0].listing_failure.clone());
    assert_eq!(failure.as_deref(), Some("bad [31m text"));
}
