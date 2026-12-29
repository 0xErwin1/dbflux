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
        "machines.row.retry_in",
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
        "machines.profiles.unexpected_reply",
        "machines.editor.runs_on",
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

    panel.update(window, |panel, _| {
        panel.listed_for_link.insert("m1".to_string());
        panel.note_listing("m1", Some(&connected));
        assert!(
            panel.listed_for_link.contains("m1"),
            "still connected: not asked twice"
        );

        panel.note_listing("m1", Some(&LinkState::Stopped));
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
fn a_machine_that_cannot_list_its_profiles_keeps_what_it_answered_and_what_it_listed(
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
    assert_eq!(rows[0].profiles.len(), 1, "what it listed before stays");
    assert!(
        panel.update(window, |panel, _| panel.listed_for_link.contains("m1")),
        "nothing asks again by itself"
    );
}

#[gpui::test]
fn a_machine_whose_first_listing_fails_shows_no_profiles(cx: &mut TestAppContext) {
    let (panel, window) = cx.add_window_view(|_, _| gpui::Empty);
    let panel = panel.update(window, |_, cx| {
        cx.new(|cx| MachinesPanel::with_host(Err("no host in this test".to_string()), cx))
    });
    panel.update(window, |panel, cx| {
        panel.records = vec![record("m1", "vps-agents")];
        panel.fail_listing("m1", "internal: x".to_string(), cx);
    });

    let rows = panel.update(window, |panel, _| panel.rows());
    assert_eq!(rows[0].listing_failure.as_deref(), Some("internal: x"));
    assert!(rows[0].profiles.is_empty());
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
        panel.note_listing("m1", Some(&LinkState::Stopped));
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

mod sessions {
    //! What happens to a machine's open connections when its link comes back.

    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use dbflux_core::Connection;
    use dbflux_ipc::daemon_socket::{
        OperatorEvent, OperatorOp, OperatorReply, ProfileSummary, error_code,
    };
    use dbflux_ipc::driver_protocol::{DriverHelloResponse, DriverRequestBody, DriverResponseBody};
    use dbflux_machine_link::scripted::{ScriptedMachine, fleet, unscripted};
    use dbflux_storage::bootstrap::StorageRuntime;
    use dbflux_ui_base::app_state_entity::AppStateEntity;
    use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};
    use uuid::Uuid;

    use super::super::MachinesPanel;
    use crate::machines::model::MachineAction;
    use crate::machines::test_support::{
        KEY_FINGERPRINT, enrolled_machine, test_host_with_connector, wait_until,
    };

    fn metadata() -> dbflux_core::DriverMetadata {
        dbflux_core::DriverMetadataBuilder::new(
            "postgres",
            "PostgreSQL",
            dbflux_core::DatabaseCategory::Relational,
            dbflux_core::QueryLanguage::Sql,
        )
        .build()
    }

    fn tunnelled(body: DriverResponseBody) -> OperatorReply {
        OperatorReply::DriverResponse {
            body: Box::new(body),
            classification: "Metadata".to_string(),
            environment: "allow".to_string(),
            page: None,
        }
    }

    fn answer_driver(body: &DriverRequestBody, session_lost: bool) -> OperatorReply {
        match body {
            DriverRequestBody::Hello(_) => {
                tunnelled(DriverResponseBody::Hello(DriverHelloResponse {
                    server_name: "dbflux-server".to_string(),
                    server_version: "9.9.9".to_string(),
                    selected_version: dbflux_ipc::DRIVER_RPC_VERSION,
                    capabilities: Vec::new(),
                    driver_kind: dbflux_core::DbKind::Postgres,
                    driver_metadata: metadata(),
                    form_definition: dbflux_core::DriverFormDef { tabs: Vec::new() },
                    settings_schema: None,
                }))
            }
            DriverRequestBody::OpenSession { .. } => tunnelled(DriverResponseBody::SessionOpened {
                session_id: Uuid::from_u128(7),
                kind: dbflux_core::DbKind::Postgres,
                metadata: metadata(),
                schema_loading_strategy: dbflux_core::SchemaLoadingStrategy::SingleDatabase,
                schema_features: dbflux_core::SchemaFeatures::empty(),
                code_gen_capabilities: dbflux_core::CodeGenCapabilities::empty(),
            }),
            DriverRequestBody::Ping if session_lost => OperatorReply::Error {
                code: error_code::SESSION_NOT_FOUND.to_string(),
                message: "no session 's-1' on this connection".to_string(),
                confirmation: None,
                file_kind: None,
            },
            _ => tunnelled(DriverResponseBody::Pong),
        }
    }

    fn machine(session_lost: Arc<AtomicBool>) -> ScriptedMachine {
        ScriptedMachine::new(move |op| answer(op, session_lost.load(Ordering::SeqCst)))
    }

    fn answer(op: &OperatorOp, session_lost: bool) -> OperatorReply {
        match op {
            OperatorOp::ListProfiles => OperatorReply::Profiles {
                profiles: vec![ProfileSummary {
                    id: "remote-1".to_string(),
                    name: "shop-eu".to_string(),
                    driver: "postgres".to_string(),
                    environment: None,
                    read_only: false,
                    secret_source: "store".to_string(),
                    driver_metadata: Some(metadata()),
                }],
            },
            OperatorOp::OpenSession { .. } => OperatorReply::SessionOpened {
                session_id: "s-1".to_string(),
            },
            OperatorOp::CloseSession { session_id } => OperatorReply::SessionClosed {
                session_id: session_id.clone(),
            },
            OperatorOp::DriverRequest { body, .. } => answer_driver(body, session_lost),
            other => unscripted(other),
        }
    }

    struct Linked {
        machine: ScriptedMachine,
        app_state: Entity<AppStateEntity>,
        profile_id: Uuid,
        _panel: Entity<MachinesPanel>,
        _directory: tempfile::TempDir,
    }

    fn connect(linked: &Linked, window: &mut VisualTestContext) -> Arc<dyn Connection> {
        let params = linked
            .app_state
            .read_with(window, |state, _| {
                state.prepare_connect_remote_profile(linked.profile_id, Default::default())
            })
            .expect("the profile can be opened");
        let connection: Arc<dyn Connection> = Arc::from(
            params
                .driver
                .connect_with_secrets(&params.profile, None, None)
                .expect("the machine opens the session"),
        );
        linked.app_state.update(window, |state, _| {
            state.apply_connect_profile(
                params.profile,
                connection.clone(),
                None,
                None,
                false,
                dbflux_core::WritePrivilege::Unknown,
            );
        });
        connection
    }

    fn open(
        cx: &mut TestAppContext,
        session_lost: Arc<AtomicBool>,
    ) -> (Linked, &mut VisualTestContext) {
        cx.update(|cx| {
            let host = cx.new(|_| dbflux_ui_base::toast::ToastHost::new());
            cx.set_global(dbflux_ui_base::toast::ToastGlobal { host });
        });
        let machine = machine(session_lost);
        let (host, directory, _keyring) = test_host_with_connector(machine.connector());
        let app_state = cx.update(|cx| {
            cx.new(|_| {
                let runtime = StorageRuntime::in_memory().expect("storage");
                let mut state =
                    AppStateEntity::new_with_storage_runtime(runtime).expect("app state");
                state.use_machines_host(host.clone());
                state
            })
        });
        let (_, window) = cx.add_window_view(|_, _| gpui::Empty);
        let record = enrolled_machine(&host, window);
        let panel = window.update(|_, cx| {
            let (panel_host, state) = (host.clone(), app_state.clone());
            cx.new(|cx| MachinesPanel::with_host_and_state(Ok(panel_host), Some(state), cx))
        });
        host.connect(record.id()).expect("the link starts");
        panel.update(window, |panel, cx| panel.watch(record.id(), cx));
        wait_until(window, |window| {
            app_state.read_with(window, |state, _| {
                !state.remote_profiles().for_machine(record.id()).is_empty()
            })
        });
        let profile_id = app_state.read_with(window, |state, _| {
            state.remote_profiles().for_machine(record.id())[0].local_id
        });
        (
            Linked {
                machine,
                app_state,
                profile_id,
                _panel: panel,
                _directory: directory,
            },
            window,
        )
    }

    fn is_connected(linked: &Linked, window: &mut VisualTestContext) -> bool {
        linked.app_state.read_with(window, |state, _| {
            state.connections().contains_key(&linked.profile_id)
        })
    }

    fn pings(linked: &Linked) -> usize {
        linked
            .machine
            .requests()
            .iter()
            .filter(|op| {
                matches!(
                    op,
                    OperatorOp::DriverRequest { body, .. }
                        if matches!(**body, DriverRequestBody::Ping)
                )
            })
            .count()
    }

    #[gpui::test]
    fn a_link_that_comes_back_without_the_session_disconnects_it(cx: &mut TestAppContext) {
        let session_lost = Arc::new(AtomicBool::new(false));
        let (linked, window) = open(cx, session_lost.clone());
        connect(&linked, window);
        assert!(is_connected(&linked, window));

        session_lost.store(true, Ordering::SeqCst);
        linked.machine.drop_connections();

        wait_until(window, |window| !is_connected(&linked, window));
        connect(&linked, window);
        assert!(is_connected(&linked, window), "it reconnects as any other");
    }

    #[gpui::test]
    fn a_session_the_machine_still_holds_stays_connected(cx: &mut TestAppContext) {
        let (linked, window) = open(cx, Arc::new(AtomicBool::new(false)));
        connect(&linked, window);
        let before = pings(&linked);

        linked.machine.drop_connections();

        wait_until(window, |_| pings(&linked) > before);
        window.run_until_parked();
        assert!(is_connected(&linked, window));
    }

    #[gpui::test]
    fn an_edit_from_another_desktop_disconnects_the_closed_session(cx: &mut TestAppContext) {
        let session_lost = Arc::new(AtomicBool::new(false));
        let (linked, window) = open(cx, session_lost.clone());
        connect(&linked, window);
        let before = pings(&linked);

        linked.machine.push(OperatorEvent::ProfileUpdated {
            profile_id: "remote-2".to_string(),
        });
        window.run_until_parked();
        std::thread::sleep(std::time::Duration::from_millis(200));
        window.run_until_parked();
        assert_eq!(pings(&linked), before, "another connection's edit");

        session_lost.store(true, Ordering::SeqCst);
        linked.machine.push(OperatorEvent::ProfileUpdated {
            profile_id: "remote-1".to_string(),
        });
        wait_until(window, |window| !is_connected(&linked, window));
    }

    #[gpui::test]
    fn the_answer_about_a_replaced_connection_leaves_the_new_one(cx: &mut TestAppContext) {
        let (linked, window) = open(cx, Arc::new(AtomicBool::new(false)));
        let replaced = connect(&linked, window);
        linked.app_state.update(window, |state, _| {
            let _teardown = state.disconnect(linked.profile_id);
        });
        connect(&linked, window);

        let disconnected = linked.app_state.update(window, |state, _| {
            state.disconnect_lost_session(linked.profile_id, &replaced)
        });

        assert!(!disconnected);
        assert!(is_connected(&linked, window));
    }

    fn count(machine: &ScriptedMachine, wanted: fn(&OperatorOp) -> bool) -> usize {
        machine.requests().iter().filter(|op| wanted(op)).count()
    }

    fn listings(machine: &ScriptedMachine) -> usize {
        count(machine, |op| matches!(op, OperatorOp::ListProfiles))
    }

    /// Waits without running the UI executor, so the panel sees nothing of
    /// what happens meanwhile.
    fn wait_unseen(mut done: impl FnMut() -> bool) {
        for _ in 0..500 {
            if done() {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        panic!("the link did not settle");
    }

    #[gpui::test]
    fn a_link_that_went_down_and_up_unseen_is_checked_and_listed_again(cx: &mut TestAppContext) {
        let session_lost = Arc::new(AtomicBool::new(false));
        let (linked, window) = open(cx, session_lost.clone());
        connect(&linked, window);
        window.run_until_parked();
        let listed = listings(&linked.machine);
        let pumps = count(&linked.machine, |op| matches!(op, OperatorOp::StoreStatus));

        session_lost.store(true, Ordering::SeqCst);
        linked.machine.drop_connections();
        wait_unseen(|| count(&linked.machine, |op| matches!(op, OperatorOp::StoreStatus)) > pumps);

        wait_until(window, |window| !is_connected(&linked, window));
        wait_until(window, |_| listings(&linked.machine) > listed);
    }

    fn panel_and_state(
        cx: &mut TestAppContext,
        machine: &ScriptedMachine,
    ) -> (
        Arc<dbflux_app::machine_links::MachinesHost>,
        Entity<AppStateEntity>,
        tempfile::TempDir,
    ) {
        cx.update(|cx| {
            let host = cx.new(|_| dbflux_ui_base::toast::ToastHost::new());
            cx.set_global(dbflux_ui_base::toast::ToastGlobal { host });
        });
        let (host, directory, _keyring) = test_host_with_connector(machine.connector());
        let app_state = cx.update(|cx| {
            cx.new(|_| {
                let runtime = StorageRuntime::in_memory().expect("storage");
                let mut state =
                    AppStateEntity::new_with_storage_runtime(runtime).expect("app state");
                state.use_machines_host(host.clone());
                state
            })
        });
        (host, app_state, directory)
    }

    fn has_profiles(
        app_state: &Entity<AppStateEntity>,
        machine_id: &str,
        window: &mut VisualTestContext,
    ) -> bool {
        app_state.read_with(window, |state, _| {
            !state.remote_profiles().for_machine(machine_id).is_empty()
        })
    }

    #[gpui::test]
    fn a_machine_already_connected_when_its_record_is_learned_is_listed(cx: &mut TestAppContext) {
        let scripted = machine(Arc::new(AtomicBool::new(false)));
        let (host, app_state, _directory) = panel_and_state(cx, &scripted);
        let (_, window) = cx.add_window_view(|_, _| gpui::Empty);
        let record = enrolled_machine(&host, window);
        host.connect(record.id()).expect("the link starts");
        wait_unseen(|| count(&scripted, |op| matches!(op, OperatorOp::StoreStatus)) > 0);

        let _panel = window.update(|_, cx| {
            let (panel_host, state) = (host.clone(), app_state.clone());
            cx.new(|cx| MachinesPanel::with_host_and_state(Ok(panel_host), Some(state), cx))
        });

        wait_until(window, |window| {
            has_profiles(&app_state, record.id(), window)
        });
    }

    #[gpui::test]
    fn the_first_connect_lists_the_connections_once(cx: &mut TestAppContext) {
        let scripted = machine(Arc::new(AtomicBool::new(false)));
        let (host, app_state, _directory) = panel_and_state(cx, &scripted);
        let (_, window) = cx.add_window_view(|_, _| gpui::Empty);
        let panel = window.update(|_, cx| {
            let (panel_host, state) = (host.clone(), app_state.clone());
            cx.new(|cx| MachinesPanel::with_host_and_state(Ok(panel_host), Some(state), cx))
        });
        window.run_until_parked();
        // Watched before its link exists, as at start.
        let record = enrolled_machine_watched(&host, &panel, window);

        wait_until(window, |window| {
            has_profiles(&app_state, record.id(), window)
        });
        std::thread::sleep(std::time::Duration::from_millis(200));
        window.run_until_parked();
        assert_eq!(listings(&scripted), 1);
    }

    fn enrolled_machine_watched(
        host: &dbflux_app::machine_links::MachinesHost,
        panel: &Entity<MachinesPanel>,
        window: &mut VisualTestContext,
    ) -> dbflux_machine_link::MachineRecord {
        let record = host
            .add_machine(dbflux_machine_link::NewMachine {
                display_name: "vps-agents".to_string(),
                host: "203.0.113.42".to_string(),
                port: 22,
                user: "dbflux-operator".to_string(),
                identity_file: None,
                remote_socket_path: dbflux_machine_link::DEFAULT_REMOTE_SOCKET.to_string(),
            })
            .expect("add");
        panel.update(window, |panel, cx| {
            panel.records = vec![record.clone()];
            panel.watch(record.id(), cx);
        });
        window.executor().allow_parking();
        let executor = window.foreground_executor();
        let pending = executor
            .block_test(host.begin_enrollment(record.id()))
            .expect("the scan task ran")
            .expect("the scan found the key");
        executor
            .block_test(host.confirm_enrollment(pending, KEY_FINGERPRINT.to_string()))
            .expect("the confirm task ran")
            .expect("the fingerprint matches");
        host.connect(record.id()).expect("the link starts");
        record
    }

    fn refuses_to_list(machine: &ScriptedMachine) {
        machine.answer_with(|op| match op {
            OperatorOp::ListProfiles => OperatorReply::Error {
                code: error_code::INTERNAL.to_string(),
                message: "no profile file".to_string(),
                confirmation: None,
                file_kind: None,
            },
            other => answer(other, false),
        });
    }

    #[gpui::test]
    fn a_failed_listing_keeps_the_open_connection_and_what_was_listed(cx: &mut TestAppContext) {
        let (linked, window) = open(cx, Arc::new(AtomicBool::new(false)));
        connect(&linked, window);
        window.run_until_parked();

        refuses_to_list(&linked.machine);
        let panel = linked._panel.clone();
        panel.update(window, |panel, cx| {
            let id = panel.records[0].id().to_string();
            panel.reload_listing(&id, cx);
        });
        wait_until(window, |window| {
            panel.read_with(window, |panel, _| !panel.listing_failures.is_empty())
        });
        window.run_until_parked();

        assert!(is_connected(&linked, window));
        let row = panel.update(window, |panel, _| panel.rows().remove(0));
        assert!(row.listing_failure.is_some());
        assert_eq!(row.visible_profiles().len(), 1);
        assert_eq!(row.inline_actions(), [MachineAction::CheckAgain]);
        linked.app_state.read_with(window, |state, _| {
            assert!(state.remote_profiles().get(linked.profile_id).is_some());
        });
    }

    #[gpui::test]
    fn unlinking_disconnects_a_machine_that_could_not_list(cx: &mut TestAppContext) {
        let (linked, window) = open(cx, Arc::new(AtomicBool::new(false)));
        connect(&linked, window);
        window.run_until_parked();
        refuses_to_list(&linked.machine);
        let panel = linked._panel.clone();
        let (id, host) = panel.read_with(window, |panel, _| {
            (
                panel.records[0].id().to_string(),
                panel.host().expect("a host"),
            )
        });
        panel.update(window, |panel, cx| panel.reload_listing(&id, cx));
        wait_until(window, |window| {
            panel.read_with(window, |panel, _| !panel.listing_failures.is_empty())
        });

        host.unlink(&id).expect("unlinks");
        panel.update(window, |panel, cx| panel.refresh(cx));

        wait_until(window, |window| !is_connected(&linked, window));
    }

    struct Pair {
        machines: [ScriptedMachine; 2],
        ids: [String; 2],
        host: Arc<dbflux_app::machine_links::MachinesHost>,
        app_state: Entity<AppStateEntity>,
        _directory: tempfile::TempDir,
    }

    impl Pair {
        fn new(cx: &mut TestAppContext) -> Self {
            cx.executor().allow_parking();
            cx.update(|cx| {
                let host = cx.new(|_| dbflux_ui_base::toast::ToastHost::new());
                cx.set_global(dbflux_ui_base::toast::ToastGlobal { host });
            });
            let machines = [
                machine(Arc::new(AtomicBool::new(false))),
                machine(Arc::new(AtomicBool::new(false))),
            ];
            let directory = tempfile::tempdir().expect("temp dir");
            let fleet = fleet(
                directory.path(),
                &[("vps-agents", &machines[0]), ("staging", &machines[1])],
            );
            let host = Arc::new(
                dbflux_app::machine_links::MachinesHost::new(fleet.links.clone()).expect("host"),
            );
            let ids = [0, 1].map(|index: usize| fleet.records[index].id().to_string());
            let app_state = cx.update(|cx| {
                cx.new(|_| {
                    let runtime = StorageRuntime::in_memory().expect("storage");
                    let mut state =
                        AppStateEntity::new_with_storage_runtime(runtime).expect("app state");
                    state.use_machines_host(host.clone());
                    state
                })
            });
            Self {
                machines,
                ids,
                host,
                app_state,
                _directory: directory,
            }
        }

        fn panel(&self, window: &mut VisualTestContext) -> Entity<MachinesPanel> {
            let (host, state) = (self.host.clone(), self.app_state.clone());
            window.update(|_, cx| {
                cx.new(|cx| MachinesPanel::with_host_and_state(Ok(host), Some(state), cx))
            })
        }

        fn pumps(&self) -> [usize; 2] {
            [0, 1].map(|index: usize| {
                count(&self.machines[index], |op| {
                    matches!(op, OperatorOp::StoreStatus)
                })
            })
        }

        fn both_connected(&self) -> bool {
            self.ids.iter().all(|id| {
                matches!(
                    self.host.link_state(id),
                    Some(dbflux_machine_link::LinkState::Connected { .. })
                )
            })
        }

        fn lists(&self, index: usize, name: &str, window: &mut VisualTestContext) -> bool {
            self.app_state.read_with(window, |state, _| {
                state
                    .remote_profiles()
                    .for_machine(&self.ids[index])
                    .iter()
                    .any(|entry| entry.summary.name == name)
            })
        }
    }

    #[gpui::test]
    fn two_machines_connected_before_their_records_are_both_listed(cx: &mut TestAppContext) {
        let pair = Pair::new(cx);
        let (_, window) = cx.add_window_view(|_, _| gpui::Empty);
        for id in &pair.ids {
            pair.host.connect(id).expect("the link starts");
        }
        wait_unseen(|| pair.both_connected() && pair.pumps().iter().all(|count| *count > 0));

        let _panel = pair.panel(window);

        wait_until(window, |window| {
            pair.lists(0, "shop-eu", window) && pair.lists(1, "shop-eu", window)
        });
    }

    #[gpui::test]
    fn two_machines_that_reconnect_at_once_are_both_listed_again(cx: &mut TestAppContext) {
        let pair = Pair::new(cx);
        let (_, window) = cx.add_window_view(|_, _| gpui::Empty);
        let panel = pair.panel(window);
        wait_until(window, |_| pair.both_connected());
        for (index, id) in pair.ids.iter().enumerate() {
            panel.update(window, |panel, cx| panel.reload_listing(id, cx));
            wait_until(window, |window| pair.lists(index, "shop-eu", window));
        }
        let pumps = pair.pumps();

        for scripted in &pair.machines {
            scripted.answer_with(|op| match op {
                OperatorOp::ListProfiles => OperatorReply::Profiles {
                    profiles: vec![ProfileSummary {
                        id: "remote-1".to_string(),
                        name: "shop-us".to_string(),
                        driver: "postgres".to_string(),
                        environment: None,
                        read_only: false,
                        secret_source: "store".to_string(),
                        driver_metadata: Some(metadata()),
                    }],
                },
                other => answer(other, false),
            });
            scripted.drop_connections();
        }
        wait_unseen(|| {
            let now = pair.pumps();
            now[0] > pumps[0] && now[1] > pumps[1] && pair.both_connected()
        });
        std::thread::sleep(std::time::Duration::from_millis(100));

        wait_until(window, |window| {
            pair.lists(0, "shop-us", window) && pair.lists(1, "shop-us", window)
        });
    }
}
