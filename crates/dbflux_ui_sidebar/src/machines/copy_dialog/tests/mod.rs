use std::collections::HashMap;
use std::sync::Arc;

use dbflux_app::keymap::{Command, ContextId};
use dbflux_core::{ConnectionProfile, DaemonEgressMode, DbConfig, ValueRef};
use dbflux_ipc::daemon_socket::{OperatorOp, OperatorReply, StoreState, error_code};
use dbflux_machine_link::scripted::{ScriptedMachine, unscripted};
use dbflux_ui_base::keyboard_coverage::{
    Coverage, FrameCapture, KeyboardPath, MODAL_CHROME, SurfaceRegistry,
};
use dbflux_ui_base::modals::test_host::host_modal;
use gpui::{AppContext, Entity, TestAppContext, VisualTestContext};
use uuid::Uuid;

use super::result::Travelled;
use super::{CopyConnectionDialog, CopyMachineEvent, Load, Refusal};
use crate::machines::model::EgressKind;
use crate::machines::panel::MachinesPanel;
use crate::machines::test_support::{enrolled_machine, test_host_with_connector, wait_until};
use crate::table_loading::object_tree_adapter_tests::test_app_state;

mod auth_profile;
mod machine_files;
mod proxy_ca;

const COPY_DIALOG: SurfaceRegistry = SurfaceRegistry {
    name: "copy a connection to a machine dialog",
    contexts: &[ContextId::Modal],
    entries: &[
        (
            "copy-machine-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
        (
            "copy-machine-confirm",
            KeyboardPath::Command(Command::Execute),
        ),
        ("copy-machine-open-settings", KeyboardPath::TabStop),
        ("copy-machine-unlock", KeyboardPath::TabStop),
        ("copy-machine-dest-*", KeyboardPath::TabStop),
    ],
};

fn postgres(host: &str) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "shop-pg",
        DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: host.to_string(),
            port: 5432,
            user: "app".to_string(),
            database: "shop".to_string(),
            ssl_mode: Some("verify-full".to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    );
    profile.save_password = false;
    profile.value_refs = HashMap::from([(
        "password".to_string(),
        ValueRef::Literal {
            value: "hunter2".to_string(),
        },
    )]);
    profile
}

fn answers(store: StoreState, copy: OperatorReply) -> impl Fn(&OperatorOp) -> OperatorReply {
    move |op| match op {
        OperatorOp::StoreStatus => OperatorReply::StoreStatus {
            state: store,
            started_at_epoch_ms: 0,
            unavailable_profiles: 3,
            agent_calls_refused: 2,
        },
        OperatorOp::CopyProfile { .. } => copy.clone(),
        OperatorOp::ListProfiles => OperatorReply::Profiles {
            profiles: Vec::new(),
        },
        OperatorOp::ListPendingApprovals => OperatorReply::PendingApprovals {
            pending: Vec::new(),
        },
        other => unscripted(other),
    }
}

fn copied() -> OperatorReply {
    OperatorReply::ProfileCopied {
        profile_id: "new-id".to_string(),
        warning: None,
    }
}

fn refusal(code: &str) -> OperatorReply {
    OperatorReply::Error {
        code: code.to_string(),
        message: format!("the machine says {code}"),
        confirmation: None,
        file_kind: None,
    }
}

struct Opened {
    dialog: Entity<CopyConnectionDialog>,
    machine: ScriptedMachine,
    profile_id: Uuid,
    _directory: tempfile::TempDir,
}

fn open_dialog(
    cx: &mut TestAppContext,
    profile: ConnectionProfile,
    store: StoreState,
    reply: OperatorReply,
) -> (Opened, &mut VisualTestContext) {
    open_dialog_through(cx, profile, None, store, reply)
}

fn open_dialog_through(
    cx: &mut TestAppContext,
    profile: ConnectionProfile,
    proxy: Option<dbflux_core::ProxyProfile>,
    store: StoreState,
    reply: OperatorReply,
) -> (Opened, &mut VisualTestContext) {
    let machine = ScriptedMachine::new(answers(store, reply));
    open_dialog_on(cx, profile, proxy, machine)
}

fn open_dialog_on(
    cx: &mut TestAppContext,
    profile: ConnectionProfile,
    proxy: Option<dbflux_core::ProxyProfile>,
    machine: ScriptedMachine,
) -> (Opened, &mut VisualTestContext) {
    let profile_id = profile.id;
    let state = test_app_state(cx);
    state.update(cx, |state, _| {
        if let Some(proxy) = proxy {
            state.add_proxy(proxy);
        }
        let _save = state.add_profile_in_folder(profile, None);
    });
    let (host, directory, _keyring) = test_host_with_connector(machine.connector());
    let panel_host = host.clone();
    let panel_state = state.clone();
    let (dialog, _outside, window) = host_modal(cx, move |window, cx| {
        let panel = cx.new(|cx| {
            MachinesPanel::with_host_and_state(Ok(panel_host), Some(panel_state.clone()), cx)
        });
        CopyConnectionDialog::new(panel, panel_state, window, cx)
    });
    let record = enrolled_machine(&host, window);
    host.connect(record.id()).expect("the link starts");
    let panel = dialog.read_with(window, |dialog, _| dialog.panel.clone());
    panel.update(window, |panel, cx| panel.refresh(cx));
    wait_until(window, |window| {
        dialog.read_with(window, |dialog, cx| {
            dialog
                .destinations(cx)
                .first()
                .is_some_and(|destination| destination.selectable)
        })
    });
    dialog.update_in(window, |dialog, window, cx| {
        dialog.open(profile_id, window, cx)
    });
    wait_until(window, |window| {
        dialog.read_with(window, |dialog, _| matches!(dialog.load, Load::Ready(_)))
    });
    (
        Opened {
            dialog,
            machine,
            profile_id,
            _directory: directory,
        },
        window,
    )
}

fn focus_name(window: &mut VisualTestContext, opened: &Opened) {
    let name = opened
        .dialog
        .read_with(window, |dialog, _| dialog.name.clone());
    name.update_in(window, |input, window, cx| input.focus(window, cx));
    window.run_until_parked();
}

/// Lets a focused input's cursor blink for a few seconds.
fn let_the_cursor_blink(window: &mut VisualTestContext) {
    for _ in 0..8 {
        window
            .executor()
            .advance_clock(std::time::Duration::from_millis(500));
        window.run_until_parked();
    }
}

fn sent_copy(machine: &ScriptedMachine) -> Option<serde_json::Value> {
    machine.requests().into_iter().find_map(|op| match op {
        OperatorOp::CopyProfile {
            profile, secrets, ..
        } => Some(serde_json::json!({
            "profile": profile,
            "secrets": secrets.iter().map(|secret| secret.field.clone()).collect::<Vec<_>>(),
        })),
        _ => None,
    })
}

#[gpui::test]
fn opening_previews_the_connection_and_picks_the_ready_machine(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(
        cx,
        postgres("db.example.com"),
        StoreState::Unlocked,
        copied(),
    );

    opened.dialog.read_with(window, |dialog, cx| {
        let Load::Ready(loaded) = &dialog.load else {
            panic!("not loaded");
        };
        assert_eq!(loaded.preview.profile.name, "shop-pg");
        assert!(loaded.preview.password);
        assert!(loaded.preview.can_copy());
        assert_eq!(dialog.name.read(cx).value().as_ref(), "shop-pg");
        let selected = dialog.selected_destination(cx).expect("a destination");
        assert!(selected.ready);
        assert_eq!(selected.name, "vps-agents");
        assert!(dialog.can_copy(cx));
    });
}

#[gpui::test]
fn copying_sends_the_new_name_with_the_password_and_closes_the_dialog(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(
        cx,
        postgres("db.example.com"),
        StoreState::Unlocked,
        copied(),
    );
    let name = opened
        .dialog
        .read_with(window, |dialog, _| dialog.name.clone());
    name.update_in(window, |input, window, cx| {
        input.set_value("shop-eu", window, cx)
    });

    opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
    wait_until(window, |window| {
        !opened
            .dialog
            .read_with(window, |dialog, _| dialog.is_visible())
    });

    let sent = sent_copy(&opened.machine).expect("a copy_profile request");
    assert_eq!(sent["profile"]["name"], "shop-eu");
    assert_eq!(sent["secrets"], serde_json::json!(["password"]));
    let local_name = opened.dialog.read_with(window, |dialog, cx| {
        dialog
            .app_state
            .read(cx)
            .profiles()
            .iter()
            .find(|profile| profile.id == opened.profile_id)
            .map(|profile| profile.name.clone())
    });
    assert_eq!(
        local_name.as_deref(),
        Some("shop-pg"),
        "the local profile keeps its name"
    );
}

#[gpui::test]
fn a_locked_destination_can_be_picked_but_not_copied_to_and_offers_unlock(cx: &mut TestAppContext) {
    let (opened, window) =
        open_dialog(cx, postgres("db.example.com"), StoreState::Locked, copied());

    opened.dialog.update(window, |dialog, cx| {
        dialog.select("not-a-machine", cx);
    });
    let id = opened
        .dialog
        .read_with(window, |dialog, cx| dialog.destinations(cx)[0].id.clone());
    opened
        .dialog
        .update(window, |dialog, cx| dialog.select(&id, cx));

    opened.dialog.read_with(window, |dialog, cx| {
        let selected = dialog.selected_destination(cx).expect("selected");
        assert!(!selected.ready);
        assert!(selected.selectable);
        assert!(!dialog.can_copy(cx));
    });
    opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
    window.run_until_parked();
    assert!(
        sent_copy(&opened.machine).is_none(),
        "nothing is sent to a locked store"
    );
}

#[gpui::test]
fn a_machine_that_answers_secrets_locked_keeps_the_dialog_open_on_that_machine(
    cx: &mut TestAppContext,
) {
    let (opened, window) = open_dialog(
        cx,
        postgres("db.example.com"),
        StoreState::Unlocked,
        refusal(error_code::SECRETS_LOCKED),
    );

    opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
    wait_until(window, |window| {
        opened
            .dialog
            .read_with(window, |dialog, _| dialog.refusal.is_some())
    });

    opened.dialog.read_with(window, |dialog, cx| {
        assert!(dialog.is_visible());
        assert_eq!(
            dialog.refusal_for_selection(),
            Some(&Refusal::SecretsLocked)
        );
        assert!(!dialog.can_copy(cx));
    });
}

#[gpui::test]
fn driver_unavailable_names_the_machines_words_and_clears_when_the_name_changes(
    cx: &mut TestAppContext,
) {
    let (opened, window) = open_dialog(
        cx,
        postgres("db.example.com"),
        StoreState::Unlocked,
        refusal(error_code::DRIVER_UNAVAILABLE),
    );

    opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
    wait_until(window, |window| {
        opened
            .dialog
            .read_with(window, |dialog, _| dialog.refusal.is_some())
    });
    opened.dialog.read_with(window, |dialog, _| {
        assert_eq!(
            dialog.refusal_for_selection(),
            Some(&Refusal::DriverUnavailable {
                message: "the machine says driver_unavailable".to_string()
            })
        );
    });

    focus_name(window, &opened);
    window.simulate_input("-eu");
    window.run_until_parked();

    opened.dialog.read_with(window, |dialog, cx| {
        assert!(dialog.refusal_for_selection().is_none());
        assert!(dialog.can_copy(cx));
    });
}

#[gpui::test]
fn an_audit_failure_keeps_the_dialog_open_so_the_copy_can_be_tried_again(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(
        cx,
        postgres("db.example.com"),
        StoreState::Unlocked,
        refusal(error_code::AUDIT_UNAVAILABLE),
    );

    opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
    wait_until(window, |window| {
        sent_copy(&opened.machine).is_some()
            && !opened.dialog.read_with(window, |dialog, _| dialog.sending)
    });

    opened.dialog.read_with(window, |dialog, cx| {
        assert!(dialog.is_visible());
        assert!(dialog.can_copy(cx));
    });
}

#[gpui::test]
fn a_connection_that_reads_this_computer_is_blocked_and_sends_nothing(cx: &mut TestAppContext) {
    let mut profile = postgres("db.example.com");
    profile.value_refs = HashMap::from([(
        "password".to_string(),
        ValueRef::Env {
            key: "SHOP_PG_PASSWORD".to_string(),
        },
    )]);
    let (opened, window) = open_dialog(cx, profile, StoreState::Unlocked, copied());

    opened.dialog.read_with(window, |dialog, cx| {
        let Load::Ready(loaded) = &dialog.load else {
            panic!("not loaded");
        };
        assert_eq!(loaded.preview.refusals.len(), 1);
        assert!(!dialog.can_copy(cx));
    });
    opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
    window.run_until_parked();
    assert!(sent_copy(&opened.machine).is_none());
}

#[gpui::test]
fn a_proxy_login_in_clear_is_a_blocking_reason_and_sends_nothing(cx: &mut TestAppContext) {
    let mut proxy = dbflux_core::ProxyProfile::new("corp-http", dbflux_core::ProxyKind::Http);
    proxy.host = "proxy.corp".to_string();
    proxy.auth = dbflux_core::ProxyAuth::Basic {
        username: "jon".to_string(),
    };
    let mut profile = postgres("db.example.com");
    profile.proxy_profile_id = Some(proxy.id);
    let (opened, window) =
        open_dialog_through(cx, profile, Some(proxy), StoreState::Unlocked, copied());

    opened.dialog.read_with(window, |dialog, cx| {
        let Load::Ready(loaded) = &dialog.load else {
            panic!("not loaded");
        };
        let [refusal] = loaded.preview.refusals.as_slice() else {
            panic!("one blocking reason: {:?}", loaded.preview.refusals);
        };
        assert_eq!(
            refusal.kind,
            dbflux_machine_link::ReferenceKind::ClearProxyLogin
        );
        let (title, body) = super::refusal_text::refusal_text(refusal);
        assert!(title.contains("corp-http"), "{title}");
        assert!(body.contains("HTTP") && body.contains("HTTPS"), "{body}");
        assert!(!dialog.can_copy(cx));
    });
    opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
    window.run_until_parked();
    assert!(sent_copy(&opened.machine).is_none());
}

#[gpui::test]
fn opening_the_settings_closes_the_dialog_and_names_the_connection(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(cx, postgres("127.0.0.1"), StoreState::Unlocked, copied());
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = events.clone();
    let _subscription = window.update(|_, cx| {
        cx.subscribe(&opened.dialog, move |_, event: &CopyMachineEvent, _| {
            sink.lock().expect("events").push(*event);
        })
    });

    opened
        .dialog
        .update(window, |dialog, cx| dialog.open_settings(cx));

    assert!(
        !opened
            .dialog
            .read_with(window, |dialog, _| dialog.is_visible())
    );
    let seen = events.lock().expect("events").clone();
    assert!(seen.contains(&CopyMachineEvent::OpenSettings {
        profile_id: opened.profile_id
    }));
    assert!(seen.contains(&CopyMachineEvent::Closed));
}

#[gpui::test]
fn cancelling_sends_nothing_and_closes(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(
        cx,
        postgres("db.example.com"),
        StoreState::Unlocked,
        copied(),
    );

    opened.dialog.update(window, |dialog, cx| dialog.cancel(cx));

    assert!(
        !opened
            .dialog
            .read_with(window, |dialog, _| dialog.is_visible())
    );
    assert!(sent_copy(&opened.machine).is_none());
}

#[gpui::test]
fn every_clickable_element_has_a_keyboard_path_in_each_state(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(cx, reading_the_environment(), StoreState::Locked, copied());
    let capture = FrameCapture::observe(window);
    let coverage = || Coverage::new(COPY_DIALOG).with_surface(MODAL_CHROME);

    let blocked = coverage().assert_covered(&capture.frame(window));
    assert!(blocked.len() > 1, "the blocked state draws its buttons");

    let id = opened
        .dialog
        .read_with(window, |dialog, cx| dialog.destinations(cx)[0].id.clone());
    opened
        .dialog
        .update(window, |dialog, cx| dialog.select(&id, cx));
    window.run_until_parked();
    coverage().assert_covered(&capture.frame(window));
}

fn node_ids(frame: &gpui::AccessibilityFrame) -> Vec<String> {
    frame
        .nodes()
        .map(|(_, node)| node.id().to_string())
        .collect()
}

fn prefer(host: &str) -> ConnectionProfile {
    let mut profile = postgres(host);
    if let DbConfig::Postgres { ssl_mode, .. } = &mut profile.config {
        *ssl_mode = Some("prefer".to_string());
    }
    profile
}

fn redis_cluster() -> ConnectionProfile {
    let mut profile = ConnectionProfile::new("orders-cache", DbConfig::default_redis());
    if let DbConfig::Redis {
        topology, ssl_mode, ..
    } = &mut profile.config
    {
        *topology = Some("cluster".to_string());
        *ssl_mode = Some("verify".to_string());
    }
    profile.save_password = false;
    profile
}

/// Opens the dialog on a machine whose hello reports `mode`.
fn open_dialog_in(
    cx: &mut TestAppContext,
    profile: ConnectionProfile,
    mode: Option<DaemonEgressMode>,
) -> (Opened, &mut VisualTestContext) {
    let machine = ScriptedMachine::new(answers(StoreState::Unlocked, copied()));
    machine.report_egress_mode(mode);
    open_dialog_on(cx, profile, None, machine)
}

#[gpui::test]
fn a_connection_the_machines_mode_refuses_shows_why_and_sends_nothing(cx: &mut TestAppContext) {
    for (profile, mode) in [
        (redis_cluster(), Some(DaemonEgressMode::Strict)),
        // A server that reports no mode is older, and older servers are strict.
        (redis_cluster(), None),
        (prefer("db.example.com"), Some(DaemonEgressMode::Strict)),
    ] {
        let (opened, window) = open_dialog_in(cx, profile, mode);
        let capture = FrameCapture::observe(window);
        window.run_until_parked();

        let ids = node_ids(&capture.frame(window));
        assert!(
            ids.contains(&"copy-machine-egress-refusal".to_string()),
            "{mode:?}: {ids:?}"
        );
        opened.dialog.read_with(window, |dialog, cx| {
            assert!(!dialog.can_copy(cx), "{mode:?}: Copy is disabled");
        });
        opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
        window.run_until_parked();
        assert!(sent_copy(&opened.machine).is_none(), "{mode:?}");
    }
}

#[gpui::test]
fn a_relaxed_machine_takes_what_strict_would_refuse(cx: &mut TestAppContext) {
    for profile in [redis_cluster(), prefer("db.example.com")] {
        let (opened, window) = open_dialog_in(cx, profile, Some(DaemonEgressMode::Relaxed));
        let capture = FrameCapture::observe(window);
        window.run_until_parked();

        let ids = node_ids(&capture.frame(window));
        assert!(
            !ids.contains(&"copy-machine-egress-refusal".to_string()),
            "{ids:?}"
        );
        opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
        wait_until(window, |_| sent_copy(&opened.machine).is_some());
    }
}

#[gpui::test]
fn the_preflight_follows_the_destinations_mode(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog_in(cx, redis_cluster(), Some(DaemonEgressMode::Strict));
    opened.dialog.read_with(window, |dialog, cx| {
        assert!(!dialog.can_copy(cx));
    });

    let destination = opened.dialog.read_with(window, |dialog, cx| {
        dialog.selected_destination(cx).expect("a destination")
    });
    let relaxed = super::destination::Destination {
        egress_mode: Some(EgressKind::Relaxed),
        ..destination.clone()
    };
    opened.dialog.read_with(window, |dialog, cx| {
        assert!(dialog.egress_refusal(&destination, cx).is_some());
        assert_eq!(dialog.egress_refusal(&relaxed, cx), None);
    });
}

#[gpui::test]
fn the_refusal_offers_relaxed_mode_only_when_relaxed_would_take_it(cx: &mut TestAppContext) {
    let sqlite = ConnectionProfile::new("notes", DbConfig::default_sqlite());
    for (profile, offers) in [(redis_cluster(), true), (sqlite, false)] {
        let (opened, window) = open_dialog_in(cx, profile, Some(DaemonEgressMode::Strict));
        let body = opened.dialog.read_with(window, |dialog, cx| {
            let destination = dialog
                .destinations(cx)
                .into_iter()
                .next()
                .expect("a destination");
            dialog.egress_refusal(&destination, cx).expect("refused")
        });
        assert!(body.starts_with("Nothing was sent to "), "{body}");
        assert_eq!(body.contains("/etc/dbflux/daemon.toml"), offers, "{body}");
    }
}

fn reading_the_environment() -> ConnectionProfile {
    let mut profile = postgres("db.example.com");
    profile.value_refs = HashMap::from([(
        "password".to_string(),
        ValueRef::Env {
            key: "PGPASSWORD".to_string(),
        },
    )]);
    profile
}

fn localhost_postgres(ssl_mode: &str) -> ConnectionProfile {
    let mut profile = postgres("localhost");
    if let DbConfig::Postgres { ssl_mode: slot, .. } = &mut profile.config {
        *slot = Some(ssl_mode.to_string());
    }
    profile
}

fn localhost_redis() -> ConnectionProfile {
    let mut profile = ConnectionProfile::new("cache", DbConfig::default_redis());
    if let DbConfig::Redis { host, .. } = &mut profile.config {
        *host = "localhost".to_string();
    }
    profile.save_password = false;
    profile
}

fn localhost_mongodb() -> ConnectionProfile {
    let mut profile = ConnectionProfile::new("docs", DbConfig::default_mongodb());
    if let DbConfig::MongoDB { host, .. } = &mut profile.config {
        *host = "localhost".to_string();
    }
    profile.save_password = false;
    profile
}

#[gpui::test]
fn strict_refuses_an_unverified_localhost_connection_by_the_egress_rule(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog_in(
        cx,
        localhost_postgres("disable"),
        Some(DaemonEgressMode::Strict),
    );
    let capture = FrameCapture::observe(window);
    window.run_until_parked();

    let ids = node_ids(&capture.frame(window));
    assert!(
        ids.contains(&"copy-machine-egress-refusal".to_string()),
        "{ids:?}"
    );
    opened.dialog.read_with(window, |dialog, cx| {
        assert!(!dialog.can_copy(cx));
    });
}

#[gpui::test]
fn a_localhost_connection_copies_with_a_warning_that_it_means_the_machine(cx: &mut TestAppContext) {
    let strict = Some(DaemonEgressMode::Strict);
    let relaxed = Some(DaemonEgressMode::Relaxed);
    for (profile, mode) in [
        (localhost_postgres("verify-full"), strict),
        (localhost_postgres("disable"), relaxed),
        (localhost_redis(), relaxed),
        (localhost_mongodb(), relaxed),
    ] {
        let driver = profile.driver_id();
        let (opened, window) = open_dialog_in(cx, profile, mode);
        let capture = FrameCapture::observe(window);
        window.run_until_parked();

        let ids = node_ids(&capture.frame(window));
        assert!(
            ids.contains(&"copy-machine-loopback-host".to_string()),
            "{driver} {mode:?}: {ids:?}"
        );
        opened.dialog.read_with(window, |dialog, cx| {
            assert!(dialog.can_copy(cx), "{driver} {mode:?}");
        });
        opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
        wait_until(window, |_| sent_copy(&opened.machine).is_some());
    }
}

#[gpui::test]
fn the_password_row_is_listed_and_the_password_travels_with_the_copy(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(
        cx,
        postgres("db.example.com"),
        StoreState::Unlocked,
        copied(),
    );

    opened.dialog.read_with(window, |dialog, _| {
        let Load::Ready(loaded) = &dialog.load else {
            panic!("not loaded");
        };
        assert!(loaded.preview.password, "the Password row is listed");
    });
    opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
    wait_until(window, |_| sent_copy(&opened.machine).is_some());

    assert_eq!(
        sent_copy(&opened.machine).expect("a copy was sent")["secrets"],
        serde_json::json!(["password"])
    );
}

fn body(password: bool, tunnel: bool, proxy: bool) -> String {
    body_with_files(password, tunnel, proxy, false)
}

fn body_with_files(password: bool, tunnel: bool, proxy: bool, files: bool) -> String {
    Travelled {
        password,
        tunnel,
        proxy,
        files,
        auth_profile: None,
    }
    .body("vps-eu", None)
    .unwrap_or_default()
}

#[test]
fn the_success_toast_names_only_the_secrets_that_travelled() {
    assert_eq!(
        body(true, false, false),
        "Stored in the secret store of vps-eu: the password."
    );
    assert_eq!(
        body(false, true, false),
        "Stored in the secret store of vps-eu: the SSH tunnel credentials."
    );
    assert_eq!(
        body(false, false, true),
        "Stored in the secret store of vps-eu: the proxy credentials."
    );
    assert_eq!(
        body(true, true, true),
        "Stored in the secret store of vps-eu: the password, the SSH tunnel credentials, the proxy credentials."
    );
    assert_eq!(
        body(true, false, true),
        "Stored in the secret store of vps-eu: the password, the proxy credentials."
    );
    assert_eq!(body(false, false, false), "");
    assert_eq!(
        body_with_files(true, false, false, true),
        "Stored in the secret store of vps-eu: the password, the key and certificate files."
    );
    assert_eq!(
        body_with_files(false, false, false, true),
        "Stored in the secret store of vps-eu: the key and certificate files."
    );
}

fn naming_root_ca(host: &str, path: &std::path::Path) -> ConnectionProfile {
    let mut profile = postgres(host);
    assert!(profile.config.set_carried_file_path(
        dbflux_core::CarriedFileKind::TlsRootCa,
        Some(path.to_str().expect("utf-8").to_string())
    ));
    profile
}

#[gpui::test]
fn a_file_the_connection_names_is_listed_and_travels_as_content_not_as_a_path(
    cx: &mut TestAppContext,
) {
    let directory = tempfile::tempdir().expect("scratch");
    let root = directory.path().join("root-ca");
    std::fs::write(
        &root,
        "-----BEGIN CERTIFICATE-----\nMIIBplanted\n-----END CERTIFICATE-----\n",
    )
    .expect("write the CA");
    let (opened, window) = open_dialog(
        cx,
        naming_root_ca("db.example.com", &root),
        StoreState::Unlocked,
        copied(),
    );

    opened.dialog.read_with(window, |dialog, cx| {
        let Load::Ready(loaded) = &dialog.load else {
            panic!("not loaded");
        };
        assert_eq!(loaded.preview.files.len(), 1, "the file has its row");
        assert!(dialog.can_copy(cx));
    });
    opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
    wait_until(window, |_| sent_copy(&opened.machine).is_some());

    let sent = sent_copy(&opened.machine).expect("a copy was sent");
    assert_eq!(
        sent["secrets"],
        serde_json::json!(["password", "tls_root_ca"])
    );
    assert!(
        !sent["profile"].to_string().contains("root-ca"),
        "the path of this computer is not sent: {}",
        sent["profile"]
    );
}

#[gpui::test]
fn a_file_that_cannot_be_read_blocks_the_copy_and_sends_nothing(cx: &mut TestAppContext) {
    let directory = tempfile::tempdir().expect("scratch");
    let absent = directory.path().join("absent");
    let (opened, window) = open_dialog(
        cx,
        naming_root_ca("db.example.com", &absent),
        StoreState::Unlocked,
        copied(),
    );

    opened.dialog.read_with(window, |dialog, cx| {
        let Load::Ready(loaded) = &dialog.load else {
            panic!("not loaded");
        };
        assert!(
            loaded
                .preview
                .refusals
                .iter()
                .any(|refusal| refusal.kind == dbflux_machine_link::ReferenceKind::UnreadableFile)
        );
        assert!(!dialog.can_copy(cx));
    });
    opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
    window.run_until_parked();
    assert!(sent_copy(&opened.machine).is_none());
}

#[cfg(feature = "telemetry")]
fn enable_basic_telemetry(
    state: &Entity<dbflux_ui_base::AppStateEntity>,
    cx: &mut impl AppContext,
) {
    state.update(cx, |app, _| {
        let now = dbflux_core::chrono::Utc::now();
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
            .prepare(dbflux_core::chrono::Utc::now(), "en")
            .expect("prepare");
        serde_json::to_value(scheduler.state()).expect("state")["counters"].clone()
    })
}

#[cfg(feature = "telemetry")]
#[gpui::test]
fn a_confirmed_copy_counts_copy_to_machine_once(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(
        cx,
        postgres("db.example.com"),
        StoreState::Unlocked,
        copied(),
    );
    let state = opened
        .dialog
        .read_with(window, |dialog, _| dialog.app_state.clone());
    enable_basic_telemetry(&state, window);

    opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
    wait_until(window, |window| {
        !opened
            .dialog
            .read_with(window, |dialog, _| dialog.is_visible())
    });

    assert_eq!(usage_counters(&state, window)["copy_to_machine"], 1);
}

#[cfg(feature = "telemetry")]
#[gpui::test]
fn a_refused_copy_counts_nothing(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(
        cx,
        postgres("db.example.com"),
        StoreState::Unlocked,
        refusal(error_code::AUDIT_UNAVAILABLE),
    );
    let state = opened
        .dialog
        .read_with(window, |dialog, _| dialog.app_state.clone());
    enable_basic_telemetry(&state, window);

    opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
    wait_until(window, |window| {
        sent_copy(&opened.machine).is_some()
            && !opened.dialog.read_with(window, |dialog, _| dialog.sending)
    });

    assert!(
        usage_counters(&state, window)
            .get("copy_to_machine")
            .is_none()
    );
}

/// A file named inside a sentence keeps the case the sentence needs: the
/// refusal reads "cannot use the file for the proxy CA certificate", not
/// "for the Proxy CA certificate", and every language names every kind.
#[::core::prelude::v1::test]
fn files_are_named_in_the_case_a_sentence_needs() {
    use super::refusal_text::file_in_sentence_key;
    use dbflux_core::CarriedFileKind;

    assert_eq!(
        dbflux_i18n::translate_in("en", file_in_sentence_key(CarriedFileKind::ProxyCa)),
        "proxy CA certificate"
    );
    assert_eq!(
        dbflux_i18n::translate_in("es", file_in_sentence_key(CarriedFileKind::SshPrivateKey)),
        "clave privada SSH"
    );

    for kind in CarriedFileKind::ALL {
        for locale in ["en", "es", "ko", "zh_Hans"] {
            let name = dbflux_i18n::translate_in(locale, file_in_sentence_key(kind));
            assert!(
                !name.is_empty() && !name.starts_with("machines."),
                "{locale} has no sentence name for {kind:?}: {name}"
            );
        }
    }
}

// ---------------------------------------------------------------------------
// A copy with no reply
// ---------------------------------------------------------------------------

fn show_toasts(cx: &mut TestAppContext) {
    cx.update(|cx| {
        let host = cx.new(|_| dbflux_ui_base::toast::ToastHost::new());
        cx.set_global(dbflux_ui_base::toast::ToastGlobal { host });
    });
}

fn toast_title(window: &mut VisualTestContext) -> Option<String> {
    window.update(|_, cx| {
        cx.global::<dbflux_ui_base::toast::ToastGlobal>()
            .host
            .read(cx)
            .last_toast_title()
    })
}

#[gpui::test]
fn a_sent_copy_with_no_reply_says_the_machine_may_have_it(cx: &mut TestAppContext) {
    show_toasts(cx);
    let answered = answers(StoreState::Unlocked, copied());
    let machine = ScriptedMachine::new(move |op| match op {
        // Ends the connection with the request received and unanswered.
        OperatorOp::CopyProfile { .. } => panic!("the link drops before the reply"),
        other => answered(other),
    });
    let (opened, window) = open_dialog_on(cx, postgres("db.example.com"), None, machine);
    let machine_name = opened.dialog.read_with(window, |dialog, cx| {
        dialog.selected_destination(cx).expect("a destination").name
    });

    opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
    wait_until(window, |window| toast_title(window).is_some());

    assert_eq!(
        toast_title(window),
        Some(dbflux_i18n::t!(
            "machines.copy.result.no_reply",
            machine = machine_name
        ))
    );
    wait_until(window, |_| {
        opened
            .machine
            .requests()
            .iter()
            .skip_while(|op| !matches!(op, OperatorOp::CopyProfile { .. }))
            .any(|op| matches!(op, OperatorOp::ListProfiles))
    });
    opened.dialog.read_with(window, |dialog, _| {
        assert!(dialog.is_visible());
        assert!(!dialog.sending);
    });
}

#[gpui::test]
fn a_copy_the_machine_refused_is_not_reported_as_unsent(cx: &mut TestAppContext) {
    show_toasts(cx);
    let (opened, window) = open_dialog(
        cx,
        postgres("db.example.com"),
        StoreState::Unlocked,
        copied(),
    );

    opened.dialog.update(window, |dialog, cx| {
        let destination = dialog.selected_destination(cx).expect("a destination");
        let travelled = Travelled {
            password: true,
            tunnel: false,
            proxy: false,
            files: false,
            auth_profile: None,
        };
        let outcome = dbflux_machine_link::CopyOutcome::Refused {
            code: "internal".to_string(),
            message: "the profile could not be saved".to_string(),
            file_kind: None,
        };
        dialog.finish_copy(&destination, "shop-pg", "shop-pg", travelled, outcome, cx);
    });

    assert_eq!(
        toast_title(window),
        Some(dbflux_i18n::t!("machines.copy.result.audit_title"))
    );
}

#[gpui::test]
fn a_copy_that_never_left_says_it_was_not_sent(cx: &mut TestAppContext) {
    show_toasts(cx);
    let (opened, window) = open_dialog(
        cx,
        postgres("db.example.com"),
        StoreState::Unlocked,
        copied(),
    );

    opened.dialog.update(window, |dialog, cx| {
        let destination = dialog.selected_destination(cx).expect("a destination");
        let travelled = Travelled {
            password: true,
            tunnel: false,
            proxy: false,
            files: false,
            auth_profile: None,
        };
        let outcome = dbflux_machine_link::interpret_copy_failure(
            &dbflux_machine_link::LinkError::NotConnected,
        );
        dialog.finish_copy(&destination, "shop-pg", "shop-pg", travelled, outcome, cx);
    });

    assert_eq!(
        toast_title(window),
        Some(dbflux_i18n::t!("machines.copy.result.not_sent"))
    );
}
