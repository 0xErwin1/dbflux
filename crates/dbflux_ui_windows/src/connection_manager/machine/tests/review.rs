//! Nothing acts from this computer on a machine's window, what the machine has
//! stays pickable, and no answer is lost.

use dbflux_core::{ConnectionEnvironment, SshTunnelProfile};

use super::picks::{sso_profile, tunnel_profile};
use super::*;
use crate::connection_manager::{AccessTabMode, DismissEvent, KEYRING_SECRETS_READ_ERROR};

const UNKNOWN_HOST: &str = "Connection failed: SSH host key for 127.0.0.1:1 is unknown";

fn local_hop() -> ConnectionProfile {
    let mut profile = tunneled();
    if let DbConfig::Postgres {
        ssh_tunnel: Some(tunnel),
        ..
    } = &mut profile.config
    {
        tunnel.host = "127.0.0.1".to_string();
        tunnel.port = 1;
    }
    profile
}

fn proxied() -> (ConnectionProfile, ProxyProfile) {
    let proxy: ProxyProfile = serde_json::from_value(serde_json::json!({
        "id": uuid::Uuid::new_v4(),
        "name": "eu-egress",
        "kind": "Http",
        "host": "proxy.eu",
        "port": 3128,
        "auth": "None",
        "enabled": true,
        "save_secret": false,
    }))
    .expect("a proxy");
    let mut profile = postgres();
    profile.proxy_profile_id = Some(proxy.id);
    profile.access_kind = Some(AccessKind::Proxy {
        proxy_profile_id: proxy.id,
    });
    (profile, proxy)
}

fn open_with(
    cx: &mut TestAppContext,
    profile: &ConnectionProfile,
    stored_names: &[&str],
) -> (Rig, Answers, WindowHandle<ConnectionManagerWindow>) {
    let answers = answers(profile, stored_names);
    let rig = rig(cx, scripted(answers.clone(), ALL_CAPABILITIES.to_vec()));
    let window = open_edit(cx, &rig);
    (rig, answers, window)
}

fn toasts(cx: &mut TestAppContext) -> usize {
    cx.update(|cx| cx.global::<ToastGlobal>().host.read(cx).toast_count())
}

#[gpui::test]
fn a_host_key_refusal_of_the_machine_starts_nothing_here(cx: &mut TestAppContext) {
    let (_rig, answers, window) = open_with(cx, &local_hop(), &["ssh_secret"]);
    *answers.tests.lock().expect("tests") = vec![error(error_code::CONNECT_FAILED, UNKNOWN_HOST)];

    start_test(cx, window);
    wait_until(cx, |cx| {
        read(cx, window, |manager| {
            manager.test_status != TestStatus::Testing
        })
    });

    let (status, message, ssh, tab) = read(cx, window, |manager| {
        (
            manager.test_status,
            manager.test_error.clone(),
            manager.ssh_test_status,
            manager.active_tab,
        )
    });
    assert_eq!(status, TestStatus::Failed);
    assert_eq!(message.as_deref(), Some(UNKNOWN_HOST));
    assert!(ssh == TestStatus::None, "no SSH test runs on this computer");
    assert!(tab == ActiveTab::Main);
}

#[gpui::test]
fn this_computers_sign_in_state_is_not_checked_for_a_machine(cx: &mut TestAppContext) {
    let mut profile = postgres();
    let answers = answers(&profile, &[]);
    let rig = rig(cx, scripted(answers.clone(), ALL_CAPABILITIES.to_vec()));
    profile.auth_profile_id = Some(sso_profile(cx, &rig));
    *answers.settings.lock().expect("settings") = settings_of(&profile, &[], None, None);

    let window = open_edit(cx, &rig);
    cx.run_until_parked();

    assert!(read(cx, window, |manager| manager
        .auth_profile
        .auth_profile_session_states
        .is_empty()));
}

#[gpui::test]
fn a_proxy_only_the_machine_has_can_be_picked_again(cx: &mut TestAppContext) {
    let (profile, proxy) = proxied();
    let answers = answers(&profile, &[]);
    *answers.settings.lock().expect("settings") = settings_of(&profile, &[], Some(&proxy), None);
    let rig = rig(cx, scripted(answers, ALL_CAPABILITIES.to_vec()));
    let window = open_edit(cx, &rig);

    let listed = window
        .update(cx, |manager, window, cx| {
            manager.access.access_tab_mode = AccessTabMode::Direct;
            manager.access.selected_proxy_id = None;
            manager.access.access_kind = None;
            manager.access.access_tab_mode = AccessTabMode::Proxy;
            manager.form_focus = FormFocus::ProxySelector;
            manager.activate_focused_field(window, cx);
            let listed = manager.access.proxy_uuids.clone();
            manager.pending.proxy_selection = Some(proxy.id);
            cx.notify();
            listed
        })
        .expect("pick");
    cx.run_until_parked();

    assert_eq!(listed, [proxy.id]);
    assert_eq!(
        read(cx, window, |manager| manager.access.selected_proxy_id),
        Some(proxy.id)
    );
}

#[gpui::test]
fn the_machines_auth_profile_stays_listed_after_picking_none(cx: &mut TestAppContext) {
    let auth = uuid::Uuid::new_v4();
    let mut profile = postgres();
    profile.auth_profile_id = Some(auth);
    let (_rig, _answers, window) = open_with(cx, &profile, &[]);

    let listed = window
        .update(cx, |manager, _, cx| {
            manager.auth_profile.selected_auth_profile_id = None;
            manager.populate_auth_profile_dropdown(cx);
            manager.auth_profile.auth_profile_uuids.clone()
        })
        .expect("list");

    assert!(listed.contains(&auth));
}

#[gpui::test]
fn a_blank_uri_is_never_built_over_the_stored_one(cx: &mut TestAppContext) {
    let mut profile = postgres();
    if let DbConfig::Postgres { use_uri, uri, .. } = &mut profile.config {
        *use_uri = true;
        *uri = Some(String::new());
    }
    let (rig, _answers, window) = open_with(cx, &profile, &["uri"]);

    window
        .update(cx, |manager, window, cx| {
            manager.set_uri_mode(false, window, cx);
            manager.set_uri_mode(true, window, cx);
        })
        .expect("there and back");
    assert_eq!(input(cx, window, "uri").0, "");
    save(cx, window);
    wait_closed(cx, window);

    let update = updates(&rig.machine).remove(0);
    assert_eq!(update.profile["config"]["Postgres"]["uri"], "");
    assert!(update.cleared.is_empty());
}

#[gpui::test]
fn a_custom_environment_unknown_here_is_kept(cx: &mut TestAppContext) {
    let environment = uuid::Uuid::new_v4();
    let mut profile = postgres();
    profile.custom_environment_id = Some(environment);
    let (rig, _answers, window) = open_with(cx, &profile, &[]);

    start_test(cx, window);
    wait_until(cx, |cx| {
        read(cx, window, |manager| {
            manager.test_status != TestStatus::Testing
        })
    });
    assert!(read(cx, window, |manager| manager
        .validation_errors
        .is_empty()));
    save(cx, window);
    wait_closed(cx, window);

    let update = updates(&rig.machine).remove(0);
    assert_eq!(
        update.profile["custom_environment_id"],
        environment.to_string()
    );
}

#[gpui::test]
fn an_environment_picked_over_an_unknown_one_replaces_it(cx: &mut TestAppContext) {
    let mut profile = postgres();
    profile.custom_environment_id = Some(uuid::Uuid::new_v4());
    let (rig, _answers, window) = open_with(cx, &profile, &[]);
    window
        .update(cx, |manager, _, _| {
            manager.form.custom_environment_id = None;
            manager.form.environment = Some(ConnectionEnvironment::Staging);
        })
        .expect("pick");

    save(cx, window);
    wait_closed(cx, window);

    let update = updates(&rig.machine).remove(0);
    assert!(update.profile["custom_environment_id"].is_null());
}

fn save_then_close(
    cx: &mut TestAppContext,
    rig: &Rig,
    window: WindowHandle<ConnectionManagerWindow>,
    reply: OperatorReply,
) {
    rig.machine
        .hold(|op| matches!(op, OperatorOp::UpdateProfile { .. }));
    save(cx, window);
    wait_until(cx, |_| updates(&rig.machine).len() == 1);
    window
        .update(cx, |_, window, cx| {
            cx.emit(DismissEvent);
            window.remove_window();
        })
        .expect("close");
    cx.run_until_parked();
    rig.machine.release(reply);
}

#[gpui::test]
fn a_refusal_after_the_window_closed_is_reported(cx: &mut TestAppContext) {
    let (rig, _answers, window) = open_with(cx, &postgres(), &[]);

    save_then_close(
        cx,
        &rig,
        window,
        error(error_code::SECRETS_LOCKED, "locked"),
    );

    wait_until(cx, |cx| toasts(cx) == 1);
    assert!(rig.changed.borrow().is_empty());
}

#[gpui::test]
fn a_save_that_lands_after_the_window_closed_still_refreshes(cx: &mut TestAppContext) {
    let (rig, _answers, window) = open_with(cx, &postgres(), &[]);

    save_then_close(cx, &rig, window, updated());

    wait_until(cx, |_| !rig.changed.borrow().is_empty());
    assert_eq!(toasts(cx), 0);
}

#[gpui::test]
fn the_keyboard_toggles_save_without_a_keyring_here(cx: &mut TestAppContext) {
    let (rig, _answers, window) = open_with(cx, &postgres(), &["password"]);
    rig.keyring
        .missing
        .store(true, std::sync::atomic::Ordering::SeqCst);

    let save_password = window
        .update(cx, |manager, window, cx| {
            manager.form_focus = FormFocus::PasswordSave;
            manager.activate_focused_field(window, cx);
            manager.form.form_save_password
        })
        .expect("press");

    assert!(!save_password);
}

fn pick_tunnel_after_typing(
    cx: &mut TestAppContext,
    rig: &Rig,
    tunnel: &SshTunnelProfile,
) -> WindowHandle<ConnectionManagerWindow> {
    rig.app_state
        .update(cx, |state, _| state.add_ssh_tunnel(tunnel.clone()));
    let window = open_edit(cx, rig);
    window
        .update(cx, |manager, window, cx| {
            manager.access.ssh_enabled = true;
            manager.access.access_tab_mode = AccessTabMode::Ssh;
            manager.access.ssh_auth_method = crate::ssh_shared::SshAuthSelection::Password;
            manager.access.input_ssh_password.update(cx, |input, cx| {
                input.set_value("for another bastion", window, cx)
            });
            manager.apply_ssh_tunnel(tunnel, None, window, cx);
        })
        .expect("pick");
    window
}

#[gpui::test]
fn a_picked_tunnel_never_takes_a_password_typed_for_another(cx: &mut TestAppContext) {
    let answers = answers(&postgres(), &[]);
    let rig = rig(cx, scripted(answers, ALL_CAPABILITIES.to_vec()));
    let tunnel = tunnel_profile();
    let window = pick_tunnel_after_typing(cx, &rig, &tunnel);

    save(cx, window);
    wait_closed(cx, window);

    assert!(sent(&updates(&rig.machine)[0]).is_empty());
}

#[gpui::test]
fn an_unreadable_tunnel_secret_stops_the_save_with_the_reason(cx: &mut TestAppContext) {
    let answers = answers(&postgres(), &[]);
    let rig = rig(cx, scripted(answers, ALL_CAPABILITIES.to_vec()));
    let tunnel = tunnel_profile();
    *rig.keyring.unreadable.lock().expect("unreadable") = Some(tunnel.secret_ref());
    let window = pick_tunnel_after_typing(cx, &rig, &tunnel);

    save(cx, window);
    wait_until(cx, |cx| {
        window
            .update(cx, |manager, _, _| !manager.profile_save_in_flight)
            .unwrap_or(true)
    });

    assert_eq!(
        read(cx, window, |manager| manager
            .validation_errors
            .first()
            .cloned()),
        Some(KEYRING_SECRETS_READ_ERROR.to_string())
    );
    assert!(updates(&rig.machine).is_empty());
}

#[gpui::test]
fn a_file_that_cannot_be_read_is_said_without_the_copy_dialogs_words(cx: &mut TestAppContext) {
    let (rig, _answers, window) = open_with(cx, &postgres(), &[]);
    window
        .update(cx, |manager, window, cx| {
            manager.form.selected_ssl_mode = "verify-full".to_string();
            manager.form.ssl_ca_cert_input.update(cx, |input, cx| {
                input.set_value("/nowhere/ca.pem", window, cx)
            });
        })
        .expect("name it");

    save(cx, window);
    wait_until(cx, |cx| {
        read(cx, window, |manager| !manager.profile_save_in_flight)
    });

    assert_eq!(
        read(cx, window, |manager| manager.validation_errors.clone()),
        ["/nowhere/ca.pem cannot be read on this computer."]
    );
    assert!(updates(&rig.machine).is_empty());
}

#[gpui::test]
fn another_sign_in_method_for_the_tunnel_is_sent_without_the_old_secret(cx: &mut TestAppContext) {
    let (rig, _answers, window) = open_with(cx, &tunneled(), &["ssh_secret"]);
    window
        .update(cx, |manager, _, _| {
            manager.access.ssh_auth_method = crate::ssh_shared::SshAuthSelection::PrivateKey;
        })
        .expect("switch");

    save(cx, window);
    wait_closed(cx, window);

    let update = updates(&rig.machine).remove(0);
    let method = &update.profile["config"]["Postgres"]["ssh_tunnel"]["auth_method"];
    assert!(method.get("PrivateKey").is_some(), "{method}");
    assert!(sent(&update).is_empty() && update.cleared.is_empty());
}

#[gpui::test]
fn what_the_window_leaves_out_survives_an_edit(cx: &mut TestAppContext) {
    let mut profile = postgres();
    profile.value_refs = HashMap::from([(
        "user".to_string(),
        dbflux_core::ValueRef::Env {
            key: "DB_USER".to_string(),
        },
    )]);
    profile.mcp_governance = Some(dbflux_core::ConnectionMcpGovernance {
        enabled: true,
        policy_bindings: Vec::new(),
    });
    let (rig, _answers, window) = open_with(cx, &profile, &[]);

    save(cx, window);
    wait_closed(cx, window);

    let update = updates(&rig.machine).remove(0);
    let loaded = serde_json::to_value(&profile).expect("profile");
    assert_eq!(update.profile["value_refs"], loaded["value_refs"]);
    assert_eq!(update.profile["mcp_governance"], loaded["mcp_governance"]);
    // Hooks are never read, so the machine keeps its own.
    assert!(update.profile["hooks"].is_null() && update.profile["hook_bindings"].is_null());
}
