use dbflux_core::{CarriedFileKind, SshAuthMethod, SshTunnelConfig, SshTunnelProfile};
use gpui::Focusable as _;

use super::*;

const CERTIFICATE: &str = "-----BEGIN CERTIFICATE-----\nMIIBplanted\n-----END CERTIFICATE-----\n";
const ROOT_CA: CarriedFileKind = CarriedFileKind::TlsRootCa;
const ROOT_CA_ROW: &str = "copy-machine-file-tls_root_ca";
const MACHINE_PATH: &str = "/etc/dbflux/demo/root-authority";

pub(super) fn choose_machine_file(
    window: &mut VisualTestContext,
    opened: &Opened,
    kind: CarriedFileKind,
) {
    use_machine_file(window, opened, kind);
}

pub(super) fn type_machine_path(
    window: &mut VisualTestContext,
    opened: &Opened,
    kind: CarriedFileKind,
    path: &str,
) {
    type_path(window, opened, kind, path);
}

/// Operates the row's choice from its tab stop.
fn use_machine_file(window: &mut VisualTestContext, opened: &Opened, kind: CarriedFileKind) {
    press_on_choice(window, opened, kind, "right");
}

fn press_on_choice(
    window: &mut VisualTestContext,
    opened: &Opened,
    kind: CarriedFileKind,
    key: &str,
) {
    let focus = opened.dialog.read_with(window, |dialog, _| {
        dialog
            .files
            .control(kind)
            .expect("the kind has controls")
            .choice_focus
            .clone()
    });
    window.update(|window, cx| focus.focus(window, cx));
    window.run_until_parked();
    window.simulate_keystrokes(key);
    window.run_until_parked();
}

fn type_path(window: &mut VisualTestContext, opened: &Opened, kind: CarriedFileKind, path: &str) {
    let input = opened.dialog.read_with(window, |dialog, _| {
        dialog
            .files
            .control(kind)
            .expect("the kind has controls")
            .path
            .clone()
    });
    input.update_in(window, |input, window, cx| {
        input.set_value("", window, cx);
        input.focus(window, cx);
    });
    window.run_until_parked();
    window.simulate_input(path);
    window.run_until_parked();
}

fn typed_path(window: &mut VisualTestContext, opened: &Opened, kind: CarriedFileKind) -> String {
    opened.dialog.read_with(window, |dialog, cx| {
        let control = dialog.files.control(kind).expect("the kind has controls");
        control.path.read(cx).value().to_string()
    })
}

fn can_copy(window: &mut VisualTestContext, opened: &Opened) -> bool {
    opened
        .dialog
        .read_with(window, |dialog, cx| dialog.can_copy(cx))
}

fn copy_and_wait(window: &mut VisualTestContext, opened: &Opened) -> serde_json::Value {
    opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
    wait_until(window, |_| sent_copy(&opened.machine).is_some());
    sent_copy(&opened.machine).expect("a copy was sent")
}

fn readable_root_ca() -> (tempfile::TempDir, ConnectionProfile) {
    let directory = tempfile::tempdir().expect("scratch");
    let root = directory.path().join("root-ca");
    std::fs::write(&root, CERTIFICATE).expect("write the CA");
    let profile = naming_root_ca("db.example.com", &root);
    (directory, profile)
}

fn file_refusal(file_kind: Option<CarriedFileKind>, code: &str) -> OperatorReply {
    OperatorReply::Error {
        code: code.to_string(),
        message: "the machine says no".to_string(),
        confirmation: None,
        file_kind,
    }
}

fn frame_ids(window: &mut VisualTestContext, capture: &FrameCapture) -> Vec<String> {
    window.run_until_parked();
    node_ids(&capture.frame(window))
}

fn has(ids: &[String], id: String) -> bool {
    ids.contains(&id)
}

#[gpui::test]
fn a_file_on_the_machine_sends_its_path_and_leaves_the_saved_connection(cx: &mut TestAppContext) {
    let (_scratch, profile) = readable_root_ca();
    let saved = profile.config.carried_file_path(ROOT_CA);
    let (opened, window) = open_dialog(cx, profile, StoreState::Unlocked, copied());

    use_machine_file(window, &opened, ROOT_CA);
    type_path(window, &opened, ROOT_CA, MACHINE_PATH);
    let sent = copy_and_wait(window, &opened);
    let still_saved = opened.dialog.read_with(window, |dialog, cx| {
        dialog
            .app_state
            .read(cx)
            .profiles()
            .iter()
            .find(|profile| profile.id == opened.profile_id)
            .and_then(|profile| profile.config.carried_file_path(ROOT_CA))
    });

    assert_eq!(sent["secrets"], serde_json::json!(["password"]));
    assert!(sent["profile"].to_string().contains(MACHINE_PATH), "{sent}");
    assert_eq!(still_saved, saved);
}

#[gpui::test]
fn switching_back_copies_the_file_again(cx: &mut TestAppContext) {
    let (_scratch, profile) = readable_root_ca();
    let (opened, window) = open_dialog(cx, profile, StoreState::Unlocked, copied());

    use_machine_file(window, &opened, ROOT_CA);
    type_path(window, &opened, ROOT_CA, MACHINE_PATH);
    press_on_choice(window, &opened, ROOT_CA, "left");
    let sent = copy_and_wait(window, &opened);

    assert_eq!(
        sent["secrets"],
        serde_json::json!(["password", "tls_root_ca"])
    );
    assert!(!sent["profile"].to_string().contains(MACHINE_PATH));
}

#[gpui::test]
fn a_file_that_cannot_be_read_is_unblocked_by_the_machines_own(cx: &mut TestAppContext) {
    let directory = tempfile::tempdir().expect("scratch");
    let absent = directory.path().join("absent");
    let (opened, window) = open_dialog(
        cx,
        naming_root_ca("db.example.com", &absent),
        StoreState::Unlocked,
        copied(),
    );
    let capture = FrameCapture::observe(window);
    let ids = frame_ids(window, &capture);
    assert!(has(&ids, format!("{ROOT_CA_ROW}-problem")), "{ids:?}");
    assert!(!can_copy(window, &opened));

    use_machine_file(window, &opened, ROOT_CA);
    type_path(window, &opened, ROOT_CA, MACHINE_PATH);
    let ids = frame_ids(window, &capture);

    assert!(!has(&ids, format!("{ROOT_CA_ROW}-problem")), "{ids:?}");
    assert!(!has(&ids, "copy-machine-blocked".to_string()), "{ids:?}");
    assert!(can_copy(window, &opened));
    let sent = copy_and_wait(window, &opened);
    assert!(sent["profile"].to_string().contains(MACHINE_PATH), "{sent}");
}

#[gpui::test]
fn an_empty_or_relative_machine_path_blocks_with_its_message(cx: &mut TestAppContext) {
    let (_scratch, profile) = readable_root_ca();
    let (opened, window) = open_dialog(cx, profile, StoreState::Unlocked, copied());
    let capture = FrameCapture::observe(window);

    use_machine_file(window, &opened, ROOT_CA);
    for path in ["", "~/root-authority", "certs/root-authority"] {
        type_path(window, &opened, ROOT_CA, path);
        let ids = frame_ids(window, &capture);

        assert!(
            has(&ids, format!("{ROOT_CA_ROW}-problem")),
            "{path:?}: {ids:?}"
        );
        assert!(!has(&ids, "copy-machine-ready".to_string()), "{path:?}");
        assert!(!can_copy(window, &opened), "{path:?}");
        opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
        window.run_until_parked();
        assert!(sent_copy(&opened.machine).is_none(), "{path:?}");
    }

    type_path(window, &opened, ROOT_CA, MACHINE_PATH);
    let ids = frame_ids(window, &capture);
    assert!(!has(&ids, format!("{ROOT_CA_ROW}-problem")), "{ids:?}");
    assert!(has(&ids, "copy-machine-ready".to_string()), "{ids:?}");
    assert!(can_copy(window, &opened));
}

#[gpui::test]
fn a_saved_tunnels_key_can_be_the_machines_own(cx: &mut TestAppContext) {
    let tunnel = SshTunnelProfile {
        id: Uuid::new_v4(),
        name: "bastion-eu".to_string(),
        config: SshTunnelConfig {
            host: "198.51.100.7".to_string(),
            port: 22,
            user: "tunnel".to_string(),
            auth_method: SshAuthMethod::PrivateKey {
                key_path: Some("/nonexistent/demo/identity".into()),
            },
            ssh_config_host: None,
        },
        save_secret: false,
    };
    let mut profile = postgres("db.example.com");
    if let DbConfig::Postgres {
        ssh_tunnel_profile_id,
        ..
    } = &mut profile.config
    {
        *ssh_tunnel_profile_id = Some(tunnel.id);
    }
    let tunnel_id = tunnel.id;
    let (opened, window) = open_dialog(cx, profile, StoreState::Unlocked, copied());
    opened.dialog.update_in(window, |dialog, window, cx| {
        dialog.app_state.update(cx, |state, _| {
            state.add_ssh_tunnel(tunnel);
        });
        dialog.open(opened.profile_id, window, cx);
    });
    wait_until(window, |window| {
        opened
            .dialog
            .read_with(window, |dialog, _| matches!(dialog.load, Load::Ready(_)))
    });

    let kind = CarriedFileKind::SshPrivateKey;
    use_machine_file(window, &opened, kind);
    type_path(window, &opened, kind, "/etc/dbflux/demo/identity");
    opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
    wait_until(window, |_| sent_copy(&opened.machine).is_some());

    let sent_tunnel = opened
        .machine
        .requests()
        .into_iter()
        .find_map(|op| match op {
            OperatorOp::CopyProfile {
                ssh_tunnel_profile, ..
            } => ssh_tunnel_profile,
            _ => None,
        })
        .expect("the tunnel travels")
        .to_string();
    assert!(
        sent_tunnel.contains("/etc/dbflux/demo/identity"),
        "{sent_tunnel}"
    );
    assert!(!sent_tunnel.contains("/nonexistent"), "{sent_tunnel}");
    let saved = opened.dialog.read_with(window, |dialog, cx| {
        dialog
            .app_state
            .read(cx)
            .ssh_tunnel_profile(tunnel_id)
            .and_then(|tunnel| tunnel.config.private_key_path().map(|path| path.to_owned()))
    });
    assert_eq!(saved, Some("/nonexistent/demo/identity".into()));
}

fn refused_copy(
    cx: &mut TestAppContext,
    reply: OperatorReply,
) -> (
    tempfile::TempDir,
    Opened,
    &mut VisualTestContext,
    std::sync::Arc<FrameCapture>,
) {
    let (scratch, profile) = readable_root_ca();
    let (opened, window) = open_dialog(cx, profile, StoreState::Unlocked, reply);
    let capture = FrameCapture::observe(window);
    use_machine_file(window, &opened, ROOT_CA);
    type_path(window, &opened, ROOT_CA, MACHINE_PATH);
    copy_and_wait(window, &opened);
    wait_until(window, |window| {
        opened.dialog.read_with(window, |dialog, _| !dialog.sending)
    });
    window.run_until_parked();
    (scratch, opened, window, capture)
}

#[gpui::test]
fn a_refused_file_stays_in_the_dialog_and_marks_its_row(cx: &mut TestAppContext) {
    let (_scratch, opened, window, capture) =
        refused_copy(cx, file_refusal(Some(ROOT_CA), error_code::INVALID_PROFILE));

    let ids = frame_ids(window, &capture);
    assert!(
        has(&ids, "copy-machine-file-refused".to_string()),
        "{ids:?}"
    );
    assert!(has(&ids, format!("{ROOT_CA_ROW}-refused")), "{ids:?}");
    assert!(!has(&ids, "copy-machine-ready".to_string()), "{ids:?}");
    assert_eq!(typed_path(window, &opened, ROOT_CA), MACHINE_PATH);
    assert!(can_copy(window, &opened), "the file can be fixed there");

    type_path(window, &opened, ROOT_CA, "/etc/dbflux/demo/other");
    let ids = frame_ids(window, &capture);
    assert!(
        !has(&ids, "copy-machine-file-refused".to_string()),
        "{ids:?}"
    );
}

#[gpui::test]
fn switching_the_choice_clears_a_refused_file(cx: &mut TestAppContext) {
    let (_scratch, opened, window, capture) =
        refused_copy(cx, file_refusal(Some(ROOT_CA), error_code::INVALID_PROFILE));

    press_on_choice(window, &opened, ROOT_CA, "left");

    let ids = frame_ids(window, &capture);
    assert!(
        !has(&ids, "copy-machine-file-refused".to_string()),
        "{ids:?}"
    );
}

#[gpui::test]
fn a_refusal_that_names_no_file_shows_the_box_and_marks_no_row(cx: &mut TestAppContext) {
    let (_scratch, opened, window, capture) =
        refused_copy(cx, file_refusal(None, error_code::INVALID_PROFILE));

    let ids = frame_ids(window, &capture);
    assert!(
        has(&ids, "copy-machine-file-refused".to_string()),
        "{ids:?}"
    );
    assert!(!has(&ids, format!("{ROOT_CA_ROW}-refused")), "{ids:?}");
    drop(opened);
}

#[gpui::test]
fn another_failure_is_reported_as_before(cx: &mut TestAppContext) {
    let (_scratch, opened, window, capture) =
        refused_copy(cx, file_refusal(None, error_code::INTERNAL));

    let ids = frame_ids(window, &capture);
    assert!(
        !has(&ids, "copy-machine-file-refused".to_string()),
        "{ids:?}"
    );
    drop(opened);
}

#[gpui::test]
fn a_connection_without_files_has_no_file_controls(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(
        cx,
        postgres("db.example.com"),
        StoreState::Unlocked,
        copied(),
    );
    let capture = FrameCapture::observe(window);

    let ids = frame_ids(window, &capture);

    assert!(
        !ids.iter().any(|id| id.contains("copy-machine-file")),
        "{ids:?}"
    );
    drop(opened);
}

#[gpui::test]
fn the_file_choice_and_path_have_a_keyboard_path(cx: &mut TestAppContext) {
    let (_scratch, profile) = readable_root_ca();
    let (opened, window) = open_dialog(cx, profile, StoreState::Unlocked, copied());
    let capture = FrameCapture::observe(window);
    // The segments are stepped with the arrows from their row's tab stop, which
    // the tests above drive.
    let coverage = || {
        Coverage::new(COPY_DIALOG)
            .with_surface(MODAL_CHROME)
            .delegate("copy-machine-file-choice-*", "the arrow key tests")
    };

    window.run_until_parked();
    coverage().assert_covered(&capture.frame(window));
    use_machine_file(window, &opened, ROOT_CA);
    coverage().assert_covered(&capture.frame(window));

    window.simulate_keystrokes("tab");
    window.run_until_parked();
    let path_focused = opened.dialog.update_in(window, |dialog, window, cx| {
        let control = dialog.files.control(ROOT_CA).expect("controls");
        control.path.focus_handle(cx).is_focused(window)
    });
    assert!(path_focused, "Tab goes from the choice to the path");
}

#[gpui::test]
fn the_other_files_still_travel_when_an_unreadable_one_is_the_machines(cx: &mut TestAppContext) {
    let (scratch, mut profile) = readable_root_ca();
    let kind = CarriedFileKind::TlsClientCert;
    let absent = scratch.path().join("absent").display().to_string();
    profile.config.set_carried_file_path(kind, Some(absent));
    let (opened, window) = open_dialog(cx, profile, StoreState::Unlocked, copied());

    use_machine_file(window, &opened, kind);
    type_path(window, &opened, kind, "/etc/dbflux/demo/client-certificate");
    let sent = copy_and_wait(window, &opened);

    assert_eq!(
        sent["secrets"],
        serde_json::json!(["password", "tls_root_ca"])
    );
}
