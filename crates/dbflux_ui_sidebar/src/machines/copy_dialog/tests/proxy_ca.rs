use dbflux_core::{CarriedFileKind, ProxyKind, ProxyProfile};
use dbflux_ipc::daemon_socket::{ALL_CAPABILITIES, OperatorCapability};

use super::machine_files::{choose_machine_file, type_machine_path};
use super::*;

const CERTIFICATE: &str = "-----BEGIN CERTIFICATE-----\nMIIBproxy\n-----END CERTIFICATE-----\n";
const PROXY_CA: CarriedFileKind = CarriedFileKind::ProxyCa;
const ROW: &str = "copy-machine-file-proxy_ca";

fn proxied(
    directory: &tempfile::TempDir,
    kind: ProxyKind,
) -> (ConnectionProfile, ProxyProfile, String) {
    let path = directory.path().join("corp-ca.crt");
    std::fs::write(&path, CERTIFICATE).expect("write the CA");
    let path = path.to_str().expect("utf-8").to_string();

    let mut proxy = ProxyProfile::new("corp-https", kind);
    proxy.host = "proxy.corp.example".to_string();
    proxy.ca_certificate_path = Some(path.clone());
    let mut profile = postgres("db.example.com");
    profile.proxy_profile_id = Some(proxy.id);
    (profile, proxy, path)
}

fn ids(window: &mut VisualTestContext, capture: &FrameCapture) -> Vec<String> {
    window.run_until_parked();
    node_ids(&capture.frame(window))
}

/// The whole copy request, as it goes on the wire.
fn copy_and_wait(window: &mut VisualTestContext, opened: &Opened) -> String {
    opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
    wait_until(window, |_| sent_copy(&opened.machine).is_some());
    let sent = opened
        .machine
        .requests()
        .into_iter()
        .find(|op| matches!(op, OperatorOp::CopyProfile { .. }))
        .expect("a copy was sent");
    serde_json::to_string(&sent).expect("serialize")
}

#[gpui::test]
fn only_an_https_proxy_with_a_ca_gets_a_row(cx: &mut TestAppContext) {
    for (kind, listed) in [(ProxyKind::Https, true), (ProxyKind::Http, false)] {
        let directory = tempfile::tempdir().expect("scratch");
        let (profile, proxy, _path) = proxied(&directory, kind);
        let (_opened, window) =
            open_dialog_through(cx, profile, Some(proxy), StoreState::Unlocked, copied());
        let capture = FrameCapture::observe(window);

        let ids = ids(window, &capture);

        assert_eq!(
            ids.iter().any(|id| id.starts_with(ROW)),
            listed,
            "{kind:?}: {ids:?}"
        );
    }
}

#[gpui::test]
fn copying_sends_the_proxy_cas_content_and_not_its_path(cx: &mut TestAppContext) {
    let directory = tempfile::tempdir().expect("scratch");
    let (profile, proxy, path) = proxied(&directory, ProxyKind::Https);
    let (opened, window) =
        open_dialog_through(cx, profile, Some(proxy), StoreState::Unlocked, copied());

    let frame = copy_and_wait(window, &opened);

    assert!(frame.contains("\"proxy_ca\""), "{frame}");
    assert!(frame.contains("MIIBproxy"), "{frame}");
    assert!(!frame.contains(&path), "{frame}");
}

#[gpui::test]
fn the_machines_own_proxy_ca_sends_only_its_path(cx: &mut TestAppContext) {
    let directory = tempfile::tempdir().expect("scratch");
    let (profile, proxy, _path) = proxied(&directory, ProxyKind::Https);
    let (opened, window) =
        open_dialog_through(cx, profile, Some(proxy), StoreState::Unlocked, copied());

    choose_machine_file(window, &opened, PROXY_CA);
    type_machine_path(window, &opened, PROXY_CA, "/etc/dbflux/corp-ca.pem");
    let frame = copy_and_wait(window, &opened);

    assert!(frame.contains("/etc/dbflux/corp-ca.pem"), "{frame}");
    assert!(!frame.contains("MIIBproxy"), "{frame}");
}

#[gpui::test]
fn a_machine_that_does_not_take_a_proxy_ca_is_sent_nothing_and_the_dialog_says_why(
    cx: &mut TestAppContext,
) {
    let directory = tempfile::tempdir().expect("scratch");
    let (profile, proxy, _path) = proxied(&directory, ProxyKind::Https);
    let older: Vec<_> = ALL_CAPABILITIES
        .into_iter()
        .filter(|capability| *capability != OperatorCapability::ProxyCa)
        .collect();
    let machine =
        ScriptedMachine::with_capabilities(older, answers(StoreState::Unlocked, copied()));
    let (opened, window) = open_dialog_on(cx, profile, Some(proxy), machine);
    let capture = FrameCapture::observe(window);

    opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
    wait_until(window, |window| {
        opened.dialog.read_with(window, |dialog, _| !dialog.sending)
    });

    assert_unsupported_is_shown(window, &opened, &capture);

    focus_name(window, &opened);
    window.simulate_keystrokes("enter");
    let_the_cursor_blink(window);

    assert_unsupported_is_shown(window, &opened, &capture);

    window.simulate_input("-eu");
    let remaining = ids(window, &capture);

    assert!(
        !remaining.iter().any(|id| id == UNSUPPORTED),
        "{remaining:?}"
    );
    assert!(
        opened
            .dialog
            .read_with(window, |dialog, cx| dialog.can_copy(cx))
    );
}

const UNSUPPORTED: &str = "copy-machine-proxy-ca-unsupported";

fn assert_unsupported_is_shown(
    window: &mut VisualTestContext,
    opened: &Opened,
    capture: &FrameCapture,
) {
    let ids = ids(window, capture);
    assert!(ids.iter().any(|id| id == UNSUPPORTED), "{ids:?}");
    assert_eq!(sent_copy(&opened.machine), None);
    let (visible, can_copy) = opened.dialog.read_with(window, |dialog, cx| {
        (dialog.is_visible(), dialog.can_copy(cx))
    });
    assert!(visible);
    assert!(!can_copy);
}
