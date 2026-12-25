use dbflux_components::accessibility::accessible_name;
use dbflux_core::ValueRef;
use dbflux_ui_base::keyboard_coverage::FrameCapture;
use gpui::{Context, Entity, TestAppContext, VisualTestContext, Window};

use super::super::ConnectionManagerWindow;
use super::super::keyboard_coverage_tests::open_manager;

const NOTICE_ID: &str = "cm-ssl-mode-notice";

fn open_postgres_form(
    cx: &mut TestAppContext,
) -> (Entity<ConnectionManagerWindow>, &mut VisualTestContext) {
    let (manager, window) = open_manager(cx);
    window.update(|window, cx| {
        manager.update(cx, |manager, cx| {
            manager.select_driver("postgres", window, cx)
        });
    });
    window.run_until_parked();

    (manager, window)
}

/// Changes the form and returns the notice it then shows, if any.
fn notice_after(
    manager: &Entity<ConnectionManagerWindow>,
    window: &mut VisualTestContext,
    capture: &FrameCapture,
    change: impl FnOnce(
        &mut ConnectionManagerWindow,
        &mut Window,
        &mut Context<ConnectionManagerWindow>,
    ),
) -> Option<String> {
    window.update(|window, cx| {
        manager.update(cx, |manager, cx| {
            change(manager, window, cx);
            cx.notify();
        });
    });
    window.run_until_parked();

    let frame = capture.frame(window);
    accessible_name(&frame, NOTICE_ID)
}

fn set_host(
    manager: &mut ConnectionManagerWindow,
    host: &str,
    window: &mut Window,
    cx: &mut Context<ConnectionManagerWindow>,
) {
    let input = manager.form.driver_inputs["host"].clone();
    input.update(cx, |input, cx| input.set_value(host, window, cx));
}

#[gpui::test]
fn the_notice_follows_the_host_and_the_ssl_mode(cx: &mut TestAppContext) {
    let (manager, window) = open_postgres_form(cx);
    let capture = FrameCapture::observe(window);

    let local = notice_after(&manager, window, &capture, |_, _, _| {});
    assert_eq!(local, None, "a new connection points at this machine");

    let new_connection = notice_after(&manager, window, &capture, |manager, window, cx| {
        set_host(manager, "db.example.com", window, cx);
    });
    assert_eq!(
        new_connection,
        Some(dbflux_i18n::t!(
            "connection_manager.tls_notice.not_verified",
            mode = "verify-full"
        ))
    );

    let plaintext = notice_after(&manager, window, &capture, |manager, _, _| {
        manager.form.selected_ssl_mode = "disable".into();
    });
    assert_eq!(
        plaintext,
        Some(dbflux_i18n::t!(
            "connection_manager.tls_notice.unencrypted",
            mode = "verify-full"
        ))
    );

    let chain_only = notice_after(&manager, window, &capture, |manager, _, _| {
        manager.form.selected_ssl_mode = "verify-ca".into();
    });
    assert_eq!(
        chain_only,
        Some(dbflux_i18n::t!(
            "connection_manager.tls_notice.host_name_not_verified",
            mode = "verify-full"
        ))
    );

    let verified = notice_after(&manager, window, &capture, |manager, _, _| {
        manager.form.selected_ssl_mode = "verify-full".into();
    });
    assert_eq!(verified, None);
}

#[gpui::test]
fn no_notice_when_the_form_cannot_tell_how_the_server_is_reached(cx: &mut TestAppContext) {
    let (manager, window) = open_postgres_form(cx);
    let capture = FrameCapture::observe(window);

    let remote = notice_after(&manager, window, &capture, |manager, window, cx| {
        manager.form.selected_ssl_mode = "prefer".into();
        set_host(manager, "db.example.com", window, cx);
    });
    assert!(remote.is_some(), "the starting point shows the notice");

    let tunneled = notice_after(&manager, window, &capture, |manager, _, _| {
        manager.access.ssh_enabled = true;
    });
    assert_eq!(tunneled, None, "SSH tunnel");

    let proxied = notice_after(&manager, window, &capture, |manager, _, _| {
        manager.access.ssh_enabled = false;
        manager.access.selected_proxy_id = Some(uuid::Uuid::new_v4());
    });
    assert_eq!(proxied, None, "proxy");

    let resolved_host = notice_after(&manager, window, &capture, |manager, window, cx| {
        manager.access.selected_proxy_id = None;
        let selector = manager.form.host_value_source_selector.clone();
        selector.update(cx, |selector, cx| {
            selector.set_value_ref(Some(&ValueRef::env("DB_HOST")), window, cx);
        });
    });
    assert_eq!(resolved_host, None, "host read from the environment");

    let uri = notice_after(&manager, window, &capture, |manager, window, cx| {
        let selector = manager.form.host_value_source_selector.clone();
        selector.update(cx, |selector, cx| {
            selector.set_value_ref(None, window, cx);
        });
        manager.set_uri_mode(true, window, cx);
    });
    assert_eq!(uri, None, "connection URI");
}
