// Explicit imports rather than a parent glob: combining `use super::*` with
// `#[gpui::test]` sends the gpui_macros expansion into unbounded recursion.
use super::{HostKeyAction, SshHostKeyBanner};
use crate::connection_manager::keyboard_coverage_tests::open_manager;
use crate::connection_manager::{
    AccessTabMode, ActiveTab, ConnectionManagerWindow, FormFocus, TestStatus,
};
use crate::keyboard_coverage::CONNECTION_MANAGER;
use crate::ssh_host_key_banner::HostKeyRefusal;
use dbflux_core::SshTunnelConfig;
use dbflux_ssh::SshTestOutcome;
use dbflux_ui_base::keyboard_coverage::{Coverage, FrameCapture};
use gpui::{Entity, TestAppContext, VisualTestContext};

const UNKNOWN_FINGERPRINT: &str = "SHA256:nK5wR8tY3uJm7xQzP2vBc9dF1hG4eA6sL0oZiXwCqVb";
const RECORDED_FINGERPRINT: &str = "SHA256:q3n7Wc2vJm8pLxT4bR6sYd1kHf5aEgUoZ9rPiNv0XwQ";
const PRESENTED_FINGERPRINT: &str = "SHA256:8Yb2sKd0pRzVn6mQf4tLx1uHj7cWgEi3aT9oNs5rBdPk";

/// A Connection Manager on the SSH tab of a Postgres form with an inline
/// tunnel to `host:port`.
fn open_inline_ssh_form<'a>(
    cx: &'a mut TestAppContext,
    host: &str,
    port: &str,
) -> (Entity<ConnectionManagerWindow>, &'a mut VisualTestContext) {
    let (manager, window) = open_manager(cx);
    window.update(|window, cx| {
        manager.update(cx, |manager, cx| {
            manager.select_driver("postgres", window, cx);
            manager.active_tab = ActiveTab::Access;
            manager.access.access_tab_mode = AccessTabMode::Ssh;
            manager.access.ssh_enabled = true;
            set_inline_target(manager, host, port, window, cx);
        })
    });
    window.run_until_parked();
    (manager, window)
}

fn set_inline_target(
    manager: &mut ConnectionManagerWindow,
    host: &str,
    port: &str,
    window: &mut gpui::Window,
    cx: &mut gpui::Context<ConnectionManagerWindow>,
) {
    manager
        .access
        .input_ssh_host
        .update(cx, |state, cx| state.set_value(host, window, cx));
    manager
        .access
        .input_ssh_port
        .update(cx, |state, cx| state.set_value(port, window, cx));
    manager
        .access
        .input_ssh_user
        .update(cx, |state, cx| state.set_value("ec2-user", window, cx));
}

fn current_target(
    manager: &Entity<ConnectionManagerWindow>,
    window: &mut VisualTestContext,
) -> SshTunnelConfig {
    window.update(|_, cx| {
        manager.update(cx, |manager, cx| {
            manager
                .effective_ssh_test_target(cx)
                .expect("the inline form builds a target")
                .0
        })
    })
}

fn unknown_refusal(host: &str) -> HostKeyRefusal {
    HostKeyRefusal {
        host: host.to_string(),
        port: 22,
        recorded: None,
        presented: UNKNOWN_FINGERPRINT.to_string(),
    }
}

fn changed_refusal(host: &str) -> HostKeyRefusal {
    HostKeyRefusal {
        host: host.to_string(),
        port: 22,
        recorded: Some(RECORDED_FINGERPRINT.to_string()),
        presented: PRESENTED_FINGERPRINT.to_string(),
    }
}

/// Puts the form into a host-key refusal for its current target, the way a
/// finished test does.
fn show_refusal(
    manager: &Entity<ConnectionManagerWindow>,
    window: &mut VisualTestContext,
    refusal: HostKeyRefusal,
) {
    let target = current_target(manager, window);
    window.update(|_, cx| {
        manager.update(cx, |manager, cx| {
            manager.ssh_test_status = TestStatus::Failed;
            manager.ssh_host_key_banner = Some(SshHostKeyBanner { refusal, target });
            cx.notify();
        })
    });
    window.update(|window, _| window.refresh());
    window.run_until_parked();
}

fn frame_ids(capture: &FrameCapture, window: &mut VisualTestContext) -> Vec<String> {
    capture
        .frame(window)
        .nodes()
        .map(|(_, node)| node.id().to_string())
        .collect()
}

fn state_of(
    manager: &Entity<ConnectionManagerWindow>,
    window: &mut VisualTestContext,
) -> (TestStatus, Option<String>, Option<SshHostKeyBanner>) {
    window.update(|_, cx| {
        manager.update(cx, |manager, _| {
            (
                manager.ssh_test_status,
                manager.ssh_test_error.clone(),
                manager.ssh_host_key_banner.clone(),
            )
        })
    })
}

fn apply_outcome(
    manager: &Entity<ConnectionManagerWindow>,
    window: &mut VisualTestContext,
    outcome: SshTestOutcome,
    tested: SshTunnelConfig,
) {
    window.update(|_, cx| {
        manager.update(cx, |manager, cx| {
            manager.apply_ssh_test_outcome(outcome, tested, cx);
        })
    });
}

/// The unknown-host outcome shows the approved banner with its presented
/// fingerprint and the Trust this host action — never the raw error line —
/// and offers no Open Settings.
#[gpui::test]
fn an_unknown_host_shows_the_banner_with_the_trust_action(cx: &mut TestAppContext) {
    let (manager, window) = open_inline_ssh_form(cx, "bastion-lab.example.com", "22");
    let capture = FrameCapture::observe(window);

    show_refusal(&manager, window, unknown_refusal("bastion-lab.example.com"));

    let ids = frame_ids(&capture, window);
    assert!(ids.iter().any(|id| id == "trust-ssh-host-key"));
    assert!(ids.iter().any(|id| id == "ssh-host-key-presented"));
    assert!(
        !ids.iter().any(|id| id == "open-ssh-host-keys"),
        "an unknown host has nothing to open Settings for"
    );
}

/// The changed-key outcome shows both fingerprints, the attack warning and the
/// Open Settings action — and no trust action: a changed key must never be
/// trusted from the connection that reported it.
#[gpui::test]
fn a_changed_key_shows_both_fingerprints_and_open_settings_but_no_trust(cx: &mut TestAppContext) {
    let (manager, window) = open_inline_ssh_form(cx, "bastion.example.com", "22");
    let capture = FrameCapture::observe(window);

    show_refusal(&manager, window, changed_refusal("bastion.example.com"));

    let ids = frame_ids(&capture, window);
    assert!(ids.iter().any(|id| id == "ssh-host-key-recorded"));
    assert!(ids.iter().any(|id| id == "ssh-host-key-presented"));
    assert!(ids.iter().any(|id| id == "open-ssh-host-keys"));
    assert!(
        !ids.iter().any(|id| id == "trust-ssh-host-key"),
        "the changed-key banner must offer no trust action"
    );
}

/// A banner belongs to the target it was produced for: once the form names
/// another host it stops rendering, so it can never sit on a different
/// target, and it does not come back by editing the host back.
#[gpui::test]
fn a_banner_does_not_sit_on_a_different_target(cx: &mut TestAppContext) {
    let (manager, window) = open_inline_ssh_form(cx, "bastion-lab.example.com", "22");
    let capture = FrameCapture::observe(window);
    show_refusal(&manager, window, unknown_refusal("bastion-lab.example.com"));
    assert!(
        frame_ids(&capture, window)
            .iter()
            .any(|id| id == "trust-ssh-host-key")
    );

    window.update(|window, cx| {
        manager.update(cx, |manager, cx| {
            set_inline_target(manager, "other.example.com", "22", window, cx);
        })
    });
    window.update(|window, _| window.refresh());
    window.run_until_parked();

    assert!(
        !frame_ids(&capture, window)
            .iter()
            .any(|id| id == "trust-ssh-host-key" || id == "ssh-host-key-presented"),
        "the banner of another host must not render"
    );
    window.update(|_, cx| {
        manager.update(cx, |manager, cx| {
            assert_eq!(
                manager.ssh_host_key_action(cx),
                None,
                "a hidden banner adds no ring stop"
            );
        })
    });
}

/// Each typed outcome lands in the state the banner draws: the two host-key
/// refusals carry their fingerprints, a connected test clears them, and any
/// other failure keeps its message with no banner.
#[gpui::test]
fn the_typed_outcomes_set_the_banner_state(cx: &mut TestAppContext) {
    let (manager, window) = open_inline_ssh_form(cx, "bastion-lab.example.com", "22");
    let target = current_target(&manager, window);

    apply_outcome(
        &manager,
        window,
        SshTestOutcome::UnknownHostKey {
            host: "bastion-lab.example.com".to_string(),
            port: 22,
            presented: UNKNOWN_FINGERPRINT.to_string(),
        },
        target.clone(),
    );
    let (status, error, banner) = state_of(&manager, window);
    assert_eq!(status, TestStatus::Failed);
    assert_eq!(error, None, "the banner replaces the raw error line");
    let banner = banner.expect("an unknown host carries a banner");
    assert_eq!(banner.refusal, unknown_refusal("bastion-lab.example.com"));
    assert_eq!(banner.action(), HostKeyAction::Trust);

    apply_outcome(
        &manager,
        window,
        SshTestOutcome::ChangedHostKey {
            host: "bastion-lab.example.com".to_string(),
            port: 22,
            recorded: RECORDED_FINGERPRINT.to_string(),
            presented: PRESENTED_FINGERPRINT.to_string(),
        },
        target.clone(),
    );
    let (status, error, banner) = state_of(&manager, window);
    assert_eq!(status, TestStatus::Failed);
    assert_eq!(error, None);
    let banner = banner.expect("a changed key carries a banner");
    assert_eq!(banner.refusal, changed_refusal("bastion-lab.example.com"));
    assert_eq!(banner.action(), HostKeyAction::OpenSettings);

    apply_outcome(
        &manager,
        window,
        SshTestOutcome::Failed("connection refused".to_string()),
        target.clone(),
    );
    let (status, error, banner) = state_of(&manager, window);
    assert_eq!(status, TestStatus::Failed);
    assert_eq!(error.as_deref(), Some("connection refused"));
    assert_eq!(banner, None, "a plain failure has no banner");

    apply_outcome(&manager, window, SshTestOutcome::Connected, target);
    let (status, error, banner) = state_of(&manager, window);
    assert_eq!(status, TestStatus::Success);
    assert_eq!(error, None);
    assert_eq!(banner, None);
}

/// A result for a target the form no longer names belongs to an edit the user
/// has moved past: it is dropped instead of landing on the new target.
#[gpui::test]
fn a_late_outcome_for_an_earlier_target_is_dropped(cx: &mut TestAppContext) {
    let (manager, window) = open_inline_ssh_form(cx, "bastion-lab.example.com", "22");
    let earlier = current_target(&manager, window);

    window.update(|window, cx| {
        manager.update(cx, |manager, cx| {
            set_inline_target(manager, "other.example.com", "22", window, cx);
        })
    });

    apply_outcome(
        &manager,
        window,
        SshTestOutcome::UnknownHostKey {
            host: "bastion-lab.example.com".to_string(),
            port: 22,
            presented: UNKNOWN_FINGERPRINT.to_string(),
        },
        earlier,
    );

    let (status, error, banner) = state_of(&manager, window);
    assert_eq!(status, TestStatus::None);
    assert_eq!(error, None);
    assert_eq!(banner, None, "the stale refusal must not show");
}

/// A trust that fails — the host cannot be reached for the re-check — leaves
/// the host untrusted: the banner goes, the failure says why, and the ring
/// cursor leaves the removed Trust action.
#[gpui::test]
fn a_failed_trust_leaves_the_host_untrusted_and_the_cursor_on_test(cx: &mut TestAppContext) {
    let (manager, window) = open_inline_ssh_form(cx, "127.0.0.1", "1");
    show_refusal(&manager, window, unknown_refusal("127.0.0.1"));
    window.update(|_, cx| {
        manager.update(cx, |manager, cx| {
            manager.form_focus = FormFocus::SshTrustHost;
            manager.trust_ssh_host_key(cx);
        })
    });
    window.run_until_parked();

    let (status, error, banner) = state_of(&manager, window);
    assert_eq!(
        status,
        TestStatus::Failed,
        "the dead endpoint fails the trust"
    );
    assert!(
        error
            .as_deref()
            .is_some_and(|message| message.starts_with(&dbflux_i18n::t!(
                "settings.ssh_tunnels.host_key.trust_failed",
                error = ""
            ))),
        "the failure names the trust, got {error:?}"
    );
    assert_eq!(banner, None);
    let focus = window.update(|_, cx| manager.update(cx, |manager, _| manager.form_focus));
    assert_eq!(focus, FormFocus::TestSsh);
}

/// Trust only acts on an unknown-host banner: with a changed-key banner up it
/// does nothing, whatever calls it.
#[gpui::test]
fn trust_does_nothing_on_a_changed_key(cx: &mut TestAppContext) {
    let (manager, window) = open_inline_ssh_form(cx, "127.0.0.1", "1");
    show_refusal(&manager, window, changed_refusal("127.0.0.1"));
    window.update(|_, cx| manager.update(cx, |manager, cx| manager.trust_ssh_host_key(cx)));
    window.run_until_parked();

    let (status, _error, banner) = state_of(&manager, window);
    assert_eq!(status, TestStatus::Failed, "no trust attempt ran");
    assert!(
        banner.is_some(),
        "the changed-key banner stays: nothing was trusted"
    );
}

/// Both banner states render only ids the keyboard coverage registry lists,
/// and the ring reaches their action.
#[gpui::test]
fn the_banner_actions_are_covered_by_the_keyboard_registry(cx: &mut TestAppContext) {
    let (manager, window) = open_inline_ssh_form(cx, "bastion-lab.example.com", "22");
    let capture = FrameCapture::observe(window);

    for (refusal, expected) in [
        (
            unknown_refusal("bastion-lab.example.com"),
            "trust-ssh-host-key",
        ),
        (
            changed_refusal("bastion-lab.example.com"),
            "open-ssh-host-keys",
        ),
    ] {
        show_refusal(&manager, window, refusal);
        let checked = Coverage::new(CONNECTION_MANAGER).assert_covered(&capture.frame(window));
        assert!(
            checked.iter().any(|id| id == expected),
            "{expected} in {checked:?}"
        );
    }
}
