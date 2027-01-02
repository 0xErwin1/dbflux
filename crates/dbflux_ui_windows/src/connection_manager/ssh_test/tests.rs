// Explicit imports rather than a parent glob: combining `use super::*` with
// `#[gpui::test]` sends the gpui_macros expansion into unbounded recursion.
use super::{HostKeyAction, SshHostKeyBanner, is_ssh_host_key_refusal};
use crate::connection_manager::keyboard_coverage_tests::open_manager;
use crate::connection_manager::navigation::SshNavState;
use crate::connection_manager::{
    AccessTabMode, ActiveTab, ConnectionManagerWindow, FormFocus, TestStatus,
};
use crate::keyboard_coverage::CONNECTION_MANAGER;
use crate::ssh_host_key_banner::HostKeyRefusal;
use crate::ssh_shared::SshAuthSelection;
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
            let operation = manager.ssh_operation;
            manager.apply_ssh_test_outcome(outcome, tested, operation, cx);
        })
    });
}

/// The trust action passes the current inline SSH private-key passphrase to
/// the trust operation, not merely to target construction.
#[gpui::test]
#[allow(clippy::result_large_err)]
fn trust_ssh_host_key_passes_the_inline_private_key_passphrase(cx: &mut TestAppContext) {
    use std::sync::{Arc, Mutex};

    let (manager, window) = open_inline_ssh_form(cx, "bastion.example.com", "22");
    show_refusal(&manager, window, unknown_refusal("bastion.example.com"));
    let received = Arc::new(Mutex::new(None));
    let received_by_operation = received.clone();

    window.update(|window, cx| {
        manager.update(cx, |manager, cx| {
            manager.access.ssh_auth_method = SshAuthSelection::PrivateKey;
            manager
                .access
                .input_ssh_key_passphrase
                .update(cx, |input, cx| {
                    input.set_value("test-only-key-passphrase", window, cx);
                });
            manager.trust_ssh_host_key_with(cx, move |_target, _shown, secret| {
                *received_by_operation.lock().unwrap() = Some(secret);
                Ok(())
            });
        });
    });

    window.run_until_parked();
    assert_eq!(
        *received.lock().unwrap(),
        Some(Some("test-only-key-passphrase".to_string()))
    );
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

/// A trust that finishes after the user edited the form to another host
/// belongs to the host it was started for: it must not put its error on the
/// current form or clear the banner the current host owns.
#[gpui::test]
fn a_trust_result_for_an_edited_away_target_leaves_the_current_banner(cx: &mut TestAppContext) {
    for trust_fails in [true, false] {
        let (manager, window) = open_inline_ssh_form(cx, "first.example.com", "22");
        let trusted = current_target(&manager, window);
        window.update(|window, cx| {
            manager.update(cx, |manager, cx| {
                set_inline_target(manager, "second.example.com", "22", window, cx);
            })
        });
        show_refusal(&manager, window, unknown_refusal("second.example.com"));
        let before = state_of(&manager, window);

        let trust_outcome = if trust_fails {
            Err(dbflux_core::DbError::connection_failed("host unreachable"))
        } else {
            Ok(())
        };
        window.update(|_, cx| {
            manager.update(cx, |manager, cx| {
                let operation = manager.ssh_operation;
                manager.finish_trust_ssh_host_key(trust_outcome, trusted, operation, cx);
            })
        });

        assert_eq!(
            state_of(&manager, window),
            before,
            "the stale trust result must not change the current host's state"
        );
    }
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

// --- SSH tab: the host-key banner action ---

/// The banner's action sits between the test row and Test connection, in
/// both directions, for an inline tunnel (Save as tunnel is on the ring).
#[test]
fn ssh_ring_walks_the_banner_action_below_the_test_row() {
    for (action, stop) in [
        (HostKeyAction::Trust, FormFocus::SshTrustHost),
        (HostKeyAction::OpenSettings, FormFocus::SshOpenHostKeys),
    ] {
        let state = SshNavState::new(true, false, false, SshAuthSelection::PrivateKey, true)
            .with_host_key_action(Some(action));

        assert_eq!(FormFocus::TestSsh.down_ssh(state), FormFocus::SaveAsTunnel);
        assert_eq!(FormFocus::SaveAsTunnel.down_ssh(state), stop);
        assert_eq!(stop.down_ssh(state), FormFocus::TestConnection);

        assert_eq!(FormFocus::TestConnection.up_ssh(state), stop);
        assert_eq!(stop.up_ssh(state), FormFocus::SaveAsTunnel);
    }
}

/// With a saved tunnel selected the test row has no Save as tunnel: the
/// banner's action follows Test SSH directly.
#[test]
fn ssh_ring_walks_the_banner_action_for_a_saved_tunnel() {
    let state = SshNavState::new(true, true, true, SshAuthSelection::PrivateKey, false)
        .with_host_key_action(Some(HostKeyAction::OpenSettings));

    assert_eq!(
        FormFocus::TestSsh.down_ssh(state),
        FormFocus::SshOpenHostKeys
    );
    assert_eq!(
        FormFocus::SshOpenHostKeys.down_ssh(state),
        FormFocus::TestConnection
    );
    assert_eq!(
        FormFocus::TestConnection.up_ssh(state),
        FormFocus::SshOpenHostKeys
    );
    assert_eq!(FormFocus::SshOpenHostKeys.up_ssh(state), FormFocus::TestSsh);
}

/// PRESERVE: without a banner the ring skips straight from the test row
/// to Test connection, as before.
#[test]
fn ssh_ring_without_a_banner_is_unchanged() {
    let inline = SshNavState::new(true, false, false, SshAuthSelection::PrivateKey, true);
    assert_eq!(
        FormFocus::SaveAsTunnel.down_ssh(inline),
        FormFocus::TestConnection
    );
    assert_eq!(
        FormFocus::TestConnection.up_ssh(inline),
        FormFocus::SaveAsTunnel
    );

    let saved = SshNavState::new(true, true, true, SshAuthSelection::PrivateKey, false);
    assert_eq!(
        FormFocus::TestSsh.down_ssh(saved),
        FormFocus::TestConnection
    );
    assert_eq!(FormFocus::TestConnection.up_ssh(saved), FormFocus::TestSsh);
}

/// Every child of the Connection Manager's banner lies inside the banner and
/// the fingerprint rows reach its inner right edge, for both states at a
/// narrow and a wide window.
#[gpui::test]
fn every_connection_manager_banner_child_lies_inside_the_banner(cx: &mut TestAppContext) {
    use dbflux_components::tokens::Feedback;

    for width in [700.0_f32, 1908.0] {
        for (refusal, spanning, others) in [
            (
                unknown_refusal("bastion-lab.example.com"),
                vec!["ssh-host-key-presented"],
                vec![
                    "ssh-host-key-fill",
                    "ssh-host-key-title",
                    "ssh-host-key-body",
                    "ssh-host-key-banner-head",
                    "ssh-host-key-chip",
                    "ssh-host-key-actions",
                    "ssh-host-key-trust-hint",
                ],
            ),
            (
                changed_refusal("bastion.example.com"),
                vec![
                    "ssh-host-key-recorded",
                    "ssh-host-key-presented",
                    "ssh-host-key-callout",
                ],
                vec![
                    "ssh-host-key-fill",
                    "ssh-host-key-title",
                    "ssh-host-key-body",
                    "ssh-host-key-mismatch",
                    "ssh-host-key-presented-now",
                    "ssh-host-key-banner-head",
                    "ssh-host-key-chip",
                    "ssh-host-key-actions",
                ],
            ),
        ] {
            let host = refusal.host.clone();
            let (manager, window) = open_inline_ssh_form(cx, &host, "22");
            window.simulate_resize(gpui::size(gpui::px(width), gpui::px(1400.)));
            let capture = FrameCapture::observe(window);
            show_refusal(&manager, window, refusal);

            let rect = |window: &mut VisualTestContext, id: &str| {
                capture
                    .frame(window)
                    .nodes()
                    .find(|(_, node)| node.id() == id)
                    .map(|(_, node)| node.bounds())
                    .unwrap_or_else(|| panic!("{id} exists at {width}px"))
            };
            let banner = rect(window, "ssh-host-key-banner");
            let inner_right = banner.right() - Feedback::BANNER_PADDING_X;
            for id in spanning.iter().chain(others.iter()) {
                let child = rect(window, id);
                assert!(
                    child.left() >= banner.left()
                        && child.right() <= banner.right()
                        && child.top() >= banner.top()
                        && child.bottom() <= banner.bottom(),
                    "{id} {child:?} must lie inside the banner {banner:?} at {width}px"
                );
            }
            for id in &spanning {
                let child = rect(window, id);
                assert!(
                    (child.right() - inner_right).abs() < gpui::px(1.),
                    "{id} must reach the inner right edge at {width}px"
                );
            }
        }
    }
}

/// After an edit hides the banner, the failed status that came with it goes
/// too: it described a target that was never tested.
#[gpui::test]
fn a_hidden_banner_takes_its_failed_status_with_it(cx: &mut TestAppContext) {
    let (manager, window) = open_inline_ssh_form(cx, "bastion-lab.example.com", "22");
    show_refusal(&manager, window, unknown_refusal("bastion-lab.example.com"));

    window.update(|window, cx| {
        manager.update(cx, |manager, cx| {
            set_inline_target(manager, "other.example.com", "22", window, cx);
        })
    });
    window.update(|window, _| window.refresh());
    window.run_until_parked();

    let (status, error, banner) = state_of(&manager, window);
    assert_eq!(
        status,
        TestStatus::None,
        "no stale failure on an untested target"
    );
    assert_eq!(error, None);
    assert_eq!(banner, None);
}

/// The errors a driver surfaces for a refused host key: the SSH layer's own
/// `DbError` conversion, wrapped again by the driver's connect path.
fn surfaced_messages(error: dbflux_ssh::SshHostKeyError) -> Vec<String> {
    let converted = dbflux_core::DbError::from(error);
    let wrapped = dbflux_core::DbError::connection_failed(converted.to_string());

    vec![converted.to_string(), wrapped.to_string()]
}

#[::core::prelude::v1::test]
fn the_host_key_refusal_detector_matches_the_messages_dbflux_ssh_produces() {
    let unknown = dbflux_ssh::SshHostKeyError::Unknown {
        host: "127.0.0.1".to_string(),
        port: 22,
        presented: UNKNOWN_FINGERPRINT.to_string(),
    };
    let changed = dbflux_ssh::SshHostKeyError::Changed {
        host: "127.0.0.1".to_string(),
        port: 22,
        recorded: RECORDED_FINGERPRINT.to_string(),
        presented: PRESENTED_FINGERPRINT.to_string(),
    };

    for message in surfaced_messages(unknown)
        .into_iter()
        .chain(surfaced_messages(changed))
    {
        assert!(
            is_ssh_host_key_refusal(&message),
            "a real host-key refusal must be detected: {message}"
        );
    }
}

#[::core::prelude::v1::test]
fn the_host_key_refusal_detector_ignores_other_ssh_errors() {
    let mismatch = dbflux_ssh::SshHostKeyError::Mismatch {
        host: "127.0.0.1".to_string(),
        port: 22,
        expected: RECORDED_FINGERPRINT.to_string(),
        presented: PRESENTED_FINGERPRINT.to_string(),
    };

    let mut unrelated = surfaced_messages(mismatch);
    for text in [
        "SSH authentication failed for ec2-user",
        "Connection refused (os error 111)",
    ] {
        unrelated.push(dbflux_core::DbError::connection_failed(text).to_string());
    }

    for message in unrelated {
        assert!(
            !is_ssh_host_key_refusal(&message),
            "only the unknown and changed refusals need the user: {message}"
        );
    }
}

/// The Settings windows currently open, with the section each shows.
fn open_settings_windows(
    window: &mut VisualTestContext,
) -> Vec<crate::settings::SettingsSectionId> {
    window.update(|_, cx| {
        let handles: Vec<_> = cx
            .windows()
            .into_iter()
            .filter_map(|handle| handle.downcast::<gpui_component::Root>())
            .collect();

        handles
            .into_iter()
            .filter_map(|handle| {
                handle
                    .read_with(cx, |root, cx| {
                        root.view()
                            .clone()
                            .downcast::<crate::settings::SettingsCoordinator>()
                            .ok()
                            .map(|coordinator| coordinator.read(cx).shown_section())
                    })
                    .ok()
                    .flatten()
            })
            .collect()
    })
}

/// Open Settings from the changed-key banner opens a Settings window at the
/// SSH tunnels page, and does so again after that window was closed with the
/// footer's Close.
#[gpui::test]
fn open_settings_reopens_the_settings_window_after_it_was_closed(cx: &mut TestAppContext) {
    let (manager, window) = open_inline_ssh_form(cx, "127.0.0.1", "22");

    window.update(|_, cx| {
        manager.update(cx, |manager, cx| manager.open_ssh_host_keys_settings(cx));
    });
    window.run_until_parked();
    assert_eq!(
        open_settings_windows(window),
        vec![crate::settings::SettingsSectionId::SshTunnels],
        "the first Open Settings opens a Settings window"
    );

    let handle = window
        .update(|_, cx| manager.read(cx).app_state.read(cx).settings_window)
        .expect("the opened Settings window is recorded");
    window.update(|_, cx| {
        handle
            .update(cx, |_, window, _| window.remove_window())
            .expect("close the Settings window as settings-close does");
    });
    window.run_until_parked();
    assert!(
        open_settings_windows(window).is_empty(),
        "the Close removed the Settings window"
    );

    window.update(|_, cx| {
        manager.update(cx, |manager, cx| manager.open_ssh_host_keys_settings(cx));
    });
    window.run_until_parked();
    assert_eq!(
        open_settings_windows(window),
        vec![crate::settings::SettingsSectionId::SshTunnels],
        "Open Settings after a Close opens a new Settings window"
    );
}

/// Open Settings on a changed-key banner lands on the recorded host keys
/// filtered to the host:port the banner names, with the arrival note.
#[gpui::test]
fn open_settings_on_a_changed_key_filters_the_recorded_keys_to_that_host(cx: &mut TestAppContext) {
    let (manager, window) = open_inline_ssh_form(cx, "bastion.example.com", "22");
    show_refusal(&manager, window, changed_refusal("bastion.example.com"));

    window.update(|_, cx| {
        manager.update(cx, |manager, cx| manager.open_ssh_host_keys_settings(cx));
    });
    window.run_until_parked();

    let handle = window
        .update(|_, cx| manager.read(cx).app_state.read(cx).settings_window)
        .expect("the opened Settings window is recorded");
    let filter = window.update(|_, cx| {
        handle
            .read_with(cx, |root, cx| {
                root.view()
                    .clone()
                    .downcast::<crate::settings::SettingsCoordinator>()
                    .ok()
                    .and_then(|coordinator| coordinator.read(cx).ssh_host_key_filter(cx))
            })
            .expect("the Settings window is readable")
    });
    assert_eq!(filter, Some(("bastion.example.com:22".to_string(), true)));
}

/// A completion from an older SSH operation must not release the busy state
/// a newer test owns: the spinner stays and the newer result still applies.
#[gpui::test]
fn a_stale_completion_leaves_the_newer_operations_busy_state(cx: &mut TestAppContext) {
    for stale_is_trust in [false, true] {
        let (manager, window) = open_inline_ssh_form(cx, "bastion-lab.example.com", "22");
        let target = current_target(&manager, window);

        window.update(|_, cx| {
            manager.update(cx, |manager, cx| {
                let stale = manager.begin_ssh_operation();
                let _newer = manager.begin_ssh_operation();

                if stale_is_trust {
                    manager.finish_trust_ssh_host_key(Ok(()), target, stale, cx);
                } else {
                    manager.apply_ssh_test_outcome(SshTestOutcome::Connected, target, stale, cx);
                }
            })
        });

        let (status, error, banner) = state_of(&manager, window);
        assert_eq!(
            status,
            TestStatus::Testing,
            "the newer operation keeps the busy state (trust: {stale_is_trust})"
        );
        assert_eq!(error, None);
        assert_eq!(banner, None);
    }
}

/// A trust that finishes after the target changed, before the next render has
/// dropped the old banner, still releases the busy state it set: otherwise
/// Test SSH stays disabled once the render clears the banner.
#[gpui::test]
fn a_stale_trust_result_releases_its_busy_state_while_the_old_banner_shows(
    cx: &mut TestAppContext,
) {
    let (manager, window) = open_inline_ssh_form(cx, "first.example.com", "22");
    let trusted = current_target(&manager, window);
    show_refusal(&manager, window, unknown_refusal("first.example.com"));

    let (operation, banner) = window.update(|window, cx| {
        manager.update(cx, |manager, cx| {
            let banner = manager.ssh_host_key_banner.clone();
            let operation = manager.begin_ssh_operation();
            set_inline_target(manager, "second.example.com", "22", window, cx);
            (operation, banner)
        })
    });
    window.update(|_, cx| {
        manager.update(cx, |manager, cx| {
            // The old banner is still held until the next render drops it.
            manager.ssh_host_key_banner = banner;
            manager.finish_trust_ssh_host_key(Ok(()), trusted, operation, cx);
        })
    });

    let (status, _, _) = state_of(&manager, window);
    assert_ne!(
        status,
        TestStatus::Testing,
        "the stale trust must release the busy state it set"
    );
}

/// A connect refused outside this window for its host key opens the SSH
/// form and runs the typed test there, whose banner offers the review.
#[gpui::test]
fn reviewing_a_host_key_opens_the_ssh_form_and_tests_its_tunnel(cx: &mut TestAppContext) {
    let (manager, window) = open_inline_ssh_form(cx, "127.0.0.1", "1");

    window.update(|_, cx| {
        manager.update(cx, |manager, cx| {
            manager.active_tab = ActiveTab::Main;
            manager.access.access_tab_mode = AccessTabMode::Direct;
            manager.review_ssh_host_key(cx);

            assert_eq!(manager.active_tab, ActiveTab::Access);
            assert_eq!(manager.access.access_tab_mode, AccessTabMode::Ssh);
            assert_eq!(manager.ssh_test_status, TestStatus::Testing);
        })
    });
}
