//! The inline SSH form's Test SSH action and its host-key states: the typed
//! outcome of `dbflux_ssh::test_tunnel_connection` drives the same banners the
//! Settings SSH tunnels form shows, so a new host on a profile-inline tunnel
//! can be trusted here and a changed key is a hard stop.

use super::{
    AccessTabMode, ActiveTab, ConnectionManagerWindow, DeferredAction, FormFocus, TestStatus,
};
use crate::ssh_host_key_banner::HostKeyRefusal;
use dbflux_core::secrecy::ExposeSecret;
use dbflux_core::{SshTunnelConfig, SshTunnelProfile};
use dbflux_ssh::SshTestOutcome;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::*;

/// A host-key refusal the Access tab's SSH test banner shows, with the target
/// it was produced for: the banner only applies while the form still names
/// that target, so it can never sit on a different host than the one tested.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct SshHostKeyBanner {
    pub(super) refusal: HostKeyRefusal,
    pub(super) target: SshTunnelConfig,
}

/// Whether a connect error is an SSH host-key refusal that needs the user
/// (unknown or changed key), by the wording `SshHostKeyError` renders.
fn is_ssh_host_key_refusal(error: &str) -> bool {
    dbflux_ssh::is_reviewable_host_key_refusal(error)
}

/// The action a visible host-key banner adds to the SSH form's ring.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum HostKeyAction {
    /// Trust this host, on the unknown-host banner.
    Trust,
    /// Open Settings at the recorded host keys, on the changed-key banner.
    OpenSettings,
}

impl SshHostKeyBanner {
    pub(super) fn action(&self) -> HostKeyAction {
        match self.refusal.recorded {
            None => HostKeyAction::Trust,
            Some(_) => HostKeyAction::OpenSettings,
        }
    }
}

impl ConnectionManagerWindow {
    /// The saved tunnel the SSH tab has selected, if any.
    fn selected_ssh_tunnel(&self, cx: &Context<Self>) -> Option<SshTunnelProfile> {
        let tunnel_id = self.access.selected_ssh_tunnel_id?;

        self.app_state
            .read(cx)
            .ssh_tunnels()
            .iter()
            .find(|candidate| candidate.id == tunnel_id)
            .cloned()
    }

    /// The tunnel config the SSH tab currently describes: the selected saved
    /// tunnel, or the inline fields. It reads no secret, so the checks that
    /// run on every render compare targets without touching the keyring.
    pub(super) fn effective_ssh_test_config(&self, cx: &Context<Self>) -> Option<SshTunnelConfig> {
        if self.access.selected_ssh_tunnel_id.is_some() {
            return self.selected_ssh_tunnel(cx).map(|tunnel| tunnel.config);
        }

        self.build_ssh_config(cx)
    }

    /// The tunnel config and secret the SSH tab currently describes. Reads
    /// the secret, so only a test start uses it.
    pub(super) fn effective_ssh_test_target(
        &self,
        cx: &Context<Self>,
    ) -> Option<(SshTunnelConfig, Option<String>)> {
        if self.access.selected_ssh_tunnel_id.is_some() {
            let tunnel = self.selected_ssh_tunnel(cx)?;
            let secret = self
                .app_state
                .read(cx)
                .get_ssh_tunnel_secret(&tunnel)
                .map(|secret| secret.expose_secret().to_string());

            return Some((tunnel.config, secret));
        }

        let ssh_config = self.build_ssh_config(cx)?;
        let ssh_secret = self.get_ssh_secret(cx);

        Some((ssh_config, ssh_secret))
    }

    /// The host-key banner to draw, only while the form still names the
    /// target it was produced for.
    pub(super) fn visible_ssh_host_key_banner(
        &self,
        cx: &Context<Self>,
    ) -> Option<&SshHostKeyBanner> {
        let banner = self.ssh_host_key_banner.as_ref()?;
        if !self.access.ssh_enabled {
            return None;
        }

        let current = self.effective_ssh_test_config(cx)?;
        (current == banner.target).then_some(banner)
    }

    /// Drops a host-key refusal whose target the form no longer names, with
    /// the failed status that came with it: that status describes a target
    /// that was never tested.
    pub(super) fn drop_stale_ssh_host_key_banner(&mut self, cx: &Context<Self>) {
        if self.ssh_host_key_banner.is_some() && self.visible_ssh_host_key_banner(cx).is_none() {
            self.ssh_host_key_banner = None;
            if self.ssh_test_status == TestStatus::Failed {
                self.ssh_test_status = TestStatus::None;
                self.ssh_test_error = None;
            }
            self.leave_host_key_action();
        }
    }

    /// Where the SSH form's ring continues after the test row: the host-key
    /// banner's action, when a banner shows.
    pub(super) fn ssh_host_key_action(&self, cx: &Context<Self>) -> Option<HostKeyAction> {
        self.visible_ssh_host_key_banner(cx)
            .map(SshHostKeyBanner::action)
    }

    /// Routes an SSH host-key refusal of the connect path (Test connection) to
    /// the same typed state Test SSH produces: the Access tab opens and the
    /// typed SSH test runs, so the banner offers Trust this host for an
    /// unknown host and Open Settings for a changed key. Returns whether the
    /// error was one; the driver text is only the trigger, the typed outcome
    /// of the test is what the banner shows.
    ///
    /// A refusal for a `tested` tunnel the form no longer names is consumed
    /// without a probe: the user has edited past it and never asked to test
    /// the new target.
    pub(super) fn route_ssh_host_key_refusal(
        &mut self,
        error: &str,
        tested: Option<&SshTunnelConfig>,
        cx: &mut Context<Self>,
    ) -> bool {
        // A machine's tunnel is opened by the machine: its refusal is only
        // shown.
        if self.on_machine() || !self.access.ssh_enabled || !is_ssh_host_key_refusal(error) {
            return false;
        }

        self.test_status = TestStatus::None;
        self.test_error = None;

        let target_changed = tested
            .is_some_and(|tested| self.effective_ssh_test_config(cx).as_ref() != Some(tested));
        if target_changed {
            return true;
        }

        self.active_tab = ActiveTab::Access;
        self.access.access_tab_mode = AccessTabMode::Ssh;
        self.start_ssh_test(cx);
        true
    }

    /// Opens the SSH form and tests its tunnel, so a host-key refusal of a
    /// connect started outside this window shows the banner with its action:
    /// Trust this host for an unknown key, Open Settings for a changed one.
    /// The test waits for the saved secrets, so a key that is already trusted
    /// is not reported as an authentication failure.
    pub fn review_ssh_host_key(&mut self, cx: &mut Context<Self>) {
        if !self.access.ssh_enabled {
            return;
        }

        self.active_tab = ActiveTab::Access;
        self.access.access_tab_mode = AccessTabMode::Ssh;
        self.form_focus = FormFocus::TestSsh;
        cx.notify();

        if self.defer_until_secrets_read(DeferredAction::ReviewHostKey) {
            return;
        }

        self.start_ssh_test(cx);
    }

    /// A banner action is a ring stop only while its banner shows; a cursor
    /// resting on one that no longer renders lands on Test SSH.
    fn leave_host_key_action(&mut self) {
        if matches!(
            self.form_focus,
            FormFocus::SshTrustHost | FormFocus::SshOpenHostKeys
        ) {
            self.form_focus = FormFocus::TestSsh;
        }
    }

    pub(super) fn test_ssh_connection(&mut self, _window: &mut Window, cx: &mut Context<Self>) {
        self.start_ssh_test(cx);
    }

    /// Marks the SSH status busy for a new operation and returns its
    /// generation, which its completion presents to prove it still owns the
    /// status.
    pub(super) fn begin_ssh_operation(&mut self) -> u64 {
        self.ssh_operation = self.ssh_operation.wrapping_add(1);
        self.ssh_test_status = TestStatus::Testing;
        self.ssh_operation
    }

    /// Runs the typed SSH test against the form's current target. Also the
    /// re-test after a trust, which runs from a task completion where no
    /// window handle is at hand.
    pub(super) fn start_ssh_test(&mut self, cx: &mut Context<Self>) {
        if self.on_machine() {
            return;
        }
        if !self.access.ssh_enabled {
            return;
        }

        self.leave_host_key_action();
        let operation = self.begin_ssh_operation();
        self.ssh_test_error = None;
        self.ssh_host_key_banner = None;
        cx.notify();

        let Some((ssh_config, ssh_secret)) = self.effective_ssh_test_target(cx) else {
            self.ssh_test_status = TestStatus::Failed;
            self.ssh_test_error = Some(dbflux_i18n::t!(
                "connection_manager.auth.ssh_config_incomplete"
            ));
            cx.notify();
            return;
        };

        let this = cx.entity().clone();
        let tested = ssh_config.clone();

        let task = cx.background_executor().spawn(async move {
            dbflux_ssh::test_tunnel_connection(&ssh_config, ssh_secret.as_deref())
        });

        cx.spawn(async move |_this, cx| {
            let outcome = task.await;

            cx.update(|cx| {
                this.update(cx, |this, cx| {
                    this.apply_ssh_test_outcome(outcome, tested, operation, cx);
                    cx.notify();
                });
            });
        })
        .detach();
    }

    /// Applies a test outcome, carrying the fingerprints of a host-key
    /// refusal. A result for a target the form no longer names belongs to an
    /// edit the user has moved past and is dropped.
    pub(super) fn apply_ssh_test_outcome(
        &mut self,
        outcome: SshTestOutcome,
        tested: SshTunnelConfig,
        operation: u64,
        cx: &mut Context<Self>,
    ) {
        if operation != self.ssh_operation {
            return;
        }

        let still_current = self
            .effective_ssh_test_config(cx)
            .is_some_and(|current| current == tested);
        if !still_current {
            self.ssh_test_status = TestStatus::None;
            self.ssh_test_error = None;
            return;
        }

        self.ssh_test_error = None;
        self.ssh_host_key_banner = None;

        match outcome {
            SshTestOutcome::Connected => {
                self.leave_host_key_action();
                self.ssh_test_status = TestStatus::Success;
            }
            SshTestOutcome::UnknownHostKey {
                host,
                port,
                presented,
            } => {
                self.ssh_test_status = TestStatus::Failed;
                self.ssh_host_key_banner = Some(SshHostKeyBanner {
                    refusal: HostKeyRefusal {
                        host,
                        port,
                        recorded: None,
                        presented,
                    },
                    target: tested,
                });
            }
            SshTestOutcome::ChangedHostKey {
                host,
                port,
                recorded,
                presented,
            } => {
                self.ssh_test_status = TestStatus::Failed;
                self.ssh_host_key_banner = Some(SshHostKeyBanner {
                    refusal: HostKeyRefusal {
                        host,
                        port,
                        recorded: Some(recorded),
                        presented,
                    },
                    target: tested,
                });
            }
            SshTestOutcome::Failed(message) => {
                self.leave_host_key_action();
                self.ssh_test_status = TestStatus::Failed;
                self.ssh_test_error = Some(message.clone());

                report_error(
                    UserFacingError::new(
                        ErrorKind::Network,
                        dbflux_i18n::t!("settings.ssh_tunnels.error.test_failed", error = message),
                    ),
                    cx,
                );
            }
        }
    }

    /// The Trust this host action of the unknown-host banner: pins the host
    /// key, accepting only the fingerprint the banner showed (C1's
    /// show-then-pin flow), then tests again to prove the tunnel connects.
    #[allow(clippy::result_large_err)]
    pub(super) fn trust_ssh_host_key(&mut self, cx: &mut Context<Self>) {
        self.trust_ssh_host_key_with(cx, |target, shown, secret| {
            dbflux_ssh::trust_presented_host_key_with_secret(&target, &shown, secret.as_deref())
                .map(|_| ())
        });
    }

    fn trust_ssh_host_key_with(
        &mut self,
        cx: &mut Context<Self>,
        trust: impl FnOnce(SshTunnelConfig, String, Option<String>) -> Result<(), dbflux_core::DbError>
        + Send
        + 'static,
    ) {
        let Some(banner) = self.visible_ssh_host_key_banner(cx).cloned() else {
            return;
        };
        if banner.action() != HostKeyAction::Trust || self.ssh_test_status == TestStatus::Testing {
            return;
        }

        self.leave_host_key_action();
        let operation = self.begin_ssh_operation();
        self.ssh_test_error = None;
        cx.notify();

        let this = cx.entity().clone();
        let shown = banner.refusal.presented.clone();
        let target = banner.target.clone();
        let ssh_secret = self
            .effective_ssh_test_target(cx)
            .and_then(|(_, secret)| secret);
        let task = cx
            .background_executor()
            .spawn(async move { trust(target, shown, ssh_secret) });

        cx.spawn(async move |_this, cx| {
            let result = task.await;

            cx.update(|cx| {
                this.update(cx, |this, cx| {
                    this.finish_trust_ssh_host_key(
                        result.map(|_enrolled| ()),
                        banner.target,
                        operation,
                        cx,
                    );
                    cx.notify();
                });
            });
        })
        .detach();
    }

    fn finish_trust_ssh_host_key(
        &mut self,
        result: Result<(), dbflux_core::DbError>,
        trusted_target: SshTunnelConfig,
        operation: u64,
        cx: &mut Context<Self>,
    ) {
        if operation != self.ssh_operation {
            return;
        }

        let still_current = self
            .effective_ssh_test_config(cx)
            .is_some_and(|current| current == trusted_target);

        if !still_current {
            // The result belongs to the host the trust was started for. Only
            // the busy state that trust set is released, whether or not the
            // old banner is still held; a banner or error the current host
            // owns stays.
            if self.ssh_test_status == TestStatus::Testing {
                self.ssh_test_status = TestStatus::None;
            }
            return;
        }

        match result {
            Ok(()) => {
                self.ssh_host_key_banner = None;
                self.start_ssh_test(cx);
            }
            Err(error) => {
                self.ssh_host_key_banner = None;
                self.ssh_test_status = TestStatus::Failed;
                let message = dbflux_i18n::t!(
                    "settings.ssh_tunnels.host_key.trust_failed",
                    error = error.to_string()
                );
                self.ssh_test_error = Some(message.clone());

                report_error(UserFacingError::new(ErrorKind::Network, message), cx);
            }
        }
    }

    /// The Open Settings action of the changed-key banner: opens Settings at
    /// the SSH tunnels page, scrolled to the recorded host keys filtered to
    /// the host:port the banner names, where the old key is removed.
    pub(super) fn open_ssh_host_keys_settings(&mut self, cx: &mut Context<Self>) {
        let host_port = self
            .visible_ssh_host_key_banner(cx)
            .map(|banner| banner.refusal.host_port());

        crate::settings::open_settings_at_ssh_host_keys(self.app_state.clone(), host_port, cx);
    }
}

#[cfg(test)]
mod tests;
