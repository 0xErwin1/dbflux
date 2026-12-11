use crate::ssh_shared::{self, SshAuthSelection};
use dbflux_app::keymap::Modifiers;
use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{LogErr, SshAuthMethod, SshTunnelProfile};
use dbflux_ssh::RecordedHostKey;
use dbflux_ui_base::AppStateChanged;
use dbflux_ui_base::keymap::key_chord_from_gpui;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::*;
use uuid::Uuid;

/// The recorded-host-keys fixture seam is test-only (S7).
#[cfg(test)]
use std::path::PathBuf;

use super::form_nav::FormGridNav;
use super::form_section::FormSection;
use super::ssh_tunnels_section::{
    SshFocus, SshFormField, SshHostKeyRefusal, SshManualValues, SshTestStatus, SshTunnelsSection,
};

/// SSH form navigation. Wraps `FormGridNav` with auth/editing context
/// to compute which rows are visible.
#[derive(Clone)]
pub(super) struct SshFormNav {
    pub(super) auth_method: SshAuthSelection,
    pub(super) editing_id: Option<Uuid>,
    /// Whether the unknown-host banner's Trust this host action is on the
    /// ring (only while that banner shows).
    pub(super) host_key_trust_visible: bool,
    /// How many recorded host keys the group below the form lists; each
    /// row's Remove button is a ring stop.
    pub(super) host_key_count: usize,
    nav: FormGridNav<SshFormField>,
}

impl SshFormNav {
    pub(super) fn new(
        auth_method: SshAuthSelection,
        editing_id: Option<Uuid>,
        host_key_trust_visible: bool,
        host_key_count: usize,
        field: SshFormField,
    ) -> Self {
        Self {
            auth_method,
            editing_id,
            host_key_trust_visible,
            host_key_count,
            nav: FormGridNav::new(field),
        }
    }

    pub(super) fn field(&self) -> SshFormField {
        self.nav.focused
    }

    #[cfg(test)]
    pub(super) fn set_field(&mut self, field: SshFormField) {
        self.nav.focused = field;
    }

    pub(super) fn form_rows(&self) -> Vec<Vec<SshFormField>> {
        let mut rows = vec![
            vec![SshFormField::Name],
            vec![SshFormField::SshConfigHost],
            vec![SshFormField::Host, SshFormField::Port],
            vec![SshFormField::User],
            vec![SshFormField::AuthPrivateKey, SshFormField::AuthPassword],
        ];

        match self.auth_method {
            SshAuthSelection::PrivateKey => {
                rows.push(vec![SshFormField::KeyPath, SshFormField::KeyBrowse]);
                rows.push(vec![SshFormField::Passphrase, SshFormField::SaveSecret]);
            }
            SshAuthSelection::Password => {
                rows.push(vec![SshFormField::Password, SshFormField::SaveSecret]);
            }
        }

        if self.host_key_trust_visible {
            rows.push(vec![SshFormField::TrustButton]);
        }
        for index in 0..self.host_key_count {
            rows.push(vec![SshFormField::HostKeyRemove(index)]);
        }

        if self.editing_id.is_some() {
            rows.push(vec![
                SshFormField::ExportButton,
                SshFormField::DeleteButton,
                SshFormField::TestButton,
                SshFormField::SaveButton,
            ]);
        } else {
            rows.push(vec![SshFormField::TestButton, SshFormField::SaveButton]);
        }

        rows
    }

    pub(super) fn validate_field(&mut self) {
        let fallback = match self.auth_method {
            SshAuthSelection::PrivateKey => SshFormField::KeyPath,
            SshAuthSelection::Password => SshFormField::Password,
        };
        let rows = self.form_rows();
        self.nav.validate(&rows, fallback);
    }

    #[cfg(test)]
    pub(super) fn move_down(&mut self) {
        let rows = self.form_rows();
        self.nav.move_down(&rows);
    }

    #[cfg(test)]
    pub(super) fn move_right(&mut self) {
        let rows = self.form_rows();
        self.nav.move_right(&rows);
    }

    #[cfg(test)]
    pub(super) fn move_first(&mut self) {
        let rows = self.form_rows();
        self.nav.move_first(&rows);
    }

    #[cfg(test)]
    pub(super) fn move_last(&mut self) {
        let rows = self.form_rows();
        self.nav.move_last(&rows);
    }

    pub(super) fn is_input_field(field: SshFormField) -> bool {
        matches!(
            field,
            SshFormField::Name
                | SshFormField::Host
                | SshFormField::Port
                | SshFormField::User
                | SshFormField::KeyPath
                | SshFormField::Passphrase
                | SshFormField::Password
        )
    }
}

impl SshTunnelsSection {
    pub(super) fn clear_form(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        // Results of tasks the previous form started no longer belong to it.
        self.ssh_form_revision += 1;
        self.editing_tunnel_id = None;
        self.ssh_auth_method = SshAuthSelection::PrivateKey;
        self.form_save_secret = true;
        self.show_ssh_passphrase = false;
        self.show_ssh_password = false;
        self.ssh_focus = SshFocus::Form;
        self.ssh_form_field = SshFormField::Name;
        self.ssh_editing_field = false;
        self.ssh_test_status = SshTestStatus::None;
        self.ssh_test_error = None;
        self.ssh_host_key_refusal = None;
        self.ssh_manual_backup = None;
        self.pending_ssh_config_host_index = None;
        self.ssh_host_picker
            .update(cx, |picker, cx| picker.set_selected_alias(None, cx));

        self.input_tunnel_name
            .update(cx, |s, cx| s.set_value("", window, cx));
        self.input_ssh_host
            .update(cx, |s, cx| s.set_value("", window, cx));
        self.input_ssh_port
            .update(cx, |s, cx| s.set_value("22", window, cx));
        self.input_ssh_user
            .update(cx, |s, cx| s.set_value("", window, cx));
        self.input_ssh_key_path
            .update(cx, |s, cx| s.set_value("", window, cx));
        self.input_ssh_key_passphrase
            .update(cx, |s, cx| s.set_value("", window, cx));
        self.input_ssh_password
            .update(cx, |s, cx| s.set_value("", window, cx));

        cx.notify();
    }

    pub(super) fn edit_tunnel(
        &mut self,
        tunnel: &SshTunnelProfile,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        // Results of tasks the previous profile started no longer belong to
        // the form its fields are about to replace.
        self.ssh_form_revision += 1;
        self.editing_tunnel_id = Some(tunnel.id);
        self.ssh_form_field = SshFormField::Name;
        self.ssh_editing_field = false;
        self.ssh_test_status = SshTestStatus::None;
        self.ssh_test_error = None;
        self.ssh_host_key_refusal = None;
        self.ssh_manual_backup = None;

        self.input_tunnel_name
            .update(cx, |s, cx| s.set_value(&tunnel.name, window, cx));
        self.input_ssh_host
            .update(cx, |s, cx| s.set_value(&tunnel.config.host, window, cx));
        self.input_ssh_port.update(cx, |s, cx| {
            s.set_value(tunnel.config.port.to_string(), window, cx)
        });
        self.input_ssh_user
            .update(cx, |s, cx| s.set_value(&tunnel.config.user, window, cx));

        self.input_ssh_key_path
            .update(cx, |s, cx| s.set_value("", window, cx));
        self.input_ssh_key_passphrase
            .update(cx, |s, cx| s.set_value("", window, cx));
        self.input_ssh_password
            .update(cx, |s, cx| s.set_value("", window, cx));

        match &tunnel.config.auth_method {
            SshAuthMethod::PrivateKey { key_path } => {
                self.ssh_auth_method = SshAuthSelection::PrivateKey;
                let path_str = key_path
                    .as_ref()
                    .map(|p| p.to_string_lossy().to_string())
                    .unwrap_or_default();
                self.input_ssh_key_path
                    .update(cx, |s, cx| s.set_value(&path_str, window, cx));

                if let Some(secret) = self.app_state.read(cx).get_ssh_tunnel_secret(tunnel) {
                    let secret = secret.expose_secret().to_string();
                    self.input_ssh_key_passphrase
                        .update(cx, |s, cx| s.set_value(secret, window, cx));
                }
            }
            SshAuthMethod::Password => {
                self.ssh_auth_method = SshAuthSelection::Password;
                if let Some(secret) = self.app_state.read(cx).get_ssh_tunnel_secret(tunnel) {
                    let secret = secret.expose_secret().to_string();
                    self.input_ssh_password
                        .update(cx, |s, cx| s.set_value(secret, window, cx));
                }
            }
        }

        self.form_save_secret = tunnel.save_secret;

        let saved_alias = tunnel.config.ssh_config_host.clone();
        if saved_alias.is_some() {
            // While an alias is active the manual fields must not present a
            // value that is not the target: they stay cleared and disabled
            // (A7) and the resolved target shows next to the picker.
            self.input_ssh_host
                .update(cx, |s, cx| s.set_value("", window, cx));
            self.input_ssh_port
                .update(cx, |s, cx| s.set_value("", window, cx));
            self.input_ssh_user
                .update(cx, |s, cx| s.set_value("", window, cx));
        }
        self.ssh_host_picker.update(cx, |picker, cx| {
            picker.set_selected_alias(saved_alias.as_deref(), cx)
        });

        cx.notify();
    }

    /// Maps a dropdown selection to the form: index 0 is the manual entry,
    /// any other index stores its alias.
    pub(super) fn apply_ssh_config_host_index(
        &mut self,
        index: usize,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let alias = self.ssh_host_picker.read(cx).alias_at(index);
        self.set_ssh_config_host(alias.as_deref(), window, cx);
    }

    /// Applies an SSH config host selection to the form. Picking an alias
    /// keeps what the user had typed and clears the manual fields (A7);
    /// choosing the manual entry restores them exactly.
    pub(super) fn set_ssh_config_host(
        &mut self,
        alias: Option<&str>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let was_active = self.ssh_host_picker.read(cx).selected_alias().is_some();
        let is_active = alias.is_some();

        if is_active && !was_active {
            self.ssh_manual_backup = Some(SshManualValues {
                host: self.input_ssh_host.read(cx).value().to_string(),
                port: self.input_ssh_port.read(cx).value().to_string(),
                user: self.input_ssh_user.read(cx).value().to_string(),
            });
        }

        if is_active {
            self.input_ssh_host
                .update(cx, |s, cx| s.set_value("", window, cx));
            self.input_ssh_port
                .update(cx, |s, cx| s.set_value("", window, cx));
            self.input_ssh_user
                .update(cx, |s, cx| s.set_value("", window, cx));
        } else if was_active {
            let backup = self.ssh_manual_backup.take().unwrap_or(SshManualValues {
                host: String::new(),
                port: "22".to_string(),
                user: String::new(),
            });
            self.input_ssh_host
                .update(cx, |s, cx| s.set_value(backup.host, window, cx));
            self.input_ssh_port
                .update(cx, |s, cx| s.set_value(backup.port, window, cx));
            self.input_ssh_user
                .update(cx, |s, cx| s.set_value(backup.user, window, cx));
        }

        self.ssh_host_picker
            .update(cx, |picker, cx| picker.set_selected_alias(alias, cx));
        cx.notify();
    }

    pub(super) fn save_tunnel(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let name = self.input_tunnel_name.read(cx).value().trim().to_string();
        if name.is_empty() {
            return;
        }

        let host = self.input_ssh_host.read(cx).value().trim().to_string();
        let port_str = self.input_ssh_port.read(cx).value().trim().to_string();
        let user = self.input_ssh_user.read(cx).value().trim().to_string();
        let key_path_str = self.input_ssh_key_path.read(cx).value().trim().to_string();
        let passphrase = self.input_ssh_key_passphrase.read(cx).value().to_string();
        let password = self.input_ssh_password.read(cx).value().to_string();
        let ssh_config_host = self
            .ssh_host_picker
            .read(cx)
            .selected_alias()
            .map(str::to_string);

        let config = ssh_shared::build_ssh_config_with_alias(
            &host,
            &port_str,
            &user,
            self.ssh_auth_method,
            &key_path_str,
            ssh_config_host.as_deref(),
        );

        let secret = ssh_shared::get_ssh_secret(self.ssh_auth_method, &passphrase, &password)
            .unwrap_or_default();

        let tunnel = SshTunnelProfile {
            id: self.editing_tunnel_id.unwrap_or_else(Uuid::new_v4),
            name,
            config,
            save_secret: self.form_save_secret,
        };

        let is_edit = self.editing_tunnel_id.is_some();

        self.app_state.update(cx, |state, cx| {
            if tunnel.save_secret && !secret.is_empty() {
                state.save_ssh_tunnel_secret(&tunnel, &SecretString::from(secret.clone()));
            }

            if is_edit {
                state.update_ssh_tunnel(tunnel.clone());
            } else {
                state.add_ssh_tunnel(tunnel.clone());
            }

            cx.emit(AppStateChanged);
        });

        self.ssh_selected_idx = self
            .app_state
            .read(cx)
            .ssh_tunnels()
            .iter()
            .position(|candidate| candidate.id == tunnel.id);

        self.clear_form(window, cx);
    }

    /// The tunnel config and secret the form currently describes, shared by
    /// the test and trust actions so both dial what the form shows.
    fn form_ssh_config(&self, cx: &App) -> (dbflux_core::SshTunnelConfig, Option<String>) {
        let host = self.input_ssh_host.read(cx).value().trim().to_string();
        let port_str = self.input_ssh_port.read(cx).value().trim().to_string();
        let user = self.input_ssh_user.read(cx).value().trim().to_string();
        let key_path_str = self.input_ssh_key_path.read(cx).value().trim().to_string();
        let passphrase = self.input_ssh_key_passphrase.read(cx).value().to_string();
        let password = self.input_ssh_password.read(cx).value().to_string();
        let ssh_config_host = self
            .ssh_host_picker
            .read(cx)
            .selected_alias()
            .map(str::to_string);

        let config = ssh_shared::build_ssh_config_with_alias(
            &host,
            &port_str,
            &user,
            self.ssh_auth_method,
            &key_path_str,
            ssh_config_host.as_deref(),
        );
        let secret = ssh_shared::get_ssh_secret(self.ssh_auth_method, &passphrase, &password);
        (config, secret)
    }

    pub(super) fn test_ssh_tunnel(&mut self, cx: &mut Context<Self>) {
        // With an alias the alias is the only source of the target (A7);
        // the manual host and user stay empty and are not required.
        if self.ssh_host_picker.read(cx).selected_alias().is_none()
            && (self.input_ssh_host.read(cx).value().trim().is_empty()
                || self.input_ssh_user.read(cx).value().trim().is_empty())
        {
            self.ssh_test_status = SshTestStatus::Failed;
            self.ssh_test_error = Some(dbflux_i18n::t!(
                "settings.ssh_tunnels.error.host_and_user_required"
            ));
            cx.notify();
            return;
        }

        let (config, secret) = self.form_ssh_config(cx);

        self.leave_trust_row();
        self.ssh_test_status = SshTestStatus::Testing;
        self.ssh_test_error = None;
        self.ssh_host_key_refusal = None;
        cx.notify();

        let this = cx.entity().clone();
        let revision = self.ssh_form_revision;

        let task = cx
            .background_executor()
            .spawn(async move { dbflux_ssh::test_tunnel_connection(&config, secret.as_deref()) });

        cx.spawn(async move |_this, cx| {
            let outcome = task.await;

            cx.update(|cx| {
                this.update(cx, |this, cx| {
                    // A profile opened or an edit made while the dial ran
                    // invalidates the result: it belongs to a form the user
                    // is no longer looking at.
                    if revision == this.ssh_form_revision {
                        this.apply_test_outcome(outcome, cx);
                    }
                    cx.notify();
                });
            });
        })
        .detach();
    }

    /// The Trust row only exists while the unknown-host banner shows. Every
    /// state that hides it must also move a cursor resting on it — arrows
    /// cannot navigate from a row that no longer renders. Test is the
    /// natural landing: the action that produces a fresh fingerprint.
    fn leave_trust_row(&mut self) {
        if self.ssh_form_field == SshFormField::TrustButton {
            self.ssh_form_field = SshFormField::TestButton;
        }
    }

    /// Applies a test outcome to the banner state, carrying the fingerprints
    /// the host-key refusals show.
    fn apply_test_outcome(&mut self, outcome: dbflux_ssh::SshTestOutcome, cx: &mut Context<Self>) {
        use dbflux_ssh::SshTestOutcome;

        match outcome {
            SshTestOutcome::Connected => {
                self.leave_trust_row();
                self.ssh_test_status = SshTestStatus::Success;
                self.ssh_test_error = None;
                self.ssh_host_key_refusal = None;
            }
            SshTestOutcome::UnknownHostKey {
                host,
                port,
                presented,
            } => {
                self.ssh_test_status = SshTestStatus::UnknownHostKey;
                self.ssh_test_error = None;
                self.ssh_host_key_refusal = Some(SshHostKeyRefusal {
                    host,
                    port,
                    recorded: None,
                    presented,
                });
            }
            SshTestOutcome::ChangedHostKey {
                host,
                port,
                recorded,
                presented,
            } => {
                self.leave_trust_row();
                self.ssh_test_status = SshTestStatus::ChangedHostKey;
                self.ssh_test_error = None;
                self.ssh_host_key_refusal = Some(SshHostKeyRefusal {
                    host,
                    port,
                    recorded: Some(recorded),
                    presented,
                });
            }
            SshTestOutcome::Failed(message) => {
                self.leave_trust_row();
                self.ssh_test_status = SshTestStatus::Failed;
                self.ssh_test_error = Some(message.clone());
                self.ssh_host_key_refusal = None;

                // The banner keeps the detail; the shared error record and
                // status-bar badge come from the centralized seam.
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
    /// show-then-pin flow). On success the recorded-keys group refreshes and
    /// the test runs again to prove the tunnel now connects; on failure the
    /// banner says why and the host stays untrusted.
    pub(super) fn trust_ssh_host_key(&mut self, cx: &mut Context<Self>) {
        let Some(refusal) = self.ssh_host_key_refusal.clone() else {
            return;
        };
        if self.ssh_test_status != SshTestStatus::UnknownHostKey {
            return;
        }

        let (config, _secret) = self.form_ssh_config(cx);
        let shown = refusal.presented.clone();

        self.leave_trust_row();
        self.ssh_test_status = SshTestStatus::Testing;
        self.ssh_test_error = None;
        cx.notify();

        let this = cx.entity().clone();
        let revision = self.ssh_form_revision;

        let task = cx
            .background_executor()
            .spawn(async move { dbflux_ssh::trust_presented_host_key(&config, &shown) });

        cx.spawn(async move |_this, cx| {
            let result = task.await;

            cx.update(|cx| {
                this.update(cx, |this, cx| {
                    let form_is_current = revision == this.ssh_form_revision;
                    match result {
                        Ok(_enrolled) => {
                            // The enrollment committed to the shared store,
                            // so the group refreshes whatever form shows; the
                            // banner and retest belong to the form that
                            // started the trust.
                            this.refresh_host_keys(cx);
                            if form_is_current {
                                this.test_ssh_tunnel(cx);
                            }
                        }
                        Err(error) => {
                            if form_is_current {
                                this.leave_trust_row();
                                this.ssh_test_status = SshTestStatus::TrustFailed;
                                this.ssh_test_error = Some(error.to_string());

                                report_error(
                                    UserFacingError::new(
                                        ErrorKind::Network,
                                        dbflux_i18n::t!(
                                            "settings.ssh_tunnels.host_key.trust_failed",
                                            error = error.to_string()
                                        ),
                                    ),
                                    cx,
                                );
                            }
                        }
                    }
                    cx.notify();
                });
            });
        })
        .detach();
    }

    /// Removes the recorded host key of `host:port`, through the store the
    /// group reads; the group refreshes from the store afterwards.
    pub(super) fn remove_ssh_host_key(&mut self, host: &str, port: u16, cx: &mut Context<Self>) {
        // No test may write the user's known-hosts store (S7): removal only
        // runs against an injected fixture path under cfg(test).
        #[cfg(test)]
        if self.ssh_known_hosts_path.is_none() {
            return;
        }

        let store_path = self.ssh_known_hosts_path.clone();
        let host = host.to_string();

        let this = cx.entity().clone();
        let task = cx.background_executor().spawn(async move {
            match &store_path {
                Some(path) => dbflux_ssh::remove_recorded_host_key_in(path, &host, port),
                None => dbflux_ssh::remove_recorded_host_key(&host, port),
            }
        });

        cx.spawn(async move |_this, cx| {
            let result = task.await;

            cx.update(|cx| {
                this.update(cx, |this, cx| {
                    match result {
                        Ok(_removed) => this.refresh_host_keys(cx),
                        Err(error) => {
                            report_error(
                                UserFacingError::new(
                                    ErrorKind::Storage,
                                    dbflux_i18n::t!(
                                        "settings.ssh_tunnels.host_keys.remove_failed",
                                        error = error.to_string()
                                    ),
                                ),
                                cx,
                            );
                            this.ssh_host_keys_error = Some(dbflux_i18n::t!(
                                "settings.ssh_tunnels.host_keys.remove_failed",
                                error = error.to_string()
                            ));
                        }
                    }
                    cx.notify();
                });
            });
        })
        .detach();
    }

    /// Removes the recorded host key the removal cursor points at. The
    /// cursor's target is bound to the key's `(host, port)` identity, so a
    /// list refresh between two presses cannot redirect the second removal
    /// to the key that shifted into the row.
    pub(super) fn remove_cursor_host_key(&mut self, cx: &mut Context<Self>) {
        if self.ssh_host_key_target.is_none() {
            self.sync_host_key_cursor_target();
        }
        if let Some((host, port)) = self.ssh_host_key_target.clone() {
            self.remove_ssh_host_key(&host, port, cx);
        }
    }

    /// Re-resolves the removal cursor's target from the current list, after
    /// the cursor lands on (or leaves) a Remove row.
    pub(super) fn sync_host_key_cursor_target(&mut self) {
        self.ssh_host_key_target = match self.ssh_form_field {
            SshFormField::HostKeyRemove(index) => self
                .ssh_host_keys
                .get(index)
                .map(|key| (key.host.clone(), key.port)),
            _ => None,
        };
    }

    /// After a refresh re-orders the recorded keys: keeps the removal cursor
    /// on the key it pointed at, and moves it to Test — a control that
    /// deletes nothing — when that key is gone.
    fn reconcile_host_key_cursor(&mut self) {
        if !matches!(self.ssh_form_field, SshFormField::HostKeyRemove(_)) {
            return;
        }

        let Some((host, port)) = self.ssh_host_key_target.clone() else {
            self.ssh_form_field = SshFormField::TestButton;
            return;
        };

        match self
            .ssh_host_keys
            .iter()
            .position(|key| key.host == host && key.port == port)
        {
            Some(index) => self.ssh_form_field = SshFormField::HostKeyRemove(index),
            None => {
                self.ssh_form_field = SshFormField::TestButton;
                self.ssh_host_key_target = None;
            }
        }
    }

    /// Reloads the recorded host keys off the foreground thread. Production
    /// reads the user's known-hosts store; under cfg(test) only an injected
    /// fixture path loads, so no test reads the user's data directory (S7,
    /// like `SshHostPicker::load_default`).
    ///
    /// Each refresh carries an increasing request number, and a completion
    /// applies only when it is still the newest request: a refresh that
    /// started before a removal must not overwrite the list a later refresh
    /// already updated.
    pub(super) fn refresh_host_keys(&mut self, cx: &mut Context<Self>) {
        let store_path = self.ssh_known_hosts_path.clone();
        #[cfg(test)]
        let store_path = match store_path {
            Some(path) => Some(path),
            None => return,
        };

        self.ssh_host_keys_request += 1;
        let request = self.ssh_host_keys_request;

        let task = cx.background_executor().spawn(async move {
            match &store_path {
                Some(path) => dbflux_ssh::list_recorded_host_keys_in(path),
                None => dbflux_ssh::list_recorded_host_keys(),
            }
        });

        cx.spawn(async move |this, cx| {
            let result = task.await;

            this.update(cx, |section, cx| {
                section.apply_host_keys_result(request, result);
                cx.notify();
            })
            .log_err();
        })
        .detach();
    }

    /// Applies a recorded-host-keys refresh result — unless a newer refresh
    /// has already been requested, in which case this completion is stale.
    fn apply_host_keys_result(
        &mut self,
        request: u64,
        result: Result<Vec<RecordedHostKey>, dbflux_core::DbError>,
    ) {
        if request != self.ssh_host_keys_request {
            return;
        }

        match result {
            Ok(keys) => {
                self.ssh_host_keys = keys;
                self.ssh_host_keys_error = None;
            }
            Err(error) => {
                self.ssh_host_keys_error = Some(dbflux_i18n::t!(
                    "settings.ssh_tunnels.host_keys.load_failed",
                    error = error.to_string()
                ));
            }
        }
        self.reconcile_host_key_cursor();
    }

    /// Points the recorded-host-keys group at `known_hosts` instead of the
    /// user's data directory, and loads it. Test seam for fixtures (S7);
    /// production always reads the real store.
    #[cfg(test)]
    pub(super) fn use_host_key_store(&mut self, known_hosts: PathBuf, cx: &mut Context<Self>) {
        self.ssh_known_hosts_path = Some(known_hosts);
        self.refresh_host_keys(cx);
    }

    pub(super) fn request_delete_tunnel(&mut self, tunnel_id: Uuid, cx: &mut Context<Self>) {
        self.pending_delete_tunnel_id = Some(tunnel_id);
        cx.notify();
    }

    pub(super) fn confirm_delete_tunnel(&mut self, cx: &mut Context<Self>) {
        let Some(tunnel_id) = self.pending_delete_tunnel_id.take() else {
            return;
        };

        let deleted_idx = self.app_state.update(cx, |state, cx| {
            let idx = state.ssh_tunnels().iter().position(|t| t.id == tunnel_id);
            if let Some(index) = idx {
                state.remove_ssh_tunnel(index);
            }
            cx.emit(AppStateChanged);
            idx
        });

        if self.editing_tunnel_id == Some(tunnel_id) {
            self.editing_tunnel_id = None;
        }

        if let Some(deleted_idx) = deleted_idx {
            let new_count = self.ssh_tunnel_count(cx);
            if new_count == 0 {
                self.ssh_selected_idx = None;
            } else if let Some(selected_idx) = self.ssh_selected_idx {
                if selected_idx >= new_count {
                    self.ssh_selected_idx = Some(new_count - 1);
                } else if selected_idx > deleted_idx {
                    self.ssh_selected_idx = Some(selected_idx - 1);
                }
            }
        }

        cx.notify();
    }

    pub(super) fn cancel_delete_tunnel(&mut self, cx: &mut Context<Self>) {
        self.pending_delete_tunnel_id = None;
        cx.notify();
    }

    pub(super) fn browse_ssh_key(&mut self, _window: &mut Window, cx: &mut Context<Self>) {
        crate::connection_manager::browse_ssh_key_into(cx, |this, path| {
            this.pending_ssh_key_path = Some(path);
        });
    }

    pub(super) fn ssh_tunnel_count(&self, cx: &App) -> usize {
        self.app_state.read(cx).ssh_tunnels().len()
    }

    pub(super) fn has_unsaved_ssh_changes(&self, cx: &App) -> bool {
        if let Some(id) = self.editing_tunnel_id {
            let tunnels = self.app_state.read(cx).ssh_tunnels().to_vec();
            let Some(saved) = tunnels.iter().find(|tunnel| tunnel.id == id) else {
                return true;
            };

            let name = self.input_tunnel_name.read(cx).value().trim().to_string();
            let host = self.input_ssh_host.read(cx).value().trim().to_string();
            let port_str = self.input_ssh_port.read(cx).value().trim().to_string();
            let user = self.input_ssh_user.read(cx).value().trim().to_string();

            if name != saved.name || self.form_save_secret != saved.save_secret {
                return true;
            }

            // With an alias the manual host/port/user inputs are cleared
            // and disabled, so only the alias itself is compared (A7).
            let form_alias = self
                .ssh_host_picker
                .read(cx)
                .selected_alias()
                .map(str::to_string);
            if form_alias != saved.config.ssh_config_host {
                return true;
            }
            if form_alias.is_none()
                && (host != saved.config.host
                    || port_str != saved.config.port.to_string()
                    || user != saved.config.user)
            {
                return true;
            }

            match (&self.ssh_auth_method, &saved.config.auth_method) {
                (SshAuthSelection::PrivateKey, SshAuthMethod::PrivateKey { key_path }) => {
                    let form_key_path = self.input_ssh_key_path.read(cx).value().trim().to_string();
                    let saved_key_path = key_path
                        .as_ref()
                        .map(|path| path.to_string_lossy().to_string())
                        .unwrap_or_default();

                    if form_key_path != saved_key_path {
                        return true;
                    }

                    let saved_secret = self
                        .app_state
                        .read(cx)
                        .get_ssh_tunnel_secret(saved)
                        .map(|secret| secret.expose_secret().to_string())
                        .unwrap_or_default();

                    self.input_ssh_key_passphrase.read(cx).value() != saved_secret
                }
                (SshAuthSelection::Password, SshAuthMethod::Password) => {
                    let saved_secret = self
                        .app_state
                        .read(cx)
                        .get_ssh_tunnel_secret(saved)
                        .map(|secret| secret.expose_secret().to_string())
                        .unwrap_or_default();

                    self.input_ssh_password.read(cx).value() != saved_secret
                }
                _ => true,
            }
        } else {
            let port_is_default = self.input_ssh_port.read(cx).value().trim() == "22";

            !self.input_tunnel_name.read(cx).value().trim().is_empty()
                || !self.input_ssh_host.read(cx).value().trim().is_empty()
                || !port_is_default
                || !self.input_ssh_user.read(cx).value().trim().is_empty()
                || !self.input_ssh_key_path.read(cx).value().trim().is_empty()
                || !self.input_ssh_key_passphrase.read(cx).value().is_empty()
                || !self.input_ssh_password.read(cx).value().is_empty()
                || self.ssh_auth_method != SshAuthSelection::PrivateKey
                || !self.form_save_secret
                || self.ssh_host_picker.read(cx).selected_alias().is_some()
        }
    }

    pub(super) fn handle_key_event(
        &mut self,
        event: &KeyDownEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.pending_delete_tunnel_id.is_some() {
            return;
        }

        if !self.content_focused && !self.ssh_editing_field {
            return;
        }

        if self.handle_editing_keys(event, window, cx) {
            return;
        }

        let chord = key_chord_from_gpui(&event.keystroke);

        match self.ssh_focus {
            SshFocus::ProfileList => match (chord.key.as_str(), chord.modifiers) {
                ("j", modifiers) | ("down", modifiers) if modifiers == Modifiers::none() => {
                    self.ssh_move_next_profile(cx);
                    self.ssh_load_selected_profile(window, cx);
                    cx.notify();
                }
                ("k", modifiers) | ("up", modifiers) if modifiers == Modifiers::none() => {
                    self.ssh_move_prev_profile(cx);
                    self.ssh_load_selected_profile(window, cx);
                    cx.notify();
                }
                ("l", modifiers) | ("right", modifiers) | ("enter", modifiers)
                    if modifiers == Modifiers::none() =>
                {
                    self.ssh_enter_form(window, cx);
                    cx.notify();
                }
                ("d", modifiers) if modifiers == Modifiers::none() => {
                    if let Some(idx) = self.ssh_selected_idx {
                        let tunnels = self.app_state.read(cx).ssh_tunnels().to_vec();
                        if let Some(tunnel) = tunnels.get(idx) {
                            self.request_delete_tunnel(tunnel.id, cx);
                        }
                    }
                }
                ("i", modifiers) if modifiers == Modifiers::none() => {
                    self.request_import(cx);
                }
                ("n", modifiers) if modifiers == Modifiers::none() => {
                    self.ssh_selected_idx = None;
                    self.ssh_load_selected_profile(window, cx);
                    self.ssh_enter_form(window, cx);
                    cx.notify();
                }
                ("g", modifiers) if modifiers == Modifiers::none() => {
                    self.ssh_selected_idx = None;
                    self.ssh_load_selected_profile(window, cx);
                    cx.notify();
                }
                ("G", modifiers) if modifiers == Modifiers::none() => {
                    let count = self.ssh_tunnel_count(cx);
                    if count > 0 {
                        self.ssh_selected_idx = Some(count - 1);
                        self.ssh_load_selected_profile(window, cx);
                    }
                    cx.notify();
                }
                _ => {}
            },
            SshFocus::Form => match (chord.key.as_str(), chord.modifiers) {
                ("escape", modifiers) if modifiers == Modifiers::none() => {
                    self.exit_form(window, cx);
                    cx.notify();
                }
                ("j", modifiers) | ("down", modifiers) if modifiers == Modifiers::none() => {
                    self.move_down();
                    cx.notify();
                }
                ("k", modifiers) | ("up", modifiers) if modifiers == Modifiers::none() => {
                    self.move_up();
                    cx.notify();
                }
                ("h", modifiers) if modifiers == Modifiers::none() => {
                    self.exit_form(window, cx);
                    cx.notify();
                }
                ("left", modifiers) if modifiers == Modifiers::none() => {
                    self.move_left();
                    cx.notify();
                }
                ("l", modifiers) | ("right", modifiers) if modifiers == Modifiers::none() => {
                    self.move_right();
                    cx.notify();
                }
                ("enter", modifiers) if modifiers == Modifiers::none() => {
                    self.activate_current_field(window, cx);
                    cx.notify();
                }
                ("tab", modifiers) if modifiers == Modifiers::none() => {
                    self.tab_next();
                    cx.notify();
                }
                ("tab", modifiers) if modifiers == Modifiers::shift() => {
                    self.tab_prev();
                    cx.notify();
                }
                // D removes the recorded host key under the cursor, as the
                // Environments page's D removes a custom environment.
                ("d", modifiers) if modifiers == Modifiers::none() => {
                    if matches!(self.ssh_form_field, SshFormField::HostKeyRemove(_)) {
                        self.remove_cursor_host_key(cx);
                    }
                }
                ("g", modifiers) if modifiers == Modifiers::none() => {
                    self.move_first();
                    cx.notify();
                }
                ("G", modifiers) if modifiers == Modifiers::none() => {
                    self.move_last();
                    cx.notify();
                }
                _ => {}
            },
        }

        // The cursor may have landed on (or left) a Remove row; keep the
        // removal target bound to the key under the cursor.
        self.sync_host_key_cursor_target();
    }

    pub(super) fn sync_from_app_state(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let tunnels = self.app_state.read(cx).ssh_tunnels().to_vec();

        if tunnels.is_empty() {
            self.ssh_selected_idx = None;
            if self.editing_tunnel_id.is_some() && !self.has_unsaved_ssh_changes(cx) {
                self.clear_form(window, cx);
            }
            return;
        }

        if let Some(selected_idx) = self.ssh_selected_idx
            && selected_idx >= tunnels.len()
        {
            self.ssh_selected_idx = Some(tunnels.len() - 1);
        }

        if let Some(tunnel_id) = self.editing_tunnel_id
            && !tunnels.iter().any(|tunnel| tunnel.id == tunnel_id)
            && !self.has_unsaved_ssh_changes(cx)
        {
            self.clear_form(window, cx);
        }
    }

    pub(super) fn edit_tunnel_at_selected_index(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let tunnels = self.app_state.read(cx).ssh_tunnels().to_vec();

        if let Some(idx) = self.ssh_selected_idx
            && let Some(tunnel) = tunnels.get(idx)
        {
            self.edit_tunnel(tunnel, window, cx);
        }
    }

    fn ssh_move_next_profile(&mut self, cx: &App) {
        let count = self.ssh_tunnel_count(cx);
        if count == 0 {
            self.ssh_selected_idx = None;
            return;
        }

        match self.ssh_selected_idx {
            None => self.ssh_selected_idx = Some(0),
            Some(idx) if idx + 1 < count => self.ssh_selected_idx = Some(idx + 1),
            _ => {}
        }
    }

    fn ssh_move_prev_profile(&mut self, cx: &App) {
        let count = self.ssh_tunnel_count(cx);
        if count == 0 {
            self.ssh_selected_idx = None;
            return;
        }

        match self.ssh_selected_idx {
            Some(idx) if idx > 0 => self.ssh_selected_idx = Some(idx - 1),
            Some(0) => self.ssh_selected_idx = None,
            _ => {}
        }
    }

    fn ssh_load_selected_profile(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let tunnels = self.app_state.read(cx).ssh_tunnels().to_vec();

        if let Some(idx) = self.ssh_selected_idx
            && idx >= tunnels.len()
        {
            self.ssh_selected_idx = if tunnels.is_empty() {
                None
            } else {
                Some(tunnels.len() - 1)
            };
        }

        if let Some(idx) = self.ssh_selected_idx
            && let Some(tunnel) = tunnels.get(idx)
        {
            self.edit_tunnel(tunnel, window, cx);
            return;
        }

        self.clear_form(window, cx);
        self.ssh_focus = SshFocus::ProfileList;
    }

    fn ssh_enter_form(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.ssh_focus = SshFocus::Form;
        self.ssh_form_field = SshFormField::Name;
        self.ssh_editing_field = false;

        if self.ssh_selected_idx.is_some() {
            self.ssh_load_selected_profile(window, cx);
        } else {
            self.clear_form(window, cx);
        }
    }

    pub(super) fn validate_ssh_form_field(&mut self) {
        let mut nav = SshFormNav::new(
            self.ssh_auth_method,
            self.editing_tunnel_id,
            self.ssh_test_status == SshTestStatus::UnknownHostKey,
            self.ssh_host_keys.len(),
            self.ssh_form_field,
        );
        nav.validate_field();
        self.ssh_form_field = nav.field();
    }
}

#[cfg(test)]
mod tests {
    use super::SshFormNav;
    use crate::settings::ssh_tunnels_section::SshFocus;
    use crate::settings::ssh_tunnels_section::SshFormField;
    use crate::settings::ssh_tunnels_section::{
        SshHostKeyRefusal, SshTestStatus, SshTunnelsSection,
    };
    use crate::ssh_host_picker::load_ssh_hosts;
    use crate::ssh_shared::SshAuthSelection;
    use dbflux_core::{SshAuthMethod, SshTunnelConfig, SshTunnelProfile};
    use dbflux_storage::bootstrap::StorageRuntime;
    use dbflux_ui_base::AppStateChanged;
    use dbflux_ui_base::AppStateEntity;
    use dbflux_ui_base::keyboard_coverage::FrameCapture;
    use dbflux_ui_base::keymap::init_keymap;
    use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
    use gpui::{
        AppContext as _, Bounds, Entity, KeyDownEvent, Keystroke, Pixels, TestAppContext,
        VisualTestContext, px,
    };
    use std::cell::RefCell;
    use std::path::PathBuf;
    use std::rc::Rc;
    use uuid::Uuid;

    /// A throwaway SSH config directory. Never the real home (S7).
    struct SshConfigFixture(PathBuf);

    impl SshConfigFixture {
        fn new(name: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "dbflux-ssh-tunnels-{name}-{}-{}",
                std::process::id(),
                Uuid::new_v4()
            ));
            std::fs::create_dir_all(&dir).expect("create fixture dir");
            Self(dir)
        }

        fn write_config(&self, text: &str) {
            std::fs::write(self.0.join("config"), text).expect("write fixture config");
        }

        /// The config directory and the home the resolver expands against:
        /// both inside the fixture, so `~` never reaches the real home (S7).
        fn paths(&self) -> (PathBuf, PathBuf) {
            (self.0.clone(), self.0.join("home"))
        }
    }

    impl Drop for SshConfigFixture {
        fn drop(&mut self) {
            if let Err(error) = std::fs::remove_dir_all(&self.0) {
                eprintln!("fixture cleanup failed: {error}");
            }
        }
    }

    /// A settings SSH section with its app state, in a real window. The
    /// body receives the app state, the section and the window.
    fn with_ssh_section_harness<T>(
        cx: &mut TestAppContext,
        body: impl FnOnce(
            &Entity<AppStateEntity>,
            &Entity<SshTunnelsSection>,
            &mut VisualTestContext,
        ) -> T,
    ) -> T {
        cx.update(gpui_component::init);
        cx.update(dbflux_components::theme::init);
        cx.update(init_keymap);
        cx.update(|cx| {
            let host = cx.new(|_| ToastHost::new());
            cx.set_global(ToastGlobal { host });
        });

        let app_state: Entity<AppStateEntity> = cx.update(|cx| {
            cx.new(|_| {
                let runtime = StorageRuntime::in_memory().expect("in-memory storage");
                AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
            })
        });

        let slot: Rc<RefCell<Option<Entity<SshTunnelsSection>>>> = Rc::default();
        let (_, window) = cx.add_window_view({
            let slot = slot.clone();
            let app_state = app_state.clone();
            move |window, cx| {
                let section = cx.new(|cx| SshTunnelsSection::new(app_state, window, cx));
                slot.replace(Some(section.clone()));
                gpui_component::Root::new(section, window, cx)
            }
        });
        window.run_until_parked();

        let section = slot.borrow().clone().expect("the SSH section is built");
        body(&app_state, &section, window)
    }

    /// Loads `fixture`'s hosts into the section's picker and selects the
    /// first host the way the user does: open, highlight, accept — the
    /// dropdown's own event path.
    fn select_first_host_from_fixture(
        section: &Entity<SshTunnelsSection>,
        fixture: &SshConfigFixture,
        window: &mut VisualTestContext,
    ) {
        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                let (config_dir, home) = fixture.paths();
                let snapshot = load_ssh_hosts(&config_dir, &home);
                assert!(snapshot.load_error.is_none());
                section
                    .ssh_host_picker
                    .update(cx, |picker, cx| picker.apply_snapshot(snapshot, cx));
            });
            let dropdown = section.read(cx).ssh_host_picker.read(cx).dropdown().clone();
            dropdown.update(cx, |dropdown, cx| {
                dropdown.open(cx);
                dropdown.select_next_item(cx);
                dropdown.accept_selection(cx);
            });
        });
        window.run_until_parked();

        // The render pass the user sees between actions, which drains the
        // dropdown selection into the form.
        window.update(|window, _| window.refresh());
        window.run_until_parked();
    }

    /// A state sync arrives after the user has picked an alias and must not
    /// discard it: the config the form would save still references the alias
    /// and stores no resolved manual values (the regression behind the empty
    /// `ssh_config_host` row observed in the running app).
    #[gpui::test]
    fn selecting_an_alias_survives_a_state_sync(cx: &mut gpui::TestAppContext) {
        let fixture = SshConfigFixture::new("sync-survives");
        fixture.write_config(
            "Host alpha\n  HostName alpha.example.com\n  User deploy\n  Port 2222\n\nHost *\n  ServerAliveInterval 30\n",
        );
        let result = with_ssh_section_harness(cx, |app_state, section, window| {
            select_first_host_from_fixture(section, &fixture, window);

            window.update(|_, cx| {
                app_state.update(cx, |_, cx| cx.emit(AppStateChanged));
            });
            window.run_until_parked();
            window.update(|window, _| window.refresh());
            window.run_until_parked();

            window.update(|_, cx| {
                section.update(cx, |section, cx| {
                    let host = section.input_ssh_host.read(cx).value().trim().to_string();
                    let port_str = section.input_ssh_port.read(cx).value().trim().to_string();
                    let user = section.input_ssh_user.read(cx).value().trim().to_string();
                    let alias = section
                        .ssh_host_picker
                        .read(cx)
                        .selected_alias()
                        .map(str::to_string);
                    crate::ssh_shared::build_ssh_config_with_alias(
                        &host,
                        &port_str,
                        &user,
                        section.ssh_auth_method,
                        "",
                        alias.as_deref(),
                    )
                })
            })
        });

        let config = result;
        assert_eq!(config.ssh_config_host.as_deref(), Some("alpha"));
        assert_eq!(config.host, "");
        assert_eq!(config.user, "");
        assert_eq!(config.port, 22);
    }

    /// The same ordering with manual values typed first: the sync must not
    /// put the manual host and user back while the unsaved alias is active.
    #[gpui::test]
    fn a_state_sync_does_not_restore_manual_fields_over_an_unsaved_alias(
        cx: &mut gpui::TestAppContext,
    ) {
        let fixture = SshConfigFixture::new("sync-keeps-manual-cleared");
        fixture.write_config(
            "Host alpha\n  HostName alpha.example.com\n  User deploy\n  Port 2222\n\nHost *\n  ServerAliveInterval 30\n",
        );
        let (alias, host, port, user) =
            with_ssh_section_harness(cx, |app_state, section, window| {
                window.update(|window, cx| {
                    section.update(cx, |section, cx| {
                        section.input_ssh_host.update(cx, |state, cx| {
                            state.set_value("manual.example.com", window, cx)
                        });
                        section
                            .input_ssh_port
                            .update(cx, |state, cx| state.set_value("2200", window, cx));
                        section
                            .input_ssh_user
                            .update(cx, |state, cx| state.set_value("manualuser", window, cx));
                    });
                });

                select_first_host_from_fixture(section, &fixture, window);

                window.update(|_, cx| {
                    app_state.update(cx, |_, cx| cx.emit(AppStateChanged));
                });
                window.run_until_parked();
                window.update(|window, _| window.refresh());
                window.run_until_parked();

                window.update(|_, cx| {
                    section.update(cx, |section, cx| {
                        (
                            section
                                .ssh_host_picker
                                .read(cx)
                                .selected_alias()
                                .map(str::to_string),
                            section.input_ssh_host.read(cx).value().to_string(),
                            section.input_ssh_port.read(cx).value().to_string(),
                            section.input_ssh_user.read(cx).value().to_string(),
                        )
                    })
                })
            });

        assert_eq!(alias.as_deref(), Some("alpha"));
        assert_eq!(host, "", "the manual host stays cleared under the alias");
        assert_eq!(port, "", "the manual port stays cleared under the alias");
        assert_eq!(user, "", "the manual user stays cleared under the alias");
    }

    /// Loading a saved tunnel that references an SSH config alias shows the
    /// alias in the picker and is not dirty: the alias and the cleared
    /// manual fields are exactly what the profile stores.
    #[gpui::test]
    fn loading_an_aliased_profile_reports_no_changes(cx: &mut gpui::TestAppContext) {
        with_ssh_section_harness(cx, |app_state, section, window| {
            let tunnel = SshTunnelProfile {
                id: Uuid::new_v4(),
                name: "aliased".to_string(),
                config: SshTunnelConfig {
                    host: String::new(),
                    port: 22,
                    user: String::new(),
                    auth_method: SshAuthMethod::PrivateKey { key_path: None },
                    ssh_config_host: Some("alpha".to_string()),
                },
                save_secret: true,
            };

            let (alias_loaded, not_dirty) = window.update(|window, cx| {
                app_state.update(cx, |state, _| state.add_ssh_tunnel(tunnel.clone()));
                section.update(cx, |section, cx| {
                    section.edit_tunnel(&tunnel, window, cx);
                    (
                        section
                            .ssh_host_picker
                            .read(cx)
                            .selected_alias()
                            .map(str::to_string),
                        !section.has_unsaved_ssh_changes(cx),
                    )
                })
            });

            assert_eq!(
                alias_loaded.as_deref(),
                Some("alpha"),
                "the form shows the loaded alias"
            );
            assert!(not_dirty, "a freshly loaded aliased profile is not dirty");
        });
    }

    fn nav_private_key_new() -> SshFormNav {
        SshFormNav::new(
            SshAuthSelection::PrivateKey,
            None,
            false,
            0,
            SshFormField::Name,
        )
    }

    fn nav_password_new() -> SshFormNav {
        SshFormNav::new(
            SshAuthSelection::Password,
            None,
            false,
            0,
            SshFormField::Name,
        )
    }

    fn nav_private_key_editing() -> SshFormNav {
        SshFormNav::new(
            SshAuthSelection::PrivateKey,
            Some(Uuid::new_v4()),
            false,
            0,
            SshFormField::Name,
        )
    }

    #[test]
    fn form_rows_private_key_includes_key_fields() {
        let nav = nav_private_key_new();
        let rows = nav.form_rows();
        let all_fields: Vec<_> = rows.iter().flatten().collect();
        assert!(all_fields.contains(&&SshFormField::KeyPath));
        assert!(all_fields.contains(&&SshFormField::KeyBrowse));
        assert!(all_fields.contains(&&SshFormField::Passphrase));
        assert!(!all_fields.contains(&&SshFormField::Password));
    }

    #[test]
    fn form_rows_password_includes_password_field() {
        let nav = nav_password_new();
        let rows = nav.form_rows();
        let all_fields: Vec<_> = rows.iter().flatten().collect();
        assert!(all_fields.contains(&&SshFormField::Password));
        assert!(!all_fields.contains(&&SshFormField::KeyPath));
        assert!(!all_fields.contains(&&SshFormField::Passphrase));
    }

    #[test]
    fn form_rows_new_tunnel_no_delete_button() {
        let nav = nav_private_key_new();
        let rows = nav.form_rows();
        let all_fields: Vec<_> = rows.iter().flatten().collect();
        assert!(!all_fields.contains(&&SshFormField::DeleteButton));
        assert!(all_fields.contains(&&SshFormField::TestButton));
        assert!(all_fields.contains(&&SshFormField::SaveButton));
    }

    #[test]
    fn form_rows_editing_has_delete_button() {
        let nav = nav_private_key_editing();
        let rows = nav.form_rows();
        let all_fields: Vec<_> = rows.iter().flatten().collect();
        assert!(all_fields.contains(&&SshFormField::DeleteButton));
        assert!(all_fields.contains(&&SshFormField::TestButton));
        assert!(all_fields.contains(&&SshFormField::SaveButton));
    }

    #[test]
    fn form_rows_editing_has_export_button() {
        let nav = nav_private_key_editing();
        let rows = nav.form_rows();
        let all_fields: Vec<_> = rows.iter().flatten().collect();
        assert!(all_fields.contains(&&SshFormField::ExportButton));
    }

    #[test]
    fn form_rows_new_tunnel_no_export_button() {
        let nav = nav_private_key_new();
        let rows = nav.form_rows();
        let all_fields: Vec<_> = rows.iter().flatten().collect();
        assert!(!all_fields.contains(&&SshFormField::ExportButton));
    }

    #[test]
    fn move_down_from_name_to_config_host_and_to_host() {
        let mut nav = nav_private_key_new();
        nav.set_field(SshFormField::Name);
        nav.move_down();
        assert_eq!(nav.field(), SshFormField::SshConfigHost);
        nav.move_down();
        assert_eq!(nav.field(), SshFormField::Host);
    }

    #[test]
    fn move_right_in_host_row() {
        let mut nav = nav_private_key_new();
        nav.set_field(SshFormField::Host);
        nav.move_right();
        assert_eq!(nav.field(), SshFormField::Port);
        nav.move_right();
        assert_eq!(nav.field(), SshFormField::Port);
    }

    #[test]
    fn validate_resets_orphaned_private_key() {
        let mut nav = SshFormNav::new(
            SshAuthSelection::PrivateKey,
            None,
            false,
            0,
            SshFormField::Password,
        );
        nav.validate_field();
        assert_eq!(nav.field(), SshFormField::KeyPath);
    }

    #[test]
    fn validate_resets_orphaned_password() {
        let mut nav = SshFormNav::new(
            SshAuthSelection::Password,
            None,
            false,
            0,
            SshFormField::KeyPath,
        );
        nav.validate_field();
        assert_eq!(nav.field(), SshFormField::Password);
    }

    #[test]
    fn validate_keeps_valid_field() {
        let mut nav = nav_private_key_new();
        nav.set_field(SshFormField::Host);
        nav.validate_field();
        assert_eq!(nav.field(), SshFormField::Host);
    }

    #[test]
    fn move_first_and_last() {
        let mut nav = nav_private_key_new();
        nav.set_field(SshFormField::User);
        nav.move_first();
        assert_eq!(nav.field(), SshFormField::Name);
        nav.move_last();
        assert_eq!(nav.field(), SshFormField::SaveButton);
    }

    #[test]
    fn is_ssh_input_field_correctness() {
        assert!(SshFormNav::is_input_field(SshFormField::Name));
        assert!(SshFormNav::is_input_field(SshFormField::Host));
        assert!(SshFormNav::is_input_field(SshFormField::Port));
        assert!(SshFormNav::is_input_field(SshFormField::User));
        assert!(SshFormNav::is_input_field(SshFormField::KeyPath));
        assert!(SshFormNav::is_input_field(SshFormField::Passphrase));
        assert!(SshFormNav::is_input_field(SshFormField::Password));

        assert!(!SshFormNav::is_input_field(SshFormField::SshConfigHost));
        assert!(!SshFormNav::is_input_field(SshFormField::AuthPrivateKey));
        assert!(!SshFormNav::is_input_field(SshFormField::AuthPassword));
        assert!(!SshFormNav::is_input_field(SshFormField::KeyBrowse));
        assert!(!SshFormNav::is_input_field(SshFormField::SaveSecret));
        assert!(!SshFormNav::is_input_field(SshFormField::TestButton));
        assert!(!SshFormNav::is_input_field(SshFormField::SaveButton));
        assert!(!SshFormNav::is_input_field(SshFormField::DeleteButton));
        assert!(!SshFormNav::is_input_field(SshFormField::TrustButton));
        assert!(!SshFormNav::is_input_field(SshFormField::HostKeyRemove(0)));
    }

    // ---------------------------------------------------------------------------
    // T5b tests: host-key states, the trust action, and the recorded-keys group
    // ---------------------------------------------------------------------------

    /// The unknown-host state renders the Trust this host action, and the
    /// changed-key state renders none: a changed key is a hard stop, so it must
    /// offer no one-click trust.
    #[gpui::test]
    fn the_unknown_host_state_offers_the_trust_action_and_the_changed_state_offers_none(
        cx: &mut gpui::TestAppContext,
    ) {
        use dbflux_ui_base::keyboard_coverage::FrameCapture;

        let result = with_ssh_section_harness(cx, |_app_state, section, window| {
            let capture = FrameCapture::observe(window);
            let has_trust_button = |window: &mut VisualTestContext| {
                let frame = capture.frame(window);
                frame
                    .nodes()
                    .any(|(_, node)| node.id() == "trust-ssh-host-key")
            };

            // The unknown-host refusal: the banner shows the fingerprint and
            // the trust action.
            window.update(|_, cx| {
                section.update(cx, |section, cx| {
                    section.ssh_test_status = SshTestStatus::UnknownHostKey;
                    section.ssh_host_key_refusal = Some(SshHostKeyRefusal {
                        host: "bastion-lab.example.com".to_string(),
                        port: 22,
                        recorded: None,
                        presented: "SHA256:nK5wR8tY3uJm7xQzP2vBc9dF1hG4eA6sL0oZiXwCqVb".to_string(),
                    });
                    cx.notify();
                })
            });
            window.update(|window, _| window.refresh());
            window.run_until_parked();
            let unknown_has_trust = has_trust_button(window);

            // The changed-key refusal: both fingerprints and no trust action.
            window.update(|_, cx| {
                section.update(cx, |section, cx| {
                    section.ssh_test_status = SshTestStatus::ChangedHostKey;
                    section.ssh_host_key_refusal = Some(SshHostKeyRefusal {
                        host: "bastion.example.com".to_string(),
                        port: 22,
                        recorded: Some(
                            "SHA256:q3n7Wc2vJm8pLxT4bR6sYd1kHf5aEgUoZ9rPiNv0XwQ".to_string(),
                        ),
                        presented: "SHA256:8Yb2sKd0pRzVn6mQf4tLx1uHj7cWgEi3aT9oNs5rBdPk"
                            .to_string(),
                    });
                    cx.notify();
                })
            });
            window.update(|window, _| window.refresh());
            window.run_until_parked();
            let changed_has_trust = has_trust_button(window);

            (unknown_has_trust, changed_has_trust)
        });

        assert!(result.0, "the unknown-host banner offers Trust this host");
        assert!(
            !result.1,
            "the changed-key banner must offer no trust action"
        );
    }

    /// The fingerprint value, bounds and accessible label of one banner
    /// node, read from the frame the harness draws.
    fn host_key_banner_node(
        capture: &FrameCapture,
        window: &mut VisualTestContext,
        id: &str,
    ) -> (String, Bounds<Pixels>, Option<String>) {
        let frame = capture.frame(window);
        let label = dbflux_components::accessibility::accessible_name(&frame, id);
        frame
            .nodes()
            .find(|(_, node)| node.id() == id)
            .map(|(_, node)| (node.content_text().to_owned(), node.bounds(), label))
            .unwrap_or_else(|| panic!("the node {id} exists in the frame"))
    }

    /// Puts the section into a host-key refusal state the way a dial does.
    fn set_host_key_refusal(
        section: &Entity<SshTunnelsSection>,
        window: &mut VisualTestContext,
        status: SshTestStatus,
        refusal: SshHostKeyRefusal,
    ) {
        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                section.ssh_test_status = status;
                section.ssh_host_key_refusal = Some(refusal);
                cx.notify();
            })
        });
        window.update(|window, _| window.refresh());
        window.run_until_parked();
    }

    /// The changed-key banner renders both fingerprints as stacked
    /// full-width rows — never two columns sharing the width, which clips
    /// the value the comparison needs — and offers no trust action.
    #[gpui::test]
    fn the_changed_key_banner_stacks_full_width_fingerprints(cx: &mut gpui::TestAppContext) {
        let recorded = "SHA256:lnBig5qVdZUUI80PEj3eEpSChos8u/GfLDnSsv8ixI0";
        let presented = "SHA256:aPMq8vwaHqi5GvS0glVGVWnWUxJNZfu4NRKbKBfnAoM";

        with_ssh_section_harness(cx, |_app_state, section, window| {
            let capture = FrameCapture::observe(window);
            set_host_key_refusal(
                section,
                window,
                SshTestStatus::ChangedHostKey,
                SshHostKeyRefusal {
                    host: "bastion.example.com".to_string(),
                    port: 22,
                    recorded: Some(recorded.to_string()),
                    presented: presented.to_string(),
                },
            );

            let recorded_node = host_key_banner_node(&capture, window, "ssh-host-key-recorded");
            let presented_node = host_key_banner_node(&capture, window, "ssh-host-key-presented");
            let (recorded_text, recorded_bounds, recorded_label) = recorded_node;
            let (presented_text, presented_bounds, presented_label) = presented_node;

            assert_eq!(
                recorded_text, recorded,
                "the recorded fingerprint must render in full, never an ellipsis"
            );
            assert_eq!(
                presented_text, presented,
                "the presented fingerprint must render in full, never an ellipsis"
            );
            assert_eq!(
                recorded_label.as_deref(),
                Some(recorded),
                "the recorded block's accessible label must be the full fingerprint"
            );
            assert_eq!(
                presented_label.as_deref(),
                Some(presented),
                "the presented block's accessible label must be the full fingerprint"
            );

            assert_eq!(
                recorded_bounds.origin.x, presented_bounds.origin.x,
                "both fingerprint rows start at the banner's left edge"
            );
            assert!(
                presented_bounds.origin.y > recorded_bounds.origin.y,
                "the presented fingerprint renders below the recorded one"
            );
            assert_eq!(
                recorded_bounds.size.width, presented_bounds.size.width,
                "both fingerprint rows span the banner's full width"
            );
        });
    }

    /// The unknown-host banner's single fingerprint renders in full, with
    /// its accessible label carrying the same value.
    #[gpui::test]
    fn the_unknown_host_banner_shows_its_fingerprint_in_full(cx: &mut gpui::TestAppContext) {
        let presented = "SHA256:aPMq8vwaHqi5GvS0glVGVWnWUxJNZfu4NRKbKBfnAoM";

        with_ssh_section_harness(cx, |_app_state, section, window| {
            let capture = FrameCapture::observe(window);
            set_host_key_refusal(
                section,
                window,
                SshTestStatus::UnknownHostKey,
                SshHostKeyRefusal {
                    host: "bastion.example.com".to_string(),
                    port: 22,
                    recorded: None,
                    presented: presented.to_string(),
                },
            );

            let (text, _bounds, label) =
                host_key_banner_node(&capture, window, "ssh-host-key-presented");
            assert_eq!(
                text, presented,
                "the unknown-host banner's fingerprint must render in full"
            );
            assert_eq!(
                label.as_deref(),
                Some(presented),
                "the unknown-host block's accessible label must be the full fingerprint"
            );
        });
    }

    /// A fingerprint longer than the banner can hold on one line (a future
    /// hash format, or a hostile server) wraps onto more lines instead of
    /// clipping: a value the user cannot read in full is useless for the
    /// out-of-band comparison.
    #[gpui::test]
    fn an_over_long_fingerprint_wraps_instead_of_clipping(cx: &mut gpui::TestAppContext) {
        let presented = "SHA256:aPMq8vwaHqi5GvS0glVGVWnWUxJNZfu4NRKbKBfnAoM";
        // Long enough to exceed any window the harness can open, so the
        // block cannot fit it on a single line and must wrap.
        let over_long = format!("SHA256:{}", "a".repeat(600));

        with_ssh_section_harness(cx, |_app_state, section, window| {
            let capture = FrameCapture::observe(window);
            set_host_key_refusal(
                section,
                window,
                SshTestStatus::ChangedHostKey,
                SshHostKeyRefusal {
                    host: "bastion.example.com".to_string(),
                    port: 22,
                    recorded: Some(over_long.clone()),
                    presented: presented.to_string(),
                },
            );

            let (text, bounds, label) =
                host_key_banner_node(&capture, window, "ssh-host-key-recorded");
            assert_eq!(
                text, over_long,
                "an over-long fingerprint must stay complete in the tree"
            );
            assert_eq!(
                label.as_deref(),
                Some(over_long.as_str()),
                "an over-long fingerprint must stay complete in its label"
            );

            set_host_key_refusal(
                section,
                window,
                SshTestStatus::ChangedHostKey,
                SshHostKeyRefusal {
                    host: "bastion.example.com".to_string(),
                    port: 22,
                    recorded: Some(presented.to_string()),
                    presented: presented.to_string(),
                },
            );
            let (_, one_line_bounds, _) =
                host_key_banner_node(&capture, window, "ssh-host-key-recorded");

            assert!(
                bounds.size.height > one_line_bounds.size.height + px(10.),
                "an over-long fingerprint must wrap onto more lines, not clip: \
                 one line is {:?} tall, the wrapped block is {:?}",
                one_line_bounds.size.height,
                bounds.size.height
            );
        });
    }

    /// A scratch known-hosts file the section reads its recorded keys from, so
    /// no test touches the user's data directory (S7).
    struct HostKeyStoreFixture(PathBuf);

    impl HostKeyStoreFixture {
        fn new(entries: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "dbflux-ssh-host-keys-ui-{}-{}",
                std::process::id(),
                Uuid::new_v4()
            ));
            std::fs::create_dir_all(&dir).expect("create fixture dir");
            let store = dir.join("ssh_known_hosts");
            std::fs::write(&store, entries).expect("write fixture store");
            Self(dir)
        }

        fn store(&self) -> PathBuf {
            self.0.join("ssh_known_hosts")
        }

        fn content(&self) -> String {
            std::fs::read_to_string(self.store()).unwrap_or_default()
        }
    }

    impl Drop for HostKeyStoreFixture {
        fn drop(&mut self) {
            if let Err(error) = std::fs::remove_dir_all(&self.0) {
                eprintln!("fixture cleanup failed: {error}");
            }
        }
    }

    /// The recorded-host-keys group lists the store's keys, and Remove deletes
    /// exactly the named entry from the store the group reads.
    #[gpui::test]
    fn the_recorded_keys_group_removes_a_key_from_the_store(cx: &mut gpui::TestAppContext) {
        let fixture = HostKeyStoreFixture::new(
            "alpha.internal\t22\tSHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n\
         omega.internal\t2222\tSHA256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n",
        );

        with_ssh_section_harness(cx, |_app_state, section, window| {
            let store = fixture.store();
            window.update(|_, cx| {
                section.update(cx, |section, cx| section.use_host_key_store(store, cx));
            });
            window.run_until_parked();

            let listed = window
                .update(|_, cx| section.update(cx, |section, _| section.ssh_host_keys.clone()));
            assert_eq!(
                listed
                    .iter()
                    .map(|key| key.host.as_str())
                    .collect::<Vec<_>>(),
                ["alpha.internal", "omega.internal"],
                "the group lists the store's keys in order"
            );

            window.update(|_, cx| {
                section.update(cx, |section, cx| {
                    section.remove_ssh_host_key("alpha.internal", 22, cx);
                });
            });
            window.run_until_parked();
            window.update(|window, _| window.refresh());
            window.run_until_parked();

            let listed = window
                .update(|_, cx| section.update(cx, |section, _| section.ssh_host_keys.clone()));
            assert_eq!(
                listed
                    .iter()
                    .map(|key| key.host.as_str())
                    .collect::<Vec<_>>(),
                ["omega.internal"],
                "only the removed key is gone from the group"
            );

            let content = fixture.content();
            assert!(
                !content.contains("alpha.internal"),
                "the removal reached the store: {content}"
            );
            assert!(
                content.contains("omega.internal\t2222"),
                "the other entry stays: {content}"
            );
        });
    }

    /// Presses the form's Remove-host-key key the way the keyboard handler
    /// receives it.
    fn press_remove_key(window: &mut VisualTestContext, section: &Entity<SshTunnelsSection>) {
        window.update(|window, cx| {
            section.update(cx, |section, cx| {
                section.handle_key_event(
                    &KeyDownEvent {
                        keystroke: Keystroke::parse("d").expect("valid keystroke"),
                        is_held: false,
                        prefer_character_input: false,
                    },
                    window,
                    cx,
                );
            })
        });
    }

    /// Gives the form the keyboard focus state the handlers expect.
    fn focus_form(section: &Entity<SshTunnelsSection>, window: &mut VisualTestContext) {
        window.update(|_, cx| {
            section.update(cx, |section, _| {
                section.ssh_focus = SshFocus::Form;
                section.content_focused = true;
            })
        });
    }

    /// A dead endpoint (connection refused before any handshake or store
    /// write) for tests that need a failing dial.
    fn set_dead_endpoint(section: &Entity<SshTunnelsSection>, window: &mut VisualTestContext) {
        focus_form(section, window);
        window.update(|window, cx| {
            section.update(cx, |section, cx| {
                section
                    .input_ssh_host
                    .update(cx, |s, cx| s.set_value("127.0.0.1", window, cx));
                section
                    .input_ssh_port
                    .update(cx, |s, cx| s.set_value("1", window, cx));
                section
                    .input_ssh_user
                    .update(cx, |s, cx| s.set_value("user", window, cx));
            })
        });
    }

    /// When trusting fails, the Trust row disappears with the banner. The
    /// ring cursor must move to Test — the action that produces a fresh
    /// fingerprint — because a cursor left on the removed row breaks arrow
    /// navigation (up and down find no current row).
    #[gpui::test]
    fn a_failed_trust_moves_the_cursor_off_the_removed_trust_row(cx: &mut gpui::TestAppContext) {
        with_ssh_section_harness(cx, |_app_state, section, window| {
            set_dead_endpoint(section, window);
            window.update(|_, cx| {
                section.update(cx, |section, cx| {
                    section.ssh_test_status = SshTestStatus::UnknownHostKey;
                    section.ssh_host_key_refusal = Some(SshHostKeyRefusal {
                        host: "127.0.0.1".to_string(),
                        port: 1,
                        recorded: None,
                        presented: "SHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
                    });
                    section.ssh_form_field = SshFormField::TrustButton;
                    section.trust_ssh_host_key(cx);
                })
            });
            window.run_until_parked();

            let (status, field) = window.update(|_, cx| {
                section.update(cx, |section, _| {
                    (section.ssh_test_status, section.ssh_form_field)
                })
            });
            assert!(
                matches!(status, SshTestStatus::TrustFailed),
                "the dead endpoint fails the trust"
            );
            assert_eq!(
                field,
                SshFormField::TestButton,
                "the cursor must move to Test when the Trust row disappears"
            );
        });
    }

    /// D on a recorded key, then D again without moving the cursor, must
    /// target the same host key both times: the removal refresh re-orders
    /// the rows, and a cursor still bound to the row index would delete the
    /// key that shifted into its place.
    #[gpui::test]
    fn a_repeated_removal_targets_the_same_host_key_not_the_row_below(
        cx: &mut gpui::TestAppContext,
    ) {
        let fixture = HostKeyStoreFixture::new(
            "alpha.internal\t22\tSHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n\
         omega.internal\t2222\tSHA256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n",
        );

        with_ssh_section_harness(cx, |_app_state, section, window| {
            let store = fixture.store();
            window.update(|_, cx| {
                section.update(cx, |section, cx| section.use_host_key_store(store, cx));
            });
            window.run_until_parked();

            focus_form(section, window);
            window.update(|_, cx| {
                section.update(cx, |section, _| {
                    section.ssh_form_field = SshFormField::HostKeyRemove(0);
                })
            });
            press_remove_key(window, section);
            window.run_until_parked();
            press_remove_key(window, section);
            window.run_until_parked();

            let field =
                window.update(|_, cx| section.update(cx, |section, _| section.ssh_form_field));
            let content = fixture.content();
            assert!(
                !content.contains("alpha.internal"),
                "the first D removes alpha: {content}"
            );
            assert!(
                content.contains("omega.internal\t2222"),
                "the second D must not remove the key that shifted into the row: {content}"
            );
            assert_eq!(
                field,
                SshFormField::TestButton,
                "the cursor leaves a remove row whose key disappeared"
            );
        });
    }

    /// A test result that completes after the user opened another profile
    /// must not restore the old profile's banner on the new form.
    #[gpui::test]
    fn a_late_test_result_does_not_land_on_the_profile_opened_afterwards(
        cx: &mut gpui::TestAppContext,
    ) {
        let other = SshTunnelProfile {
            id: Uuid::new_v4(),
            name: "other".to_string(),
            config: SshTunnelConfig {
                host: String::new(),
                port: 22,
                user: String::new(),
                auth_method: SshAuthMethod::Password,
                ssh_config_host: None,
            },
            save_secret: true,
        };

        with_ssh_section_harness(cx, |app_state, section, window| {
            set_dead_endpoint(section, window);
            window.update(|_, cx| {
                section.update(cx, |section, cx| section.test_ssh_tunnel(cx));
            });
            // Open another profile before the dial completes.
            window.update(|window, cx| {
                app_state.update(cx, |state, _| state.add_ssh_tunnel(other.clone()));
                section.update(cx, |section, cx| section.edit_tunnel(&other, window, cx));
            });
            window.run_until_parked();

            let (status, error) = window.update(|_, cx| {
                section.update(cx, |section, _| {
                    (section.ssh_test_status, section.ssh_test_error.clone())
                })
            });
            assert!(
                matches!(status, SshTestStatus::None),
                "the stale result must not restore a banner on the newly opened profile"
            );
            assert!(error.is_none(), "the stale detail must not land either");
        });
    }

    /// A trust failure that completes after the user opened another profile
    /// must not put the old profile's error banner on the new form.
    #[gpui::test]
    fn a_late_trust_failure_does_not_land_on_the_profile_opened_afterwards(
        cx: &mut gpui::TestAppContext,
    ) {
        let other = SshTunnelProfile {
            id: Uuid::new_v4(),
            name: "other".to_string(),
            config: SshTunnelConfig {
                host: String::new(),
                port: 22,
                user: String::new(),
                auth_method: SshAuthMethod::Password,
                ssh_config_host: None,
            },
            save_secret: true,
        };

        with_ssh_section_harness(cx, |app_state, section, window| {
            set_dead_endpoint(section, window);
            window.update(|_, cx| {
                section.update(cx, |section, cx| {
                    section.ssh_test_status = SshTestStatus::UnknownHostKey;
                    section.ssh_host_key_refusal = Some(SshHostKeyRefusal {
                        host: "127.0.0.1".to_string(),
                        port: 1,
                        recorded: None,
                        presented: "SHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
                    });
                    section.trust_ssh_host_key(cx);
                })
            });
            // Open another profile before the trust dial completes.
            window.update(|window, cx| {
                app_state.update(cx, |state, _| state.add_ssh_tunnel(other.clone()));
                section.update(cx, |section, cx| section.edit_tunnel(&other, window, cx));
            });
            window.run_until_parked();

            let (status, error) = window.update(|_, cx| {
                section.update(cx, |section, _| {
                    (section.ssh_test_status, section.ssh_test_error.clone())
                })
            });
            assert!(
                matches!(status, SshTestStatus::None),
                "the stale trust failure must not banner the newly opened profile"
            );
            assert!(error.is_none());
        });
    }

    /// Two recorded keys whose sanitized host names collide under a naive
    /// dash replacement (`host.one:22` and `host-one:22`) must still get
    /// distinct Remove-button ids, so automation and the coverage walk can
    /// tell the two controls apart.
    #[gpui::test]
    fn recorded_host_keys_with_colliding_names_get_distinct_remove_ids(
        cx: &mut gpui::TestAppContext,
    ) {
        use dbflux_ssh::RecordedHostKey;
        use dbflux_ui_base::keyboard_coverage::FrameCapture;

        with_ssh_section_harness(cx, |_app_state, section, window| {
            window.update(|_, cx| {
                section.update(cx, |section, cx| {
                    section.ssh_host_keys = vec![
                        RecordedHostKey {
                            host: "host.one".to_string(),
                            port: 22,
                            fingerprint: "SHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                                .to_string(),
                        },
                        RecordedHostKey {
                            host: "host-one".to_string(),
                            port: 22,
                            fingerprint: "SHA256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                                .to_string(),
                        },
                    ];
                    cx.notify();
                })
            });
            window.update(|window, _| window.refresh());
            window.run_until_parked();

            let capture = FrameCapture::observe(window);
            let frame = capture.frame(window);
            for id in [
                "ssh-host-key-remove-host__2eone-22",
                "ssh-host-key-remove-host-one-22",
            ] {
                assert!(
                    frame.nodes().any(|(_, node)| node.id() == id),
                    "the Remove button id {id} must exist in the frame"
                );
            }
        });
    }

    /// A refresh that started before a removal must not overwrite the list a
    /// later refresh already updated: only the newest request's completion
    /// may apply.
    #[gpui::test]
    fn a_stale_host_key_refresh_cannot_overwrite_a_newer_list(cx: &mut gpui::TestAppContext) {
        use dbflux_ssh::RecordedHostKey;

        let fixture = HostKeyStoreFixture::new(
            "alpha.internal\t22\tSHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n",
        );

        with_ssh_section_harness(cx, |_app_state, section, window| {
            let store = fixture.store();
            window.update(|_, cx| {
                section.update(cx, |section, cx| section.use_host_key_store(store, cx));
            });
            window.run_until_parked();

            // A newer store state and a second, newer refresh.
            std::fs::write(
                fixture.store(),
                "alpha.internal\t22\tSHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n\
             omega.internal\t2222\tSHA256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n",
            )
            .expect("write the newer fixture state");
            window.update(|_, cx| {
                section.update(cx, |section, cx| section.refresh_host_keys(cx));
            });
            window.run_until_parked();

            // The first request now completes late with the stale list.
            window.update(|_, cx| {
                section.update(cx, |section, _| {
                    section.apply_host_keys_result(
                        1,
                        Ok(vec![RecordedHostKey {
                            host: "alpha.internal".to_string(),
                            port: 22,
                            fingerprint: "SHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                                .to_string(),
                        }]),
                    );
                })
            });

            let listed = window
                .update(|_, cx| section.update(cx, |section, _| section.ssh_host_keys.clone()));
            assert_eq!(
                listed
                    .iter()
                    .map(|key| key.host.as_str())
                    .collect::<Vec<_>>(),
                ["alpha.internal", "omega.internal"],
                "the stale completion must be discarded"
            );
        });
    }

    #[test]
    fn form_rows_add_the_trust_stop_only_for_the_unknown_host_state() {
        let mut nav = SshFormNav::new(
            SshAuthSelection::PrivateKey,
            None,
            false,
            0,
            SshFormField::Name,
        );
        let rows = nav.form_rows();
        let all_fields: Vec<_> = rows.iter().flatten().collect();
        assert!(
            !all_fields.contains(&&SshFormField::TrustButton),
            "no trust stop without the unknown-host state"
        );

        nav.host_key_trust_visible = true;
        let rows = nav.form_rows();
        let all_fields: Vec<_> = rows.iter().flatten().collect();
        assert!(all_fields.contains(&&SshFormField::TrustButton));
    }

    #[test]
    fn form_rows_add_one_remove_stop_per_recorded_key_after_the_trust_stop() {
        let nav = SshFormNav::new(
            SshAuthSelection::PrivateKey,
            None,
            true,
            2,
            SshFormField::Name,
        );
        let rows = nav.form_rows();
        let all_fields: Vec<_> = rows.iter().flatten().collect();
        assert!(all_fields.contains(&&SshFormField::TrustButton));
        assert!(all_fields.contains(&&SshFormField::HostKeyRemove(0)));
        assert!(all_fields.contains(&&SshFormField::HostKeyRemove(1)));
        assert!(!all_fields.contains(&&SshFormField::HostKeyRemove(2)));

        let trust_index = all_fields
            .iter()
            .position(|field| **field == SshFormField::TrustButton)
            .expect("the trust stop exists");
        let first_remove_index = all_fields
            .iter()
            .position(|field| **field == SshFormField::HostKeyRemove(0))
            .expect("the first remove stop exists");
        assert!(
            trust_index < first_remove_index,
            "the trust stop comes before the recorded-key rows"
        );
    }
}
