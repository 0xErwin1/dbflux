use crate::ssh_shared::{self, SshAuthSelection};
use dbflux_app::keymap::Modifiers;
use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{LogErr, SshAuthMethod, SshTunnelProfile};
use dbflux_ssh::RecordedHostKey;
use dbflux_storage::error::StorageError;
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
use super::section_trait::SectionFocusEvent;
use super::ssh_tunnels_section::{
    SshFocus, SshFormField, SshManualValues, SshTestStatus, SshTunnelsSection,
};
use crate::ssh_host_key_banner::HostKeyRefusal;

pub(in crate::settings) mod host_key_filter;
mod host_keys;
mod keys;
#[cfg(test)]
mod tests;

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
    /// Whether the recorded-host-keys search field is a ring stop, placed
    /// before the key rows.
    pub(super) host_key_search: bool,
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
            host_key_search: false,
            nav: FormGridNav::new(field),
        }
    }

    pub(super) fn with_host_key_search(mut self, visible: bool) -> Self {
        self.host_key_search = visible;
        self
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
        if self.host_key_search {
            rows.push(vec![SshFormField::HostKeySearch]);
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
                | SshFormField::HostKeySearch
        )
    }
}

impl SshTunnelsSection {
    /// The ring the form walks now: the filtered recorded keys, and their
    /// search field while any key is recorded.
    pub(in crate::settings) fn form_nav(&self) -> SshFormNav {
        SshFormNav::new(
            self.ssh_auth_method,
            self.editing_tunnel_id,
            self.ssh_test_status == SshTestStatus::UnknownHostKey,
            self.visible_host_key_count(),
            self.ssh_form_field,
        )
        .with_host_key_search(!self.ssh_host_keys.is_empty())
    }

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

        // The alias is the dial target: a result of a task started for
        // another alias must not land on this one.
        if self.ssh_host_picker.read(cx).selected_alias() != alias {
            self.invalidate_ssh_test();
        }

        self.ssh_host_picker
            .update(cx, |picker, cx| picker.set_selected_alias(alias, cx));
        cx.notify();
    }

    /// Selects the authentication method. A change invalidates the results
    /// of tasks the previous method started, as an edit to a field does.
    pub(in crate::settings) fn set_ssh_auth_method(&mut self, method: SshAuthSelection) {
        if self.ssh_auth_method != method {
            self.ssh_auth_method = method;
            self.invalidate_ssh_test();
        }
    }

    /// An edit makes the result of a running test stale: its completion is
    /// discarded by the revision check, so the busy state it would have ended
    /// is released here, leaving Test usable on the edited form.
    pub(in crate::settings) fn invalidate_ssh_test(&mut self) {
        self.ssh_form_revision += 1;
        if self.ssh_test_status == SshTestStatus::Testing {
            self.ssh_test_status = SshTestStatus::None;
        }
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

        let secret_saved = self.app_state.update(cx, |state, cx| {
            let secret_saved = if tunnel.save_secret && !secret.is_empty() {
                state.save_ssh_tunnel_secret(&tunnel, &SecretString::from(secret.clone()))
            } else {
                Ok(())
            };

            if is_edit {
                state.update_ssh_tunnel(tunnel.clone());
            } else {
                state.add_ssh_tunnel(tunnel.clone());
            }

            cx.emit(AppStateChanged);
            secret_saved
        });
        if let Err(error) = secret_saved {
            ssh_shared::report_tunnel_secret_failure(&error, cx);
        }

        self.ssh_selected_idx = self
            .app_state
            .read(cx)
            .ssh_tunnels()
            .iter()
            .position(|candidate| candidate.id == tunnel.id);

        self.clear_form(window, cx);
    }

    pub(super) fn request_delete_tunnel(&mut self, tunnel_id: Uuid, cx: &mut Context<Self>) {
        self.pending_delete_tunnel_id = Some(tunnel_id);
        cx.notify();
    }

    pub(super) fn confirm_delete_tunnel(&mut self, cx: &mut Context<Self>) {
        let Some(tunnel_id) = self.pending_delete_tunnel_id.take() else {
            return;
        };

        let deleted = self.app_state.update(cx, |state, cx| {
            let idx = state.ssh_tunnels().iter().position(|t| t.id == tunnel_id);
            if let Some(index) = idx {
                state.remove_ssh_tunnel(index)?;
            }
            cx.emit(AppStateChanged);
            Ok::<_, StorageError>(idx)
        });
        let deleted_idx = match deleted {
            Ok(deleted_idx) => deleted_idx,
            Err(error) => {
                report_error(
                    UserFacingError::new(
                        ErrorKind::Storage,
                        dbflux_i18n::t!("settings.ssh_tunnels.error.delete_failed", error = error),
                    ),
                    cx,
                );
                return;
            }
        };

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
}
