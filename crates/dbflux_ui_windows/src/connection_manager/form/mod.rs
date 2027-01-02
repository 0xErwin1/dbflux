use crate::ssh_shared;
use dbflux_app::access_write::{ProfileSave, ProfileWriteOutcome, ProfileWriteTicket};
use dbflux_components::components::form_renderer;
use dbflux_core::secrecy::SecretString;
use dbflux_core::values::ValueRef;
use dbflux_core::{
    AccessKind, CancelPolicy, ConnectionMcpGovernance, ConnectionOverrides, ConnectionProfile,
    DbConfig, EnvironmentRef, FormFieldKind, HookPhase, SshTunnelConfig, TaskKind, TaskRequest,
    TaskTarget,
};
use dbflux_ui_base::hook_phase_runner::{DetachedHookScope, HookPhaseState, run_hook_phase};
use dbflux_ui_base::toast::{Toast, now_hms};
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::*;
use log::info;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use super::mcp_bindings;
use super::{ConnectionManagerWindow, DeferredAction, DismissEvent, StoredPassword, TestStatus};

const PRIMARY_PASSWORD_SAVE_ERROR: &str =
    "Unable to save the connection password to the system keyring. Unlock it and try again.";

/// Whether the form may delete a keyring entry it no longer wants. The form
/// has not seen the entry while the read is pending or after the keyring
/// refused it, so the user cannot have meant to drop it, and a keyring
/// unlocked since would otherwise lose a secret nobody chose to remove.
fn may_delete_unseen(stored: StoredPassword, what: &str, profile: &ConnectionProfile) -> bool {
    match stored {
        StoredPassword::Known => true,
        StoredPassword::Skipped => false,
        StoredPassword::Loading | StoredPassword::Unreadable => {
            log::warn!(
                "Keeping the saved {what} for profile {}: the keyring had not been read when \
                 the form was saved, or could not be",
                profile.id
            );
            false
        }
    }
}

fn delete_password_unless_unseen(
    state: &mut dbflux_ui_base::AppStateEntity,
    profile: &ConnectionProfile,
    stored_password: StoredPassword,
) {
    if may_delete_unseen(stored_password, "password", profile) {
        state.delete_password(profile);
    }
}

fn delete_ssh_password_unless_unseen(
    state: &mut dbflux_ui_base::AppStateEntity,
    profile: &ConnectionProfile,
    stored_ssh_secret: StoredPassword,
) {
    if may_delete_unseen(stored_ssh_secret, "SSH secret", profile) {
        state.delete_ssh_password(profile);
    }
}

/// Runs `commit_profile` only when the primary password reached the keyring,
/// and hands back what it returns. A failed password save aborts the save
/// before anything about the profile changes.
#[allow(clippy::result_large_err)]
fn finish_profile_save_after_primary_password<T>(
    password_save_result: Result<(), dbflux_core::DbError>,
    commit_profile: impl FnOnce() -> T,
) -> Result<T, dbflux_core::DbError> {
    password_save_result?;
    Ok(commit_profile())
}

impl ConnectionManagerWindow {
    fn collect_mcp_governance(&self, cx: &Context<Self>) -> Option<ConnectionMcpGovernance> {
        if !self.mcp_tab.conn_mcp_enabled {
            return None;
        }

        let mut policy_bindings = self.mcp_tab.bindings.clone();

        // Defensive: the currently selected client's widgets should already be in
        // sync via `handle_mcp_binding_field_change`, but flush once more before
        // returning `policy_bindings` so a save can never race a still-pending
        // widget event.
        if let Some(actor_id) = self.mcp_tab.selected_actor_id.clone() {
            let (role_ids, policy_ids) = self.read_selected_mcp_role_and_policy_ids(cx);
            mcp_bindings::apply_selection(&mut policy_bindings, &actor_id, role_ids, policy_ids);
        }

        Some(ConnectionMcpGovernance {
            enabled: true,
            policy_bindings,
        })
    }

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub(super) fn validate_form(&mut self, require_name: bool, cx: &mut Context<Self>) -> bool {
        self.validation_errors.clear();

        if require_name {
            let name = self.form.input_name.read(cx).value().to_string();
            if name.trim().is_empty() {
                self.validation_errors
                    .push(dbflux_i18n::t!("form.validation.connection_name_required"));
            }
        }

        let Some(driver) = &self.form.selected_driver else {
            self.validation_errors
                .push(dbflux_i18n::t!("form.validation.no_driver_selected"));
            return false;
        };

        let form = driver.form_definition();

        for tab in form.tabs.iter().filter(|t| t.id != "ssh") {
            for section in &tab.sections {
                for field in &section.fields {
                    if field.id == "password" || field.kind == FormFieldKind::Checkbox {
                        continue;
                    }

                    let field_enabled = self.is_field_enabled(field);
                    if !field_enabled || self.is_stored(&field.id) {
                        continue;
                    }

                    let value = self
                        .form
                        .driver_inputs
                        .get(&field.id)
                        .map(|input| input.read(cx).value().to_string())
                        .unwrap_or_default();

                    if field.required
                        && value.trim().is_empty()
                        && !self.has_dynamic_value_ref_for_field(&field.id, cx)
                    {
                        self.validation_errors.push(dbflux_i18n::t!(
                            "form.validation.field_required",
                            field = field.label.clone()
                        ));
                    }

                    if !value.trim().is_empty()
                        && field.kind == FormFieldKind::Number
                        && value.parse::<u16>().is_err()
                    {
                        self.validation_errors.push(dbflux_i18n::t!(
                            "form.validation.field_invalid_number",
                            field = field.label.clone()
                        ));
                    }
                }
            }
        }

        // A saved tunnel is kept by its id, so its own fields are not this
        // form's to ask for, even when the tunnel is not here.
        if self.access.ssh_enabled
            && form.supports_ssh()
            && self.access.selected_ssh_tunnel_id.is_none()
        {
            // While an SSH config alias is active the empty host and user
            // are correct: the alias is the only source of the target (A7).
            let ssh_alias_active = self.ssh_config_alias(cx).is_some();
            let ssh_host = self.access.input_ssh_host.read(cx).value().to_string();
            if !ssh_alias_active && ssh_host.trim().is_empty() {
                self.validation_errors
                    .push(dbflux_i18n::t!("form.validation.ssh_host_required"));
            }

            let ssh_user = self.access.input_ssh_user.read(cx).value().to_string();
            if !ssh_alias_active && ssh_user.trim().is_empty() {
                self.validation_errors
                    .push(dbflux_i18n::t!("form.validation.ssh_user_required"));
            }

            let ssh_port_str = self.access.input_ssh_port.read(cx).value().to_string();
            if !ssh_port_str.trim().is_empty() && ssh_port_str.parse::<u16>().is_err() {
                self.validation_errors
                    .push(dbflux_i18n::t!("form.validation.ssh_port_invalid"));
            }
        }

        // Validate SSM fields if SSM access method is selected (T-7.3)
        if self.is_ssm_selected() {
            let instance_id = self
                .access
                .input_ssm_instance_id
                .read(cx)
                .value()
                .to_string();
            if instance_id.trim().is_empty() {
                self.validation_errors
                    .push(dbflux_i18n::t!("form.validation.ssm_instance_id_required"));
            } else if !self.has_dynamic_value_ref_for_field("ssm_instance_id", cx)
                && !instance_id.starts_with("i-")
                && !instance_id.starts_with("mi-")
            {
                self.validation_errors
                    .push(dbflux_i18n::t!("form.validation.ssm_instance_id_format"));
            }

            let region = self.access.input_ssm_region.read(cx).value().to_string();
            if region.trim().is_empty() {
                self.validation_errors
                    .push(dbflux_i18n::t!("form.validation.ssm_region_required"));
            }

            let port_str = self
                .access
                .input_ssm_remote_port
                .read(cx)
                .value()
                .to_string();
            if !self.has_dynamic_value_ref_for_field("ssm_remote_port", cx) {
                match port_str.parse::<u16>() {
                    Ok(0) => {
                        self.validation_errors
                            .push(dbflux_i18n::t!("form.validation.ssm_remote_port_positive"));
                    }
                    Err(_) => {
                        self.validation_errors
                            .push(dbflux_i18n::t!("form.validation.ssm_remote_port_invalid"));
                    }
                    _ => {}
                }
            }
        }

        // T-5.4: Dangling-reference guard. When a bound auth-profile UUID no
        // longer resolves to any entry in the current reflected+stored union,
        // block the connect with a user-facing message. When the stored profile
        // is present but marked dangling, tailor the message to the origin.
        if let Some(auth_profile_id) = self.auth_profile.selected_auth_profile_id
            && self.machine_auth_profile() != Some(auth_profile_id)
        {
            let bound_profile = self
                .app_state
                .read(cx)
                .list_auth_profiles()
                .into_iter()
                .find(|profile| profile.id == auth_profile_id);

            match bound_profile {
                None => {
                    self.validation_errors.push(dbflux_i18n::t!(
                        "form.validation.auth_profile_not_found",
                        id = auth_profile_id.to_string()
                    ));
                }

                Some(profile) if profile.dangling_origin.as_deref() == Some("keyring-only") => {
                    self.validation_errors.push(dbflux_i18n::t!(
                        "form.validation.auth_profile_dangling_keyring_only",
                        name = profile.name
                    ));
                }

                Some(profile) if profile.dangling_origin.is_some() => {
                    self.validation_errors.push(dbflux_i18n::t!(
                        "form.validation.auth_profile_dangling",
                        name = profile.name
                    ));
                }

                _ => {}
            }
        }

        // A custom environment the catalog no longer has (deleted while this
        // form was open) must not be saved onto the profile: the row the id
        // points at is gone.
        // One the machine has and this computer does not is kept.
        if let Some(custom_environment_id) = self.form.custom_environment_id
            && self.machine_environment() != Some(custom_environment_id)
            && self
                .app_state
                .read(cx)
                .environment_catalog()
                .definition(EnvironmentRef::Custom(custom_environment_id))
                .is_none()
        {
            self.validation_errors
                .push(dbflux_i18n::t!("form.validation.environment_not_found"));
        }

        let retained_refs = self
            .build_profile(cx)
            .map(|p| p.value_refs)
            .unwrap_or_else(|| self.collect_value_refs(cx));
        let uses_dynamic_auth_sources = retained_refs.values().any(|value_ref| {
            matches!(
                value_ref,
                ValueRef::Secret { .. } | ValueRef::Parameter { .. } | ValueRef::Auth { .. }
            )
        });

        if uses_dynamic_auth_sources {
            let Some(auth_profile_id) = self.auth_profile.selected_auth_profile_id else {
                self.validation_errors.push(dbflux_i18n::t!(
                    "form.validation.dynamic_auth_profile_required"
                ));
                return self.validation_errors.is_empty();
            };

            let bound_profile = self
                .app_state
                .read(cx)
                .list_auth_profiles()
                .into_iter()
                .find(|profile| profile.id == auth_profile_id);

            if let Some(profile) = bound_profile {
                if self
                    .app_state
                    .read(cx)
                    .auth_provider_by_id(&profile.provider_id)
                    .is_none()
                {
                    self.validation_errors.push(dbflux_i18n::t!(
                        "form.validation.auth_profile_no_provider",
                        name = profile.name
                    ));
                }
            } else {
                // Already reported above in the dangling-reference guard; no
                // duplicate message needed.
            }
        }

        self.validate_hook_bindings(cx);

        // Drivers reject combinations the per-field checks cannot see (for
        // example mutually exclusive credential sources); surface their
        // message instead of failing the later config build silently.
        if self.validation_errors.is_empty()
            && let Some(driver) = self.form.selected_driver.clone()
        {
            let values = self.collect_form_values(driver.form_definition(), cx);
            if let Err(error) = driver.build_config(&values) {
                self.validation_errors.push(error.to_string());
            }
        }

        self.validation_errors.is_empty()
    }

    pub(super) fn build_ssh_config(&self, cx: &Context<Self>) -> Option<SshTunnelConfig> {
        if !self.access.ssh_enabled {
            return None;
        }

        let host = self.access.input_ssh_host.read(cx).value().to_string();
        let port_str = self.access.input_ssh_port.read(cx).value().to_string();
        let user = self.access.input_ssh_user.read(cx).value().to_string();
        let key_path_str = self.access.input_ssh_key_path.read(cx).value().to_string();
        let ssh_config_host = self.ssh_config_alias(cx);

        Some(ssh_shared::build_ssh_config_with_alias(
            &host,
            &port_str,
            &user,
            self.access.ssh_auth_method,
            &key_path_str,
            ssh_config_host.as_deref(),
        ))
    }

    pub(super) fn build_config(&self, cx: &Context<Self>) -> Option<DbConfig> {
        let driver = self.form.selected_driver.as_ref()?;
        let values = self.collect_form_values(driver.form_definition(), cx);

        let mut config = match driver.build_config(&values) {
            Ok(config) => config,
            Err(e) => {
                log::error!("Failed to build config: {}", e);
                return None;
            }
        };

        // Persist the SSL mode id string selected in the UI. Drivers hardcode a default; we
        // overwrite here so the user's selection is saved without each driver reading form values.
        if !self.form.selected_ssl_mode.is_empty() {
            let selected = self.form.selected_ssl_mode.clone();
            match &mut config {
                DbConfig::Postgres { ssl_mode, .. }
                | DbConfig::MySQL { ssl_mode, .. }
                | DbConfig::MongoDB { ssl_mode, .. }
                | DbConfig::Redis { ssl_mode, .. }
                | DbConfig::Redshift { ssl_mode, .. } => {
                    *ssl_mode = Some(selected);
                }
                DbConfig::SqlServer {
                    ssl_mode,
                    trust_server_certificate,
                    ..
                } => {
                    *ssl_mode = Some(selected.clone());
                    // `collect_form_values` does not carry the selected mode, so
                    // the driver's `build_config` fell back to its "on" default
                    // and set `trust_server_certificate: true`. Derive trust from
                    // the user's selection exactly as the driver does: only
                    // `required` validates the chain.
                    *trust_server_certificate = !matches!(selected.as_str(), "required");
                }
                _ => {}
            }
        }

        // Apply SSL cert path inputs.
        let ssl_root_cert = {
            let v = self.form.ssl_ca_cert_input.read(cx).value().to_string();
            if v.trim().is_empty() { None } else { Some(v) }
        };
        let ssl_client_cert = {
            let v = self.form.ssl_client_cert_input.read(cx).value().to_string();
            if v.trim().is_empty() { None } else { Some(v) }
        };
        let ssl_client_key = {
            let v = self.form.ssl_client_key_input.read(cx).value().to_string();
            if v.trim().is_empty() { None } else { Some(v) }
        };

        match &mut config {
            DbConfig::Postgres {
                ssl_root_cert_path,
                ssl_client_cert_path,
                ssl_client_key_path,
                ..
            }
            | DbConfig::MySQL {
                ssl_root_cert_path,
                ssl_client_cert_path,
                ssl_client_key_path,
                ..
            }
            | DbConfig::MongoDB {
                ssl_root_cert_path,
                ssl_client_cert_path,
                ssl_client_key_path,
                ..
            }
            | DbConfig::Redis {
                ssl_root_cert_path,
                ssl_client_cert_path,
                ssl_client_key_path,
                ..
            }
            | DbConfig::Redshift {
                ssl_root_cert_path,
                ssl_client_cert_path,
                ssl_client_key_path,
                ..
            } => {
                *ssl_root_cert_path = ssl_root_cert;
                *ssl_client_cert_path = ssl_client_cert;
                *ssl_client_key_path = ssl_client_key;
            }
            DbConfig::SqlServer {
                ssl_root_cert_path, ..
            } => {
                *ssl_root_cert_path = ssl_root_cert;
            }
            _ => {}
        }

        let ssh_tunnel_profile_id = self.access.selected_ssh_tunnel_id;
        let ssh_tunnel = if ssh_tunnel_profile_id.is_some() {
            None
        } else {
            self.build_ssh_config(cx)
        };

        config.assign_ssh_tunnel(ssh_tunnel, ssh_tunnel_profile_id);

        Some(config)
    }

    pub(super) fn build_profile(&self, cx: &Context<Self>) -> Option<ConnectionProfile> {
        let name = self.form.input_name.read(cx).value().to_string();
        let kind = self.selected_kind()?;
        let driver_id = self.selected_driver_id()?;
        let config = self.build_config(cx)?;

        let mut profile =
            if let Some(existing_id) = self.editing_profile_id.or(self.saved_new_profile_id) {
                let mut p = ConnectionProfile::new_with_driver(name, kind, driver_id, config);
                p.id = existing_id;
                p
            } else {
                ConnectionProfile::new_with_driver(name, kind, driver_id, config)
            };

        profile.save_password = self.form.form_save_password;
        profile.environment = self.form.environment;
        profile.custom_environment_id = self.form.custom_environment_id;
        profile.environment_rule_override = self.form.environment_rule_override;
        profile.navigator_view = self.form.navigator_view;
        profile.show_all_databases = self.form.show_all_databases;
        profile.read_only_flag = self.form.read_only;
        profile.proxy_profile_id = self.access.selected_proxy_id;
        profile.auth_profile_id = self.auth_profile.selected_auth_profile_id;
        profile.value_refs = self.collect_value_refs(cx);
        profile.settings_overrides = self.collect_connection_overrides(cx);
        profile.connection_settings = self.collect_connection_settings(cx);
        let driver = self.form.selected_driver.as_ref()?;
        driver.apply_profile_flags(
            &mut profile,
            &self.collect_form_values(driver.form_definition(), cx),
        );
        profile.hook_bindings = self.collect_hook_bindings(cx);
        profile.mcp_governance = self.collect_mcp_governance(cx);

        // Collect access kind — keep SSH/proxy profile selections as references instead
        // of flattening them into inline connection fields.
        let access_kind = if self.is_ssm_selected() {
            Some(self.collect_managed_access_kind(cx))
        } else if let Some(ssh_tunnel_profile_id) = self.access.selected_ssh_tunnel_id {
            Some(AccessKind::Ssh {
                ssh_tunnel_profile_id,
            })
        } else if let Some(proxy_profile_id) = self.access.selected_proxy_id {
            Some(AccessKind::Proxy { proxy_profile_id })
        } else {
            self.access.access_kind.clone()
        };
        profile.access_kind = access_kind;

        if profile.hook_bindings.is_some() {
            profile.hooks = None;
        } else if let Some(existing_id) = self.editing_profile_id {
            let existing_hooks = self
                .app_state
                .read(cx)
                .profiles()
                .iter()
                .find(|item| item.id == existing_id)
                .and_then(|item| item.hooks.clone());
            profile.hooks = existing_hooks;
        }

        Some(profile)
    }

    pub(super) fn get_ssh_secret(&self, cx: &Context<Self>) -> Option<String> {
        if !self.access.ssh_enabled {
            return None;
        }

        let passphrase = self
            .access
            .input_ssh_key_passphrase
            .read(cx)
            .value()
            .to_string();
        let password = self.access.input_ssh_password.read(cx).value().to_string();

        ssh_shared::get_ssh_secret(self.access.ssh_auth_method, &passphrase, &password)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub(super) fn save_profile(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        // The window closes when the row write lands. A second save asked for
        // while it is in flight would write the same profile twice.
        if self.profile_save_in_flight {
            return;
        }

        if self.defer_until_secrets_read(DeferredAction::Save) {
            return;
        }

        self.apply_pending_auth_profile(window, cx);
        self.apply_pending_ssm_auth_profile();

        if !self.validate_form(true, cx) {
            cx.notify();
            return;
        }

        let Some(mut profile) = self.build_profile(cx) else {
            return;
        };

        if self.on_machine() {
            self.push_save_warnings(&profile, cx);
            self.save_on_machine(profile, window, cx);
            return;
        }

        let saved_profile_id = profile.id;

        let mut password = self.form.input_password.read(cx).value().to_string();
        let uri_password = profile.config.strip_uri_password();

        if password.is_empty()
            && let Some(uri_password) = uri_password
        {
            password = uri_password;
        }

        let ssh_secret = self.get_ssh_secret(cx);
        // A new profile whose row write failed is already in the list: saving
        // again updates it instead of adding a second one.
        let is_edit = self.editing_profile_id.is_some() || self.saved_new_profile_id.is_some();
        let password_source_is_literal = self
            .form
            .password_value_source_selector
            .read(cx)
            .is_literal(cx);

        let save_action = if is_edit {
            dbflux_i18n::t!("form.action.updating")
        } else {
            dbflux_i18n::t!("form.action.saving")
        };
        info!(
            "{} profile: {}, save_password={}, password_len={}, ssh_enabled={}, ssh_auth={:?}",
            save_action,
            profile.name,
            profile.save_password,
            password.len(),
            self.access.ssh_enabled,
            self.access.ssh_auth_method
        );

        self.push_save_warnings(&profile, cx);

        let stored_password = self.form.stored_password;
        let stored_ssh_secret = self.form.stored_ssh_secret;

        #[allow(clippy::result_large_err)]
        let save_result: Result<ProfileSave, dbflux_core::DbError> =
            self.app_state.update(cx, |state, cx| {
                let wants_password_deleted = !password_source_is_literal || !profile.save_password;
                let password_save_result = if password_source_is_literal
                    && profile.save_password
                    && !password.is_empty()
                {
                    info!("Saving password to keyring for profile {}", profile.id);
                    state.save_password(&profile, &SecretString::from(password.clone()))
                } else {
                    if wants_password_deleted {
                        delete_password_unless_unseen(state, &profile, stored_password);
                    }
                    Ok(())
                };

                finish_profile_save_after_primary_password(password_save_result, || {
                    if self.form.form_save_ssh_secret {
                        if let Some(ref secret) = ssh_secret {
                            info!("Saving SSH secret to keyring for profile {}", profile.id);
                            state.save_ssh_password(&profile, &SecretString::from(secret.clone()));
                        }
                    } else {
                        delete_ssh_password_unless_unseen(state, &profile, stored_ssh_secret);
                    }

                    let profile_save = if is_edit {
                        let profile_save = state.update_profile(profile);

                        // If the edited profile is currently connected, surface a
                        // reconnect prompt — the sidebar consumes this flag on the
                        // next AppStateChanged and shows a toast with the choice.
                        // The profile change itself is already in the list; only
                        // the live session needs the explicit reconnect to pick it
                        // up.
                        if state.connections().contains_key(&saved_profile_id) {
                            state.pending_edit_reconnect_prompt = Some(saved_profile_id);
                        }
                        profile_save
                    } else {
                        state.add_profile_in_folder(profile, self.target_folder_id)
                    };

                    #[cfg(feature = "mcp")]
                    {
                        if let Some(governance) = state
                            .profiles()
                            .iter()
                            .find(|item| item.id == saved_profile_id)
                            .and_then(|item| item.mcp_governance.clone())
                        {
                            let assignments = governance
                                .policy_bindings
                                .into_iter()
                                .map(|binding| dbflux_policy::ConnectionPolicyAssignment {
                                    actor_id: binding.actor_id,
                                    scope: dbflux_policy::PolicyBindingScope {
                                        connection_id: saved_profile_id.to_string(),
                                    },
                                    role_ids: binding.role_ids,
                                    policy_ids: binding.policy_ids,
                                })
                                .collect();

                            if let Err(e) = state.save_mcp_connection_policy_assignment(
                                dbflux_mcp::ConnectionPolicyAssignmentDto {
                                    connection_id: saved_profile_id.to_string(),
                                    assignments,
                                },
                            ) {
                                report_error(
                                    UserFacingError::new(
                                        ErrorKind::Config,
                                        dbflux_i18n::t!(
                                            "connection_manager.mcp_governance_error.save_policy",
                                            error = e
                                        ),
                                    ),
                                    cx,
                                );
                            }
                        } else if let Err(e) = state.save_mcp_connection_policy_assignment(
                            dbflux_mcp::ConnectionPolicyAssignmentDto {
                                connection_id: saved_profile_id.to_string(),
                                assignments: Vec::new(),
                            },
                        ) {
                            report_error(
                                UserFacingError::new(
                                    ErrorKind::Config,
                                    dbflux_i18n::t!(
                                        "connection_manager.mcp_governance_error.clear_policy",
                                        error = e
                                    ),
                                ),
                                cx,
                            );
                        }

                        cx.emit(dbflux_ui_base::McpRuntimeEventRaised {
                            event: dbflux_mcp::McpRuntimeEvent::ConnectionPolicyUpdated {
                                connection_id: saved_profile_id.to_string(),
                            },
                        });
                    }

                    cx.emit(dbflux_ui_base::AppStateChanged);

                    profile_save
                })
            });

        let profile_save = match save_result {
            Ok(profile_save) => profile_save,
            Err(_) => {
                report_error(
                    UserFacingError::new(ErrorKind::Storage, PRIMARY_PASSWORD_SAVE_ERROR),
                    cx,
                );
                return;
            }
        };

        if !is_edit {
            self.saved_new_profile_id = Some(saved_profile_id);
        }

        match profile_save {
            ProfileSave::Finished(outcome) => self.finish_profile_save(outcome, window, cx),
            ProfileSave::Deferred(ticket) => {
                self.finish_profile_save_when_written(ticket, window, cx)
            }
        }
    }

    /// What a save warns about without refusing it.
    fn push_save_warnings(&self, profile: &ConnectionProfile, cx: &mut Context<Self>) {
        if self.settings_tab.conn_override_refresh_interval
            && profile
                .settings_overrides
                .as_ref()
                .is_none_or(|ov| ov.refresh_interval_secs.is_none())
        {
            Toast::warning(dbflux_i18n::t!("form.warning.refresh_interval_invalid"))
                .meta_right(now_hms())
                .push(cx);
        }

        if let Some(ref conn_settings) = profile.connection_settings
            && let Some(driver) = &self.form.selected_driver
            && let Some(schema) = driver.settings_schema()
        {
            let warnings = form_renderer::validate_values(&schema, conn_settings);
            for warning in warnings {
                Toast::warning(warning).meta_right(now_hms()).push(cx);
            }
        }
    }

    /// Waits for the row write of the profile just saved. The window stays as
    /// the user left it until the write lands.
    fn finish_profile_save_when_written(
        &mut self,
        ticket: ProfileWriteTicket,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.profile_save_in_flight = true;

        let this = cx.entity().downgrade();
        let window_handle = window.window_handle();
        self.app_state.update(cx, |state, _| {
            state.profile_write_completions.register(
                ticket,
                Box::new(move |outcome, cx| {
                    // The user may have closed the window while the write was
                    // in flight. The write is stored and audited either way,
                    // so a missing window is an expected outcome.
                    let window_open = cx
                        .update_window(window_handle, |_, window, cx| {
                            this.update(cx, |manager, cx| {
                                manager.finish_profile_save(outcome, window, cx);
                            })
                            .is_ok()
                        })
                        .unwrap_or(false);
                    if !window_open {
                        log::debug!("The connection manager closed before its profile was stored");
                    }
                }),
            );
        });
    }

    /// Closes the window once the profile's row is stored. A failed write has
    /// been reported by whoever ran it, so the window only stays open.
    fn finish_profile_save(
        &mut self,
        outcome: ProfileWriteOutcome,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.profile_save_in_flight = false;

        if outcome == ProfileWriteOutcome::NotStored {
            cx.notify();
            return;
        }

        cx.emit(DismissEvent);
        window.remove_window();
    }

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub(super) fn test_connection(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.test_status == TestStatus::Testing {
            return;
        }

        if self.defer_until_secrets_read(DeferredAction::TestConnection) {
            return;
        }

        self.apply_pending_auth_profile(window, cx);
        self.apply_pending_ssm_auth_profile();

        if !self.validate_form(false, cx) {
            cx.notify();
            return;
        }

        self.test_status = TestStatus::Testing;
        self.test_error = None;
        self.test_result = None;
        cx.notify();

        let Some(profile) = self.build_profile(cx) else {
            self.test_status = TestStatus::Failed;
            self.test_error = Some(dbflux_i18n::t!("form.error.build_profile_failed"));
            cx.notify();
            return;
        };

        let Some(driver) = self.form.selected_driver.clone() else {
            self.test_status = TestStatus::Failed;
            self.test_error = Some(dbflux_i18n::t!("form.validation.no_driver_selected"));
            cx.notify();
            return;
        };

        if self.on_machine() {
            self.test_on_machine(profile, window, cx);
            return;
        }

        let profile_name = profile.name.clone();
        let app_state = self.app_state.clone();
        let hook_context = self.app_state.read(cx).build_hook_context(&profile);
        let hooks = self.app_state.read(cx).resolve_profile_hooks(&profile);
        let test_task = app_state.update(cx, |state, cx| {
            let handle = state.start_task_handle(
                TaskRequest::new(
                    TaskKind::TestConnection,
                    dbflux_i18n::t!("form.task.test_connection", name = profile_name.as_str()),
                )
                .target(TaskTarget {
                    profile_id: profile.id,
                    database: None,
                })
                .target_label(profile_name.as_str())
                .policy(CancelPolicy::WorkerAcknowledged),
            );
            cx.emit(dbflux_ui_base::AppStateChanged);
            handle
        });
        let task_id = test_task.id();
        let hook_cancel_token = test_task.token().clone();
        let detached_hook_scope = DetachedHookScope::default();
        let cleanup_cancel_token = hook_cancel_token.clone();
        let cleanup_detached_hook_scope = detached_hook_scope.clone();
        let cleanup_app_state = app_state.clone();
        let this = cx.entity().clone();

        let pipeline_input = if profile.uses_pipeline() {
            match self
                .app_state
                .read(cx)
                .build_pipeline_input_for_profile(profile.clone(), hook_cancel_token.clone())
            {
                Ok(input) => Some(input),
                Err(error) => {
                    app_state.update(cx, |state, cx| {
                        state.fail_task(task_id, error.clone());
                        cx.emit(dbflux_ui_base::AppStateChanged);
                    });
                    self.test_status = TestStatus::Failed;
                    self.test_error = Some(error);
                    cx.notify();
                    return;
                }
            }
        } else {
            None
        };

        let password = self.form.input_password.read(cx).value().to_string();
        let password = (!password.is_empty()).then(|| SecretString::from(password));
        let ssh_secret = self.get_ssh_secret(cx).map(SecretString::from);
        let ssh_target = self
            .access
            .ssh_enabled
            .then(|| self.effective_ssh_test_config(cx))
            .flatten();

        cx.spawn(async move |_this, cx| {
            let profile_id = profile.id;
            let profile_name_for_hooks = profile_name.clone();
            let profile_name_for_cleanup = profile_name.clone();
            let phase_cx = cx.clone();
            let probe_cx = cx.clone();
            let probe_app_state = app_state.clone();
            let settle_app_state = app_state.clone();
            let cleanup_cx = cx.clone();
            let background_executor = cx.background_executor().clone();

            let outcome = run_test_connection_outcome(
                hooks,
                move |phase, phase_hooks, context| {
                    let app_state = app_state.clone();
                    let profile_name = profile_name_for_hooks.clone();
                    let hook_cancel_token = hook_cancel_token.clone();
                    let detached_hook_scope = detached_hook_scope.clone();
                    let mut phase_cx = phase_cx.clone();

                    Box::pin(async move {
                        run_hook_phase(
                            app_state,
                            profile_id,
                            profile_name,
                            phase,
                            phase_hooks,
                            context,
                            Some(hook_cancel_token),
                            &detached_hook_scope,
                            &mut phase_cx,
                        )
                        .await
                    })
                },
                move |drop_guards| {
                    let driver = driver.clone();
                    let profile = profile.clone();
                    let password = password.clone();
                    let ssh_secret = ssh_secret.clone();
                    let background_executor = background_executor.clone();
                    let mut probe_cx = probe_cx.clone();
                    let probe_app_state = probe_app_state.clone();

                    Box::pin(async move {
                        if let Some(pipeline_input) = pipeline_input {
                            let pipeline_output = background_executor
                                .spawn(async move {
                                    let (state_tx, _state_rx) =
                                        dbflux_core::pipeline_state_channel();
                                    dbflux_core::run_pipeline(pipeline_input, &state_tx)
                                        .await
                                        .map_err(|error| {
                                            dbflux_i18n::t!(
                                                "form.error.pipeline_stage_failed",
                                                stage = error.stage,
                                                source = error.source.to_string()
                                            )
                                        })
                                })
                                .await?;

                            enter_probe_point_of_no_return(
                                &probe_app_state,
                                task_id,
                                &mut probe_cx,
                            )?;

                            background_executor
                                .spawn(async move {
                                    let mut profile = pipeline_output.resolved_profile;
                                    if pipeline_output.access_handle.is_tunneled() {
                                        driver.redirect_to_tunnel(
                                            &mut profile,
                                            pipeline_output.access_handle.local_port(),
                                        );
                                    }

                                    // The pipeline only yields a password when the
                                    // profile carries a `ValueRef` for it. Fall back to
                                    // the form password (prefilled from the keyring when
                                    // editing) so a pipeline profile is not probed
                                    // without credentials.
                                    let overrides = ConnectionOverrides::new(
                                        pipeline_output.resolved_password.or(password),
                                    );
                                    let access_handle_drop = TestConnectionProbeResource {
                                        name: "pipeline access handle",
                                        drop_guard: drop_guards.access_handle,
                                    };
                                    let connection = driver
                                        .connect_with_overrides(&profile, &overrides)
                                        .map_err(|error| error.to_string())?;
                                    let connection_drop = TestConnectionProbeResource {
                                        name: "probe connection",
                                        drop_guard: drop_guards.connection,
                                    };

                                    drop(connection);
                                    drop(connection_drop);
                                    drop(pipeline_output.access_handle);
                                    drop(access_handle_drop);

                                    Ok(dbflux_core::TestConnectionResult::default())
                                })
                                .await
                        } else {
                            enter_probe_point_of_no_return(
                                &probe_app_state,
                                task_id,
                                &mut probe_cx,
                            )?;

                            background_executor
                                .spawn(async move {
                                    let start = std::time::Instant::now();
                                    driver
                                        .test_connection_rich_with_secrets(
                                            &profile,
                                            password.as_ref(),
                                            ssh_secret.as_ref(),
                                        )
                                        .map(|mut result| {
                                            if result.rtt_ms.is_none() {
                                                result.rtt_ms =
                                                    Some(start.elapsed().as_millis() as u64);
                                            }
                                            result
                                        })
                                        .map_err(|error| error.to_string())
                                })
                                .await
                        }
                    })
                },
                move || {
                    let cleanup_app_state = cleanup_app_state.clone();
                    let cleanup_detached_hook_scope = cleanup_detached_hook_scope.clone();
                    let cleanup_cancel_token = cleanup_cancel_token.clone();
                    let mut cleanup_cx = cleanup_cx.clone();

                    Box::pin(async move {
                        cleanup_cancel_token.cancel();
                        cleanup_detached_hook_scope
                            .cancel_and_wait(cleanup_app_state, &mut cleanup_cx)
                            .await
                            .map_err(|error| {
                                format_detached_hook_cleanup_failure(
                                    profile_id,
                                    &profile_name_for_cleanup,
                                    &error,
                                )
                            })
                    })
                },
                hook_context,
            )
            .await;

            let settlement =
                TestSettlement::from_outcome(profile_name, outcome).with_ssh_target(ssh_target);

            cx.update(|cx| {
                let cancelled = settle_app_state.update(cx, |state, cx| {
                    let cancelled = state.acknowledge_task_cancelled(task_id);
                    if !cancelled {
                        match &settlement.result {
                            Ok(_) => state.complete_task(task_id),
                            Err(error) => state.fail_task(task_id, error.clone()),
                        }
                    }
                    cx.emit(dbflux_ui_base::AppStateChanged);
                    cancelled
                });

                this.update(cx, |this, cx| {
                    this.apply_test_settlement(settlement, cancelled, cx);
                });
            });
        })
        .detach();
    }
}

/// What the foreground catch site needs to present a finished test: the
/// merged result for the inline form, plus the probe and cleanup outcomes kept
/// apart so each is reported by the one place that owns it.
pub(super) struct TestSettlement {
    pub(super) profile_name: String,
    pub(super) result: Result<TestConnectionOrchestrationResult, String>,
    pub(super) probe_failure: Option<String>,
    pub(super) hook_failure: Option<String>,
    pub(super) cleanup_failure: Option<String>,
    /// The inline or saved SSH tunnel the test dialled, so a host-key refusal
    /// is routed only while the form still names it.
    pub(super) ssh_target: Option<SshTunnelConfig>,
}

impl TestSettlement {
    fn with_ssh_target(mut self, ssh_target: Option<SshTunnelConfig>) -> Self {
        self.ssh_target = ssh_target;
        self
    }

    fn from_outcome(profile_name: String, outcome: TestConnectionOutcome) -> Self {
        let probe_failure = match &outcome.probe {
            Err(TestConnectionFailure::Probe(message)) => Some(message.clone()),
            _ => None,
        };
        let hook_failure = match &outcome.probe {
            Err(TestConnectionFailure::Hook(message)) => Some(message.clone()),
            _ => None,
        };
        let cleanup_failure = outcome.cleanup.as_ref().err().cloned();

        Self {
            profile_name,
            result: outcome.merge(),
            probe_failure,
            hook_failure,
            cleanup_failure,
            ssh_target: None,
        }
    }
}

impl ConnectionManagerWindow {
    /// The foreground catch site of a connection test. Driver probe failures
    /// and aborting hook failures are reported here once and shown inline; a
    /// hook's own task row is not a user-facing report, and the hook runner
    /// does not report.
    pub(super) fn apply_test_settlement(
        &mut self,
        settlement: TestSettlement,
        cancelled: bool,
        cx: &mut Context<Self>,
    ) {
        let TestSettlement {
            profile_name,
            result,
            probe_failure,
            hook_failure,
            cleanup_failure,
            ssh_target,
        } = settlement;

        if cancelled {
            info!("Test connection cancelled for {}", profile_name);
            self.test_result = None;
            match cleanup_failure {
                None => {
                    self.test_status = TestStatus::None;
                    self.test_error = None;
                }
                Some(cleanup_error) => {
                    let message =
                        dbflux_i18n::t!("form.error.test_cleanup_failed", error = cleanup_error);
                    self.test_status = TestStatus::Failed;
                    self.test_error = Some(message.clone());
                    report_error(UserFacingError::new(ErrorKind::Hook, message), cx);
                }
            }
            cx.notify();
            return;
        }

        match result {
            Ok(result) => {
                info!("Test connection successful for {}", profile_name);
                self.test_status = if result.warnings.is_empty() {
                    TestStatus::Success
                } else {
                    TestStatus::SuccessWithWarning
                };
                self.test_error = (!result.warnings.is_empty()).then(|| result.warnings.join("\n"));
                self.test_result = Some(result.test_result);
            }
            Err(error) => {
                info!("Test connection failed: {}", error);
                if self.route_ssh_host_key_refusal(&error, ssh_target.as_ref(), cx) {
                    self.test_result = None;
                    cx.notify();
                    return;
                }
                self.test_status = TestStatus::Failed;
                let message = collapse_repeated_connection_failed(normalize_aws_credentials_error(
                    &profile_name,
                    &error,
                ));
                self.test_error = Some(message.clone());
                self.test_result = None;

                if let Some(probe_error) = probe_failure {
                    report_error(
                        UserFacingError::new(ErrorKind::Driver, message).with_cause(probe_error),
                        cx,
                    );
                } else if hook_failure.is_some() || cleanup_failure.is_some() {
                    report_error(UserFacingError::new(ErrorKind::Hook, message), cx);
                }
            }
        }
        cx.notify();
    }
}

/// Runs on the foreground right before the blocking driver connect, which
/// cannot be interrupted. A cancel that already reached the task stops the
/// probe here; otherwise the task is marked as past its point of no return.
fn enter_probe_point_of_no_return(
    app_state: &Entity<dbflux_ui_base::AppStateEntity>,
    task_id: dbflux_core::TaskId,
    cx: &mut AsyncApp,
) -> Result<(), String> {
    let entered = cx.update(|cx| {
        app_state.update(cx, |state, cx| {
            let entered = state.enter_task_point_of_no_return(
                task_id,
                dbflux_i18n::t!("form.task.test_connection_point_of_no_return"),
            );
            cx.emit(dbflux_ui_base::AppStateChanged);
            entered
        })
    });

    if entered {
        Ok(())
    } else {
        Err(dbflux_core::DbError::Cancelled.to_string())
    }
}

type TestConnectionFuture<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

type TestConnectionDropGuard = Arc<Mutex<Vec<&'static str>>>;

#[derive(Default)]
struct TestConnectionProbeDropGuards {
    connection: Option<TestConnectionDropGuard>,
    access_handle: Option<TestConnectionDropGuard>,
}

struct TestConnectionProbeResource {
    name: &'static str,
    drop_guard: Option<TestConnectionDropGuard>,
}

impl TestConnectionProbeResource {
    #[cfg(test)]
    fn new(name: &'static str, drop_guard: Option<TestConnectionDropGuard>) -> Self {
        Self { name, drop_guard }
    }
}

impl Drop for TestConnectionProbeResource {
    #[expect(
        clippy::expect_used,
        reason = "`Drop` cannot return an error, so the existing \
                  panic-on-poisoned-mutex policy is retained here; the guard \
                  is only locked for a single `push`"
    )]
    fn drop(&mut self) {
        if let Some(drop_guard) = &self.drop_guard {
            drop_guard
                .lock()
                .expect("drop log poisoned")
                .push(self.name);
        }
    }
}

pub(super) struct TestConnectionOrchestrationResult {
    pub(super) test_result: dbflux_core::TestConnectionResult,
    pub(super) warnings: Vec<String>,
}

/// Why the probe half of a connection test failed; each kind is reported
/// once by the foreground settlement.
enum TestConnectionFailure {
    Hook(String),
    Probe(String),
}

impl TestConnectionFailure {
    fn into_message(self) -> String {
        match self {
            Self::Hook(message) | Self::Probe(message) => message,
        }
    }
}

/// The probe and the cleanup of one connection test, kept apart so a cleanup
/// failure is never lost when the probe was cancelled.
struct TestConnectionOutcome {
    probe: Result<TestConnectionOrchestrationResult, TestConnectionFailure>,
    cleanup: Result<(), String>,
}

impl TestConnectionOutcome {
    fn merge(self) -> Result<TestConnectionOrchestrationResult, String> {
        match (self.probe, self.cleanup) {
            (Ok(result), Ok(())) => Ok(result),
            (Ok(_), Err(cleanup_error)) => Err(dbflux_i18n::t!(
                "form.error.test_cleanup_failed",
                error = cleanup_error
            )),
            (Err(primary_error), Ok(())) => Err(primary_error.into_message()),
            (Err(primary_error), Err(cleanup_error)) => Err(dbflux_i18n::t!(
                "form.error.test_cleanup_warning",
                primary_error = primary_error.into_message(),
                cleanup_error = cleanup_error
            )),
        }
    }
}

#[cfg(test)]
async fn run_test_connection_orchestration<'a, RunPhase, RunProbe, RunCleanup>(
    hooks: dbflux_core::ConnectionHooks,
    run_phase: RunPhase,
    run_probe: RunProbe,
    run_cleanup: RunCleanup,
    hook_context: dbflux_core::HookContext,
) -> Result<TestConnectionOrchestrationResult, String>
where
    RunPhase: FnMut(
        HookPhase,
        Vec<dbflux_core::ConnectionHook>,
        dbflux_core::HookContext,
    ) -> TestConnectionFuture<'a, HookPhaseState>,
    RunProbe: FnOnce(
        TestConnectionProbeDropGuards,
    )
        -> TestConnectionFuture<'a, Result<dbflux_core::TestConnectionResult, String>>,
    RunCleanup: FnOnce() -> TestConnectionFuture<'a, Result<(), String>>,
{
    run_test_connection_orchestration_with_drop_guards(
        hooks,
        run_phase,
        run_probe,
        run_cleanup,
        hook_context,
        TestConnectionProbeDropGuards::default(),
    )
    .await
}

#[cfg(test)]
async fn run_test_connection_orchestration_with_drop_guards<'a, RunPhase, RunProbe, RunCleanup>(
    hooks: dbflux_core::ConnectionHooks,
    run_phase: RunPhase,
    run_probe: RunProbe,
    run_cleanup: RunCleanup,
    hook_context: dbflux_core::HookContext,
    drop_guards: TestConnectionProbeDropGuards,
) -> Result<TestConnectionOrchestrationResult, String>
where
    RunPhase: FnMut(
        HookPhase,
        Vec<dbflux_core::ConnectionHook>,
        dbflux_core::HookContext,
    ) -> TestConnectionFuture<'a, HookPhaseState>,
    RunProbe: FnOnce(
        TestConnectionProbeDropGuards,
    )
        -> TestConnectionFuture<'a, Result<dbflux_core::TestConnectionResult, String>>,
    RunCleanup: FnOnce() -> TestConnectionFuture<'a, Result<(), String>>,
{
    run_test_connection_outcome_with_drop_guards(
        hooks,
        run_phase,
        run_probe,
        run_cleanup,
        hook_context,
        drop_guards,
    )
    .await
    .merge()
}

async fn run_test_connection_outcome<'a, RunPhase, RunProbe, RunCleanup>(
    hooks: dbflux_core::ConnectionHooks,
    run_phase: RunPhase,
    run_probe: RunProbe,
    run_cleanup: RunCleanup,
    hook_context: dbflux_core::HookContext,
) -> TestConnectionOutcome
where
    RunPhase: FnMut(
        HookPhase,
        Vec<dbflux_core::ConnectionHook>,
        dbflux_core::HookContext,
    ) -> TestConnectionFuture<'a, HookPhaseState>,
    RunProbe: FnOnce(
        TestConnectionProbeDropGuards,
    )
        -> TestConnectionFuture<'a, Result<dbflux_core::TestConnectionResult, String>>,
    RunCleanup: FnOnce() -> TestConnectionFuture<'a, Result<(), String>>,
{
    run_test_connection_outcome_with_drop_guards(
        hooks,
        run_phase,
        run_probe,
        run_cleanup,
        hook_context,
        TestConnectionProbeDropGuards::default(),
    )
    .await
}

async fn run_test_connection_outcome_with_drop_guards<'a, RunPhase, RunProbe, RunCleanup>(
    hooks: dbflux_core::ConnectionHooks,
    mut run_phase: RunPhase,
    run_probe: RunProbe,
    run_cleanup: RunCleanup,
    hook_context: dbflux_core::HookContext,
    drop_guards: TestConnectionProbeDropGuards,
) -> TestConnectionOutcome
where
    RunPhase: FnMut(
        HookPhase,
        Vec<dbflux_core::ConnectionHook>,
        dbflux_core::HookContext,
    ) -> TestConnectionFuture<'a, HookPhaseState>,
    RunProbe: FnOnce(
        TestConnectionProbeDropGuards,
    )
        -> TestConnectionFuture<'a, Result<dbflux_core::TestConnectionResult, String>>,
    RunCleanup: FnOnce() -> TestConnectionFuture<'a, Result<(), String>>,
{
    let probe =
        run_test_connection_phases(hooks, &mut run_phase, run_probe, hook_context, drop_guards)
            .await;
    let cleanup = run_cleanup().await;

    TestConnectionOutcome { probe, cleanup }
}

async fn run_test_connection_phases<'a, RunPhase, RunProbe>(
    hooks: dbflux_core::ConnectionHooks,
    run_phase: &mut RunPhase,
    run_probe: RunProbe,
    hook_context: dbflux_core::HookContext,
    drop_guards: TestConnectionProbeDropGuards,
) -> Result<TestConnectionOrchestrationResult, TestConnectionFailure>
where
    RunPhase: FnMut(
        HookPhase,
        Vec<dbflux_core::ConnectionHook>,
        dbflux_core::HookContext,
    ) -> TestConnectionFuture<'a, HookPhaseState>,
    RunProbe: FnOnce(
        TestConnectionProbeDropGuards,
    )
        -> TestConnectionFuture<'a, Result<dbflux_core::TestConnectionResult, String>>,
{
    let pre_connect = run_phase(
        HookPhase::PreConnect,
        hooks.pre_connect,
        hook_context.clone(),
    )
    .await;
    let mut warnings = match pre_connect {
        HookPhaseState::Continue { warnings } => warnings,
        HookPhaseState::Aborted { error } => return Err(TestConnectionFailure::Hook(error)),
        HookPhaseState::Cancelled => {
            return Err(TestConnectionFailure::Hook(dbflux_i18n::t!(
                "form.error.test_cancelled_pre"
            )));
        }
    };

    let result = run_probe(drop_guards)
        .await
        .map_err(TestConnectionFailure::Probe)?;

    let post_connect = run_phase(HookPhase::PostConnect, hooks.post_connect, hook_context).await;
    match post_connect {
        HookPhaseState::Continue {
            warnings: post_connect_warnings,
        } => {
            warnings.extend(post_connect_warnings);
            Ok(TestConnectionOrchestrationResult {
                test_result: result,
                warnings,
            })
        }
        HookPhaseState::Aborted { error } => Err(TestConnectionFailure::Hook(error)),
        HookPhaseState::Cancelled => Err(TestConnectionFailure::Hook(dbflux_i18n::t!(
            "form.error.test_cancelled_post"
        ))),
    }
}

fn format_detached_hook_cleanup_failure(
    profile_id: uuid::Uuid,
    profile_name: &str,
    error: &dbflux_ui_base::hook_phase_runner::DetachedHookCleanupError,
) -> String {
    let task_ids = error
        .task_ids()
        .iter()
        .map(uuid::Uuid::to_string)
        .collect::<Vec<_>>()
        .join(", ");

    dbflux_i18n::t!(
        "form.error.detached_hook_cleanup_failed",
        profile_name = profile_name,
        profile_id = profile_id.to_string(),
        task_ids = task_ids,
        error = error.source().to_string()
    )
}

/// The driver error already starts with "Connection failed: ", and the paths
/// that wrap it add the prefix again; the shown text carries it once.
fn collapse_repeated_connection_failed(message: String) -> String {
    const PREFIX: &str = "Connection failed: ";

    let mut rest = message.as_str();
    while let Some(inner) = rest.strip_prefix(PREFIX)
        && inner.starts_with(PREFIX)
    {
        rest = inner;
    }
    rest.to_string()
}

/// Detect AWS SDK credential-resolution failures and replace them with a
/// user-facing message that directs to `~/.aws/credentials`.
///
/// AWS SDK error strings for missing credentials typically contain phrases
/// like "no credentials" or "CredentialsNotLoaded". We normalise these so the
/// user sees a clear, actionable message and is never prompted to enter a
/// secret access key directly into DBFlux.
fn normalize_aws_credentials_error(profile_name: &str, error: &str) -> String {
    let lower = error.to_ascii_lowercase();

    let is_missing_credentials = lower.contains("no credentials")
        || lower.contains("credentials not found")
        || lower.contains("credentialsnotloaded")
        || lower.contains("no credential providers")
        || lower.contains("no credentials in chain");

    if is_missing_credentials {
        return dbflux_i18n::t!("form.error.aws_credentials_missing", name = profile_name);
    }

    error.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection_manager::{EditState, FormFocus};
    use crate::connection_manager::{KEYRING_PASSWORD_READ_ERROR, KEYRING_SECRETS_READ_ERROR};
    use dbflux_core::LogErr;
    use dbflux_core::secrecy::{ExposeSecret, SecretString};
    use dbflux_core::{
        ConnectionHook, ConnectionHooks, ConnectionProfile, DbConfig, DbDriver, HookExecutionMode,
        HookFailureMode, HookKind, SecretStore,
    };
    use dbflux_storage::bootstrap::StorageRuntime;
    use dbflux_ui_base::AppStateEntity;
    use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
    use gpui::{Entity, TestAppContext, WindowHandle, WindowOptions};
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    mod profile_writes;
    mod settlement;

    const FORM_KEYS: &[&str] = &[
        "form.validation.connection_name_required",
        "form.validation.no_driver_selected",
        "form.validation.field_required",
        "form.validation.field_invalid_number",
        "form.validation.ssh_host_required",
        "form.validation.ssh_user_required",
        "form.validation.ssh_port_invalid",
        "form.validation.ssm_instance_id_required",
        "form.validation.ssm_instance_id_format",
        "form.validation.ssm_region_required",
        "form.validation.ssm_remote_port_positive",
        "form.validation.ssm_remote_port_invalid",
        "form.validation.auth_profile_not_found",
        "form.validation.auth_profile_dangling_keyring_only",
        "form.validation.auth_profile_dangling",
        "form.validation.dynamic_auth_profile_required",
        "form.validation.auth_profile_no_provider",
        "form.action.updating",
        "form.action.saving",
        "form.warning.refresh_interval_invalid",
        "form.error.build_profile_failed",
        "form.error.test_cancelled_pre",
        "form.error.test_cancelled_post",
        "form.error.test_cleanup_failed",
        "form.error.test_cleanup_warning",
        "form.error.detached_hook_cleanup_failed",
        "form.error.aws_credentials_missing",
        "form.error.pipeline_stage_failed",
    ];

    #[::core::prelude::v1::test]
    fn form_validation_keys_resolve_in_both_locales() {
        for locale in ["en", "es"] {
            for key in FORM_KEYS {
                let value = dbflux_i18n::t!(key, locale = locale);

                assert!(
                    !value.is_empty(),
                    "key {key} resolved empty for locale {locale}"
                );
                assert_ne!(value, *key, "key {key} did not resolve for locale {locale}");
                assert_ne!(
                    value,
                    format!("{locale}.{key}"),
                    "key {key} fell back to the raw locale-qualified form for locale {locale}"
                );
            }
        }
    }

    #[::core::prelude::v1::test]
    fn form_validation_connection_name_required_differs_between_locales() {
        let english = dbflux_i18n::t!("form.validation.connection_name_required", locale = "en");
        let spanish = dbflux_i18n::t!("form.validation.connection_name_required", locale = "es");

        assert_ne!(english, spanish);
    }

    fn hook(command: &str) -> ConnectionHook {
        ConnectionHook {
            enabled: true,
            kind: HookKind::Command {
                command: command.to_string(),
                args: Vec::new(),
            },
            cwd: None,
            env: HashMap::new(),
            inherit_env: true,
            env_denylist: Vec::new(),
            timeout_ms: None,
            execution_mode: HookExecutionMode::Blocking,
            ready_signal: None,
            on_failure: HookFailureMode::Disconnect,
        }
    }

    fn current_unsaved_hook_context() -> dbflux_core::HookContext {
        dbflux_core::HookContext {
            profile_id: uuid::Uuid::from_u128(0x295),
            profile_name: "current unsaved profile".to_string(),
            db_kind: "postgres".to_string(),
            host: None,
            port: None,
            database: None,
            phase: None,
            dials_configured_endpoint: false,
        }
    }

    fn block_on<T>(future: impl Future<Output = T>) -> T {
        use std::task::{Context, Poll, Waker};

        let mut context = Context::from_waker(Waker::noop());
        let mut future = std::pin::pin!(future);

        match future.as_mut().poll(&mut context) {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("test callback must complete without waiting"),
        }
    }

    #[::core::prelude::v1::test]
    fn test_connection_orchestration_passes_current_unsaved_context_and_returns_only_test_result() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let contexts = Arc::new(Mutex::new(Vec::new()));
        let hooks = ConnectionHooks {
            pre_connect: vec![hook("current-pre")],
            post_connect: vec![hook("current-post")],
            ..Default::default()
        };

        let result = block_on(run_test_connection_orchestration(
            hooks,
            |phase, hooks, context| {
                let calls = calls.clone();
                let contexts = contexts.clone();
                Box::pin(async move {
                    calls
                        .lock()
                        .expect("call log poisoned")
                        .push((phase, hooks[0].display_command()));
                    contexts.lock().expect("context log poisoned").push(context);
                    HookPhaseState::Continue {
                        warnings: Vec::new(),
                    }
                })
            },
            |_| {
                let calls = calls.clone();
                Box::pin(async move {
                    calls
                        .lock()
                        .expect("call log poisoned")
                        .push((HookPhase::PreConnect, "direct-probe".to_string()));
                    Ok(dbflux_core::TestConnectionResult {
                        engine: Some("direct probe".to_string()),
                        ..Default::default()
                    })
                })
            },
            || Box::pin(async { Ok(()) }),
            current_unsaved_hook_context(),
        ));

        assert_eq!(
            result
                .expect("direct probe succeeds")
                .test_result
                .engine
                .as_deref(),
            Some("direct probe"),
        );
        assert_eq!(
            *calls.lock().expect("call log poisoned"),
            vec![
                (HookPhase::PreConnect, "current-pre".to_string()),
                (HookPhase::PreConnect, "direct-probe".to_string()),
                (HookPhase::PostConnect, "current-post".to_string()),
            ],
        );
        let contexts = contexts.lock().expect("context log poisoned");
        assert_eq!(contexts.len(), 2);
        for context in contexts.iter() {
            assert_eq!(context.profile_id, uuid::Uuid::from_u128(0x295));
            assert_eq!(context.profile_name, "current unsaved profile");
            assert_eq!(context.db_kind, "postgres");
        }
    }

    #[::core::prelude::v1::test]
    fn test_connection_orchestration_runs_direct_and_pipeline_success_through_connect_phases_once()
    {
        for probe_name in ["direct-probe", "pipeline-probe"] {
            let calls = Arc::new(Mutex::new(Vec::new()));
            let cleanup_calls = Arc::new(Mutex::new(0));
            let hooks = ConnectionHooks {
                pre_connect: vec![hook("pre-connect")],
                post_connect: vec![hook("post-connect")],
                pre_disconnect: vec![hook("must-not-run")],
                post_disconnect: vec![hook("must-not-run")],
            };

            let result = block_on(run_test_connection_orchestration(
                hooks,
                |phase, hooks, _| {
                    let calls = calls.clone();
                    Box::pin(async move {
                        calls
                            .lock()
                            .expect("call log poisoned")
                            .push((phase, hooks[0].display_command()));
                        HookPhaseState::Continue {
                            warnings: Vec::new(),
                        }
                    })
                },
                |_| {
                    let calls = calls.clone();
                    Box::pin(async move {
                        calls
                            .lock()
                            .expect("call log poisoned")
                            .push((HookPhase::PreConnect, probe_name.to_string()));
                        Ok(dbflux_core::TestConnectionResult {
                            engine: Some(probe_name.to_string()),
                            ..Default::default()
                        })
                    })
                },
                || {
                    let cleanup_calls = cleanup_calls.clone();
                    Box::pin(async move {
                        *cleanup_calls.lock().expect("cleanup log poisoned") += 1;
                        Ok(())
                    })
                },
                current_unsaved_hook_context(),
            ));

            assert_eq!(
                result
                    .expect("successful probe publishes one result")
                    .test_result
                    .engine
                    .as_deref(),
                Some(probe_name),
            );
            assert_eq!(
                *calls.lock().expect("call log poisoned"),
                vec![
                    (HookPhase::PreConnect, "pre-connect".to_string()),
                    (HookPhase::PreConnect, probe_name.to_string()),
                    (HookPhase::PostConnect, "post-connect".to_string()),
                ],
                "Test Connection must not invoke disconnect phases",
            );
            assert_eq!(
                *cleanup_calls.lock().expect("cleanup log poisoned"),
                1,
                "each terminal outcome performs one scoped cleanup",
            );
        }
    }

    #[::core::prelude::v1::test]
    fn test_connection_orchestration_cleans_up_after_pre_hook_abort_without_probe_or_disconnect() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let cleanup_calls = Arc::new(Mutex::new(0));
        let hooks = ConnectionHooks {
            pre_connect: vec![hook("pre-abort")],
            post_connect: vec![hook("must-not-run")],
            pre_disconnect: vec![hook("must-not-run")],
            post_disconnect: vec![hook("must-not-run")],
        };

        let result = block_on(run_test_connection_orchestration(
            hooks,
            |phase, hooks, _| {
                let calls = calls.clone();
                Box::pin(async move {
                    calls
                        .lock()
                        .expect("call log poisoned")
                        .push((phase, hooks[0].display_command()));
                    HookPhaseState::Aborted {
                        error: "pre-connect Disconnect policy failed".to_string(),
                    }
                })
            },
            |_| Box::pin(async { panic!("pre-hook abort must skip probe") }),
            || {
                let cleanup_calls = cleanup_calls.clone();
                Box::pin(async move {
                    *cleanup_calls.lock().expect("cleanup log poisoned") += 1;
                    Ok(())
                })
            },
            current_unsaved_hook_context(),
        ));

        assert!(matches!(result, Err(error) if error == "pre-connect Disconnect policy failed"));
        assert_eq!(
            *calls.lock().expect("call log poisoned"),
            vec![(HookPhase::PreConnect, "pre-abort".to_string())],
        );
        assert_eq!(*cleanup_calls.lock().expect("cleanup log poisoned"), 1);
    }

    #[::core::prelude::v1::test]
    fn test_connection_orchestration_cleans_up_after_post_hook_disconnect_without_disconnect_phases()
     {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let cleanup_calls = Arc::new(Mutex::new(0));
        let hooks = ConnectionHooks {
            pre_connect: vec![hook("pre-connect")],
            post_connect: vec![hook("post-disconnect")],
            pre_disconnect: vec![hook("must-not-run")],
            post_disconnect: vec![hook("must-not-run")],
        };

        let result = block_on(run_test_connection_orchestration(
            hooks,
            |phase, hooks, _| {
                let calls = calls.clone();
                Box::pin(async move {
                    calls
                        .lock()
                        .expect("call log poisoned")
                        .push((phase, hooks[0].display_command()));
                    match phase {
                        HookPhase::PreConnect => HookPhaseState::Continue {
                            warnings: Vec::new(),
                        },
                        HookPhase::PostConnect => HookPhaseState::Aborted {
                            error: "post-connect Disconnect policy failed".to_string(),
                        },
                        HookPhase::PreDisconnect | HookPhase::PostDisconnect => {
                            panic!("Test Connection must not run disconnect phases")
                        }
                    }
                })
            },
            |_| {
                Box::pin(async {
                    Ok(dbflux_core::TestConnectionResult {
                        engine: Some("reachable".to_string()),
                        ..Default::default()
                    })
                })
            },
            || {
                let cleanup_calls = cleanup_calls.clone();
                Box::pin(async move {
                    *cleanup_calls.lock().expect("cleanup log poisoned") += 1;
                    Ok(())
                })
            },
            current_unsaved_hook_context(),
        ));

        assert!(matches!(result, Err(error) if error == "post-connect Disconnect policy failed"));
        assert_eq!(
            *calls.lock().expect("call log poisoned"),
            vec![
                (HookPhase::PreConnect, "pre-connect".to_string()),
                (HookPhase::PostConnect, "post-disconnect".to_string()),
            ],
        );
        assert_eq!(*cleanup_calls.lock().expect("cleanup log poisoned"), 1);
    }

    #[::core::prelude::v1::test]
    fn test_connection_orchestration_stops_after_failed_pipeline_probe() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let hooks = ConnectionHooks {
            pre_connect: vec![hook("pipeline-pre")],
            post_connect: vec![hook("pipeline-post")],
            pre_disconnect: vec![hook("must-not-run")],
            post_disconnect: vec![hook("must-not-run")],
        };

        let result = block_on(run_test_connection_orchestration(
            hooks,
            |phase, hooks, _| {
                let calls = calls.clone();
                Box::pin(async move {
                    calls
                        .lock()
                        .expect("call log poisoned")
                        .push((phase, hooks[0].display_command()));
                    HookPhaseState::Continue {
                        warnings: Vec::new(),
                    }
                })
            },
            |_| {
                let calls = calls.clone();
                Box::pin(async move {
                    calls
                        .lock()
                        .expect("call log poisoned")
                        .push((HookPhase::PreConnect, "pipeline-probe".to_string()));
                    Err("pipeline probe failed".to_string())
                })
            },
            || Box::pin(async { Ok(()) }),
            current_unsaved_hook_context(),
        ));

        assert!(matches!(result, Err(error) if error == "pipeline probe failed"));
        assert_eq!(
            *calls.lock().expect("call log poisoned"),
            vec![
                (HookPhase::PreConnect, "pipeline-pre".to_string()),
                (HookPhase::PreConnect, "pipeline-probe".to_string()),
            ],
        );
    }

    #[::core::prelude::v1::test]
    fn test_connection_orchestration_preserves_probe_failure_when_cleanup_fails() {
        let cleanup_calls = Arc::new(Mutex::new(0));

        let result = block_on(run_test_connection_orchestration(
            ConnectionHooks::default(),
            |_phase, _hooks, _context| {
                Box::pin(async move {
                    HookPhaseState::Continue {
                        warnings: Vec::new(),
                    }
                })
            },
            |_| Box::pin(async { Err("driver probe failed".to_string()) }),
            || {
                let cleanup_calls = cleanup_calls.clone();
                Box::pin(async move {
                    *cleanup_calls.lock().expect("cleanup log poisoned") += 1;
                    Err("detached hook cleanup failed".to_string())
                })
            },
            current_unsaved_hook_context(),
        ));

        let expected = dbflux_i18n::t!(
            "form.error.test_cleanup_warning",
            primary_error = "driver probe failed",
            cleanup_error = "detached hook cleanup failed"
        );
        assert!(matches!(result, Err(error) if error == expected));
        assert_eq!(*cleanup_calls.lock().expect("cleanup log poisoned"), 1);
    }

    #[::core::prelude::v1::test]
    fn test_connection_orchestration_returns_hook_warnings_after_cleanup() {
        let cleanup_calls = Arc::new(Mutex::new(0));

        let result = block_on(run_test_connection_orchestration(
            ConnectionHooks::default(),
            |phase, _hooks, _context| {
                Box::pin(async move {
                    HookPhaseState::Continue {
                        warnings: vec![format!("{} hook warning", phase.label())],
                    }
                })
            },
            |_| {
                Box::pin(async {
                    Ok(dbflux_core::TestConnectionResult {
                        engine: Some("reachable".to_string()),
                        ..Default::default()
                    })
                })
            },
            || {
                let cleanup_calls = cleanup_calls.clone();
                Box::pin(async move {
                    *cleanup_calls.lock().expect("cleanup log poisoned") += 1;
                    Ok(())
                })
            },
            current_unsaved_hook_context(),
        ));

        let result = result.expect("warnings do not fail the test");
        assert_eq!(result.test_result.engine.as_deref(), Some("reachable"));
        assert_eq!(
            result.warnings,
            vec!["Pre-connect hook warning", "Post-connect hook warning"],
        );
        assert_eq!(*cleanup_calls.lock().expect("cleanup log poisoned"), 1);
    }

    #[::core::prelude::v1::test]
    fn test_connection_orchestration_returns_post_hook_warn_but_not_ignore_as_warning() {
        for (post_hook_warnings, expected_warnings) in [
            (
                vec!["post-connect Warn policy failed".to_string()],
                vec!["post-connect Warn policy failed"],
            ),
            (Vec::new(), Vec::new()),
        ] {
            let phase_calls = Arc::new(Mutex::new(0));
            let cleanup_calls = Arc::new(Mutex::new(0));

            let result = block_on(run_test_connection_orchestration(
                ConnectionHooks::default(),
                |_phase, _hooks, _context| {
                    let phase_calls = phase_calls.clone();
                    let post_hook_warnings = post_hook_warnings.clone();
                    Box::pin(async move {
                        let mut phase_calls = phase_calls.lock().expect("phase log poisoned");
                        *phase_calls += 1;

                        if *phase_calls == 1 {
                            HookPhaseState::Continue {
                                warnings: Vec::new(),
                            }
                        } else {
                            HookPhaseState::Continue {
                                warnings: post_hook_warnings,
                            }
                        }
                    })
                },
                |_| {
                    Box::pin(async {
                        Ok(dbflux_core::TestConnectionResult {
                            engine: Some("reachable".to_string()),
                            ..Default::default()
                        })
                    })
                },
                || {
                    let cleanup_calls = cleanup_calls.clone();
                    Box::pin(async move {
                        *cleanup_calls.lock().expect("cleanup log poisoned") += 1;
                        Ok(())
                    })
                },
                current_unsaved_hook_context(),
            ));

            let result = result.expect("Warn and Ignore post hooks preserve successful probe");
            assert_eq!(result.test_result.engine.as_deref(), Some("reachable"));
            assert_eq!(result.warnings, expected_warnings);
            assert_eq!(*phase_calls.lock().expect("phase log poisoned"), 2);
            assert_eq!(*cleanup_calls.lock().expect("cleanup log poisoned"), 1);
        }
    }

    #[::core::prelude::v1::test]
    fn test_connection_orchestration_cleans_up_after_cancelled_hook() {
        let cleanup_calls = Arc::new(Mutex::new(0));

        let result = block_on(run_test_connection_orchestration(
            ConnectionHooks::default(),
            |_phase, _hooks, _context| Box::pin(async { HookPhaseState::Cancelled }),
            |_| Box::pin(async { panic!("cancelled pre-connect hook must skip probe") }),
            || {
                let cleanup_calls = cleanup_calls.clone();
                Box::pin(async move {
                    *cleanup_calls.lock().expect("cleanup log poisoned") += 1;
                    Ok(())
                })
            },
            current_unsaved_hook_context(),
        ));

        let expected = dbflux_i18n::t!("form.error.test_cancelled_pre");
        assert!(matches!(result, Err(error) if error == expected));
        assert_eq!(*cleanup_calls.lock().expect("cleanup log poisoned"), 1);
    }

    #[::core::prelude::v1::test]
    fn test_connection_orchestration_fails_successful_probe_when_cleanup_fails() {
        let result = block_on(run_test_connection_orchestration(
            ConnectionHooks::default(),
            |_phase, _hooks, _context| {
                Box::pin(async move {
                    HookPhaseState::Continue {
                        warnings: Vec::new(),
                    }
                })
            },
            |_| Box::pin(async { Ok(dbflux_core::TestConnectionResult::default()) }),
            || Box::pin(async { Err("access handle did not close".to_string()) }),
            current_unsaved_hook_context(),
        ));

        let expected = dbflux_i18n::t!(
            "form.error.test_cleanup_failed",
            error = "access handle did not close"
        );
        assert!(matches!(result, Err(error) if error == expected));
    }

    #[::core::prelude::v1::test]
    fn test_connection_orchestration_drops_probe_connection_and_access_handle_before_cleanup() {
        let drops = Arc::new(Mutex::new(Vec::<&'static str>::new()));
        let cleanup_observed_drops = drops.clone();

        let result = block_on(run_test_connection_orchestration_with_drop_guards(
            ConnectionHooks::default(),
            |_phase, _hooks, _context| {
                Box::pin(async move {
                    HookPhaseState::Continue {
                        warnings: Vec::new(),
                    }
                })
            },
            |drop_guards| {
                Box::pin(async move {
                    let connection = TestConnectionProbeResource::new(
                        "probe connection",
                        drop_guards.connection,
                    );
                    let access_handle = TestConnectionProbeResource::new(
                        "pipeline access handle",
                        drop_guards.access_handle,
                    );

                    drop(connection);
                    drop(access_handle);

                    Ok(dbflux_core::TestConnectionResult::default())
                })
            },
            move || {
                Box::pin(async move {
                    assert_eq!(
                        *cleanup_observed_drops.lock().expect("drop log poisoned"),
                        vec!["probe connection", "pipeline access handle"],
                        "the actual probe resources must drop before cleanup starts",
                    );
                    Ok(())
                })
            },
            current_unsaved_hook_context(),
            TestConnectionProbeDropGuards {
                connection: Some(drops.clone()),
                access_handle: Some(drops),
            },
        ));

        assert!(result.is_ok(), "cleanup follows the dropped resources");
    }

    #[::core::prelude::v1::test]
    fn detached_hook_cleanup_failure_keeps_scope_and_source_context() {
        let task_id = uuid::Uuid::from_u128(0x2_500);
        let error = dbflux_ui_base::hook_phase_runner::DetachedHookCleanupError::new(
            vec![task_id],
            "app state was released",
        );

        let message = format_detached_hook_cleanup_failure(
            uuid::Uuid::from_u128(0x295),
            "current unsaved profile",
            &error,
        );

        assert!(message.contains("current unsaved profile"));
        assert!(message.contains("00000000-0000-0000-0000-000000000295"));
        assert!(message.contains(&task_id.to_string()));
        assert!(message.contains("app state was released"));
    }

    #[::core::prelude::v1::test]
    fn normalize_aws_credentials_error_rewrites_no_credentials() {
        let result = normalize_aws_credentials_error("my-profile", "no credentials provided");
        assert!(
            result.contains("~/.aws/credentials"),
            "error should direct user to ~/.aws/credentials"
        );
        assert!(!result.contains("secret"), "error must not mention secrets");
        assert!(
            result.contains("my-profile"),
            "error should name the profile"
        );
    }

    #[::core::prelude::v1::test]
    fn normalize_aws_credentials_error_rewrites_credentials_not_found() {
        let result =
            normalize_aws_credentials_error("ci-user", "Credentials not found for profile");
        assert!(result.contains("~/.aws/credentials"));
        assert!(result.contains("ci-user"));
    }

    #[::core::prelude::v1::test]
    fn normalize_aws_credentials_error_rewrites_no_credentials_in_chain() {
        let result = normalize_aws_credentials_error("prod", "no credentials in chain");
        assert!(result.contains("~/.aws/credentials"));
    }

    #[::core::prelude::v1::test]
    fn normalize_aws_credentials_error_preserves_unrelated_errors() {
        let original = "connection refused: 127.0.0.1:5432";
        let result = normalize_aws_credentials_error("pg-local", original);
        assert_eq!(result, original);
    }

    #[::core::prelude::v1::test]
    fn normalize_aws_credentials_error_is_case_insensitive() {
        let result = normalize_aws_credentials_error("dev", "NO CREDENTIALS");
        assert!(result.contains("~/.aws/credentials"));
    }

    const DRIVER_BUILD_ERROR: &str = "Profile and Access Key ID cannot both be set";

    /// Wraps a registered driver and rejects every form in `build_config`, so
    /// the window's handling of a driver-side config error is exercised.
    struct RejectingBuildDriver(Arc<dyn DbDriver>);

    impl DbDriver for RejectingBuildDriver {
        fn kind(&self) -> dbflux_core::DbKind {
            self.0.kind()
        }

        fn metadata(&self) -> &dbflux_core::DriverMetadata {
            self.0.metadata()
        }

        fn form_definition(&self) -> &dbflux_core::DriverFormDef {
            self.0.form_definition()
        }

        fn driver_key(&self) -> dbflux_core::DriverKey {
            self.0.driver_key()
        }

        fn build_config(
            &self,
            _values: &dbflux_core::FormValues,
        ) -> Result<DbConfig, dbflux_core::DbError> {
            Err(dbflux_core::DbError::InvalidProfile(
                DRIVER_BUILD_ERROR.to_string(),
            ))
        }

        fn extract_values(&self, config: &DbConfig) -> dbflux_core::FormValues {
            self.0.extract_values(config)
        }

        fn connect_with_secrets(
            &self,
            profile: &ConnectionProfile,
            password: Option<&SecretString>,
            ssh_secret: Option<&SecretString>,
        ) -> Result<Box<dyn dbflux_core::Connection>, dbflux_core::DbError> {
            self.0.connect_with_secrets(profile, password, ssh_secret)
        }

        fn test_connection(&self, profile: &ConnectionProfile) -> Result<(), dbflux_core::DbError> {
            self.0.test_connection(profile)
        }
    }

    fn open_rejecting_driver_window(
        cx: &mut TestAppContext,
    ) -> (
        Entity<AppStateEntity>,
        WindowHandle<ConnectionManagerWindow>,
    ) {
        let app_state = test_app_state(cx, SecretStoreFixture::new(PasswordSaveOutcome::Success));
        let window = open_new_profile_window(app_state.clone(), cx);
        window
            .update(cx, |manager, _window, _cx| {
                let inner = manager
                    .form
                    .selected_driver
                    .clone()
                    .expect("SQLite driver selected");
                manager.form.selected_driver = Some(Arc::new(RejectingBuildDriver(inner)));
            })
            .expect("swap in the rejecting driver");
        (app_state, window)
    }

    fn shows_driver_build_error(manager: &ConnectionManagerWindow) -> bool {
        manager
            .validation_errors
            .iter()
            .chain(manager.test_error.iter())
            .any(|message| message.contains(DRIVER_BUILD_ERROR))
    }

    #[::core::prelude::v1::test]
    fn save_shows_the_driver_build_config_error() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let (app_state, window) = open_rejecting_driver_window(&mut cx);

        let shown = window
            .update(&mut cx, |manager, window, cx| {
                manager.save_profile(window, cx);
                shows_driver_build_error(manager)
            })
            .expect("save leaves the form window available");

        assert!(
            shown,
            "the driver's build_config error is visible after save"
        );
        assert!(
            cx.update(|cx| app_state.read(cx).profiles().is_empty()),
            "a rejected profile is not committed"
        );

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    #[::core::prelude::v1::test]
    fn test_connection_shows_the_driver_build_config_error() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let (_app_state, window) = open_rejecting_driver_window(&mut cx);

        let shown = window
            .update(&mut cx, |manager, window, cx| {
                manager.test_connection(window, cx);
                shows_driver_build_error(manager)
            })
            .expect("test connection leaves the form window available");

        assert!(
            shown,
            "the driver's build_config error is visible after test connection"
        );

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    #[derive(Clone, Copy)]
    enum PasswordSaveOutcome {
        Success,
        FailBeforeWrite,
        WriteThenFail,
    }

    #[derive(Clone)]
    struct SecretStoreFixture {
        outcome: Arc<Mutex<PasswordSaveOutcome>>,
        read_fails: Arc<AtomicBool>,
        /// A secret ref whose reads fail while every other read succeeds.
        failing_ref: Arc<Mutex<Option<String>>>,
        values: Arc<Mutex<HashMap<String, SecretString>>>,
        reads: Arc<Mutex<Vec<String>>>,
    }

    impl SecretStoreFixture {
        fn reads_of(&self, secret_ref: &str) -> usize {
            self.reads
                .lock()
                .expect("test secret store reads lock poisoned")
                .iter()
                .filter(|read| read.as_str() == secret_ref)
                .count()
        }

        fn clear_reads(&self) {
            self.reads
                .lock()
                .expect("test secret store reads lock poisoned")
                .clear();
        }

        fn new(outcome: PasswordSaveOutcome) -> Self {
            Self {
                outcome: Arc::new(Mutex::new(outcome)),
                read_fails: Arc::new(AtomicBool::new(false)),
                failing_ref: Arc::new(Mutex::new(None)),
                values: Arc::new(Mutex::new(HashMap::new())),
                reads: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn seed(&self, profile: &ConnectionProfile, password: &str) {
            self.values
                .lock()
                .expect("test secret store value lock poisoned")
                .insert(profile.secret_ref(), SecretString::from(password));
        }

        fn seed_ref(&self, secret_ref: &str, secret: &str) {
            self.values
                .lock()
                .expect("test secret store value lock poisoned")
                .insert(secret_ref.to_string(), SecretString::from(secret));
        }

        fn seed_ssh(&self, profile: &ConnectionProfile, secret: &str) {
            self.values
                .lock()
                .expect("test secret store value lock poisoned")
                .insert(profile.ssh_secret_ref(), SecretString::from(secret));
        }

        fn saved_ssh(&self, profile: &ConnectionProfile) -> Option<String> {
            self.values
                .lock()
                .expect("test secret store value lock poisoned")
                .get(&profile.ssh_secret_ref())
                .map(|secret| secret.expose_secret().to_string())
        }

        fn fail_reads_of(&self, secret_ref: String) {
            *self
                .failing_ref
                .lock()
                .expect("test secret store failing ref lock poisoned") = Some(secret_ref);
        }

        fn saved(&self, profile: &ConnectionProfile) -> Option<String> {
            self.values
                .lock()
                .expect("test secret store value lock poisoned")
                .get(&profile.secret_ref())
                .map(|secret| secret.expose_secret().to_string())
        }
    }

    #[expect(
        clippy::unwrap_in_result,
        reason = "test fixture: retains the existing panic-on-poisoned-mutex \
                  policy in the `Result`-returning `SecretStore` methods; this \
                  fixture does not convert poisoned locks into returned errors"
    )]
    impl SecretStore for SecretStoreFixture {
        fn is_available(&self) -> bool {
            true
        }

        fn get(&self, secret_ref: &str) -> Result<Option<SecretString>, dbflux_core::DbError> {
            self.reads
                .lock()
                .expect("test secret store reads lock poisoned")
                .push(secret_ref.to_string());
            let failing_ref = self
                .failing_ref
                .lock()
                .expect("test secret store failing ref lock poisoned")
                .clone();
            if self.read_fails.load(Ordering::SeqCst) || failing_ref.as_deref() == Some(secret_ref)
            {
                return Err(dbflux_core::DbError::IoError(std::io::Error::other(
                    "Cannot get secret of a locked object",
                )));
            }

            Ok(self
                .values
                .lock()
                .expect("test secret store value lock poisoned")
                .get(secret_ref)
                .cloned())
        }

        fn set(&self, secret_ref: &str, value: &SecretString) -> Result<(), dbflux_core::DbError> {
            match *self
                .outcome
                .lock()
                .expect("test secret store outcome lock poisoned")
            {
                PasswordSaveOutcome::Success => {
                    self.values
                        .lock()
                        .expect("test secret store value lock poisoned")
                        .insert(secret_ref.to_string(), value.clone());
                    Ok(())
                }
                PasswordSaveOutcome::FailBeforeWrite => Err(dbflux_core::DbError::IoError(
                    std::io::Error::other("test keyring pre-write failure"),
                )),
                PasswordSaveOutcome::WriteThenFail => {
                    self.values
                        .lock()
                        .expect("test secret store value lock poisoned")
                        .insert(secret_ref.to_string(), value.clone());
                    Err(dbflux_core::DbError::IoError(std::io::Error::other(
                        "test keyring write may have persisted",
                    )))
                }
            }
        }

        fn delete(&self, secret_ref: &str) -> Result<(), dbflux_core::DbError> {
            self.values
                .lock()
                .expect("test secret store value lock poisoned")
                .remove(secret_ref);
            Ok(())
        }
    }

    fn init_form_test_runtime(cx: &mut TestAppContext) -> Entity<ToastHost> {
        cx.update(gpui_component::init);
        cx.update(dbflux_components::theme::init);
        cx.update(|cx| {
            let host = cx.new(|_| ToastHost::new());
            cx.set_global(ToastGlobal { host: host.clone() });
            host
        })
    }

    fn test_app_state(
        cx: &mut TestAppContext,
        fixture: SecretStoreFixture,
    ) -> Entity<AppStateEntity> {
        let app_state = cx.update(|cx| {
            cx.new(|_| {
                AppStateEntity::new_with_storage_runtime(
                    StorageRuntime::in_memory().expect("test storage runtime"),
                )
                .expect("test app state")
            })
        });
        app_state.update(cx, |state, _| {
            *state
                .secret_store()
                .write()
                .expect("test secret store lock poisoned") = Box::new(fixture);
        });
        app_state
    }

    fn sqlite_profile(name: &str) -> ConnectionProfile {
        let mut profile = ConnectionProfile::new(name, DbConfig::default_sqlite());
        profile.save_password = true;
        if let DbConfig::SQLite { path, .. } = &mut profile.config {
            *path = ":memory:".into();
        }
        profile
    }

    fn open_new_profile_window(
        app_state: Entity<AppStateEntity>,
        cx: &mut TestAppContext,
    ) -> WindowHandle<ConnectionManagerWindow> {
        let window = cx
            .foreground_executor()
            .block_test(cx.update(|cx| {
                cx.open_window(WindowOptions::default(), move |window, cx| {
                    cx.new(|cx| ConnectionManagerWindow::new(app_state, window, cx))
                })
            }))
            .expect("connection manager window opens");
        window
            .update(cx, |manager, window, cx| {
                manager.select_driver("sqlite", window, cx);
                manager
                    .form
                    .input_name
                    .update(cx, |input, cx| input.set_value("new profile", window, cx));
                manager
                    .form
                    .driver_inputs
                    .get("path")
                    .expect("SQLite path input")
                    .update(cx, |input, cx| input.set_value(":memory:", window, cx));
                manager.form.input_password.update(cx, |input, cx| {
                    input.set_value("primary password", window, cx)
                });
            })
            .expect("new form initializes");
        window
    }

    fn open_edit_profile_window(
        app_state: Entity<AppStateEntity>,
        profile: ConnectionProfile,
        cx: &mut TestAppContext,
    ) -> WindowHandle<ConnectionManagerWindow> {
        let window = cx
            .foreground_executor()
            .block_test(cx.update(|cx| {
                cx.open_window(WindowOptions::default(), move |window, cx| {
                    cx.new(|cx| {
                        ConnectionManagerWindow::new_for_edit(app_state, &profile, window, cx)
                    })
                })
            }))
            .expect("connection manager edit window opens");
        window
            .update(cx, |manager, window, cx| {
                manager.form.input_name.update(cx, |input, cx| {
                    input.set_value("edited profile", window, cx)
                });
                manager.form.input_password.update(cx, |input, cx| {
                    input.set_value("primary password", window, cx)
                });
            })
            .expect("edit form initializes");
        window
    }

    #[::core::prelude::v1::test]
    fn new_profile_password_save_failure_reports_once_and_keeps_the_window_open() {
        let mut cx = TestAppContext::single();
        let host = init_form_test_runtime(&mut cx);
        let app_state = test_app_state(
            &mut cx,
            SecretStoreFixture::new(PasswordSaveOutcome::FailBeforeWrite),
        );
        let window = open_new_profile_window(app_state.clone(), &mut cx);

        window
            .update(&mut cx, |manager, window, cx| {
                manager.save_profile(window, cx)
            })
            .expect("failed save leaves the real form window available");

        assert!(window.root(&mut cx).is_ok(), "the form window remains open");
        assert!(
            cx.update(|cx| app_state.read(cx).profiles().is_empty()),
            "a new profile is not committed"
        );
        assert_eq!(
            cx.update(|cx| host.read(cx).toast_count()),
            1,
            "one safe failure is reported"
        );
        assert_eq!(
            cx.update(|cx| host.read(cx).last_toast_title()),
            Some(PRIMARY_PASSWORD_SAVE_ERROR.to_string())
        );

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    #[::core::prelude::v1::test]
    fn edited_profile_partial_password_write_does_not_commit_or_dismiss() {
        let mut cx = TestAppContext::single();
        let host = init_form_test_runtime(&mut cx);
        let app_state = test_app_state(
            &mut cx,
            SecretStoreFixture::new(PasswordSaveOutcome::WriteThenFail),
        );
        let profile = sqlite_profile("original profile");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });
        let window = open_edit_profile_window(app_state.clone(), profile.clone(), &mut cx);
        cx.run_until_parked();

        window
            .update(&mut cx, |manager, window, cx| {
                manager.save_profile(window, cx)
            })
            .expect("partial-write failure leaves the real form window available");

        assert!(window.root(&mut cx).is_ok(), "the edit window remains open");
        let persisted = cx.update(|cx| app_state.read(cx).profiles().to_vec());
        assert_eq!(persisted.len(), 1, "no extra profile is committed");
        assert_eq!(
            persisted[0].name, profile.name,
            "the existing profile is not updated"
        );
        assert_eq!(
            cx.update(|cx| host.read(cx).toast_count()),
            1,
            "one safe failure is reported"
        );

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    /// Opens the edit window without typing into the form, so the password
    /// input shows only what the keyring handed over.
    fn open_untouched_edit_window(
        app_state: Entity<AppStateEntity>,
        profile: ConnectionProfile,
        cx: &mut TestAppContext,
    ) -> WindowHandle<ConnectionManagerWindow> {
        cx.foreground_executor()
            .block_test(cx.update(|cx| {
                cx.open_window(WindowOptions::default(), move |window, cx| {
                    cx.new(|cx| {
                        ConnectionManagerWindow::new_for_edit(app_state, &profile, window, cx)
                    })
                })
            }))
            .expect("connection manager edit window opens")
    }

    #[::core::prelude::v1::test]
    fn diagnostics_rereads_a_keyring_that_became_readable() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let mut profile = ConnectionProfile::new("locked", DbConfig::default_postgres());
        profile.save_password = true;
        if let DbConfig::Postgres { host, port, .. } = &mut profile.config {
            *host = "127.0.0.1".to_string();
            *port = 1;
        }
        fixture.seed(&profile, "saved password");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });
        fixture.read_fails.store(true, Ordering::SeqCst);
        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        cx.run_until_parked();
        fixture.read_fails.store(false, Ordering::SeqCst);

        window
            .update(&mut cx, |manager, window, cx| {
                assert_eq!(manager.form.stored_password, StoredPassword::Unreadable);
                manager.start_diagnostics(window, cx);
            })
            .expect("the window stays available");
        cx.run_until_parked();

        window
            .update(&mut cx, |manager, _window, cx| {
                assert_eq!(manager.form.stored_password, StoredPassword::Known);
                assert_eq!(
                    manager.form.input_password.read(cx).value().to_string(),
                    "saved password"
                );
                let unreadable =
                    dbflux_i18n::t!("connection_diagnostics.error.password_unreadable");
                let failed_on_password = manager.diagnostics.report().is_some_and(|report| {
                    report.checks.iter().any(|check| {
                        matches!(&check.summary,
                            dbflux_core::CheckSummary::Error { message } if *message == unreadable)
                    })
                });
                assert!(!failed_on_password, "the rerun uses the readable password");
                assert!(
                    manager.diagnostics.is_running() || manager.diagnostics.report().is_some(),
                    "the run started after the reread"
                );
            })
            .expect("the window stays available");

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    #[::core::prelude::v1::test]
    fn diagnostics_reread_reads_only_the_database_password() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = ssh_profile("locked ssh profile");
        fixture.seed(&profile, "saved password");
        fixture.seed_ssh(&profile, "saved ssh secret");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });
        fixture.read_fails.store(true, Ordering::SeqCst);
        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        cx.run_until_parked();
        fixture.read_fails.store(false, Ordering::SeqCst);
        fixture.clear_reads();

        window
            .update(&mut cx, |manager, window, cx| {
                assert_eq!(manager.form.stored_password, StoredPassword::Unreadable);
                assert_eq!(manager.form.stored_ssh_secret, StoredPassword::Unreadable);
                manager.start_diagnostics(window, cx);
            })
            .expect("the window stays available");
        cx.run_until_parked();

        assert_eq!(fixture.reads_of(&profile.secret_ref()), 1);
        assert_eq!(
            fixture.reads_of(&profile.ssh_secret_ref()),
            0,
            "the SSH entry is not read again"
        );
        window
            .update(&mut cx, |manager, _window, _cx| {
                assert_eq!(manager.form.stored_password, StoredPassword::Known);
                assert_eq!(manager.form.stored_ssh_secret, StoredPassword::Unreadable);
            })
            .expect("the window stays available");
        assert_eq!(ssh_password_input(&window, &mut cx), "");

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    #[::core::prelude::v1::test]
    fn a_diagnose_deferred_behind_the_initial_read_rereads_once_then_runs() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let mut profile = ConnectionProfile::new("locked", DbConfig::default_postgres());
        profile.save_password = true;
        if let DbConfig::Postgres { host, port, .. } = &mut profile.config {
            *host = "127.0.0.1".to_string();
            *port = 1;
        }
        fixture.seed(&profile, "saved password");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });
        fixture.read_fails.store(true, Ordering::SeqCst);
        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);

        window
            .update(&mut cx, |manager, window, cx| {
                manager.start_diagnostics(window, cx);
            })
            .expect("the window stays available");
        for _ in 0..20 {
            cx.run_until_parked();
            if fixture.reads_of(&profile.secret_ref()) >= 2 {
                break;
            }
        }
        cx.run_until_parked();

        assert_eq!(
            fixture.reads_of(&profile.secret_ref()),
            2,
            "the initial read plus exactly one reread"
        );
        window
            .update(&mut cx, |manager, _window, _cx| {
                assert!(
                    manager.diagnostics.is_running() || manager.diagnostics.report().is_some(),
                    "the run started after the single reread"
                );
            })
            .expect("the window stays available");

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    #[::core::prelude::v1::test]
    fn editing_with_an_unreadable_keyring_reports_once_and_marks_the_password_unreadable() {
        let mut cx = TestAppContext::single();
        let host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = sqlite_profile("locked keyring profile");
        fixture.seed(&profile, "saved password");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });
        fixture.read_fails.store(true, Ordering::SeqCst);

        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        cx.run_until_parked();

        let (stored_password, password_value, placeholder) = window
            .update(&mut cx, |manager, _window, cx| {
                (
                    manager.form.stored_password,
                    manager.form.input_password.read(cx).value().to_string(),
                    manager.password_placeholder(true, cx),
                )
            })
            .expect("edit window stays available");
        assert_eq!(stored_password, StoredPassword::Unreadable);
        assert_eq!(password_value, "", "the password input stays empty");
        assert_eq!(
            placeholder,
            dbflux_i18n::t!("connection_manager.placeholder.password_unreadable")
        );
        assert_eq!(cx.update(|cx| host.read(cx).toast_count()), 1);
        assert_eq!(
            cx.update(|cx| host.read(cx).last_toast_title()),
            Some(KEYRING_PASSWORD_READ_ERROR.to_string())
        );

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    #[::core::prelude::v1::test]
    fn editing_a_value_ref_profile_with_an_unreadable_keyring_reports_nothing() {
        let mut cx = TestAppContext::single();
        let host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let mut profile = sqlite_profile("value ref profile");
        profile.value_refs.insert(
            "password".to_string(),
            ValueRef::Env {
                key: "DBFLUX_TEST_PASSWORD".to_string(),
            },
        );
        fixture.seed(&profile, "stale password");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });
        fixture.read_fails.store(true, Ordering::SeqCst);

        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        cx.run_until_parked();

        let stored_password = window
            .update(&mut cx, |manager, _window, _cx| {
                manager.form.stored_password
            })
            .expect("edit window stays available");
        assert_eq!(
            stored_password,
            StoredPassword::Unreadable,
            "saving still must not delete the entry the form never saw"
        );
        assert_eq!(cx.update(|cx| host.read(cx).toast_count()), 0);

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    #[::core::prelude::v1::test]
    fn saving_with_a_value_ref_source_keeps_an_entry_the_keyring_would_not_read() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = sqlite_profile("locked keyring profile");
        fixture.seed(&profile, "saved password");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });
        fixture.read_fails.store(true, Ordering::SeqCst);
        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        cx.run_until_parked();
        fixture.read_fails.store(false, Ordering::SeqCst);

        window
            .update(&mut cx, |manager, window, cx| {
                assert_eq!(manager.form.stored_password, StoredPassword::Unreadable);
                let env_ref = ValueRef::Env {
                    key: "DBFLUX_TEST_PASSWORD".to_string(),
                };
                let env_key = manager
                    .form
                    .password_value_source_selector
                    .update(cx, |selector, cx| {
                        selector.set_value_ref(Some(&env_ref), window, cx)
                    });
                manager
                    .form
                    .input_password
                    .update(cx, |input, cx| input.set_value(env_key, window, cx));
                assert!(
                    !manager
                        .form
                        .password_value_source_selector
                        .read(cx)
                        .is_literal(cx)
                );
                manager.save_profile(window, cx)
            })
            .expect("save leaves the form window available");

        assert_eq!(
            fixture.saved(&profile).as_deref(),
            Some("saved password"),
            "the entry the form never saw is not deleted"
        );
        let persisted = cx.update(|cx| app_state.read(cx).profiles().to_vec());
        assert_eq!(persisted.len(), 1, "the edit is committed");
        assert!(
            matches!(
                persisted[0].value_refs.get("password"),
                Some(ValueRef::Env { key }) if key == "DBFLUX_TEST_PASSWORD"
            ),
            "the new password source is saved: {:?}",
            persisted[0].value_refs.get("password")
        );
        assert!(
            window.root(&mut cx).is_err(),
            "a successful save closes the window"
        );
    }

    #[::core::prelude::v1::test]
    fn saving_with_save_password_unchecked_keeps_an_entry_the_keyring_would_not_read() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = sqlite_profile("locked keyring profile");
        fixture.seed(&profile, "saved password");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });
        fixture.read_fails.store(true, Ordering::SeqCst);
        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        cx.run_until_parked();
        fixture.read_fails.store(false, Ordering::SeqCst);

        window
            .update(&mut cx, |manager, window, cx| {
                assert_eq!(manager.form.stored_password, StoredPassword::Unreadable);
                manager.form.form_save_password = false;
                manager.form.input_name.update(cx, |input, cx| {
                    input.set_value("renamed profile", window, cx)
                });
                manager.save_profile(window, cx)
            })
            .expect("save leaves the form window available");

        assert_eq!(
            fixture.saved(&profile).as_deref(),
            Some("saved password"),
            "the entry the form never saw is not deleted"
        );
        let persisted = cx.update(|cx| app_state.read(cx).profiles().to_vec());
        assert_eq!(persisted.len(), 1);
        assert_eq!(
            persisted[0].name, "renamed profile",
            "the edit is committed"
        );
        assert!(!persisted[0].save_password);

        assert!(
            window.root(&mut cx).is_err(),
            "a successful save closes the window"
        );
    }

    #[::core::prelude::v1::test]
    fn saving_with_save_password_unchecked_deletes_an_entry_the_keyring_read() {
        let mut cx = TestAppContext::single();
        let host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = sqlite_profile("readable keyring profile");
        fixture.seed(&profile, "saved password");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });
        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        cx.run_until_parked();

        let (stored_password, password_value) = window
            .update(&mut cx, |manager, _window, cx| {
                (
                    manager.form.stored_password,
                    manager.form.input_password.read(cx).value().to_string(),
                )
            })
            .expect("edit window stays available");
        assert_eq!(stored_password, StoredPassword::Known);
        assert_eq!(password_value, "saved password");
        assert_eq!(cx.update(|cx| host.read(cx).toast_count()), 0);

        window
            .update(&mut cx, |manager, window, cx| {
                manager.form.form_save_password = false;
                manager.save_profile(window, cx)
            })
            .expect("save leaves the form window available");

        assert_eq!(fixture.saved(&profile), None, "the entry is deleted");
        assert_eq!(cx.update(|cx| host.read(cx).toast_count()), 0);

        assert!(
            window.root(&mut cx).is_err(),
            "a successful save closes the window"
        );
    }

    #[::core::prelude::v1::test]
    fn editing_with_no_saved_entry_reports_nothing_and_knows_the_password() {
        let mut cx = TestAppContext::single();
        let host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = sqlite_profile("no entry profile");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });

        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        cx.run_until_parked();

        let (stored_password, password_value) = window
            .update(&mut cx, |manager, _window, cx| {
                (
                    manager.form.stored_password,
                    manager.form.input_password.read(cx).value().to_string(),
                )
            })
            .expect("edit window stays available");
        assert_eq!(stored_password, StoredPassword::Known);
        assert_eq!(password_value, "");
        assert_eq!(cx.update(|cx| host.read(cx).toast_count()), 0);

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    #[::core::prelude::v1::test]
    fn saving_while_the_keyring_read_is_pending_keeps_the_saved_entry() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = sqlite_profile("pending read profile");
        fixture.seed(&profile, "saved password");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });

        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);

        window
            .update(&mut cx, |manager, window, cx| {
                assert_eq!(manager.form.stored_password, StoredPassword::Loading);
                assert_eq!(manager.form.input_password.read(cx).value(), "");
                manager.form.form_save_password = false;
                manager.save_profile(window, cx)
            })
            .expect("save leaves the form window available");

        assert_eq!(
            fixture.saved(&profile).as_deref(),
            Some("saved password"),
            "the entry the form had not read yet is not deleted"
        );
    }

    #[::core::prelude::v1::test]
    fn the_saved_password_fills_the_empty_input_when_the_keyring_read_completes() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = sqlite_profile("slow keyring profile");
        fixture.seed(&profile, "saved password");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });

        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        cx.run_until_parked();

        let (stored_password, password_value) = window
            .update(&mut cx, |manager, _window, cx| {
                (
                    manager.form.stored_password,
                    manager.form.input_password.read(cx).value().to_string(),
                )
            })
            .expect("edit window stays available");
        assert_eq!(stored_password, StoredPassword::Known);
        assert_eq!(password_value, "saved password");

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    fn ssh_profile(name: &str) -> ConnectionProfile {
        let mut config = DbConfig::default_postgres();
        if let DbConfig::Postgres { ssh_tunnel, .. } = &mut config {
            *ssh_tunnel = Some(SshTunnelConfig {
                host: "bastion.example".to_string(),
                port: 22,
                user: "tunnel".to_string(),
                auth_method: dbflux_core::SshAuthMethod::Password,
                ssh_config_host: None,
            });
        }
        let mut profile = ConnectionProfile::new(name, config);
        profile.save_password = true;
        profile
    }

    fn ssh_password_input(
        window: &WindowHandle<ConnectionManagerWindow>,
        cx: &mut TestAppContext,
    ) -> String {
        window
            .update(cx, |manager, _window, cx| {
                manager
                    .access
                    .input_ssh_password
                    .read(cx)
                    .value()
                    .to_string()
            })
            .expect("edit window stays available")
    }

    #[::core::prelude::v1::test]
    fn an_unreadable_inline_ssh_secret_survives_saving_with_save_unchecked() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = ssh_profile("locked ssh profile");
        fixture.seed(&profile, "saved password");
        fixture.seed_ssh(&profile, "saved ssh secret");
        fixture.fail_reads_of(profile.ssh_secret_ref());
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });

        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        cx.run_until_parked();

        window
            .update(&mut cx, |manager, window, cx| {
                assert_eq!(manager.form.stored_ssh_secret, StoredPassword::Unreadable);
                assert_eq!(manager.form.stored_password, StoredPassword::Known);
                manager.form.form_save_ssh_secret = false;
                manager.save_profile(window, cx)
            })
            .expect("save leaves the form window available");

        assert_eq!(
            fixture.saved_ssh(&profile).as_deref(),
            Some("saved ssh secret"),
            "the SSH entry the form never read is not deleted"
        );
    }

    #[::core::prelude::v1::test]
    fn saving_while_the_inline_ssh_read_is_pending_keeps_the_saved_entry() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = ssh_profile("pending ssh profile");
        fixture.seed_ssh(&profile, "saved ssh secret");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });

        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);

        window
            .update(&mut cx, |manager, window, cx| {
                assert_eq!(manager.form.stored_ssh_secret, StoredPassword::Loading);
                manager.form.form_save_ssh_secret = false;
                manager.save_profile(window, cx)
            })
            .expect("save leaves the form window available");

        assert_eq!(
            fixture.saved_ssh(&profile).as_deref(),
            Some("saved ssh secret")
        );
    }

    #[::core::prelude::v1::test]
    fn a_readable_inline_ssh_secret_fills_the_empty_input_when_the_read_completes() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = ssh_profile("readable ssh profile");
        fixture.seed_ssh(&profile, "saved ssh secret");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });

        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        assert_eq!(ssh_password_input(&window, &mut cx), "");
        cx.run_until_parked();

        assert_eq!(ssh_password_input(&window, &mut cx), "saved ssh secret");
        window
            .update(&mut cx, |manager, _window, _cx| {
                assert_eq!(manager.form.stored_ssh_secret, StoredPassword::Known);
                assert!(manager.form.form_save_ssh_secret);
            })
            .expect("edit window stays available");

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    #[::core::prelude::v1::test]
    fn an_ssh_secret_typed_before_the_read_completes_is_kept() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = ssh_profile("typed ssh profile");
        fixture.seed_ssh(&profile, "saved ssh secret");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });

        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        window
            .update(&mut cx, |manager, window, cx| {
                manager.access.input_ssh_password.update(cx, |input, cx| {
                    input.set_value("typed ssh secret", window, cx)
                });
            })
            .expect("edit window stays available");
        cx.run_until_parked();

        assert_eq!(ssh_password_input(&window, &mut cx), "typed ssh secret");

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    fn window_is_closed(
        window: &WindowHandle<ConnectionManagerWindow>,
        cx: &mut TestAppContext,
    ) -> bool {
        window.root(cx).is_err()
    }

    fn postgres_profile(name: &str) -> ConnectionProfile {
        let mut profile = ConnectionProfile::new(name, DbConfig::default_postgres());
        profile.save_password = true;
        profile
    }

    #[::core::prelude::v1::test]
    fn saving_while_the_read_is_pending_runs_after_it_and_deletes_a_readable_entry() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = sqlite_profile("deferred save profile");
        fixture.seed(&profile, "saved password");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });

        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        window
            .update(&mut cx, |manager, window, cx| {
                manager.form.form_save_password = false;
                manager.save_profile(window, cx)
            })
            .expect("edit window stays available");

        assert_eq!(fixture.saved(&profile).as_deref(), Some("saved password"));
        assert!(!window_is_closed(&window, &mut cx), "nothing ran yet");

        cx.run_until_parked();

        assert_eq!(
            fixture.saved(&profile),
            None,
            "the read showed the entry, so the user's opt-out deletes it"
        );
        assert!(window_is_closed(&window, &mut cx), "the save completed");
    }

    #[::core::prelude::v1::test]
    fn saving_while_the_read_is_pending_keeps_an_entry_the_locked_keyring_would_not_read() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = sqlite_profile("deferred locked save profile");
        fixture.seed(&profile, "saved password");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });
        fixture.read_fails.store(true, Ordering::SeqCst);

        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        window
            .update(&mut cx, |manager, window, cx| {
                manager.form.form_save_password = false;
                manager.save_profile(window, cx)
            })
            .expect("edit window stays available");
        cx.run_until_parked();

        assert_eq!(fixture.saved(&profile).as_deref(), Some("saved password"));
        assert!(window_is_closed(&window, &mut cx), "the save completed");
    }

    #[::core::prelude::v1::test]
    fn test_connection_while_the_read_is_pending_starts_after_it() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = sqlite_profile("deferred test profile");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });

        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        window
            .update(&mut cx, |manager, window, cx| {
                manager.test_connection(window, cx);
                assert!(
                    matches!(manager.test_status, TestStatus::None),
                    "not started yet"
                );
                assert_eq!(
                    manager.deferred_after_secrets_read,
                    Some(DeferredAction::TestConnection)
                );
            })
            .expect("edit window stays available");
        cx.run_until_parked();

        window
            .update(&mut cx, |manager, _window, _cx| {
                assert!(
                    !matches!(manager.test_status, TestStatus::None),
                    "the test ran"
                );
                assert_eq!(manager.deferred_after_secrets_read, None);
            })
            .expect("edit window stays available");

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    fn test_connection_task(
        app_state: &Entity<AppStateEntity>,
        cx: &mut TestAppContext,
    ) -> Option<dbflux_core::TaskSnapshot> {
        cx.read(|cx| {
            app_state
                .read(cx)
                .tasks()
                .recent_tasks(10)
                .into_iter()
                .find(|task| task.kind == dbflux_core::TaskKind::TestConnection)
        })
    }

    #[::core::prelude::v1::test]
    fn a_test_connection_shows_in_the_task_panel_and_completes() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let app_state_ok = test_app_state(
            &mut cx,
            SecretStoreFixture::new(PasswordSaveOutcome::Success),
        );
        let window = open_new_profile_window(app_state_ok.clone(), &mut cx);

        window
            .update(&mut cx, |manager, window, cx| {
                manager.test_connection(window, cx)
            })
            .expect("test connection starts");

        let started = test_connection_task(&app_state_ok, &mut cx).expect("a visible task");
        assert_eq!(started.status, dbflux_core::TaskStatus::Running);
        assert!(started.target.is_some(), "the task names its connection");

        cx.run_until_parked();

        let settled = test_connection_task(&app_state_ok, &mut cx).expect("the task");
        assert_eq!(settled.status, dbflux_core::TaskStatus::Completed);
        window
            .update(&mut cx, |manager, _, _| {
                assert!(matches!(manager.test_status, TestStatus::Success));
            })
            .expect("window available");
        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    #[::core::prelude::v1::test]
    fn cancelling_a_test_connection_reads_cancelling_until_the_worker_stops() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let app_state = test_app_state(
            &mut cx,
            SecretStoreFixture::new(PasswordSaveOutcome::Success),
        );
        let window = open_new_profile_window(app_state.clone(), &mut cx);

        window
            .update(&mut cx, |manager, window, cx| {
                manager.test_connection(window, cx)
            })
            .expect("test connection starts");
        let task_id = test_connection_task(&app_state, &mut cx)
            .expect("a visible task")
            .id;

        let outcome = app_state.update(&mut cx, |state, _| state.request_cancel_task(task_id));
        assert_eq!(outcome, dbflux_core::CancelRequestOutcome::Cancelling);
        assert_eq!(
            test_connection_task(&app_state, &mut cx)
                .expect("task")
                .status,
            dbflux_core::TaskStatus::Cancelling,
            "the worker has not confirmed that it stopped"
        );

        cx.run_until_parked();

        assert_eq!(
            test_connection_task(&app_state, &mut cx)
                .expect("task")
                .status,
            dbflux_core::TaskStatus::Cancelled
        );
        window
            .update(&mut cx, |manager, _, _| {
                assert!(matches!(manager.test_status, TestStatus::None));
                assert!(
                    manager.test_error.is_none(),
                    "a cancelled test is not an error"
                );
            })
            .expect("window available");
        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    #[::core::prelude::v1::test]
    fn a_save_request_outranks_a_test_request_while_the_read_is_pending() {
        assert_eq!(
            DeferredAction::merge(Some(DeferredAction::Save), DeferredAction::TestConnection),
            DeferredAction::Save
        );
        assert_eq!(
            DeferredAction::merge(Some(DeferredAction::TestConnection), DeferredAction::Save),
            DeferredAction::Save
        );
        assert_eq!(
            DeferredAction::merge(None, DeferredAction::TestConnection),
            DeferredAction::TestConnection
        );
    }

    #[::core::prelude::v1::test]
    fn a_password_source_switched_to_env_during_the_read_is_not_filled_or_saved() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = sqlite_profile("env switch profile");
        fixture.seed(&profile, "keyring secret");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });

        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        window
            .update(&mut cx, |manager, window, cx| {
                manager
                    .form
                    .password_value_source_selector
                    .update(cx, |selector, cx| {
                        selector.set_value_ref(
                            Some(&ValueRef::Env { key: String::new() }),
                            window,
                            cx,
                        );
                    });
            })
            .expect("edit window stays available");
        cx.run_until_parked();

        window
            .update(&mut cx, |manager, window, cx| {
                assert_eq!(manager.form.input_password.read(cx).value(), "");
                manager.form.input_password.update(cx, |input, cx| {
                    input.set_value("DBFLUX_TEST_PASSWORD", window, cx)
                });
                manager.save_profile(window, cx)
            })
            .expect("edit window stays available");

        let saved = cx.update(|cx| app_state.read(cx).profiles().to_vec());
        let value_ref = saved[0]
            .value_refs
            .get("password")
            .expect("the password keeps a value ref");
        assert!(
            matches!(value_ref, ValueRef::Env { key } if key == "DBFLUX_TEST_PASSWORD"),
            "got {value_ref:?}"
        );
        assert!(
            !format!("{:?}", saved[0].value_refs).contains("keyring secret"),
            "the keyring secret never reaches the profile"
        );
    }

    #[::core::prelude::v1::test]
    fn a_password_typed_then_cleared_during_the_read_stays_empty() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = sqlite_profile("cleared profile");
        fixture.seed(&profile, "saved password");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });

        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        window
            .update(&mut cx, |manager, window, cx| {
                manager.form.input_password.update(cx, |input, cx| {
                    input.insert("x", window, cx);
                    input.replace_all("", window, cx);
                });
                assert_eq!(manager.form.input_password.read(cx).value(), "");
            })
            .expect("edit window stays available");
        cx.run_until_parked();

        window
            .update(&mut cx, |manager, _window, cx| {
                assert_eq!(manager.form.stored_password, StoredPassword::Known);
                assert_eq!(manager.form.input_password.read(cx).value(), "");
            })
            .expect("edit window stays available");

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    #[::core::prelude::v1::test]
    fn the_uri_shows_the_password_once_the_read_fills_it() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = postgres_profile("uri profile");
        fixture.seed(&profile, "hunter2");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });

        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        let uri = |cx: &mut TestAppContext| {
            window
                .update(cx, |manager, _window, cx| {
                    manager
                        .form
                        .driver_inputs
                        .get("uri")
                        .expect("URI input")
                        .read(cx)
                        .value()
                        .to_string()
                })
                .expect("edit window stays available")
        };
        assert!(!uri(&mut cx).contains("hunter2"));
        cx.run_until_parked();

        assert!(uri(&mut cx).contains("hunter2"), "uri: {}", uri(&mut cx));

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    #[::core::prelude::v1::test]
    fn an_ssh_method_changed_during_the_read_leaves_both_ssh_inputs_empty() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = ssh_profile("method switch profile");
        fixture.seed_ssh(&profile, "saved ssh secret");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });

        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        window
            .update(&mut cx, |manager, _window, _cx| {
                manager.access.ssh_auth_method = crate::ssh_shared::SshAuthSelection::PrivateKey;
            })
            .expect("edit window stays available");
        cx.run_until_parked();

        window
            .update(&mut cx, |manager, _window, cx| {
                assert_eq!(manager.access.input_ssh_password.read(cx).value(), "");
                assert_eq!(manager.access.input_ssh_key_passphrase.read(cx).value(), "");
                assert_eq!(
                    manager.form.stored_ssh_secret,
                    StoredPassword::Unreadable,
                    "the entry was never shown, so saving must not delete it"
                );
            })
            .expect("edit window stays available");

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    #[::core::prelude::v1::test]
    fn a_locked_keyring_reports_once_for_the_password_and_the_ssh_secret() {
        let mut cx = TestAppContext::single();
        let host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = ssh_profile("fully locked profile");
        fixture.seed(&profile, "saved password");
        fixture.seed_ssh(&profile, "saved ssh secret");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });
        fixture.read_fails.store(true, Ordering::SeqCst);

        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        cx.run_until_parked();

        assert_eq!(cx.update(|cx| host.read(cx).toast_count()), 1);
        assert_eq!(
            cx.update(|cx| host.read(cx).last_toast_title()),
            Some(KEYRING_SECRETS_READ_ERROR.to_string())
        );

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    #[::core::prelude::v1::test]
    fn a_locked_keyring_with_only_the_ssh_secret_failing_uses_the_secrets_summary() {
        let mut cx = TestAppContext::single();
        let host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = ssh_profile("ssh only locked profile");
        fixture.seed_ssh(&profile, "saved ssh secret");
        fixture.fail_reads_of(profile.ssh_secret_ref());
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });

        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        cx.run_until_parked();

        assert_eq!(cx.update(|cx| host.read(cx).toast_count()), 1);
        assert_eq!(
            cx.update(|cx| host.read(cx).last_toast_title()),
            Some(KEYRING_SECRETS_READ_ERROR.to_string())
        );

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    /// A Postgres profile bound to a saved tunnel profile that keeps its secret.
    fn bound_tunnel_fixture(
        cx: &mut TestAppContext,
        fixture: &SecretStoreFixture,
    ) -> (
        Entity<AppStateEntity>,
        ConnectionProfile,
        dbflux_core::SshTunnelProfile,
    ) {
        let app_state = test_app_state(cx, fixture.clone());
        let tunnel = dbflux_core::SshTunnelProfile::new(
            "saved tunnel",
            SshTunnelConfig {
                host: "bastion.example".to_string(),
                port: 22,
                user: "tunnel".to_string(),
                auth_method: dbflux_core::SshAuthMethod::Password,
                ssh_config_host: None,
            },
        );
        assert!(tunnel.save_secret);

        let mut profile = ConnectionProfile::new("bound profile", DbConfig::default_postgres());
        if let DbConfig::Postgres {
            ssh_tunnel_profile_id,
            ..
        } = &mut profile.config
        {
            *ssh_tunnel_profile_id = Some(tunnel.id);
        }
        profile.access_kind = Some(AccessKind::Ssh {
            ssh_tunnel_profile_id: tunnel.id,
        });

        app_state.update(cx, |state, _| {
            state.add_ssh_tunnel(tunnel.clone());
            state.add_profile_in_folder(profile.clone(), None)
        });
        (app_state, profile, tunnel)
    }

    #[::core::prelude::v1::test]
    fn a_bound_tunnel_secret_fills_the_empty_input_when_the_read_completes() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let (app_state, profile, tunnel) = bound_tunnel_fixture(&mut cx, &fixture);
        fixture.seed_ref(&tunnel.secret_ref(), "tunnel secret");

        let window = open_untouched_edit_window(app_state, profile, &mut cx);
        assert_eq!(ssh_password_input(&window, &mut cx), "");
        cx.run_until_parked();

        assert_eq!(ssh_password_input(&window, &mut cx), "tunnel secret");
        window
            .update(&mut cx, |manager, _window, _cx| {
                assert!(manager.form.form_save_ssh_secret);
            })
            .expect("edit window stays available");

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    #[::core::prelude::v1::test]
    fn a_connection_whose_saved_tunnel_is_not_here_is_edited_and_keeps_the_id() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture);
        let missing = uuid::Uuid::new_v4();
        let mut profile = ConnectionProfile::new("waits", DbConfig::default_postgres());
        profile.access_kind = Some(AccessKind::Ssh {
            ssh_tunnel_profile_id: missing,
        });
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });

        let window = open_untouched_edit_window(app_state, profile, &mut cx);
        cx.run_until_parked();

        window
            .update(&mut cx, |manager, window, cx| {
                manager.form.input_name.update(cx, |input, cx| {
                    input.set_value("renamed", window, cx);
                });
                assert!(
                    manager.validate_form(true, cx),
                    "{:?}",
                    manager.validation_errors
                );

                let built = manager.build_profile(cx).expect("a profile");
                assert_eq!(built.name, "renamed");
                assert_eq!(
                    built.access_kind,
                    Some(AccessKind::Ssh {
                        ssh_tunnel_profile_id: missing,
                    })
                );
                window.remove_window();
            })
            .expect("edit window stays available");
    }

    #[::core::prelude::v1::test]
    fn an_unreadable_bound_tunnel_secret_reports_once() {
        let mut cx = TestAppContext::single();
        let host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let (app_state, profile, tunnel) = bound_tunnel_fixture(&mut cx, &fixture);
        fixture.seed_ref(&tunnel.secret_ref(), "tunnel secret");
        fixture.fail_reads_of(tunnel.secret_ref());

        let window = open_untouched_edit_window(app_state, profile, &mut cx);
        cx.run_until_parked();

        assert_eq!(ssh_password_input(&window, &mut cx), "");
        assert_eq!(cx.update(|cx| host.read(cx).toast_count()), 1);
        assert_eq!(
            cx.update(|cx| host.read(cx).last_toast_title()),
            Some(KEYRING_SECRETS_READ_ERROR.to_string())
        );

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    #[::core::prelude::v1::test]
    fn a_password_typed_before_the_keyring_read_completes_is_kept() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let profile = sqlite_profile("typed first profile");
        fixture.seed(&profile, "saved password");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });

        let window = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        window
            .update(&mut cx, |manager, window, cx| {
                manager.form.input_password.update(cx, |input, cx| {
                    input.set_value("typed password", window, cx)
                });
            })
            .expect("edit window stays available");
        cx.run_until_parked();

        let (stored_password, password_value) = window
            .update(&mut cx, |manager, _window, cx| {
                (
                    manager.form.stored_password,
                    manager.form.input_password.read(cx).value().to_string(),
                )
            })
            .expect("edit window stays available");
        assert_eq!(stored_password, StoredPassword::Known);
        assert_eq!(password_value, "typed password");

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }

    /// The Save button shows the keymap's Save shortcut, and pressing it
    /// saves from the form, whether a field is being edited or not.
    #[::core::prelude::v1::test]
    fn the_save_shortcut_saves_the_connection() {
        let mut cx = TestAppContext::single();
        init_form_test_runtime(&mut cx);
        cx.update(dbflux_ui_base::keymap::init_keymap);
        let app_state = test_app_state(
            &mut cx,
            SecretStoreFixture::new(PasswordSaveOutcome::Success),
        );
        let window = open_new_profile_window(app_state.clone(), &mut cx);

        window
            .update(&mut cx, |manager, window, cx| {
                manager.edit_state = EditState::Navigating;
                window.focus(&manager.focus_handle, cx);
            })
            .expect("the form focuses");
        cx.run_until_parked();

        #[cfg(target_os = "macos")]
        cx.simulate_keystrokes(window.into(), "cmd-s");
        #[cfg(not(target_os = "macos"))]
        cx.simulate_keystrokes(window.into(), "ctrl-s");

        assert!(
            window.root(&mut cx).is_err(),
            "the shortcut saves and closes the form window"
        );
        assert!(
            cx.update(|cx| !app_state.read(cx).profiles().is_empty()),
            "the profile is persisted"
        );
    }

    /// Left and Right on "Enter as" switch between Fields and Connection URI
    /// instead of leaving the row.
    #[::core::prelude::v1::test]
    fn arrows_switch_enter_as_between_fields_and_uri() {
        let mut cx = TestAppContext::single();
        init_form_test_runtime(&mut cx);
        cx.update(dbflux_ui_base::keymap::init_keymap);
        let app_state = test_app_state(
            &mut cx,
            SecretStoreFixture::new(PasswordSaveOutcome::Success),
        );
        let window = cx
            .foreground_executor()
            .block_test(cx.update(|cx| {
                cx.open_window(WindowOptions::default(), move |window, cx| {
                    cx.new(|cx| ConnectionManagerWindow::new(app_state, window, cx))
                })
            }))
            .expect("connection manager window opens");

        window
            .update(&mut cx, |manager, window, cx| {
                manager.select_driver("postgres", window, cx);
                manager.edit_state = EditState::Navigating;
                manager.form_focus = FormFocus::UseUri;
                window.focus(&manager.focus_handle, cx);
            })
            .expect("the form focuses");
        cx.run_until_parked();

        let uses_uri = |cx: &mut TestAppContext| {
            window
                .update(cx, |manager, _, _| {
                    manager
                        .form
                        .checkbox_states
                        .get("use_uri")
                        .copied()
                        .unwrap_or(false)
                })
                .expect("window is open")
        };

        cx.simulate_keystrokes(window.into(), "right");
        assert!(uses_uri(&mut cx), "Right picks Connection URI");
        window
            .update(&mut cx, |manager, _, cx| {
                let uri = manager
                    .form
                    .driver_inputs
                    .get("uri")
                    .unwrap()
                    .read(cx)
                    .value();
                assert_eq!(
                    uri.as_ref(),
                    "postgresql://postgres@localhost:5432/postgres"
                );
            })
            .unwrap();
        assert_eq!(
            window
                .update(&mut cx, |manager, _, _| manager.form_focus)
                .expect("window is open"),
            FormFocus::UseUri,
            "the cursor stays on the field"
        );

        cx.simulate_keystrokes(window.into(), "left");
        assert!(!uses_uri(&mut cx), "Left picks Fields again");

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .log_err();
    }

    fn open_driver_picker(cx: &mut TestAppContext) -> WindowHandle<ConnectionManagerWindow> {
        init_form_test_runtime(cx);
        cx.update(dbflux_ui_base::keymap::init_keymap);
        let app_state = test_app_state(cx, SecretStoreFixture::new(PasswordSaveOutcome::Success));

        let window = cx
            .foreground_executor()
            .block_test(cx.update(|cx| {
                cx.open_window(WindowOptions::default(), move |window, cx| {
                    cx.new(|cx| ConnectionManagerWindow::new(app_state, window, cx))
                })
            }))
            .expect("connection manager window opens");
        cx.run_until_parked();

        window
    }

    /// Letters bound to navigation in the connection manager reach a focused
    /// text field as text.
    #[::core::prelude::v1::test]
    fn navigation_letters_type_into_the_driver_filter() {
        let mut cx = TestAppContext::single();
        let window = open_driver_picker(&mut cx);

        window
            .update(&mut cx, |manager, window, cx| {
                manager
                    .form
                    .driver_filter_input
                    .update(cx, |input, cx| input.focus(window, cx));
            })
            .expect("the filter focuses");
        cx.run_until_parked();

        cx.simulate_keystrokes(window.into(), "j k h l /");

        let filter = window
            .update(&mut cx, |manager, _, cx| manager.current_driver_filter(cx))
            .expect("window is open");
        assert_eq!(filter, "jkhl/");

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .log_err();
    }

    /// With no text field focused, `j` and `k` still move through the drivers.
    #[::core::prelude::v1::test]
    fn navigation_letters_move_the_driver_selection_outside_text_fields() {
        let mut cx = TestAppContext::single();
        let window = open_driver_picker(&mut cx);

        window
            .update(&mut cx, |manager, window, cx| {
                window.focus(&manager.focus_handle, cx);
            })
            .expect("the picker focuses");
        cx.run_until_parked();

        let selected = |cx: &mut TestAppContext| {
            window
                .update(cx, |manager, _, _| manager.driver_focus.index())
                .expect("window is open")
        };

        cx.simulate_keystrokes(window.into(), "j");
        assert_ne!(selected(&mut cx), 0, "`j` moves the selection");

        cx.simulate_keystrokes(window.into(), "k");
        assert_eq!(selected(&mut cx), 0, "`k` moves it back");

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .log_err();
    }

    /// Opens a keymap-driven PostgreSQL form with the keyboard in the form.
    fn open_postgres_form(cx: &mut TestAppContext) -> WindowHandle<ConnectionManagerWindow> {
        open_postgres_form_with(cx, |_| {})
    }

    /// [`open_postgres_form`] after `seed` prepares the app state.
    fn open_postgres_form_with(
        cx: &mut TestAppContext,
        seed: impl FnOnce(&mut AppStateEntity),
    ) -> WindowHandle<ConnectionManagerWindow> {
        init_form_test_runtime(cx);
        cx.update(dbflux_ui_base::keymap::init_keymap);
        let app_state = test_app_state(cx, SecretStoreFixture::new(PasswordSaveOutcome::Success));
        app_state.update(cx, |state, _| seed(state));
        let window = cx
            .foreground_executor()
            .block_test(cx.update(|cx| {
                cx.open_window(WindowOptions::default(), move |window, cx| {
                    cx.new(|cx| ConnectionManagerWindow::new(app_state, window, cx))
                })
            }))
            .expect("connection manager window opens");

        window
            .update(cx, |manager, window, cx| {
                manager.select_driver("postgres", window, cx);
                manager.edit_state = EditState::Navigating;
                manager.form_focus = FormFocus::Name;
                window.focus(&manager.focus_handle, cx);
            })
            .expect("the form focuses");
        cx.run_until_parked();

        window
    }

    fn form_state(
        window: WindowHandle<ConnectionManagerWindow>,
        cx: &mut TestAppContext,
    ) -> (FormFocus, EditState, super::super::ActiveTab) {
        window
            .update(cx, |manager, _, _| {
                (manager.form_focus, manager.edit_state, manager.active_tab)
            })
            .expect("window is open")
    }

    /// Down and Up move the form cursor like j and k, and while a field is
    /// edited they, Ctrl+L and Ctrl+H leave it: Down and Up for the next or
    /// previous field, Ctrl+L and Ctrl+H for the next or previous tab.
    #[::core::prelude::v1::test]
    fn arrows_and_tab_chords_move_on_from_the_form_and_its_fields() {
        let mut cx = TestAppContext::single();
        use super::super::ActiveTab;

        let window = open_postgres_form(&mut cx);

        cx.simulate_keystrokes(window.into(), "down");
        assert_eq!(form_state(window, &mut cx).0, FormFocus::Environment);

        cx.simulate_keystrokes(window.into(), "up");
        assert_eq!(form_state(window, &mut cx).0, FormFocus::Name);

        cx.simulate_keystrokes(window.into(), "enter");
        assert_eq!(form_state(window, &mut cx).1, EditState::Editing);

        cx.simulate_keystrokes(window.into(), "down");
        assert_eq!(
            form_state(window, &mut cx),
            (
                FormFocus::Environment,
                EditState::Navigating,
                ActiveTab::Main
            ),
            "Down leaves the name field for the next one"
        );

        cx.simulate_keystrokes(window.into(), "up enter");
        assert_eq!(form_state(window, &mut cx).1, EditState::Editing);

        cx.simulate_keystrokes(window.into(), "up");
        assert_eq!(
            form_state(window, &mut cx).1,
            EditState::Navigating,
            "Up leaves the field"
        );

        cx.simulate_keystrokes(window.into(), "down up enter ctrl-l");
        let (_, edit_state, tab) = form_state(window, &mut cx);
        assert_eq!(
            (edit_state, tab),
            (EditState::Navigating, ActiveTab::Access),
            "Ctrl+L leaves the field for the next tab"
        );

        window
            .update(&mut cx, |manager, window, cx| {
                manager.active_tab = ActiveTab::Main;
                manager.form_focus = FormFocus::Name;
                window.focus(&manager.focus_handle, cx);
            })
            .expect("window is open");
        cx.simulate_keystrokes(window.into(), "enter ctrl-h");
        let (_, edit_state, tab) = form_state(window, &mut cx);
        assert_eq!(
            (edit_state, tab),
            (EditState::Navigating, ActiveTab::Diagnostics),
            "Ctrl+H leaves the field for the previous tab"
        );

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .log_err();
    }

    /// The ring reaches the transport section after the password: the SSL
    /// mode is a stop whose choice Left and Right change.
    #[::core::prelude::v1::test]
    fn the_form_ring_reaches_the_ssl_mode() {
        let mut cx = TestAppContext::single();
        use super::super::MainExtraStop;

        let window = open_postgres_form(&mut cx);

        let ssl_stop = window
            .update(&mut cx, |manager, window, cx| {
                manager.form_focus = FormFocus::TestConnection;
                window.focus(&manager.focus_handle, cx);
                manager.main_extra_focus_for_ssl_mode()
            })
            .expect("window is open")
            .expect("PostgreSQL offers SSL modes");

        cx.simulate_keystrokes(window.into(), "k");
        let stops = window
            .update(&mut cx, |manager, _, _| manager.main_extra_stops())
            .expect("window is open");
        assert_eq!(
            form_state(window, &mut cx).0,
            FormFocus::MainExtra((stops.len() - 1) as u8),
            "k from Test connection lands on the last extra stop"
        );

        window
            .update(&mut cx, |manager, _, _| manager.form_focus = ssl_stop)
            .expect("window is open");
        assert!(matches!(
            stops.get(match ssl_stop {
                FormFocus::MainExtra(index) => index as usize,
                _ => usize::MAX,
            }),
            Some(MainExtraStop::SslMode)
        ));

        let ssl_mode = |cx: &mut TestAppContext| {
            window
                .update(cx, |manager, _, _| manager.form.selected_ssl_mode.clone())
                .expect("window is open")
        };
        let before = ssl_mode(&mut cx);

        cx.simulate_keystrokes(window.into(), "right");
        assert_ne!(ssl_mode(&mut cx), before, "Right picks the next SSL mode");
        assert_eq!(form_state(window, &mut cx).0, ssl_stop, "the cursor stays");

        cx.simulate_keystrokes(window.into(), "left");
        assert_eq!(ssl_mode(&mut cx), before, "Left picks it back");

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .log_err();
    }

    #[::core::prelude::v1::test]
    fn rds_iam_can_be_enabled_and_reopened_in_the_postgres_form() {
        let mut cx = TestAppContext::single();
        let form = open_postgres_form(&mut cx);
        form.update(&mut cx, |manager, _, _| {
            let index = manager.main_extra_stops().iter().position(|stop| matches!(stop, super::super::MainExtraStop::DriverField(field) if field.id == "rds_iam")).expect("RDS IAM keyboard stop");
            manager.form_focus = FormFocus::MainExtra(index as u8);
        }).unwrap();
        cx.simulate_keystrokes(form.into(), "enter");
        let (state, profile) = form
            .update(&mut cx, |manager, window, cx| {
                manager.set_uri_mode(true, window, cx);
                let uri = manager
                    .form
                    .driver_inputs
                    .get("uri")
                    .unwrap()
                    .read(cx)
                    .value();
                assert!(uri.ends_with("?dbfluxAuth=rds-iam"));
                manager.set_uri_mode(false, window, cx);
                (
                    manager.app_state.clone(),
                    manager.build_profile(cx).unwrap(),
                )
            })
            .unwrap();

        assert!(!profile.save_password);
        let edit = open_edit_profile_window(state, profile, &mut cx);
        edit.update(&mut cx, |manager, window, cx| {
            let profile = manager.build_profile(cx).unwrap();
            assert!(
                manager
                    .form
                    .selected_driver
                    .as_ref()
                    .unwrap()
                    .generated_password(&profile)
                    .is_some()
            );
            manager.set_uri_mode(true, window, cx);
            let uri_input = manager.form.driver_inputs.get("uri").unwrap().clone();
            uri_input.update(cx, |input, cx| {
                let uri = input.value();
                input.set_value(
                    uri.strip_suffix("?dbfluxAuth=rds-iam").unwrap().to_owned(),
                    window,
                    cx,
                );
            });
            manager.sync_uri_to_fields(window, cx);
            assert_eq!(manager.form.checkbox_states.get("rds_iam"), Some(&false));
        })
        .unwrap();
    }

    #[::core::prelude::v1::test]
    fn switching_to_uri_preserves_tls_options_when_the_fields_match() {
        let mut cx = TestAppContext::single();
        let form = open_postgres_form(&mut cx);
        form.update(&mut cx, |manager, window, cx| {
            manager.set_uri_mode(true, window, cx);
            let input = manager.form.driver_inputs.get("uri").unwrap().clone();
            let uri =
                "postgres://reader@db.example/app?sslmode=verify-full&application_name=reports";
            input.update(cx, |state, cx| state.set_value(uri, window, cx));
            manager.set_uri_mode(false, window, cx);
            manager.set_uri_mode(true, window, cx);
            assert_eq!(input.read(cx).value().as_ref(), uri);
        })
        .unwrap();
    }

    #[::core::prelude::v1::test]
    fn rds_iam_checkbox_edits_only_its_uri_option() {
        let mut cx = TestAppContext::single();
        let form = open_postgres_form(&mut cx);
        form.update(&mut cx, |manager, window, cx| {
            manager.set_uri_mode(true, window, cx);
            let input = manager.form.driver_inputs.get("uri").unwrap().clone();
            let uri = "postgres://db%20reader@db.example:5433/app?awsRegion=us-east-1&DBFLUX%41uth=RDS-IAM&sslrootcert=%2Ftmp%2Fca.pem";
            input.update(cx, |state, cx| state.set_value(uri, window, cx));
            manager.sync_uri_to_fields(window, cx);
            manager.set_driver_checkbox("rds_iam", false, window, cx);
            let plain = "postgres://db%20reader@db.example:5433/app?awsRegion=us-east-1&sslrootcert=%2Ftmp%2Fca.pem";
            assert_eq!(input.read(cx).value().as_ref(), plain);
            let edited = plain.replace("/app?", "/other?");
            input.update(cx, |state, cx| state.set_value(edited.clone(), window, cx));
            manager.sync_uri_to_fields(window, cx);
            assert_eq!(manager.form.checkbox_states.get("rds_iam"), Some(&false));
            manager.set_driver_checkbox("rds_iam", true, window, cx);
            assert_eq!(input.read(cx).value().as_ref(), format!("{edited}&dbfluxAuth=rds-iam"));
            manager.sync_uri_to_fields(window, cx);
            assert_eq!(manager.form.checkbox_states.get("rds_iam"), Some(&true));
        }).unwrap();
    }

    #[::core::prelude::v1::test]
    fn rds_iam_uri_only_options_survive_fields_switch_and_reopening_with_ssm() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let app_state = test_app_state(
            &mut cx,
            SecretStoreFixture::new(PasswordSaveOutcome::Success),
        );
        let ssm_id = uuid::Uuid::new_v4();
        let mut profile = postgres_profile("IAM reader");
        let original_uri = "postgres://reader@db.example/app?dbfluxAuth=rds-iam&awsProfile=reader&awsRegion=eu-west-1";
        if let DbConfig::Postgres { uri, use_uri, .. } = &mut profile.config {
            *use_uri = true;
            *uri = Some(original_uri.into());
        }
        profile.access_kind = Some(dbflux_core::AccessKind::Managed {
            provider: "aws-ssm".into(),
            params: [
                ("instance_id".into(), "i-test".into()),
                ("region".into(), "eu-west-1".into()),
                ("remote_port".into(), "5432".into()),
                ("auth_profile_id".into(), ssm_id.to_string()),
            ]
            .into(),
        });
        cx.update(dbflux_ui_base::keymap::init_keymap);
        let form = open_untouched_edit_window(app_state, profile, &mut cx);
        let mut visual = gpui::VisualTestContext::from_window(form.into(), &cx);
        visual.run_until_parked();
        let fields = visual
            .debug_bounds("segmented-enter-as-fields")
            .expect("Fields segment");
        visual.simulate_click(fields.center(), gpui::Modifiers::default());
        visual.run_until_parked();
        form.update(&mut cx, |manager, window, cx| {
            assert!(
                manager
                    .validation_errors
                    .iter()
                    .any(|error| error.contains("awsRegion"))
            );
            manager.validation_errors.clear();
            manager.form_focus = FormFocus::UseUri;
            manager.edit_state = EditState::Navigating;
            window.focus(&manager.focus_handle, cx);
        })
        .unwrap();
        cx.simulate_keystrokes(form.into(), "left");
        form.update(&mut cx, |manager, _, cx| {
            assert_eq!(manager.access.selected_ssm_auth_profile_id, Some(ssm_id));
            assert!(manager.validation_errors.iter().any(|e| e.contains("awsProfile") && e.contains("awsRegion")));
            let rebuilt = manager.build_profile(cx).unwrap();
            assert_eq!(rebuilt.auth_profile_id, None);
            assert!(matches!(rebuilt.config, DbConfig::Postgres { use_uri: true, uri: Some(uri), .. } if uri == original_uri));
            assert!(matches!(rebuilt.access_kind, Some(dbflux_core::AccessKind::Managed { params, .. }) if params.get("auth_profile_id") == Some(&ssm_id.to_string())));
        }).unwrap();
    }

    #[::core::prelude::v1::test]
    fn rds_iam_uri_edit_preserves_iam_and_an_unread_keyring_entry() {
        let mut cx = TestAppContext::single();
        let _host = init_form_test_runtime(&mut cx);
        let fixture = SecretStoreFixture::new(PasswordSaveOutcome::Success);
        let app_state = test_app_state(&mut cx, fixture.clone());
        let mut profile = postgres_profile("IAM reader");
        if let DbConfig::Postgres { uri, use_uri, .. } = &mut profile.config {
            *use_uri = true;
            *uri = Some("postgres://reader@db.example/app?dbfluxAuth=rds-iam".into());
        }
        fixture.seed(&profile, "previous password");
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });
        let form = open_untouched_edit_window(app_state.clone(), profile.clone(), &mut cx);
        cx.run_until_parked();
        form.update(&mut cx, |manager, window, cx| {
            assert_eq!(manager.form.stored_password, StoredPassword::Skipped);
            assert_eq!(
                manager.password_placeholder(true, cx),
                manager.secret_field_label(cx)
            );
            assert_eq!(manager.form.checkbox_states.get("rds_iam"), Some(&true));
            let uri_input = manager.form.driver_inputs.get("uri").unwrap().clone();
            uri_input.update(cx, |input, cx| {
                input.set_value("postgres://reader@db.example/app", window, cx)
            });
            manager.sync_uri_to_fields(window, cx);
            assert_eq!(manager.form.checkbox_states.get("rds_iam"), Some(&false));
            manager.form.checkbox_states.insert("rds_iam".into(), true);
            uri_input.update(cx, |input, cx| {
                input.set_value("postgres://reader@db.example/other", window, cx)
            });
            manager.sync_uri_to_fields(window, cx);
            assert_eq!(manager.form.checkbox_states.get("rds_iam"), Some(&true));
            uri_input.update(cx, |input, cx| {
                input.set_value(
                    "postgres://reader@db.example/app?dbfluxAuth=rds-iam",
                    window,
                    cx,
                )
            });
            manager.set_uri_mode(false, window, cx);
            manager
                .form
                .driver_inputs
                .get("database")
                .unwrap()
                .update(cx, |input, cx| {
                    input.set_value("renamed", window, cx);
                });
            manager.sync_fields_to_uri(window, cx);
            manager.set_uri_mode(true, window, cx);
            assert!(
                uri_input
                    .read(cx)
                    .value()
                    .ends_with("/renamed?dbfluxAuth=rds-iam")
            );
            manager.set_uri_mode(false, window, cx);
            assert_eq!(manager.form.checkbox_states.get("rds_iam"), Some(&true));
            manager
                .form
                .password_value_source_selector
                .update(cx, |selector, cx| {
                    selector.set_value_ref(
                        Some(&ValueRef::secret("aws", "ignored", None)),
                        window,
                        cx,
                    );
                });
            assert!(
                manager.validate_form(true, cx),
                "{:?}",
                manager.validation_errors
            );
            let rebuilt = manager.build_profile(cx).unwrap();
            assert!(
                manager
                    .form
                    .selected_driver
                    .as_ref()
                    .unwrap()
                    .generated_password(&rebuilt)
                    .is_some()
            );
            assert!(!rebuilt.value_refs.contains_key("password"));
            manager.save_profile(window, cx);
        })
        .unwrap();
        assert_eq!(
            fixture.saved(&profile).as_deref(),
            Some("previous password")
        );
        assert!(window_is_closed(&form, &mut cx));
    }

    /// Editing a profile keeps its custom environment and rule override, which
    /// the form has no control for yet; picking a built-in environment chip
    /// replaces the custom environment but keeps the override.
    #[::core::prelude::v1::test]
    fn editing_keeps_custom_environment_and_rule_override() {
        let mut cx = TestAppContext::single();

        let window = open_postgres_form(&mut cx);
        let mut profile = window
            .update(&mut cx, |manager, _, cx| manager.build_profile(cx))
            .expect("window is open")
            .expect("the form builds a profile");
        let custom = uuid::Uuid::new_v4();
        profile.custom_environment_id = Some(custom);
        profile.environment_rule_override = Some(dbflux_core::EnvironmentRule::ReadOnly);

        let app_state = window
            .update(&mut cx, |manager, _, _| manager.app_state.clone())
            .expect("window is open");
        let edit_window = cx
            .foreground_executor()
            .block_test(cx.update(|cx| {
                cx.open_window(WindowOptions::default(), move |window, cx| {
                    cx.new(|cx| {
                        ConnectionManagerWindow::new_for_edit(app_state, &profile, window, cx)
                    })
                })
            }))
            .expect("connection manager edit window opens");

        let rebuilt = edit_window
            .update(&mut cx, |manager, _, cx| manager.build_profile(cx))
            .expect("edit window is open")
            .expect("the edit form builds a profile");
        assert_eq!(rebuilt.custom_environment_id, Some(custom));
        assert_eq!(
            rebuilt.environment_rule_override,
            Some(dbflux_core::EnvironmentRule::ReadOnly)
        );

        edit_window
            .update(&mut cx, |manager, _, _| {
                manager.form_focus = FormFocus::Environment;
                manager.form.environment_cursor = Some(0);
            })
            .expect("edit window is open");
        cx.simulate_keystrokes(edit_window.into(), "enter");

        let after_chip = edit_window
            .update(&mut cx, |manager, _, cx| manager.build_profile(cx))
            .expect("edit window is open")
            .expect("the edit form builds a profile");
        assert_eq!(
            after_chip.environment,
            Some(dbflux_core::ConnectionEnvironment::Production)
        );
        assert_eq!(after_chip.custom_environment_id, None);
        assert_eq!(
            after_chip.environment_rule_override,
            Some(dbflux_core::EnvironmentRule::ReadOnly)
        );
    }

    /// A form whose selected custom environment no longer exists in the
    /// catalog refuses to save, saying which field to fix.
    #[::core::prelude::v1::test]
    fn saving_refuses_a_custom_environment_that_no_longer_exists() {
        let mut cx = TestAppContext::single();

        let window = open_postgres_form(&mut cx);
        let not_found = || dbflux_i18n::t!("form.validation.environment_not_found").to_string();
        window
            .update(&mut cx, |manager, _, cx| {
                let custom = uuid::Uuid::new_v4();
                manager.app_state.update(cx, |state, _| {
                    state
                        .save_custom_environment(
                            custom,
                            "QA".to_string(),
                            dbflux_core::EnvironmentTone::Success,
                            dbflux_core::EnvironmentRule::None,
                        )
                        .expect("add the custom environment");
                });

                manager.form.custom_environment_id = Some(custom);
                let _ = manager.validate_form(true, cx);
                assert!(
                    !manager.validation_errors.contains(&not_found()),
                    "an environment the catalog still has is not a validation error"
                );

                manager.form.custom_environment_id = Some(uuid::Uuid::new_v4());

                assert!(
                    !manager.validate_form(true, cx),
                    "the save is refused for an environment the catalog lost"
                );
                assert!(manager.validation_errors.contains(&not_found()));
            })
            .expect("window is open");
    }

    /// A custom environment is a chip after the built-in ones: picking it
    /// sets `custom_environment_id` and no built-in environment, picking a
    /// built-in chip clears it again.
    #[::core::prelude::v1::test]
    fn a_custom_environment_chip_sets_the_custom_environment() {
        let mut cx = TestAppContext::single();

        let window = open_postgres_form(&mut cx);
        let custom = uuid::Uuid::new_v4();
        window
            .update(&mut cx, |manager, _, cx| {
                manager.app_state.update(cx, |state, _| {
                    state
                        .save_custom_environment(
                            custom,
                            "QA".to_string(),
                            dbflux_core::EnvironmentTone::Success,
                            dbflux_core::EnvironmentRule::None,
                        )
                        .expect("add the custom environment");
                });
                manager.form_focus = FormFocus::Environment;
                // Production, Staging, Development, then the custom chip.
                manager.form.environment_cursor = Some(3);
            })
            .expect("window is open");
        cx.simulate_keystrokes(window.into(), "enter");

        let profile = window
            .update(&mut cx, |manager, _, cx| manager.build_profile(cx))
            .expect("window is open")
            .expect("the form builds a profile");
        assert_eq!(profile.custom_environment_id, Some(custom));
        assert_eq!(profile.environment, None);

        window
            .update(&mut cx, |manager, _, _| {
                manager.form_focus = FormFocus::Environment;
                manager.form.environment_cursor = Some(1);
            })
            .expect("window is open");
        cx.simulate_keystrokes(window.into(), "enter");

        let profile = window
            .update(&mut cx, |manager, _, cx| manager.build_profile(cx))
            .expect("window is open")
            .expect("the form builds a profile");
        assert_eq!(profile.custom_environment_id, None);
        assert_eq!(
            profile.environment,
            Some(dbflux_core::ConnectionEnvironment::Staging)
        );
    }

    /// The safety rule row is a ring stop: Enter opens the dropdown, J moves
    /// to a rule, Enter picks it and the saved profile carries it; picking
    /// "Use environment rule" clears the override again.
    #[::core::prelude::v1::test]
    fn the_safety_rule_dropdown_sets_and_clears_the_override() {
        let mut cx = TestAppContext::single();

        let window = open_postgres_form(&mut cx);
        let override_of = |window: WindowHandle<ConnectionManagerWindow>,
                           cx: &mut TestAppContext| {
            window
                .update(cx, |manager, _, cx| manager.build_profile(cx))
                .expect("window is open")
                .expect("the form builds a profile")
                .environment_rule_override
        };

        window
            .update(&mut cx, |manager, _, _| {
                manager.form_focus = FormFocus::SafetyRule;
            })
            .expect("window is open");
        assert_eq!(override_of(window, &mut cx), None, "no override at first");

        cx.simulate_keystrokes(window.into(), "enter j enter");
        assert_eq!(
            override_of(window, &mut cx),
            Some(dbflux_core::EnvironmentRule::WarnOnly)
        );

        cx.simulate_keystrokes(window.into(), "enter j enter");
        assert_eq!(
            override_of(window, &mut cx),
            Some(dbflux_core::EnvironmentRule::TypedConfirmation)
        );

        cx.simulate_keystrokes(window.into(), "enter k k enter");
        assert_eq!(override_of(window, &mut cx), None);
    }

    /// Editing a profile shows its override in the dropdown, and the dropdown
    /// lists "Use environment rule" first and never "No rule".
    #[::core::prelude::v1::test]
    fn editing_shows_the_override_and_offers_no_no_rule_row() {
        let mut cx = TestAppContext::single();

        let window = open_postgres_form(&mut cx);
        let mut profile = window
            .update(&mut cx, |manager, _, cx| manager.build_profile(cx))
            .expect("window is open")
            .expect("the form builds a profile");
        profile.environment_rule_override = Some(dbflux_core::EnvironmentRule::BlockDestructive);

        let app_state = window
            .update(&mut cx, |manager, _, _| manager.app_state.clone())
            .expect("window is open");
        let edit_window = cx
            .foreground_executor()
            .block_test(cx.update(|cx| {
                cx.open_window(WindowOptions::default(), move |window, cx| {
                    cx.new(|cx| {
                        ConnectionManagerWindow::new_for_edit(app_state, &profile, window, cx)
                    })
                })
            }))
            .expect("connection manager edit window opens");

        let (value, labels) = edit_window
            .update(&mut cx, |manager, _, cx| {
                let dropdown = manager.form.safety_rule_dropdown.read(cx);
                (
                    dropdown.selected_value(),
                    ConnectionManagerWindow::safety_rule_items()
                        .into_iter()
                        .map(|item| item.label.to_string())
                        .collect::<Vec<_>>(),
                )
            })
            .expect("edit window is open");

        assert_eq!(value.as_deref(), Some("block_destructive"));
        assert_eq!(
            labels,
            vec![
                "Use environment rule",
                "Warn only",
                "Require typed confirmation",
                "Require approval",
                "Block destructive operations",
                "Read-only",
            ]
        );
    }

    /// The help under the safety rule names the environment's rule and says
    /// the connection rule adds to it.
    #[::core::prelude::v1::test]
    fn the_safety_rule_help_names_the_environment_rule() {
        let mut cx = TestAppContext::single();

        let window = open_postgres_form(&mut cx);
        let help = |window: WindowHandle<ConnectionManagerWindow>, cx: &mut TestAppContext| {
            window
                .update(cx, |manager, _, cx| manager.safety_rule_help(cx))
                .expect("window is open")
        };

        assert_eq!(
            help(window, &mut cx),
            "This connection has no environment, so only the connection rule applies."
        );

        window
            .update(&mut cx, |manager, _, cx| {
                manager.form.environment = Some(dbflux_core::ConnectionEnvironment::Production);
                manager.app_state.update(cx, |state, _| {
                    assert!(
                        state
                            .save_environment_rule(
                                dbflux_core::EnvironmentRef::BuiltIn(
                                    dbflux_core::ConnectionEnvironment::Production,
                                ),
                                dbflux_core::EnvironmentRule::TypedConfirmation,
                            )
                            .expect("save the rule")
                    );
                });
            })
            .expect("window is open");

        assert_eq!(
            help(window, &mut cx),
            "Production uses Require typed confirmation. A connection rule adds to it: for each statement the stricter of the two applies."
        );

        window
            .update(&mut cx, |manager, _, _| {
                manager.form.environment = Some(dbflux_core::ConnectionEnvironment::Staging);
            })
            .expect("window is open");
        assert_eq!(
            help(window, &mut cx),
            "Staging has no rule, so only the connection rule applies."
        );
    }

    /// The read-only toggle is a ring stop: Enter flips it, the saved profile
    /// carries it, and editing a read-only profile shows it switched on.
    #[::core::prelude::v1::test]
    fn the_form_ring_toggles_read_only_and_the_profile_keeps_it() {
        let mut cx = TestAppContext::single();
        use super::super::MainExtraStop;

        let window = open_postgres_form(&mut cx);

        let read_only_stop = window
            .update(&mut cx, |manager, _, _| {
                manager
                    .main_extra_stops()
                    .iter()
                    .position(|stop| matches!(stop, MainExtraStop::ReadOnly))
                    .map(|index| FormFocus::MainExtra(index as u8))
            })
            .expect("window is open")
            .expect("every driver offers the read-only toggle");

        window
            .update(&mut cx, |manager, _, _| manager.form_focus = read_only_stop)
            .expect("window is open");
        cx.simulate_keystrokes(window.into(), "enter");

        let profile = window
            .update(&mut cx, |manager, _, cx| manager.build_profile(cx))
            .expect("window is open")
            .expect("the form builds a profile");
        assert!(profile.read_only_flag, "Enter switches read-only on");

        let app_state = window
            .update(&mut cx, |manager, _, _| manager.app_state.clone())
            .expect("window is open");
        let edit_window = cx
            .foreground_executor()
            .block_test(cx.update(|cx| {
                cx.open_window(WindowOptions::default(), move |window, cx| {
                    cx.new(|cx| {
                        ConnectionManagerWindow::new_for_edit(app_state, &profile, window, cx)
                    })
                })
            }))
            .expect("connection manager edit window opens");
        let restored = edit_window
            .update(&mut cx, |manager, _, cx| {
                manager
                    .build_profile(cx)
                    .map(|profile| profile.read_only_flag)
            })
            .expect("edit window is open");
        assert_eq!(restored, Some(true), "editing keeps the profile read-only");

        cx.simulate_keystrokes(window.into(), "enter");
        let toggled_back = window
            .update(&mut cx, |manager, _, cx| {
                manager
                    .build_profile(cx)
                    .map(|profile| profile.read_only_flag)
            })
            .expect("window is open");
        assert_eq!(toggled_back, Some(false), "Enter switches read-only off");

        edit_window
            .update(&mut cx, |_, window, _| window.remove_window())
            .log_err();
        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .log_err();
    }

    /// A driver field without a ring stop of its own, such as the auth
    /// profile picker of an AWS driver, is an extra stop: Enter opens it and
    /// the dropdown keys drive it.
    #[::core::prelude::v1::test]
    fn the_form_ring_reaches_the_auth_profile_picker() {
        let mut cx = TestAppContext::single();
        use super::super::MainExtraStop;
        use dbflux_core::FormFieldKind;

        let window = open_postgres_form(&mut cx);

        let picker_stop = window
            .update(&mut cx, |manager, window, cx| {
                manager.select_driver("dynamodb", window, cx);
                manager.edit_state = EditState::Navigating;
                window.focus(&manager.focus_handle, cx);

                manager
                    .main_extra_stops()
                    .iter()
                    .position(|stop| {
                        matches!(
                            stop,
                            MainExtraStop::DriverField(field)
                                if matches!(field.kind, FormFieldKind::AuthProfileRef { .. })
                        )
                    })
                    .map(|index| FormFocus::MainExtra(index as u8))
            })
            .expect("window is open")
            .expect("the DynamoDB form has an auth profile picker");

        window
            .update(&mut cx, |manager, _, _| manager.form_focus = picker_stop)
            .expect("window is open");
        cx.simulate_keystrokes(window.into(), "enter");

        let open = window
            .update(&mut cx, |manager, _, cx| {
                manager
                    .auth_profile
                    .auth_profile_dropdown
                    .read(cx)
                    .is_open()
            })
            .expect("window is open");
        assert!(open, "Enter opens the auth profile picker");

        cx.simulate_keystrokes(window.into(), "escape");
        let open = window
            .update(&mut cx, |manager, _, cx| {
                manager
                    .auth_profile
                    .auth_profile_dropdown
                    .read(cx)
                    .is_open()
            })
            .expect("window is open");
        assert!(!open, "Escape closes it");

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .log_err();
    }

    /// After a failed test, the banner's Copy button sits between Test
    /// connection and Save: Right reaches it and Enter copies the error.
    #[::core::prelude::v1::test]
    fn the_failed_test_copy_button_is_on_the_test_row() {
        let mut cx = TestAppContext::single();
        use super::super::TestStatus;

        let window = open_postgres_form(&mut cx);

        window
            .update(&mut cx, |manager, window, cx| {
                manager.test_status = TestStatus::Failed;
                manager.test_error = Some("connection refused".to_string());
                manager.form_focus = FormFocus::TestConnection;
                window.focus(&manager.focus_handle, cx);
            })
            .expect("window is open");

        cx.simulate_keystrokes(window.into(), "l");
        assert_eq!(form_state(window, &mut cx).0, FormFocus::CopyTestError);

        cx.simulate_keystrokes(window.into(), "enter");
        assert_eq!(
            cx.read_from_clipboard()
                .and_then(|item| item.text())
                .as_deref(),
            Some("connection refused")
        );

        cx.simulate_keystrokes(window.into(), "l");
        assert_eq!(
            form_state(window, &mut cx).0,
            FormFocus::Diagnose,
            "Diagnose follows the Copy button"
        );

        cx.simulate_keystrokes(window.into(), "l");
        assert_eq!(form_state(window, &mut cx).0, FormFocus::Save);

        cx.simulate_keystrokes(window.into(), "h h h");
        assert_eq!(form_state(window, &mut cx).0, FormFocus::TestConnection);

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .log_err();
    }

    /// The Settings tab ring stops on each phase's hook dropdown before its
    /// extra hooks input; Enter hands the dropdown the keyboard and Escape
    /// gives it back to the form.
    #[::core::prelude::v1::test]
    fn the_settings_ring_opens_the_hook_dropdowns() {
        let mut cx = TestAppContext::single();
        use super::super::ActiveTab;

        let window = open_postgres_form(&mut cx);

        window
            .update(&mut cx, |manager, window, cx| {
                manager.active_tab = ActiveTab::Settings;
                manager.form_focus = FormFocus::SettingsRequiresPreview;
                window.focus(&manager.focus_handle, cx);
            })
            .expect("window is open");
        cx.run_until_parked();

        cx.simulate_keystrokes(window.into(), "j");
        assert_eq!(
            form_state(window, &mut cx).0,
            FormFocus::SettingsPreConnectHook
        );

        cx.simulate_keystrokes(window.into(), "enter");
        let (focused, open) = window
            .update(&mut cx, |manager, window, cx| {
                let dropdown = manager.settings_tab.conn_pre_hook_dropdown.read(cx);
                (dropdown.is_focused(window), dropdown.is_open())
            })
            .expect("window is open");
        assert!(focused && open, "Enter opens the pre-connect hook dropdown");

        cx.simulate_keystrokes(window.into(), "escape");
        let root_focused = window
            .update(&mut cx, |manager, window, _| {
                manager.focus_handle.is_focused(window)
            })
            .expect("window is open");
        assert!(root_focused, "Escape gives the keyboard back to the form");
        assert_eq!(
            form_state(window, &mut cx).0,
            FormFocus::SettingsPreConnectHook
        );

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .log_err();
    }

    /// The MCP tab has a ring: the MCP switch, the client filter, each
    /// client, the selected client's access switch and its role picker.
    #[cfg(feature = "mcp")]
    #[::core::prelude::v1::test]
    fn the_mcp_tab_is_driven_by_the_form_ring() {
        let mut cx = TestAppContext::single();
        use super::super::ActiveTab;
        use dbflux_mcp::TrustedClientDto;

        let window = open_postgres_form_with(&mut cx, |state| {
            state
                .upsert_mcp_trusted_client(TrustedClientDto {
                    id: "agent-a".to_string(),
                    name: "Agent A".to_string(),
                    issuer: None,
                    active: true,
                })
                .expect("the client is stored");
        });

        window
            .update(&mut cx, |manager, window, cx| {
                manager.active_tab = ActiveTab::Mcp;
                manager.form_focus = FormFocus::Name;
                window.focus(&manager.focus_handle, cx);
            })
            .expect("window is open");
        cx.run_until_parked();

        let enabled = |cx: &mut TestAppContext| {
            window
                .update(cx, |manager, _, _| manager.mcp_tab.conn_mcp_enabled)
                .expect("window is open")
        };
        let before = enabled(&mut cx);

        cx.simulate_keystrokes(window.into(), "j");
        assert_eq!(form_state(window, &mut cx).0, FormFocus::McpEnabled);
        cx.simulate_keystrokes(window.into(), "enter");
        assert_ne!(enabled(&mut cx), before, "Enter toggles MCP access");

        cx.simulate_keystrokes(window.into(), "j j");
        assert_eq!(form_state(window, &mut cx).0, FormFocus::McpClient(0));
        cx.simulate_keystrokes(window.into(), "enter");
        assert_eq!(
            window
                .update(&mut cx, |manager, _, _| manager
                    .mcp_tab
                    .selected_actor_id
                    .clone())
                .expect("window is open")
                .as_deref(),
            Some("agent-a"),
            "Enter selects the client"
        );

        cx.simulate_keystrokes(window.into(), "j enter");
        let allowed = window
            .update(&mut cx, |manager, _, _| {
                manager
                    .mcp_tab
                    .bindings
                    .iter()
                    .any(|binding| binding.actor_id == "agent-a")
            })
            .expect("window is open");
        assert!(allowed, "Enter on the access switch allows the client");

        cx.simulate_keystrokes(window.into(), "j enter");
        assert_eq!(form_state(window, &mut cx).0, FormFocus::McpRole);
        let role_focused = window
            .update(&mut cx, |manager, window, cx| {
                manager
                    .mcp_tab
                    .conn_mcp_role_dropdown
                    .read(cx)
                    .is_focused(window)
            })
            .expect("window is open");
        assert!(role_focused, "Enter hands the role picker the keyboard");

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .log_err();
    }

    /// Page Down moves an open dropdown's highlight a page at a time.
    #[::core::prelude::v1::test]
    fn page_down_moves_an_open_dropdown() {
        let mut cx = TestAppContext::single();
        use super::super::ActiveTab;

        let window = open_postgres_form(&mut cx);

        window
            .update(&mut cx, |manager, window, cx| {
                manager.active_tab = ActiveTab::Access;
                manager.form_focus = FormFocus::AccessMethod;
                window.focus(&manager.focus_handle, cx);
            })
            .expect("window is open");
        cx.run_until_parked();

        let access_mode = |cx: &mut TestAppContext| {
            window
                .update(cx, |manager, _, _| manager.access.access_tab_mode)
                .expect("window is open")
        };
        let initial = access_mode(&mut cx);

        cx.simulate_keystrokes(window.into(), "enter pagedown enter");
        assert_ne!(
            access_mode(&mut cx),
            initial,
            "Page Down moved the highlight to another access method"
        );

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .log_err();
    }

    #[::core::prelude::v1::test]
    fn new_profile_password_save_success_persists_and_closes_the_real_window() {
        let mut cx = TestAppContext::single();
        let host = init_form_test_runtime(&mut cx);
        let app_state = test_app_state(
            &mut cx,
            SecretStoreFixture::new(PasswordSaveOutcome::Success),
        );
        let window = open_new_profile_window(app_state.clone(), &mut cx);

        window
            .update(&mut cx, |manager, window, cx| {
                manager.save_profile(window, cx)
            })
            .expect("successful save runs");

        assert!(
            window.root(&mut cx).is_err(),
            "a successful save closes the form window"
        );
        let profile = cx.update(|cx| {
            app_state
                .read(cx)
                .profiles()
                .first()
                .expect("new profile is persisted")
                .clone()
        });
        assert_eq!(profile.name, "new profile");
        assert_eq!(
            cx.update(|cx| {
                app_state
                    .read(cx)
                    .get_password(&profile)
                    .expect("keyring read succeeds")
                    .expect("primary password is persisted")
                    .expose_secret()
                    .to_string()
            }),
            "primary password"
        );
        assert_eq!(
            cx.update(|cx| host.read(cx).toast_count()),
            0,
            "success reports no error toast"
        );

        if window.root(&mut cx).is_ok() {
            window
                .update(&mut cx, |_, window, _| window.remove_window())
                .expect("close the test window");
        }
    }

    /// Keeps the latest rendered accessibility frame of the window it observes.
    #[derive(Default)]
    struct FrameCapture(Mutex<Option<gpui::AccessibilityFrame>>);

    impl gpui::FrameObserver for FrameCapture {
        fn accessibility_updated(&self, frame: &gpui::AccessibilityFrame) {
            *self.0.lock().expect("frame capture lock") = Some(frame.clone());
        }
    }

    /// Opens a connection manager window on the Postgres form with `password`
    /// typed into the password input, and returns the window with its latest
    /// rendered accessibility frame.
    fn render_postgres_form(
        password: &str,
        cx: &mut TestAppContext,
    ) -> (
        WindowHandle<ConnectionManagerWindow>,
        gpui::AccessibilityFrame,
    ) {
        init_form_test_runtime(cx);
        let app_state = test_app_state(cx, SecretStoreFixture::new(PasswordSaveOutcome::Success));

        let capture = Arc::new(FrameCapture::default());
        let window = cx
            .foreground_executor()
            .block_test(cx.update(|cx| {
                cx.open_window(WindowOptions::default(), move |window, cx| {
                    cx.new(|cx| ConnectionManagerWindow::new(app_state, window, cx))
                })
            }))
            .expect("connection manager window opens");
        window
            .update(cx, |manager, window, cx| {
                manager.select_driver("postgres", window, cx);
                manager
                    .form
                    .input_password
                    .update(cx, |input, cx| input.set_value(password, window, cx));
                window.observe_frames(&capture);
                window.refresh();
            })
            .expect("postgres form initializes");
        cx.run_until_parked();

        let frame = capture
            .0
            .lock()
            .expect("frame capture lock")
            .clone()
            .expect("the window rendered a frame");

        (window, frame)
    }

    #[::core::prelude::v1::test]
    fn form_inputs_expose_stable_ids_and_their_field_labels() {
        let mut cx = TestAppContext::single();
        const PASSWORD: &str = "cm-automation-secret";

        let (window, frame) = render_postgres_form(PASSWORD, &mut cx);

        let text_inputs: HashMap<String, Option<String>> = frame
            .nodes()
            .filter_map(|(_, node)| {
                let accessible = frame.accessibility_node(node)?;
                matches!(
                    accessible.role(),
                    gpui::Role::TextInput | gpui::Role::PasswordInput
                )
                .then(|| {
                    (
                        node.id().to_owned(),
                        accessible.label().map(ToOwned::to_owned),
                    )
                })
            })
            .collect();

        let expected = [
            (
                "cm-field-name",
                dbflux_i18n::t!("connection_manager.field.name"),
            ),
            ("cm-field-host", "Host".to_string()),
            ("cm-field-port", "Port".to_string()),
            ("cm-field-user", "User".to_string()),
        ];
        for (id, label) in expected {
            assert_eq!(
                text_inputs.get(id),
                Some(&Some(label)),
                "input {id} in {text_inputs:?}"
            );
        }

        let password_label = text_inputs
            .get("cm-field-password")
            .unwrap_or_else(|| panic!("password input in {text_inputs:?}"));
        assert!(
            password_label
                .as_deref()
                .is_some_and(|label| !label.is_empty()),
            "password input has no name: {text_inputs:?}"
        );
        assert!(
            text_inputs.keys().all(|id| id.starts_with("cm-")),
            "an input kept its per-run default id: {text_inputs:?}"
        );

        let password_exposed = frame.nodes().any(|(_, node)| {
            node.content_text().contains(PASSWORD)
                || frame.accessibility_node(node).is_some_and(|accessible| {
                    [accessible.value(), accessible.label()]
                        .into_iter()
                        .flatten()
                        .any(|text| text.contains(PASSWORD))
                })
        });
        assert!(!password_exposed, "the password value reached the frame");

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("connection manager window closes");
    }

    /// The form tabs are exposed as tabs inside one tab list, and only the
    /// active tab reports itself selected.
    #[::core::prelude::v1::test]
    fn form_tabs_are_exposed_as_selectable_tabs_in_a_tab_list() {
        let mut cx = TestAppContext::single();
        let (window, frame) = render_postgres_form("", &mut cx);

        let node = |id: &str| {
            frame
                .nodes()
                .find(|(_, node)| node.id() == id)
                .and_then(|(_, node)| frame.accessibility_node(node))
                .unwrap_or_else(|| panic!("no accessible node {id}"))
        };

        assert_eq!(node("cm-tab-list").role(), gpui::Role::TabList);

        let tabs = [
            ("tab-main", true),
            ("tab-access", false),
            ("tab-settings", false),
            ("tab-mcp", false),
        ];
        for (id, selected) in tabs {
            let tab = node(id);
            assert_eq!(tab.role(), gpui::Role::Tab, "tab {id}");
            assert_eq!(tab.is_selected(), Some(selected), "tab {id}");
        }

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("connection manager window closes");
    }

    /// Stores one Command hook definition per name directly in storage and
    /// returns an app state that loads them, with each name mapped to the id
    /// the profile bindings must reference.
    fn app_state_with_hooks(
        names: &[&str],
        cx: &mut TestAppContext,
    ) -> (Entity<AppStateEntity>, HashMap<String, String>) {
        use dbflux_storage::repositories::hook_definitions::HookDefinitionDto;

        let runtime = StorageRuntime::in_memory().expect("test storage runtime");
        let mut ids = HashMap::new();

        for name in names {
            let id = uuid::Uuid::new_v4();
            let mut definition =
                HookDefinitionDto::new(id, (*name).to_string(), "Command".to_string());
            definition.kind_json =
                Some(r#"{"kind":"command","command":"echo hi","args":[]}"#.to_string());

            runtime
                .hook_definitions()
                .upsert(&definition)
                .expect("seed hook definition");
            ids.insert((*name).to_string(), id.to_string());
        }

        let app_state = cx.update(|cx| {
            cx.new(|_| AppStateEntity::new_with_storage_runtime(runtime).expect("test app state"))
        });
        app_state.update(cx, |state, _| {
            *state
                .secret_store()
                .write()
                .expect("test secret store lock poisoned") =
                Box::new(SecretStoreFixture::new(PasswordSaveOutcome::Success));
        });

        (app_state, ids)
    }

    fn hook_ids(ids: &HashMap<String, String>, names: &[&str]) -> Vec<String> {
        names
            .iter()
            .map(|name| ids.get(*name).expect("seeded hook id").clone())
            .collect()
    }

    /// A profile whose phases bind a primary hook plus extras, so the edit
    /// form splits each phase into its dropdown and its extra input.
    fn profile_with_hook_bindings(ids: &HashMap<String, String>) -> ConnectionProfile {
        let mut profile = sqlite_profile("hooked profile");
        profile.hook_bindings = Some(dbflux_core::ConnectionHookBindings {
            pre_connect: hook_ids(ids, &["alpha", "beta", "gamma"]),
            post_connect: Vec::new(),
            pre_disconnect: hook_ids(ids, &["beta"]),
            post_disconnect: hook_ids(ids, &["alpha", "gamma"]),
        });
        profile
    }

    const HOOK_EXTRA_FIELDS: [(&str, &str); 4] = [
        (
            "cm-setting-pre_connect_hook_extra",
            "hooks.phase.extra_pre_connect",
        ),
        (
            "cm-setting-post_connect_hook_extra",
            "hooks.phase.extra_post_connect",
        ),
        (
            "cm-setting-pre_disconnect_hook_extra",
            "hooks.phase.extra_pre_disconnect",
        ),
        (
            "cm-setting-post_disconnect_hook_extra",
            "hooks.phase.extra_post_disconnect",
        ),
    ];

    #[::core::prelude::v1::test]
    fn hook_extra_inputs_render_with_ids_labels_and_loaded_values() {
        let mut cx = TestAppContext::single();
        init_form_test_runtime(&mut cx);
        let (app_state, ids) = app_state_with_hooks(&["alpha", "beta", "gamma"], &mut cx);
        let profile = profile_with_hook_bindings(&ids);

        let capture = Arc::new(FrameCapture::default());
        let window = cx
            .foreground_executor()
            .block_test(cx.update(|cx| {
                cx.open_window(WindowOptions::default(), move |window, cx| {
                    cx.new(|cx| {
                        ConnectionManagerWindow::new_for_edit(app_state, &profile, window, cx)
                    })
                })
            }))
            .expect("connection manager edit window opens");
        window
            .update(&mut cx, |manager, window, _cx| {
                manager.active_tab = super::super::ActiveTab::Settings;
                window.observe_frames(&capture);
                window.refresh();
            })
            .expect("settings tab opens");
        cx.run_until_parked();

        let frame = capture
            .0
            .lock()
            .expect("frame capture lock")
            .clone()
            .expect("the window rendered a frame");

        let text_inputs: HashMap<String, (Option<String>, Option<String>)> = frame
            .nodes()
            .filter_map(|(_, node)| {
                let accessible = frame.accessibility_node(node)?;
                (accessible.role() == gpui::Role::TextInput).then(|| {
                    (
                        node.id().to_owned(),
                        (
                            accessible.label().map(ToOwned::to_owned),
                            accessible.value().map(ToOwned::to_owned),
                        ),
                    )
                })
            })
            .collect();

        let expected_values = ["beta, gamma", "", "", "gamma"];
        for ((id, label_key), value) in HOOK_EXTRA_FIELDS.into_iter().zip(expected_values) {
            let (label, rendered_value) = text_inputs
                .get(id)
                .unwrap_or_else(|| panic!("input {id} is not rendered: {text_inputs:?}"));

            assert_eq!(
                label.as_deref(),
                Some(dbflux_i18n::t!(label_key).as_str()),
                "input {id} is named after its visible label"
            );
            assert_eq!(
                rendered_value.as_deref().unwrap_or_default(),
                value,
                "input {id} shows the loaded extra hooks"
            );
        }

        window
            .update(&mut cx, |_, window, _| window.remove_window())
            .expect("connection manager window closes");
    }

    #[::core::prelude::v1::test]
    fn hook_extra_inputs_round_trip_loaded_and_typed_values_on_save() {
        let mut cx = TestAppContext::single();
        let host = init_form_test_runtime(&mut cx);
        let (app_state, ids) = app_state_with_hooks(&["alpha", "beta", "gamma"], &mut cx);
        let profile = profile_with_hook_bindings(&ids);
        app_state.update(&mut cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None)
        });

        let window = open_edit_profile_window(app_state.clone(), profile, &mut cx);
        cx.run_until_parked();
        window
            .update(&mut cx, |manager, window, cx| {
                manager
                    .settings_tab
                    .conn_post_hook_extra_input
                    .update(cx, |input, cx| input.set_value("gamma, alpha", window, cx));
                manager
                    .settings_tab
                    .conn_pre_disconnect_hook_extra_input
                    .update(cx, |input, cx| {
                        input.set_value(ids["gamma"].clone(), window, cx)
                    });
                manager.save_profile(window, cx)
            })
            .expect("save runs");

        assert_eq!(
            cx.update(|cx| host.read(cx).toast_count()),
            0,
            "the save reports no error"
        );
        assert!(
            window.root(&mut cx).is_err(),
            "a successful save closes the form window"
        );

        let bindings = cx.update(|cx| {
            app_state
                .read(cx)
                .profiles()
                .first()
                .expect("the edited profile is persisted")
                .hook_bindings
                .clone()
                .expect("hook bindings are saved")
        });

        assert_eq!(
            bindings.pre_connect,
            hook_ids(&ids, &["alpha", "beta", "gamma"]),
            "loaded extras survive an untouched save"
        );
        assert_eq!(
            bindings.post_connect,
            hook_ids(&ids, &["gamma", "alpha"]),
            "typed hook names resolve to ids in the typed order"
        );
        assert_eq!(
            bindings.pre_disconnect,
            hook_ids(&ids, &["beta", "gamma"]),
            "a typed hook id follows the dropdown hook"
        );
        assert_eq!(
            bindings.post_disconnect,
            hook_ids(&ids, &["alpha", "gamma"])
        );
    }
}

/// SQL Server SSL mode tests. A separate module with explicit imports:
/// combining `use super::*` with `#[gpui::test]` sends the gpui_macros
/// expansion into unbounded recursion (see `ssh_config_host_tests`).
#[cfg(test)]
mod sqlserver_ssl_tests {
    use crate::connection_manager::ConnectionManagerWindow;
    use dbflux_core::{ConnectionProfile, DbConfig};
    use dbflux_storage::bootstrap::StorageRuntime;
    use dbflux_ui_base::AppStateEntity;
    use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
    use gpui::{AppContext as _, Entity, TestAppContext, WindowHandle, WindowOptions};

    fn init_test_runtime(cx: &mut TestAppContext) -> Entity<ToastHost> {
        cx.update(gpui_component::init);
        cx.update(dbflux_components::theme::init);
        cx.update(|cx| {
            let host = cx.new(|_| ToastHost::new());
            cx.set_global(ToastGlobal { host: host.clone() });
            host
        })
    }

    fn test_app_state(cx: &mut TestAppContext) -> Entity<AppStateEntity> {
        cx.update(|cx| {
            cx.new(|_| {
                AppStateEntity::new_with_storage_runtime(
                    StorageRuntime::in_memory().expect("test storage runtime"),
                )
                .expect("test app state")
            })
        })
    }

    fn open_sqlserver_form_window(
        app_state: Entity<AppStateEntity>,
        cx: &mut TestAppContext,
    ) -> WindowHandle<ConnectionManagerWindow> {
        let window = cx
            .foreground_executor()
            .block_test(cx.update(|cx| {
                cx.open_window(WindowOptions::default(), move |window, cx| {
                    cx.new(|cx| ConnectionManagerWindow::new(app_state, window, cx))
                })
            }))
            .expect("connection manager window opens");
        window
            .update(cx, |manager, window, cx| {
                manager.select_driver("mssql", window, cx);
                for (field, value) in [("host", "db.corp"), ("port", "1433"), ("user", "sa")] {
                    manager
                        .form
                        .driver_inputs
                        .get(field)
                        .unwrap_or_else(|| panic!("mssql form has a `{field}` input"))
                        .update(cx, |input, cx| input.set_value(value, window, cx));
                }
            })
            .expect("mssql form initializes");
        window
    }

    fn build_sqlserver_config(
        window: &WindowHandle<ConnectionManagerWindow>,
        ssl_mode: &str,
        ca_path: Option<&str>,
        cx: &mut TestAppContext,
    ) -> DbConfig {
        window
            .update(cx, |manager, window, cx| {
                manager.form.selected_ssl_mode = ssl_mode.to_string();
                if let Some(ca_path) = ca_path {
                    manager.form.ssl_ca_cert_input.update(cx, |input, cx| {
                        input.set_value(ca_path, window, cx);
                    });
                }
                manager
                    .build_config(cx)
                    .expect("the SQL Server config builds")
            })
            .expect("read the built config")
    }

    /// Selecting `required` for SQL Server with a CA path must save a config
    /// that validates the certificate chain (S2): the mode is carried and
    /// `trust_server_certificate` is derived from it exactly as the driver
    /// does, because `collect_form_values` does not carry the selected mode.
    #[gpui::test]
    fn sqlserver_required_mode_builds_a_chain_validating_config_with_the_ca_path(
        cx: &mut TestAppContext,
    ) {
        let _toast_host = init_test_runtime(cx);
        let app_state = test_app_state(cx);
        let window = open_sqlserver_form_window(app_state, cx);

        let config = build_sqlserver_config(&window, "required", Some("/etc/ssl/corp-ca.pem"), cx);

        match config {
            DbConfig::SqlServer {
                ssl_mode,
                trust_server_certificate,
                ssl_root_cert_path,
                ..
            } => {
                assert_eq!(ssl_mode.as_deref(), Some("required"));
                assert!(
                    !trust_server_certificate,
                    "`required` must validate the chain, not call trust_cert()"
                );
                assert_eq!(ssl_root_cert_path.as_deref(), Some("/etc/ssl/corp-ca.pem"));
            }
            _ => panic!("expected SqlServer config"),
        }
    }

    /// The reverse of the `required` case: `on` keeps the driver's
    /// trust-cert behavior (encrypted, self-signed certs accepted).
    #[gpui::test]
    fn sqlserver_on_mode_builds_a_trusting_config(cx: &mut TestAppContext) {
        let _toast_host = init_test_runtime(cx);
        let app_state = test_app_state(cx);
        let window = open_sqlserver_form_window(app_state, cx);

        let config = build_sqlserver_config(&window, "on", None, cx);

        match config {
            DbConfig::SqlServer {
                ssl_mode,
                trust_server_certificate,
                ssl_root_cert_path,
                ..
            } => {
                assert_eq!(ssl_mode.as_deref(), Some("on"));
                assert!(
                    trust_server_certificate,
                    "`on` accepts self-signed certs via trust_cert()"
                );
                assert_eq!(ssl_root_cert_path, None);
            }
            _ => panic!("expected SqlServer config"),
        }
    }

    fn edit_form_ssl_mode(config: DbConfig, cx: &mut TestAppContext) -> String {
        let profile = ConnectionProfile::new("saved", config);
        let app_state = test_app_state(cx);
        let window = cx
            .foreground_executor()
            .block_test(cx.update(|cx| {
                cx.open_window(WindowOptions::default(), move |window, cx| {
                    cx.new(|cx| {
                        ConnectionManagerWindow::new_for_edit(app_state, &profile, window, cx)
                    })
                })
            }))
            .expect("connection manager edit window opens");

        window
            .update(cx, |manager, _, _| manager.form.selected_ssl_mode.clone())
            .expect("read the SSL mode")
    }

    #[gpui::test]
    fn a_new_sql_connection_starts_with_the_mode_its_driver_declares(cx: &mut TestAppContext) {
        let _toast_host = init_test_runtime(cx);
        let app_state = test_app_state(cx);
        let window = open_sqlserver_form_window(app_state, cx);

        for (driver, mode) in [
            ("postgres", "prefer"),
            ("mysql", "PREFERRED"),
            ("mariadb", "PREFERRED"),
            ("mssql", "on"),
            ("redis", "off"),
        ] {
            let selected = window
                .update(cx, |manager, window, cx| {
                    manager.select_driver(driver, window, cx);
                    manager.form.selected_ssl_mode.clone()
                })
                .expect("select the driver");
            assert_eq!(selected, mode, "{driver}");
        }
    }

    /// A profile saved without a mode keeps showing what it showed before the
    /// new-connection default changed.
    #[gpui::test]
    fn editing_a_profile_saved_without_an_ssl_mode_keeps_the_first_mode(cx: &mut TestAppContext) {
        let _toast_host = init_test_runtime(cx);

        for (mut config, mode) in [
            (DbConfig::default_postgres(), "disable"),
            (DbConfig::default_mysql(), "DISABLED"),
            (DbConfig::default_sqlserver(), "off"),
        ] {
            if let DbConfig::Postgres { ssl_mode, .. }
            | DbConfig::MySQL { ssl_mode, .. }
            | DbConfig::SqlServer { ssl_mode, .. } = &mut config
            {
                *ssl_mode = None;
            }
            assert_eq!(edit_form_ssl_mode(config, cx), mode);
        }
    }

    #[::core::prelude::v1::test]
    fn the_saved_redshift_ssl_mode_reaches_the_form() {
        let mut config = DbConfig::default_redshift();
        if let DbConfig::Redshift { ssl_mode, .. } = &mut config {
            *ssl_mode = Some("require".to_string());
        }

        assert_eq!(
            super::super::ssl_mode_from_config(&config).as_deref(),
            Some("require")
        );
    }

    /// Editing a saved SQL Server profile must restore its saved mode, not
    /// silently reset it to the driver's first declared mode (`off`).
    #[gpui::test]
    fn editing_a_saved_sqlserver_profile_restores_its_ssl_mode(cx: &mut TestAppContext) {
        let mut config = DbConfig::default_sqlserver();
        if let DbConfig::SqlServer { ssl_mode, .. } = &mut config {
            *ssl_mode = Some("required".to_string());
        }
        let profile = ConnectionProfile::new("mssql required", config);

        let _toast_host = init_test_runtime(cx);
        let app_state = test_app_state(cx);
        let window = cx
            .foreground_executor()
            .block_test(cx.update(|cx| {
                cx.open_window(WindowOptions::default(), move |window, cx| {
                    cx.new(|cx| {
                        ConnectionManagerWindow::new_for_edit(app_state, &profile, window, cx)
                    })
                })
            }))
            .expect("connection manager edit window opens");

        let selected_mode = window
            .update(cx, |manager, _window, _cx| {
                manager.form.selected_ssl_mode.clone()
            })
            .expect("read the rehydrated SSL mode");
        assert_eq!(selected_mode, "required");

        let rebuilt = window
            .update(cx, |manager, _window, cx| {
                manager.build_config(cx).map(|config| match config {
                    DbConfig::SqlServer {
                        ssl_mode,
                        trust_server_certificate,
                        ssl_root_cert_path,
                        ..
                    } => (ssl_mode, trust_server_certificate, ssl_root_cert_path),
                    _ => panic!("expected SqlServer config"),
                })
            })
            .expect("rebuild the edited config");
        let (ssl_mode, trust_server_certificate, ssl_root_cert_path) =
            rebuilt.expect("the edited profile rebuilds its config");
        assert_eq!(ssl_mode.as_deref(), Some("required"));
        assert!(!trust_server_certificate);
        assert_eq!(ssl_root_cert_path, None);
    }
}
/// Tests of the SSH config host picker on the Access tab (#837, T5). A
/// separate module with explicit imports: combining `use super::*` with
/// `#[gpui::test]` sends the gpui_macros expansion into unbounded recursion
/// (see `keyboard_coverage_tests` in `connection_manager/mod.rs`).
#[cfg(test)]
mod ssh_config_host_tests {
    use crate::connection_manager::{AccessTabMode, ConnectionManagerWindow};
    use dbflux_storage::bootstrap::StorageRuntime;
    use dbflux_ui_base::AppStateEntity;
    use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
    use gpui::{AppContext as _, Entity, TestAppContext, WindowHandle, WindowOptions};

    fn init_test_runtime(cx: &mut TestAppContext) -> Entity<ToastHost> {
        cx.update(gpui_component::init);
        cx.update(dbflux_components::theme::init);
        cx.update(|cx| {
            let host = cx.new(|_| ToastHost::new());
            cx.set_global(ToastGlobal { host: host.clone() });
            host
        })
    }

    fn test_app_state(cx: &mut TestAppContext) -> Entity<AppStateEntity> {
        cx.update(|cx| {
            cx.new(|_| {
                AppStateEntity::new_with_storage_runtime(
                    StorageRuntime::in_memory().expect("test storage runtime"),
                )
                .expect("test app state")
            })
        })
    }

    // --- SSH config host picker on the Access tab (#837, T5) ---

    /// A throwaway fixture directory with a writable `config` file. Never
    /// the real home directory (S7).
    struct SshConfigFixture(std::path::PathBuf);

    impl SshConfigFixture {
        fn new(name: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "dbflux-cm-ssh-config-{name}-{}-{}",
                std::process::id(),
                uuid::Uuid::new_v4()
            ));
            std::fs::create_dir_all(&dir).expect("create fixture dir");
            Self(dir)
        }

        fn write_config(&self, text: &str) {
            std::fs::write(self.0.join("config"), text).expect("write fixture config");
        }

        fn path(&self) -> &std::path::Path {
            &self.0
        }

        /// A home directory inside the fixture, so `~` expansion never
        /// reaches the real home (S7).
        fn home(&self) -> std::path::PathBuf {
            self.0.join("home")
        }
    }

    impl Drop for SshConfigFixture {
        fn drop(&mut self) {
            if let Err(error) = std::fs::remove_dir_all(&self.0) {
                eprintln!("fixture cleanup failed: {error}");
            }
        }
    }

    fn ssh_config_fixture(name: &str) -> SshConfigFixture {
        let fixture = SshConfigFixture::new(name);
        fixture.write_config(
            "Host alpha\n  HostName alpha.example.com\n  User deploy\n  Port 2222\n\nHost beta\n  HostName 10.0.0.5\n\nHost *\n  Compression yes\n",
        );
        fixture
    }

    fn open_ssh_form_window(
        app_state: Entity<AppStateEntity>,
        cx: &mut TestAppContext,
    ) -> WindowHandle<ConnectionManagerWindow> {
        let window = cx
            .foreground_executor()
            .block_test(cx.update(|cx| {
                cx.open_window(WindowOptions::default(), move |window, cx| {
                    cx.new(|cx| ConnectionManagerWindow::new(app_state, window, cx))
                })
            }))
            .expect("connection manager window opens");
        window
            .update(cx, |manager, window, cx| {
                manager.select_driver("postgres", window, cx);
                manager.access.ssh_enabled = true;
                manager.access.access_tab_mode = AccessTabMode::Ssh;
            })
            .expect("ssh inline form initializes");
        window
    }

    fn inject_fixture_hosts(
        window: &WindowHandle<ConnectionManagerWindow>,
        fixture: &SshConfigFixture,
        cx: &mut TestAppContext,
    ) {
        window
            .update(cx, |manager, _window, cx| {
                let snapshot =
                    crate::ssh_host_picker::load_ssh_hosts(fixture.path(), &fixture.home());
                manager
                    .access
                    .ssh_host_picker
                    .update(cx, |picker, cx| picker.apply_snapshot(snapshot, cx));
            })
            .expect("fixture hosts load into the picker");
    }

    /// The Access tab picker lists the fixture hosts, and selecting one
    /// makes the built SSH config reference the alias with empty host, empty
    /// user and port 22 (A7).
    #[gpui::test]
    fn the_access_tab_picker_lists_fixture_hosts_and_the_alias_reaches_the_built_config(
        cx: &mut TestAppContext,
    ) {
        let _toast_host = init_test_runtime(cx);
        let app_state = test_app_state(cx);
        let fixture = ssh_config_fixture("lists-and-builds");
        let window = open_ssh_form_window(app_state, cx);

        inject_fixture_hosts(&window, &fixture, cx);

        let aliases = window
            .update(cx, |manager, _window, cx| {
                manager
                    .access
                    .ssh_host_picker
                    .read(cx)
                    .snapshot()
                    .hosts
                    .iter()
                    .map(|host| host.alias.clone())
                    .collect::<Vec<_>>()
            })
            .expect("read the picker snapshot");
        assert_eq!(
            aliases,
            vec!["alpha".to_string(), "beta".to_string()],
            "the picker lists the fixture hosts in file order; `Host *` is not pickable (A5)"
        );

        window
            .update(cx, |manager, window, cx| {
                manager.apply_ssh_config_host_index(1, window, cx)
            })
            .expect("select the first fixture host");

        let config = window
            .update(cx, |manager, _window, cx| {
                manager
                    .build_ssh_config(cx)
                    .expect("the inline SSH config builds")
            })
            .expect("read the built config");
        assert_eq!(config.ssh_config_host.as_deref(), Some("alpha"));
        assert_eq!(config.host, "", "the alias is the only target (A7)");
        assert_eq!(config.user, "");
        assert_eq!(config.port, 22);
    }

    /// With an alias active the empty host and user are correct, so the
    /// required-field validation must not fire; without the alias the same
    /// empty form still reports both.
    #[gpui::test]
    fn with_an_alias_validation_does_not_demand_host_or_user(cx: &mut TestAppContext) {
        let _toast_host = init_test_runtime(cx);
        let app_state = test_app_state(cx);
        let fixture = ssh_config_fixture("validation");
        let window = open_ssh_form_window(app_state, cx);

        let (ok, host_error, user_error) = window
            .update(cx, |manager, _window, cx| {
                let ok = manager.validate_form(false, cx);
                let host_error = dbflux_i18n::t!("form.validation.ssh_host_required");
                let user_error = dbflux_i18n::t!("form.validation.ssh_user_required");
                (
                    ok,
                    manager.validation_errors.contains(&host_error),
                    manager.validation_errors.contains(&user_error),
                )
            })
            .expect("validate the manual form");
        assert!(!ok, "an empty manual SSH form is invalid");
        assert!(host_error, "the missing host is reported");
        assert!(user_error, "the missing user is reported");

        inject_fixture_hosts(&window, &fixture, cx);
        window
            .update(cx, |manager, window, cx| {
                manager.apply_ssh_config_host_index(1, window, cx)
            })
            .expect("select the first fixture host");

        let (ok, host_error, user_error) = window
            .update(cx, |manager, _window, cx| {
                let ok = manager.validate_form(false, cx);
                let host_error = dbflux_i18n::t!("form.validation.ssh_host_required");
                let user_error = dbflux_i18n::t!("form.validation.ssh_user_required");
                (
                    ok,
                    manager.validation_errors.contains(&host_error),
                    manager.validation_errors.contains(&user_error),
                )
            })
            .expect("validate the aliased form");
        assert!(ok, "an aliased form needs no manual host or user");
        assert!(!host_error, "the alias supplies the host");
        assert!(!user_error, "the alias supplies the user");
    }

    /// Clearing the alias (back to the manual entry) restores exactly the
    /// manual target that was typed before the alias was picked.
    #[gpui::test]
    fn clearing_the_alias_restores_the_manual_target_in_the_built_config(cx: &mut TestAppContext) {
        let _toast_host = init_test_runtime(cx);
        let app_state = test_app_state(cx);
        let fixture = ssh_config_fixture("clearing");
        let window = open_ssh_form_window(app_state, cx);

        window
            .update(cx, |manager, window, cx| {
                manager.access.input_ssh_host.update(cx, |state, cx| {
                    state.set_value("manual.example.com", window, cx)
                });
                manager
                    .access
                    .input_ssh_port
                    .update(cx, |state, cx| state.set_value("2200", window, cx));
                manager
                    .access
                    .input_ssh_user
                    .update(cx, |state, cx| state.set_value("manualuser", window, cx));
            })
            .expect("type the manual target");

        inject_fixture_hosts(&window, &fixture, cx);
        window
            .update(cx, |manager, window, cx| {
                manager.apply_ssh_config_host_index(1, window, cx)
            })
            .expect("select the alias");

        let aliased = window
            .update(cx, |manager, _window, cx| {
                manager
                    .build_ssh_config(cx)
                    .expect("the aliased config builds")
            })
            .expect("read the built config");
        assert_eq!(aliased.ssh_config_host.as_deref(), Some("alpha"));
        assert_eq!(aliased.host, "");

        window
            .update(cx, |manager, window, cx| {
                manager.apply_ssh_config_host_index(0, window, cx)
            })
            .expect("clear back to the manual entry");

        let manual = window
            .update(cx, |manager, _window, cx| {
                manager
                    .build_ssh_config(cx)
                    .expect("the manual config builds")
            })
            .expect("read the built config");
        assert_eq!(manual.ssh_config_host, None);
        assert_eq!(manual.host, "manual.example.com");
        assert_eq!(manual.user, "manualuser");
        assert_eq!(manual.port, 2200);
    }

    /// "Save as tunnel" from an aliased inline config promotes the alias —
    /// not the resolved values — into the saved profile (S2).
    #[gpui::test]
    fn save_as_tunnel_from_an_aliased_inline_config_carries_the_alias(cx: &mut TestAppContext) {
        let _toast_host = init_test_runtime(cx);
        let app_state = test_app_state(cx);
        let fixture = ssh_config_fixture("save-as-tunnel");
        let window = open_ssh_form_window(app_state.clone(), cx);
        inject_fixture_hosts(&window, &fixture, cx);

        window
            .update(cx, |manager, window, cx| {
                manager.apply_ssh_config_host_index(1, window, cx);
                manager.save_current_ssh_as_tunnel(cx);
            })
            .expect("save the aliased inline config as a tunnel");

        let saved = cx.update(|cx| {
            app_state
                .read(cx)
                .ssh_tunnels()
                .last()
                .cloned()
                .expect("the tunnel profile is saved")
        });
        assert_eq!(saved.config.ssh_config_host.as_deref(), Some("alpha"));
        assert_eq!(saved.config.host, "", "no resolved value is copied (S2)");
        assert_eq!(saved.config.user, "");
        assert_eq!(saved.config.port, 22);
        assert_eq!(saved.name, "alpha", "the profile is named after the alias");
    }

    /// With the storage write off the foreground, "Save as tunnel" still
    /// selects the new tunnel at once from the in-memory list; the row is
    /// stored when the executor runs.
    #[gpui::test]
    fn save_as_tunnel_selects_the_new_tunnel_before_its_row_is_stored(cx: &mut TestAppContext) {
        let _toast_host = init_test_runtime(cx);
        let app_state = test_app_state(cx);
        cx.update(|cx| {
            dbflux_ui_base::access_writer::persist_access_writes_in_background(&app_state, cx);
        });
        let fixture = ssh_config_fixture("save-as-tunnel-deferred");
        let window = open_ssh_form_window(app_state.clone(), cx);
        inject_fixture_hosts(&window, &fixture, cx);

        window
            .update(cx, |manager, window, cx| {
                manager.apply_ssh_config_host_index(1, window, cx);
                manager.save_current_ssh_as_tunnel(cx);
            })
            .expect("save the aliased inline config as a tunnel");

        let selected = window
            .update(cx, |manager, _window, _cx| {
                manager.access.selected_ssh_tunnel_id
            })
            .expect("read the selection")
            .expect("the new tunnel is selected");
        let listed = cx.update(|cx| {
            app_state
                .read(cx)
                .ssh_tunnels()
                .iter()
                .any(|tunnel| tunnel.id == selected)
        });
        assert!(listed, "the selected tunnel is in the list at once");

        let db_path = cx.update(|cx| {
            app_state
                .read(cx)
                .storage_runtime()
                .dbflux_db_path()
                .to_path_buf()
        });
        let stored_tunnels = |path: &std::path::Path| {
            let reader = StorageRuntime::for_path(path.to_path_buf()).expect("reopen database");
            dbflux_app::config_loader::load_config(&reader)
                .expect("load configuration")
                .ssh_tunnels
        };
        assert!(stored_tunnels(&db_path).is_empty());

        cx.run_until_parked();

        let stored = stored_tunnels(&db_path);
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].id, selected);
    }

    /// The saved-tunnel selector keeps its previous behaviour: applying a
    /// manual tunnel fills the inline fields exactly and they validate, and
    /// clearing the selection resets the form (PRESERVE).
    #[gpui::test]
    fn applying_a_saved_manual_tunnel_still_fills_the_inline_fields_and_validates(
        cx: &mut TestAppContext,
    ) {
        use dbflux_core::{SshAuthMethod, SshTunnelConfig, SshTunnelProfile};

        let _toast_host = init_test_runtime(cx);
        let app_state = test_app_state(cx);
        let window = open_ssh_form_window(app_state, cx);

        let tunnel = SshTunnelProfile {
            id: uuid::Uuid::new_v4(),
            name: "manual tunnel".to_string(),
            config: SshTunnelConfig {
                host: "bastion.example.com".to_string(),
                port: 2222,
                user: "deploy".to_string(),
                auth_method: SshAuthMethod::PrivateKey { key_path: None },
                ssh_config_host: None,
            },
            save_secret: false,
        };

        window
            .update(cx, |manager, window, cx| {
                manager.apply_ssh_tunnel(&tunnel, None, window, cx);
            })
            .expect("apply the saved manual tunnel");

        let (host, port, user, ok) = window
            .update(cx, |manager, _window, cx| {
                let host = manager.access.input_ssh_host.read(cx).value().to_string();
                let port = manager.access.input_ssh_port.read(cx).value().to_string();
                let user = manager.access.input_ssh_user.read(cx).value().to_string();
                let ok = manager.validate_form(false, cx);
                (host, port, user, ok)
            })
            .expect("read the applied tunnel");
        assert_eq!(host, "bastion.example.com");
        assert_eq!(port, "2222");
        assert_eq!(user, "deploy");
        assert!(ok, "the applied manual tunnel validates");

        window
            .update(cx, |manager, window, cx| {
                manager.clear_ssh_tunnel_selection(window, cx);
            })
            .expect("clear the tunnel selection");

        let (host, port, user, alias) = window
            .update(cx, |manager, _window, cx| {
                let host = manager.access.input_ssh_host.read(cx).value().to_string();
                let port = manager.access.input_ssh_port.read(cx).value().to_string();
                let user = manager.access.input_ssh_user.read(cx).value().to_string();
                let alias = manager
                    .access
                    .ssh_host_picker
                    .read(cx)
                    .selected_alias()
                    .map(str::to_string);
                (host, port, user, alias)
            })
            .expect("read the cleared selection");
        assert_eq!(host, "");
        assert_eq!(port, "22");
        assert_eq!(user, "");
        assert_eq!(alias, None, "clearing leaves no stale alias");
    }

    /// Rehydration of a saved inline profile that references an alias: the
    /// picker shows the alias, the manual inputs stay as stored — empty —
    /// and building the config again reproduces the stored one exactly (A7,
    /// S2). The connection manager keeps no dirty flag, so "not changed"
    /// means the rebuilt config equals the stored one.
    #[gpui::test]
    fn a_freshly_opened_aliased_profile_rehydrates_to_the_stored_config(cx: &mut TestAppContext) {
        use dbflux_core::{ConnectionProfile, DbConfig};

        let mut stored_tunnel = crate::ssh_shared::build_ssh_config_with_alias(
            "ignored",
            "2200",
            "ignored",
            crate::ssh_shared::SshAuthSelection::PrivateKey,
            "",
            Some("alpha"),
        );
        stored_tunnel.auth_method = dbflux_core::SshAuthMethod::PrivateKey { key_path: None };

        let profile = ConnectionProfile::new(
            "aliased inline",
            DbConfig::Postgres {
                use_uri: false,
                uri: None,
                host: "db.internal".into(),
                port: 5432,
                user: "app".into(),
                database: "appdb".into(),
                ssl_mode: None,
                ssl_root_cert_path: None,
                ssl_client_cert_path: None,
                ssl_client_key_path: None,
                ssh_tunnel: Some(stored_tunnel.clone()),
                ssh_tunnel_profile_id: None,
            },
        );

        let _toast_host = init_test_runtime(cx);
        let app_state = test_app_state(cx);
        let window = cx
            .foreground_executor()
            .block_test(cx.update(|cx| {
                cx.open_window(WindowOptions::default(), move |window, cx| {
                    cx.new(|cx| {
                        ConnectionManagerWindow::new_for_edit(app_state, &profile, window, cx)
                    })
                })
            }))
            .expect("connection manager edit window opens");

        let (alias, host, user, port, rebuilt) = window
            .update(cx, |manager, _window, cx| {
                let alias = manager.ssh_config_alias(cx);
                let host = manager.access.input_ssh_host.read(cx).value().to_string();
                let user = manager.access.input_ssh_user.read(cx).value().to_string();
                let port = manager.access.input_ssh_port.read(cx).value().to_string();
                let rebuilt = manager.build_ssh_config(cx);
                (alias, host, user, port, rebuilt)
            })
            .expect("read the rehydrated form");

        assert_eq!(
            alias.as_deref(),
            Some("alpha"),
            "the picker shows the alias"
        );
        assert_eq!(host, "", "the manual inputs stay as stored (A7)");
        assert_eq!(user, "");
        assert_eq!(port, "22");
        let rebuilt = rebuilt.expect("the rehydrated form rebuilds the config");
        assert_eq!(rebuilt.ssh_config_host, stored_tunnel.ssh_config_host);
        assert_eq!(rebuilt.host, stored_tunnel.host);
        assert_eq!(rebuilt.user, stored_tunnel.user);
        assert_eq!(rebuilt.port, stored_tunnel.port);
        assert_eq!(
            rebuilt.auth_method, stored_tunnel.auth_method,
            "the rebuilt config equals the stored one: nothing reads as changed"
        );
    }
}
