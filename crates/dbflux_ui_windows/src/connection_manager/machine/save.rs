//! Saving on the machine: an update of the connection read from it, or a copy
//! for a new one.

use dbflux_core::{ConnectionOrigin, ConnectionProfile};
use dbflux_driver_remote::sanitize_machine_text;
use dbflux_ipc::daemon_socket::{OperatorOp, ProfileUpdate};
use dbflux_machine_link::{
    AdminRefusal, CopyOutcome, UpdateResult, interpret_copy_failure, interpret_copy_reply,
    read_update, update_op,
};
use dbflux_ui_base::machine_text::refusal_lines;
use dbflux_ui_base::toast::{Toast, now_hms};
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use dbflux_ui_base::{AppStateChanged, AppStateEntity, MachineProfilesChanged};
use gpui::{App, AppContext as _, Context, Entity, Window};

use super::MachineTarget;
use crate::connection_manager::{ConnectionManagerWindow, DismissEvent};

enum Saved {
    Stored { warning: Option<String> },
    Refused(Vec<String>),
}

fn create_op(update: ProfileUpdate) -> OperatorOp {
    OperatorOp::CopyProfile {
        profile: update.profile,
        secrets: update.secrets,
        bastion_host_key: update.bastion_host_key,
        ssh_tunnel_profile: update.ssh_tunnel_profile,
        proxy_profile: update.proxy_profile,
        auth_profile: update.auth_profile,
    }
}

async fn send(target: &MachineTarget, update: ProfileUpdate, is_new: bool) -> Saved {
    let operation = if is_new {
        create_op(update)
    } else {
        update_op(update)
    };
    let answer = target.host.request(&target.machine_id, operation).await;
    let machine = target.machine_name.as_str();
    let unreachable =
        |detail: String| Saved::Refused(refusal_lines(&AdminRefusal::unreachable(detail), machine));

    if is_new {
        let outcome = match answer {
            Ok(Ok(reply)) => interpret_copy_reply(&reply),
            Ok(Err(error)) => interpret_copy_failure(&error),
            Err(error) => return unreachable(error.to_string()),
        };
        return copy_saved(outcome, machine);
    }

    match answer {
        Ok(Ok(reply)) => match read_update(&reply) {
            UpdateResult::Updated { warning, .. } => Saved::Stored {
                warning: warning.map(|warning| sanitize_machine_text(&warning)),
            },
            UpdateResult::Refused { refusal, .. } => {
                Saved::Refused(refusal_lines(&refusal, machine))
            }
        },
        Ok(Err(error)) => unreachable(error.to_string()),
        Err(error) => unreachable(error.to_string()),
    }
}

fn copy_saved(outcome: CopyOutcome, machine: &str) -> Saved {
    let refused = |refusal: AdminRefusal| Saved::Refused(refusal_lines(&refusal, machine));
    match outcome {
        CopyOutcome::Copied { warning, .. } => Saved::Stored {
            warning: warning.map(|warning| sanitize_machine_text(&warning)),
        },
        CopyOutcome::SecretsLocked => refused(AdminRefusal::StoreLocked),
        CopyOutcome::StoreNotInitialized => refused(AdminRefusal::StoreNotInitialized),
        CopyOutcome::ProxyCaUnsupported => Saved::Refused(vec![dbflux_i18n::t!(
            "machines.copy.file.proxy_ca_unsupported_title",
            machine = machine
        )]),
        CopyOutcome::Unanswered { message } => refused(AdminRefusal::unreachable(message)),
        CopyOutcome::DriverUnavailable { message }
        | CopyOutcome::AuditUnavailable { message }
        | CopyOutcome::Refused { message, .. } => {
            Saved::Refused(vec![sanitize_machine_text(&message)])
        }
    }
}

/// What follows a connection stored on a machine, whether or not the window
/// that saved it is still open.
fn after_save(
    app_state: &Entity<AppStateEntity>,
    target: &MachineTarget,
    remote_id: Option<&str>,
    cx: &mut App,
) {
    let local_id = remote_id.map(|remote_id| {
        ConnectionOrigin {
            machine_id: target.machine_id.clone(),
            machine_name: target.machine_name.clone(),
            profile_id: remote_id.to_string(),
        }
        .local_profile_id()
    });
    app_state.update(cx, |state, cx| {
        if let Some(local_id) = local_id
            && state.connections().contains_key(&local_id)
        {
            state.pending_edit_reconnect_prompt = Some(local_id);
        }
        cx.emit(MachineProfilesChanged {
            machine_id: target.machine_id.clone(),
        });
        cx.emit(AppStateChanged);
    });
}

impl ConnectionManagerWindow {
    pub(in crate::connection_manager) fn save_on_machine(
        &mut self,
        profile: ConnectionProfile,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(machine) = &self.machine else {
            return;
        };
        let target = machine.target.clone();
        let remote_id = machine.remote_id.clone();
        let pending = self.gather_for_machine(profile, true, cx);
        let app_state = self.app_state.clone();
        let window_handle = window.window_handle();
        self.profile_save_in_flight = true;
        cx.notify();

        cx.spawn(async move |this, cx| {
            let resolved = cx
                .background_executor()
                .spawn(async move { pending.resolve() })
                .await;
            let saved = match resolved {
                Ok(update) => send(&target, update, remote_id.is_none()).await,
                Err(lines) => Saved::Refused(lines),
            };

            cx.update(|cx| match saved {
                Saved::Stored { warning } => {
                    after_save(&app_state, &target, remote_id.as_deref(), cx);
                    if let Some(warning) = warning {
                        Toast::warning(warning).meta_right(now_hms()).push(cx);
                    }
                    let closed = cx.update_window(window_handle, |_, window, cx| {
                        this.update(cx, |_, cx| cx.emit(DismissEvent)).ok();
                        window.remove_window();
                    });
                    if closed.is_err() {
                        log::debug!("The connection manager closed before its machine answered");
                    }
                }
                Saved::Refused(lines) => {
                    let shown = this.update(cx, |this, cx| {
                        this.profile_save_in_flight = false;
                        this.validation_errors = lines.clone();
                        cx.notify();
                    });
                    if shown.is_err() {
                        let mut lines = lines.into_iter();
                        let summary = lines.next().unwrap_or_default();
                        let error = UserFacingError::new(ErrorKind::Network, summary);
                        report_error(error.with_cause(lines.collect::<Vec<_>>().join(" ")), cx);
                    }
                }
            });
        })
        .detach();
    }
}
