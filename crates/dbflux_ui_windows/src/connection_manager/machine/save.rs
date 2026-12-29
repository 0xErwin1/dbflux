//! Saving on the machine: an update of the connection read from it, or a copy
//! for a new one.

use std::collections::HashSet;

use dbflux_core::{ConnectionOrigin, ConnectionProfile};
use dbflux_driver_remote::sanitize_machine_text;
use dbflux_ipc::daemon_socket::{OperatorOp, OperatorReply, ProfileUpdate};
use dbflux_machine_link::{
    AdminRefusal, CopyOutcome, UpdateResult, interpret_copy_failure, interpret_copy_reply,
    read_update, update_op,
};
use dbflux_ui_base::machine_text::{refusal_lines, report_machine_lines};
use dbflux_ui_base::toast::{Toast, now_hms};
use dbflux_ui_base::user_error::ErrorKind;
use dbflux_ui_base::{AppStateChanged, AppStateEntity, MachineProfilesChanged};
use gpui::{App, AppContext as _, Context, Entity, Window};

use super::MachineTarget;
use crate::connection_manager::{ConnectionManagerWindow, DismissEvent};

enum Saved {
    Stored {
        warning: Option<String>,
    },
    /// `failed` is what broke; the form's own checks have nothing to report.
    Refused {
        lines: Vec<String>,
        failed: Option<ErrorKind>,
    },
    /// A create left without an answer: the machine may hold the connection.
    Unanswered {
        cause: Option<String>,
    },
}

fn rejected(lines: Vec<String>) -> Saved {
    Saved::Refused {
        lines,
        failed: Some(ErrorKind::Network),
    }
}

/// A new connection whose create may already be on the machine.
struct Retried {
    name: String,
    driver_id: String,
    /// What the machine listed before the first try.
    listed: HashSet<String>,
}

/// Whether the machine lists a connection like the one that got no answer,
/// which it did not list before.
async fn already_stored(target: &MachineTarget, retried: &Retried) -> Result<bool, Saved> {
    let machine = target.machine_name.as_str();
    let unreachable =
        |detail: String| rejected(refusal_lines(&AdminRefusal::unreachable(detail), machine));
    let request = target
        .host
        .request(&target.machine_id, OperatorOp::ListProfiles);
    match request.await {
        Ok(Ok(OperatorReply::Profiles { profiles })) => Ok(profiles.iter().any(|profile| {
            profile.name == retried.name
                && profile.driver == retried.driver_id
                && !retried.listed.contains(&profile.id)
        })),
        Ok(Ok(_)) => Err(unreachable(dbflux_i18n::t!(
            "machines.profiles.unexpected_reply"
        ))),
        Ok(Err(error)) => Err(unreachable(error.to_string())),
        Err(error) => Err(unreachable(error.to_string())),
    }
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
        |detail: String| rejected(refusal_lines(&AdminRefusal::unreachable(detail), machine));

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
            UpdateResult::Refused { refusal, .. } => rejected(refusal_lines(&refusal, machine)),
        },
        Ok(Err(error)) => unreachable(error.to_string()),
        Err(error) => unreachable(error.to_string()),
    }
}

fn copy_saved(outcome: CopyOutcome, machine: &str) -> Saved {
    let refused = |refusal: AdminRefusal| rejected(refusal_lines(&refusal, machine));
    match outcome {
        CopyOutcome::Copied { warning, .. } => Saved::Stored {
            warning: warning.map(|warning| sanitize_machine_text(&warning)),
        },
        CopyOutcome::SecretsLocked => refused(AdminRefusal::StoreLocked),
        CopyOutcome::StoreNotInitialized => refused(AdminRefusal::StoreNotInitialized),
        CopyOutcome::ProxyCaUnsupported => rejected(vec![dbflux_i18n::t!(
            "machines.copy.file.proxy_ca_unsupported_title",
            machine = machine
        )]),
        CopyOutcome::Unanswered { message } => Saved::Unanswered {
            cause: Some(sanitize_machine_text(&message)),
        },
        CopyOutcome::DriverUnavailable { message }
        | CopyOutcome::AuditUnavailable { message }
        | CopyOutcome::Refused { message, .. } => rejected(vec![sanitize_machine_text(&message)]),
    }
}

/// The id this computer gives a connection of the machine.
fn local_id(target: &MachineTarget, remote_id: &str) -> uuid::Uuid {
    ConnectionOrigin {
        machine_id: target.machine_id.clone(),
        machine_name: target.machine_name.clone(),
        profile_id: remote_id.to_string(),
    }
    .local_profile_id()
}

/// What follows a connection stored on a machine, whether or not the window
/// that saved it is still open. `was_open` is the connection this computer had
/// open when it asked: the machine closes its sessions, which may be noticed
/// before its answer is.
fn after_save(
    app_state: &Entity<AppStateEntity>,
    target: &MachineTarget,
    remote_id: Option<&str>,
    was_open: bool,
    cx: &mut App,
) {
    let local_id = remote_id.map(|remote_id| local_id(target, remote_id));
    app_state.update(cx, |state, cx| {
        if let Some(local_id) = local_id
            && (was_open || state.connections().contains_key(&local_id))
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
        let listed = machine.unanswered.clone().unwrap_or_else(|| {
            let state = self.app_state.read(cx);
            state
                .remote_profiles()
                .for_machine(&target.machine_id)
                .iter()
                .map(|entry| entry.summary.id.clone())
                .collect()
        });
        let retried = machine.unanswered.is_some().then(|| Retried {
            name: profile.name.clone(),
            driver_id: profile.driver_id(),
            listed: listed.clone(),
        });
        let pending = self.gather_for_machine(profile, true, cx);
        let was_open = remote_id.as_deref().is_some_and(|remote_id| {
            self.app_state
                .read(cx)
                .connections()
                .contains_key(&local_id(&target, remote_id))
        });
        let app_state = self.app_state.clone();
        let window_handle = window.window_handle();
        self.profile_save_in_flight = true;
        cx.notify();

        cx.spawn(async move |this, cx| {
            let resolved = cx
                .background_executor()
                .spawn(async move { pending.resolve() })
                .await;
            let stored_before = match &retried {
                Some(retried) => already_stored(&target, retried).await,
                None => Ok(false),
            };
            let saved = match (resolved, stored_before) {
                (Err(unsent), _) => Saved::Refused {
                    lines: unsent.lines,
                    failed: unsent.failed,
                },
                (Ok(_), Err(saved)) => saved,
                (Ok(_), Ok(true)) => Saved::Unanswered { cause: None },
                (Ok(update), Ok(false)) => send(&target, update, remote_id.is_none()).await,
            };

            cx.update(|cx| match saved {
                Saved::Stored { warning } => {
                    after_save(&app_state, &target, remote_id.as_deref(), was_open, cx);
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
                Saved::Refused { lines, failed } => {
                    let shown = this.update(cx, |this, cx| {
                        this.show_save_failure(lines.clone(), cx);
                    });
                    // A form check is only the window's to say.
                    if let Some(kind) = failed.or(shown.is_err().then_some(ErrorKind::User)) {
                        report_machine_lines(kind, lines, cx);
                    }
                }
                Saved::Unanswered { cause } => {
                    let machine = target.machine_name.as_str();
                    let mut lines = vec![dbflux_i18n::t!(
                        "machines.copy.result.no_reply",
                        machine = machine
                    )];
                    lines.extend(cause);
                    this.update(cx, |this, cx| {
                        if let Some(machine) = &mut this.machine {
                            machine.unanswered = Some(listed);
                        }
                        this.show_save_failure(lines.clone(), cx);
                    })
                    .ok();
                    app_state.update(cx, |_, cx| {
                        cx.emit(MachineProfilesChanged {
                            machine_id: target.machine_id.clone(),
                        });
                    });
                    report_machine_lines(ErrorKind::Network, lines, cx);
                }
            });
        })
        .detach();
    }

    /// Keeps what was typed and says why it was not saved.
    fn show_save_failure(&mut self, lines: Vec<String>, cx: &mut Context<Self>) {
        self.profile_save_in_flight = false;
        self.validation_errors = lines;
        cx.notify();
    }
}
