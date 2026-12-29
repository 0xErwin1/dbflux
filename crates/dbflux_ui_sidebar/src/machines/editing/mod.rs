//! What the tree offers to set up on a linked machine: a new connection, and
//! editing or renaming one it keeps.

use dbflux_driver_remote::sanitize_machine_text;
use dbflux_ipc::daemon_socket::{OperatorCapability, ProfileUpdate};
use dbflux_machine_link::{
    AdminRefusal, UpdateResult, read_profile_op, read_profile_settings, read_update, update_op,
};
use dbflux_ui_base::machine_text::refusal_lines;
use dbflux_ui_base::toast::{Toast, now_hms};
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use dbflux_ui_base::{AppStateChanged, MachineProfilesChanged};
use gpui::{App, Context};
use uuid::Uuid;

use crate::Sidebar;

/// What the machine and this computer allow on a connection it keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RemoteEditing {
    None,
    /// This computer lacks the driver the form would need.
    Rename,
    Full,
}

impl Sidebar {
    pub(crate) fn remote_editing(&self, profile_id: Uuid, cx: &App) -> RemoteEditing {
        let state = self.app_state.read(cx);
        let Some(entry) = state.remote_profile(profile_id) else {
            return RemoteEditing::None;
        };
        let machines = self.machines.read(cx);
        if !machines.advertises(&entry.machine_id, OperatorCapability::ProfileEdit) {
            RemoteEditing::None
        } else if state.drivers().contains_key(&entry.summary.driver) {
            RemoteEditing::Full
        } else {
            RemoteEditing::Rename
        }
    }

    /// A new connection needs the machine's driver list and a way to send it.
    pub(crate) fn offers_new_connection(&self, machine_id: &str, cx: &App) -> bool {
        let machines = self.machines.read(cx);
        [
            OperatorCapability::ConnectionForm,
            OperatorCapability::CopyProfile,
        ]
        .into_iter()
        .all(|capability| machines.advertises(machine_id, capability))
    }

    /// Changes the name on the machine, with every other setting handed back
    /// as it was read.
    pub(crate) fn rename_remote_profile(
        &mut self,
        profile_id: Uuid,
        name: String,
        cx: &mut Context<Self>,
    ) {
        let Some(entry) = self.app_state.read(cx).remote_profile(profile_id).cloned() else {
            return;
        };
        let Some(host) = self.machines.read(cx).host() else {
            return;
        };
        if entry.summary.name == name {
            return;
        }
        let app_state = self.app_state.clone();
        let read = host.request(&entry.machine_id, read_profile_op(&entry.summary.id));

        cx.spawn(async move |_, cx| {
            let unreachable = |detail: String| AdminRefusal::unreachable(detail);
            let settings = match cx.background_executor().spawn(read).await {
                Ok(Ok(reply)) => read_profile_settings(&reply),
                Ok(Err(error)) => Err(unreachable(error.to_string())),
                Err(error) => Err(unreachable(error.to_string())),
            };
            let renamed = match settings {
                Ok(settings) => {
                    let mut profile = settings.profile;
                    if let Some(fields) = profile.as_object_mut() {
                        fields.insert("name".to_string(), name.into());
                    }
                    let update = ProfileUpdate {
                        profile,
                        ..Default::default()
                    };
                    let request = host.request(&entry.machine_id, update_op(update));
                    match cx.background_executor().spawn(request).await {
                        Ok(Ok(reply)) => match read_update(&reply) {
                            UpdateResult::Updated { warning, .. } => Ok(warning),
                            UpdateResult::Refused { refusal, .. } => Err(refusal),
                        },
                        Ok(Err(error)) => Err(unreachable(error.to_string())),
                        Err(error) => Err(unreachable(error.to_string())),
                    }
                }
                Err(refusal) => Err(refusal),
            };

            cx.update(|cx| match renamed {
                Ok(warning) => app_state.update(cx, |state, cx| {
                    if let Some(warning) = warning {
                        Toast::warning(sanitize_machine_text(&warning))
                            .meta_right(now_hms())
                            .push(cx);
                    }
                    // The machine closes the sessions of a changed connection.
                    if state.connections().contains_key(&entry.local_id) {
                        state.pending_edit_reconnect_prompt = Some(entry.local_id);
                    }
                    cx.emit(MachineProfilesChanged {
                        machine_id: entry.machine_id.clone(),
                    });
                    cx.emit(AppStateChanged);
                }),
                Err(refusal) => {
                    let mut lines = refusal_lines(&refusal, &entry.machine_name).into_iter();
                    let summary = lines.next().unwrap_or_default();
                    let error = UserFacingError::new(ErrorKind::Network, summary);
                    report_error(error.with_cause(lines.collect::<Vec<_>>().join(" ")), cx);
                }
            });
        })
        .detach();
    }
}

#[cfg(test)]
mod tests;
