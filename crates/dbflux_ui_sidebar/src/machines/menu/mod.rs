//! What a machine row does in the connections tree: its context menu, its
//! Enter action and the buttons of its block all run [`MachineAction`]s
//! through the machines model.

use dbflux_core::SchemaNodeId;
use gpui::{App, Context};

use super::editing::RemoteEditing;
use super::model::{MachineAction, MachineRow};
use crate::{ContextMenuAction, ContextMenuItem, Sidebar};

impl Sidebar {
    pub(crate) fn machine_row(&self, machine_id: &str, cx: &App) -> Option<MachineRow> {
        self.machines
            .read(cx)
            .rows()
            .into_iter()
            .find(|row| row.id == machine_id)
    }

    pub(crate) fn machine_menu_items(&self, item_id: &str, cx: &App) -> Vec<ContextMenuItem> {
        let Some(SchemaNodeId::Machine { machine_id }) = crate::parse_node_id(item_id) else {
            return Vec::new();
        };
        let Some(row) = self.machine_row(&machine_id, cx) else {
            return Vec::new();
        };

        let new_connection = self.offers_new_connection(&machine_id, cx).then(|| {
            ContextMenuItem::item(
                dbflux_i18n::t!("sidebar.menu.new_connection"),
                ContextMenuAction::NewConnection,
            )
        });
        let actions = row.menu_actions().into_iter().map(|action| {
            let label = dbflux_i18n::t!(action.label_key(true));
            let menu_action = ContextMenuAction::Machine(action);
            if action == MachineAction::Unlink {
                ContextMenuItem::danger(label, menu_action)
            } else {
                ContextMenuItem::item(label, menu_action)
            }
        });
        new_connection.into_iter().chain(actions).collect()
    }

    /// The menu of a profile that lives on a machine: only what the desktop
    /// does with it. The profile itself is kept on the machine.
    pub(crate) fn remote_profile_menu(
        is_connected: bool,
        connect_failed: bool,
        administrable: bool,
        editing: RemoteEditing,
    ) -> Vec<ContextMenuItem> {
        let mut items = Vec::new();
        if is_connected {
            Self::append_menu_section(
                &mut items,
                [
                    ContextMenuItem::item(
                        dbflux_i18n::t!("sidebar.menu.disconnect"),
                        ContextMenuAction::Disconnect,
                    ),
                    ContextMenuItem::item(
                        dbflux_i18n::t!("sidebar.menu.refresh"),
                        ContextMenuAction::Refresh,
                    ),
                ],
            );
        } else {
            let label = if connect_failed {
                dbflux_i18n::t!("sidebar.menu.retry_connect")
            } else {
                dbflux_i18n::t!("sidebar.menu.connect")
            };
            let mut section = vec![ContextMenuItem::item(label, ContextMenuAction::Connect)];
            if connect_failed {
                section.push(ContextMenuItem::item(
                    dbflux_i18n::t!("sidebar.menu.dismiss_error"),
                    ContextMenuAction::DismissConnectError,
                ));
            }
            Self::append_menu_section(&mut items, section);
        }
        let mut editing_section = Vec::new();
        if editing == RemoteEditing::Full {
            editing_section.push(ContextMenuItem::item(
                dbflux_i18n::t!("sidebar.menu.edit"),
                ContextMenuAction::Edit,
            ));
        }
        if editing != RemoteEditing::None {
            editing_section.push(ContextMenuItem::item(
                dbflux_i18n::t!("sidebar.menu.rename"),
                ContextMenuAction::RenameFolder,
            ));
        }
        if !editing_section.is_empty() {
            Self::append_menu_section(&mut items, editing_section);
        }
        if administrable {
            Self::append_menu_section(
                &mut items,
                [
                    ContextMenuItem::item(
                        dbflux_i18n::t!("sidebar.menu.replace_remote_secret"),
                        ContextMenuAction::ReplaceRemoteSecret,
                    ),
                    ContextMenuItem::danger(
                        dbflux_i18n::t!("sidebar.menu.remove_remote_profile"),
                        ContextMenuAction::RemoveRemoteProfile,
                    ),
                ],
            );
        }
        items
    }

    pub(crate) fn run_machine_action(
        &mut self,
        machine_id: &str,
        action: MachineAction,
        cx: &mut Context<Self>,
    ) {
        self.machines.update(cx, |machines, cx| {
            machines.run_action(machine_id, action, cx)
        });
    }

    pub(crate) fn run_machine_primary_action(&mut self, machine_id: &str, cx: &mut Context<Self>) {
        if let Some(action) = self
            .machine_row(machine_id, cx)
            .and_then(|row| row.primary_action())
        {
            self.run_machine_action(machine_id, action, cx);
        }
    }
}

#[cfg(test)]
mod tests;
