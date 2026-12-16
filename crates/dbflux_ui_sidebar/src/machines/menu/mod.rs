//! What a machine row does in the connections tree: its context menu, its
//! Enter action and the buttons of its block all run [`MachineAction`]s
//! through the machines model.

use dbflux_core::SchemaNodeId;
use gpui::{App, Context};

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

    /// The entries of a machine's context menu: only what its state allows.
    pub(crate) fn machine_menu_items(&self, item_id: &str, cx: &App) -> Vec<ContextMenuItem> {
        let Some(SchemaNodeId::Machine { machine_id }) = crate::parse_node_id(item_id) else {
            return Vec::new();
        };
        let Some(row) = self.machine_row(&machine_id, cx) else {
            return Vec::new();
        };

        row.menu_actions()
            .into_iter()
            .map(|action| {
                let label = dbflux_i18n::t!(action.label_key(true));
                let menu_action = ContextMenuAction::Machine(action);
                if action == MachineAction::Unlink {
                    ContextMenuItem::danger(label, menu_action)
                } else {
                    ContextMenuItem::item(label, menu_action)
                }
            })
            .collect()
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

    /// Enter on a machine row: what its state asks for, if anything.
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
