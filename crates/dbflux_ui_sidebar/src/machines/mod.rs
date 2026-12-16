//! Linked machines in the connections sidebar (T9a).

mod failure;
mod link_dialog;
mod menu;
pub(crate) mod model;
mod panel;
mod pin_dialog;
#[cfg(test)]
mod test_support;
pub(crate) mod tree;
mod unlink_dialog;

pub use link_dialog::{LinkMachineClosed, LinkMachineDialog};
pub use model::MachineAction;
pub(crate) use model::MachineRow;
pub use panel::{MachinesPanel, MachinesPanelEvent};
pub use pin_dialog::{PinProblemClosed, PinProblemDialog};
pub use unlink_dialog::{UnlinkMachineClosed, UnlinkMachineDialog};

/// The keycap a dialog's Cancel button carries (08): the key the modal
/// context binds to Cancel, or nothing when the user unbound it.
pub(crate) fn escape_hint(cx: &gpui::App) -> Option<gpui::SharedString> {
    use dbflux_core::keymap_types::{Command, ContextId};

    dbflux_components::actions::shortcut_label(
        cx,
        ContextId::Modal.id(),
        Command::Cancel.id(),
        "Esc",
    )
}
