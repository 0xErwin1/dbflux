mod copy_dialog;
mod editing;
pub(crate) mod egress_mode;
mod failure;
mod link_dialog;
mod menu;
pub(crate) mod model;
mod panel;
mod pin_dialog;
mod profile_admin;
#[cfg(test)]
pub(crate) mod test_support;
pub(crate) mod tree;
mod unlink_dialog;
mod unlock_dialog;

pub use copy_dialog::{CopyConnectionDialog, CopyMachineEvent};
pub(crate) use editing::RemoteEditing;
pub use link_dialog::{LinkMachineClosed, LinkMachineDialog};
pub use model::MachineAction;
pub(crate) use model::MachineRow;
pub(crate) use panel::RemoteBusy;
pub use panel::{MachinesPanel, MachinesPanelEvent};
pub use pin_dialog::{PinProblemClosed, PinProblemDialog};
pub use profile_admin::{
    AdminTarget, RemoteAdminEvent, RemoveRemoteProfileDialog, ReplaceRemoteSecretDialog,
};
pub use unlink_dialog::{UnlinkMachineClosed, UnlinkMachineDialog};
pub use unlock_dialog::{UnlockMachineClosed, UnlockMachineDialog};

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

/// The keycap a dialog's primary button carries: the key the modal context
/// binds to Execute, or nothing when the user unbound it.
pub(crate) fn execute_hint(cx: &gpui::App) -> Option<gpui::SharedString> {
    use dbflux_core::keymap_types::{Command, ContextId};

    dbflux_components::actions::shortcut_label(
        cx,
        ContextId::Modal.id(),
        Command::Execute.id(),
        "Ctrl ↵",
    )
}
