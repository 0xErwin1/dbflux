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
