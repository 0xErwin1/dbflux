//! Linked machines in the connections sidebar (T9a).

mod failure;
mod link_dialog;
mod model;
mod panel;
mod pin_dialog;
#[cfg(test)]
mod test_support;
mod unlink_dialog;

pub use link_dialog::{LinkMachineClosed, LinkMachineDialog};
pub use panel::{MachinesPanel, MachinesPanelEvent};
pub use pin_dialog::{PinProblemClosed, PinProblemDialog};
pub use unlink_dialog::{UnlinkMachineClosed, UnlinkMachineDialog};
