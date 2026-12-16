//! Linked machines in the connections sidebar (T9a).

mod failure;
mod link_dialog;
mod model;
mod panel;
#[cfg(test)]
mod test_support;

pub use link_dialog::{LinkMachineClosed, LinkMachineDialog};
pub use panel::{MachinesPanel, MachinesPanelEvent};
