//! What the editor's connection chip and the status bar say about the machine
//! a connection runs on: nothing while the link is fine, and one of two words
//! when it is not. The split follows the sidebar's tones (red: the link
//! failed or its key may be hostile; amber: the machine waits for something
//! the user can do, here the keyring).

use dbflux_machine_link::{LinkState, PinProblem};
use tokio::sync::watch;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MachineHealth {
    /// Connecting or connected: the machine is just where the connection runs.
    #[default]
    Normal,
    /// The link failed, was stopped, or the machine's key cannot be trusted.
    Unreachable,
    /// The machine's pin cannot be read until the keyring is unlocked.
    KeyringLocked,
}

impl MachineHealth {
    /// `None` for a machine the host has no link for: nothing is known, so
    /// nothing is claimed.
    pub fn from_link(state: Option<&LinkState>) -> Self {
        match state {
            None | Some(LinkState::Connecting { .. } | LinkState::Connected { .. }) => Self::Normal,
            Some(LinkState::Unreachable { .. } | LinkState::Stopped) => Self::Unreachable,
            Some(LinkState::PinMismatch(PinProblem::KeyringUnavailable)) => Self::KeyringLocked,
            Some(LinkState::PinMismatch(_)) => Self::Unreachable,
        }
    }
}

/// Wakes when a machine's link changes state, so a chip that names the machine
/// can redraw. The wait does not need a Tokio context: any executor can poll
/// it.
pub struct MachineHealthWatch(watch::Receiver<LinkState>);

impl MachineHealthWatch {
    pub(crate) fn new(receiver: watch::Receiver<LinkState>) -> Self {
        Self(receiver)
    }

    /// Waits for the next change. `false` once the link is gone for good.
    pub async fn changed(&mut self) -> bool {
        self.0.changed().await.is_ok()
    }

    pub fn health(&self) -> MachineHealth {
        MachineHealth::from_link(Some(&self.0.borrow()))
    }
}

#[cfg(test)]
mod tests;
