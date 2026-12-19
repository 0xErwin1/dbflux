//! The approvals pending on linked machines, as the title-bar bell and the
//! status bar count them next to this computer's own.
//!
//! The approvals document follows a machine only while its tab is open. This
//! model lives on the app state instead: whatever follows the machines'
//! links publishes each machine's pending list here, so the counts do not
//! depend on a tab. It holds plain data, so the UI never sees the link's
//! wire types.

use std::collections::BTreeMap;

/// One call waiting on a machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MachineApproval {
    pub machine_id: String,
    pub machine_name: String,
    pub pending_id: String,
    pub tool_id: String,
    pub actor_id: String,
    /// The connection's name when the machine reported it, else its id.
    pub connection: String,
    /// The classification as the machine named it.
    pub classification: String,
    pub created_at_epoch_ms: i64,
    /// The machine cannot be reached, so this is what it last reported.
    pub stale: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct MachineQueue {
    approvals: Vec<MachineApproval>,
}

/// Every followed machine's pending approvals.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MachineApprovals {
    machines: BTreeMap<String, MachineQueue>,
}

impl MachineApprovals {
    pub fn new() -> Self {
        Self::default()
    }

    /// Replaces what one machine has pending. `stale` marks every entry as
    /// the last known state of an unreachable machine. Returns whether
    /// anything a reader sees changed.
    pub fn publish(
        &mut self,
        machine_id: &str,
        machine_name: &str,
        stale: bool,
        mut approvals: Vec<MachineApproval>,
    ) -> bool {
        for approval in &mut approvals {
            approval.machine_id = machine_id.to_string();
            approval.machine_name = machine_name.to_string();
            approval.stale = stale;
        }
        let queue = MachineQueue { approvals };

        if self.machines.get(machine_id) == Some(&queue) {
            return false;
        }
        if queue.approvals.is_empty() && !self.machines.contains_key(machine_id) {
            return false;
        }
        self.machines.insert(machine_id.to_string(), queue);
        true
    }

    /// Drops a machine that is no longer followed. Returns whether it was
    /// known.
    pub fn forget(&mut self, machine_id: &str) -> bool {
        self.machines.remove(machine_id).is_some()
    }

    /// Every pending approval of every machine, stale ones included.
    pub fn count(&self) -> usize {
        self.machines
            .values()
            .map(|queue| queue.approvals.len())
            .sum()
    }

    /// Every pending approval, oldest first.
    pub fn approvals(&self) -> Vec<MachineApproval> {
        let mut approvals: Vec<MachineApproval> = self
            .machines
            .values()
            .flat_map(|queue| queue.approvals.iter().cloned())
            .collect();
        approvals.sort_by(|left, right| {
            left.created_at_epoch_ms
                .cmp(&right.created_at_epoch_ms)
                .then_with(|| left.machine_id.cmp(&right.machine_id))
                .then_with(|| left.pending_id.cmp(&right.pending_id))
        });
        approvals
    }

    pub fn find(&self, machine_id: &str, pending_id: &str) -> Option<MachineApproval> {
        self.machines
            .get(machine_id)?
            .approvals
            .iter()
            .find(|approval| approval.pending_id == pending_id)
            .cloned()
    }
}

#[cfg(test)]
mod tests;
