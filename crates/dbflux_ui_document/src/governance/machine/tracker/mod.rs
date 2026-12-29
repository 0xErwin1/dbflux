//! What the machines' pending lists look like to something that follows
//! their links without showing them: the follower behind the bell and the
//! status bar. Pure, so event sequences, resyncs and link loss are testable
//! without a window.

use std::collections::{BTreeMap, HashMap};

use dbflux_app::machine_links::LinkEvent;
use dbflux_ipc::daemon_socket::{PendingApprovalSummary, ProfileSummary};
use dbflux_machine_link::{ApprovalBook, EventIntake, ListRead};
use dbflux_ui_base::machine_approvals::MachineApproval;

struct Followed {
    name: String,
    book: ApprovalBook,
    intake: EventIntake,
    reachable: bool,
    /// Connection names by id, for naming what a call targets.
    profiles: HashMap<String, String>,
}

/// One book per followed machine, kept current from the machine's list and
/// its pushed events.
#[derive(Default)]
pub(super) struct ApprovalTracker {
    machines: BTreeMap<String, Followed>,
}

/// What a machine's book comes to: what the bell and the status bar show.
pub(super) struct Snapshot {
    pub(super) name: String,
    pub(super) stale: bool,
    pub(super) approvals: Vec<MachineApproval>,
}

impl ApprovalTracker {
    pub(super) fn follow(&mut self, machine_id: &str, name: &str, reachable: bool) {
        self.machines
            .entry(machine_id.to_string())
            .or_insert(Followed {
                name: name.to_string(),
                book: ApprovalBook::new(),
                intake: EventIntake::new(),
                reachable,
                profiles: HashMap::new(),
            });
    }

    pub(super) fn unfollow(&mut self, machine_id: &str) {
        self.machines.remove(machine_id);
    }

    pub(super) fn followed(&self) -> Vec<String> {
        self.machines.keys().cloned().collect()
    }

    /// Applies what the link pushed. Returns whether the machine's lists must
    /// be read again: the link connected, or events were lost.
    pub(super) fn link_event(&mut self, machine_id: &str, event: LinkEvent) -> bool {
        let Some(followed) = self.machines.get_mut(machine_id) else {
            return false;
        };
        let intake = followed.intake.take_link_event(event);
        if let Some(event) = intake.event {
            followed.book.apply(&event);
        }
        intake.resync
    }

    /// See [`ApprovalBook::begin_read`].
    pub(super) fn begin_read(&mut self, machine_id: &str) -> Option<ListRead> {
        self.machines
            .get_mut(machine_id)
            .map(|followed| followed.book.begin_read())
    }

    /// See [`ApprovalBook::finish_read`].
    pub(super) fn finish_read(
        &mut self,
        machine_id: &str,
        read: ListRead,
        pending: Option<Vec<PendingApprovalSummary>>,
    ) -> bool {
        self.machines
            .get_mut(machine_id)
            .is_some_and(|followed| followed.book.finish_read(read, pending))
    }

    pub(super) fn apply_profiles(&mut self, machine_id: &str, profiles: Vec<ProfileSummary>) {
        if let Some(followed) = self.machines.get_mut(machine_id) {
            followed.profiles = profiles
                .into_iter()
                .map(|summary| (summary.id, summary.name))
                .collect();
        }
    }

    /// Notes whether the link is up. A machine that is not reachable keeps
    /// what it last reported, marked stale.
    pub(super) fn set_reachable(&mut self, machine_id: &str, reachable: bool) {
        if let Some(followed) = self.machines.get_mut(machine_id) {
            followed.reachable = reachable;
        }
    }

    pub(super) fn snapshot(&self, machine_id: &str) -> Option<Snapshot> {
        let followed = self.machines.get(machine_id)?;
        let approvals = followed
            .book
            .items()
            .iter()
            .map(|item| MachineApproval {
                machine_id: machine_id.to_string(),
                machine_name: followed.name.clone(),
                pending_id: item.pending_id.clone(),
                tool_id: item.tool_id.clone(),
                actor_id: item.actor_id.clone(),
                connection: followed
                    .profiles
                    .get(&item.connection_id)
                    .cloned()
                    .unwrap_or_else(|| item.connection_id.clone()),
                classification: item.classification.clone(),
                created_at_epoch_ms: item.created_at_epoch_ms,
                stale: !followed.reachable,
            })
            .collect();
        Some(Snapshot {
            name: followed.name.clone(),
            stale: !followed.reachable,
            approvals,
        })
    }
}

#[cfg(test)]
mod tests;
