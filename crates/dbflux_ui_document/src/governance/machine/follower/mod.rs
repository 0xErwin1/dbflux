//! Follows every linked machine's approvals for the bell and the status bar,
//! whether or not the approvals tab is open.
//!
//! It reads each machine's list when the link connects and keeps it current
//! from the events the machine pushes, like the view does, and publishes
//! what that comes to on the app state
//! ([`dbflux_ui_base::machine_approvals`]). A link that goes down keeps the
//! last known list, marked stale; a `Resync` or lost events read the lists
//! again.

use std::collections::HashMap;
use std::sync::Arc;

use dbflux_app::machine_links::{LinkState, MachinesHost};
use dbflux_ipc::daemon_socket::{OperatorOp, OperatorReply};
use dbflux_machine_link::MachineRecord;
use dbflux_ui_base::AppStateEntity;
use gpui::{Context, Entity, Subscription, Task};

use super::tracker::ApprovalTracker;

/// How long to wait before looking for the state channel of a link that was
/// replaced or ended.
pub(super) const LINK_RESUBSCRIBE: std::time::Duration = std::time::Duration::from_secs(1);

pub(in crate::governance) struct MachineApprovalFollower {
    app_state: Entity<AppStateEntity>,
    host: Option<Arc<MachinesHost>>,
    tracker: ApprovalTracker,
    tasks: HashMap<String, Vec<Task<()>>>,
    scanning: bool,
    _app_state_changes: Subscription,
}

fn is_connected(host: &MachinesHost, machine_id: &str) -> bool {
    matches!(
        host.link_state(machine_id),
        Some(LinkState::Connected { .. })
    )
}

impl MachineApprovalFollower {
    pub(in crate::governance) fn new(
        app_state: Entity<AppStateEntity>,
        host: Option<Arc<MachinesHost>>,
        cx: &mut Context<Self>,
    ) -> Self {
        let app_state_changes = cx.observe(&app_state, |this, _, cx| this.sync(cx));
        let mut follower = Self {
            app_state,
            host,
            tracker: ApprovalTracker::default(),
            tasks: HashMap::new(),
            scanning: false,
            _app_state_changes: app_state_changes,
        };
        follower.sync(cx);
        follower
    }

    /// Follows the machines that have a link, once a machine is linked or
    /// unlinked.
    fn sync(&mut self, cx: &mut Context<Self>) {
        let Some(host) = self.host.clone() else {
            return;
        };
        if self.scanning || host.linked_machine_ids() == self.tracker.followed() {
            return;
        }
        self.scanning = true;

        cx.spawn(async move |this, cx| {
            let worker = host.clone();
            let records = cx
                .background_executor()
                .spawn(async move { worker.machines() })
                .await;
            this.update(cx, |follower, cx| {
                follower.scanning = false;
                match records {
                    Ok(records) => follower.follow(&records, cx),
                    Err(error) => log::warn!("the linked machines could not be read: {error}"),
                }
            })
            .ok();
        })
        .detach();
    }

    fn follow(&mut self, records: &[MachineRecord], cx: &mut Context<Self>) {
        let Some(host) = self.host.clone() else {
            return;
        };
        let linked = host.linked_machine_ids();

        for gone in self
            .tracker
            .followed()
            .into_iter()
            .filter(|id| !linked.contains(id))
        {
            self.tracker.unfollow(&gone);
            self.tasks.remove(&gone);
            self.app_state
                .update(cx, |state, cx| state.forget_machine_approvals(&gone, cx));
        }

        for record in records {
            let id = record.id();
            if !linked.iter().any(|linked| linked == id) || self.tasks.contains_key(id) {
                continue;
            }
            self.tracker
                .follow(id, record.display_name(), is_connected(&host, id));
            let tasks = self.spawn_followers(id, &host, cx);
            self.tasks.insert(id.to_string(), tasks);
            self.publish(id, cx);
        }
    }

    /// One task follows what the machine pushes and one its link.
    fn spawn_followers(
        &self,
        machine_id: &str,
        host: &Arc<MachinesHost>,
        cx: &mut Context<Self>,
    ) -> Vec<Task<()>> {
        let mut events = host.subscribe_events(machine_id);
        let id = machine_id.to_string();
        let event_task = cx.spawn(async move |this, cx| {
            if this
                .update(cx, |follower, cx| follower.read_lists(&id, cx))
                .is_err()
            {
                return;
            }
            while let Some(event) = events.next().await {
                let alive = this.update(cx, |follower, cx| follower.link_event(&id, event, cx));
                if alive.is_err() {
                    return;
                }
            }
        });

        let id = machine_id.to_string();
        let watched = host.clone();
        let link_task = cx.spawn(async move |this, cx| {
            // A reconnect replaces the link and with it the channel that
            // reports its state, so a closed channel is followed by looking
            // for the new one.
            loop {
                if let Some(mut receiver) = watched.subscribe(&id) {
                    while receiver.changed().await.is_ok() {
                        let alive = this.update(cx, |follower, cx| follower.link_changed(&id, cx));
                        if alive.is_err() {
                            return;
                        }
                    }
                }
                if this
                    .update(cx, |follower, cx| follower.link_changed(&id, cx))
                    .is_err()
                {
                    return;
                }
                cx.background_executor().timer(LINK_RESUBSCRIBE).await;
            }
        });
        vec![event_task, link_task]
    }

    fn link_event(
        &mut self,
        machine_id: &str,
        event: dbflux_app::machine_links::LinkEvent,
        cx: &mut Context<Self>,
    ) {
        let resync = self.tracker.link_event(machine_id, event);
        // A machine that pushes is reachable, and a reconnect says so before
        // the new link's state channel is found.
        if let Some(host) = self.host.clone() {
            self.tracker
                .set_reachable(machine_id, is_connected(&host, machine_id));
        }
        self.publish(machine_id, cx);
        if resync {
            self.read_lists(machine_id, cx);
        }
    }

    fn link_changed(&mut self, machine_id: &str, cx: &mut Context<Self>) {
        let Some(host) = self.host.clone() else {
            return;
        };
        self.tracker
            .set_reachable(machine_id, is_connected(&host, machine_id));
        self.publish(machine_id, cx);
    }

    /// Reads a machine's pending calls and the names of its connections.
    fn read_lists(&mut self, machine_id: &str, cx: &mut Context<Self>) {
        let Some(host) = self.host.clone() else {
            return;
        };
        let Some(read) = self.tracker.begin_read(machine_id) else {
            return;
        };
        let pending = host.request(machine_id, OperatorOp::ListPendingApprovals);
        let profiles = host.request(machine_id, OperatorOp::ListProfiles);
        let id = machine_id.to_string();
        cx.spawn(async move |this, cx| {
            let pending = cx.background_executor().spawn(pending).await;
            let profiles = cx.background_executor().spawn(profiles).await;
            this.update(cx, |follower, cx| {
                let listed = match pending {
                    Ok(Ok(OperatorReply::PendingApprovals { pending })) => Some(pending),
                    Ok(Ok(other)) => {
                        log::warn!("{id} answered a list of approvals with {other:?}");
                        None
                    }
                    Ok(Err(error)) => {
                        log::debug!("{id}'s approvals could not be read: {error}");
                        None
                    }
                    Err(error) => {
                        log::debug!("{id}'s approvals could not be read: {error}");
                        None
                    }
                };
                if !follower.tracker.finish_read(&id, read, listed) {
                    return;
                }
                if let Ok(Ok(OperatorReply::Profiles { profiles })) = profiles {
                    follower.tracker.apply_profiles(&id, profiles);
                }
                follower.publish(&id, cx);
            })
            .ok();
        })
        .detach();
    }

    fn publish(&self, machine_id: &str, cx: &mut Context<Self>) {
        let Some(snapshot) = self.tracker.snapshot(machine_id) else {
            return;
        };
        self.app_state.update(cx, |state, cx| {
            state.publish_machine_approvals(
                machine_id,
                &snapshot.name,
                snapshot.stale,
                snapshot.approvals,
                cx,
            );
        });
    }
}

#[cfg(test)]
mod tests;
