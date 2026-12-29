//! The linked machines the connections tree shows (01, 06, 08).
//!
//! The model owns each machine's record and the state of its link, and the
//! tree draws them. It asks the workspace, through [`MachinesPanelEvent`], to
//! open the dialogs; it never opens a window itself. Every link state reaches
//! it from the link's own `watch` channel, so a row reads what the link
//! reports and nothing probes the machine from here.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use dbflux_app::machine_links::{MachinesHost, RemoteProfileEntry, session_ended};
use dbflux_core::ConnectionOrigin;
use dbflux_driver_remote::sanitize_machine_text;
use dbflux_ipc::daemon_socket::OperatorEvent;
use dbflux_ipc::daemon_socket::{OperatorCapability, OperatorOp, OperatorReply, ProfileSummary};
use dbflux_machine_link::{LinkEvent, LinkState, LinksError, MachineRecord};
use dbflux_ui_base::app_state_entity::{AppStateChanged, AppStateEntity, MachineProfilesChanged};
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error_async};
use gpui::{Context, Entity, EventEmitter, Task};

use super::model::{MachineAction, MachineRow, RemoteProfileRow, RowState, StoreFacet};

/// What the machine is doing to a connection of its own on this computer's
/// behalf, until it answers (11, 12): the row stays, dimmed, with this word.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum RemoteBusy {
    Removing,
    Replacing,
}

impl RemoteBusy {
    pub(crate) fn label_key(self) -> &'static str {
        match self {
            Self::Removing => "machines.admin.row_removing",
            Self::Replacing => "machines.admin.row_replacing",
        }
    }
}

/// What the section asks the workspace to open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MachinesPanelEvent {
    /// The "Link a machine" wizard.
    LinkRequested,
    /// The host key step for a machine that has no pin.
    EnrollRequested { machine_id: String },
    /// The pin-problem dialog of a stopped link.
    DetailsRequested { machine_id: String },
    /// The unlink confirmation.
    UnlinkRequested { machine_id: String },
    /// The prompt that unlocks the machine's encrypted store.
    UnlockRequested { machine_id: String },
}

pub struct MachinesPanel {
    host: Result<Arc<MachinesHost>, String>,
    app_state: Option<Entity<AppStateEntity>>,
    records: Vec<MachineRecord>,
    /// What each machine listed when its link last connected.
    listings: HashMap<String, Vec<RemoteProfileEntry>>,
    /// Machines asked for their profiles since their link was last seen down.
    listed_for_link: HashSet<String>,
    /// What a machine answered when it could not list its profiles, until it
    /// lists them or its link leaves the connected state. Nothing asks again
    /// by itself: the machine's row offers Check again.
    listing_failures: HashMap<String, String>,
    /// Numbers the listing requests.
    listing_generation: u64,
    /// Each machine's latest listing request: only its answer is taken.
    latest_listings: HashMap<String, u64>,
    watchers: HashMap<String, Task<()>>,
    /// The connections a machine is removing or replacing a credential of.
    remote_busy: HashMap<uuid::Uuid, RemoteBusy>,
    /// Reads each machine's pushed events, across its links, to list its
    /// connections when one connects and when another desktop removes one.
    event_followers: HashMap<String, Task<()>>,
    /// Redraws a machine's row when it reports its store again.
    store_watchers: HashMap<String, Task<()>>,
    /// When each unreachable machine's next attempt starts, by the attempt
    /// it was noted for.
    retry_deadlines: HashMap<String, (u32, Instant)>,
    ticker: Option<Task<()>>,
    /// Bumped by every refresh, so a slow one cannot overwrite a newer result.
    refresh_generation: u64,
    #[cfg(test)]
    test_rows: Option<Vec<MachineRow>>,
}

impl EventEmitter<MachinesPanelEvent> for MachinesPanel {}

impl MachinesPanel {
    pub fn new(app_state: &Entity<AppStateEntity>, cx: &mut Context<Self>) -> Self {
        let host = app_state
            .read(cx)
            .machines_host()
            .map_err(|error| error.to_string());
        Self::with_host_and_state(host, Some(app_state.clone()), cx)
    }

    #[cfg(test)]
    pub(crate) fn with_host(
        host: Result<Arc<MachinesHost>, String>,
        cx: &mut Context<Self>,
    ) -> Self {
        Self::with_host_and_state(host, None, cx)
    }

    pub(crate) fn with_host_and_state(
        host: Result<Arc<MachinesHost>, String>,
        app_state: Option<Entity<AppStateEntity>>,
        cx: &mut Context<Self>,
    ) -> Self {
        let mut panel = Self {
            host,
            app_state,
            records: Vec::new(),
            listings: HashMap::new(),
            listed_for_link: HashSet::new(),
            listing_failures: HashMap::new(),
            listing_generation: 0,
            latest_listings: HashMap::new(),
            watchers: HashMap::new(),
            remote_busy: HashMap::new(),
            event_followers: HashMap::new(),
            store_watchers: HashMap::new(),
            retry_deadlines: HashMap::new(),
            ticker: None,
            refresh_generation: 0,
            #[cfg(test)]
            test_rows: None,
        };
        if let Some(app_state) = &panel.app_state {
            cx.subscribe(app_state, |this, _, event: &MachineProfilesChanged, cx| {
                this.reload_listing(&event.machine_id, cx);
            })
            .detach();
        }
        panel.refresh(cx);
        panel
    }

    pub fn host(&self) -> Option<Arc<MachinesHost>> {
        self.host.as_ref().ok().cloned()
    }

    /// The connections the machine lists whose secrets live in its encrypted
    /// store, by name: the ones that wait while the store is locked.
    pub(crate) fn profile_names_needing_secrets(&self, machine_id: &str) -> Vec<String> {
        self.listings
            .get(machine_id)
            .map(|entries| {
                entries
                    .iter()
                    .filter(|entry| entry.summary.secret_source == "store")
                    .map(|entry| entry.summary.name.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    pub(crate) fn remote_busy(&self) -> HashMap<uuid::Uuid, RemoteBusy> {
        self.remote_busy.clone()
    }

    /// Marks a connection as being changed by its machine, or clears the mark.
    pub(crate) fn set_remote_busy(
        &mut self,
        local_id: uuid::Uuid,
        busy: Option<RemoteBusy>,
        cx: &mut Context<Self>,
    ) {
        match busy {
            Some(busy) => self.remote_busy.insert(local_id, busy),
            None => self.remote_busy.remove(&local_id),
        };
        cx.notify();
    }

    /// Whether the machine's connected link advertises the profile
    /// administration operations, so its connections' menus offer them.
    pub(crate) fn supports_profile_admin(&self, machine_id: &str) -> bool {
        #[cfg(test)]
        if self.test_rows.is_some() {
            return true;
        }
        self.advertises(machine_id, OperatorCapability::ProfileAdmin)
    }

    pub(crate) fn advertises(&self, machine_id: &str, capability: OperatorCapability) -> bool {
        self.host()
            .is_some_and(|host| host.advertises(machine_id, capability))
    }

    /// Whether any machine is linked, enrolled or not.
    pub(crate) fn has_machines(&self) -> bool {
        #[cfg(test)]
        if let Some(rows) = &self.test_rows {
            return !rows.is_empty();
        }
        !self.records.is_empty()
    }

    pub fn unavailable_reason(&self) -> Option<&str> {
        self.host.as_ref().err().map(String::as_str)
    }

    pub fn record(&self, machine_id: &str) -> Option<&MachineRecord> {
        self.records.iter().find(|record| record.id() == machine_id)
    }

    /// Reads the machines again and starts the link of each enrolled one.
    pub fn refresh(&mut self, cx: &mut Context<Self>) {
        let Some(host) = self.host() else {
            return;
        };
        self.refresh_generation += 1;
        let generation = self.refresh_generation;
        cx.spawn(async move |this, cx| {
            let worker = host.clone();
            let loaded = cx
                .background_executor()
                .spawn(async move {
                    let machines = worker.machines()?;
                    let failures = worker.start_links(&machines);
                    Ok::<_, LinksError>((machines, failures))
                })
                .await;

            match loaded {
                Ok((machines, failures)) => {
                    for (_, error) in failures {
                        report_error_async(
                            UserFacingError::new(
                                ErrorKind::Network,
                                dbflux_i18n::t!("machines.section.load_failed"),
                            )
                            .with_cause(error.to_string()),
                            cx,
                        );
                    }
                    this.update(cx, |this, cx| {
                        if this.refresh_generation == generation {
                            this.apply(machines, cx);
                        }
                    })
                    .ok();
                }
                Err(error) => report_error_async(
                    UserFacingError::new(
                        ErrorKind::Storage,
                        dbflux_i18n::t!("machines.section.load_failed"),
                    )
                    .with_cause(error.to_string()),
                    cx,
                ),
            }
        })
        .detach();
    }

    fn apply(&mut self, machines: Vec<MachineRecord>, cx: &mut Context<Self>) {
        let unlinked: HashSet<String> = self
            .listings
            .keys()
            .chain(self.listing_failures.keys())
            .filter(|id| !machines.iter().any(|machine| machine.id() == id.as_str()))
            .cloned()
            .collect();
        for machine_id in unlinked {
            self.forget_listing(&machine_id, cx);
        }
        self.watchers
            .retain(|id, _| machines.iter().any(|machine| machine.id() == id));
        self.store_watchers
            .retain(|id, _| machines.iter().any(|machine| machine.id() == id));
        self.retry_deadlines
            .retain(|id, _| machines.iter().any(|machine| machine.id() == id));
        self.event_followers
            .retain(|id, _| machines.iter().any(|machine| machine.id() == id));
        self.latest_listings
            .retain(|id, _| machines.iter().any(|machine| machine.id() == id));
        let ids: Vec<String> = machines
            .iter()
            .map(|machine| machine.id().to_string())
            .collect();
        self.records = machines;
        for machine_id in ids {
            self.watch_link(&machine_id, true, cx);
        }
        cx.notify();
    }

    /// Re-renders the row on every state its link publishes. The watcher is
    /// replaced whenever the machine gets a new link, whose channel is new,
    /// and then the countdown of the old link is forgotten.
    pub(crate) fn watch(&mut self, machine_id: &str, cx: &mut Context<Self>) {
        self.watch_link(machine_id, false, cx);
    }

    /// `keep_countdown` is for watching the link the machine already had, as
    /// a refresh does: its retry moment is still the one the supervisor holds.
    fn watch_link(&mut self, machine_id: &str, keep_countdown: bool, cx: &mut Context<Self>) {
        if !keep_countdown {
            self.retry_deadlines.remove(machine_id);
        }
        self.watch_store(machine_id, cx);
        // Before the state is read, so a connect this misses is seen there.
        self.follow_events(machine_id, cx);
        let Some(mut receiver) = self.host().and_then(|host| host.subscribe(machine_id)) else {
            self.watchers.remove(machine_id);
            return;
        };
        self.note_link_state(machine_id, cx);
        // A link that connected before this panel could list it.
        if !self.listed_for_link.contains(machine_id) {
            self.link_connected(machine_id, cx);
        }
        let id = machine_id.to_string();
        let task = cx.spawn(async move |this, cx| {
            while receiver.changed().await.is_ok() {
                let updated = this.update(cx, |this, cx| {
                    this.note_link_state(&id, cx);
                    cx.notify();
                });
                if updated.is_err() {
                    return;
                }
            }
            this.update(cx, |_, cx| cx.notify()).ok();
        });
        self.watchers.insert(machine_id.to_string(), task);
    }

    /// Re-renders the row each time the machine reports its store again. The
    /// stream outlives the machine's links, so one watcher serves every
    /// reconnect.
    fn watch_store(&mut self, machine_id: &str, cx: &mut Context<Self>) {
        if self.store_watchers.contains_key(machine_id) {
            return;
        }
        let Some(mut receiver) = self.host().map(|host| host.subscribe_store(machine_id)) else {
            return;
        };
        let task = cx.spawn(async move |this, cx| {
            while receiver.changed().await.is_ok() {
                if this.update(cx, |_, cx| cx.notify()).is_err() {
                    return;
                }
            }
        });
        self.store_watchers.insert(machine_id.to_string(), task);
    }

    /// Fixes the moment an unreachable machine retries, the first time its
    /// attempt is seen, so the row can count down to it.
    fn note_link_state(&mut self, machine_id: &str, cx: &mut Context<Self>) {
        let state = self.host().and_then(|host| host.link_state(machine_id));
        self.note_listing(machine_id, state.as_ref());
        let Some(LinkState::Unreachable {
            attempt, retry_in, ..
        }) = state
        else {
            self.retry_deadlines.remove(machine_id);
            return;
        };
        if self
            .retry_deadlines
            .get(machine_id)
            .is_none_or(|(noted, _)| *noted != attempt)
        {
            self.retry_deadlines
                .insert(machine_id.to_string(), (attempt, Instant::now() + retry_in));
        }
        self.ensure_ticker(cx);
    }

    /// Forgets that a machine was asked for its profiles, and what it failed
    /// with, when its link leaves the connected state.
    fn note_listing(&mut self, machine_id: &str, state: Option<&LinkState>) {
        if !matches!(state, Some(LinkState::Connected { .. })) {
            self.listed_for_link.remove(machine_id);
            self.listing_failures.remove(machine_id);
        }
    }

    /// Checks the sessions of a connected machine's open connections and
    /// lists its profiles.
    fn link_connected(&mut self, machine_id: &str, cx: &mut Context<Self>) {
        let state = self.host().and_then(|host| host.link_state(machine_id));
        if !matches!(state, Some(LinkState::Connected { .. })) || self.record(machine_id).is_none()
        {
            return;
        }
        self.listed_for_link.insert(machine_id.to_string());
        self.drop_lost_sessions(machine_id, None, cx);
        self.load_profiles(machine_id.to_string(), cx);
    }

    /// A link that connected again, or a connection edited from another
    /// desktop, may no longer hold the sessions of the open connections: asks
    /// the machine about each, or about `only`, off the UI thread, and
    /// disconnects the ones it says are gone.
    fn drop_lost_sessions(
        &mut self,
        machine_id: &str,
        only: Option<uuid::Uuid>,
        cx: &mut Context<Self>,
    ) {
        let Some(app_state) = self.app_state.clone() else {
            return;
        };
        for (profile_id, connection) in app_state.read(cx).machine_connections(machine_id) {
            if only.is_some_and(|only| only != profile_id) {
                continue;
            }
            let app_state = app_state.clone();
            cx.spawn(async move |_, cx| {
                let asked = connection.clone();
                let ended = cx
                    .background_executor()
                    .spawn(async move { session_ended(asked.as_ref()) })
                    .await;
                if !ended {
                    return;
                }
                app_state.update(cx, |state, cx| {
                    if state.disconnect_lost_session(profile_id, &connection) {
                        cx.emit(AppStateChanged);
                        cx.notify();
                    }
                });
            })
            .detach();
        }
    }

    /// Follows what the machine pushes. The link sends a `Resync` on every
    /// connect, also one whose drop the state channel never showed.
    fn follow_events(&mut self, machine_id: &str, cx: &mut Context<Self>) {
        if self.event_followers.contains_key(machine_id) {
            return;
        }
        let Some(host) = self.host() else {
            return;
        };
        let mut events = host.subscribe_events(machine_id);
        let id = machine_id.to_string();
        let follower = cx.spawn(async move |this, cx| {
            while let Some(event) = events.next().await {
                let updated = match event {
                    LinkEvent::Resync => this.update(cx, |this, cx| this.link_connected(&id, cx)),
                    LinkEvent::Frame(frame) => match frame.event {
                        OperatorEvent::ProfileRemoved { .. } => {
                            this.update(cx, |this, cx| this.reload_listing(&id, cx))
                        }
                        OperatorEvent::ProfileUpdated { profile_id } => {
                            this.update(cx, |this, cx| this.profile_updated(&id, profile_id, cx))
                        }
                        _ => continue,
                    },
                };
                if updated.is_err() {
                    return;
                }
            }
        });
        self.event_followers
            .insert(machine_id.to_string(), follower);
    }

    /// The machine closed the sessions of a connection whose settings changed.
    fn profile_updated(&mut self, machine_id: &str, profile_id: String, cx: &mut Context<Self>) {
        let edited = ConnectionOrigin {
            machine_id: machine_id.to_string(),
            machine_name: String::new(),
            profile_id,
        };
        self.drop_lost_sessions(machine_id, Some(edited.local_profile_id()), cx);
        self.reload_listing(machine_id, cx);
    }

    fn load_profiles(&mut self, machine_id: String, cx: &mut Context<Self>) {
        let (Some(host), Some(name)) = (
            self.host(),
            self.record(&machine_id)
                .map(|record| record.display_name().to_string()),
        ) else {
            return;
        };
        self.listing_generation += 1;
        let generation = self.listing_generation;
        self.latest_listings.insert(machine_id.clone(), generation);
        let request = host.request(&machine_id, OperatorOp::ListProfiles);

        cx.spawn(async move |this, cx| {
            let answer = cx.background_executor().spawn(request).await;
            let summaries = match answer {
                Ok(Ok(OperatorReply::Profiles { profiles })) => Ok(profiles),
                Ok(Ok(OperatorReply::Error { code, message, .. })) => {
                    Err(format!("{code}: {message}"))
                }
                Ok(Ok(_)) => Err(dbflux_i18n::t!("machines.profiles.unexpected_reply")),
                Ok(Err(error)) => Err(error.to_string()),
                Err(error) => Err(error.to_string()),
            };
            this.update(cx, |this, cx| {
                if this.latest_listings.get(&machine_id) != Some(&generation) {
                    return;
                }
                match summaries {
                    Ok(summaries) => {
                        this.listing_failures.remove(&machine_id);
                        this.apply_listing(&machine_id, &name, summaries, cx);
                    }
                    Err(cause) => {
                        this.fail_listing(&machine_id, sanitize_machine_text(&cause), cx);
                    }
                }
            })
            .ok();
        })
        .detach();
    }

    /// The machine could not list its profiles: the row says so, with what
    /// the machine answered. What it listed before stays, and with it the open
    /// connections, which a failed request says nothing about.
    fn fail_listing(&mut self, machine_id: &str, cause: String, cx: &mut Context<Self>) {
        self.listing_failures.insert(machine_id.to_string(), cause);
        cx.notify();
    }

    /// Asks a machine for its profiles again, after something changed them
    /// from here: a connection copied to it.
    pub(crate) fn reload_listing(&mut self, machine_id: &str, cx: &mut Context<Self>) {
        self.load_profiles(machine_id.to_string(), cx);
    }

    /// Asks the machine for its profiles once more, from its row's Check again.
    fn list_again(&mut self, machine_id: String, cx: &mut Context<Self>) {
        self.listing_failures.remove(&machine_id);
        self.load_profiles(machine_id, cx);
        cx.notify();
    }

    fn apply_listing(
        &mut self,
        machine_id: &str,
        machine_name: &str,
        summaries: Vec<ProfileSummary>,
        cx: &mut Context<Self>,
    ) {
        let entries: Vec<_> = summaries
            .iter()
            .cloned()
            .map(|summary| RemoteProfileEntry::new(machine_id, machine_name, summary))
            .collect();
        self.listings.insert(machine_id.to_string(), entries);
        if let Some(app_state) = &self.app_state {
            let (id, name) = (machine_id.to_string(), machine_name.to_string());
            app_state.update(cx, |state, cx| {
                state.replace_remote_profiles(&id, &name, summaries);
                cx.notify();
            });
        }
        cx.notify();
    }

    fn forget_listing(&mut self, machine_id: &str, cx: &mut Context<Self>) {
        self.listed_for_link.remove(machine_id);
        self.listing_failures.remove(machine_id);
        self.listings.remove(machine_id);
        if let Some(app_state) = &self.app_state {
            let id = machine_id.to_string();
            app_state.update(cx, |state, cx| {
                state.clear_remote_profiles(&id);
                cx.notify();
            });
        }
    }

    /// Re-renders once a second while a machine counts down to a retry.
    fn ensure_ticker(&mut self, cx: &mut Context<Self>) {
        if self.ticker.is_some() {
            return;
        }
        self.ticker = Some(cx.spawn(async move |this, cx| {
            loop {
                cx.background_executor().timer(Duration::from_secs(1)).await;
                let keep_going = this.update(cx, |this, cx| {
                    if this.retry_deadlines.is_empty() {
                        this.ticker = None;
                        return false;
                    }
                    cx.notify();
                    true
                });
                if !matches!(keep_going, Ok(true)) {
                    return;
                }
            }
        }));
    }

    pub(crate) fn rows(&self) -> Vec<MachineRow> {
        #[cfg(test)]
        if let Some(rows) = &self.test_rows {
            return rows.clone();
        }

        let host = self.host();
        self.records
            .iter()
            .map(|record| {
                let link = host.as_ref().and_then(|host| host.link_state(record.id()));
                let profiles = self
                    .listings
                    .get(record.id())
                    .map(|entries| {
                        entries
                            .iter()
                            .map(|entry| RemoteProfileRow {
                                local_id: entry.local_id,
                                name: entry.summary.name.clone(),
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let advertises = |capability| {
                    !matches!(
                        &link,
                        Some(LinkState::Connected { capabilities, .. })
                            if !capabilities.contains(&capability)
                    )
                };
                let receives_copies = advertises(OperatorCapability::CopyProfile);
                let takes_auth_profile = advertises(OperatorCapability::CopyAuthProfile);
                let takes_managed_access = advertises(OperatorCapability::CopyManagedAccess);
                let store = host
                    .as_ref()
                    .and_then(|host| host.store_view(record.id()))
                    .map(|view| StoreFacet::from_view(&view, now_epoch_ms()));
                let row = MachineRow::new(record, link)
                    .with_copy_support(receives_copies)
                    .with_auth_profile_support(takes_auth_profile)
                    .with_managed_access_support(takes_managed_access)
                    .with_store(store)
                    .with_profiles(profiles)
                    .with_listing_failure(self.listing_failures.get(record.id()).cloned());
                match (&row.state, self.retry_deadlines.get(record.id())) {
                    (RowState::Unreachable { attempt, .. }, Some((noted, deadline)))
                        if attempt == noted =>
                    {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        row.with_retry_remaining(remaining)
                    }
                    _ => row,
                }
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn set_rows_for_test(&mut self, rows: Vec<MachineRow>, cx: &mut Context<Self>) {
        self.test_rows = Some(rows);
        cx.notify();
    }

    pub(crate) fn run_action(
        &mut self,
        machine_id: &str,
        action: MachineAction,
        cx: &mut Context<Self>,
    ) {
        let machine_id = machine_id.to_string();
        match action {
            MachineAction::Enroll => cx.emit(MachinesPanelEvent::EnrollRequested { machine_id }),
            MachineAction::Details => cx.emit(MachinesPanelEvent::DetailsRequested { machine_id }),
            MachineAction::Unlink => cx.emit(MachinesPanelEvent::UnlinkRequested { machine_id }),
            MachineAction::Unlock => cx.emit(MachinesPanelEvent::UnlockRequested { machine_id }),
            MachineAction::CheckAgain if self.listing_failures.contains_key(&machine_id) => {
                self.list_again(machine_id, cx);
            }
            MachineAction::Connect | MachineAction::CheckAgain => self.reconnect(machine_id, cx),
            MachineAction::Disconnect => self.disconnect(machine_id, cx),
        }
        cx.notify();
    }

    /// Closing a link waits on the host's lifecycle lock, which a reconnect
    /// in flight may hold while its old link ends, so it runs off the UI
    /// thread.
    fn disconnect(&mut self, machine_id: String, cx: &mut Context<Self>) {
        let Some(host) = self.host() else {
            return;
        };
        cx.spawn(async move |this, cx| {
            cx.background_executor()
                .spawn(async move { host.disconnect(&machine_id) })
                .await;
            this.update(cx, |_, cx| cx.notify()).ok();
        })
        .detach();
    }

    fn reconnect(&mut self, machine_id: String, cx: &mut Context<Self>) {
        let Some(host) = self.host() else {
            return;
        };
        cx.spawn(async move |this, cx| {
            let id = machine_id.clone();
            let result = cx
                .background_executor()
                .spawn(async move { host.reconnect(&id) })
                .await;
            if let Err(error) = result {
                report_error_async(
                    UserFacingError::new(ErrorKind::Network, error.to_string()),
                    cx,
                );
            }
            this.update(cx, |this, cx| this.watch(&machine_id, cx)).ok();
        })
        .detach();
    }
}

fn now_epoch_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests;
