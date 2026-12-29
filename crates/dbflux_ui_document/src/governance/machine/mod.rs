//! Approvals from linked machines in the approvals view (05).
//!
//! A machine reports its pending calls when its link connects and pushes
//! each new one and each decision as it happens, so nothing here polls: a
//! follower per machine turns the pushed events into changes of the
//! machine's [`ApprovalBook`], and the view merges every book with this
//! computer's own list. A decision goes to the machine that holds the call,
//! and what the machine answers decides what the detail says.

mod detail;
mod follower;
mod plan_layout;
mod render;
mod rows;
mod tracker;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use dbflux_app::machine_links::{LinkEvent, LinkState, MachinesHost};
use dbflux_ipc::daemon_socket::{
    ApprovalDetail, OperatorEvent, OperatorOp, OperatorReply, ProfileSummary, error_code,
};
use dbflux_machine_link::{
    ApprovalBook, BookChange, Decision, DecisionOutcome, EventIntake, interpret_decision,
};
use dbflux_ui_base::toast::Toast;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::{Context, Task, Window};

pub(super) use self::rows::{
    MachineRows, MergedRow, Origin, RowKey, SourceFilter, classification_of, local_row, merge,
    step_key,
};
use super::McpApprovalsView;

#[cfg(test)]
mod tests;

/// A request, from outside the view, to show the calls of one machine: the
/// machine whose source chip should be selected. The view takes it when it
/// opens and whenever one is made while it is open.
#[derive(Default)]
pub(super) struct MachineSourceRequest(Option<String>);

impl gpui::Global for MachineSourceRequest {}

/// Whether a machine can be asked, and what its link says when it cannot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Reach {
    Connected,
    Down { detail: String, since: Instant },
}

/// What the view knows of one call's detail.
pub(super) enum DetailState {
    Loading,
    Loaded(Box<ApprovalDetail>),
    Failed(String),
}

/// What happened to a call the user decided, which the detail keeps saying.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Note {
    /// The decision stands and the machine could not audit it.
    NotAudited { decision: Decision, message: String },
    /// Someone else decided it, or it expired, first.
    Gone,
}

pub(super) struct MachineSource {
    pub(super) id: String,
    pub(super) name: String,
    pub(super) book: ApprovalBook,
    pub(super) reach: Reach,
    pub(super) details: HashMap<String, DetailState>,
    pub(super) notes: HashMap<String, Note>,
    /// The machine's connections by id, for naming what a call targets.
    pub(super) profiles: HashMap<String, ProfileSummary>,
    /// A call a decision removed from the list while its detail stays up.
    pub(super) departed: Option<String>,
    tasks: Vec<Task<()>>,
}

impl MachineSource {
    fn new(id: String, name: String, reach: Reach) -> Self {
        Self {
            id,
            name,
            book: ApprovalBook::new(),
            reach,
            details: HashMap::new(),
            notes: HashMap::new(),
            profiles: HashMap::new(),
            departed: None,
            tasks: Vec::new(),
        }
    }

    pub(super) fn reachable(&self) -> bool {
        matches!(self.reach, Reach::Connected)
    }
}

/// Every machine the view follows, and the selection among their calls.
pub(super) struct MachineApprovals {
    pub(super) host: Option<Arc<MachinesHost>>,
    pub(super) sources: Vec<MachineSource>,
    pub(super) filter: SourceFilter,
    /// `(machine id, pending id)` of the selected machine call.
    pub(super) selected: Option<(String, String)>,
    detail_task: Option<Task<()>>,
    decision_task: Option<Task<()>>,
    /// Captured when a decision is sent; credited only if the machine applies it.
    decision_usage: dbflux_app::machine_links::MachineUsage,
    scanning: bool,
}

impl MachineApprovals {
    pub(super) fn new(host: Option<Arc<MachinesHost>>) -> Self {
        Self {
            host,
            sources: Vec::new(),
            filter: SourceFilter::All,
            selected: None,
            detail_task: None,
            decision_task: None,
            decision_usage: dbflux_app::machine_links::MachineUsage::none(),
            scanning: false,
        }
    }

    pub(super) fn source(&self, machine_id: &str) -> Option<&MachineSource> {
        self.sources.iter().find(|source| source.id == machine_id)
    }

    fn source_mut(&mut self, machine_id: &str) -> Option<&mut MachineSource> {
        self.sources
            .iter_mut()
            .find(|source| source.id == machine_id)
    }

    /// How many machines are followed: the list says it is live for them.
    pub(super) fn linked(&self) -> usize {
        self.sources.len()
    }

    pub(super) fn selected_source(&self) -> Option<&MachineSource> {
        let (machine_id, _) = self.selected.as_ref()?;
        self.source(machine_id)
    }

    pub(super) fn selected_pending_id(&self) -> Option<&str> {
        self.selected.as_ref().map(|(_, pending)| pending.as_str())
    }
}

/// What a link says when it is not connected.
fn describe_link(state: &LinkState) -> String {
    match state {
        LinkState::Connecting { attempt } => {
            dbflux_i18n::t!("machines.row.attempt", attempt = attempt)
        }
        LinkState::Unreachable {
            reason,
            attempt,
            retry_in,
        } => format!(
            "{reason} · {}",
            dbflux_i18n::t!(
                "machines.row.attempt_retry",
                attempt = attempt,
                seconds = retry_in.as_secs()
            )
        ),
        LinkState::PinMismatch(problem) => problem.to_string(),
        LinkState::Stopped => dbflux_i18n::t!("machines.hint.disconnected"),
        LinkState::Connected { .. } => String::new(),
    }
}

fn reach_of(state: Option<&LinkState>, previous: Option<&Reach>) -> Reach {
    match state {
        Some(LinkState::Connected { .. }) => Reach::Connected,
        Some(other) => Reach::Down {
            detail: describe_link(other),
            since: match previous {
                Some(Reach::Down { since, .. }) => *since,
                _ => Instant::now(),
            },
        },
        None => Reach::Down {
            detail: dbflux_i18n::t!("machines.hint.disconnected"),
            since: match previous {
                Some(Reach::Down { since, .. }) => *since,
                _ => Instant::now(),
            },
        },
    }
}

impl McpApprovalsView {
    /// Starts counting every linked machine's pending calls for the bell and
    /// the status bar, independent of any approvals tab. The caller keeps
    /// the returned entity for as long as the counts should follow.
    pub fn follow_machine_approvals(
        app_state: gpui::Entity<dbflux_ui_base::AppStateEntity>,
        cx: &mut gpui::App,
    ) -> gpui::AnyEntity {
        let host = app_state.read(cx).machines_host().ok();
        Self::follow_machine_approvals_on(app_state, host, cx)
    }

    pub(crate) fn follow_machine_approvals_on(
        app_state: gpui::Entity<dbflux_ui_base::AppStateEntity>,
        host: Option<Arc<MachinesHost>>,
        cx: &mut gpui::App,
    ) -> gpui::AnyEntity {
        gpui::AppContext::new(cx, |cx| {
            follower::MachineApprovalFollower::new(app_state, host, cx)
        })
        .into_any()
    }

    /// Asks the approvals view, open or about to open, to show only the calls
    /// of `machine_id`, as its source chip does.
    pub fn request_machine_source(machine_id: String, cx: &mut gpui::App) {
        cx.set_global(MachineSourceRequest(Some(machine_id)));
    }

    /// Selects the source of the machine a request named, once.
    pub(super) fn take_machine_source_request(&mut self, cx: &mut Context<Self>) {
        let Some(machine_id) = cx
            .try_global::<MachineSourceRequest>()
            .and_then(|request| request.0.clone())
        else {
            return;
        };
        cx.set_global(MachineSourceRequest(None));
        self.machines.filter = SourceFilter::Only(Origin::Machine { id: machine_id });
        cx.notify();
    }

    /// The label and tone of a classification a machine named. A name this
    /// build does not know is shown as the machine wrote it.
    pub fn machine_classification_badge(
        name: &str,
    ) -> (String, dbflux_components::primitives::BadgeTone) {
        match classification_of(name) {
            Some(classification) => (
                Self::classification_display(classification),
                Self::classification_tone(classification),
            ),
            None => (
                name.to_string(),
                dbflux_components::primitives::BadgeTone::Neutral,
            ),
        }
    }

    /// Takes the call a machine notification asked to show, and selects it
    /// once the machine's list has it. A request for a call that is no
    /// longer pending is dropped when its machine's list arrives.
    pub(super) fn take_machine_focus_request(&mut self, cx: &mut Context<Self>) {
        let requested = self
            .app_state
            .update(cx, |state, _| state.pending_machine_approval_focus.take());
        if requested.is_some() {
            self.requested_machine_selection = requested;
        }
        self.apply_requested_machine_selection(false, cx);
    }

    /// Selects the requested machine call when its machine lists it. With
    /// `listed`, the machine's list is current, so a call missing from it is
    /// gone and the request is dropped.
    fn apply_requested_machine_selection(&mut self, listed: bool, cx: &mut Context<Self>) {
        let Some((machine_id, pending_id)) = self.requested_machine_selection.clone() else {
            return;
        };
        let present = self.machines.source(&machine_id).is_some_and(|source| {
            source
                .book
                .items()
                .iter()
                .any(|item| item.pending_id == pending_id)
        });
        if present {
            self.requested_machine_selection = None;
            self.select_machine_call(&machine_id, &pending_id, cx);
        } else if listed {
            self.requested_machine_selection = None;
        }
    }

    /// Every call waiting for a person: this computer's and each linked
    /// machine's, whatever the list is filtered to.
    pub(super) fn pending_total(&self) -> usize {
        self.pending.len()
            + self
                .machines
                .sources
                .iter()
                .map(|source| source.book.items().len())
                .sum::<usize>()
    }

    /// The status bar's readout while this tab is active: how many calls wait.
    pub(super) fn status_segments(&self) -> Vec<crate::pane::StatusSegment> {
        match self.pending_total() {
            0 => Vec::new(),
            count => vec![crate::pane::StatusSegment {
                text: dbflux_i18n::t!("document.governance.machine.status_pending", count = count)
                    .into(),
                tooltip: None,
            }],
        }
    }

    /// Follows every machine that has a link. Called when the view opens and
    /// whenever the set of linked machines may have changed.
    pub(super) fn sync_machines(&mut self, cx: &mut Context<Self>) {
        let Some(host) = self.machines.host.clone() else {
            return;
        };
        let linked = host.linked_machine_ids();
        let known: Vec<&str> = self
            .machines
            .sources
            .iter()
            .map(|source| source.id.as_str())
            .collect();
        if self.machines.scanning || (linked.iter().map(String::as_str).eq(known.iter().copied())) {
            return;
        }
        self.machines.scanning = true;

        cx.spawn(async move |this, cx| {
            let worker = host.clone();
            let records = cx
                .background_executor()
                .spawn(async move { worker.machines() })
                .await;
            this.update(cx, |view, cx| {
                view.machines.scanning = false;
                match records {
                    Ok(records) => view.follow(&records, cx),
                    Err(error) => log::warn!("the linked machines could not be read: {error}"),
                }
            })
            .ok();
        })
        .detach();
    }

    fn follow(&mut self, records: &[dbflux_machine_link::MachineRecord], cx: &mut Context<Self>) {
        let Some(host) = self.machines.host.clone() else {
            return;
        };
        let linked = host.linked_machine_ids();
        self.machines
            .sources
            .retain(|source| linked.contains(&source.id));
        for record in records {
            if !linked.iter().any(|id| id == record.id())
                || self.machines.source(record.id()).is_some()
            {
                continue;
            }
            let reach = reach_of(host.link_state(record.id()).as_ref(), None);
            let mut source = MachineSource::new(
                record.id().to_string(),
                record.display_name().to_string(),
                reach,
            );
            source.tasks = self.spawn_followers(record.id(), &host, cx);
            self.machines.sources.push(source);
        }
        self.machines
            .sources
            .sort_by(|left, right| left.name.cmp(&right.name));
        cx.notify();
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
            let mut intake = EventIntake::new();
            // The machine's list is read once to start with; the events after
            // it keep the list current, and a `Resync` reads it again.
            if this
                .update(cx, |view, cx| view.read_machine_list(&id, cx))
                .is_err()
            {
                return;
            }
            while let Some(event) = events.next().await {
                let outcome = intake.take_link_event(event);
                let alive = this.update(cx, |view, cx| {
                    view.machine_event(&id, outcome.event, outcome.resync, cx)
                });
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
                        let alive = this.update(cx, |view, cx| view.machine_link_changed(&id, cx));
                        if alive.is_err() {
                            return;
                        }
                    }
                }
                if this
                    .update(cx, |view, cx| view.machine_link_changed(&id, cx))
                    .is_err()
                {
                    return;
                }
                cx.background_executor()
                    .timer(follower::LINK_RESUBSCRIBE)
                    .await;
            }
        });
        vec![event_task, link_task]
    }

    fn machine_link_changed(&mut self, machine_id: &str, cx: &mut Context<Self>) {
        let Some(host) = self.machines.host.clone() else {
            return;
        };
        let state = host.link_state(machine_id);
        if let Some(source) = self.machines.source_mut(machine_id) {
            source.reach = reach_of(state.as_ref(), Some(&source.reach));
        }
        cx.notify();
    }

    /// Reads a machine's pending calls and the names of its connections.
    pub(super) fn read_machine_list(&mut self, machine_id: &str, cx: &mut Context<Self>) {
        let Some(host) = self.machines.host.clone() else {
            return;
        };
        let Some(source) = self.machines.source_mut(machine_id) else {
            return;
        };
        let read = source.book.begin_read();
        let pending = host.request(machine_id, OperatorOp::ListPendingApprovals);
        let profiles = host.request(machine_id, OperatorOp::ListProfiles);
        let id = machine_id.to_string();
        cx.spawn(async move |this, cx| {
            let pending = cx.background_executor().spawn(pending).await;
            let profiles = cx.background_executor().spawn(profiles).await;
            this.update(cx, |view, cx| {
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
                let Some(source) = view.machines.source_mut(&id) else {
                    return;
                };
                let arrived = listed.is_some();
                if !source.book.finish_read(read, listed) {
                    return;
                }
                if let Ok(Ok(OperatorReply::Profiles { profiles })) = profiles {
                    source.profiles = profiles
                        .into_iter()
                        .map(|summary| (summary.id.clone(), summary))
                        .collect();
                }
                if arrived {
                    view.machine_list_applied(&id, cx);
                }
            })
            .ok();
        })
        .detach();
    }

    /// Drops what the view holds about calls the new list no longer has.
    fn machine_list_applied(&mut self, machine_id: &str, cx: &mut Context<Self>) {
        let Some(source) = self.machines.source_mut(machine_id) else {
            return;
        };
        let still_there: Vec<String> = source
            .book
            .items()
            .iter()
            .map(|item| item.pending_id.clone())
            .collect();
        source.details.retain(|id, _| still_there.contains(id));
        self.reselect_if_gone(cx);
        if self
            .requested_machine_selection
            .as_ref()
            .is_some_and(|(requested_machine, _)| requested_machine == machine_id)
        {
            self.apply_requested_machine_selection(true, cx);
        }
        cx.notify();
    }

    /// What a pushed event did. A call that arrived is announced and marked
    /// new without moving the selection; a call that left is gone from the
    /// list, and the selection moves only when it was the selected one.
    pub(super) fn machine_event(
        &mut self,
        machine_id: &str,
        event: Option<OperatorEvent>,
        resync: bool,
        cx: &mut Context<Self>,
    ) {
        if let Some(event) = event {
            let change = match self.machines.source_mut(machine_id) {
                Some(source) => source.book.apply(&event),
                None => return,
            };
            match change {
                BookChange::Added(pending_id) => {
                    self.announce_arrival(machine_id, &pending_id, cx);
                    self.apply_requested_machine_selection(false, cx);
                }
                BookChange::Removed(pending_id) => {
                    if let Some(source) = self.machines.source_mut(machine_id) {
                        source.details.remove(&pending_id);
                    }
                    self.reselect_if_gone(cx);
                }
                BookChange::None => {}
            }
        }
        if resync {
            self.read_machine_list(machine_id, cx);
            if let Some((selected_machine, pending_id)) = self.machines.selected.clone()
                && selected_machine == machine_id
            {
                self.load_machine_detail(machine_id, &pending_id, cx);
            }
        }
        cx.notify();
    }

    fn announce_arrival(&mut self, machine_id: &str, pending_id: &str, cx: &mut Context<Self>) {
        let Some(source) = self.machines.source(machine_id) else {
            return;
        };
        let Some(item) = source
            .book
            .items()
            .iter()
            .find(|item| item.pending_id == pending_id)
        else {
            return;
        };
        let connection = source
            .profiles
            .get(&item.connection_id)
            .map_or(item.connection_id.clone(), |summary| summary.name.clone());
        Toast::info(dbflux_i18n::t!(
            "document.governance.machine.arrival_title",
            machine = source.name.clone()
        ))
        .body(dbflux_i18n::t!(
            "document.governance.machine.arrival_body",
            tool = item.tool_id.clone(),
            connection = connection,
            actor = item.actor_id.clone()
        ))
        .push(cx);
    }

    /// Keeps the selection on a call that is still listed.
    fn reselect_if_gone(&mut self, cx: &mut Context<Self>) {
        let Some((machine_id, pending_id)) = self.machines.selected.clone() else {
            return;
        };
        let listed = self.machines.source(&machine_id).is_some_and(|source| {
            source
                .book
                .items()
                .iter()
                .any(|item| item.pending_id == pending_id)
        });
        let kept_on_screen = self
            .machines
            .source(&machine_id)
            .is_some_and(|source| source.departed.as_deref() == Some(pending_id.as_str()));
        if listed || kept_on_screen {
            return;
        }
        self.machines.selected = None;
        self.selected_detail = None;
        let rows = self.merged_rows(cx);
        match step_key(&rows, None, 0) {
            Some(key) => self.select_key(&key, cx),
            None => self.selected_id = None,
        }
    }

    /// Selects a call of a machine and reads its detail.
    pub(super) fn select_machine_call(
        &mut self,
        machine_id: &str,
        pending_id: &str,
        cx: &mut Context<Self>,
    ) {
        self.selected_id = None;
        self.selected_detail = None;
        self.detail_task = None;
        for source in &mut self.machines.sources {
            source.departed = None;
        }
        self.machines.selected = Some((machine_id.to_string(), pending_id.to_string()));
        if let Some(source) = self.machines.source_mut(machine_id) {
            source.book.seen(pending_id);
        }
        self.load_machine_detail(machine_id, pending_id, cx);
        cx.notify();
    }

    pub(super) fn load_machine_detail(
        &mut self,
        machine_id: &str,
        pending_id: &str,
        cx: &mut Context<Self>,
    ) {
        let Some(host) = self.machines.host.clone() else {
            return;
        };
        let Some(source) = self.machines.source_mut(machine_id) else {
            return;
        };
        if !matches!(source.details.get(pending_id), Some(DetailState::Loaded(_))) {
            source
                .details
                .insert(pending_id.to_string(), DetailState::Loading);
        }
        let request = host.request(
            machine_id,
            OperatorOp::GetPendingApproval {
                pending_id: pending_id.to_string(),
            },
        );
        let (machine_id, pending_id) = (machine_id.to_string(), pending_id.to_string());
        self.machines.detail_task = Some(cx.spawn(async move |this, cx| {
            let answer = cx.background_executor().spawn(request).await;
            let answer = match answer {
                Ok(Ok(reply)) => Ok(reply),
                Ok(Err(error)) => Err(error.to_string()),
                Err(error) => Err(error.to_string()),
            };
            this.update(cx, |view, cx| {
                view.apply_machine_detail(&machine_id, &pending_id, answer, cx)
            })
            .ok();
        }));
    }

    fn apply_machine_detail(
        &mut self,
        machine_id: &str,
        pending_id: &str,
        answer: Result<OperatorReply, String>,
        cx: &mut Context<Self>,
    ) {
        let Some(source) = self.machines.source_mut(machine_id) else {
            return;
        };
        let state = match answer {
            Ok(OperatorReply::PendingApprovalDetail { detail }) => DetailState::Loaded(detail),
            Ok(OperatorReply::Error { code, .. }) if code == error_code::PENDING_NOT_FOUND => {
                source.book.apply(&OperatorEvent::ApprovalExpired {
                    approval: dbflux_ipc::daemon_socket::PendingApprovalSummary {
                        pending_id: pending_id.to_string(),
                        actor_id: String::new(),
                        connection_id: String::new(),
                        tool_id: String::new(),
                        classification: String::new(),
                        status: String::new(),
                        created_at_epoch_ms: 0,
                    },
                });
                source.details.remove(pending_id);
                self.reselect_if_gone(cx);
                cx.notify();
                return;
            }
            Ok(OperatorReply::Error { code, message, .. }) => {
                DetailState::Failed(format!("{code}: {message}"))
            }
            Ok(_) => DetailState::Failed(dbflux_i18n::t!("machines.profiles.unexpected_reply")),
            Err(error) => DetailState::Failed(error),
        };
        source.details.insert(pending_id.to_string(), state);
        cx.notify();
    }

    /// Sends a decision to the machine that holds the selected call.
    pub(super) fn decide_machine(
        &mut self,
        decision: Decision,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some((machine_id, pending_id)) = self.machines.selected.clone() else {
            return;
        };
        let Some(host) = self.machines.host.clone() else {
            return;
        };
        let decidable = self
            .machines
            .source(&machine_id)
            .is_some_and(|source| source.reachable() && !source.notes.contains_key(&pending_id));
        if !decidable || self.machines.decision_task.is_some() {
            return;
        }

        let reason = self.reject_reason.read(cx).value().trim().to_string();
        let operation = match decision {
            Decision::Approve => OperatorOp::ApproveExecution {
                pending_id: pending_id.clone(),
            },
            Decision::Reject => OperatorOp::RejectExecution {
                pending_id: pending_id.clone(),
                reason: (!reason.is_empty()).then_some(reason),
            },
        };
        self.machines.decision_usage = self
            .app_state
            .update(cx, |state, _| state.machine_usage(chrono::Utc::now()));
        let request = host.request(&machine_id, operation);
        let window_handle = window.window_handle();
        self.machines.decision_task = Some(cx.spawn(async move |this, cx| {
            let answer = match cx.background_executor().spawn(request).await {
                Ok(Ok(reply)) => Ok(reply),
                Ok(Err(error)) => Err(error.to_string()),
                Err(error) => Err(error.to_string()),
            };
            window_handle
                .update(cx, |_, window, cx| {
                    this.update(cx, |view, cx| {
                        view.machine_decided(&machine_id, &pending_id, decision, answer, window, cx)
                    })
                    .ok();
                })
                .ok();
        }));
    }

    fn machine_decided(
        &mut self,
        machine_id: &str,
        pending_id: &str,
        decision: Decision,
        answer: Result<OperatorReply, String>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.machines.decision_task = None;
        let usage = std::mem::replace(
            &mut self.machines.decision_usage,
            dbflux_app::machine_links::MachineUsage::none(),
        );
        let machine = self
            .machines
            .source(machine_id)
            .map_or_else(String::new, |source| source.name.clone());
        let tool = self
            .machines
            .source(machine_id)
            .and_then(|source| {
                source
                    .book
                    .items()
                    .iter()
                    .find(|item| item.pending_id == pending_id)
                    .map(|item| (item.tool_id.clone(), item.actor_id.clone()))
            })
            .unwrap_or_default();

        let outcome = match answer {
            Ok(reply) => interpret_decision(&reply, decision),
            Err(error) => DecisionOutcome::Failed {
                code: "link".to_string(),
                message: error,
            },
        };

        match outcome {
            DecisionOutcome::Applied(applied) => {
                usage.record(dbflux_app::machine_links::MachineFeature::MachineApproval);
                self.depart(machine_id, pending_id);
                self.announce_decision(applied, &machine, &tool, cx);
                self.clear_reject_reason(window, cx);
                self.reselect_after_decision(cx);
            }
            DecisionOutcome::NotAudited { decision, message } => {
                if let Some(source) = self.machines.source_mut(machine_id) {
                    source.notes.insert(
                        pending_id.to_string(),
                        Note::NotAudited { decision, message },
                    );
                }
            }
            DecisionOutcome::AlreadyDecided => {
                self.depart(machine_id, pending_id);
                if let Some(source) = self.machines.source_mut(machine_id) {
                    source.notes.insert(pending_id.to_string(), Note::Gone);
                }
            }
            DecisionOutcome::Failed { code, message } => {
                report_error(
                    UserFacingError::new(
                        ErrorKind::Network,
                        dbflux_i18n::t!(
                            "document.governance.machine.decision_failed",
                            machine = machine
                        ),
                    )
                    .with_cause(format!("{code}: {message}")),
                    cx,
                );
            }
        }
        cx.notify();
    }

    /// Takes a decided call off the list while its detail stays on screen.
    fn depart(&mut self, machine_id: &str, pending_id: &str) {
        if let Some(source) = self.machines.source_mut(machine_id) {
            source.book.apply(&OperatorEvent::ApprovalDecided {
                approval: dbflux_ipc::daemon_socket::PendingApprovalSummary {
                    pending_id: pending_id.to_string(),
                    actor_id: String::new(),
                    connection_id: String::new(),
                    tool_id: String::new(),
                    classification: String::new(),
                    status: String::new(),
                    created_at_epoch_ms: 0,
                },
            });
            source.departed = Some(pending_id.to_string());
        }
    }

    /// After an applied decision the selection moves to the next call.
    fn reselect_after_decision(&mut self, cx: &mut Context<Self>) {
        let rows = self.merged_rows(cx);
        if let Some(key) = step_key(&rows, None, 0) {
            self.select_key(&key, cx);
        } else {
            self.machines.selected = None;
        }
    }

    fn announce_decision(
        &self,
        decision: Decision,
        machine: &str,
        tool: &(String, String),
        cx: &mut Context<Self>,
    ) {
        let (tool_id, actor) = tool;
        match decision {
            Decision::Reject => Toast::success(dbflux_i18n::t!(
                "document.governance.machine.rejected_title",
                tool = tool_id.clone()
            ))
            .body(dbflux_i18n::t!(
                "document.governance.machine.rejected_body",
                machine = machine,
                actor = actor.clone()
            ))
            .push(cx),
            Decision::Approve => Toast::success(dbflux_i18n::t!(
                "document.governance.machine.approved_title",
                tool = tool_id.clone()
            ))
            .body(dbflux_i18n::t!(
                "document.governance.machine.approved_body",
                machine = machine,
                actor = actor.clone()
            ))
            .push(cx),
        }
    }

    /// The merged list, oldest first.
    pub(super) fn merged_rows(&self, cx: &gpui::App) -> Vec<MergedRow> {
        let local: Vec<MergedRow> = self
            .pending
            .iter()
            .map(|summary| local_row(summary, self.connection_name(&summary.connection_id, cx)))
            .collect();
        let machines = self
            .machines
            .sources
            .iter()
            .map(|source| MachineRows {
                id: &source.id,
                name: &source.name,
                reachable: source.reachable(),
                rows: source
                    .book
                    .items()
                    .iter()
                    .map(|item| {
                        let profile = source.profiles.get(&item.connection_id);
                        MergedRow {
                            key: RowKey::Machine {
                                machine_id: source.id.clone(),
                                pending_id: item.pending_id.clone(),
                            },
                            tool_id: item.tool_id.clone(),
                            classification: item.classification.clone(),
                            machine_name: None,
                            connection: profile
                                .map_or_else(|| item.connection_id.clone(), |p| p.name.clone()),
                            environment: profile.and_then(|p| p.environment.clone()),
                            actor: item.actor_id.clone(),
                            created_at_epoch_ms: item.created_at_epoch_ms,
                            fresh: source.book.is_fresh(&item.pending_id),
                            stale: false,
                        }
                    })
                    .collect(),
            })
            .collect();
        merge(local, machines, &self.machines.filter)
    }

    /// Selects the call a row stands for, whichever source holds it.
    pub(super) fn select_key(&mut self, key: &RowKey, cx: &mut Context<Self>) {
        match key {
            RowKey::Local(id) => {
                self.machines.selected = None;
                self.load_detail(id, cx);
            }
            RowKey::Machine {
                machine_id,
                pending_id,
            } => self.select_machine_call(machine_id, pending_id, cx),
        }
    }

    /// The row the selection stands on, local or machine.
    pub(super) fn selected_key(&self) -> Option<RowKey> {
        match &self.machines.selected {
            Some((machine_id, pending_id)) => Some(RowKey::Machine {
                machine_id: machine_id.clone(),
                pending_id: pending_id.clone(),
            }),
            None => self.selected_id.clone().map(RowKey::Local),
        }
    }

    pub(super) fn set_filter(&mut self, filter: SourceFilter, cx: &mut Context<Self>) {
        self.machines.filter = if self.machines.filter == filter {
            SourceFilter::All
        } else {
            filter
        };
        cx.notify();
    }
}
