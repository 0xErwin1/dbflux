//! What the worker tells: the state, the events, the gate and the audit log.

use std::{
    panic::{self, AssertUnwindSafe},
    sync::PoisonError,
};

use dbflux_core::{
    chrono::Utc,
    observability::{EventCategory, EventOutcome, EventRecord, EventSeverity},
};
use dbflux_storage::{GateReason, GateState, SyncCollection};
use dbflux_sync::{Held, KindState, Notice, Round, kind_states};

use super::Runner;
use crate::sync::worker::state::{Revocation, Status, StoppedReason, SyncEvent, SyncState};

/// What the person was told of the last round and of the account.
#[derive(Default)]
pub(super) struct Told {
    notices: Vec<Notice>,
    held: Vec<Held>,
    account: Vec<dbflux_sync_client::Notice>,
    space_full: bool,
}

impl Runner {
    pub(super) fn publish(&mut self, change: impl FnOnce(&mut SyncState)) {
        let changed = {
            let mut shared = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
            let mut state = shared.clone();
            change(&mut state);
            (state != *shared).then(|| {
                shared.clone_from(&state);
                state
            })
        };

        if let Some(state) = changed {
            (self.config.events)(SyncEvent::State(state));
        }
    }

    pub(super) fn set_status(&mut self, status: Status) {
        self.publish(|state| state.status = status);
    }

    pub(super) fn status(&self) -> Status {
        let shared = self.shared.lock().unwrap_or_else(PoisonError::into_inner);

        shared.status.clone()
    }

    pub(super) fn open_gate(&self) {
        self.config.gate.set(GateState::Open);
    }

    /// Kinds that are off or being deleted stay editable.
    pub(super) fn close_gate(&self, reason: GateReason) {
        self.config.gate.set(GateState::Closed {
            reason,
            open_kinds: self.open_kinds(),
        });
    }

    fn open_kinds(&self) -> Vec<SyncCollection> {
        let Some(tracking) = &self.tracking else {
            return Vec::new();
        };

        match kind_states(tracking) {
            Ok(kinds) => kinds
                .into_iter()
                .filter(|(_, state)| matches!(state, KindState::Off | KindState::Deleting { .. }))
                .map(|(collection, _)| collection)
                .collect(),
            Err(error) => {
                log::warn!("sync: which kinds are off could not be read: {error}");
                Vec::new()
            }
        }
    }

    /// Rounds are tried again by themselves.
    pub(super) fn retrying(&mut self, status: Status) {
        self.close_gate(GateReason::Offline);
        self.set_status(status);
    }

    /// No round runs. The caller tells the schedule when, if ever, to try.
    pub(super) fn stop_rounds(&mut self, status: Status, detail: &str) {
        self.close_gate(GateReason::Stopped);
        self.account = None;
        self.set_status(status.clone());
        self.audit_once(status, detail);
    }

    /// One row when a failure starts, not one for each try.
    pub(super) fn audit_once(&mut self, status: Status, detail: &str) {
        let same = matches!(
            (&self.audited, &status),
            (Some(Status::ServerError(_)), Status::ServerError(_))
        ) || self.audited.as_ref() == Some(&status);
        if same {
            return;
        }
        let summary = match &status {
            Status::ServerError(_) => "Sync failed: the server answered with an error",
            Status::Stopped(StoppedReason::Crashed) => "Sync stopped: the worker failed",
            _ => "Sync stopped",
        };
        self.audited = Some(status);
        self.audit(summary, detail);
    }

    pub(super) fn audit(&self, summary: &str, detail: &str) {
        let event = EventRecord::new(
            Utc::now().timestamp_millis(),
            EventSeverity::Error,
            EventCategory::System,
            EventOutcome::Failure,
        )
        .with_action("sync_failure")
        .with_summary(summary)
        .with_error("sync", detail)
        .with_actor_id("system");

        if let Err(error) = self.config.audit.record(event) {
            log::warn!("sync: the audit row could not be written: {error}");
        }
    }

    pub(super) fn tell_round(&mut self, round: Round) {
        if !round.changed.is_empty() {
            // Before whoever hears of it connects with a new id.
            self.move_tunnel_secrets();
            (self.config.events)(SyncEvent::ItemsChanged(round.changed));
        }

        let new: Vec<Notice> = round
            .notices
            .iter()
            .filter(|notice| !self.told.notices.contains(notice))
            .cloned()
            .collect();
        self.told.notices = round.notices;
        if !new.is_empty() {
            (self.config.events)(SyncEvent::Notices(new));
        }

        if round.held != self.told.held {
            self.told.held.clone_from(&round.held);
            (self.config.events)(SyncEvent::Held(round.held));
        }
    }

    pub(super) fn tell_space(&mut self, full: bool) {
        if full && !self.told.space_full {
            self.audit("Sync cannot upload: the space is full", "the space is full");
        }
        self.told.space_full = full;
        self.publish(|state| state.space_full = full);
    }

    /// What a status without an account says comes from here too.
    pub(super) fn tell_account_notices(&mut self, notices: &[dbflux_sync_client::Notice]) {
        self.revoked = notices.iter().rev().find_map(revocation);
        let new: Vec<_> = notices
            .iter()
            .filter(|notice| !self.told.account.contains(notice))
            .cloned()
            .collect();
        self.told.account = notices.to_vec();
        if !new.is_empty() {
            (self.config.events)(SyncEvent::AccountNotices(new));
        }
    }

    /// Takes back what was told and is not among `saved` any more.
    pub(super) fn tell_dropped_notices(&mut self, saved: &[dbflux_sync_client::Notice]) {
        let dropped: Vec<_> = self
            .told
            .account
            .iter()
            .filter(|held| !saved.contains(held))
            .cloned()
            .collect();
        if !dropped.is_empty() {
            self.told.account.retain(|held| saved.contains(held));
            (self.config.events)(SyncEvent::AccountNoticesDropped(dropped));
        }
    }

    /// Takes back the notices that the chain of the last pull settles.
    pub(super) fn drop_settled_notices(&mut self) {
        let Some(account) = &self.account else {
            return;
        };
        match account.host.drop_settled_notices(&account.replica) {
            Ok(dropped) if !dropped.is_empty() => {
                self.told.account.retain(|held| !dropped.contains(held));
                (self.config.events)(SyncEvent::AccountNoticesDropped(dropped));
            }
            Ok(_) => {}
            Err(error) => log::warn!("sync: what there is to tell could not be updated: {error}"),
        }
    }

    /// Ends a thread that was asked to: nothing keeps synced items in step
    /// from now on.
    pub(in crate::sync::worker) fn ended(&mut self) {
        self.close_gate(GateReason::Stopped);
    }

    /// Ends a thread that panicked: nothing runs from now on, so nothing may be
    /// left as if it did.
    pub(in crate::sync::worker) fn crashed(&mut self) {
        self.account = None;
        self.close_gate(GateReason::Stopped);
        let status = Status::Stopped(StoppedReason::Crashed);
        // Whoever hears of it finds the row, and hears of it if there is none.
        let audited = panic::catch_unwind(AssertUnwindSafe(|| {
            self.audit_once(status.clone(), "the sync worker panicked");
        }));
        if audited.is_err() {
            log::warn!("sync: the audit row of a crash could not be written");
        }
        self.set_status(status);
    }
}

/// The revocation a notice of the client is about, if it is about one.
fn revocation(notice: &dbflux_sync_client::Notice) -> Option<Revocation> {
    let dbflux_sync_client::Notice::Revoked {
        by,
        by_name,
        deleted,
        ..
    } = notice
    else {
        return None;
    };
    let deleted = SyncCollection::ALL
        .into_iter()
        .filter_map(|kind| {
            let (_, count) = deleted
                .iter()
                .find(|(name, _)| name.as_str() == kind.name())?;
            Some((kind, usize::try_from(*count).unwrap_or(usize::MAX)))
        })
        .collect();

    Some(Revocation {
        by: by.clone(),
        by_name: by_name
            .as_ref()
            .map(|stored| stored.name().as_str().to_owned()),
        deleted,
    })
}
