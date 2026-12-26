//! Taking the lock, finishing what was cut, and rounds.

use std::{sync::Arc, time::SystemTime};

use dbflux_storage::{GateReason, StorageRuntime};
use dbflux_sync::{Engine, Stopped, SyncStore};
use dbflux_sync_client::{
    Client, FlowError, FlowStore, Host, Member, Replica, Saved, Session,
    flow::{Resumed, change, resume, revoke, rotate},
};
use dbflux_sync_protocol::SpaceId;

use super::Runner;
use crate::sync::{
    channel,
    worker::{
        failure::{Failure, Fault, waits_for_the_person},
        state::{FlowKind, Status, StoppedReason},
    },
};

/// What rounds are run with, kept between them: opening a replica takes a time
/// that grows with the copy.
pub(super) struct Account {
    pub(super) host: Host,
    member: Member,
    pub(super) replica: Replica<SyncStore>,
    session: Session,
    pub(super) engine: Engine,
    pub(super) space_id: SpaceId,
}

impl Account {
    fn head(&self) -> u64 {
        self.replica
            .space(&self.space_id)
            .map_or(0, |(_, feed)| feed.head().seq)
    }
}

impl Runner {
    /// Everything up to a round, as far as this device gets.
    pub(super) fn attempt(&mut self) -> Result<(), Fault> {
        let Some(store) = self.lock()? else {
            self.schedule.locked_out(self.clock.now());
            self.close_gate(GateReason::OtherProcess);
            self.set_status(Status::OtherProcess);
            return Ok(());
        };

        // Without anything saved there is nothing to build a client or to ask
        // the keyring for.
        if FlowStore::load(&store)? == Saved::default() {
            self.off(Vec::new());
            return Ok(());
        }

        if (self.account.is_none() || self.flows_due) && !self.open_account(&store)? {
            return Ok(());
        }
        if self.flows_due {
            self.finish_what_was_cut()?;
            self.flows_due = false;
        }

        self.round()
    }

    /// The stores, with the lock. `None` while another process holds it.
    fn lock(&mut self) -> Result<Option<SyncStore>, Fault> {
        if let Some(store) = &self.store {
            return Ok(Some(store.clone()));
        }

        let runtime = match &self.runtime {
            Some(runtime) => runtime,
            None => {
                let opened = StorageRuntime::for_path(self.config.database.clone())?;
                self.runtime.insert(opened)
            }
        };
        let Some(lock) = runtime.try_sync_lock()? else {
            return Ok(None);
        };
        let tracking = runtime.change_tracking()?;
        let store = SyncStore::open(&lock)?;
        self.tracking = Some(tracking);
        self.store = Some(store.clone());

        Ok(Some(store))
    }

    fn host(&mut self, store: &SyncStore) -> Result<Host, Fault> {
        let client = match &self.client {
            Some(client) => client.clone(),
            None => {
                let built = Client::new(self.config.server.clone()).map_err(FlowError::from)?;
                self.client.insert(built).clone()
            }
        };

        Ok(Host::new(
            client,
            channel(&self.config.database),
            self.config.keyring.clone(),
            Arc::new(store.clone()),
        ))
    }

    /// Goes on from what is saved. `false` if this device is part of no
    /// account.
    fn open_account(&mut self, store: &SyncStore) -> Result<bool, Fault> {
        let host = self.host(store)?;
        let resumed = resume(host.clone(), store)?;
        self.tell_account_notices(host.saved()?.notices());

        // A flow that makes this device a member waits for the person: it is
        // told and dropped, which changes nothing.
        let member = match resumed {
            Resumed::Member(member) => member,
            Resumed::Nothing | Resumed::JoinDropped { .. } => {
                self.off(Vec::new());
                return Ok(false);
            }
            Resumed::Create(_) => {
                self.off(vec![FlowKind::Creating]);
                return Ok(false);
            }
            Resumed::Join(_) => {
                self.off(vec![FlowKind::Joining]);
                return Ok(false);
            }
            Resumed::Recover(_) => {
                self.off(vec![FlowKind::Recovering]);
                return Ok(false);
            }
            Resumed::Running => return Err(FlowError::InProgress.into()),
        };

        if self
            .account
            .as_ref()
            .is_some_and(|account| account.member == member)
        {
            return Ok(true);
        }
        let replica = host.replica(member, store.clone())?;
        let session = host.session(member)?;
        let space_id = replica
            .space_ids()
            .next()
            .ok_or_else(|| Fault::stop(StoppedReason::BadData, "the account has no space"))?;
        let engine = Engine::of(host.clone(), space_id, self.config.device_name.clone())?;
        self.account = Some(Account {
            host,
            member,
            replica,
            session,
            engine,
            space_id,
        });

        Ok(true)
    }

    /// Sync is not on here: no account, or a flow that waits.
    pub(super) fn off(&mut self, unfinished: Vec<FlowKind>) {
        self.account = None;
        self.schedule.halt();
        self.open_gate();
        let status = self.revoked.clone().map_or(Status::Off, Status::Revoked);
        self.publish(|state| {
            state.status = status;
            state.unfinished = unfinished;
            state.space_full = false;
        });
    }

    fn waits(&mut self, kind: FlowKind) {
        self.publish(|state| state.unfinished.push(kind));
    }

    /// Runs what was saved and needs nobody, and tells the rest.
    fn finish_what_was_cut(&mut self) -> Result<(), Fault> {
        self.publish(|state| state.unfinished.clear());
        let Some(host) = self.account.as_ref().map(|account| account.host.clone()) else {
            return Ok(());
        };

        // Before the rotation, which a revocation leaves due.
        if let revoke::Pending::Revocation(mut revoking) = revoke::resumed(host.clone())?
            && let Some(account) = &mut self.account
        {
            match revoking.run(&mut account.replica, &mut account.session) {
                Ok(_) => {}
                Err(error) if waits_for_the_person(&error) => self.waits(FlowKind::Revocation),
                Err(error) => return Err(error.into()),
            }
        }
        if let Some(rotating) = rotate::resumed(host.clone())? {
            self.run_rotation(rotating)?;
        }
        if matches!(change::resumed(host.clone())?, change::Pending::Change(_)) {
            self.waits(FlowKind::ChangingWords);
        }
        if host.saved()?.approval().is_some() {
            self.waits(FlowKind::Approval);
        }

        Ok(())
    }

    /// A push found that the records key of the space is to be replaced.
    pub(super) fn rotate(&mut self, space_id: SpaceId) -> Result<(), Fault> {
        let Some(account) = &mut self.account else {
            return Ok(());
        };
        let rotating = rotate::start(
            account.host.clone(),
            rotate::Scope::Space(space_id),
            &mut account.replica,
            &mut account.session,
        )?;

        self.run_rotation(rotating)
    }

    fn run_rotation(&mut self, mut rotating: rotate::Rotating) -> Result<(), Fault> {
        let Some(account) = &mut self.account else {
            return Ok(());
        };

        match rotating.run(&mut account.replica, &mut account.session, |_| {}) {
            Ok(left) if left == rotate::Rotated::default() => {}
            Ok(_) => self.waits(FlowKind::Rotation),
            Err(error) if waits_for_the_person(&error) => self.waits(FlowKind::Rotation),
            Err(error) => return Err(error.into()),
        }

        Ok(())
    }

    fn round(&mut self) -> Result<(), Fault> {
        let Some(tracking) = &self.tracking else {
            return Ok(());
        };
        let pending = tracking.snapshot(&[])?.pending;
        let new = pending.iter().any(|change| !self.seen.contains(change));
        let before = pending.len();
        self.seen = pending;
        if new || self.status() != Status::UpToDate {
            self.set_status(Status::Syncing);
        }

        let (Some(tracking), Some(account)) = (&self.tracking, &mut self.account) else {
            return Ok(());
        };
        let head = account.head();
        let (round, error) =
            match account
                .engine
                .round(&mut account.replica, &mut account.session, tracking)
            {
                Ok(round) => (round, None),
                Err(Stopped { error, done }) => (*done, Some(error)),
            };
        let grew = account.head() > head;
        let left_pending = tracking.snapshot(&[])?.pending.len();

        let progressed = grew || !round.changed.is_empty() || left_pending < before;
        let (left, full, unreadable) = (round.left, round.space_full, round.choice_unreadable);
        self.tell_round(round);
        if let Some(error) = error {
            return Err(error.into());
        }
        if unreadable {
            return Err(Fault {
                failure: Failure::Stop(StoppedReason::NewerChoice),
                detail: "what is synced was not understood".to_owned(),
            });
        }

        self.schedule.ran(self.clock.now(), left, progressed);
        self.audited = None;
        self.open_gate();
        self.tell_space(full);
        self.publish(|state| {
            state.status = match left {
                true => Status::Syncing,
                false => Status::UpToDate,
            };
            state.last_sync = Some(SystemTime::now());
        });

        Ok(())
    }
}
