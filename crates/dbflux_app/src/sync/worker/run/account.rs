//! Taking the lock, finishing what was cut, and rounds.

use std::{sync::Arc, time::SystemTime};

use dbflux_storage::{GateReason, StorageRuntime};
use dbflux_sync::{Engine, Stopped, SyncStore};
use dbflux_sync_client::{
    ApiError, Client, FlowError, FlowStore, Host, Member, Notice, Replica, Session, StoreError,
    flow::{Resumed, change, resume, revoke, rotate},
};
use dbflux_sync_protocol::{DeviceId, Origin, SpaceId};

use super::{Runner, flow::kind_of};
use crate::sync::{
    channel,
    worker::{
        failure::{Failure, Fault, waits_for_the_person},
        state::{FlowKind, Status, StoppedReason, SyncEvent, SyncState},
    },
};

/// What rounds are run with, kept between them: opening a replica takes a time
/// that grows with the copy.
pub(super) struct Account {
    pub(super) server: String,
    pub(super) host: Host,
    pub(super) member: Member,
    pub(super) replica: Replica<SyncStore>,
    pub(super) session: Session,
    pub(super) engine: Engine,
    pub(super) space_id: SpaceId,
}

impl Account {
    pub(super) fn head(&self) -> u64 {
        self.replica
            .space(&self.space_id)
            .map_or(0, |(_, feed)| feed.head().seq)
    }
}

impl Runner {
    /// Everything up to a round, as far as this device gets.
    pub(super) fn attempt(&mut self) -> Result<(), Fault> {
        // Read before anything is asked, so that no later write is missed.
        self.open()?;
        // Whatever sync is now: a secret can outlive it.
        self.move_tunnel_secrets();
        let (Some(runtime), Some(tracking)) = (&self.runtime, &self.tracking) else {
            return Ok(());
        };
        self.data_version = Some(tracking.data_version()?);
        // Nobody without sync takes the lock.
        self.has_state = runtime.has_sync_state()?;
        if !self.has_state {
            self.tell_what_another_process_wrote();
            self.tell_account_notices(&[]);
            self.off(Vec::new());
            return Ok(());
        }

        let Some(store) = self.lock()? else {
            self.locked_out = true;
            self.schedule.locked_out(self.clock.now());
            self.close_gate(GateReason::OtherProcess);
            self.set_status(Status::OtherProcess);
            return Ok(());
        };

        self.tell_what_another_process_wrote();
        if self.enrolling() {
            self.schedule.halt();
            return Ok(());
        }

        // Without an account or a flow there is no server to build a client for
        // and nothing to ask the keyring.
        let saved = FlowStore::load(&store)?;
        if let Some(name) = saved.device_name() {
            self.naming.typed(name.clone());
        }
        if saved.lacks_origin() {
            return Err(StoreError::Unreadable("an account on no server".to_owned()).into());
        }
        let Some(origin) = saved.origin() else {
            self.tell_account_notices(saved.notices());
            self.off(Vec::new());
            return Ok(());
        };

        self.flows_due |= self.schedule.flows_are_due(self.clock.now());
        let taken_up = self.take_up(&store, origin);
        if taken_up.is_err() {
            // What is unfinished is saved here: no server has to say it.
            self.tell_saved_unfinished(&store, origin);
        }
        if !taken_up? {
            return Ok(());
        }

        self.round()
    }

    /// Opens the account and runs what was cut, if that is due. `false` if this
    /// device is part of no account.
    fn take_up(&mut self, store: &SyncStore, origin: &Origin) -> Result<bool, Fault> {
        if (self.account.is_none() || self.flows_due) && !self.open_account(store, origin)? {
            return Ok(false);
        }
        if self.flows_due {
            self.finish_what_was_cut()?;
            self.flows_due = false;
        }

        Ok(true)
    }

    fn tell_saved_unfinished(&mut self, store: &SyncStore, origin: &Origin) {
        let Ok(host) = self.host(store, origin) else {
            return;
        };
        match self.saved_unfinished(&host) {
            Ok((unfinished, approval)) => self.publish(|state| {
                state.unfinished = unfinished;
                state.unfinished_approval = approval;
            }),
            Err(error) => log::warn!("sync: what is unfinished could not be read: {error}"),
        }
    }

    /// What is saved and not finished, but for what the open flow holds.
    fn saved_unfinished(
        &self,
        host: &Host,
    ) -> Result<(Vec<FlowKind>, Option<DeviceId>), FlowError> {
        let saved = host.saved()?;
        if saved.member().is_none() {
            let enrolment = saved.enrolment().map(kind_of);
            return Ok((enrolment.into_iter().collect(), None));
        }
        let mut unfinished = Vec::new();
        if matches!(
            revoke::resumed(host.clone())?,
            revoke::Pending::Revocation(_)
        ) {
            unfinished.push(FlowKind::Revocation);
        }
        if rotate::resumed(host.clone())?.is_some() {
            unfinished.push(FlowKind::Rotation);
        }
        if matches!(change::resumed(host.clone())?, change::Pending::Change(_)) {
            unfinished.push(FlowKind::ChangingWords);
        }
        let approval = saved.approval().map(|(_, device)| device);
        let approval = approval.filter(|_| !self.approving());
        if approval.is_some() {
            unfinished.push(FlowKind::Approval);
        }

        Ok((unfinished, approval))
    }

    /// The notices that are saved, but for the revocation of `member` itself,
    /// which is told once the device has left.
    pub(super) fn tell_notices_of(
        &mut self,
        host: &Host,
        member: Option<DeviceId>,
    ) -> Result<(), FlowError> {
        let mut notices = host.saved()?.notices().to_vec();
        notices.retain(|notice| {
            !matches!(notice, Notice::Revoked { device_id, .. } if Some(*device_id) == member)
        });
        // A leave that was cut may have taken back some that were told.
        self.tell_dropped_notices(&notices);
        self.tell_account_notices(&notices);

        Ok(())
    }

    /// What a step of an open account saved for the person.
    pub(super) fn tell_saved_notices(&mut self) {
        let Some(account) = &self.account else {
            return;
        };
        let (host, member) = (account.host.clone(), account.member.device_id);
        if let Err(error) = self.tell_notices_of(&host, Some(member)) {
            log::warn!("sync: what there is to tell could not be read: {error}");
        }
    }

    /// Opens the connections that need no lock and write nothing.
    pub(super) fn open(&mut self) -> Result<(), Fault> {
        if self.runtime.is_none() {
            self.runtime = Some(StorageRuntime::for_path(self.config.database.clone())?);
        }
        if self.tracking.is_none()
            && let Some(runtime) = &self.runtime
        {
            self.tracking = Some(runtime.change_tracking()?);
        }

        Ok(())
    }

    /// The stores, with the lock. `None` while another process holds it.
    pub(super) fn lock(&mut self) -> Result<Option<SyncStore>, Fault> {
        if let Some(store) = &self.store {
            return Ok(Some(store.clone()));
        }
        let Some(runtime) = &self.runtime else {
            return Ok(None);
        };
        let Some(lock) = runtime.try_sync_lock()? else {
            return Ok(None);
        };
        let store = SyncStore::open(&lock)?;
        self.store = Some(store.clone());

        Ok(Some(store))
    }

    pub(super) fn host(&mut self, store: &SyncStore, origin: &Origin) -> Result<Host, Fault> {
        let client = match &self.client {
            Some(client) if client.origin() == origin => client.clone(),
            _ => {
                let built = Client::new(origin.clone()).map_err(FlowError::from)?;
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

    /// Once the lock of another process is gone. Every kind, as it may have
    /// turned sync off.
    fn tell_what_another_process_wrote(&mut self) {
        if std::mem::take(&mut self.locked_out) {
            let kinds = dbflux_sync::OFFERED.into_iter().collect();
            (self.config.events)(SyncEvent::ItemsChanged(kinds));
        }
    }

    /// Goes on from what is saved. `false` if this device is part of no
    /// account.
    fn open_account(&mut self, store: &SyncStore, origin: &Origin) -> Result<bool, Fault> {
        let host = self.host(store, origin)?;
        let resumed = resume(host.clone(), store)?;
        let member = match &resumed {
            Resumed::Member(member) => Some(member.device_id),
            _ => None,
        };
        self.tell_notices_of(&host, member)?;

        // A flow that makes this device a member waits for the person: it is
        // told and dropped, which changes nothing.
        let member = match resumed {
            Resumed::Member(member) => member,
            Resumed::Nothing | Resumed::JoinDropped { .. } => {
                self.off(Vec::new());
                return Ok(false);
            }
            Resumed::Create(creating) => {
                self.off(vec![FlowKind::Creating]);
                let may_exist = creating.may_exist();
                self.publish(|state| state.unfinished_may_exist = may_exist);
                return Ok(false);
            }
            Resumed::Join(_) => {
                self.off(vec![FlowKind::Joining]);
                self.publish(|state| state.unfinished_may_exist = true);
                return Ok(false);
            }
            Resumed::Recover(recovering) => {
                self.off(vec![FlowKind::Recovering]);
                let may_exist = recovering.may_be_added();
                self.publish(|state| state.unfinished_may_exist = may_exist);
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
        let name = self.view.names.get(&member.device_id).cloned();
        let name = name.unwrap_or_else(|| self.own_name());
        let engine = Engine::of(host.clone(), space_id, name)?;
        self.account = Some(Account {
            server: origin.as_str().to_owned(),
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
        self.schedule.account_gone(self.clock.now());
        // The lock is kept only for what only its holder can go on with.
        if self
            .store
            .as_ref()
            .is_some_and(|store| FlowStore::load(store).is_ok_and(|saved| saved.origin().is_none()))
        {
            self.store = None;
        }
        match self.store {
            Some(_) => self.schedule.halt(),
            None => self.schedule.watch(self.clock.now()),
        }
        self.open_gate();
        let status = self.revoked.clone().map_or(Status::Off, Status::Revoked);
        self.view = Default::default();
        self.publish(|state| {
            *state = SyncState {
                status,
                last_sync: state.last_sync,
                unfinished,
                ..SyncState::default()
            };
        });
    }

    /// Runs what was saved and needs nobody, and tells the rest.
    fn finish_what_was_cut(&mut self) -> Result<(), Fault> {
        let Some(host) = self.account.as_ref().map(|account| account.host.clone()) else {
            return Ok(());
        };
        let mut waiting = Vec::new();

        // Before the rotation, which a revocation leaves due. One decision can
        // name several devices: the end of each saves the next.
        let mut failed = None;
        while let revoke::Pending::Revocation(mut revoking) = revoke::resumed(host.clone())? {
            let Some(account) = &mut self.account else {
                break;
            };
            match revoking.run(&mut account.replica, &mut account.session) {
                Ok(_) => {
                    self.tell_saved_notices();
                    // At once: what follows may fail before a round runs.
                    self.tell_view(false);
                }
                // One the server refuses keeps no round back.
                Err(error)
                    if waits_for_the_person(&error)
                        || matches!(error, FlowError::Api(ApiError::Refused(_))) =>
                {
                    waiting.push(FlowKind::Revocation);
                    break;
                }
                // The rotation that a device before it left due goes first.
                Err(error) => {
                    failed = Some(error);
                    break;
                }
            }
        }
        if let Some(rotating) = rotate::resumed(host.clone())? {
            waiting.extend(self.run_rotation(rotating)?);
        }
        if let Some(error) = failed {
            return Err(error.into());
        }
        // What waits here is run again later.
        self.schedule
            .flows_wait(self.clock.now(), !waiting.is_empty());
        if matches!(change::resumed(host.clone())?, change::Pending::Change(_)) {
            waiting.push(FlowKind::ChangingWords);
        }
        let approval = host
            .saved()?
            .approval()
            .map(|(_, device)| device)
            .filter(|_| !self.approving());
        if approval.is_some() {
            waiting.push(FlowKind::Approval);
        }
        self.publish(|state| {
            state.unfinished = waiting;
            state.unfinished_approval = approval;
            state.unfinished_may_exist = false;
        });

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

        if let Some(kind) = self.run_rotation(rotating)? {
            self.schedule.flows_wait(self.clock.now(), true);
            self.publish(|state| {
                if !state.unfinished.contains(&kind) {
                    state.unfinished.push(kind);
                }
            });
        }

        Ok(())
    }

    /// The kind to tell, if the rotation waits.
    fn run_rotation(&mut self, mut rotating: rotate::Rotating) -> Result<Option<FlowKind>, Fault> {
        let Some(account) = &mut self.account else {
            return Ok(None);
        };

        match rotating.run(&mut account.replica, &mut account.session, |_| {}) {
            Ok(left) if left == rotate::Rotated::default() => Ok(None),
            Ok(_) => Ok(Some(FlowKind::Rotation)),
            Err(error) if waits_for_the_person(&error) => Ok(Some(FlowKind::Rotation)),
            Err(error) => Err(error.into()),
        }
    }

    fn round(&mut self) -> Result<(), Fault> {
        self.read_names_first();
        let Some(tracking) = &self.tracking else {
            return Ok(());
        };
        let pending = tracking.snapshot(&[])?.pending;
        let new = pending.iter().any(|change| !self.seen.contains(change));
        let before = pending.len();
        self.seen = pending;
        // A try again keeps the failure until its round ends.
        let failing = matches!(
            self.status(),
            Status::Offline | Status::ServerError(_) | Status::Stopped(_)
        );
        if !failing && (new || self.status() != Status::UpToDate) {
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
        let moved = account.head() > head || !round.changed.is_empty();
        let (left, full) = (round.left, round.space_full);
        self.view.waiting.clone_from(&round.waiting);
        let (unreadable, withheld) = (round.choice_unreadable, round.choice_withheld);
        // Before anything else can fail: what it changed is not told again.
        self.tell_round(round);
        self.tell_view(error.is_none());
        if let Some(error) = error {
            return Err(error.into());
        }
        let Some(tracking) = &self.tracking else {
            return Ok(());
        };
        let progressed = moved || tracking.snapshot(&[])?.pending.len() < before;
        if withheld {
            return Err(Fault {
                failure: Failure::Server {
                    wait: None,
                    status: None,
                },
                detail: "the server did not give what is synced".to_owned(),
            });
        }
        if unreadable {
            return Err(Fault {
                failure: Failure::Stop(StoppedReason::NewerChoice),
                detail: "what is synced was not understood".to_owned(),
            });
        }

        // The round pulled the chain and verified it.
        self.drop_settled_notices();
        // The head was reached.
        if !left {
            self.write_name();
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
