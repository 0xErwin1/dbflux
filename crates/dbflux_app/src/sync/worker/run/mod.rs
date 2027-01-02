//! The thread of the worker: it waits on its queue until the [`Schedule`] has
//! something due, and does it.

mod account;
mod flow;
mod leave;
mod listen;
mod names;
mod report;
mod view;

#[cfg(test)]
use std::time::Duration;
use std::{
    sync::{
        Arc, Mutex, PoisonError,
        mpsc::{Receiver, RecvTimeoutError, Sender, TryRecvError},
    },
    time::Instant,
};

use dbflux_storage::{ChangeTracking, GateReason, PendingChange, StorageRuntime};
use dbflux_sync::SyncStore;
use dbflux_sync_client::Client;

use self::account::Account;
use super::{
    WorkerConfig,
    failure::{Failure, Fault},
    request::{Request, RequestId},
    schedule::{Schedule, StreamEnd, Wake},
    state::{Revocation, Status, StoppedReason, SyncState},
};
use crate::sync::tunnel_secrets::move_tunnel_secrets;

pub(super) enum Message {
    Request(RequestId, Request),
    Stop,
    /// The stream of events is open, so a round misses nothing from here on.
    StreamOpened,
    StreamEnded(StreamEnd),
    /// The clock was moved.
    #[cfg(test)]
    Wake,
    /// The sender is dropped once nothing is due.
    #[cfg(test)]
    Settle(Sender<()>),
}

/// The time the schedule goes by. Tests move it.
#[derive(Clone, Default)]
pub(super) struct Clock {
    #[cfg(test)]
    ahead: Arc<Mutex<Duration>>,
}

impl Clock {
    pub(super) fn now(&self) -> Instant {
        #[cfg(test)]
        {
            let ahead = *self.ahead.lock().unwrap_or_else(|held| held.into_inner());
            Instant::now() + ahead
        }
        #[cfg(not(test))]
        Instant::now()
    }

    #[cfg(test)]
    pub(super) fn advance(&self, by: Duration) {
        *self.ahead.lock().unwrap_or_else(|held| held.into_inner()) += by;
    }
}

pub(super) struct Runner {
    config: WorkerConfig,
    shared: Arc<Mutex<SyncState>>,
    clock: Clock,
    /// For the thread that listens.
    queue: Sender<Message>,
    schedule: Schedule,
    client: Option<Client>,
    runtime: Option<StorageRuntime>,
    /// Sync has something saved here, as far as it was read.
    has_state: bool,
    /// Holds the lock of sync from when it is taken until the thread ends.
    store: Option<SyncStore>,
    tracking: Option<ChangeTracking>,
    account: Option<Account>,
    /// Another process had the lock when it was last asked for.
    locked_out: bool,
    /// What was cut is to be looked at again before the next round.
    flows_due: bool,
    /// The local changes that were there when the last round began, or that the
    /// schedule was told of.
    seen: Vec<PendingChange>,
    data_version: Option<i64>,
    revoked: Option<Revocation>,
    /// The failure the last audit row is of, until a round ends well.
    audited: Option<Status>,
    told: report::Told,
    /// The open flow of the person.
    flow: Option<flow::OpenFlow>,
    view: view::View,
    naming: names::Naming,
    #[cfg(test)]
    settling: Vec<Sender<()>>,
}

impl Runner {
    pub(super) fn new(
        config: WorkerConfig,
        shared: Arc<Mutex<SyncState>>,
        clock: Clock,
        queue: Sender<Message>,
    ) -> Self {
        let schedule = Schedule::new(clock.now());

        Self {
            config,
            shared,
            clock,
            queue,
            schedule,
            client: None,
            runtime: None,
            has_state: false,
            store: None,
            tracking: None,
            account: None,
            locked_out: false,
            flows_due: true,
            seen: Vec::new(),
            data_version: None,
            revoked: None,
            audited: None,
            told: report::Told::default(),
            flow: None,
            view: view::View::default(),
            naming: names::Naming::default(),
            #[cfg(test)]
            settling: Vec::new(),
        }
    }

    /// Returns when it is asked to stop, as dropping the worker does.
    pub(super) fn run(&mut self, inbox: &Receiver<Message>) {
        loop {
            let Some(message) = self.next_message(inbox) else {
                return;
            };

            match message {
                Message::Request(id, request) => self.handle(id, request),
                Message::Stop => return,
                Message::StreamOpened => self.schedule.stream_opened(self.clock.now()),
                Message::StreamEnded(end) => self.schedule.stream_ended(self.clock.now(), end),
                #[cfg(test)]
                Message::Wake => {}
                #[cfg(test)]
                Message::Settle(sender) => self.settling.push(sender),
            }
        }
    }

    /// Does what is due until a message arrives. The queue comes first, so that
    /// a stop is not kept waiting by rounds that follow each other.
    fn next_message(&mut self, inbox: &Receiver<Message>) -> Option<Message> {
        loop {
            match inbox.try_recv() {
                Ok(message) => return Some(message),
                Err(TryRecvError::Disconnected) => return None,
                Err(TryRecvError::Empty) => {}
            }

            let now = self.clock.now();
            if self.schedule.join_is_due(now) {
                self.perform(Wake::Join);
                continue;
            }
            let wait = match self.schedule.next() {
                Some((at, wake)) if at <= now => {
                    self.perform(wake);
                    continue;
                }
                due => due.map(|(at, _)| at - now),
            };
            #[cfg(test)]
            if !self.schedule.stream_is_opening() {
                self.settling.clear();
            }

            match wait {
                None => return inbox.recv().ok(),
                Some(wait) => match inbox.recv_timeout(wait) {
                    Ok(message) => return Some(message),
                    Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => return None,
                },
            }
        }
    }

    fn perform(&mut self, wake: Wake) {
        let done = match wake {
            Wake::Run => self.attempt(),
            Wake::Poll => self.poll(),
            Wake::Look => self.look(),
            Wake::Join => {
                self.poll_join();
                Ok(())
            }
            Wake::Listen => {
                self.listen();
                Ok(())
            }
        };

        if let Err(fault) = done {
            self.fail(fault);
        }
    }

    /// Tells the schedule of a local change that no round has seen.
    fn poll(&mut self) -> Result<(), Fault> {
        let now = self.clock.now();
        self.schedule.polled(now);
        let Some(tracking) = &self.tracking else {
            return Ok(());
        };

        let version = tracking.data_version()?;
        if self.data_version.replace(version) == Some(version) {
            return Ok(());
        }
        let pending = tracking.snapshot(&[])?.pending;
        if pending.iter().any(|change| !self.seen.contains(change)) {
            self.seen = pending;
            self.schedule.wrote(now);
        }

        Ok(())
    }

    /// Asks everything again if another process wrote while sync is off.
    fn look(&mut self) -> Result<(), Fault> {
        self.schedule.looked(self.clock.now());
        let Some(tracking) = &self.tracking else {
            return Ok(());
        };
        if self.data_version == Some(tracking.data_version()?) {
            return Ok(());
        }
        self.flows_due = true;

        self.attempt()
    }

    /// Moves the saved secrets of the tunnels that took another id. One that
    /// cannot be moved now waits for the next round or the next start.
    fn move_tunnel_secrets(&self) {
        let Some(tracking) = &self.tracking else {
            return;
        };
        let secrets = self
            .config
            .secrets
            .read()
            .unwrap_or_else(PoisonError::into_inner);

        if let Err(error) = move_tunnel_secrets(tracking, secrets.as_ref()) {
            log::warn!("sync: the secret of an SSH tunnel still waits to be moved: {error}");
        }
    }

    fn fail(&mut self, fault: Fault) {
        let now = self.clock.now();
        log::warn!("sync: {}", fault.detail);
        self.flows_due = true;

        match fault.failure {
            Failure::Offline => {
                self.schedule.failed(now, None);
                self.retrying(Status::Offline);
            }
            Failure::Server { wait, status } => {
                self.schedule.failed(now, wait);
                self.retrying(Status::ServerError(status));
                self.audit_once(Status::ServerError(status), &fault.detail);
            }
            Failure::Reopen => {
                self.close_gate(GateReason::Offline);
                self.account = None;
                self.schedule.failed(now, None);
            }
            // Whoever has no account is told nothing of sync. The gate stays as
            // it is, which only whoever has one can notice.
            Failure::Storage if !self.has_state => {
                self.set_status(Status::Off);
                self.schedule.failed(now, None);
            }
            Failure::Storage => {
                self.schedule.failed(now, None);
                self.stop_rounds(Status::Stopped(StoppedReason::Storage), &fault.detail);
            }
            Failure::Stop(reason) => {
                self.schedule.halt();
                self.stop_rounds(Status::Stopped(reason), &fault.detail);
            }
            Failure::Revoked => {
                if let Err(fault) = self.leave_revoked() {
                    self.fail(fault);
                }
            }
            Failure::RotationDue(space_id) => match self.rotate(space_id) {
                // As what a round leaves: at once, and not for ever.
                Ok(()) => self.schedule.ran(now, true, false),
                Err(mut fault) => {
                    if matches!(fault.failure, Failure::RotationDue(_)) {
                        fault.failure = Failure::Server {
                            wait: None,
                            status: None,
                        };
                    }
                    self.fail(fault);
                }
            },
        }
    }
}
