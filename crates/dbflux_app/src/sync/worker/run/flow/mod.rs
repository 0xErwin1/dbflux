//! What the person asks for. At most one flow of the person is open, kept here
//! between requests as the step type of the client.

mod approve;
mod create;
mod decide;
mod join;
mod recover;
mod revoke;
mod turn_off;
mod words;

use std::path::PathBuf;

use dbflux_sync::{Preview, SyncStore};
use dbflux_sync_client::flow::approve as client_approve;
use dbflux_sync_client::flow::change as client_change;
use dbflux_sync_client::flow::create::{CheckWords, ShowWords};
use dbflux_sync_client::flow::join as client_join;
use dbflux_sync_client::flow::recover as client_recover;
use dbflux_sync_client::flow::revoke as client_revoke;
use dbflux_sync_client::{
    FlowError, FlowStore, Notice, OpenError, PullError, Remedy, StoreError,
    flow::{self, create as client_create},
};
use dbflux_sync_protocol::{DeviceId, DeviceName};

use super::Runner;
use crate::sync::worker::{
    answer::{Reason, Refused},
    failure::Fault,
    request::{Request, RequestId, Step},
    schedule::Wake,
    state::{FlowKind, FlowStep, Status, SyncEvent},
};

pub(super) use crate::sync::worker::answer::Answer;

/// How a request ended: `Err` for what is not [`Answer::Done`].
pub(super) type Outcome = Result<(), Answer>;

/// Where the open flow is, which is `None` once it ended.
pub(super) type Advanced = (Option<At>, Outcome);

pub(super) struct OpenFlow {
    id: RequestId,
    at: At,
}

pub(super) enum At {
    CreateShown(ShowWords<client_create::Creating>),
    CreateAsked(CheckWords<client_create::Creating>),
    Creating(Box<client_create::Creating>),
    /// The request did not reach the server.
    JoinSending(Box<client_join::JoinRequest>),
    JoinWaiting(Box<client_join::JoinRequest>),
    JoinComparing(Box<client_join::CompareReply>),
    Joining(Box<client_join::Finishing>),
    Comparing(Box<client_approve::CompareRequest>),
    /// The device codes matched and the device is not added yet.
    Adding {
        adding: Box<client_approve::Adding>,
        name: Option<String>,
    },
    Added,
    Recovering(Box<client_recover::Recovering>),
    Asking(Box<client_revoke::Asking>),
    Revoking {
        revoking: Box<client_revoke::Revoking>,
        /// Devices to revoke after this one.
        rest: Vec<DeviceId>,
        /// How many keys the person was last asked about.
        shown: Option<usize>,
        /// The value was read again from what is saved, which does not say
        /// which keys those were.
        reloaded: bool,
    },
    /// Before any new word: this device does not hold every key.
    ChangeKeys(Box<client_change::LoseKeys>),
    ChangeShown(ShowWords<client_change::Changing>),
    ChangeAsked(CheckWords<client_change::Changing>),
    Changing(Box<client_change::Changing>),
    /// The preview that is shown, which is the one accepting takes.
    Preview {
        preview: Box<Preview>,
        backup: PathBuf,
    },
}

impl At {
    /// A flow that makes this device part of an account: the client keeps its
    /// own account of it, so it is not taken up from the store meanwhile.
    fn enrols(&self) -> bool {
        matches!(
            self,
            Self::CreateShown(_)
                | Self::CreateAsked(_)
                | Self::Creating(_)
                | Self::JoinSending(_)
                | Self::JoinWaiting(_)
                | Self::JoinComparing(_)
                | Self::Joining(_)
                | Self::Recovering(_)
        )
    }
}

pub(super) fn refused(refused: Refused) -> Answer {
    Answer::Refused(refused)
}

pub(super) fn failed(reason: Reason) -> Answer {
    Answer::Failed(reason)
}

/// Whether nothing is left to do with the value of a flow that gave `error`.
pub(super) fn is_over(error: &FlowError) -> bool {
    !matches!(
        error.remedy(),
        Remedy::TryAgain
            | Remedy::TryAfter(_)
            | Remedy::EnterAgain
            | Remedy::EnterAgainOrStartOver
            | Remedy::FixKeyring
            | Remedy::MakeRoom
            | Remedy::DecideAboutKeys
    )
}

impl Runner {
    pub(super) fn handle(&mut self, id: RequestId, request: Request) {
        // A request can arrive before the start was looked at.
        if self.status() == Status::Starting {
            self.perform(Wake::Run);
        }
        let outcome = match request {
            Request::SyncNow => {
                self.naming.try_again();
                self.view.seen_at = None;
                self.flows_due = true;
                self.schedule.asked(self.clock.now());
                Ok(())
            }
            Request::Create {
                server,
                email,
                invite,
                name,
            } => self.create(id, &server, &email, &invite, &name),
            Request::Join { server, name } => self.join(id, &server, &name),
            Request::Approve { code } => self.approve(id, &code),
            Request::Recover {
                server,
                email,
                words,
                name,
            } => self.recover(id, &server, &email, &words, &name),
            Request::Revoke { device } => self.revoke(id, device),
            Request::TurnOff { delete_local } => self.turn_off(delete_local),
            Request::ChangeWords {
                words,
                seen_by_others,
            } => self.change_words(id, &words, seen_by_others),
            Request::Preview => self.preview(id),
            Request::SetKind { kind, choice } => self.set_kind(kind, choice),
            Request::NoticeShown(notice) => self.notice_shown(&notice),
            Request::Step(flow, step) => self.step(flow, step),
            Request::Cancel(flow) => self.cancel(flow),
            Request::Continue(kind) => self.go_on(id, kind),
            Request::Discard(kind) => self.discard(kind),
        };
        let answer = outcome.err().unwrap_or(Answer::Done);
        (self.config.events)(SyncEvent::Answer(id, answer));
    }

    /// Ends the open flow, if there is one, for a reason no request gives.
    pub(in crate::sync::worker::run) fn end_flow(&mut self, reason: Reason) {
        if let Some(open) = self.flow.take() {
            self.schedule.poll_join(None);
            self.show(open.id, FlowStep::Ended(reason));
            self.show(open.id, FlowStep::Closed);
        }
    }

    fn notice_shown(&mut self, notice: &Notice) -> Outcome {
        let store = self.stores()?;
        let saved = FlowStore::load(&store).map_err(|error| self.store_failed(error))?;
        // A device in no account has no server to make a host for.
        let shown = match saved.origin().filter(|_| saved.member().is_some()) {
            Some(origin) => self
                .host(&store, origin)
                .map_err(|fault| self.answer_fault(fault))?
                .notice_shown(notice),
            None => flow::notice_shown(&store, notice),
        };
        self.look_again();

        shown.map_err(|error| self.flow_failed(&error))
    }

    pub(super) fn enrolling(&self) -> bool {
        self.flow.as_ref().is_some_and(|flow| flow.at.enrols())
    }

    /// Whether the open flow is an approval, whose saved state is its own.
    pub(super) fn approving(&self) -> bool {
        self.flow
            .as_ref()
            .is_some_and(|flow| matches!(flow.at, At::Adding { .. } | At::Added))
    }

    /// Opens the account, if it is not, so that a request of the person is
    /// tried at once.
    pub(super) fn account_again(&mut self) -> Outcome {
        if self.account.is_none() {
            self.flows_due = true;
            self.perform(Wake::Run);
        }
        match self.account {
            Some(_) => Ok(()),
            None => Err(match self.status() {
                Status::Off | Status::Revoked(_) => refused(Refused::NoAccount),
                Status::OtherProcess => refused(Refused::OtherProcess),
                status => failed(Reason::from(status)),
            }),
        }
    }

    /// For a request that is about an account and no flow yet.
    pub(super) fn ready_account(&mut self) -> Outcome {
        self.no_flow_is_open()?;
        self.account_again()
    }

    pub(super) fn show(&self, flow: RequestId, step: FlowStep) {
        (self.config.events)(SyncEvent::Flow(flow, step));
    }

    fn no_flow_is_open(&self) -> Outcome {
        match self.flow {
            Some(_) => Err(refused(Refused::FlowOpen)),
            None => Ok(()),
        }
    }

    /// Keeps the flow where it now is, or ends it and looks at what it left.
    fn keep(&mut self, id: RequestId, at: Option<At>) {
        match at {
            Some(at) => self.flow = Some(OpenFlow { id, at }),
            None => {
                self.schedule.poll_join(None);
                self.show(id, FlowStep::Closed);
                self.look_again();
            }
        }
    }

    /// Everything is asked again at once, as after a request for a sync.
    pub(super) fn look_again(&mut self) {
        self.view.seen_at = None;
        self.flows_due = true;
        self.schedule.asked(self.clock.now());
    }

    /// Opens a flow that makes this device part of an account. One that did not
    /// start releases what was taken for it.
    pub(super) fn open_enrolment(
        &mut self,
        id: RequestId,
        start: impl FnOnce(&mut Self) -> Result<Advanced, Answer>,
    ) -> Outcome {
        match start(self) {
            Ok((at, outcome)) => {
                self.keep(id, at);
                outcome
            }
            Err(answer) => {
                if self.flow.is_none() {
                    self.look_again();
                }
                Err(answer)
            }
        }
    }

    /// The name the person typed for this device, which is written once the
    /// account is there.
    pub(super) fn typed_name(&mut self, name: &str) -> Result<DeviceName, Answer> {
        let name = DeviceName::new(name).map_err(|_| failed(Reason::DeviceName))?;
        self.naming.typed(name.clone());

        Ok(name)
    }

    /// The stores for a flow that makes this device part of an account.
    pub(super) fn vacant_store(&mut self) -> Result<SyncStore, Answer> {
        self.no_flow_is_open()?;
        let store = self.stores()?;
        let saved = FlowStore::load(&store).map_err(|error| self.store_failed(error))?;
        if saved.member().is_some() {
            self.look_again();
            return Err(refused(Refused::AccountExists));
        }
        if let Some(kind) = self.unfinished().first() {
            return Err(refused(Refused::Unfinished(*kind)));
        }

        Ok(store)
    }

    /// The stores, with the lock.
    pub(super) fn stores(&mut self) -> Result<SyncStore, Answer> {
        self.open().map_err(|fault| self.answer_fault(fault))?;
        match self.lock() {
            Ok(Some(store)) => Ok(store),
            Ok(None) => Err(refused(Refused::OtherProcess)),
            Err(fault) => Err(self.answer_fault(fault)),
        }
    }

    fn unfinished(&self) -> Vec<FlowKind> {
        let shared = self.shared.lock().unwrap_or_else(|held| held.into_inner());

        shared.unfinished.clone()
    }

    pub(super) fn answer_fault(&self, fault: Fault) -> Answer {
        log::warn!("sync: {}", fault.detail);

        failed(Reason::from(fault.failure))
    }

    pub(super) fn store_failed(&mut self, error: StoreError) -> Answer {
        self.flow_failed(&error.into())
    }

    /// What a request answers with when the client failed, after doing what
    /// the error asks of the worker itself.
    pub(super) fn flow_failed(&mut self, error: &FlowError) -> Answer {
        log::warn!("sync: {error}");
        match error {
            // The replica is behind its store.
            FlowError::Store(StoreError::Changed)
            | FlowError::Pull(PullError::Store(StoreError::Changed))
            | FlowError::Open(OpenError::Store(StoreError::Changed)) => self.account = None,
            FlowError::Revoked => {
                self.fail(Fault::from(FlowError::Revoked));
            }
            _ => {}
        }

        match error {
            FlowError::ApprovalPending => refused(Refused::Unfinished(FlowKind::Approval)),
            FlowError::ChangePending => refused(Refused::Unfinished(FlowKind::ChangingWords)),
            FlowError::RevocationPending => refused(Refused::Unfinished(FlowKind::Revocation)),
            FlowError::RotationPending => refused(Refused::Unfinished(FlowKind::Rotation)),
            error => failed(Reason::from(error)),
        }
    }

    fn step(&mut self, id: RequestId, step: Step) -> Outcome {
        let Some(open) = self.flow.take_if(|flow| flow.id == id) else {
            return Err(refused(Refused::NotNow));
        };
        let (at, outcome) = match (open.at, step) {
            (At::CreateShown(shown), Step::WordsWritten) => self.words_written(id, shown),
            (At::CreateAsked(check), Step::AskedWords(words)) => {
                self.words_answered(id, check, &words)
            }
            (At::Creating(creating), Step::Details { email, invite }) => {
                self.create_with(id, creating, Some((email, invite)))
            }
            (At::Creating(creating), Step::TryAgain) => self.create_with(id, creating, None),
            (At::JoinSending(request), Step::TryAgain) => self.send_join(id, request),
            (At::JoinComparing(reply), Step::CodesMatch) => {
                self.finish_join(id, Box::new(reply.codes_match()))
            }
            (At::JoinComparing(reply), Step::CodesDiffer) => (None, self.drop_reply(*reply)),
            (At::Joining(finishing), Step::TryAgain) => self.finish_join(id, finishing),
            (At::Comparing(compare), Step::CodesMatch) => self.codes_match(id, *compare),
            (At::Comparing(compare), Step::CodesDiffer) => (None, self.codes_differ(*compare)),
            (At::Adding { adding, name }, Step::TryAgain) => self.add_device(id, adding, name),
            (At::Recovering(recovering), Step::TryAgain) => self.run_recovery(id, recovering),
            (At::Recovering(recovering), Step::Words(words)) => {
                self.recovery_words(id, recovering, &words)
            }
            (At::Asking(asking), Step::Revoke { wipe, also }) => {
                self.decide_revocation(id, *asking, wipe, also)
            }
            (At::Revoking { revoking, rest, .. }, Step::TryAgain) => {
                self.run_revocation(id, revoking, rest, None)
            }
            (
                At::Revoking {
                    mut revoking,
                    rest,
                    shown,
                    reloaded,
                },
                Step::GiveUpKeys,
            ) => {
                revoking.give_up();
                // What was read again gives them up once it has found them.
                self.run_revocation(id, revoking, rest, shown.filter(|_| reloaded))
            }
            (At::ChangeKeys(lose), Step::GiveUpKeys) => self.give_up_before_the_words(id, *lose),
            (At::ChangeShown(shown), Step::WordsWritten) => self.new_words_written(id, shown),
            (At::ChangeAsked(check), Step::AskedWords(words)) => {
                self.new_words_answered(id, check, &words)
            }
            (At::Changing(changing), Step::TryAgain) => self.run_change(id, changing),
            (At::Changing(mut changing), Step::GiveUpKeys) => {
                changing.give_up();
                self.run_change(id, changing)
            }
            (At::Preview { preview, backup }, Step::Accept) => self.accept(id, preview, backup),
            (at, _) => (Some(at), Err(refused(Refused::NotNow))),
        };
        self.keep(id, at);

        outcome
    }

    /// The dialog was closed. What was made and can go on stays, unfinished.
    fn cancel(&mut self, id: RequestId) -> Outcome {
        let Some(open) = self.flow.take_if(|flow| flow.id == id) else {
            return Err(refused(Refused::NotNow));
        };
        let outcome = match open.at {
            At::Revoking {
                revoking,
                rest,
                shown,
                ..
            } => {
                let (at, outcome) = self.cancel_revocation(revoking, rest, shown);
                self.keep(id, at);
                return outcome;
            }
            At::CreateShown(_) | At::CreateAsked(_) => Ok(()),
            At::Creating(creating) => self.drop_creation(*creating),
            At::JoinSending(request) | At::JoinWaiting(request) => self.drop_request(*request),
            At::JoinComparing(reply) => self.drop_reply(*reply),
            // Kept, if anything was saved: it can still go on.
            At::Joining(_) | At::Comparing(_) | At::Adding { .. } => Ok(()),
            At::Added => self.close_approval().map(drop),
            At::Recovering(recovering) => self.drop_recovery(*recovering),
            At::Asking(_) | At::Preview { .. } => Ok(()),
            // A change that was signed stays saved, and is listed.
            At::ChangeKeys(_) | At::ChangeShown(_) | At::ChangeAsked(_) | At::Changing(_) => Ok(()),
        };
        self.keep(id, None);

        outcome
    }

    fn go_on(&mut self, id: RequestId, kind: FlowKind) -> Outcome {
        self.no_flow_is_open()?;
        match kind {
            FlowKind::Creating => self.continue_creation(id),
            FlowKind::Joining => self.continue_join(id),
            FlowKind::Recovering => self.continue_recovery(id),
            FlowKind::Revocation => self.continue_revocation(id),
            FlowKind::ChangingWords => self.continue_change(id),
            _ => Err(refused(Refused::NotNow)),
        }
    }

    fn discard(&mut self, kind: FlowKind) -> Outcome {
        self.no_flow_is_open()?;
        let outcome = match kind {
            FlowKind::Creating => self.discard_creation(),
            FlowKind::Joining => self.discard_join(),
            FlowKind::Recovering => self.discard_recovery(),
            FlowKind::Revocation => self.discard_revocation(),
            FlowKind::Approval => self.discard_approval(),
            _ => return Err(refused(Refused::NotNow)),
        };
        self.look_again();

        outcome
    }
}
