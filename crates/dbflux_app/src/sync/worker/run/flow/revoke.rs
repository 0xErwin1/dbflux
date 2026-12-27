//! Another device is revoked, and after it those the person chose.

use dbflux_sync_client::{
    FlowError,
    flow::revoke::{self, Asking, Pending, Revoking},
};
use dbflux_sync_protocol::DeviceId;

use super::{Advanced, Answer, At, Outcome, failed, is_over, refused};
use crate::sync::worker::{
    answer::{Reason, Refused},
    request::RequestId,
    run::Runner,
    state::FlowStep,
};

impl Runner {
    pub(super) fn revoke(&mut self, id: RequestId, target: DeviceId) -> Outcome {
        self.ready_account()?;
        let asking = self.start_revocation(target)?;
        let this = self
            .account
            .as_ref()
            .map(|account| account.member.device_id);
        let left = asking.left();
        self.show(
            id,
            FlowStep::Revoking {
                added: left
                    .added
                    .iter()
                    .copied()
                    .filter(|device| Some(*device) != this)
                    .collect(),
                set_words: left.set_words,
            },
        );
        self.keep(id, Some(At::Asking(Box::new(asking))));

        Ok(())
    }

    fn start_revocation(&mut self, target: DeviceId) -> Result<Asking, Answer> {
        let Some(account) = &mut self.account else {
            return Err(failed(Reason::TryAgain));
        };

        revoke::start(
            account.host.clone(),
            target,
            &mut account.replica,
            &mut account.session,
        )
        .map_err(|error| match error {
            FlowError::OwnDevice => refused(Refused::NotNow),
            error => self.flow_failed(&error),
        })
    }

    pub(super) fn decide_revocation(
        &mut self,
        id: RequestId,
        asking: Asking,
        wipe: bool,
        also: Vec<DeviceId>,
    ) -> Advanced {
        match asking.revoke(wipe) {
            Ok(revoking) => self.run_revocation(id, Box::new(revoking), also, None),
            Err(error) => (None, Err(self.flow_failed(&error))),
        }
    }

    /// Runs `revoking` and then revokes `rest`, one at a time.
    pub(super) fn run_revocation(
        &mut self,
        id: RequestId,
        mut revoking: Box<Revoking>,
        mut rest: Vec<DeviceId>,
        mut consented: Option<usize>,
    ) -> Advanced {
        let kept = |revoking, rest, shown| {
            Some(At::Revoking {
                revoking,
                rest,
                shown,
                reloaded: false,
            })
        };
        loop {
            if let Err(answer) = self.account_again() {
                return (kept(revoking, rest, consented), Err(answer));
            }
            let Some(account) = &mut self.account else {
                let answer = failed(Reason::TryAgain);
                return (kept(revoking, rest, consented), Err(answer));
            };

            if let Err(error) = revoking.run(&mut account.replica, &mut account.session) {
                let shown = match &error {
                    FlowError::KeysNotHeld(keys) => Some(keys.len()),
                    _ => None,
                };
                if shown.is_some() && shown == consented.take() {
                    revoking.give_up();
                    continue;
                }
                let answer = self.flow_failed(&error);
                if is_over(&error) {
                    return (None, Err(answer));
                }
                self.show(id, shown.map_or(FlowStep::Working, FlowStep::LoseKeys));
                return (kept(revoking, rest, shown), Err(answer));
            }

            if rest.is_empty() {
                return (None, Ok(()));
            }
            let target = rest.remove(0);
            let next = self.start_revocation(target).and_then(|asking| {
                asking
                    .revoke(revoking.wipe())
                    .map_err(|error| self.flow_failed(&error))
            });
            match next {
                Ok(next) => *revoking = next,
                Err(answer) => return (None, Err(answer)),
            }
        }
    }

    /// Takes the decision back, unless what was sent may still be stored: it
    /// then stays unfinished.
    pub(super) fn close_revocation(&mut self, revoking: Revoking) -> Result<bool, Answer> {
        self.account_again()?;
        let Some(account) = &mut self.account else {
            return Err(failed(Reason::TryAgain));
        };

        revoking
            .close(&mut account.replica, &mut account.session)
            .map_err(|error| self.flow_failed(&error))
    }

    /// The dialog was closed. It stays open if the decision could not be taken
    /// back, as it would be carried out behind it.
    pub(super) fn cancel_revocation(
        &mut self,
        revoking: Box<Revoking>,
        rest: Vec<DeviceId>,
        shown: Option<usize>,
    ) -> Advanced {
        let kept = |revoking, rest, reloaded| {
            Some(At::Revoking {
                revoking,
                rest,
                shown,
                reloaded,
            })
        };
        if let Err(answer) = self.account_again() {
            return (kept(revoking, rest, false), Err(answer));
        }
        let Some(account) = &self.account else {
            return (kept(revoking, rest, false), Err(failed(Reason::TryAgain)));
        };
        let host = account.host.clone();

        match self.close_revocation(*revoking) {
            Ok(true) => (None, Ok(())),
            Ok(false) => (None, Err(failed(Reason::StillRevoking))),
            // It used the value up; what is saved gives it again.
            Err(answer) => match revoke::resumed(host) {
                Ok(Pending::Revocation(revoking)) => (kept(revoking, rest, true), Err(answer)),
                _ => (None, Err(answer)),
            },
        }
    }

    fn resumed_revocation(&mut self) -> Result<Box<Revoking>, Answer> {
        let Some(account) = &self.account else {
            return Err(failed(Reason::TryAgain));
        };
        let host = account.host.clone();

        match revoke::resumed(host).map_err(|error| self.flow_failed(&error))? {
            Pending::Revocation(revoking) => Ok(revoking),
            Pending::Nothing | Pending::Running => Err(refused(Refused::NotNow)),
        }
    }

    pub(super) fn continue_revocation(&mut self, id: RequestId) -> Outcome {
        self.account_again()?;
        let revoking = self.resumed_revocation()?;
        let (at, outcome) = self.run_revocation(id, revoking, Vec::new(), None);
        self.keep(id, at);

        outcome
    }

    pub(super) fn discard_revocation(&mut self) -> Outcome {
        self.account_again()?;
        let revoking = self.resumed_revocation()?;

        match self.close_revocation(*revoking)? {
            true => Ok(()),
            false => Err(failed(Reason::StillRevoking)),
        }
    }
}
