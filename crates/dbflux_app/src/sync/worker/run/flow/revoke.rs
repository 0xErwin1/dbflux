//! Another device is revoked, and after it those the person chose.

use dbflux_sync_client::{
    FlowError,
    flow::{
        LostKey,
        revoke::{self, Asking, Pending, Revoking},
    },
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
        let this = self
            .account
            .as_ref()
            .map(|account| account.member.device_id);
        // Only what the question showed can be decided with it.
        let shown = &asking.left().added;
        if also
            .iter()
            .any(|device| Some(*device) == this || !shown.contains(device))
        {
            let asking = Some(At::Asking(Box::new(asking)));
            return (asking, Err(refused(Refused::NotNow)));
        }
        match asking.revoke_then(wipe, also) {
            Ok(revoking) => self.run_revocation(id, Box::new(revoking), None),
            Err(error) => (None, Err(self.flow_failed(&error))),
        }
    }

    /// Runs `revoking` and then the devices that the decision has after it,
    /// each saved by the end of the one before. `consented` are the keys the
    /// person gave up, if this value may still have to find them.
    pub(super) fn run_revocation(
        &mut self,
        id: RequestId,
        mut revoking: Box<Revoking>,
        mut consented: Option<Vec<LostKey>>,
    ) -> Advanced {
        let kept = |revoking, shown| Some(At::Revoking { revoking, shown });
        let mut revoked = false;
        loop {
            if let Err(answer) = self.account_again() {
                return (kept(revoking, consented), Err(answer));
            }
            let Some(account) = &mut self.account else {
                let answer = failed(Reason::TryAgain);
                return (kept(revoking, consented), Err(answer));
            };
            let host = account.host.clone();

            match revoking.run(&mut account.replica, &mut account.session) {
                // What the save that ended it left to be told.
                Ok(_) => {
                    // What was given up was for that device alone.
                    consented = None;
                    revoked = true;
                    self.tell_saved_notices();
                    self.tell_view(false);
                }
                Err(error) => {
                    let shown = match &error {
                        FlowError::KeysNotHeld(keys) => Some(keys.clone()),
                        _ => None,
                    };
                    let given_up = consented
                        .take()
                        .zip(shown.as_ref())
                        .is_some_and(|(before, now)| same_keys(&before, now));
                    if given_up {
                        revoking.give_up();
                        continue;
                    }
                    let answer = self.flow_failed(&error);
                    if is_over(&error) {
                        return (None, Err(answer));
                    }
                    let step = shown
                        .as_ref()
                        .map_or(FlowStep::Working, |keys| FlowStep::LoseKeys(keys.len()));
                    self.show(id, step);
                    // What the devices before this one left due does not wait
                    // for the dialog.
                    if revoked {
                        self.look_again();
                    }
                    return (kept(revoking, shown), Err(answer));
                }
            }

            match revoke::resumed(host) {
                Ok(Pending::Revocation(next)) => revoking = next,
                Ok(Pending::Nothing | Pending::Running) => return (None, Ok(())),
                Err(error) => return (None, Err(self.flow_failed(&error))),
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
        shown: Option<Vec<LostKey>>,
    ) -> Advanced {
        let kept = |revoking, shown| Some(At::Revoking { revoking, shown });
        if let Err(answer) = self.account_again() {
            return (kept(revoking, shown), Err(answer));
        }
        let Some(account) = &self.account else {
            return (kept(revoking, shown), Err(failed(Reason::TryAgain)));
        };
        let host = account.host.clone();

        match self.close_revocation(*revoking) {
            Ok(true) => (None, Ok(())),
            Ok(false) => (None, Err(failed(Reason::StillRevoking))),
            // It used the value up; what is saved gives it again.
            Err(answer) => match revoke::resumed(host) {
                Ok(Pending::Revocation(revoking)) => (kept(revoking, shown), Err(answer)),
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
        let (at, outcome) = self.run_revocation(id, revoking, None);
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

fn same_keys(one: &[LostKey], other: &[LostKey]) -> bool {
    one.len() == other.len() && one.iter().all(|key| other.contains(key))
}
