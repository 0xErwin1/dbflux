//! This device adds another one.

use dbflux_sync_client::flow::approve::{self, Adding, Approve, CompareRequest};

use super::{Advanced, At, Outcome, failed, is_over, refused};
use crate::sync::worker::{
    answer::{Reason, Refused},
    request::{RequestId, Secret},
    run::Runner,
    state::{FlowKind, FlowStep, SyncEvent},
};

impl Runner {
    pub(super) fn approve(&mut self, id: RequestId, code: &Secret) -> Outcome {
        self.ready_account()?;
        let Some(account) = &mut self.account else {
            return Err(refused(Refused::NoAccount));
        };
        let started = approve::start(account.host.clone(), &mut account.session, code.expose())
            .map_err(|error| {
                let answer = self.flow_failed(&error);
                // It may have ended the approval that was saved.
                self.look_again();
                answer
            })?;

        let (at, outcome) = match started {
            Approve::Compare(compare) => {
                self.show(
                    id,
                    FlowStep::Compare {
                        name: compare.name().as_str().to_owned(),
                        system: compare.system(),
                        check: Secret::new(compare.check_code().to_string()),
                    },
                );
                (Some(At::Comparing(Box::new(compare))), Ok(()))
            }
            Approve::Resend(adding) => self.add_device(id, Box::new(adding), None),
        };
        self.keep(id, at);

        outcome
    }

    pub(super) fn codes_match(&mut self, id: RequestId, compare: CompareRequest) -> Advanced {
        let name = compare.name().as_str().to_owned();

        self.add_device(id, Box::new(compare.codes_match()), Some(name))
    }

    pub(super) fn codes_differ(&mut self, compare: CompareRequest) -> Outcome {
        let added = compare
            .codes_differ()
            .map_err(|error| self.flow_failed(&error))?;
        self.may_be_in_account(added);

        Ok(())
    }

    pub(super) fn add_device(
        &mut self,
        id: RequestId,
        mut adding: Box<Adding>,
        name: Option<String>,
    ) -> Advanced {
        if let Err(answer) = self.account_again() {
            return (Some(At::Adding { adding, name }), Err(answer));
        }
        let Some(account) = &mut self.account else {
            return (
                Some(At::Adding { adding, name }),
                Err(failed(Reason::TryAgain)),
            );
        };

        match adding.run(&mut account.replica, &mut account.session) {
            Ok(added) => {
                if let Some(name) = name {
                    self.view.names.insert(added.device_id, name);
                }
                self.tell_view(true);
                // One that was cut and went on waits no longer.
                self.publish(|state| {
                    state.unfinished.retain(|kind| *kind != FlowKind::Approval);
                    state.unfinished_approval = None;
                });
                self.show(
                    id,
                    FlowStep::Added {
                        device: added.device_id,
                        check: Secret::new(added.check_code.to_string()),
                        unopened: added.unopened.len(),
                    },
                );
                (Some(At::Added), Ok(()))
            }
            Err(error) => {
                let answer = self.flow_failed(&error);
                if is_over(&error) {
                    return (None, Err(answer));
                }
                self.show(id, FlowStep::Working);
                (Some(At::Adding { adding, name }), Err(answer))
            }
        }
    }

    /// The person closed the new code, or the banner of an approval that was
    /// not finished. Gives the device it was about.
    pub(super) fn close_approval(
        &mut self,
    ) -> Result<Option<dbflux_sync_protocol::DeviceId>, super::Answer> {
        self.account_again()?;
        let Some(account) = &self.account else {
            return Err(failed(Reason::TryAgain));
        };
        let host = account.host.clone();

        approve::close(&host).map_err(|error| self.flow_failed(&error))
    }

    pub(super) fn discard_approval(&mut self) -> Outcome {
        let added = self.close_approval()?;
        if added.is_none() {
            return Err(refused(Refused::NotNow));
        }
        self.may_be_in_account(added);

        Ok(())
    }

    pub(super) fn may_be_in_account(&self, device: Option<dbflux_sync_protocol::DeviceId>) {
        if let Some(device) = device {
            (self.config.events)(SyncEvent::MayBeInAccount(device));
        }
    }
}
