//! This device joins an account that another one approves.

use std::time::{Instant, SystemTime};

use dbflux_sync_client::flow::{
    Resumed,
    join::{self, CODE_LIFETIME, CompareReply, Finishing, JoinRequest, POLL_EVERY, Poll},
};

use super::{Advanced, At, Outcome, is_over, refused};
use crate::sync::worker::{
    answer::{Reason, Refused},
    request::{RequestId, Secret},
    run::{Runner, names::this_system},
    state::FlowStep,
};

impl Runner {
    pub(super) fn join(&mut self, id: RequestId, server: &str, name: &str) -> Outcome {
        self.open_enrolment(id, |runner| {
            let host = runner.new_host(server)?;
            let name = runner.typed_name(name)?;
            let store = runner.stores()?;
            let now = runner.clock.now();
            let host = host.with_device_name(name.clone());
            let request = join::start(host, name, this_system(), now, &store)
                .map_err(|error| runner.flow_failed(&error))?;

            Ok(runner.send_join(id, Box::new(request), now))
        })
    }

    /// `made` is when the request was made, from when its code lives.
    pub(super) fn send_join(
        &mut self,
        id: RequestId,
        mut request: Box<JoinRequest>,
        made: Instant,
    ) -> Advanced {
        let now = self.clock.now();
        if let Err(error) = request.send(now) {
            let answer = self.flow_failed(&error);
            if is_over(&error) {
                return (None, self.drop_request(*request).and(Err(answer)));
            }
            self.show(id, FlowStep::Working);
            return (Some(At::JoinSending { request, made }), Err(answer));
        }
        let Some((code, check)) = request.codes() else {
            return (
                Some(At::JoinSending { request, made }),
                Err(refused(Refused::NotNow)),
            );
        };
        self.show(
            id,
            FlowStep::JoinCode {
                code: code.into(),
                check: Secret::new(check.to_string()),
                // Read again: the request took a while.
                until: SystemTime::now()
                    + CODE_LIFETIME
                        .saturating_sub(self.clock.now().saturating_duration_since(made)),
            },
        );
        self.schedule.poll_join(Some(now + POLL_EVERY));

        (Some(At::JoinWaiting(request)), Ok(()))
    }

    /// Asks for the reply of the join that waits, if one does.
    pub(in crate::sync::worker::run) fn poll_join(&mut self) {
        self.schedule.poll_join(None);
        let Some(open) = self.flow.take() else {
            return;
        };
        let At::JoinWaiting(mut request) = open.at else {
            self.flow = Some(open);
            return;
        };
        let id = open.id;
        let now = self.clock.now();

        let at = match request.poll(now) {
            Ok(Poll::Waiting {
                retry_in,
                expires_in,
            }) => {
                self.schedule
                    .poll_join(Some(now + retry_in.min(expires_in)));
                Some(At::JoinWaiting(request))
            }
            Ok(Poll::Answered(reply)) => {
                let check = Secret::new(reply.check_code().to_string());
                self.show(id, FlowStep::JoinCompare { check });
                Some(At::JoinComparing(reply))
            }
            Err(error) if !is_over(&error) => {
                log::warn!("sync: the reply could not be asked for: {error}");
                self.schedule.poll_join(Some(now + POLL_EVERY));
                Some(At::JoinWaiting(request))
            }
            Err(error) => {
                log::warn!("sync: {error}");
                if let Err(answer) = self.discard_request(*request) {
                    log::warn!("sync: the join could not be dropped: {answer:?}");
                }
                self.show(id, FlowStep::Ended(Reason::from(&error)));
                None
            }
        };
        self.keep(id, at);
    }

    pub(super) fn drop_request(&mut self, request: JoinRequest) -> Outcome {
        let store = self.stores()?;

        request
            .cancel(&store)
            .map(drop)
            .map_err(|error| self.flow_failed(&error))
    }

    /// Drops a join that ended by itself, with no notice: it may have been
    /// approved while this device was offline, and then the account lists it.
    fn discard_request(&mut self, request: JoinRequest) -> Outcome {
        let store = self.stores()?;

        request
            .discard(&store)
            .map(drop)
            .map_err(|error| self.flow_failed(&error))
    }

    /// The codes differ, or the person stops after seeing them.
    pub(super) fn drop_reply(&mut self, reply: CompareReply) -> Outcome {
        let store = self.stores()?;

        reply
            .codes_differ(&store)
            .map_err(|error| self.flow_failed(&error))
    }

    pub(super) fn finish_join(&mut self, id: RequestId, mut finishing: Box<Finishing>) -> Advanced {
        let store = match self.stores() {
            Ok(store) => store,
            Err(answer) => return (Some(At::Joining(finishing)), Err(answer)),
        };

        match finishing.run(&store) {
            Ok(_) => (None, Ok(())),
            Err(error) => {
                let answer = self.flow_failed(&error);
                if is_over(&error) {
                    return (None, Err(answer));
                }
                self.show(id, FlowStep::Working);
                (Some(At::Joining(finishing)), Err(answer))
            }
        }
    }

    fn resumed_join(&mut self) -> Result<Box<Finishing>, super::Answer> {
        match self.resumed()? {
            Resumed::Join(finishing) => Ok(finishing),
            _ => Err(refused(Refused::NotNow)),
        }
    }

    pub(super) fn continue_join(&mut self, id: RequestId) -> Outcome {
        let finishing = self.resumed_join()?;
        let (at, outcome) = self.finish_join(id, finishing);
        self.keep(id, at);

        outcome
    }

    pub(super) fn discard_join(&mut self) -> Outcome {
        let finishing = self.resumed_join()?;
        let store = self.stores()?;

        finishing
            .cancel(&store)
            .map_err(|error| self.flow_failed(&error))
    }
}
