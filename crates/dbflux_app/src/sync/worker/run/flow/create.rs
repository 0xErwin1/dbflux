//! A new account.

use dbflux_sync_client::{
    Host,
    flow::{
        Resumed,
        create::{self, CheckWords, Creating, ShowWords, WrongWords},
        resume,
    },
};
use dbflux_sync_protocol::Origin;

use super::{Advanced, At, Outcome, failed, is_over, refused};
use crate::sync::worker::{
    answer::{Reason, Refused},
    request::{RequestId, Secret},
    run::Runner,
    state::{FlowStep, Status},
};

impl Runner {
    /// The host of a flow that brings its server.
    pub(super) fn new_host(&mut self, server: &str) -> Result<Host, super::Answer> {
        let store = self.vacant_store()?;
        let origin = Origin::new(server.to_owned()).map_err(|_| failed(Reason::ServerAddress))?;

        let host = self
            .host(&store, &origin)
            .map_err(|fault| self.answer_fault(fault))?;
        host.check_keyring()
            .map_err(|error| self.flow_failed(&error))?;

        Ok(host)
    }

    pub(super) fn create(
        &mut self,
        id: RequestId,
        server: &str,
        email: &Secret,
        invite: &Secret,
        name: &str,
    ) -> Outcome {
        self.open_enrolment(id, |runner| {
            let host = runner.new_host(server)?;
            let host = host.with_device_name(runner.typed_name(name)?);
            let shown = create::start(host, email.expose(), invite.expose())
                .map_err(|error| runner.flow_failed(&error))?;

            Ok(runner.show_words(id, shown))
        })
    }

    fn show_words(&mut self, id: RequestId, shown: ShowWords<Creating>) -> Advanced {
        match shown.words() {
            Ok(words) => {
                self.show(id, FlowStep::Words(words.into()));
                (Some(At::CreateShown(shown)), Ok(()))
            }
            Err(error) => (None, Err(self.flow_failed(&error))),
        }
    }

    pub(super) fn words_written(&mut self, id: RequestId, shown: ShowWords<Creating>) -> Advanced {
        let check = shown.written();
        self.show(id, FlowStep::AskWords(check.positions()));

        (Some(At::CreateAsked(check)), Ok(()))
    }

    pub(super) fn words_answered(
        &mut self,
        id: RequestId,
        check: CheckWords<Creating>,
        words: &[Secret; 3],
    ) -> Advanced {
        match check.answer([words[0].expose(), words[1].expose(), words[2].expose()]) {
            Ok(creating) => self.create_with(id, Box::new(creating), None),
            Err(refusal) => {
                let WrongWords { wrong, check } = *refusal;
                (
                    Some(At::CreateAsked(check)),
                    Err(failed(Reason::WrongWords(wrong))),
                )
            }
        }
    }

    pub(super) fn create_with(
        &mut self,
        id: RequestId,
        mut creating: Box<Creating>,
        details: Option<(Secret, Secret)>,
    ) -> Advanced {
        if let Some((email, invite)) = details {
            creating.set_invite(email.expose(), invite.expose());
        }
        let store = match self.stores() {
            Ok(store) => store,
            Err(answer) => return (Some(At::Creating(creating)), Err(answer)),
        };

        // Until the first round ends, which says how it went.
        let before = self.status();
        self.set_status(Status::Syncing);
        match creating.run(&store) {
            Ok(_) => (None, Ok(())),
            Err(error) => {
                self.set_status(before);
                let answer = self.flow_failed(&error);
                if is_over(&error) {
                    return (None, Err(answer));
                }
                self.show(id, FlowStep::Working);
                (Some(At::Creating(creating)), Err(answer))
            }
        }
    }

    /// Drops a creation that left nothing on the server. One that may have is
    /// kept, so that the person decides.
    pub(super) fn drop_creation(&mut self, creating: Creating) -> Outcome {
        if creating.may_exist() {
            return Ok(());
        }
        let store = self.stores()?;
        creating
            .abandon(&store)
            .map(drop)
            .map_err(|error| self.flow_failed(&error))
    }

    fn resumed_creation(&mut self) -> Result<Box<Creating>, super::Answer> {
        match self.resumed()? {
            Resumed::Create(creating) => Ok(creating),
            _ => Err(refused(Refused::NotNow)),
        }
    }

    /// What was saved of a flow that makes this device part of an account.
    pub(super) fn resumed(&mut self) -> Result<Resumed, super::Answer> {
        let store = self.stores()?;
        let saved = dbflux_sync_client::FlowStore::load(&store)
            .map_err(|error| self.store_failed(error))?;
        // The start may not have read it, and the flow forgets it as it ends.
        if let Some(name) = saved.device_name() {
            self.naming.typed(name.clone());
        }
        let origin = saved
            .origin()
            .cloned()
            .ok_or_else(|| refused(Refused::NotNow))?;
        let host = self
            .host(&store, &origin)
            .map_err(|fault| self.answer_fault(fault))?;

        resume(host, &store).map_err(|error| self.flow_failed(&error))
    }

    pub(super) fn continue_creation(&mut self, id: RequestId) -> Outcome {
        let creating = self.resumed_creation()?;
        let (at, outcome) = self.create_with(id, creating, None);
        self.keep(id, at);

        outcome
    }

    pub(super) fn discard_creation(&mut self) -> Outcome {
        let creating = self.resumed_creation()?;
        let store = self.stores()?;

        creating
            .abandon(&store)
            .map(drop)
            .map_err(|error| self.flow_failed(&error))
    }
}
