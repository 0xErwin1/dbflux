//! This device is added with the 24 words.

use dbflux_sync_client::flow::{
    Resumed,
    recover::{self, Recovering},
};

use super::{Advanced, At, Outcome, is_over, refused};
use crate::sync::worker::{
    answer::Refused,
    request::{RequestId, Secret},
    run::Runner,
    state::FlowStep,
};

impl Runner {
    pub(super) fn recover(
        &mut self,
        id: RequestId,
        server: &str,
        email: &Secret,
        words: &Secret,
        name: &str,
    ) -> Outcome {
        self.open_enrolment(id, |runner| {
            let host = runner.new_host(server)?;
            let host = host.with_device_name(runner.typed_name(name)?);
            let recovering = recover::start(host, email.expose(), words.expose())
                .map_err(|error| runner.flow_failed(&error))?;

            Ok(runner.run_recovery(id, Box::new(recovering)))
        })
    }

    pub(super) fn run_recovery(
        &mut self,
        id: RequestId,
        mut recovering: Box<Recovering>,
    ) -> Advanced {
        let store = match self.stores() {
            Ok(store) => store,
            Err(answer) => return (Some(At::Recovering(recovering)), Err(answer)),
        };

        match recovering.run(&store) {
            // What it could not open is told as a saved notice.
            Ok(_) => (None, Ok(())),
            Err(error) => {
                let answer = self.flow_failed(&error);
                if is_over(&error) {
                    return (None, Err(answer));
                }
                self.show(id, FlowStep::Working);
                (Some(At::Recovering(recovering)), Err(answer))
            }
        }
    }

    pub(super) fn recovery_words(
        &mut self,
        id: RequestId,
        mut recovering: Box<Recovering>,
        words: &Secret,
    ) -> Advanced {
        match recovering.give_phrase(words.expose()) {
            Ok(()) => self.run_recovery(id, recovering),
            Err(error) => {
                let answer = self.flow_failed(&error);
                (Some(At::Recovering(recovering)), Err(answer))
            }
        }
    }

    /// Drops a recovery that added nothing. One that may have is kept, so that
    /// the person decides.
    pub(super) fn drop_recovery(&mut self, recovering: Recovering) -> Outcome {
        if recovering.may_be_added() {
            return Ok(());
        }
        let store = self.stores()?;

        recovering
            .abandon(&store)
            .map(drop)
            .map_err(|error| self.flow_failed(&error))
    }

    fn resumed_recovery(&mut self) -> Result<Box<Recovering>, super::Answer> {
        match self.resumed()? {
            Resumed::Recover(recovering) => Ok(recovering),
            _ => Err(refused(Refused::NotNow)),
        }
    }

    pub(super) fn continue_recovery(&mut self, id: RequestId) -> Outcome {
        let recovering = self.resumed_recovery()?;
        let (at, outcome) = match recovering.needs_phrase() {
            true => {
                self.show(id, FlowStep::NeedsWords);
                (Some(At::Recovering(recovering)), Ok(()))
            }
            false => self.run_recovery(id, recovering),
        };
        self.keep(id, at);

        outcome
    }

    pub(super) fn discard_recovery(&mut self) -> Outcome {
        let recovering = self.resumed_recovery()?;
        let store = self.stores()?;

        recovering
            .abandon(&store)
            .map(drop)
            .map_err(|error| self.flow_failed(&error))
    }
}
