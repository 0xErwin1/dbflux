//! Sync is turned off on this device.

use dbflux_sync_client::{CopyStore, FlowStore, flow::leave};
use dbflux_sync_protocol::SpaceId;

use super::{Outcome, failed, refused};
use crate::sync::worker::{
    answer::{Reason, Refused},
    run::{Runner, leave::Doomed},
    state::{Status, StoppedReason},
};

impl Runner {
    pub(super) fn turn_off(&mut self, delete_local: bool, without_server: bool) -> Outcome {
        let (leaving, space_id) = match without_server {
            // Nothing that is open keeps a person's own items read-only.
            true => {
                let forgotten = self.forget()?;
                self.close_dialog();
                forgotten
            }
            false => {
                self.no_flow_is_open()?;
                self.pass_keys_on()?
            }
        };
        let store = self.stores()?;

        let doomed = match delete_local {
            true => self
                .doomed(true)
                .map_err(|fault| self.answer_fault(fault))?,
            false => Doomed::default(),
        };
        self.stop_tracking(&space_id, doomed)
            .map_err(|error| self.answer_fault(error.into()))?;
        if delete_local {
            self.erase_deleted();
        }
        let finished = leaving
            .finish(&store)
            .map_err(|error| self.flow_failed(&error));
        self.account = None;
        // Finishes deleting, if that was cut.
        self.look_again();

        finished
    }

    /// The orderly way, or without the server when the keys are gone, as
    /// nothing else can be done then. The person can also choose the latter.
    fn pass_keys_on(&mut self) -> Result<(leave::Leaving, SpaceId), super::Answer> {
        match self.account_again() {
            Ok(()) => {
                let Some(account) = &mut self.account else {
                    return Err(failed(Reason::TryAgain));
                };
                let leaving = leave::turn_off(
                    account.host.clone(),
                    &mut account.replica,
                    &mut account.session,
                );
                let space_id = account.space_id;

                leaving
                    .map(|leaving| (leaving, space_id))
                    .map_err(|error| self.flow_failed(&error))
            }
            Err(answer) if answer == failed(Reason::Stopped(StoppedReason::KeysGone)) => {
                self.forget()
            }
            Err(answer) => Err(answer),
        }
    }

    fn forget(&mut self) -> Result<(leave::Leaving, SpaceId), super::Answer> {
        // Nothing of sync is made for whoever has none.
        if matches!(self.status(), Status::Off | Status::Revoked(_)) {
            return Err(refused(Refused::NoAccount));
        }
        let store = self.stores()?;
        let saved = FlowStore::load(&store).map_err(|error| self.store_failed(error))?;
        let origin = saved
            .origin()
            .filter(|_| saved.member().is_some())
            .cloned()
            .ok_or_else(|| refused(Refused::NoAccount))?;
        let host = self
            .host(&store, &origin)
            .map_err(|fault| self.answer_fault(fault))?;
        let space_id = match &self.account {
            Some(account) => account.space_id,
            None => CopyStore::load(&store)
                .map_err(|error| self.store_failed(error))?
                .spaces
                .into_keys()
                .next()
                .ok_or_else(|| failed(Reason::Stopped(StoppedReason::BadData)))?,
        };

        leave::forget(host, &store)
            .map(|leaving| (leaving, space_id))
            .map_err(|error| self.flow_failed(&error))
    }
}
