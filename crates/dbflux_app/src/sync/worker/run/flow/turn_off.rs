//! Sync is turned off on this device.

use dbflux_sync_client::{FlowStore, flow::leave};

use super::{Outcome, failed, refused};
use crate::sync::worker::{
    answer::{Reason, Refused},
    run::{Runner, leave::Doomed},
    state::{Status, StoppedReason},
};

impl Runner {
    pub(super) fn turn_off(&mut self, delete_local: bool, without_server: bool) -> Outcome {
        let leaving = match without_server {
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
        self.stop_tracking(doomed)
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
    fn pass_keys_on(&mut self) -> Result<leave::Leaving, super::Answer> {
        match self.account_again() {
            Ok(()) => {
                let Some(account) = &mut self.account else {
                    return Err(failed(Reason::TryAgain));
                };
                leave::turn_off(
                    account.host.clone(),
                    &mut account.replica,
                    &mut account.session,
                )
                .map_err(|error| self.flow_failed(&error))
            }
            Err(answer) if answer == failed(Reason::Stopped(StoppedReason::KeysGone)) => {
                self.forget()
            }
            Err(answer) => Err(answer),
        }
    }

    fn forget(&mut self) -> Result<leave::Leaving, super::Answer> {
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
        leave::forget(host, &store).map_err(|error| self.flow_failed(&error))
    }
}
