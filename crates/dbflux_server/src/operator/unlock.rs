//! Unlocking the encrypted secret store with the operator's passphrase
//! (C9').

use dbflux_ipc::daemon_socket::SecretValue;
use dbflux_ipc::daemon_socket::error_code;

use super::{ChannelError, OperatorServer, audit, lock_or_recover};
use crate::store::{Passphrase, StoreError, StoreStatus};

impl OperatorServer {
    /// Unlocks the encrypted secret store with the operator's passphrase
    /// (C9'). A wrong passphrase is refused and counted; the count is what the
    /// audit row and the response carry.
    pub(super) async fn unlock_store(
        &self,
        uid: u32,
        passphrase: SecretValue,
    ) -> Result<(), ChannelError> {
        // One unlock at a time: the status check, the unlock and the
        // accounting below are one transition, and a concurrent attempt
        // recording against a stale `Locked` would recreate a cleared
        // failure count or refuse a store that just became usable.
        let _gate = self.unlock_gate.lock().await;
        match self.store.status() {
            StoreStatus::MissingFile => {
                return Err(ChannelError::new(
                    error_code::STORE_NOT_INITIALIZED,
                    "no secret store exists on this daemon; run dbflux-server store init first",
                ));
            }
            StoreStatus::Unlocked => return Ok(()),
            StoreStatus::Locked => {}
        }

        let store = self.store.clone();
        let bytes = passphrase.expose().as_bytes().to_vec();
        let result = tokio::task::spawn_blocking(move || store.unlock(&Passphrase::new(bytes)))
            .await
            .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?;

        match result {
            Ok(()) => {
                lock_or_recover(&self.unlock_failures).remove(&uid);
                audit::write(
                    &self.state,
                    audit::unlock_event(uid, self.store.path()),
                    "unable to record the operator unlock",
                )
                .await;
                Ok(())
            }
            Err(StoreError::WrongPassphrase) => {
                let count = {
                    let mut failures = lock_or_recover(&self.unlock_failures);
                    let count = failures.entry(uid).or_insert(0);
                    *count += 1;
                    *count
                };
                audit::write(
                    &self.state,
                    audit::unlock_refused_event(uid, self.store.path(), count),
                    "unable to record the refused operator unlock",
                )
                .await;
                Err(ChannelError::new(
                    error_code::WRONG_PASSPHRASE,
                    format!(
                        "the passphrase is wrong (refusal {count} in a row); the store stays \
                         locked"
                    ),
                ))
            }
            Err(error) => Err(ChannelError::new(error_code::INTERNAL, error.to_string())),
        }
    }
}
