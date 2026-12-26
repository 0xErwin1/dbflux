//! The keyring of the system, as `dbflux_sync_client` asks for it.

use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Condvar, LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant};

use dbflux_sync_client::{KeyRef, Keyring, KeyringError};
use keyring::mock::MockCredential;
use zeroize::{Zeroize, Zeroizing};

/// The keyring of the system may wait on a dialog, and has no timeout of its own.
const CALL_BOUND: Duration = Duration::from_secs(5);

/// One for the process, so that calls stay in order across instances.
static SYSTEM_TURN: LazyLock<Arc<Turn>> = LazyLock::new(Arc::default);

/// [`KeyRef::name`] tells the entries of each release channel apart.
const SERVICE: &str = "dbflux-sync";

type OpenEntry = Arc<dyn Fn(&str, &str) -> keyring::Result<keyring::Entry> + Send + Sync>;

/// Lets one call at a time reach the keyring.
#[derive(Default)]
struct Turn {
    taken: Mutex<bool>,
    freed: Condvar,
}

impl Turn {
    fn take(turn: &Arc<Self>, bound: Duration) -> Option<HeldTurn> {
        let taken = turn.taken.lock().unwrap_or_else(PoisonError::into_inner);
        let (mut taken, _) = turn
            .freed
            .wait_timeout_while(taken, bound, |taken| *taken)
            .unwrap_or_else(PoisonError::into_inner);

        if *taken {
            return None;
        }

        *taken = true;
        Some(HeldTurn(turn.clone()))
    }
}

struct HeldTurn(Arc<Turn>);

impl Drop for HeldTurn {
    fn drop(&mut self) {
        *self.0.taken.lock().unwrap_or_else(PoisonError::into_inner) = false;
        self.0.freed.notify_all();
    }
}

/// The private keys of sync, in the keyring of the system.
///
/// Every call blocks its thread for 5 seconds at most. A call that is not
/// answered in time is [`KeyringError::Locked`]; it goes on behind, and no other
/// call reaches the keyring until it ends.
pub struct SystemKeyring {
    bound: Duration,
    turn: Arc<Turn>,
    open: OpenEntry,
}

impl std::fmt::Debug for SystemKeyring {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SystemKeyring")
            .finish_non_exhaustive()
    }
}

impl SystemKeyring {
    pub fn new() -> Self {
        Self {
            turn: SYSTEM_TURN.clone(),
            ..Self::with_opener(CALL_BOUND, Arc::new(keyring::Entry::new))
        }
    }

    fn with_opener(bound: Duration, open: OpenEntry) -> Self {
        Self {
            bound,
            turn: Arc::default(),
            open,
        }
    }

    fn store_in(&self, account: &str, secret: &str) -> Result<(), KeyringError> {
        let secret = Zeroizing::new(secret.to_owned());

        self.call(account, move |entry| {
            entry.set_password(&secret).map_err(keyring_error)
        })
    }

    fn load_from(&self, account: &str) -> Result<Zeroizing<String>, KeyringError> {
        self.call(account, read)
    }

    fn delete_from(&self, account: &str) -> Result<(), KeyringError> {
        self.call(account, |entry| {
            entry.delete_credential().map_err(keyring_error)?;

            // On macOS a delete that the keychain refuses also says that it worked.
            match read(entry) {
                Err(KeyringError::NotFound) => Ok(()),
                Err(error) => Err(error),
                Ok(_) => Err(KeyringError::Failed),
            }
        })
    }

    /// Runs `call` on the entry of `account`, on a thread of its own, and waits
    /// for it until the bound. What `call` returns is dropped unseen when nobody
    /// waits any more, so it must clear itself.
    fn call<T: Send + 'static>(
        &self,
        account: &str,
        call: impl FnOnce(&keyring::Entry) -> Result<T, KeyringError> + Send + 'static,
    ) -> Result<T, KeyringError> {
        let started = Instant::now();
        let turn = Turn::take(&self.turn, self.bound).ok_or(KeyringError::Locked)?;

        let (sender, receiver) = mpsc::channel();
        let open = self.open.clone();
        let account = account.to_owned();

        std::thread::Builder::new()
            .name("dbflux-sync-keyring".to_owned())
            .spawn(move || {
                let _turn = turn;
                let outcome = open(SERVICE, &account)
                    .map_err(keyring_error)
                    .and_then(|entry| {
                        // The store `keyring` falls back to where the build has none.
                        if entry.get_credential().is::<MockCredential>() {
                            return Err(KeyringError::Unavailable);
                        }

                        call(&entry)
                    });

                if sender.send(outcome).is_err() {
                    log::debug!("a keyring call ended after its caller gave up");
                }
            })
            .map_err(|error| {
                log::warn!("could not start a keyring call: {error}");
                KeyringError::Failed
            })?;

        match receiver.recv_timeout(self.bound.saturating_sub(started.elapsed())) {
            Ok(outcome) => outcome,
            Err(RecvTimeoutError::Timeout) => Err(KeyringError::Locked),
            Err(RecvTimeoutError::Disconnected) => Err(KeyringError::Failed),
        }
    }
}

impl Default for SystemKeyring {
    fn default() -> Self {
        Self::new()
    }
}

impl Keyring for SystemKeyring {
    fn store(&self, key: &KeyRef, secret: &str) -> Result<(), KeyringError> {
        self.store_in(&key.name(), secret)
    }

    fn load(&self, key: &KeyRef) -> Result<Zeroizing<String>, KeyringError> {
        self.load_from(&key.name())
    }

    fn delete(&self, key: &KeyRef) -> Result<(), KeyringError> {
        self.delete_from(&key.name())
    }
}

fn read(entry: &keyring::Entry) -> Result<Zeroizing<String>, KeyringError> {
    entry
        .get_password()
        .map(Zeroizing::new)
        .map_err(keyring_error)
}

fn keyring_error(error: keyring::Error) -> KeyringError {
    match error {
        keyring::Error::NoEntry => KeyringError::NotFound,
        // On macOS it is a keychain that is missing, invalid or read-only.
        keyring::Error::NoStorageAccess(_) if cfg!(target_os = "macos") => {
            KeyringError::Unavailable
        }
        keyring::Error::NoStorageAccess(_) => KeyringError::Locked,
        keyring::Error::PlatformFailure(_) => KeyringError::Unavailable,
        // This one carries what was read.
        keyring::Error::BadEncoding(mut bytes) => {
            bytes.zeroize();
            KeyringError::Failed
        }
        _ => KeyringError::Failed,
    }
}

#[cfg(test)]
mod tests;
