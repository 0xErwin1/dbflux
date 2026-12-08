//! Bounds the OS keyring reads of a headless connect.
//!
//! A locked Secret Service shows an unlock dialog and waits for it. A
//! non-interactive run has nobody to answer, so every read gets a deadline and
//! a read that overruns it is remembered, because the callers that issue most
//! reads (SSH and proxy secrets) treat a failed read as an absent secret.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use dbflux_core::secrecy::SecretString;
use dbflux_core::{DbError, NoopSecretStore, SecretStore};

/// How long a headless run waits for one keyring read.
pub(super) const KEYRING_READ_DEADLINE: Duration = Duration::from_secs(10);

type SharedStore = Arc<RwLock<Box<dyn SecretStore>>>;

/// Wraps the original store. Without a deadline it only forwards, which keeps
/// the original reachable when a worker still blocked in a read holds it and
/// a guard cannot give it back.
struct DeadlineSecretStore {
    inner: Arc<Box<dyn SecretStore>>,
    deadline: Option<Duration>,
    unanswered: Arc<AtomicBool>,
}

impl SecretStore for DeadlineSecretStore {
    fn is_available(&self) -> bool {
        self.inner.is_available()
    }

    #[allow(clippy::result_large_err)]
    fn get(&self, secret_ref: &str) -> Result<Option<SecretString>, DbError> {
        let Some(deadline) = self.deadline else {
            return self.inner.get(secret_ref);
        };

        let inner = self.inner.clone();
        let secret_ref = secret_ref.to_string();
        let (sender, receiver) = mpsc::channel();

        std::thread::Builder::new()
            .name("dbflux-headless-keyring".to_string())
            .spawn(move || {
                let result = inner.get(&secret_ref);
                // Release the store before answering, so a guard dropped right
                // after this read can put the original store back.
                drop(inner);
                // The receiver is gone when the read overran its deadline.
                let _sent = sender.send(result);
            })
            .map_err(|error| {
                DbError::IoError(std::io::Error::other(format!(
                    "failed to start a keyring worker: {error}"
                )))
            })?;

        match receiver.recv_timeout(deadline) {
            Ok(result) => {
                if matches!(result, Err(DbError::Timeout)) {
                    self.unanswered.store(true, Ordering::SeqCst);
                }
                result
            }
            Err(RecvTimeoutError::Timeout) => {
                log::warn!(
                    "The OS keyring did not answer a read within {deadline:?}; giving up on it"
                );
                self.unanswered.store(true, Ordering::SeqCst);
                Err(DbError::Timeout)
            }
            Err(RecvTimeoutError::Disconnected) => Err(DbError::IoError(std::io::Error::other(
                "the keyring worker ended without a result",
            ))),
        }
    }

    #[allow(clippy::result_large_err)]
    fn set(&self, secret_ref: &str, value: &SecretString) -> Result<(), DbError> {
        self.inner.set(secret_ref, value)
    }

    #[allow(clippy::result_large_err)]
    fn delete(&self, secret_ref: &str) -> Result<(), DbError> {
        self.inner.delete(secret_ref)
    }
}

/// Keeps the keyring reads of one headless operation bounded and records
/// whether one of them went unanswered. Reads are unbounded again on drop,
/// and the original store goes back into the slot, so repeated connects never
/// stack wrappers. Only a worker still blocked in a read keeps the original
/// alive; then a forwarding wrapper takes its place, one per such connect.
pub(super) struct KeyringReadGuard {
    slot: SharedStore,
    inner: Option<Arc<Box<dyn SecretStore>>>,
    unanswered: Arc<AtomicBool>,
}

impl KeyringReadGuard {
    pub(super) fn install(slot: SharedStore, deadline: Duration) -> Self {
        let unanswered = Arc::new(AtomicBool::new(false));
        let mut store = slot.write().unwrap_or_else(PoisonError::into_inner);
        let inner = Arc::new(std::mem::replace(&mut *store, Box::new(NoopSecretStore)));
        *store = Box::new(DeadlineSecretStore {
            inner: inner.clone(),
            deadline: Some(deadline),
            unanswered: unanswered.clone(),
        });
        drop(store);

        Self {
            slot,
            inner: Some(inner),
            unanswered,
        }
    }

    /// True when a read did not finish within the deadline.
    pub(super) fn unanswered(&self) -> bool {
        self.unanswered.load(Ordering::SeqCst)
    }
}

impl Drop for KeyringReadGuard {
    fn drop(&mut self) {
        let mut store = self.slot.write().unwrap_or_else(PoisonError::into_inner);
        // Drops the deadline wrapper, and with it its share of the original.
        drop(std::mem::replace(&mut *store, Box::new(NoopSecretStore)));

        let Some(inner) = self.inner.take() else {
            return;
        };
        *store = match Arc::try_unwrap(inner) {
            Ok(original) => original,
            Err(shared) => Box::new(DeadlineSecretStore {
                inner: shared,
                deadline: None,
                unanswered: self.unanswered.clone(),
            }),
        };
    }
}

#[cfg(test)]
mod tests;
