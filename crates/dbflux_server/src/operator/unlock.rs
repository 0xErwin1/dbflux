//! Unlocking the encrypted secret store with the operator's passphrase
//! (C9').
//!
//! The unlock is audited or it does not happen (C11): the passphrase is
//! verified first, the audit row is written next, and only a written row
//! lets the store's keys be installed. A passphrase that is checked against
//! an already unlocked store is verified the same way and audited either
//! way, so the endpoint never answers "yes" to a passphrase nobody checked.
//! Repeated failures back off per uid, so the endpoint is not a guessing
//! oracle at the speed of the socket.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use dbflux_ipc::daemon_socket::SecretValue;
use dbflux_ipc::daemon_socket::error_code;

use super::limits::retry_millis;
use super::{ChannelError, OperatorServer, audit, lock_or_recover};
use crate::store::{Passphrase, Store, StoreError, StoreStatus};

/// How many wrong passphrases in a row one uid may send before the next
/// attempt waits out a backoff.
pub const UNLOCK_FREE_ATTEMPTS: u32 = 3;

/// The wait after the last free attempt; every further failure doubles it.
const UNLOCK_BACKOFF_BASE: Duration = Duration::from_secs(2);

/// The longest an unlock backoff grows to: a forgotten passphrase costs five
/// minutes a try, not a lockout the operator cannot recover from.
const UNLOCK_BACKOFF_CAP: Duration = Duration::from_secs(300);

/// One uid's consecutive failures and when the last one happened.
#[derive(Debug, Clone, Copy)]
struct Failures {
    count: u32,
    last_at: Instant,
}

/// The unlock attempts each operator uid has failed in a row (C9').
#[derive(Debug, Default)]
pub(super) struct UnlockThrottle {
    failures: HashMap<u32, Failures>,
}

impl UnlockThrottle {
    /// How long `uid` must still wait before an attempt is checked, or `None`
    /// when it may try now.
    pub(super) fn wait_remaining(&self, uid: u32, now: Instant) -> Option<Duration> {
        let failures = self.failures.get(&uid)?;
        let beyond_free = failures.count.checked_sub(UNLOCK_FREE_ATTEMPTS)?;
        let delay = UNLOCK_BACKOFF_BASE
            .saturating_mul(2u32.saturating_pow(beyond_free))
            .min(UNLOCK_BACKOFF_CAP);
        let waited = now.saturating_duration_since(failures.last_at);
        delay.checked_sub(waited).filter(|wait| !wait.is_zero())
    }

    /// Records one wrong passphrase and returns how many are in a row.
    pub(super) fn record_failure(&mut self, uid: u32, now: Instant) -> u32 {
        let entry = self.failures.entry(uid).or_insert(Failures {
            count: 0,
            last_at: now,
        });
        entry.count = entry.count.saturating_add(1);
        entry.last_at = now;
        entry.count
    }

    /// A passphrase that verified ends the run of failures.
    pub(super) fn record_success(&mut self, uid: u32) {
        self.failures.remove(&uid);
    }
}

/// A wait in whole milliseconds, rounded up, as the hints carry it.
fn wait_millis(wait: Duration) -> u64 {
    u64::try_from(retry_millis(wait)).unwrap_or(u64::MAX)
}

impl OperatorServer {
    /// Unlocks the encrypted secret store with the operator's passphrase
    /// (C9'). A wrong passphrase is refused and counted; the count is what the
    /// audit row and the response carry.
    pub(super) async fn unlock_store(
        &self,
        uid: u32,
        passphrase: SecretValue,
    ) -> Result<(), ChannelError> {
        // One unlock at a time: the status check, the verification and the
        // accounting below are one transition, and a concurrent attempt
        // recording against a stale state would recreate a cleared failure
        // count or refuse a store that just became usable.
        let _gate = self.unlock_gate.lock().await;
        let status = self.store.status();
        if status == StoreStatus::MissingFile {
            return Err(ChannelError::new(
                error_code::STORE_NOT_INITIALIZED,
                "no secret store exists on this daemon; run dbflux-server store init first",
            ));
        }
        self.refuse_while_throttled(uid).await?;

        // The bytes go straight into the zeroizing type and stay in it, on
        // every path: the copies below are clones of it, never a plain Vec.
        let passphrase = Passphrase::new(passphrase.expose().as_bytes().to_vec());
        match self.verify_passphrase(passphrase.clone()).await? {
            Ok(()) => self.accept_unlock(uid, status, passphrase).await,
            Err(StoreError::WrongPassphrase) => Err(self.refuse_wrong_passphrase(uid).await),
            Err(error) => Err(ChannelError::new(error_code::INTERNAL, error.to_string())),
        }
    }

    /// Refuses an attempt that comes before its backoff has run out, without
    /// checking the passphrase: a verdict now would be the oracle the backoff
    /// exists to slow down.
    async fn refuse_while_throttled(&self, uid: u32) -> Result<(), ChannelError> {
        let wait = lock_or_recover(&self.unlock_throttle).wait_remaining(uid, Instant::now());
        let Some(wait) = wait else {
            return Ok(());
        };
        audit::write(
            &self.state,
            audit::unlock_throttled_event(uid, self.store.path(), wait),
            "unable to record the throttled operator unlock",
        )
        .await;
        Err(ChannelError::new(
            error_code::UNLOCK_THROTTLED,
            format!(
                "too many wrong passphrases in a row from uid {uid}; this attempt was not \
                 checked, retry in {} s",
                wait.as_secs().max(1)
            ),
        )
        .with_unlock_hints(0, wait_millis(wait)))
    }

    /// Derives the store's keys from `passphrase` on the blocking pool and
    /// drops them: the check changes nothing.
    async fn verify_passphrase(
        &self,
        passphrase: Passphrase,
    ) -> Result<Result<(), StoreError>, ChannelError> {
        let path = self.store.path().to_path_buf();
        tokio::task::spawn_blocking(move || Store::unlock(&path, &passphrase).map(|_verified| ()))
            .await
            .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))
    }

    /// The passphrase verified: its audit row is written first, and only then
    /// does a locked store take its keys. An audit row that cannot be written
    /// leaves the store as it was.
    async fn accept_unlock(
        &self,
        uid: u32,
        status: StoreStatus,
        passphrase: Passphrase,
    ) -> Result<(), ChannelError> {
        let was_locked = status == StoreStatus::Locked;
        let event = if was_locked {
            audit::unlock_event(uid, self.store.path())
        } else {
            audit::unlock_verified_event(uid, self.store.path())
        };
        audit::write_required(&self.state, event, "the operator unlock")
            .await
            .map_err(|failure| ChannelError::new(error_code::AUDIT_UNAVAILABLE, failure))?;

        if was_locked {
            let store = self.store.clone();
            tokio::task::spawn_blocking(move || store.unlock(&passphrase))
                .await
                .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?
                .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?;
        }
        lock_or_recover(&self.unlock_throttle).record_success(uid);
        self.events.nudge();
        Ok(())
    }

    /// Counts and audits one wrong passphrase.
    async fn refuse_wrong_passphrase(&self, uid: u32) -> ChannelError {
        let (count, wait) = {
            let mut throttle = lock_or_recover(&self.unlock_throttle);
            let now = Instant::now();
            let count = throttle.record_failure(uid, now);
            (count, throttle.wait_remaining(uid, now))
        };
        audit::write(
            &self.state,
            audit::unlock_refused_event(uid, self.store.path(), count),
            "unable to record the refused operator unlock",
        )
        .await;
        ChannelError::new(
            error_code::WRONG_PASSPHRASE,
            format!(
                "the passphrase is wrong (refusal {count} in a row); the store keeps its \
                 state"
            ),
        )
        .with_unlock_hints(
            UNLOCK_FREE_ATTEMPTS.saturating_sub(count),
            wait.map_or(0, wait_millis),
        )
    }
}
