//! The state of a machine's encrypted store, and the prompt that unlocks it
//! (04).
//!
//! Everything a prompt says comes from the machine: how many wrong
//! passphrases are left and how long to wait travel in the refusal, and the
//! desktop counts nothing itself. The only thing the desktop keeps is the
//! moment the wait ends, so the button can count down to it.

use std::time::{Duration, Instant};

use dbflux_ipc::daemon_socket::{OperatorEvent, OperatorReply, StoreState, error_code};

/// What a machine reported about its store: `store_status` and every
/// `store_status_changed` event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreView {
    pub state: StoreState,
    /// When the daemon started, in milliseconds since the Unix epoch.
    pub started_at_epoch_ms: i64,
    /// How many connections cannot resolve their values while the store is
    /// not unlocked.
    pub unavailable_profiles: u32,
    /// How many agent calls were refused with `secrets_locked` since the
    /// daemon started.
    pub agent_calls_refused: u64,
}

impl StoreView {
    pub fn from_reply(reply: &OperatorReply) -> Option<Self> {
        match reply {
            OperatorReply::StoreStatus {
                state,
                started_at_epoch_ms,
                unavailable_profiles,
                agent_calls_refused,
            } => Some(Self {
                state: *state,
                started_at_epoch_ms: *started_at_epoch_ms,
                unavailable_profiles: *unavailable_profiles,
                agent_calls_refused: *agent_calls_refused,
            }),
            _ => None,
        }
    }

    /// Applies a pushed event; whether the view changed.
    pub fn apply(&mut self, event: &OperatorEvent) -> bool {
        let OperatorEvent::StoreStatusChanged {
            state,
            unavailable_profiles,
            agent_calls_refused,
        } = event
        else {
            return false;
        };
        let changed = self.state != *state
            || self.unavailable_profiles != *unavailable_profiles
            || self.agent_calls_refused != *agent_calls_refused;
        self.state = *state;
        self.unavailable_profiles = *unavailable_profiles;
        self.agent_calls_refused = *agent_calls_refused;
        changed
    }
}

/// Where the prompt is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnlockPhase {
    /// Waiting for a passphrase.
    Idle,
    /// A passphrase was sent and no answer came yet.
    Submitting,
    /// The machine did not accept the passphrase and counted it.
    WrongPassphrase { attempts_left: u32 },
    /// The machine refuses to check another passphrase until the wait ends.
    Throttled,
    /// The passphrase was right but the machine could not write the audit
    /// row, so nothing was applied.
    AuditUnavailable { message: String },
    /// The machine has no store to unlock.
    NotInitialized,
    /// The store is open.
    Unlocked,
    /// Something else went wrong; `detail` is what the machine or the link
    /// said.
    Failed { detail: String },
}

#[derive(Debug, Clone)]
pub struct UnlockPrompt {
    phase: UnlockPhase,
    retry_at: Option<Instant>,
}

impl Default for UnlockPrompt {
    fn default() -> Self {
        Self::new()
    }
}

impl UnlockPrompt {
    pub fn new() -> Self {
        Self {
            phase: UnlockPhase::Idle,
            retry_at: None,
        }
    }

    pub fn phase(&self) -> &UnlockPhase {
        &self.phase
    }

    /// The whole seconds left of a throttle, counted up so the label never
    /// reads 0 s while the machine would still refuse. `None` outside one.
    pub fn retry_seconds(&self, now: Instant) -> Option<u64> {
        let remaining = self.retry_at?.checked_duration_since(now)?;
        if remaining.is_zero() {
            return None;
        }
        Some(remaining.as_millis().div_ceil(1_000) as u64)
    }

    pub fn can_submit(&self, now: Instant) -> bool {
        match self.phase {
            UnlockPhase::Submitting | UnlockPhase::Unlocked | UnlockPhase::NotInitialized => false,
            UnlockPhase::Throttled => self.retry_seconds(now).is_none(),
            _ => true,
        }
    }

    pub fn begin(&mut self, _now: Instant) {
        self.phase = UnlockPhase::Submitting;
        self.retry_at = None;
    }

    pub fn finish(&mut self, reply: &OperatorReply, now: Instant) {
        self.retry_at = None;
        self.phase = match reply {
            OperatorReply::StoreUnlocked => UnlockPhase::Unlocked,
            OperatorReply::UnlockRefused {
                code,
                attempts_left,
                retry_after_ms,
                message,
            } => match code.as_str() {
                error_code::UNLOCK_THROTTLED => {
                    self.retry_at = Some(now + Duration::from_millis(*retry_after_ms));
                    UnlockPhase::Throttled
                }
                error_code::WRONG_PASSPHRASE => UnlockPhase::WrongPassphrase {
                    attempts_left: *attempts_left,
                },
                other => UnlockPhase::Failed {
                    detail: format!("{other}: {message}"),
                },
            },
            OperatorReply::Error { code, message, .. } => match code.as_str() {
                error_code::STORE_NOT_INITIALIZED => UnlockPhase::NotInitialized,
                error_code::AUDIT_UNAVAILABLE => UnlockPhase::AuditUnavailable {
                    message: message.clone(),
                },
                other => UnlockPhase::Failed {
                    detail: format!("{other}: {message}"),
                },
            },
            _ => UnlockPhase::Failed {
                detail: "the machine answered with something that is not an unlock result"
                    .to_string(),
            },
        };
    }

    /// The request never got an answer (the link is down, it timed out).
    pub fn fail(&mut self, detail: String) {
        self.retry_at = None;
        self.phase = UnlockPhase::Failed { detail };
    }

    /// The machine pushed its store's state. A locked store does not erase
    /// what the last attempt said; a store that appeared or opened moves the
    /// prompt on its own.
    pub fn store_changed(&mut self, state: StoreState) {
        match (state, &self.phase) {
            (StoreState::Unlocked, _) => {
                self.retry_at = None;
                self.phase = UnlockPhase::Unlocked;
            }
            (StoreState::NotInitialized, _) => {
                self.retry_at = None;
                self.phase = UnlockPhase::NotInitialized;
            }
            (StoreState::Locked, UnlockPhase::NotInitialized | UnlockPhase::Unlocked) => {
                self.phase = UnlockPhase::Idle;
            }
            (StoreState::Locked, _) => {}
        }
    }
}

#[cfg(test)]
mod tests;
