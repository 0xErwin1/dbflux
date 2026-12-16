//! What a session remembers between a refused statement and its confirmation.
//!
//! The machine answers a statement it will not run yet with a challenge. The
//! challenge belongs to that exact statement on that session, so it is kept
//! here, beside the connection that got it, until the operator types the
//! phrase. [`SessionState::confirm`] arms the answer; the connection's next
//! `execute` of the same statement sends it, once.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

use dbflux_core::DangerousQueryKind;
use dbflux_ipc::daemon_socket::{ConfirmationChallenge, StatementConfirmation};
use uuid::Uuid;

/// A statement the machine wants confirmed, as the UI shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingChallenge {
    /// The refused statement, byte for byte.
    pub statement: String,
    /// What the operator must type: the profile's name.
    pub phrase: String,
    /// Why, machine-readable: `environment_confirm_typed`, `dangerous:<kind>`.
    pub reasons: Vec<String>,
    expires_at: Instant,
    token: String,
}

impl PendingChallenge {
    fn new(statement: &str, challenge: ConfirmationChallenge, now: Instant) -> Self {
        Self {
            statement: statement.to_string(),
            phrase: challenge.phrase,
            reasons: challenge.reasons,
            expires_at: now + Duration::from_millis(challenge.expires_in_ms),
            token: challenge.token,
        }
    }

    /// The dangerous pattern the machine named, when one of its reasons is
    /// `dangerous:<kind>` and this desktop knows the kind.
    pub fn dangerous_kind(&self) -> Option<DangerousQueryKind> {
        let id = self
            .reasons
            .iter()
            .find_map(|reason| reason.strip_prefix("dangerous:"))?;
        DANGEROUS_KINDS
            .iter()
            .copied()
            .find(|kind| dangerous_reason_id(*kind) == id)
    }

    /// How long the token stays good.
    pub fn remaining(&self, now: Instant) -> Duration {
        self.expires_at.saturating_duration_since(now)
    }
}

const DANGEROUS_KINDS: [DangerousQueryKind; 17] = [
    DangerousQueryKind::DeleteNoWhere,
    DangerousQueryKind::UpdateNoWhere,
    DangerousQueryKind::Truncate,
    DangerousQueryKind::Drop,
    DangerousQueryKind::Alter,
    DangerousQueryKind::Script,
    DangerousQueryKind::AdminScript,
    DangerousQueryKind::MongoDeleteMany,
    DangerousQueryKind::MongoUpdateMany,
    DangerousQueryKind::MongoDropCollection,
    DangerousQueryKind::MongoDropDatabase,
    DangerousQueryKind::MongoAggregateWrite,
    DangerousQueryKind::RedisFlushAll,
    DangerousQueryKind::RedisFlushDb,
    DangerousQueryKind::RedisMultiDelete,
    DangerousQueryKind::RedisKeysPattern,
    DangerousQueryKind::RawExpressionInSet,
];

/// The id the machine lists a kind under: its name in snake case. The match
/// has no wildcard, so a new kind must be named here.
fn dangerous_reason_id(kind: DangerousQueryKind) -> &'static str {
    match kind {
        DangerousQueryKind::DeleteNoWhere => "delete_no_where",
        DangerousQueryKind::UpdateNoWhere => "update_no_where",
        DangerousQueryKind::Truncate => "truncate",
        DangerousQueryKind::Drop => "drop",
        DangerousQueryKind::Alter => "alter",
        DangerousQueryKind::Script => "script",
        DangerousQueryKind::AdminScript => "admin_script",
        DangerousQueryKind::MongoDeleteMany => "mongo_delete_many",
        DangerousQueryKind::MongoUpdateMany => "mongo_update_many",
        DangerousQueryKind::MongoDropCollection => "mongo_drop_collection",
        DangerousQueryKind::MongoDropDatabase => "mongo_drop_database",
        DangerousQueryKind::MongoAggregateWrite => "mongo_aggregate_write",
        DangerousQueryKind::RedisFlushAll => "redis_flush_all",
        DangerousQueryKind::RedisFlushDb => "redis_flush_db",
        DangerousQueryKind::RedisMultiDelete => "redis_multi_delete",
        DangerousQueryKind::RedisKeysPattern => "redis_keys_pattern",
        DangerousQueryKind::RawExpressionInSet => "raw_expression_in_set",
    }
}

/// Why a typed confirmation was not accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfirmError {
    /// There is nothing to confirm: the challenge was answered, replaced or
    /// the statement was never refused.
    NothingPending,
    /// The typed text is not the phrase. The challenge stays.
    WrongPhrase,
    /// The token expired before the phrase was typed. The challenge is gone;
    /// run the statement again for a fresh one.
    Expired,
}

struct Armed {
    statement: String,
    confirmation: StatementConfirmation,
}

#[derive(Default)]
struct Inner {
    challenge: Option<PendingChallenge>,
    armed: Option<Armed>,
}

/// The challenge and the armed answer of one session.
#[derive(Default)]
pub struct SessionState {
    inner: Mutex<Inner>,
}

impl SessionState {
    fn inner(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keeps the challenge for `statement`, replacing any earlier one.
    pub fn record_challenge(&self, statement: &str, challenge: ConfirmationChallenge) {
        let mut inner = self.inner();
        inner.armed = None;
        inner.challenge = Some(PendingChallenge::new(statement, challenge, Instant::now()));
    }

    /// Forgets the challenge, because the operator chose not to answer it.
    pub fn dismiss_challenge(&self) {
        self.clear();
    }

    /// Forgets the challenge and any armed answer: the statement ran, or was
    /// refused for good.
    pub(crate) fn clear(&self) {
        let mut inner = self.inner();
        inner.challenge = None;
        inner.armed = None;
    }

    /// The challenge waiting for the operator, if any.
    pub fn pending_challenge(&self) -> Option<PendingChallenge> {
        self.inner().challenge.clone()
    }

    /// Accepts the operator's typed text. On success the answer is armed and
    /// the next `execute` of the challenged statement sends it.
    pub fn confirm(&self, typed: &str) -> Result<String, ConfirmError> {
        let mut inner = self.inner();
        let Some(challenge) = inner.challenge.as_ref() else {
            return Err(ConfirmError::NothingPending);
        };
        if challenge.remaining(Instant::now()).is_zero() {
            inner.challenge = None;
            return Err(ConfirmError::Expired);
        }
        if challenge.phrase.is_empty() || typed != challenge.phrase {
            return Err(ConfirmError::WrongPhrase);
        }

        let statement = challenge.statement.clone();
        let confirmation = StatementConfirmation {
            token: challenge.token.clone(),
            phrase: typed.to_string(),
        };
        inner.challenge = None;
        inner.armed = Some(Armed {
            statement: statement.clone(),
            confirmation,
        });
        Ok(statement)
    }

    /// The armed answer when `statement` is the one it was armed for. It is
    /// taken either way: an answer never waits for a different statement, and
    /// it is good once.
    pub(crate) fn take_armed(&self, statement: &str) -> Option<StatementConfirmation> {
        let armed = self.inner().armed.take()?;
        (armed.statement == statement).then_some(armed.confirmation)
    }
}

/// The live sessions by the id the desktop gives their profile, so the UI can
/// reach a session's challenge without holding the connection.
#[derive(Default)]
pub struct Sessions {
    live: Mutex<HashMap<Uuid, Weak<SessionState>>>,
}

impl Sessions {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn live(&self) -> MutexGuard<'_, HashMap<Uuid, Weak<SessionState>>> {
        self.live.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn register(&self, profile_id: Uuid, state: &Arc<SessionState>) {
        let mut live = self.live();
        live.retain(|_, session| session.strong_count() > 0);
        live.insert(profile_id, Arc::downgrade(state));
    }

    /// The session of a connected remote profile.
    pub fn get(&self, profile_id: Uuid) -> Option<Arc<SessionState>> {
        self.live().get(&profile_id).and_then(Weak::upgrade)
    }
}

#[cfg(test)]
mod tests;
