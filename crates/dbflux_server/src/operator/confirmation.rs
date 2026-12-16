//! Typed confirmation: how a statement the profile's rules would refuse can
//! still run, once the operator has typed what the daemon asks for.
//!
//! # The daemon decides, the client only answers
//!
//! The rules are the same ones every statement meets: read-only, the
//! environment's decision, the dangerous-query check. What changes is that a
//! *typed confirmation* requirement is no longer the end of the road. The
//! first time a statement needs one, the daemon refuses it with a
//! [`ConfirmationChallenge`]: a token it keeps in the session, and the phrase
//! to type, which is the profile's name. The client sends the statement again
//! with the token and what was typed. The daemon then:
//!
//! 1. recomputes everything: it re-classifies the statement, asks the
//!    environment again, runs the dangerous-query check again. Nothing the
//!    client says about the statement's class or the profile's rules is read;
//!    only a token and a phrase are;
//! 2. looks the token up in *this session's* store and removes it, whatever
//!    happens next: a token is single-use, so a guess, a wrong phrase or a
//!    replay costs the token;
//! 3. accepts only if the token has not expired, was issued for exactly this
//!    statement (a SHA-256 of the profile and the request) and the phrase is
//!    the profile's current name, byte for byte;
//! 4. runs the statement only if what the rules now ask for is covered by
//!    what the token was issued for. A statement that grew a requirement
//!    since (the driver's own dangerous-query detection, once connected) is
//!    challenged again for the whole set.
//!
//! What no confirmation can change stays refused before any of this: a
//! read-only profile, an environment that refuses mutations or destructive
//! statements, an environment that requires an approval (a typed phrase is not
//! an approval, and the operator channel does not grant them) and a read on a
//! driver that cannot enforce read-only execution. A client that did not
//! declare `typed_confirmation` is never offered a challenge and cannot use one.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use dbflux_core::ConnectionProfile;
use dbflux_ipc::daemon_socket::{ConfirmationChallenge, StatementConfirmation, error_code};
use dbflux_ipc::driver_protocol::QueryRequestDto;
use sha2::{Digest, Sha256};

use super::sessions::OperatorSession;
use super::{ChannelError, ClientFeatures, OperatorServer, lock_or_recover, random_token};

/// How long a challenge stays good after it is issued.
pub(super) const DEFAULT_CONFIRMATION_TTL: Duration = Duration::from_secs(120);

/// How many unspent challenges one session keeps; the oldest goes first.
pub(super) const MAX_CHALLENGES_PER_SESSION: usize = 8;

/// What the confirmation did for one statement, as its audit row names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ConfirmationOutcome {
    /// The rules asked for no confirmation and none was sent.
    NotRequired,
    /// A confirmation was accepted for this statement.
    Confirmed,
    /// The statement was refused and a challenge (or a plain refusal for a
    /// client that cannot confirm) was answered.
    ChallengeIssued,
    /// The confirmation sent was turned away.
    Refused(RefusalCause),
}

impl ConfirmationOutcome {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::NotRequired => "not_required",
            Self::Confirmed => "confirmed",
            Self::ChallengeIssued => "challenge_issued",
            Self::Refused(cause) => cause.label(),
        }
    }
}

/// Why a confirmation was turned away.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RefusalCause {
    /// No such token on this session: never issued, spent, or evicted.
    UnknownOrUsed,
    Expired,
    /// The token was issued for another statement.
    StatementMismatch,
    /// The phrase is not the profile's name.
    WrongPhrase,
    /// The client never declared `typed_confirmation`.
    NotDeclared,
}

impl RefusalCause {
    fn label(self) -> &'static str {
        match self {
            Self::UnknownOrUsed => "refused:unknown_or_used",
            Self::Expired => "refused:expired",
            Self::StatementMismatch => "refused:statement_mismatch",
            Self::WrongPhrase => "refused:wrong_phrase",
            Self::NotDeclared => "refused:not_declared",
        }
    }

    fn explanation(self) -> &'static str {
        match self {
            Self::UnknownOrUsed => "the token is not one this session issued, or was already used",
            Self::Expired => "the token expired",
            Self::StatementMismatch => "the token was issued for a different statement",
            Self::WrongPhrase => "what was typed is not the profile's name",
            Self::NotDeclared => {
                "this connection did not declare the typed_confirmation capability"
            }
        }
    }
}

/// One challenge the session issued and the confirmation has not spent.
struct IssuedChallenge {
    /// The statement it was issued for.
    statement: [u8; 32],
    /// What the operator was shown, sorted.
    reasons: Vec<String>,
    expires_at: Instant,
    /// Issue order, to evict the oldest.
    sequence: u64,
}

/// The challenges one session holds.
#[derive(Default)]
pub(super) struct ChallengeStore {
    issued: HashMap<String, IssuedChallenge>,
    next_sequence: u64,
}

impl ChallengeStore {
    fn sweep(&mut self, now: Instant) {
        self.issued
            .retain(|_, challenge| challenge.expires_at > now);
    }

    fn insert(&mut self, token: String, mut challenge: IssuedChallenge, now: Instant) {
        self.sweep(now);
        while self.issued.len() >= MAX_CHALLENGES_PER_SESSION {
            let oldest = self
                .issued
                .iter()
                .min_by_key(|(_, issued)| issued.sequence)
                .map(|(token, _)| token.clone());
            match oldest {
                Some(oldest) => self.issued.remove(&oldest),
                None => break,
            };
        }
        challenge.sequence = self.next_sequence;
        self.next_sequence += 1;
        self.issued.insert(token, challenge);
    }
}

/// The identity of one statement: the profile and every field of the request,
/// so any change to what would run is another statement.
pub(super) fn statement_digest(profile: &ConnectionProfile, request: &QueryRequestDto) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(profile.id.as_bytes());
    // A request that cannot serialize cannot be confirmed either: it hashes
    // as empty and matches nothing it was not issued for.
    hasher.update(serde_json::to_vec(request).unwrap_or_default());
    hasher.finalize().into()
}

/// One statement's way through the confirmation rules, across the two points
/// where its requirements are known: before the connection opens and after.
pub(super) struct ConfirmationGate {
    features: ClientFeatures,
    digest: [u8; 32],
    presented: Option<StatementConfirmation>,
    /// Set once the presented confirmation was checked, accepted or not.
    checked: bool,
    /// The reasons an accepted confirmation covers.
    covered: Option<Vec<String>>,
    pub(super) outcome: ConfirmationOutcome,
}

impl ConfirmationGate {
    pub(super) fn new(
        features: ClientFeatures,
        digest: [u8; 32],
        presented: Option<StatementConfirmation>,
    ) -> Self {
        Self {
            features,
            digest,
            presented,
            checked: false,
            covered: None,
            outcome: ConfirmationOutcome::NotRequired,
        }
    }
}

impl OperatorServer {
    /// Lets the statement through when its confirmation requirements are
    /// met, or refuses it.
    ///
    /// Called with the reasons the rules list at one point of the statement's
    /// way: the first call also checks and spends the confirmation the client
    /// sent, if any, and every call refuses a statement whose reasons that
    /// confirmation does not cover.
    pub(super) fn require_confirmation(
        &self,
        session: &OperatorSession,
        profile: &ConnectionProfile,
        gate: &mut ConfirmationGate,
        reasons: &[String],
    ) -> Result<(), ChannelError> {
        if !gate.checked {
            gate.checked = true;
            if let Some(presented) = gate.presented.take() {
                match self.spend_confirmation(session, profile, gate, &presented) {
                    Ok(covered) => {
                        gate.covered = Some(covered);
                        gate.outcome = ConfirmationOutcome::Confirmed;
                    }
                    Err(cause) => {
                        gate.outcome = ConfirmationOutcome::Refused(cause);
                        let challenge = self.challenge_for(session, profile, gate, reasons);
                        return Err(ChannelError::new(
                            error_code::CONFIRMATION_REFUSED,
                            format!(
                                "the confirmation was refused ({}) and the statement did not \
                                 run; the token is spent",
                                cause.explanation()
                            ),
                        )
                        .with_challenge(challenge));
                    }
                }
            }
        }

        if reasons.is_empty() {
            return Ok(());
        }
        let covered = gate.covered.as_deref().unwrap_or_default();
        if reasons.iter().all(|reason| covered.contains(reason)) {
            return Ok(());
        }

        gate.outcome = ConfirmationOutcome::ChallengeIssued;
        let challenge = self.challenge_for(session, profile, gate, reasons);
        let message = if challenge.is_some() {
            format!(
                "the statement needs a typed confirmation ({}); type the profile's name '{}' \
                 and send it again with the token",
                reasons.join(", "),
                profile.name
            )
        } else {
            format!(
                "the statement needs a typed confirmation ({}), and this connection cannot \
                 give one; the statement was refused",
                reasons.join(", ")
            )
        };
        Err(ChannelError::new(error_code::CONFIRMATION_REQUIRED, message).with_challenge(challenge))
    }

    /// Looks the token up, spends it and checks it against what is being run
    /// now. Returns the reasons it was issued for.
    fn spend_confirmation(
        &self,
        session: &OperatorSession,
        profile: &ConnectionProfile,
        gate: &ConfirmationGate,
        presented: &StatementConfirmation,
    ) -> Result<Vec<String>, RefusalCause> {
        if !gate.features.typed_confirmation {
            return Err(RefusalCause::NotDeclared);
        }
        let now = Instant::now();
        let mut store = lock_or_recover(&session.challenges);
        let issued = store.issued.remove(&presented.token);
        store.sweep(now);
        let issued = issued.ok_or(RefusalCause::UnknownOrUsed)?;
        if issued.expires_at <= now {
            return Err(RefusalCause::Expired);
        }
        if issued.statement != gate.digest {
            return Err(RefusalCause::StatementMismatch);
        }
        if presented.phrase.is_empty() || presented.phrase != profile.name {
            return Err(RefusalCause::WrongPhrase);
        }
        Ok(issued.reasons)
    }

    /// A challenge for `reasons` on this statement, or `None` when there is
    /// nothing to confirm, the client cannot confirm, or the profile has no
    /// name to type.
    fn challenge_for(
        &self,
        session: &OperatorSession,
        profile: &ConnectionProfile,
        gate: &ConfirmationGate,
        reasons: &[String],
    ) -> Option<ConfirmationChallenge> {
        if reasons.is_empty() || !gate.features.typed_confirmation || profile.name.is_empty() {
            return None;
        }
        let token = random_token()?;
        let now = Instant::now();
        lock_or_recover(&session.challenges).insert(
            token.clone(),
            IssuedChallenge {
                statement: gate.digest,
                reasons: reasons.to_vec(),
                expires_at: now + self.confirmation_ttl,
                sequence: 0,
            },
            now,
        );
        Some(ConfirmationChallenge {
            token,
            phrase: profile.name.clone(),
            reasons: reasons.to_vec(),
            expires_in_ms: u64::try_from(self.confirmation_ttl.as_millis()).unwrap_or(u64::MAX),
        })
    }
}

/// Puts an unspent challenge into a session's store, as if the session had
/// issued it: the way a test reaches a token for a connection the daemon would
/// never offer one.
#[cfg(test)]
pub(super) fn plant_challenge(
    session: &OperatorSession,
    token: &str,
    statement: [u8; 32],
    reasons: Vec<String>,
) {
    lock_or_recover(&session.challenges).insert(
        token.to_string(),
        IssuedChallenge {
            statement,
            reasons,
            expires_at: Instant::now() + DEFAULT_CONFIRMATION_TTL,
            sequence: 0,
        },
        Instant::now(),
    );
}
