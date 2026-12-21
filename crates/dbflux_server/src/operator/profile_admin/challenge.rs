//! The typed confirmation a production connection's removal needs.
//!
//! It is the statement confirmation's rule applied to a removal: the daemon
//! issues a challenge (a token and the phrase to type, which is the
//! connection's name), the desktop sends the removal again with the token and
//! what was typed, and the daemon checks both itself. The token is single-use
//! — a wrong phrase, a replay and a guess all cost it — and it is bound to
//! the protocol connection and the connection profile it was issued for.
//! Nothing the client says about the environment is read.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use dbflux_core::ConnectionProfile;
use dbflux_ipc::daemon_socket::{ConfirmationChallenge, StatementConfirmation, error_code};

use super::is_production;
use crate::operator::{
    ChannelError, ClientFeatures, ConnectionIdentity, OperatorServer, lock_or_recover, random_token,
};

/// What the challenge of a removal tells the operator it is for.
pub(super) const REMOVAL_REASON: &str = "production_removal";

/// How many unspent removal challenges the daemon keeps; the oldest goes
/// first.
const MAX_REMOVAL_CHALLENGES: usize = 32;

struct IssuedRemoval {
    profile_id: uuid::Uuid,
    connection_id: u64,
    expires_at: Instant,
    sequence: u64,
}

/// The removal challenges issued and not yet spent.
#[derive(Default)]
pub(crate) struct RemovalChallenges {
    issued: HashMap<String, IssuedRemoval>,
    next_sequence: u64,
}

impl RemovalChallenges {
    fn sweep(&mut self, now: Instant) {
        self.issued.retain(|_, issued| issued.expires_at > now);
    }

    fn insert(&mut self, token: String, mut issued: IssuedRemoval, now: Instant) {
        self.sweep(now);
        while self.issued.len() >= MAX_REMOVAL_CHALLENGES {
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
        issued.sequence = self.next_sequence;
        self.next_sequence += 1;
        self.issued.insert(token, issued);
    }
}

/// Why a removal's confirmation was turned away.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ConfirmationFailure {
    UnknownOrUsed,
    Expired,
    OtherProfile,
    WrongPhrase,
    NotDeclared,
}

impl ConfirmationFailure {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::UnknownOrUsed => "refused:unknown_or_used",
            Self::Expired => "refused:expired",
            Self::OtherProfile => "refused:other_profile",
            Self::WrongPhrase => "refused:wrong_phrase",
            Self::NotDeclared => "refused:not_declared",
        }
    }

    fn explanation(self) -> &'static str {
        match self {
            Self::UnknownOrUsed => {
                "the token is not one this connection was issued, or was already used"
            }
            Self::Expired => "the token expired",
            Self::OtherProfile => "the token was issued for another connection",
            Self::WrongPhrase => "what was typed is not the connection's name",
            Self::NotDeclared => {
                "this connection did not declare the typed_confirmation capability"
            }
        }
    }
}

impl OperatorServer {
    /// A challenge for removing `profile`, or `None` when the client cannot
    /// confirm or the profile has no name to type.
    pub(super) fn issue_removal_challenge(
        &self,
        identity: ConnectionIdentity,
        features: ClientFeatures,
        profile: &ConnectionProfile,
    ) -> Option<ConfirmationChallenge> {
        if !features.typed_confirmation || profile.name.is_empty() {
            return None;
        }
        let token = random_token()?;
        let now = Instant::now();
        lock_or_recover(&self.removal_challenges).insert(
            token.clone(),
            IssuedRemoval {
                profile_id: profile.id,
                connection_id: identity.connection_id,
                expires_at: now + self.confirmation_ttl,
                sequence: 0,
            },
            now,
        );
        Some(ConfirmationChallenge {
            token,
            phrase: profile.name.clone(),
            reasons: vec![REMOVAL_REASON.to_string()],
            expires_in_ms: duration_ms(self.confirmation_ttl),
        })
    }

    /// Lets the removal through when `profile` needs no confirmation or the
    /// one presented answers a challenge this connection was issued for it;
    /// otherwise refuses with a fresh challenge. The presented token is spent
    /// whatever the outcome.
    pub(super) fn require_removal_confirmation(
        &self,
        identity: ConnectionIdentity,
        features: ClientFeatures,
        profile: &ConnectionProfile,
        presented: Option<StatementConfirmation>,
    ) -> Result<(), (ConfirmationFailure, ChannelError)> {
        if !is_production(profile) {
            return Ok(());
        }
        let Some(presented) = presented else {
            let challenge = self.issue_removal_challenge(identity, features, profile);
            let message = if challenge.is_some() {
                format!(
                    "'{}' is a production connection; type its name and send the removal again \
                     with the token",
                    profile.name
                )
            } else {
                format!(
                    "'{}' is a production connection and removing it needs a typed \
                     confirmation, which this connection cannot give; nothing was removed",
                    profile.name
                )
            };
            return Err((
                ConfirmationFailure::UnknownOrUsed,
                ChannelError::new(error_code::CONFIRMATION_REQUIRED, message)
                    .with_challenge(challenge),
            ));
        };
        match self.spend_removal_confirmation(identity, features, profile, &presented) {
            Ok(()) => Ok(()),
            Err(failure) => {
                let challenge = self.issue_removal_challenge(identity, features, profile);
                Err((
                    failure,
                    ChannelError::new(
                        error_code::CONFIRMATION_REFUSED,
                        format!(
                            "the confirmation was refused ({}) and nothing was removed; the \
                             token is spent",
                            failure.explanation()
                        ),
                    )
                    .with_challenge(challenge),
                ))
            }
        }
    }

    fn spend_removal_confirmation(
        &self,
        identity: ConnectionIdentity,
        features: ClientFeatures,
        profile: &ConnectionProfile,
        presented: &StatementConfirmation,
    ) -> Result<(), ConfirmationFailure> {
        if !features.typed_confirmation {
            return Err(ConfirmationFailure::NotDeclared);
        }
        let now = Instant::now();
        let mut store = lock_or_recover(&self.removal_challenges);
        let issued = store.issued.remove(&presented.token);
        store.sweep(now);
        let issued = issued.ok_or(ConfirmationFailure::UnknownOrUsed)?;
        if issued.expires_at <= now {
            return Err(ConfirmationFailure::Expired);
        }
        if issued.connection_id != identity.connection_id || issued.profile_id != profile.id {
            return Err(ConfirmationFailure::OtherProfile);
        }
        if presented.phrase.is_empty() || presented.phrase != profile.name {
            return Err(ConfirmationFailure::WrongPhrase);
        }
        Ok(())
    }
}

fn duration_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}
