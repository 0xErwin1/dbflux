//! What makes an empty copy trust an account. A server knows the public keys of
//! a new device, so it can make up an account that holds them: the chain alone
//! proves nothing.

use dbflux_sync_crypto::RecoveryKeys;
use dbflux_sync_protocol::{DeviceEntry, EnrollmentReply, IdentityEntry, IdentityOp, PublicKey};
use dbflux_sync_verify::{Error, verify_join};

use crate::copy::Verified;

/// What an empty copy accepts its account against: something the server cannot
/// invent. It is given to [`Replica::open`](super::Replica::open), and is needed
/// until a pull has stored the copy, so keep what it is made of until then.
#[derive(Debug, Clone)]
pub struct Anchor(Kind);

#[derive(Debug, Clone)]
enum Kind {
    Genesis(Box<IdentityEntry>),
    Reply(EnrollmentReply),
    Phrase { sign: PublicKey, kem: PublicKey },
}

/// Why what the server shows is not the account of the anchor.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AnchorError {
    #[error("the account does not start with the entry this device made")]
    Genesis,
    #[error("the account does not have the recovery phrase as its newest one")]
    Phrase,
    #[error("the account is not the one of the enrollment reply: {0}")]
    Reply(Error),
    #[error("the heads the enrollment reply names are not reached yet, pull again: {0}")]
    ReplyNotReached(Error),
}

impl Anchor {
    /// For the device that created the account: the genesis entry it made and
    /// signed itself.
    pub fn created(genesis: IdentityEntry) -> Self {
        Self(Kind::Genesis(Box::new(genesis)))
    }

    /// For a device another one approved: the reply it opened with the code.
    /// Heads it names that the server does not reach yet end in
    /// [`AnchorError::ReplyNotReached`].
    pub fn joined(reply: EnrollmentReply) -> Self {
        Self(Kind::Reply(reply))
    }

    /// For a device added with the recovery phrase: the newest recovery key of
    /// the account must be the phrase's. The verifier accepts a chain that names
    /// it only with its signature over this account, so a server cannot make one
    /// up.
    ///
    /// What this cannot detect (open question 1 of the protocol): such a device
    /// has no earlier state, so a server can show it a shorter, older prefix of
    /// the identity chain that ends before a revocation, as long as the recovery
    /// key did not change since, and can leave out a whole space.
    pub fn recovered(phrase: &RecoveryKeys) -> Self {
        Self(Kind::Phrase {
            sign: phrase.sign_public(),
            kem: phrase.kem_public(),
        })
    }

    /// [`Anchor::recovered`] from the public keys, for a recovery that goes on
    /// after its words are no longer needed.
    pub(crate) fn recovered_public(sign: PublicKey, kem: PublicKey) -> Self {
        Self(Kind::Phrase { sign, kem })
    }

    /// `first` and `verified` are what a pull into an empty copy read and
    /// verified, before it stores any of it.
    pub(crate) fn check(
        &self,
        device: &DeviceEntry,
        first: Option<&IdentityEntry>,
        verified: &Verified,
    ) -> Result<(), AnchorError> {
        match &self.0 {
            Kind::Genesis(genesis) => {
                // Only this device can have signed a genesis that names it first.
                let made_here = matches!(&genesis.op,
                    IdentityOp::Genesis { first_device, .. } if first_device == device);

                if !made_here || first != Some(genesis.as_ref()) {
                    return Err(AnchorError::Genesis);
                }
            }
            Kind::Phrase { sign, kem } => {
                let newest = verified
                    .identity
                    .as_ref()
                    .is_some_and(|identity| identity.has_recovery_keys(sign, kem));

                if !newest {
                    return Err(AnchorError::Phrase);
                }
            }
            Kind::Reply(reply) => check_reply(reply, device, verified)?,
        }

        Ok(())
    }
}

fn check_reply(
    reply: &EnrollmentReply,
    device: &DeviceEntry,
    verified: &Verified,
) -> Result<(), AnchorError> {
    let Some(identity) = &verified.identity else {
        return Err(AnchorError::Reply(Error::OtherAccount {
            expected: reply.account_id,
            found: verified.account_id,
        }));
    };
    let spaces: Vec<_> = verified
        .spaces
        .values()
        .map(|space| (&space.chain, &space.feed))
        .collect();

    verify_join(reply, device, identity, &spaces).map_err(|error| match error {
        Error::JoinHeadNotReached { .. } => AnchorError::ReplyNotReached(error),
        refused => AnchorError::Reply(refused),
    })
}
