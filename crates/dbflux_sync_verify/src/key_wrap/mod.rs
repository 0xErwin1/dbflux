//! Acceptance of a key wrap (README "Key wraps").

use dbflux_sync_protocol::{DeviceId, KeyRecipient, KeyWrap};

use crate::{
    IdentityChain, SpaceChain, crypto,
    error::{Error, Subject},
};

/// Who is reading a wrap, within the account of the identity chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reader {
    Device(DeviceId),
    /// The holder of the recovery phrase. The caller checks with
    /// [`IdentityChain::has_recovery_keys`] that the phrase derives the chain's
    /// newest keys.
    Recovery,
}

/// Whether `reader` may use `wrap`. `identity` must be the newest chain the
/// reader has verified, containing the head `space` relied on. Unwrapping is not done here. Errors name the
/// wrap's `space_seq`.
pub fn verify_key_wrap(
    wrap: &KeyWrap,
    space: &SpaceChain,
    identity: &IdentityChain,
    reader: Reader,
) -> Result<(), Error> {
    let seq = wrap.space_seq;
    let malformed = |source| Error::Malformed {
        subject: Subject::KeyWrap,
        seq,
        source,
    };

    identity.check_continues(space.member(), space.relied_identity())?;
    wrap.validate().map_err(malformed)?;
    space.verify_cutoffs(identity, space.len())?;
    check_recipient(wrap, identity, reader)?;

    match space.hash_at(seq) {
        None => {
            return Err(Error::UnknownSpaceSeq {
                subject: Subject::KeyWrap,
                seq,
                space_seq: seq,
            });
        }
        Some(hash) if hash != wrap.space_head => {
            return Err(Error::SpaceHeadMismatch {
                subject: Subject::KeyWrap,
                seq,
                space_seq: seq,
            });
        }
        Some(_) => {}
    }

    check_key(wrap, space)?;

    if wrap.sender.account_id != space.member() {
        return Err(Error::ForeignAccount {
            subject: Subject::KeyWrap,
            seq,
            account_id: wrap.sender.account_id,
        });
    }

    let public = identity.verify_author(Subject::KeyWrap, seq, &wrap.sender)?;
    let device_id = wrap.sender.device_id;

    if identity.revocation(&device_id).is_some() {
        return Err(Error::WrapSenderRevoked { seq, device_id });
    }

    let input = wrap.signature_input(&space.space_id()).map_err(malformed)?;

    if !crypto::verify(&public, &input, &wrap.signature) {
        return Err(Error::BadSignature {
            subject: Subject::KeyWrap,
            seq,
        });
    }

    Ok(())
}

fn check_recipient(wrap: &KeyWrap, identity: &IdentityChain, reader: Reader) -> Result<(), Error> {
    let account = identity.account_id();
    let expected = match reader {
        Reader::Device(device_id) => KeyRecipient::Device {
            account_id: account,
            device_id,
        },
        Reader::Recovery => KeyRecipient::Recovery {
            account_id: account,
            recovery_kem_public: identity.recovery_kem_public(),
        },
    };

    if wrap.recipient != expected {
        return Err(Error::WrapNotForReader {
            seq: wrap.space_seq,
        });
    }

    Ok(())
}

fn check_key(wrap: &KeyWrap, space: &SpaceChain) -> Result<(), Error> {
    let seq = wrap.space_seq;
    let key_id = wrap.key_id;

    if space.introduced_at(&key_id).is_none_or(|at| at > seq) {
        return Err(Error::WrapKeyNotIntroduced { seq, key_id });
    }

    if space.purpose_of(&key_id) != Some(wrap.purpose) {
        return Err(Error::WrapPurposeMismatch { seq, key_id });
    }

    if space.is_retired(&key_id) {
        return Err(Error::WrapKeyRetired { seq, key_id });
    }

    Ok(())
}

#[cfg(test)]
mod tests;
