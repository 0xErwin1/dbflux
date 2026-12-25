//! A new device's check of an enrollment reply (README "Enrollment", Joining).

use dbflux_sync_protocol::{AccountId, DeviceEntry, EnrollmentReply, Hash, Head};

use crate::{
    Feed, IdentityChain, SpaceChain,
    error::{Error, Subject},
};

/// Whether what the server shows is what the active device saw. `identity` is
/// the chain of the account the server showed, `device` what the new device
/// generated, and `spaces` the chains and feeds it verified.
///
/// A chain that ends before a named head gives
/// [`Error::JoinHeadNotReached`]: fetch and check again. Passing does not say
/// whose account this is: before uploading anything the new device still has the
/// user compare the account check code with the active device's.
pub fn verify_join(
    reply: &EnrollmentReply,
    device: &DeviceEntry,
    identity: &IdentityChain,
    spaces: &[(&SpaceChain, &Feed)],
) -> Result<(), Error> {
    reply
        .validate()
        .map_err(|source| Error::MalformedReply { source })?;
    check_account(reply.account_id, identity.account_id())?;

    let identity_seq = reply.identity_head.seq;
    check_named(
        Subject::IdentityEntry,
        reply.identity_head,
        identity.head().seq,
        identity.hash_at(identity_seq),
    )?;

    let device_id = device.device_id;

    if identity.device_entry(&device_id) != Some(device)
        || !identity.is_active_at(&device_id, identity_seq)
    {
        return Err(Error::JoinDeviceMismatch { device_id });
    }

    if identity.revocation(&device_id).is_some() {
        return Err(Error::JoinDeviceRevoked { device_id });
    }

    for heads in &reply.spaces {
        let space_id = heads.space_id;
        let (space, feed) = spaces
            .iter()
            .find(|(space, _)| space.space_id() == space_id)
            .ok_or(Error::JoinSpaceMissing { space_id })?;

        check_account(reply.account_id, space.member())?;
        feed.check_space(space)?;
        check_named(
            Subject::SpaceEntry,
            heads.space_head,
            space.head().seq,
            space.hash_at(heads.space_head.seq),
        )?;
        check_named(
            Subject::Commit,
            heads.feed_head,
            feed.head().seq,
            feed.hash_at(heads.feed_head.seq),
        )?;
    }

    Ok(())
}

fn check_account(expected: AccountId, found: AccountId) -> Result<(), Error> {
    if expected != found {
        return Err(Error::OtherAccount { expected, found });
    }

    Ok(())
}

/// `held` is the hash the chain, which ends at `head`, has at the named seq.
fn check_named(subject: Subject, named: Head, head: u64, held: Option<Hash>) -> Result<(), Error> {
    match held {
        None => Err(Error::JoinHeadNotReached {
            subject,
            named: named.seq,
            head,
        }),
        Some(hash) if hash != named.hash => Err(Error::JoinHeadMismatch {
            subject,
            seq: named.seq,
        }),
        Some(_) => Ok(()),
    }
}

#[cfg(test)]
mod tests;
