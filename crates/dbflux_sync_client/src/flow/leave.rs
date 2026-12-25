//! Sync is turned off on this device: its keys, its copy and its record are
//! deleted. The data of the application is not held by this crate, which only
//! says what is to become of it.
//!
//! Three steps give a [`Leaving`], which says what leaving does and deletes
//! nothing until [`Leaving::finish`]:
//!
//! - [`turn_off`] is the orderly way. It first passes on every key this device
//!   holds (see [`wrap`](super::wrap)). The device stays in the list: a server
//!   deletes every wrap a revoked device sent, and nobody else can send them
//!   again for it, so a device that revoked itself would take those keys from
//!   the others and from recovery. Another device revokes it, which wraps them
//!   again first (see [`revoke`](super::revoke)).
//! - [`forget`] needs neither the server nor the keys, and passes nothing on.
//!   Only the person chooses it.
//! - [`revoked`] follows a revocation of this device that the verified chain
//!   has. No answer of a server alone leads here.

use dbflux_sync_protocol::{DeviceId, Signer};

use super::{FlowError, Host, LostKey, Member, Saved, wrap::wrap_missing};
use crate::{copy::CopyStore, replica::Replica, session::Session};

/// What is saved of other flows and is forgotten with the account.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Unfinished {
    /// Both the old words and the new ones are to be kept.
    pub change: bool,
    /// The new words of a change closed before its outcome may work too.
    pub stopped_change: bool,
    /// The device an approval may have added, to revoke from another one.
    pub approval: Option<DeviceId>,
    /// The keys were to be rotated, and no other device knows it.
    pub rotation: bool,
    /// The device that was to be revoked: another one has to do it.
    pub revocation: Option<DeviceId>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevokedBy {
    pub signer: Signer,
    pub at_ms: i64,
}

/// What this device leaves.
pub struct Leaving {
    host: Host,
    member: Member,
    /// A revocation orders the data that came from the spaces to be deleted.
    /// The application does that, or what the person chose when nothing
    /// orders it, before [`Leaving::finish`]: nothing says it afterwards.
    pub wipe: bool,
    /// This device stays in the list until another one revokes it.
    pub listed: bool,
    /// No other device is active: from then on only the 24 words open the
    /// account. `false` also where that is not known, as for [`forget`].
    pub only_words_left: bool,
    /// Keys this device cannot open, and so did not pass on.
    pub unopened: Vec<LostKey>,
    pub unfinished: Unfinished,
    /// Who revoked this device and when, by the entry of the verified chain.
    /// The time is what its signer wrote. Only [`revoked`] gives it.
    pub revoked_by: Option<RevokedBy>,
}

/// Passes the keys on. It changes nothing else, and after an error it is run
/// again. It does not start while a change of the words, an approval, a
/// revocation or a rotation is saved: only this device knows how each of them
/// is to be finished.
pub fn turn_off<S: CopyStore>(
    host: Host,
    replica: &mut Replica<S>,
    session: &mut Session,
) -> Result<Leaving, FlowError> {
    let saved = host.saved()?;
    let member = saved.member.ok_or(FlowError::NotMember)?;
    let unfinished = Unfinished::of(&saved);
    if unfinished.change {
        return Err(FlowError::ChangePending);
    }
    if unfinished.approval.is_some() {
        return Err(FlowError::ApprovalPending);
    }
    if unfinished.revocation.is_some() {
        return Err(FlowError::RevocationPending);
    }
    if unfinished.rotation {
        return Err(FlowError::RotationPending);
    }
    let unopened = wrap_missing(&host, replica, session)?;
    let identity = replica.identity().ok_or(FlowError::NotMember)?;
    let only_words_left = identity.active_devices().count() == 1;

    Ok(Leaving {
        host,
        member,
        wipe: false,
        listed: true,
        only_words_left,
        unopened,
        unfinished,
        revoked_by: None,
    })
}

/// Without the server, or with the keys gone. Nothing is sent. It takes what is
/// pending with it, which [`Leaving::unfinished`] says.
pub fn forget(host: Host) -> Result<Leaving, FlowError> {
    let saved = host.saved()?;
    let member = saved.member.ok_or(FlowError::NotMember)?;
    let unfinished = Unfinished::of(&saved);

    Ok(Leaving {
        host,
        member,
        wipe: false,
        listed: true,
        only_words_left: false,
        unopened: Vec::new(),
        unfinished,
        revoked_by: None,
    })
}

/// After a pull that gave [`Pulled::Revoked`](crate::Pulled::Revoked): the
/// chain that `replica` verified revokes this device.
pub fn revoked<S: CopyStore>(host: Host, replica: &Replica<S>) -> Result<Leaving, FlowError> {
    let saved = host.saved()?;
    let member = saved.member.ok_or(FlowError::NotMember)?;
    let revocation = replica
        .identity()
        .filter(|identity| identity.account_id() == member.account_id)
        .and_then(|identity| identity.revocation(&member.device_id))
        .ok_or(FlowError::NotRevoked)?;
    let wipe = revocation.wipe;
    let revoked_by = replica
        .identity_entry(revocation.seq)?
        .map(|entry| RevokedBy {
            signer: entry.signer,
            at_ms: entry.created_at_ms,
        });
    let unfinished = Unfinished::of(&saved);

    Ok(Leaving {
        host,
        member,
        wipe,
        listed: false,
        only_words_left: false,
        unopened: Vec::new(),
        unfinished,
        revoked_by,
    })
}

impl Unfinished {
    fn of(saved: &Saved) -> Self {
        Self {
            change: saved.change.is_some(),
            stopped_change: !saved.stopped.is_empty(),
            approval: saved.approval().map(|(_, device)| device),
            rotation: saved.rotation.is_some(),
            revocation: saved.revocation.as_ref().map(|record| record.target),
        }
    }
}

impl Leaving {
    /// Deletes the keys, the copy and the record, in that order. That it began
    /// is saved first, so that a cut is finished by running this again from a
    /// new step, or by [`resume`](super::resume) at the next start.
    pub fn finish(self, copy: &impl CopyStore) -> Result<(), FlowError> {
        self.host.update(|saved| {
            if saved.member != Some(self.member) {
                return Err(FlowError::NotMember);
            }
            saved.leaving = true;
            Ok(())
        })?;

        delete(&self.host, self.member, copy)
    }
}

/// Once [`Saved::leaving`] is set.
pub(super) fn delete(host: &Host, member: Member, copy: &impl CopyStore) -> Result<(), FlowError> {
    host.drop_keys(&host.key_of(member))?;
    copy.clear()?;

    host.update(|saved| {
        if saved.member == Some(member) && saved.leaving {
            *saved = Saved::default();
        }
        Ok(())
    })
}

opaque_debug!(Leaving);
