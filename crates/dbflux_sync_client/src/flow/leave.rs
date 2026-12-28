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
//!
//! From [`Leaving::finish`] on no other flow of the account goes on. While the
//! keys are still there, [`cancel`] takes the decision back.
//!
//! Of what the person was not yet shown (see [`Saved::notices`]), leaving drops
//! [`Notice::KeysNotOpened`], which only matters to a member, and keeps what is
//! about a device that may be left in the account: each names its account.

use std::collections::BTreeMap;

use dbflux_sync_protocol::{CollectionName, DeviceId, DeviceName, IdentityOp, Signer};
use serde::{Deserialize, Serialize};

use super::{
    FlowError, Host, LostKey, Member, Notice, Running, Saved, change::in_chain, wrap::wrap_missing,
};
use crate::{
    copy::{CopyStore, Messages},
    replica::Replica,
    session::Session,
};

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
    /// Whether this device stays in the list until another one revokes it.
    /// `None`: [`forget`] does not know, because the copy says that it was
    /// revoked, or cannot be read. [`revoked`] then says more.
    pub listed: Option<bool>,
    /// No other device is active: from then on only the 24 words open the
    /// account. `false` also where that is not known, as for [`forget`].
    pub only_words_left: bool,
    /// Keys this device cannot open, and so did not pass on.
    pub unopened: Vec<LostKey>,
    pub unfinished: Unfinished,
    /// What the person is to be told once this device is gone: that it stays
    /// listed, and what that leaves undone.
    left_behind: Vec<Notice>,
    /// Who revoked this device and when, by the entry of the verified chain.
    /// The time is what its signer wrote. Only [`revoked`] gives it.
    pub revoked_by: Option<RevokedBy>,
    /// What the application knows the device of [`Leaving::revoked_by`] to be
    /// called. It is saved with the notice of the revocation.
    pub revoked_by_name: Option<DeviceName>,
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
    let member = saved.staying()?;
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
    // It passes keys on and revokes nothing, so the account still lists this
    // device.
    let listed = identity.revocation(&member.device_id).is_none();
    let left_behind = listed.then_some(Notice::LeftListed {
        account_id: member.account_id,
        device_id: member.device_id,
    });

    Ok(Leaving {
        host,
        member,
        wipe: false,
        listed: Some(true),
        only_words_left,
        unopened,
        unfinished,
        left_behind: left_behind.into_iter().collect(),
        revoked_by: None,
        revoked_by_name: None,
    })
}

/// Without the server, or with the keys gone. Nothing is sent. It takes what is
/// pending with it, which [`Leaving::unfinished`] says. `copy` is only read.
pub fn forget(host: Host, copy: &impl CopyStore) -> Result<Leaving, FlowError> {
    let saved = host.saved()?;
    let member = saved.member.ok_or(FlowError::NotMember)?;
    let unfinished = Unfinished::of(&saved);
    let messages = copy.load().ok();
    let messages = messages.as_ref();
    let revoked = |device| messages.is_some_and(|held| revokes(held, device));

    Ok(Leaving {
        host,
        member,
        wipe: false,
        // What is read here is not verified, so it takes back a "listed" and
        // never claims the opposite.
        listed: messages
            .is_some_and(|held| !revokes(held, member.device_id))
            .then_some(true),
        only_words_left: false,
        unopened: Vec::new(),
        unfinished,
        left_behind: left_behind(&saved, member, revoked),
        revoked_by: None,
        revoked_by_name: None,
    })
}

/// What leaving without the server has to say afterwards. A device that the
/// copy has as revoked is not named.
fn left_behind(saved: &Saved, member: Member, revoked: impl Fn(DeviceId) -> bool) -> Vec<Notice> {
    let account_id = member.account_id;
    let mut notices = Vec::new();

    // Also when the copy cannot be read: it is listed as far as anyone knows.
    if !revoked(member.device_id) {
        notices.push(Notice::LeftListed {
            account_id,
            device_id: member.device_id,
        });
    }
    if let Some(record) = &saved.revocation {
        let decided = std::iter::once(record.target).chain(record.then.iter().copied());
        notices.extend(decided.filter(|device| !revoked(*device)).map(|device_id| {
            Notice::RevocationLeft {
                account_id,
                device_id,
            }
        }));
    }
    if let Some((_, device_id)) = saved.approval()
        && !revoked(device_id)
    {
        notices.push(Notice::ApprovalLeft {
            account_id,
            device_id,
        });
    }

    notices
}

/// After a pull that gave [`Pulled::Revoked`](crate::Pulled::Revoked): the
/// chain that `replica` verified revokes this device.
pub fn revoked<S: CopyStore>(host: Host, replica: &Replica<S>) -> Result<Leaving, FlowError> {
    let saved = host.saved()?;
    let member = saved.member.ok_or(FlowError::NotMember)?;
    let identity = replica
        .identity()
        .filter(|identity| identity.account_id() == member.account_id)
        .ok_or(FlowError::NotRevoked)?;
    let revocation = identity
        .revocation(&member.device_id)
        .ok_or(FlowError::NotRevoked)?;
    let wipe = revocation.wipe;
    let revoked_by = replica
        .identity_entry(revocation.seq)?
        .filter(|entry| in_chain(entry, identity))
        .map(|entry| RevokedBy {
            signer: entry.signer,
            at_ms: entry.created_at_ms,
        });
    let unfinished = Unfinished::of(&saved);

    Ok(Leaving {
        host,
        member,
        wipe,
        listed: Some(false),
        only_words_left: false,
        unopened: Vec::new(),
        unfinished,
        left_behind: Vec::new(),
        revoked_by,
        revoked_by_name: None,
    })
}

/// Whether the copy has the revocation of `device`.
fn revokes(messages: &Messages, device: DeviceId) -> bool {
    messages.identity.iter().any(|entry| {
        matches!(&entry.op, IdentityOp::RevokeDevice { device_id, .. } if *device_id == device)
    })
}

/// Takes back a [`Leaving::finish`] that did not end. `false` if the keys are
/// gone already: then only deleting the rest is left, which [`resume`] does.
/// [`FlowError::InProgress`] at once while they are being deleted.
///
/// [`resume`]: super::resume
pub fn cancel(host: &Host) -> Result<bool, FlowError> {
    let member = host.saved()?.member.ok_or(FlowError::NotMember)?;
    let _step = Running::claim_step(member.device_id).ok_or(FlowError::InProgress)?;
    // Read after the claim: a deletion may have just ended.
    let saved = host.saved()?;
    if saved.member != Some(member) {
        return Err(FlowError::NotMember);
    }
    if !saved.leaving {
        return Ok(true);
    }
    if host.keys_are_gone(member)? {
        return Ok(false);
    }
    host.update(|saved| {
        if saved.member != Some(member) {
            return Err(FlowError::NotMember);
        }
        saved.leaving = false;
        let added = std::mem::take(&mut saved.told_leaving);
        saved.notices.retain(|notice| !added.contains(notice));
        Ok(())
    })?;

    Ok(true)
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
    /// Saves what the person has to be told of the revocation that
    /// [`revoked`] found, with what is about to be deleted by kind. Call it
    /// before anything is deleted, all of it at once. `false` if it was saved
    /// before: its counts change only if there is still something to delete,
    /// which says that the first deletion was not done.
    pub fn tell_revoked(&self, deleted: BTreeMap<CollectionName, u64>) -> Result<bool, FlowError> {
        let member = self.member;
        let mut new = false;
        self.host.update_member(member, |saved| {
            let told = saved.notices.iter_mut().find_map(|notice| match notice {
                Notice::Revoked {
                    device_id, deleted, ..
                } if *device_id == member.device_id => Some(deleted),
                _ => None,
            });
            new = told.is_none();
            if let Some(told) = told {
                if deleted.values().any(|count| *count > 0) {
                    *told = deleted;
                }
            } else {
                // Nothing else is left to say about this device.
                saved
                    .notices
                    .retain(|notice| !notice.is_only_about(member.device_id));
                saved.tell(Notice::Revoked {
                    account_id: member.account_id,
                    device_id: member.device_id,
                    by: self.revoked_by.clone(),
                    by_name: self.revoked_by_name.clone().map(Into::into),
                    deleted,
                });
            }
            Ok(())
        })?;

        Ok(new)
    }

    /// Deletes the keys, the copy and the record, in that order. That it began
    /// is saved first, so that a cut is finished by running this again from a
    /// new step, or by [`resume`](super::resume) at the next start.
    ///
    /// [`FlowError::LeavingChanged`] if [`Leaving::unfinished`] is not what is
    /// saved now: nothing is deleted, and the person is told again.
    pub fn finish(self, copy: &impl CopyStore) -> Result<(), FlowError> {
        self.host.update(|saved| {
            if saved.member != Some(self.member) {
                return Err(FlowError::NotMember);
            }
            if Unfinished::of(saved) != self.unfinished {
                return Err(FlowError::LeavingChanged);
            }
            saved.leaving = true;
            // With the first save of the leaving, so that no cut loses it.
            for notice in &self.left_behind {
                if !saved.notices.contains(notice) {
                    saved.told_leaving.push(notice.clone());
                }
                saved.tell(notice.clone());
            }
            Ok(())
        })?;

        delete(&self.host, self.member, copy)
    }
}

/// Once [`Saved::leaving`] is set. It and [`cancel`] exclude each other, and what
/// was cancelled just before is not deleted.
pub(super) fn delete(host: &Host, member: Member, copy: &impl CopyStore) -> Result<(), FlowError> {
    let _step = Running::claim_step(member.device_id).ok_or(FlowError::InProgress)?;
    let saved = host.saved()?;
    if saved.member != Some(member) || !saved.leaving {
        return Err(FlowError::InProgress);
    }
    host.drop_keys(&host.key_of(member))?;
    copy.clear()?;

    host.update(|saved| {
        if saved.member == Some(member) && saved.leaving {
            let mut notices = std::mem::take(&mut saved.notices);
            notices.retain(|notice| !matches!(notice, Notice::KeysNotOpened { .. }));
            *saved = Saved {
                notices,
                ..Saved::default()
            };
        }
        Ok(())
    })
}

opaque_debug!(Leaving);
