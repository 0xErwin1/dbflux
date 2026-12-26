//! A key can be introduced while another device adds a device or changes the
//! words, and then lacks a wrap (README "Missing wraps"). [`wrap_missing`] is
//! a step of its own that any member runs. It wraps nothing to a device whose
//! revocation is saved.
//!
//! The server shows a device only the wraps addressed to it, so a wrap of every
//! key goes to the newest recovery key and to every active device, this one too:
//! a revocation of whoever sent its only wrap would otherwise take the key. It
//! keeps the first one of a key, recipient and sender, and ignores the rest.

use std::collections::{BTreeMap, BTreeSet};

use dbflux_sync_crypto::{DeviceKeys, RecordCipher, RecordIdsKey, SpaceKey, WrapRecipient};
use dbflux_sync_protocol::{DeviceId, KeyId, SpaceId};

use super::{
    FlowError, Host, LostKey, Member,
    build::{Wrapper, author},
    keys::{Opener, open_keys},
    pull,
};
use crate::{
    copy::CopyStore,
    error::{ApiError, Refusal},
    replica::Replica,
    session::Session,
};

/// How often it is tried again when a key was retired or a device revoked
/// meanwhile.
const ROUNDS: usize = 3;

/// Wraps what this device holds. Gives the keys it could not wrap, because it
/// cannot open them itself; they do not stop the others. After an error, run it
/// again. A key introduced after its pull is left for the next run.
pub fn wrap_missing<S: CopyStore>(
    host: &Host,
    replica: &mut Replica<S>,
    session: &mut Session,
) -> Result<Vec<LostKey>, FlowError> {
    let member = host.saved()?.staying()?;
    Host::require_own(member, replica, session)?;
    let keys = host.member_keys(member)?;

    for _ in 1..ROUNDS {
        match pass(host, member, &keys, replica, session) {
            Err(FlowError::Api(ApiError::Refused(Refusal::Rejected))) => {}
            passed => return passed,
        }
    }

    pass(host, member, &keys, replica, session)
}

/// One list for each space and recipient, so that a refused one does not keep
/// back the others. Recovery and this device come first: their wraps count
/// against no quota, and this device keeps a wrap of its own of what it may
/// have from one other device only. Nothing goes to the device that is being
/// revoked, as it is saved after the pull. A wrap that is on its way when the
/// person decides opens nothing for long: the rotation replaces the key.
fn pass<S: CopyStore>(
    host: &Host,
    member: Member,
    keys: &DeviceKeys,
    replica: &mut Replica<S>,
    session: &mut Session,
) -> Result<Vec<LostKey>, FlowError> {
    pull(replica, session)?;
    let held = held_keys(replica, session, member.device_id, keys)?;
    let except = host
        .saved_for(member)?
        .revocation
        .map(|record| record.target);
    let identity = replica.identity().ok_or(FlowError::NotMember)?;
    let account_id = identity.account_id();
    let writer = Wrapper {
        keys,
        sender: author(identity, member.device_id),
    };
    let recovery = WrapRecipient::Recovery {
        account_id,
        kem_public: identity.recovery_kem_public(),
    };
    let own = keys.entry(member.device_id);
    let own = WrapRecipient::Device {
        account_id,
        device: &own,
    };
    let recipients: Vec<_> = [recovery, own]
        .into_iter()
        .chain(
            identity
                .active_devices()
                .filter(|device| device.device_id != member.device_id)
                .filter(|device| Some(device.device_id) != except)
                .map(|device| WrapRecipient::Device { account_id, device }),
        )
        .collect();
    let mut refused = None;

    for recipient in &recipients {
        for (space_id, opened) in &held.opened {
            match put_wraps(&writer, replica, session, *space_id, opened, *recipient) {
                Ok(()) => {}
                Err(FlowError::Api(error @ ApiError::Refused(Refusal::Rejected))) => {
                    refused = Some(error);
                }
                Err(error) => return Err(error),
            }
        }
    }

    match refused {
        Some(error) => Err(error.into()),
        None => Ok(held.lost),
    }
}

fn put_wraps<S: CopyStore>(
    writer: &Wrapper<'_>,
    replica: &Replica<S>,
    session: &mut Session,
    space_id: SpaceId,
    keys: &[SpaceKey],
    recipient: WrapRecipient<'_>,
) -> Result<(), FlowError> {
    let Some((space, _)) = replica.space(&space_id) else {
        return Ok(());
    };
    session.put_key_wraps(space_id, &writer.wrap_all(space, keys, recipient)?)?;

    Ok(())
}

/// Every key this device holds, to `target`, which was passed none while its
/// revocation was saved. The caller has pulled, and the chain does not revoke
/// it.
pub(crate) fn wrap_held_back<S: CopyStore>(
    member: Member,
    keys: &DeviceKeys,
    target: DeviceId,
    replica: &mut Replica<S>,
    session: &mut Session,
) -> Result<(), FlowError> {
    for round in 1.. {
        let held = held_keys(replica, session, member.device_id, keys)?;
        let identity = replica.identity().ok_or(FlowError::NotMember)?;
        let Some(device) = identity
            .active_devices()
            .find(|device| device.device_id == target)
        else {
            break;
        };
        let writer = Wrapper {
            keys,
            sender: author(identity, member.device_id),
        };
        let recipient = WrapRecipient::Device {
            account_id: identity.account_id(),
            device,
        };
        let passed = held.opened.iter().try_for_each(|(space_id, opened)| {
            put_wraps(&writer, replica, session, *space_id, opened, recipient)
        });

        match passed {
            // A key was retired meanwhile: the next round sees it.
            Err(FlowError::Api(ApiError::Refused(Refusal::Rejected))) if round < ROUNDS => {
                pull(replica, session)?;
            }
            passed => return passed,
        }
    }

    Ok(())
}

/// What is passed on before `target` is revoked, as a server then deletes every
/// wrap it sent: every key this device holds, to recovery and to every other
/// device, and to this one each key it has from the target alone.
///
/// A spent quota does not stop it: the wraps to recovery and to this device are
/// free, and the other devices get theirs afterwards, from this one.
pub(crate) fn wrap_before_revoking<S: CopyStore>(
    member: Member,
    keys: &DeviceKeys,
    target: DeviceId,
    replica: &Replica<S>,
    session: &mut Session,
) -> Result<Held, FlowError> {
    let held = held_keys(replica, session, member.device_id, keys)?;
    let identity = replica.identity().ok_or(FlowError::NotMember)?;
    let account_id = identity.account_id();
    let writer = Wrapper {
        keys,
        sender: author(identity, member.device_id),
    };
    let recovery = WrapRecipient::Recovery {
        account_id,
        kem_public: identity.recovery_kem_public(),
    };

    for (space_id, opened) in &held.opened {
        put_wraps(&writer, replica, session, *space_id, opened, recovery)?;
    }
    let own = keys.entry(member.device_id);
    let own = WrapRecipient::Device {
        account_id,
        device: &own,
    };
    for (space_id, opened) in &held.opened {
        let Some((space, _)) = replica.space(space_id) else {
            continue;
        };
        let mut staying = session.key_wraps(*space_id)?;
        staying.retain(|wrap| wrap.sender.device_id != target);
        let opener = Opener::Device(member.device_id, keys);
        let (_, without) = open_keys(&staying, space, identity, &opener, &BTreeSet::new());
        let wraps = opened
            .iter()
            .filter(|key| without.iter().any(|lost| lost.key_id == key.key_id()))
            .map(|key| writer.wrap(space, key, own))
            .collect::<Result<Vec<_>, _>>()?;
        if !wraps.is_empty() {
            session.put_key_wraps(*space_id, &wraps)?;
        }
    }
    let others = identity
        .active_devices()
        .filter(|device| device.device_id != member.device_id && device.device_id != target);
    'others: for device in others {
        let recipient = WrapRecipient::Device { account_id, device };
        for (space_id, opened) in &held.opened {
            match put_wraps(&writer, replica, session, *space_id, opened, recipient) {
                Err(FlowError::Api(ApiError::Wait { .. })) => break 'others,
                passed => passed?,
            }
        }
    }

    Ok(held)
}

/// The keys that are not retired, as this device holds them.
pub(crate) struct Held {
    /// Only spaces of which it opened a key.
    pub(crate) opened: BTreeMap<SpaceId, Vec<SpaceKey>>,
    pub(crate) lost: Vec<LostKey>,
}

impl Held {
    /// What seals and opens under the records key `key_id`, if it is held, and
    /// the record-ids key with it.
    pub(crate) fn cipher(
        &self,
        space_id: SpaceId,
        key_id: KeyId,
    ) -> Result<Option<RecordCipher>, FlowError> {
        let records = self.keys(&space_id).iter().find_map(|key| match key {
            SpaceKey::Records(records) if records.key_id() == key_id => Some(records),
            _ => None,
        });

        match (records, self.record_ids(&space_id)) {
            (Some(records), Some(ids)) => Ok(Some(RecordCipher::new(space_id, records, ids)?)),
            _ => Ok(None),
        }
    }

    pub(crate) fn record_ids(&self, space_id: &SpaceId) -> Option<&RecordIdsKey> {
        self.keys(space_id).iter().find_map(|key| match key {
            SpaceKey::RecordIds(ids) => Some(ids),
            _ => None,
        })
    }

    pub(crate) fn keys(&self, space_id: &SpaceId) -> &[SpaceKey] {
        self.opened.get(space_id).map_or(&[], Vec::as_slice)
    }
}

pub(crate) fn held_keys<S: CopyStore>(
    replica: &Replica<S>,
    session: &mut Session,
    device_id: DeviceId,
    keys: &DeviceKeys,
) -> Result<Held, FlowError> {
    let identity = replica.identity().ok_or(FlowError::NotMember)?;
    let opener = Opener::Device(device_id, keys);
    let mut held = Held {
        opened: BTreeMap::new(),
        lost: Vec::new(),
    };

    for space_id in replica.space_ids() {
        let Some((space, _)) = replica.space(&space_id) else {
            continue;
        };
        let wraps = session.key_wraps(space_id)?;
        let (opened, lost) = open_keys(&wraps, space, identity, &opener, &BTreeSet::new());
        held.lost.extend(lost);
        if !opened.is_empty() {
            held.opened.insert(space_id, opened);
        }
    }

    Ok(held)
}
