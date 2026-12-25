//! The identity chain of one account (README "Identity chain", "Revocation").

use std::collections::BTreeMap;

use dbflux_sync_protocol::{
    AccountId, Author, DeviceEntry, DeviceId, Hash, Head, IdentityEntry, IdentityOp, PublicKey,
    Signer, SpaceCutoff, SpaceId,
};

use crate::{
    crypto,
    error::{Error, Subject},
};

/// What the entry that revoked a device says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Revocation {
    /// Seq of the revoking entry.
    pub seq: u64,
    pub wipe: bool,
    pub cutoffs: Vec<SpaceCutoff>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Device {
    entry: DeviceEntry,
    added_at: u64,
    added_by: Signer,
    revocation: Option<Revocation>,
}

/// A verified identity chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentityChain {
    account_id: AccountId,
    /// Hash of the entry at `seq` is at index `seq - 1`.
    hashes: Vec<Hash>,
    devices: BTreeMap<DeviceId, Device>,
    recovery_sign_public: PublicKey,
    recovery_kem_public: PublicKey,
    recovery_set_by: Option<Signer>,
}

fn entry_hash(account_id: &AccountId, entry: &IdentityEntry) -> Result<Hash, Error> {
    entry
        .hash_input(account_id)
        .map(|input| crypto::sha256(&input))
        .map_err(|source| malformed(entry.seq, source))
}

fn check_signature(
    account_id: &AccountId,
    entry: &IdentityEntry,
    public: &PublicKey,
) -> Result<(), Error> {
    let input = entry
        .signature_input(account_id)
        .map_err(|source| malformed(entry.seq, source))?;

    if !crypto::verify(public, &input, &entry.signature) {
        return Err(Error::BadSignature {
            subject: Subject::IdentityEntry,
            seq: entry.seq,
        });
    }

    Ok(())
}

/// An entry that names a recovery key is signed by that key too (README "Recovery
/// acceptance"): the key is public, so naming it proves nothing.
fn check_acceptance(account_id: &AccountId, entry: &IdentityEntry) -> Result<(), Error> {
    let (IdentityOp::Genesis {
        recovery_sign_public,
        recovery_acceptance,
        ..
    }
    | IdentityOp::SetRecovery {
        recovery_sign_public,
        recovery_acceptance,
        ..
    }) = &entry.op
    else {
        return Ok(());
    };

    let input = entry
        .acceptance_input(account_id)
        .map_err(|source| malformed(entry.seq, source))?;

    if !input.is_some_and(|input| crypto::verify(recovery_sign_public, &input, recovery_acceptance))
    {
        return Err(Error::BadRecoveryAcceptance { seq: entry.seq });
    }

    Ok(())
}

/// A `set_recovery` is also signed by the recovery key it replaces (README
/// "Recovery authorization"), so no device can replace the phrase on its own.
fn check_authorization(
    account_id: &AccountId,
    entry: &IdentityEntry,
    in_force: &PublicKey,
) -> Result<(), Error> {
    let IdentityOp::SetRecovery {
        recovery_authorization,
        ..
    } = &entry.op
    else {
        return Ok(());
    };

    let input = entry
        .authorization_input(account_id)
        .map_err(|source| malformed(entry.seq, source))?;

    if !input.is_some_and(|input| crypto::verify(in_force, &input, recovery_authorization)) {
        return Err(Error::BadRecoveryAuthorization { seq: entry.seq });
    }

    Ok(())
}

/// A public key an entry names, with the name of its field.
type NamedKey<'a> = Option<(&'static str, &'a PublicKey)>;

/// The Ed25519 keys and the X25519 keys of an entry.
fn named_keys(op: &IdentityOp) -> ([NamedKey<'_>; 2], [NamedKey<'_>; 2]) {
    let (device, recovery) = match op {
        IdentityOp::Genesis {
            first_device,
            recovery_sign_public,
            recovery_kem_public,
            ..
        } => (
            Some(first_device),
            Some((recovery_sign_public, recovery_kem_public)),
        ),
        IdentityOp::AddDevice { device } => (Some(device), None),
        IdentityOp::SetRecovery {
            recovery_sign_public,
            recovery_kem_public,
            ..
        } => (None, Some((recovery_sign_public, recovery_kem_public))),
        IdentityOp::RevokeDevice { .. } => (None, None),
    };

    (
        [
            device.map(|device| ("sign_public", &device.sign_public)),
            recovery.map(|(sign, _)| ("recovery_sign_public", sign)),
        ],
        [
            device.map(|device| ("kem_public", &device.kem_public)),
            recovery.map(|(_, kem)| ("recovery_kem_public", kem)),
        ],
    )
}

/// Every key is in its canonical encoding (README "Identity chain"). A key of
/// small order is left to [`check_small_order`], whatever its encoding. This
/// comes before the signatures, which would refuse an odd signing key of the
/// entry's own without saying why.
fn check_encodings(entry: &IdentityEntry) -> Result<(), Error> {
    let (sign, kem) = named_keys(&entry.op);
    let odd_sign = sign.into_iter().flatten().find(|(_, key)| {
        !crypto::is_canonical_sign_key(key) && !crypto::is_small_order_sign_key(key)
    });
    let odd_kem = kem.into_iter().flatten().find(|(_, key)| {
        !crypto::is_canonical_kem_key(key) && !crypto::is_small_order_kem_key(key)
    });

    match odd_sign.or(odd_kem) {
        Some((field, _)) => Err(Error::NonCanonicalKey {
            seq: entry.seq,
            field,
        }),
        None => Ok(()),
    }
}

/// No entry names a key of small order (README "Identity chain"): every wrap to
/// such a key fails, so no rotation could finish while it is in the chain.
fn check_small_order(entry: &IdentityEntry) -> Result<(), Error> {
    let (sign, kem) = named_keys(&entry.op);
    let weak_sign = sign
        .into_iter()
        .flatten()
        .find(|(_, key)| crypto::is_small_order_sign_key(key));
    let weak_kem = kem
        .into_iter()
        .flatten()
        .find(|(_, key)| crypto::is_small_order_kem_key(key));

    match weak_sign.or(weak_kem) {
        Some((field, _)) => Err(Error::SmallOrderKey {
            seq: entry.seq,
            field,
        }),
        None => Ok(()),
    }
}

fn malformed(seq: u64, source: dbflux_sync_protocol::Error) -> Error {
    Error::Malformed {
        subject: Subject::IdentityEntry,
        seq,
        source,
    }
}

impl IdentityChain {
    /// Starts the chain of `account_id` from its genesis entry.
    pub fn genesis(account_id: AccountId, entry: &IdentityEntry) -> Result<Self, Error> {
        entry
            .validate()
            .map_err(|source| malformed(entry.seq, source))?;

        let IdentityOp::Genesis {
            first_device,
            recovery_sign_public,
            recovery_kem_public,
            ..
        } = &entry.op
        else {
            return Err(Error::NotNext {
                subject: Subject::IdentityEntry,
                expected: 1,
                found: entry.seq,
            });
        };

        check_encodings(entry)?;
        check_signature(&account_id, entry, &first_device.sign_public)?;
        check_acceptance(&account_id, entry)?;
        check_small_order(entry)?;

        let mut chain = Self {
            account_id,
            hashes: vec![entry_hash(&account_id, entry)?],
            devices: BTreeMap::new(),
            recovery_sign_public: *recovery_sign_public,
            recovery_kem_public: *recovery_kem_public,
            recovery_set_by: None,
        };
        chain.insert_device(first_device, 1, &entry.signer);

        Ok(chain)
    }

    /// Appends one entry, or leaves the chain unchanged.
    ///
    /// After an entry that revokes a device, call [`SpaceChain::check_cutoffs`]
    /// and [`Feed::check_cutoffs`] on every state of the account: what they
    /// applied before may now be rejected.
    ///
    /// [`SpaceChain::check_cutoffs`]: crate::SpaceChain::check_cutoffs
    /// [`Feed::check_cutoffs`]: crate::Feed::check_cutoffs
    pub fn extend(&mut self, entry: &IdentityEntry) -> Result<(), Error> {
        self.check_link(entry)?;
        check_encodings(entry)?;
        check_signature(&self.account_id, entry, &self.signer_key(entry)?)?;
        check_acceptance(&self.account_id, entry)?;
        check_authorization(&self.account_id, entry, &self.recovery_sign_public)?;
        check_small_order(entry)?;
        self.check_op(entry)?;

        let hash = entry_hash(&self.account_id, entry)?;
        self.apply(entry);
        self.hashes.push(hash);

        Ok(())
    }

    fn check_link(&self, entry: &IdentityEntry) -> Result<(), Error> {
        let seq = entry.seq;
        entry.validate().map_err(|source| malformed(seq, source))?;

        let head = self.head();

        if seq != head.seq + 1 {
            return Err(Error::NotNext {
                subject: Subject::IdentityEntry,
                expected: head.seq + 1,
                found: seq,
            });
        }

        if entry.prev != head.hash {
            return Err(Error::PrevMismatch {
                subject: Subject::IdentityEntry,
                seq,
            });
        }

        Ok(())
    }

    /// The key the entry's signer must have used, if the signer may sign now.
    fn signer_key(&self, entry: &IdentityEntry) -> Result<PublicKey, Error> {
        let Signer::Device { device_id } = &entry.signer else {
            return Ok(self.recovery_sign_public);
        };

        self.sign_public(device_id)
            .filter(|_| self.is_active_at(device_id, self.head().seq))
            .ok_or(Error::SignerNotActive {
                seq: entry.seq,
                device_id: *device_id,
            })
    }

    fn check_op(&self, entry: &IdentityEntry) -> Result<(), Error> {
        let seq = entry.seq;

        match &entry.op {
            IdentityOp::AddDevice { device } if self.devices.contains_key(&device.device_id) => {
                Err(Error::DeviceIdReused {
                    seq,
                    device_id: device.device_id,
                })
            }
            IdentityOp::RevokeDevice { device_id, .. }
                if !self.is_active_at(device_id, self.head().seq) =>
            {
                Err(Error::RevokedDeviceNotActive {
                    seq,
                    device_id: *device_id,
                })
            }
            _ => Ok(()),
        }
    }

    fn apply(&mut self, entry: &IdentityEntry) {
        match &entry.op {
            // `validate` allows a genesis only at seq 1, which `check_link` excludes here.
            IdentityOp::Genesis { .. } => {}
            IdentityOp::AddDevice { device } => {
                self.insert_device(device, entry.seq, &entry.signer);
            }
            IdentityOp::RevokeDevice {
                device_id,
                wipe,
                cutoffs,
            } => {
                if let Some(device) = self.devices.get_mut(device_id) {
                    device.revocation = Some(Revocation {
                        seq: entry.seq,
                        wipe: *wipe,
                        cutoffs: cutoffs.clone(),
                    });
                }
            }
            IdentityOp::SetRecovery {
                recovery_sign_public,
                recovery_kem_public,
                ..
            } => {
                self.recovery_sign_public = *recovery_sign_public;
                self.recovery_kem_public = *recovery_kem_public;
                self.recovery_set_by = Some(entry.signer.clone());
            }
        }
    }

    fn insert_device(&mut self, entry: &DeviceEntry, seq: u64, added_by: &Signer) {
        self.devices.insert(
            entry.device_id,
            Device {
                entry: entry.clone(),
                added_at: seq,
                added_by: added_by.clone(),
                revocation: None,
            },
        );
    }

    pub fn account_id(&self) -> AccountId {
        self.account_id
    }

    pub fn head(&self) -> Head {
        Head {
            seq: self.hashes.len() as u64,
            hash: self.hashes.last().copied().unwrap_or(Hash::ZERO),
        }
    }

    pub fn hash_at(&self, seq: u64) -> Option<Hash> {
        let index = usize::try_from(seq.checked_sub(1)?).ok()?;
        self.hashes.get(index).copied()
    }

    /// Whether `device_id` was active once the entry at `seq` was applied.
    pub fn is_active_at(&self, device_id: &DeviceId, seq: u64) -> bool {
        seq <= self.head().seq
            && self.devices.get(device_id).is_some_and(|device| {
                device.added_at <= seq
                    && device
                        .revocation
                        .as_ref()
                        .is_none_or(|revocation| seq < revocation.seq)
            })
    }

    /// The signing key of a device that is or was in the chain.
    pub fn sign_public(&self, device_id: &DeviceId) -> Option<PublicKey> {
        self.device_entry(device_id).map(|entry| entry.sign_public)
    }

    /// What a device that is or was in the chain was added with. A new device
    /// compares it with the keys it generated.
    pub fn device_entry(&self, device_id: &DeviceId) -> Option<&DeviceEntry> {
        self.devices.get(device_id).map(|device| &device.entry)
    }

    /// Who signed the entry that added a device, revoked ones included. The
    /// first device added itself.
    pub fn added_by(&self, device_id: &DeviceId) -> Option<Signer> {
        self.devices
            .get(device_id)
            .map(|device| device.added_by.clone())
    }

    /// Who signed the `set_recovery` in force, and so held the phrase before it.
    /// `None` while the recovery keys are those of the genesis.
    pub fn recovery_set_by(&self) -> Option<Signer> {
        self.recovery_set_by.clone()
    }

    /// The devices not revoked: whom a rotated key is wrapped to.
    pub fn active_devices(&self) -> impl Iterator<Item = &DeviceEntry> {
        self.devices
            .values()
            .filter(|device| device.revocation.is_none())
            .map(|device| &device.entry)
    }

    /// Whether a phrase that derives these keys is the chain's newest.
    pub fn has_recovery_keys(&self, sign: &PublicKey, kem: &PublicKey) -> bool {
        self.recovery_sign_public == *sign && self.recovery_kem_public == *kem
    }

    /// The revocation of a device of this account. It is the only source of a
    /// wipe order (README "Revocation").
    pub fn revocation(&self, device_id: &DeviceId) -> Option<&Revocation> {
        self.devices.get(device_id)?.revocation.as_ref()
    }

    /// Rejects a chain of another account, or one without the head a state has
    /// already relied on (README "Authors").
    pub(crate) fn check_continues(&self, account: AccountId, relied: Head) -> Result<(), Error> {
        if self.account_id != account {
            return Err(Error::OtherAccount {
                expected: account,
                found: self.account_id,
            });
        }

        if self.hash_at(relied.seq) != Some(relied.hash) {
            return Err(Error::StaleIdentityChain { seq: relied.seq });
        }

        Ok(())
    }

    /// Whether an entry above `seq` revoked a device.
    pub(crate) fn revoked_since(&self, seq: u64) -> bool {
        self.newest_revocation_seq()
            .is_some_and(|revocation_seq| revocation_seq > seq)
    }

    /// Seq of the newest entry that revoked a device. A writer seals only under a
    /// key introduced at an identity seq that is not lower.
    pub fn newest_revocation_seq(&self) -> Option<u64> {
        self.devices
            .values()
            .filter_map(|device| device.revocation.as_ref())
            .map(|revocation| revocation.seq)
            .max()
    }

    /// Every cutoff of `space_id` that a revocation in the chain names.
    pub(crate) fn cutoffs_of(&self, space_id: SpaceId) -> impl Iterator<Item = &SpaceCutoff> {
        self.devices
            .values()
            .filter_map(|device| device.revocation.as_ref())
            .flat_map(|revocation| &revocation.cutoffs)
            .filter(move |cutoff| cutoff.space_id == space_id)
    }

    /// An author is valid when it names a verified head at which its device was
    /// active (README "Authors"). Returns the device's signing key. Membership of
    /// the space is the caller's check.
    pub(crate) fn verify_author(
        &self,
        subject: Subject,
        seq: u64,
        author: &Author,
    ) -> Result<PublicKey, Error> {
        let identity_seq = author.identity_seq;
        let device_id = author.device_id;

        if author.account_id != self.account_id {
            return Err(Error::ForeignAccount {
                subject,
                seq,
                account_id: author.account_id,
            });
        }

        let hash = self
            .hash_at(identity_seq)
            .ok_or(Error::UnknownIdentitySeq {
                subject,
                seq,
                identity_seq,
            })?;

        if hash != author.identity_head {
            return Err(Error::IdentityHeadMismatch {
                subject,
                seq,
                identity_seq,
            });
        }

        self.sign_public(&device_id)
            .filter(|_| self.is_active_at(&device_id, identity_seq))
            .ok_or(Error::AuthorDeviceNotActive {
                subject,
                seq,
                device_id,
            })
    }

    /// A revoked device writes nothing above the cutoff of a space, and nothing
    /// at all in a space without one. `last_seq` picks the chain or the feed.
    pub(crate) fn check_writer(
        &self,
        subject: Subject,
        seq: u64,
        device_id: DeviceId,
        space_id: SpaceId,
        last_seq: fn(&SpaceCutoff) -> u64,
    ) -> Result<(), Error> {
        let Some(revocation) = self.revocation(&device_id) else {
            return Ok(());
        };
        let limit = revocation
            .cutoffs
            .iter()
            .find(|cutoff| cutoff.space_id == space_id)
            .map(last_seq);

        if limit.is_some_and(|limit| seq <= limit) {
            return Ok(());
        }

        Err(Error::RevokedWriter {
            subject,
            seq,
            device_id,
            last_seq: limit,
        })
    }

    /// The newest recovery key.
    pub fn recovery_sign_public(&self) -> PublicKey {
        self.recovery_sign_public
    }

    /// The newest key that wraps to recovery are sealed to.
    pub fn recovery_kem_public(&self) -> PublicKey {
        self.recovery_kem_public
    }
}

#[cfg(test)]
mod tests;
