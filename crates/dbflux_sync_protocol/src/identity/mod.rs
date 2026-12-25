//! The identity chain (README "Identity chain").

use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use crate::{
    bytes::{Hash, PublicKey, Signature},
    encoding::{Writer, labels},
    error::Error,
    ids::{AccountId, DeviceId, SpaceId},
    limits::MAX_CUTOFFS_PER_REVOCATION,
    validate::{check_space_seq, check_timestamp, check_wire_integer, validate_chain_link},
};

numeric_enum! {
    /// Role of a device in the account.
    DeviceRole, UnknownDeviceRole, {
        /// A full device.
        Full = 1,
    }
}

object_struct! {
    /// A device as the chain records it.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct DeviceEntry {
        pub device_id: DeviceId,
        pub sign_public: PublicKey,
        pub kem_public: PublicKey,
        pub role: DeviceRole,
    }
}

/// Who signed an entry.
///
/// On the wire this is `{"type":"device","device_id":...}` or `{"type":"recovery"}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "SignerWire", into = "SignerWire")]
pub enum Signer {
    /// Tag 1.
    Device { device_id: DeviceId },
    /// Tag 2.
    Recovery,
}

// The wire form has no unit variant: serde ignores unknown fields on a unit
// variant of an internally tagged enum, and a struct variant rejects them.
object_enum! {
    #[derive(Clone)]
    enum SignerWire {
        Device {
            device_id: DeviceId,
        },
        Recovery {},
    }
}

impl From<SignerWire> for Signer {
    fn from(wire: SignerWire) -> Self {
        match wire {
            SignerWire::Device { device_id } => Signer::Device { device_id },
            SignerWire::Recovery {} => Signer::Recovery,
        }
    }
}

impl From<Signer> for SignerWire {
    fn from(signer: Signer) -> Self {
        match signer {
            Signer::Device { device_id } => SignerWire::Device { device_id },
            Signer::Recovery => SignerWire::Recovery {},
        }
    }
}

object_struct! {
    /// The last point of one space at which a revoked device's writes count.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct SpaceCutoff {
        pub space_id: SpaceId,
        /// Seq of the space chain head the revoking device knew.
        pub last_space_seq: u64,
        /// Hash of the space entry at `last_space_seq`.
        pub last_space_head: Hash,
        /// Seq of the feed head the revoking device knew, or 0 for an empty feed.
        pub last_feed_seq: u64,
        /// Hash of the commit at `last_feed_seq`, or zero for an empty feed.
        pub last_feed_head: Hash,
    }
}

object_enum! {
    /// An operation on the chain. Tags 1 to 4 in declaration order.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum IdentityOp {
        Genesis {
            first_device: DeviceEntry,
            recovery_sign_public: PublicKey,
            /// The X25519 key that wraps to recovery are sealed to.
            recovery_kem_public: PublicKey,
            /// By the signing key above: see [`IdentityEntry::acceptance_input`].
            recovery_acceptance: Signature,
        },
        AddDevice {
            device: DeviceEntry,
        },
        RevokeDevice {
            device_id: DeviceId,
            /// The device deletes its synced data and keys when it learns of this.
            wipe: bool,
            /// One per space the account can write to.
            cutoffs: Vec<SpaceCutoff>,
        },
        SetRecovery {
            recovery_sign_public: PublicKey,
            /// The X25519 key that wraps to recovery are sealed to.
            recovery_kem_public: PublicKey,
            /// By the recovery signing key in force before this entry: see
            /// [`recovery_authorization_input`].
            recovery_authorization: Signature,
            /// By the signing key above: see [`IdentityEntry::acceptance_input`].
            recovery_acceptance: Signature,
        },
    }
}

object_struct! {
    /// A signed chain entry.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct IdentityEntry {
        pub seq: u64,
        pub prev: Hash,
        pub signer: Signer,
        pub created_at_ms: i64,
        pub op: IdentityOp,
        pub signature: Signature,
    }
}

/// An entry before its signature exists; it has no hash input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsignedIdentityEntry {
    pub seq: u64,
    pub prev: Hash,
    pub signer: Signer,
    pub created_at_ms: i64,
    pub op: IdentityOp,
}

/// An operation that names a recovery key, before that key has accepted it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnacceptedOp {
    Genesis {
        first_device: DeviceEntry,
        recovery_sign_public: PublicKey,
        recovery_kem_public: PublicKey,
    },
    SetRecovery {
        recovery_sign_public: PublicKey,
        recovery_kem_public: PublicKey,
        /// By the recovery signing key in force: see
        /// [`recovery_authorization_input`].
        recovery_authorization: Signature,
    },
}

/// An entry whose recovery key has not signed yet. It has no signature input:
/// [`UnacceptedIdentityEntry::with_acceptance`] comes first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnacceptedIdentityEntry {
    pub seq: u64,
    pub prev: Hash,
    pub signer: Signer,
    pub created_at_ms: i64,
    pub op: UnacceptedOp,
}

impl UnacceptedIdentityEntry {
    /// The bytes the recovery key named in `op` signs to accept this account.
    pub fn acceptance_input(&self, account_id: &AccountId) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::RECOVERY_ACCEPT_SIG)?;
        write_entry_start(
            &mut writer,
            account_id,
            self.seq,
            &self.prev,
            &self.signer,
            self.created_at_ms,
        );

        match &self.op {
            UnacceptedOp::Genesis {
                first_device,
                recovery_sign_public,
                recovery_kem_public,
            } => write_genesis(
                &mut writer,
                first_device,
                recovery_sign_public,
                recovery_kem_public,
            ),
            UnacceptedOp::SetRecovery {
                recovery_sign_public,
                recovery_kem_public,
                recovery_authorization,
            } => write_set_recovery(
                &mut writer,
                recovery_sign_public,
                recovery_kem_public,
                recovery_authorization,
            ),
        }

        Ok(writer.finish())
    }

    /// Attaches the recovery key's signature over `acceptance_input`.
    pub fn with_acceptance(self, recovery_acceptance: Signature) -> UnsignedIdentityEntry {
        let op = match self.op {
            UnacceptedOp::Genesis {
                first_device,
                recovery_sign_public,
                recovery_kem_public,
            } => IdentityOp::Genesis {
                first_device,
                recovery_sign_public,
                recovery_kem_public,
                recovery_acceptance,
            },
            UnacceptedOp::SetRecovery {
                recovery_sign_public,
                recovery_kem_public,
                recovery_authorization,
            } => IdentityOp::SetRecovery {
                recovery_sign_public,
                recovery_kem_public,
                recovery_authorization,
                recovery_acceptance,
            },
        };

        UnsignedIdentityEntry {
            seq: self.seq,
            prev: self.prev,
            signer: self.signer,
            created_at_ms: self.created_at_ms,
            op,
        }
    }
}

/// The bytes the recovery key in force signs so that a `set_recovery` at `seq`,
/// after the entry with hash `prev`, may name these keys.
pub fn recovery_authorization_input(
    account_id: &AccountId,
    seq: u64,
    prev: &Hash,
    recovery_sign_public: &PublicKey,
    recovery_kem_public: &PublicKey,
) -> Result<Vec<u8>, Error> {
    let mut writer = Writer::new(labels::RECOVERY_REPLACE_SIG)?;
    writer.uuid(account_id.as_uuid());
    writer.u64(seq);
    writer.fixed(prev.as_bytes());
    writer.fixed(recovery_sign_public.as_bytes());
    writer.fixed(recovery_kem_public.as_bytes());
    Ok(writer.finish())
}

impl Signer {
    pub(crate) fn write(&self, writer: &mut Writer) {
        match self {
            Signer::Device { device_id } => {
                writer.tag(1);
                writer.uuid(device_id.as_uuid());
            }
            Signer::Recovery => writer.tag(2),
        }
    }
}

impl DeviceEntry {
    /// The canonical input of the device check code (README "Check codes").
    pub fn check_input(&self) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::CHECK_DEVICE)?;
        self.write(&mut writer);
        Ok(writer.finish())
    }

    fn write(&self, writer: &mut Writer) {
        writer.uuid(self.device_id.as_uuid());
        writer.fixed(self.sign_public.as_bytes());
        writer.fixed(self.kem_public.as_bytes());
        writer.u8(self.role.id());
    }
}

impl IdentityOp {
    fn name(&self) -> &'static str {
        match self {
            IdentityOp::Genesis { .. } => "genesis",
            IdentityOp::AddDevice { .. } => "add_device",
            IdentityOp::RevokeDevice { .. } => "revoke_device",
            IdentityOp::SetRecovery { .. } => "set_recovery",
        }
    }

    fn recovery_acceptance(&self) -> Option<&Signature> {
        match self {
            IdentityOp::Genesis {
                recovery_acceptance,
                ..
            }
            | IdentityOp::SetRecovery {
                recovery_acceptance,
                ..
            } => Some(recovery_acceptance),
            IdentityOp::AddDevice { .. } | IdentityOp::RevokeDevice { .. } => None,
        }
    }

    /// The canonical `op` up to, and without, `recovery_acceptance`.
    fn write_accepted_part(&self, writer: &mut Writer) -> Result<(), Error> {
        match self {
            IdentityOp::Genesis {
                first_device,
                recovery_sign_public,
                recovery_kem_public,
                ..
            } => write_genesis(
                writer,
                first_device,
                recovery_sign_public,
                recovery_kem_public,
            ),
            IdentityOp::AddDevice { device } => {
                writer.tag(2);
                device.write(writer);
            }
            IdentityOp::RevokeDevice {
                device_id,
                wipe,
                cutoffs,
            } => {
                writer.tag(3);
                writer.uuid(device_id.as_uuid());
                writer.bool(*wipe);
                writer.list_count(cutoffs.len())?;

                for cutoff in cutoffs {
                    writer.uuid(cutoff.space_id.as_uuid());
                    writer.u64(cutoff.last_space_seq);
                    writer.fixed(cutoff.last_space_head.as_bytes());
                    writer.u64(cutoff.last_feed_seq);
                    writer.fixed(cutoff.last_feed_head.as_bytes());
                }
            }
            IdentityOp::SetRecovery {
                recovery_sign_public,
                recovery_kem_public,
                recovery_authorization,
                ..
            } => write_set_recovery(
                writer,
                recovery_sign_public,
                recovery_kem_public,
                recovery_authorization,
            ),
        }

        Ok(())
    }

    fn write(&self, writer: &mut Writer) -> Result<(), Error> {
        self.write_accepted_part(writer)?;

        if let Some(recovery_acceptance) = self.recovery_acceptance() {
            writer.fixed(recovery_acceptance.as_bytes());
        }

        Ok(())
    }
}

fn write_genesis(
    writer: &mut Writer,
    first_device: &DeviceEntry,
    recovery_sign_public: &PublicKey,
    recovery_kem_public: &PublicKey,
) {
    writer.tag(1);
    first_device.write(writer);
    writer.fixed(recovery_sign_public.as_bytes());
    writer.fixed(recovery_kem_public.as_bytes());
}

fn write_set_recovery(
    writer: &mut Writer,
    recovery_sign_public: &PublicKey,
    recovery_kem_public: &PublicKey,
    recovery_authorization: &Signature,
) {
    writer.tag(4);
    writer.fixed(recovery_sign_public.as_bytes());
    writer.fixed(recovery_kem_public.as_bytes());
    writer.fixed(recovery_authorization.as_bytes());
}

/// The fields of an entry that come before `op`.
fn write_entry_start(
    writer: &mut Writer,
    account_id: &AccountId,
    seq: u64,
    prev: &Hash,
    signer: &Signer,
    created_at_ms: i64,
) {
    writer.uuid(account_id.as_uuid());
    writer.u64(seq);
    writer.fixed(prev.as_bytes());
    signer.write(writer);
    writer.i64(created_at_ms);
}

fn validate_cutoffs(cutoffs: &[SpaceCutoff]) -> Result<(), Error> {
    if cutoffs.len() > MAX_CUTOFFS_PER_REVOCATION {
        return Err(Error::TooManyCutoffs {
            count: cutoffs.len(),
            limit: MAX_CUTOFFS_PER_REVOCATION,
        });
    }

    let mut seen = HashSet::new();

    for cutoff in cutoffs {
        check_space_seq("last_space_seq", cutoff.last_space_seq)?;
        check_wire_integer("last_feed_seq", cutoff.last_feed_seq)?;

        if cutoff.last_feed_seq == 0 && !cutoff.last_feed_head.is_zero() {
            return Err(Error::EmptyFeedHeadHashNotZero);
        }

        if !seen.insert(cutoff.space_id) {
            return Err(Error::DuplicateSpaceCutoff {
                space_id: *cutoff.space_id.as_uuid(),
            });
        }
    }

    Ok(())
}

/// Everything in an entry except the signature.
struct Fields<'a> {
    seq: u64,
    prev: &'a Hash,
    signer: &'a Signer,
    created_at_ms: i64,
    op: &'a IdentityOp,
}

impl Fields<'_> {
    fn validate(&self) -> Result<(), Error> {
        validate_chain_link(self.seq, self.prev)?;
        check_timestamp("created_at_ms", self.created_at_ms)?;

        if let IdentityOp::RevokeDevice { cutoffs, .. } = self.op {
            validate_cutoffs(cutoffs)?;
        }

        match self.op {
            IdentityOp::Genesis { first_device, .. } => {
                if self.seq != 1 {
                    return Err(Error::GenesisNotFirst { seq: self.seq });
                }

                match self.signer {
                    Signer::Device { device_id } if *device_id == first_device.device_id => {}
                    _ => return Err(Error::GenesisSignerMismatch),
                }
            }
            _ if self.seq == 1 => return Err(Error::FirstEntryNotGenesis),
            IdentityOp::AddDevice { .. } | IdentityOp::RevokeDevice { .. } => {}
            op => {
                if matches!(self.signer, Signer::Recovery) {
                    return Err(Error::RecoverySignerNotAllowed { op: op.name() });
                }
            }
        }

        Ok(())
    }

    fn write_start(&self, writer: &mut Writer, account_id: &AccountId) {
        write_entry_start(
            writer,
            account_id,
            self.seq,
            self.prev,
            self.signer,
            self.created_at_ms,
        );
    }

    fn write(&self, writer: &mut Writer, account_id: &AccountId) -> Result<(), Error> {
        self.write_start(writer, account_id);
        self.op.write(writer)
    }

    fn acceptance_input(&self, account_id: &AccountId) -> Result<Option<Vec<u8>>, Error> {
        if self.op.recovery_acceptance().is_none() {
            return Ok(None);
        }

        let mut writer = Writer::new(labels::RECOVERY_ACCEPT_SIG)?;
        self.write_start(&mut writer, account_id);
        self.op.write_accepted_part(&mut writer)?;
        Ok(Some(writer.finish()))
    }

    fn signature_input(&self, account_id: &AccountId) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::IDENTITY_SIG)?;
        self.write(&mut writer, account_id)?;
        Ok(writer.finish())
    }
}

impl IdentityEntry {
    fn fields(&self) -> Fields<'_> {
        Fields {
            seq: self.seq,
            prev: &self.prev,
            signer: &self.signer,
            created_at_ms: self.created_at_ms,
            op: &self.op,
        }
    }

    /// Shape rules only; rules that need earlier entries or signature checks
    /// belong to the chain verifier.
    pub fn validate(&self) -> Result<(), Error> {
        self.fields().validate()
    }

    pub fn signature_input(&self, account_id: &AccountId) -> Result<Vec<u8>, Error> {
        self.fields().signature_input(account_id)
    }

    /// The bytes `recovery_authorization` covers; `None` for an operation that
    /// replaces no recovery key.
    pub fn authorization_input(&self, account_id: &AccountId) -> Result<Option<Vec<u8>>, Error> {
        let IdentityOp::SetRecovery {
            recovery_sign_public,
            recovery_kem_public,
            ..
        } = &self.op
        else {
            return Ok(None);
        };

        recovery_authorization_input(
            account_id,
            self.seq,
            &self.prev,
            recovery_sign_public,
            recovery_kem_public,
        )
        .map(Some)
    }

    /// The bytes `recovery_acceptance` covers; `None` for an operation that names
    /// no recovery key.
    pub fn acceptance_input(&self, account_id: &AccountId) -> Result<Option<Vec<u8>>, Error> {
        self.fields().acceptance_input(account_id)
    }

    /// The bytes hashed into the next entry's `prev`.
    pub fn hash_input(&self, account_id: &AccountId) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::IDENTITY_HASH)?;
        self.fields().write(&mut writer, account_id)?;
        writer.fixed(self.signature.as_bytes());
        Ok(writer.finish())
    }
}

impl UnsignedIdentityEntry {
    fn fields(&self) -> Fields<'_> {
        Fields {
            seq: self.seq,
            prev: &self.prev,
            signer: &self.signer,
            created_at_ms: self.created_at_ms,
            op: &self.op,
        }
    }

    pub fn validate(&self) -> Result<(), Error> {
        self.fields().validate()
    }

    pub fn signature_input(&self, account_id: &AccountId) -> Result<Vec<u8>, Error> {
        self.fields().signature_input(account_id)
    }

    pub fn acceptance_input(&self, account_id: &AccountId) -> Result<Option<Vec<u8>>, Error> {
        self.fields().acceptance_input(account_id)
    }

    /// Attaches the signature computed over `signature_input`.
    pub fn with_signature(self, signature: Signature) -> IdentityEntry {
        IdentityEntry {
            seq: self.seq,
            prev: self.prev,
            signer: self.signer,
            created_at_ms: self.created_at_ms,
            op: self.op,
            signature,
        }
    }
}

#[cfg(test)]
mod tests;
