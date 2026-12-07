//! The identity chain (README "Identity chain").

use serde::{Deserialize, Serialize};

use crate::{
    bytes::{Hash, PublicKey, Signature},
    encoding::{Writer, labels},
    error::Error,
    ids::{AccountId, DeviceId, KeyId},
    validate::{check_timestamp, check_wire_integer, validate_chain_link},
};

numeric_enum! {
    /// Role of a device in the account.
    DeviceRole, UnknownDeviceRole, {
        /// A full device.
        Full = 1,
    }
}

numeric_enum! {
    /// What a symmetric key is for.
    KeyPurpose, UnknownKeyPurpose, {
        Records = 1,
        Audit = 2,
    }
}

/// A device as the chain records it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeviceEntry {
    pub device_id: DeviceId,
    pub sign_public: PublicKey,
    pub kem_public: PublicKey,
    pub role: DeviceRole,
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

// serde ignores unknown fields on a unit variant of an internally tagged enum, so
// the wire form uses a struct variant, which `deny_unknown_fields` does reject.
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum SignerWire {
    Device { device_id: DeviceId },
    Recovery {},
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

/// An operation on the chain. Tags 1 to 6 in declaration order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum IdentityOp {
    Genesis {
        first_device: DeviceEntry,
        recovery_sign_public: PublicKey,
    },
    AddDevice {
        device: DeviceEntry,
    },
    RevokeDevice {
        device_id: DeviceId,
        /// Seq of the feed head the revoking device knew, or 0 for an empty feed.
        last_feed_seq: u64,
    },
    SetRecovery {
        recovery_sign_public: PublicKey,
    },
    IntroduceKey {
        key_id: KeyId,
        purpose: KeyPurpose,
    },
    RetireKey {
        key_id: KeyId,
    },
}

/// A signed chain entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdentityEntry {
    pub seq: u64,
    pub prev: Hash,
    pub signer: Signer,
    pub created_at_ms: i64,
    pub op: IdentityOp,
    pub signature: Signature,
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

impl Signer {
    fn write(&self, writer: &mut Writer) {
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
            IdentityOp::IntroduceKey { .. } => "introduce_key",
            IdentityOp::RetireKey { .. } => "retire_key",
        }
    }

    fn write(&self, writer: &mut Writer) {
        match self {
            IdentityOp::Genesis {
                first_device,
                recovery_sign_public,
            } => {
                writer.tag(1);
                first_device.write(writer);
                writer.fixed(recovery_sign_public.as_bytes());
            }
            IdentityOp::AddDevice { device } => {
                writer.tag(2);
                device.write(writer);
            }
            IdentityOp::RevokeDevice {
                device_id,
                last_feed_seq,
            } => {
                writer.tag(3);
                writer.uuid(device_id.as_uuid());
                writer.u64(*last_feed_seq);
            }
            IdentityOp::SetRecovery {
                recovery_sign_public,
            } => {
                writer.tag(4);
                writer.fixed(recovery_sign_public.as_bytes());
            }
            IdentityOp::IntroduceKey { key_id, purpose } => {
                writer.tag(5);
                writer.uuid(key_id.as_uuid());
                writer.u8(purpose.id());
            }
            IdentityOp::RetireKey { key_id } => {
                writer.tag(6);
                writer.uuid(key_id.as_uuid());
            }
        }
    }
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

        if let IdentityOp::RevokeDevice { last_feed_seq, .. } = self.op {
            check_wire_integer("last_feed_seq", *last_feed_seq)?;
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

    fn write(&self, writer: &mut Writer, account_id: &AccountId) {
        writer.uuid(account_id.as_uuid());
        writer.u64(self.seq);
        writer.fixed(self.prev.as_bytes());
        self.signer.write(writer);
        writer.i64(self.created_at_ms);
        self.op.write(writer);
    }

    fn signature_input(&self, account_id: &AccountId) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::IDENTITY_SIG)?;
        self.write(&mut writer, account_id);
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

    /// The bytes hashed into the next entry's `prev`.
    pub fn hash_input(&self, account_id: &AccountId) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::IDENTITY_HASH)?;
        self.fields().write(&mut writer, account_id);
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
