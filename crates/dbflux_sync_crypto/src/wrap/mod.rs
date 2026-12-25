//! Key wraps (README "Key wraps"): HPKE of suite 1 in base mode.

use std::convert::Infallible;

use dbflux_sync_protocol::{
    AccountId, Author, DeviceEntry, Head, KeyCommitment, KeyId, KeyPurpose, KeyRecipient, KeyWrap,
    PublicKey, SpaceId, Suite, UnsealedKeyWrap, UnsignedKeyWrap, WrappedKey,
};
use hpke::{
    Deserializable, Kem, OpModeR, OpModeS, Serializable,
    aead::{AeadTag, ChaCha20Poly1305},
    inout::InOutBuf,
    kdf::HkdfSha256,
    kem::X25519HkdfSha256,
    rand_core::{TryCryptoRng, TryRng},
    single_shot_open_inout_detached, single_shot_seal_inout_detached_with_rng,
};
use subtle::ConstantTimeEq;

use crate::{
    device::DeviceKeys,
    error::Error,
    keypairs::KeyPairs,
    random::Entropy,
    recovery::RecoveryKeys,
    space_key::{SpaceKey, commitment_of},
    wiped::Wiped,
};

const KEY_BYTES: usize = 32;

/// Who a key is wrapped to, with the public key it is sealed to.
#[derive(Debug, Clone, Copy)]
pub enum WrapRecipient<'a> {
    Device {
        account_id: AccountId,
        device: &'a DeviceEntry,
    },
    Recovery {
        account_id: AccountId,
        /// `recovery_kem_public` of the identity chain.
        kem_public: PublicKey,
    },
}

impl WrapRecipient<'_> {
    fn kem_public(&self) -> PublicKey {
        match self {
            WrapRecipient::Device { device, .. } => device.kem_public,
            WrapRecipient::Recovery { kem_public, .. } => *kem_public,
        }
    }

    fn named(&self) -> KeyRecipient {
        match *self {
            WrapRecipient::Device { account_id, device } => KeyRecipient::Device {
                account_id,
                device_id: device.device_id,
            },
            WrapRecipient::Recovery {
                account_id,
                kem_public,
            } => KeyRecipient::Recovery {
                account_id,
                recovery_kem_public: kem_public,
            },
        }
    }
}

/// Who wraps a key, for whom, and at which point of the space chain.
#[derive(Debug, Clone, Copy)]
pub struct WrapTo<'a> {
    pub recipient: WrapRecipient<'a>,
    pub sender: &'a Author,
    pub space_head: Head,
}

/// The encapsulated key and the tag.
pub(crate) type Sealed = ([u8; 32], [u8; 16]);

/// Gives HPKE the bytes drawn for it beforehand. Its generator trait cannot
/// fail, so a failure of the operating system is met before this exists.
struct Drawn<'a> {
    bytes: &'a [u8],
    overrun: bool,
}

impl TryRng for Drawn<'_> {
    type Error = Infallible;

    fn try_next_u32(&mut self) -> Result<u32, Infallible> {
        let mut bytes = [0; 4];
        self.try_fill_bytes(&mut bytes)?;
        Ok(u32::from_le_bytes(bytes))
    }

    fn try_next_u64(&mut self) -> Result<u64, Infallible> {
        let mut bytes = [0; 8];
        self.try_fill_bytes(&mut bytes)?;
        Ok(u64::from_le_bytes(bytes))
    }

    fn try_fill_bytes(&mut self, destination: &mut [u8]) -> Result<(), Infallible> {
        match self.bytes.split_at_checked(destination.len()) {
            Some((now, later)) => {
                destination.copy_from_slice(now);
                self.bytes = later;
            }
            // The caller discards everything made from this.
            None => self.overrun = true,
        }

        Ok(())
    }
}

impl TryCryptoRng for Drawn<'_> {}

/// HPKE base mode: encrypts `buffer` in place to `recipient`.
pub(crate) fn seal_to(
    entropy: &mut impl Entropy,
    recipient: &[u8; 32],
    info: &[u8],
    associated_data: &[u8],
    buffer: &mut [u8],
) -> Result<Sealed, Error> {
    let ephemeral = Wiped::<32>::random(entropy)?;
    let recipient = <X25519HkdfSha256 as Kem>::PublicKey::from_bytes(recipient)
        .map_err(|_| Error::RecipientKey)?;
    let mut drawn = Drawn {
        bytes: ephemeral.expose(),
        overrun: false,
    };

    let (encapsulated, tag) =
        single_shot_seal_inout_detached_with_rng::<ChaCha20Poly1305, HkdfSha256, X25519HkdfSha256>(
            &OpModeS::Base,
            &recipient,
            info,
            InOutBuf::from(buffer),
            associated_data,
            &mut drawn,
        )
        .map_err(|_| Error::RecipientKey)?;

    // Anything else means HPKE did not take exactly what was drawn for it.
    if drawn.overrun || !drawn.bytes.is_empty() {
        return Err(Error::Randomness);
    }

    Ok((encapsulated.to_bytes().into(), tag.to_bytes().into()))
}

pub(crate) fn wrap_key(
    entropy: &mut impl Entropy,
    space_id: &SpaceId,
    key_id: KeyId,
    purpose: KeyPurpose,
    bytes: &[u8; KEY_BYTES],
    to: &WrapTo<'_>,
) -> Result<UnsignedKeyWrap, Error> {
    let unsealed = UnsealedKeyWrap {
        suite: Suite::V1,
        key_id,
        purpose,
        recipient: to.recipient.named(),
        sender: to.sender.clone(),
        space_seq: to.space_head.seq,
        space_head: to.space_head.hash,
    };
    let info = unsealed.hpke_info(space_id)?;

    let mut buffer = Wiped::<KEY_BYTES>::zeroed();
    buffer.expose_mut().copy_from_slice(bytes);
    let (encapsulated, tag) = seal_to(
        entropy,
        to.recipient.kem_public().as_bytes(),
        &info,
        b"",
        buffer.expose_mut(),
    )?;

    let wrapped = [&encapsulated[..], buffer.expose(), &tag].concat();
    let wrap = unsealed.with_wrapped(WrappedKey::new(wrapped));
    wrap.validate()?;

    Ok(wrap)
}

/// Opens `enc` followed by the ciphertext of the key, under the `info` of
/// everything the wrap says. The key is given only if it matches `commitment`.
fn open_wrap(
    pairs: &KeyPairs,
    space_id: &SpaceId,
    wrap: &KeyWrap,
    commitment: &KeyCommitment,
) -> Result<SpaceKey, Error> {
    wrap.validate()?;

    let (encapsulated, rest) = wrap
        .wrapped
        .as_bytes()
        .split_first_chunk::<32>()
        .ok_or(Error::WrappedKeyLength)?;
    let (ciphertext, tag) = rest
        .split_first_chunk::<KEY_BYTES>()
        .ok_or(Error::WrappedKeyLength)?;
    let tag: &[u8; 16] = tag.try_into().map_err(|_| Error::WrappedKeyLength)?;

    let private = <X25519HkdfSha256 as Kem>::PrivateKey::from_bytes(pairs.kem_private.expose())
        .map_err(|_| Error::Decryption)?;
    let encapsulated = <X25519HkdfSha256 as Kem>::EncappedKey::from_bytes(encapsulated)
        .map_err(|_| Error::Decryption)?;
    let tag = AeadTag::<ChaCha20Poly1305>::from_bytes(tag).map_err(|_| Error::Decryption)?;
    let info = wrap.hpke_info(space_id)?;

    let mut opened = Wiped::<KEY_BYTES>::zeroed();
    opened.expose_mut().copy_from_slice(ciphertext);
    single_shot_open_inout_detached::<ChaCha20Poly1305, HkdfSha256, X25519HkdfSha256>(
        &OpModeR::Base,
        &private,
        &encapsulated,
        &info,
        InOutBuf::from(opened.expose_mut().as_mut_slice()),
        b"",
        &tag,
    )
    .map_err(|_| Error::Decryption)?;

    let own = commitment_of(opened.expose(), space_id, &wrap.key_id, wrap.purpose)?;

    if !bool::from(own.as_bytes().ct_eq(commitment.as_bytes())) {
        return Err(Error::CommitmentMismatch);
    }

    Ok(SpaceKey::from_parts(wrap.purpose, wrap.key_id, opened))
}

impl DeviceKeys {
    /// The key of a wrap addressed to this device. Whether the wrap is one to
    /// accept is checked before, by `dbflux_sync_verify`, which also gives the
    /// `commitment` of its `key_id`.
    pub fn unwrap_key(
        &self,
        space_id: &SpaceId,
        wrap: &KeyWrap,
        commitment: &KeyCommitment,
    ) -> Result<SpaceKey, Error> {
        if !matches!(wrap.recipient, KeyRecipient::Device { .. }) {
            return Err(Error::WrongRecipient);
        }

        open_wrap(self.pairs(), space_id, wrap, commitment)
    }
}

impl RecoveryKeys {
    /// The key of a wrap addressed to this recovery key, checked against the
    /// `commitment` of its `key_id`.
    pub fn unwrap_key(
        &self,
        space_id: &SpaceId,
        wrap: &KeyWrap,
        commitment: &KeyCommitment,
    ) -> Result<SpaceKey, Error> {
        let own = self.kem_public();

        if !matches!(
            wrap.recipient,
            KeyRecipient::Recovery { recovery_kem_public, .. } if recovery_kem_public == own
        ) {
            return Err(Error::WrongRecipient);
        }

        open_wrap(self.pairs(), space_id, wrap, commitment)
    }
}

#[cfg(test)]
mod tests;
