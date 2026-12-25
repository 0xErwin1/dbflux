//! An Ed25519 and an X25519 private key, as a device and a recovery phrase hold
//! them.

use dbflux_sync_protocol::{PublicKey, Signature};
use ed25519_dalek::{Signer as _, SigningKey};
use x25519_dalek::{PublicKey as KemPublicKey, StaticSecret};

use crate::wiped::Wiped;

pub(crate) struct KeyPairs {
    /// The RFC 8032 private key.
    pub(crate) sign_seed: Wiped<32>,
    /// The RFC 7748 private key, unclamped.
    pub(crate) kem_private: Wiped<32>,
}

impl KeyPairs {
    pub(crate) fn sign_public(&self) -> PublicKey {
        PublicKey::new(self.signing_key().verifying_key().to_bytes())
    }

    pub(crate) fn kem_public(&self) -> PublicKey {
        let private = StaticSecret::from(*self.kem_private.expose());
        PublicKey::new(KemPublicKey::from(&private).to_bytes())
    }

    pub(crate) fn sign(&self, input: &[u8]) -> Signature {
        Signature::new(self.signing_key().sign(input).to_bytes())
    }

    fn signing_key(&self) -> SigningKey {
        SigningKey::from_bytes(self.sign_seed.expose())
    }
}
