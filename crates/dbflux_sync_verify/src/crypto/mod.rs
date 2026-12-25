//! SHA-256, strict Ed25519 verification (README "Suite") and keys of small order.

use dbflux_sync_protocol::{Hash, PublicKey, Signature};
use ed25519_dalek::VerifyingKey;
use sha2::{Digest, Sha256};

pub(crate) fn sha256(input: &[u8]) -> Hash {
    Hash::new(Sha256::digest(input).into())
}

/// `None` for a point encoded in a non-canonical way. dalek accepts those, and
/// `verify_strict` only rejects the small-order ones.
fn verifying_key(public: &PublicKey) -> Option<VerifyingKey> {
    let key = VerifyingKey::from_bytes(public.as_bytes()).ok()?;

    (key.to_edwards().compress().as_bytes() == public.as_bytes()).then_some(key)
}

/// Whether `public`, as an Ed25519 key, is a point of small order in any
/// encoding. Bytes that are no point at all are not.
pub(crate) fn is_small_order_sign_key(public: &PublicKey) -> bool {
    VerifyingKey::from_bytes(public.as_bytes()).is_ok_and(|key| key.is_weak())
}

/// Whether `public`, as an X25519 key, is a point of small order in any
/// encoding: exactly then a clamped scalar, whichever it is, gives all zeros.
pub(crate) fn is_small_order_kem_key(public: &PublicKey) -> bool {
    x25519_dalek::x25519([0; 32], *public.as_bytes()) == [0; 32]
}

pub(crate) fn verify(public: &PublicKey, message: &[u8], signature: &Signature) -> bool {
    let signature = ed25519_dalek::Signature::from_bytes(signature.as_bytes());

    verifying_key(public).is_some_and(|key| key.verify_strict(message, &signature).is_ok())
}

#[cfg(test)]
mod tests;
