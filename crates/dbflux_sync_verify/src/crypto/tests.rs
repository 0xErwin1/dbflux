#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use dbflux_sync_protocol::{PublicKey, Signature};
use ed25519_dalek::{Signer as _, SigningKey, VerifyingKey};

use super::{sha256, verify, verifying_key};

fn signed(message: &[u8]) -> (PublicKey, [u8; 64]) {
    let key = SigningKey::from_bytes(&[7; 32]);

    (
        PublicKey::new(key.verifying_key().to_bytes()),
        key.sign(message).to_bytes(),
    )
}

#[test]
fn hashes_with_sha256() {
    let expected = [
        0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae, 0x22,
        0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61, 0xf2, 0x00,
        0x15, 0xad,
    ];

    assert_eq!(sha256(b"abc").as_bytes(), &expected);
}

#[test]
fn accepts_only_the_signed_message() {
    let (public, signature) = signed(b"message");
    let signature = Signature::new(signature);

    assert!(verify(&public, b"message", &signature));
    assert!(!verify(&public, b"messagf", &signature));
}

#[test]
fn rejects_a_small_order_public_key() {
    // The identity point: R = identity and s = 0 satisfy the cofactored
    // equation for every message.
    let mut identity = [0; 32];
    identity[0] = 1;
    let mut signature = [0; 64];
    signature[0] = 1;

    assert!(!verify(
        &PublicKey::new(identity),
        b"anything",
        &Signature::new(signature)
    ));
}

#[test]
fn rejects_a_non_canonical_scalar() {
    // The group order L, little-endian; s + L is the same scalar.
    const ORDER: [u8; 32] = [
        0xed, 0xd3, 0xf5, 0x5c, 0x1a, 0x63, 0x12, 0x58, 0xd6, 0x9c, 0xf7, 0xa2, 0xde, 0xf9, 0xde,
        0x14, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x10,
    ];
    let (public, mut signature) = signed(b"message");
    let mut carry = 0u16;

    for (byte, order) in signature.iter_mut().skip(32).zip(ORDER) {
        let sum = u16::from(*byte) + u16::from(order) + carry;
        *byte = sum.to_le_bytes()[0];
        carry = sum >> 8;
    }

    assert!(!verify(&public, b"message", &Signature::new(signature)));
}

#[test]
fn rejects_a_non_canonical_public_key_encoding() {
    // y = p + k encodes the same point as y = k; pick a k whose point exists and
    // is not of small order, so only canonicity can reject it.
    let encoding = (2u8..19)
        .map(|k| {
            let mut bytes = [0xff; 32];
            bytes[0] = 0xed + k;
            bytes[31] = 0x7f;
            bytes
        })
        .find(|bytes| VerifyingKey::from_bytes(bytes).is_ok_and(|key| !key.is_weak()))
        .unwrap();

    assert!(verifying_key(&PublicKey::new(encoding)).is_none());
}
