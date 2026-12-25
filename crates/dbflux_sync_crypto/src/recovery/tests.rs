use ed25519_dalek::{Signer as _, SigningKey};
use x25519_dalek::{PublicKey as KemPublic, StaticSecret};

use super::RecoveryKeys;

/// The bytes 0 to 31 as phrase entropy. The expected values were computed with
/// Python's `hmac` and `hashlib`: PRK = HMAC-SHA256(32 zero bytes, entropy),
/// key = HMAC-SHA256(PRK, info || 0x01).
const SIGN_SEED: &str = "7da0c9c17fbddf43e9ad06fef0ce5af2def7fe20e48e332db6d93bc672b5cf1b";
const KEM_PRIVATE: &str = "d0c046ad78e15d8320d1b8d80397da37fe9dabea9956f1031cb928228ba66c48";

fn entropy() -> [u8; 32] {
    std::array::from_fn(|index| index as u8)
}

fn array(text: &str) -> [u8; 32] {
    hex::decode(text).unwrap().try_into().unwrap()
}

#[test]
fn derives_the_two_private_keys_under_their_labels() {
    let keys = RecoveryKeys::from_phrase_entropy(&entropy()).unwrap();

    assert_eq!(hex::encode(keys.pairs().sign_seed.expose()), SIGN_SEED);
    assert_eq!(hex::encode(keys.pairs().kem_private.expose()), KEM_PRIVATE);
}

#[test]
fn gives_the_public_keys_and_signs_with_the_derived_seed() {
    let keys = RecoveryKeys::from_phrase_entropy(&entropy()).unwrap();
    let signing = SigningKey::from_bytes(&array(SIGN_SEED));
    let kem = KemPublic::from(&StaticSecret::from(array(KEM_PRIVATE)));

    assert_eq!(
        keys.sign_public().as_bytes(),
        &signing.verifying_key().to_bytes()
    );
    assert_eq!(keys.kem_public().as_bytes(), kem.as_bytes());
    assert_eq!(
        keys.sign(b"input").as_bytes(),
        &signing.sign(b"input").to_bytes()
    );
}

#[test]
fn debug_shows_nothing() {
    let keys = RecoveryKeys::from_phrase_entropy(&entropy()).unwrap();

    assert_eq!(format!("{keys:?}"), "RecoveryKeys(redacted)");
}
