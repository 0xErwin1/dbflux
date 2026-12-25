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

// The README vector: the input and the RFC 8032 signature computed with Python's
// standard library, from the phrases of the bytes 0 to 31 and 32 to 63.
#[test]
fn authorizes_the_replacement_of_the_readme_vector() {
    let old = RecoveryKeys::from_phrase_entropy(&entropy()).unwrap();
    let new =
        RecoveryKeys::from_phrase_entropy(&std::array::from_fn(|index| index as u8 + 32)).unwrap();
    let account = dbflux_sync_protocol::AccountId::new(uuid::Uuid::from_bytes([0x11; 16]));
    let head = dbflux_sync_protocol::Head {
        seq: 3,
        hash: dbflux_sync_protocol::Hash::new(std::array::from_fn(|index| index as u8 + 64)),
    };

    assert_eq!(
        hex::encode(new.sign_public().as_bytes()),
        "2c3d0a744c7af6ba61472140559729336ef3e2fbb3d77434ef3c4025aaec3563"
    );
    assert_eq!(
        hex::encode(new.kem_public().as_bytes()),
        "371874ac83bc412c94f7820afa5f4d1c0670e14c89186aa36e3e039394c4d32b"
    );
    let authorization = old.authorize_replacement(&account, head, &new).unwrap();
    assert_eq!(
        hex::encode(authorization.as_bytes()),
        "a681b0f03620af1c8943287486eb62408a60a57c9343ebade1883071acb34d04\
         72ead5ba2f5edaa625977049d1c52d1c615047d1e43f702d8e00b31100eb3f0b"
    );
}
