use uuid::Uuid;

use super::{
    key_commitment_info, record_ids_key_info, record_key_info, recovery_kem_info,
    recovery_sign_info,
};
use crate::{KeyId, KeyPurpose, SpaceId};

// Computed independently with Python's `struct` module: a `u32` length, the
// label, then each uuid's 16 bytes.
#[test]
fn recovery_info_holds_only_its_label() {
    assert_eq!(
        hex::encode(recovery_sign_info().unwrap()),
        "0000001c6462666c75782d73796e632f76312f7265636f766572792d7369676e"
    );
    assert_eq!(
        hex::encode(recovery_kem_info().unwrap()),
        "0000001b6462666c75782d73796e632f76312f7265636f766572792d6b656d"
    );
}

#[test]
fn space_key_info_holds_its_label_the_space_and_the_key_id() {
    let space_id = SpaceId::new(Uuid::from_bytes([0x11; 16]));
    let key_id = KeyId::new(Uuid::from_bytes([0x33; 16]));

    assert_eq!(
        hex::encode(record_key_info(&space_id, &key_id).unwrap()),
        "000000196462666c75782d73796e632f76312f7265636f72642d6b65791111111111111111111111111111111133333333333333333333333333333333"
    );
    assert_eq!(
        hex::encode(record_ids_key_info(&space_id, &key_id).unwrap()),
        "0000001d6462666c75782d73796e632f76312f7265636f72642d6964732d6b65791111111111111111111111111111111133333333333333333333333333333333"
    );
}

#[test]
fn key_commitment_info_holds_its_label_the_space_the_key_id_and_the_purpose() {
    let space_id = SpaceId::new(Uuid::from_bytes([0x11; 16]));
    let key_id = KeyId::new(Uuid::from_bytes([0x33; 16]));

    for (purpose, byte) in [
        (KeyPurpose::Records, "01"),
        (KeyPurpose::Audit, "02"),
        (KeyPurpose::RecordIds, "03"),
    ] {
        assert_eq!(
            hex::encode(key_commitment_info(&space_id, &key_id, purpose).unwrap()),
            format!(
                "0000001d6462666c75782d73796e632f76312f6b65792d636f6d6d69746d656e741111111111111111111111111111111133333333333333333333333333333333{byte}"
            )
        );
    }
}
