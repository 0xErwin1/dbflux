use dbflux_sync_protocol::{
    CollectionName, KeyId, KeyPurpose, LocalId, RecordHeader, RecordId, SpaceId,
};
use uuid::Uuid;

use super::{AuditKey, RecordIdsKey, RecordsKey, SpaceKey};
use crate::{error::Error, random::tests::Script, wiped::Wiped};

// The space key is the bytes 32 to 63, the space id 16 bytes of 0x11 and the
// key id 16 bytes of 0x33. The expected values were computed with Python's
// `hmac`, `hashlib` and `struct`: PRK = HMAC-SHA256(32 zero bytes, key),
// derived = HMAC-SHA256(PRK, info || 0x01), and the record id is the first 16
// bytes of HMAC-SHA256(derived, record-id input) with version 8.
const RECORD_KEY: &str = "0c93eba38d81898354904839cbcbdacd83c9c8dd5f993606152f75259f93eeec";
const HMAC_KEY: &str = "9addc451c4d3bc1c937d22ee0ceb2200b5679ccd25fd9c34b02012437451e68e";
const RECORD_ID: &str = "bf451e4a-a18c-8009-a97e-32e76ea17743";

fn bytes() -> Wiped<32> {
    let mut wiped = Wiped::zeroed();
    *wiped.expose_mut() = std::array::from_fn(|index| index as u8 + 32);
    wiped
}

fn key_id(byte: u8) -> KeyId {
    KeyId::new(Uuid::from_bytes([byte; 16]))
}

fn space_id(byte: u8) -> SpaceId {
    SpaceId::new(Uuid::from_bytes([byte; 16]))
}

fn header(collection: &str, local_id: &str, format: u32) -> RecordHeader {
    RecordHeader {
        collection: CollectionName::new(collection).unwrap(),
        local_id: LocalId::new(local_id).unwrap(),
        format,
    }
}

fn ids_key(id: u8) -> RecordIdsKey {
    RecordIdsKey::from_parts(key_id(id), bytes())
}

fn record_id(key: &RecordIdsKey, space: u8, header: &RecordHeader) -> RecordId {
    key.record_id(&space_id(space), header).unwrap()
}

#[test]
fn the_record_key_is_derived_under_its_label_space_and_key_id() {
    let key = RecordsKey::from_parts(key_id(0x33), bytes());
    let derived = key.record_key(&space_id(0x11)).unwrap();

    assert_eq!(hex::encode(derived.expose()), RECORD_KEY);
}

#[test]
fn the_record_ids_key_is_derived_under_its_label_space_and_key_id() {
    let derived = ids_key(0x33).hmac_key(&space_id(0x11)).unwrap();

    assert_eq!(hex::encode(derived.expose()), HMAC_KEY);
}

#[test]
fn a_record_id_is_the_truncated_hmac_of_its_input() {
    let id = record_id(
        &ids_key(0x33),
        0x11,
        &header("connection_profile", "primary", 1),
    );

    assert_eq!(id.to_string(), RECORD_ID);
}

#[test]
fn a_record_id_depends_on_the_space_the_key_and_the_names_but_not_the_format() {
    let base = header("connection_profile", "primary", 1);
    let id = record_id(&ids_key(0x33), 0x11, &base);

    for (other, what) in [
        (record_id(&ids_key(0x33), 0x12, &base), "space"),
        (record_id(&ids_key(0x34), 0x11, &base), "key id"),
        (
            record_id(&ids_key(0x33), 0x11, &header("secret", "primary", 1)),
            "collection",
        ),
        (
            record_id(
                &ids_key(0x33),
                0x11,
                &header("connection_profile", "other", 1),
            ),
            "local id",
        ),
    ] {
        assert_ne!(id, other, "{what}");
    }

    let newer_format = header("connection_profile", "primary", 2);
    assert_eq!(record_id(&ids_key(0x33), 0x11, &newer_format), id);
}

#[test]
fn a_generated_key_draws_its_bytes_and_a_version_4_id() {
    let mut drawn = vec![0xab; 32];
    drawn.extend([0xff; 16]);
    let mut script = Script::new(drawn);

    let key = RecordsKey::generate_with(&mut script).unwrap();

    assert_eq!(key.bytes(), &[0xab; 32]);
    assert_eq!(
        key.key_id().to_string(),
        "ffffffff-ffff-4fff-bfff-ffffffffffff"
    );
    assert_eq!(script.remaining(), 0);
}

#[test]
fn generated_keys_differ() {
    let first = RecordIdsKey::generate().unwrap();
    let second = RecordIdsKey::generate().unwrap();

    assert_ne!(first.key_id(), second.key_id());
    assert_ne!(first.bytes(), second.bytes());
}

#[test]
fn a_failure_of_the_randomness_is_an_error() {
    for available in [0, 32, 47] {
        let result = AuditKey::generate_with(&mut Script::new(vec![1; available]));

        assert_eq!(result.err(), Some(Error::Randomness), "{available}");
    }
}

#[test]
fn a_space_key_says_its_purpose_and_id() {
    let cases = [
        (
            SpaceKey::Records(RecordsKey::from_parts(key_id(1), bytes())),
            KeyPurpose::Records,
        ),
        (
            SpaceKey::Audit(AuditKey::from_parts(key_id(1), bytes())),
            KeyPurpose::Audit,
        ),
        (SpaceKey::RecordIds(ids_key(1)), KeyPurpose::RecordIds),
    ];

    for (key, purpose) in cases {
        assert_eq!(key.purpose(), purpose);
        assert_eq!(key.key_id(), key_id(1));
    }
}

#[test]
fn debug_shows_nothing_but_the_type() {
    let key = SpaceKey::RecordIds(ids_key(1));

    assert_eq!(format!("{key:?}"), "RecordIds(RecordIdsKey(redacted))");
}

// Computed with Python's `hmac`, `hashlib` and `struct`, as the keys above,
// with `info` = label, space id, key id and purpose.
#[test]
fn the_commitment_of_a_key_is_derived_under_its_label_space_key_id_and_purpose() {
    let cases = [
        (
            SpaceKey::Records(RecordsKey::from_parts(key_id(0x33), bytes())),
            "0a37d6c92920e566859314e18d114a3da23e36ab07f62f45291d32a0cdd36ca0",
        ),
        (
            SpaceKey::Audit(AuditKey::from_parts(key_id(0x33), bytes())),
            "a86e7e14210eb26ab0973a085d82fee5165a09e29e71784b0f44e16a884c2f89",
        ),
        (
            SpaceKey::RecordIds(ids_key(0x33)),
            "979b8be1b23d23c52c06ca56f236d6e2483091553e1ac995eab1a6de46623b3c",
        ),
    ];

    for (key, expected) in cases {
        let commitment = key.commitment(&space_id(0x11)).unwrap();

        assert_eq!(hex::encode(commitment.as_bytes()), expected);
    }

    let typed = RecordsKey::from_parts(key_id(0x33), bytes());
    assert_eq!(
        typed.commitment(&space_id(0x11)).unwrap(),
        SpaceKey::Records(typed)
            .commitment(&space_id(0x11))
            .unwrap()
    );
}
