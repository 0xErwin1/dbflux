#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use super::{RecordEnvelope, UnsignedRecordEnvelope};
use crate::{
    Ciphertext, CollectionName, DeviceId, Error, KeyId, Nonce, RecordId, Suite,
    encoding::labels,
    limits::MAX_CIPHERTEXT_BYTES,
    test_support::{
        account, be32, be64, bytes, cat, device, hex_of, key_id, nonce, record_id, signature,
        string, uuid, uuid_bytes,
    },
};

fn envelope() -> RecordEnvelope {
    RecordEnvelope {
        suite: Suite::V1,
        collection: CollectionName::new("connection_profile").unwrap(),
        record_id: record_id(),
        version: 3,
        format: 2,
        key_id: key_id(),
        deleted: false,
        device_id: device(),
        nonce: nonce(),
        ciphertext: Ciphertext::new(vec![0xaa; 272]),
        signature: signature(),
    }
}

fn unsigned() -> UnsignedRecordEnvelope {
    let signed = envelope();
    UnsignedRecordEnvelope {
        suite: signed.suite,
        collection: signed.collection,
        record_id: signed.record_id,
        version: signed.version,
        format: signed.format,
        key_id: signed.key_id,
        deleted: signed.deleted,
        device_id: signed.device_id,
        nonce: signed.nonce,
        ciphertext: signed.ciphertext,
    }
}

/// suite, account_id, collection, record_id, version, format, key_id, deleted
/// of the fixture, assembled from the README "Records" table.
fn aad_fields() -> Vec<u8> {
    cat(vec![
        vec![1],
        uuid_bytes(0x11),
        string("connection_profile"),
        uuid_bytes(0x22),
        be64(3),
        be32(2),
        uuid_bytes(0x33),
        vec![0],
    ])
}

fn signed_tail() -> Vec<u8> {
    cat(vec![uuid_bytes(0x44), vec![0x55; 24], bytes(&[0xaa; 272])])
}

#[test]
fn associated_data_vector() {
    let expected = cat(vec![string("dbflux-sync/v1/record-aad"), aad_fields()]);
    let actual = envelope().associated_data(&account()).unwrap();
    assert_eq!(hex_of(&actual), hex_of(&expected));
}

#[test]
fn signature_input_vector() {
    let expected = cat(vec![
        string("dbflux-sync/v1/record-sig"),
        aad_fields(),
        signed_tail(),
    ]);
    let actual = envelope().signature_input(&account()).unwrap();
    assert_eq!(hex_of(&actual), hex_of(&expected));
}

#[test]
fn hash_input_vector() {
    let expected = cat(vec![
        string("dbflux-sync/v1/record-hash"),
        aad_fields(),
        signed_tail(),
        vec![0x66; 64],
    ]);
    let actual = envelope().hash_input(&account()).unwrap();
    assert_eq!(hex_of(&actual), hex_of(&expected));
}

#[test]
fn readme_worked_example() {
    let mut example = envelope();
    example.version = 3;
    let aad = example.associated_data(&account()).unwrap();
    assert_eq!(
        hex_of(&aad),
        "000000196462666c75782d73796e632f76312f7265636f72642d616164011111111111111111111111111111111100000012636f6e6e656374696f6e5f70726f66696c65222222222222222222222222222222220000000000000003000000023333333333333333333333333333333300"
    );
}

#[test]
fn unsigned_and_signed_forms_agree() {
    let account = account();
    let signed = envelope();
    let unsigned = unsigned();

    assert_eq!(
        unsigned.associated_data(&account).unwrap(),
        signed.associated_data(&account).unwrap()
    );
    assert_eq!(
        unsigned.signature_input(&account).unwrap(),
        signed.signature_input(&account).unwrap()
    );
    assert_eq!(unsigned.with_signature(signature()), signed);
}

#[test]
fn message_types_never_share_leading_bytes() {
    let account = account();
    let signed = envelope();
    let aad = signed.associated_data(&account).unwrap();
    let sig = signed.signature_input(&account).unwrap();
    let hash = signed.hash_input(&account).unwrap();

    for (label, bytes_) in [
        (labels::RECORD_AAD, &aad),
        (labels::RECORD_SIG, &sig),
        (labels::RECORD_HASH, &hash),
    ] {
        assert!(bytes_.starts_with(&string(label)), "{label}");
    }

    let prefix_len = 4 + labels::RECORD_AAD.len();
    assert_ne!(aad[..prefix_len], sig[..prefix_len]);
    assert_ne!(sig[..prefix_len], hash[..prefix_len + 1]);
    assert_ne!(aad[..prefix_len], hash[..prefix_len]);
}

#[test]
fn changing_any_single_field_changes_the_associated_data() {
    let account = account();
    let base = envelope().associated_data(&account).unwrap();

    let other_account = crate::AccountId::new(uuid(0x12));
    assert_ne!(envelope().associated_data(&other_account).unwrap(), base);

    let mut changed = Vec::new();

    let mut e = envelope();
    e.collection = CollectionName::new("connection_profilf").unwrap();
    changed.push(("collection", e));
    let mut e = envelope();
    e.record_id = RecordId::new(uuid(0x23));
    changed.push(("record_id", e));
    let mut e = envelope();
    e.version = 4;
    changed.push(("version", e));
    let mut e = envelope();
    e.format = 3;
    changed.push(("format", e));
    let mut e = envelope();
    e.key_id = KeyId::new(uuid(0x34));
    changed.push(("key_id", e));
    let mut e = envelope();
    e.deleted = true;
    changed.push(("deleted", e));

    for (field, envelope) in changed {
        assert_ne!(envelope.associated_data(&account).unwrap(), base, "{field}");
    }
}

#[test]
fn fields_outside_the_associated_data_change_the_signature_input_and_hash_input() {
    let account = account();
    let base = envelope();

    let mut e = envelope();
    e.device_id = DeviceId::new(uuid(0x45));
    assert_eq!(
        e.associated_data(&account).unwrap(),
        base.associated_data(&account).unwrap()
    );
    assert_ne!(
        e.signature_input(&account).unwrap(),
        base.signature_input(&account).unwrap()
    );

    let mut e = envelope();
    e.nonce = Nonce::new([0x56; 24]);
    assert_ne!(
        e.signature_input(&account).unwrap(),
        base.signature_input(&account).unwrap()
    );

    let mut e = envelope();
    e.ciphertext = Ciphertext::new(vec![0xab; 5]);
    assert_ne!(
        e.signature_input(&account).unwrap(),
        base.signature_input(&account).unwrap()
    );

    let mut e = envelope();
    e.signature = crate::Signature::new([0x67; 64]);
    assert_eq!(
        e.signature_input(&account).unwrap(),
        base.signature_input(&account).unwrap()
    );
    assert_ne!(
        e.hash_input(&account).unwrap(),
        base.hash_input(&account).unwrap()
    );
}

#[test]
fn the_account_id_changes_every_canonical_string() {
    let other = crate::AccountId::new(uuid(0x12));
    let e = envelope();
    assert_ne!(
        e.signature_input(&account()).unwrap(),
        e.signature_input(&other).unwrap()
    );
    assert_ne!(
        e.hash_input(&account()).unwrap(),
        e.hash_input(&other).unwrap()
    );
}

#[test]
fn a_valid_envelope_validates() {
    assert_eq!(envelope().validate(), Ok(()));
    assert_eq!(unsigned().validate(), Ok(()));
}

#[test]
fn version_zero_is_rejected() {
    let mut e = envelope();
    e.version = 0;
    assert_eq!(e.validate(), Err(Error::VersionZero));
    let mut u = unsigned();
    u.version = 0;
    assert_eq!(u.validate(), Err(Error::VersionZero));
}

#[test]
fn version_at_or_above_2_pow_53_is_rejected() {
    let mut e = envelope();
    e.version = 1 << 53;
    assert_eq!(
        e.validate(),
        Err(Error::IntegerOutOfRange {
            field: "version",
            value: 1 << 53
        })
    );
    e.version = (1 << 53) - 1;
    assert_eq!(e.validate(), Ok(()));
}

fn with_ciphertext_len(len: usize) -> RecordEnvelope {
    let mut e = envelope();
    e.ciphertext = Ciphertext::new(vec![0; len]);
    e
}

#[test]
fn ciphertext_must_be_the_tag_plus_a_non_zero_multiple_of_the_padding_block() {
    for len in [272, 16 + 512, 16 + 256 * 4095] {
        assert_eq!(with_ciphertext_len(len).validate(), Ok(()), "{len}");
        let mut u = unsigned();
        u.ciphertext = Ciphertext::new(vec![0; len]);
        assert_eq!(u.validate(), Ok(()), "unsigned {len}");
    }

    for len in [0, 1, 15, 16, 17, 271, 273, 16 + 511, 16 + 513] {
        assert_eq!(
            with_ciphertext_len(len).validate(),
            Err(Error::CiphertextBadLength { len }),
            "{len}"
        );
        let mut u = unsigned();
        u.ciphertext = Ciphertext::new(vec![0; len]);
        assert_eq!(
            u.validate(),
            Err(Error::CiphertextBadLength { len }),
            "unsigned {len}"
        );
    }
}

#[test]
fn ciphertext_over_one_mebibyte_is_rejected() {
    // 1 MiB itself is not tag + multiple of 256, so the largest valid length
    // is 16 + 256 * 4095; the next valid shape is already over the limit.
    for len in [MAX_CIPHERTEXT_BYTES + 1, 16 + 256 * 4096] {
        assert_eq!(
            with_ciphertext_len(len).validate(),
            Err(Error::CiphertextTooLarge {
                len,
                limit: MAX_CIPHERTEXT_BYTES
            }),
            "{len}"
        );
    }
    assert_eq!(
        with_ciphertext_len(MAX_CIPHERTEXT_BYTES).validate(),
        Err(Error::CiphertextBadLength {
            len: MAX_CIPHERTEXT_BYTES
        })
    );
}

const ENVELOPE_JSON: &str = "{\"suite\":1,\"collection\":\"connection_profile\",\"record_id\":\"22222222-2222-2222-2222-222222222222\",\"version\":3,\"format\":2,\"key_id\":\"33333333-3333-3333-3333-333333333333\",\"deleted\":false,\"device_id\":\"44444444-4444-4444-4444-444444444444\",\"nonce\":\"VVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVV\",\"ciphertext\":\"qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqo=\",\"signature\":\"ZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZg==\"}";

#[test]
fn json_wire_shape_is_pinned() {
    assert_eq!(serde_json::to_string(&envelope()).unwrap(), ENVELOPE_JSON);
    assert_eq!(
        serde_json::from_str::<RecordEnvelope>(ENVELOPE_JSON).unwrap(),
        envelope()
    );
}

#[test]
fn json_rejects_unknown_fields_bad_types_and_unknown_suites() {
    let with_extra = ENVELOPE_JSON.replacen('{', "{\"extra\":1,", 1);
    assert!(serde_json::from_str::<RecordEnvelope>(&with_extra).is_err());

    let unknown_suite = ENVELOPE_JSON.replacen("\"suite\":1", "\"suite\":2", 1);
    assert!(serde_json::from_str::<RecordEnvelope>(&unknown_suite).is_err());

    let bad_collection = ENVELOPE_JSON.replacen("connection_profile", "Connection", 1);
    assert!(serde_json::from_str::<RecordEnvelope>(&bad_collection).is_err());

    let bad_bool = ENVELOPE_JSON.replacen("\"deleted\":false", "\"deleted\":\"no\"", 1);
    assert!(serde_json::from_str::<RecordEnvelope>(&bad_bool).is_err());

    let short_nonce = ENVELOPE_JSON.replacen(
        "VVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVV",
        "VVVVVVVVVVVVVVVVVVVVVVVVVVVVVVU=",
        1,
    );
    assert!(serde_json::from_str::<RecordEnvelope>(&short_nonce).is_err());

    let missing = ENVELOPE_JSON.replacen("\"format\":2,", "", 1);
    assert!(serde_json::from_str::<RecordEnvelope>(&missing).is_err());
}

#[test]
fn version_zero_survives_parsing_and_is_caught_by_validate() {
    let zero = ENVELOPE_JSON.replacen("\"version\":3", "\"version\":0", 1);
    let parsed: RecordEnvelope = serde_json::from_str(&zero).unwrap();
    assert_eq!(parsed.validate(), Err(Error::VersionZero));
}
