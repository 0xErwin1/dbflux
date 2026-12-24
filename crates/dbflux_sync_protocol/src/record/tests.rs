#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use super::{RecordEnvelope, RecordHeader, UnsignedRecordEnvelope};
use crate::{
    AccountId, Ciphertext, CollectionName, DeviceId, Error, KeyId, LocalId, Nonce, RecordId,
    SpaceId, Suite,
    encoding::labels,
    limits::MAX_CIPHERTEXT_BYTES,
    test_support::{
        account, be64, bytes, cat, device, hex_of, key_id, nonce, positional, record_id, signature,
        space, string, uuid, uuid_bytes, wire,
    },
};

fn envelope() -> RecordEnvelope {
    RecordEnvelope {
        suite: Suite::V1,
        record_id: record_id(),
        version: 3,
        key_id: key_id(),
        deleted: false,
        account_id: account(),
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
        record_id: signed.record_id,
        version: signed.version,
        key_id: signed.key_id,
        deleted: signed.deleted,
        account_id: signed.account_id,
        device_id: signed.device_id,
        nonce: signed.nonce,
        ciphertext: signed.ciphertext,
    }
}

/// suite, space_id, record_id, version, key_id, deleted of the fixture,
/// assembled from the README "Records" section.
fn aad_fields() -> Vec<u8> {
    cat(vec![
        vec![1],
        uuid_bytes(0x11),
        uuid_bytes(0x22),
        be64(3),
        uuid_bytes(0x33),
        vec![0],
    ])
}

fn signed_tail() -> Vec<u8> {
    cat(vec![
        uuid_bytes(0x1a),
        uuid_bytes(0x44),
        vec![0x55; 24],
        bytes(&[0xaa; 272]),
    ])
}

#[test]
fn associated_data_vector() {
    let expected = cat(vec![string("dbflux-sync/v1/record-aad"), aad_fields()]);
    let actual = envelope().associated_data(&space()).unwrap();
    assert_eq!(hex_of(&actual), hex_of(&expected));
}

#[test]
fn signature_input_vector() {
    let expected = cat(vec![
        string("dbflux-sync/v1/record-sig"),
        aad_fields(),
        signed_tail(),
    ]);
    let actual = envelope().signature_input(&space()).unwrap();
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
    let actual = envelope().hash_input(&space()).unwrap();
    assert_eq!(hex_of(&actual), hex_of(&expected));
}

#[test]
fn readme_worked_example() {
    let aad = envelope().associated_data(&space()).unwrap();
    assert_eq!(aad.len(), 87);
    assert_eq!(
        hex_of(&aad),
        "000000196462666c75782d73796e632f76312f7265636f72642d61616401111111111111111111111111111111112222222222222222222222222222222200000000000000033333333333333333333333333333333300"
    );
}

#[test]
fn unsigned_and_signed_forms_agree() {
    let space = space();
    let signed = envelope();
    let unsigned = unsigned();

    assert_eq!(
        unsigned.associated_data(&space).unwrap(),
        signed.associated_data(&space).unwrap()
    );
    assert_eq!(
        unsigned.signature_input(&space).unwrap(),
        signed.signature_input(&space).unwrap()
    );
    assert_eq!(unsigned.with_signature(signature()), signed);
}

#[test]
fn message_types_never_share_leading_bytes() {
    let space = space();
    let signed = envelope();
    let aad = signed.associated_data(&space).unwrap();
    let signature_input = signed.signature_input(&space).unwrap();
    let hash_input = signed.hash_input(&space).unwrap();

    for (label, encoded_bytes) in [
        (labels::RECORD_AAD, &aad),
        (labels::RECORD_SIG, &signature_input),
        (labels::RECORD_HASH, &hash_input),
    ] {
        assert!(encoded_bytes.starts_with(&string(label)), "{label}");
    }

    let prefix_length = 4 + labels::RECORD_AAD.len();
    assert_ne!(aad[..prefix_length], signature_input[..prefix_length]);
    assert_ne!(
        signature_input[..prefix_length],
        hash_input[..prefix_length + 1]
    );
    assert_ne!(aad[..prefix_length], hash_input[..prefix_length]);
}

#[test]
fn changing_any_single_field_changes_the_associated_data() {
    let space = space();
    let base = envelope().associated_data(&space).unwrap();

    let other_space = SpaceId::new(uuid(0x12));
    assert_ne!(envelope().associated_data(&other_space).unwrap(), base);

    let mut changed = Vec::new();

    let mut other_record_id = envelope();
    other_record_id.record_id = RecordId::new(uuid(0x23));
    changed.push(("record_id", other_record_id));
    let mut other_version = envelope();
    other_version.version = 4;
    changed.push(("version", other_version));
    let mut other_key_id = envelope();
    other_key_id.key_id = KeyId::new(uuid(0x34));
    changed.push(("key_id", other_key_id));
    let mut deleted = envelope();
    deleted.deleted = true;
    changed.push(("deleted", deleted));

    for (field, envelope) in changed {
        assert_ne!(envelope.associated_data(&space).unwrap(), base, "{field}");
    }
}

#[test]
fn fields_outside_the_associated_data_change_the_signature_input_and_hash_input() {
    let space = space();
    let base = envelope();

    let mut other_account = envelope();
    other_account.account_id = AccountId::new(uuid(0x1b));
    let mut other_device = envelope();
    other_device.device_id = DeviceId::new(uuid(0x45));
    let mut other_nonce = envelope();
    other_nonce.nonce = Nonce::new([0x56; 24]);
    let mut other_ciphertext = envelope();
    other_ciphertext.ciphertext = Ciphertext::new(vec![0xab; 5]);

    for (field, changed) in [
        ("account_id", other_account),
        ("device_id", other_device),
        ("nonce", other_nonce),
        ("ciphertext", other_ciphertext),
    ] {
        assert_eq!(
            changed.associated_data(&space).unwrap(),
            base.associated_data(&space).unwrap(),
            "{field}"
        );
        assert_ne!(
            changed.signature_input(&space).unwrap(),
            base.signature_input(&space).unwrap(),
            "{field}"
        );
        assert_ne!(
            changed.hash_input(&space).unwrap(),
            base.hash_input(&space).unwrap(),
            "{field}"
        );
    }

    let mut other_signature = envelope();
    other_signature.signature = crate::Signature::new([0x67; 64]);
    assert_eq!(
        other_signature.signature_input(&space).unwrap(),
        base.signature_input(&space).unwrap()
    );
    assert_ne!(
        other_signature.hash_input(&space).unwrap(),
        base.hash_input(&space).unwrap()
    );
}

#[test]
fn the_space_id_changes_every_canonical_string() {
    let other = SpaceId::new(uuid(0x12));
    let value = envelope();
    assert_ne!(
        value.signature_input(&space()).unwrap(),
        value.signature_input(&other).unwrap()
    );
    assert_ne!(
        value.hash_input(&space()).unwrap(),
        value.hash_input(&other).unwrap()
    );
}

#[test]
fn a_valid_envelope_validates() {
    assert_eq!(envelope().validate(), Ok(()));
    assert_eq!(unsigned().validate(), Ok(()));
}

#[test]
fn version_zero_is_rejected() {
    let mut zero_version = envelope();
    zero_version.version = 0;
    assert_eq!(zero_version.validate(), Err(Error::VersionZero));
    let mut unsigned_zero_version = unsigned();
    unsigned_zero_version.version = 0;
    assert_eq!(unsigned_zero_version.validate(), Err(Error::VersionZero));
}

#[test]
fn version_at_or_above_2_pow_53_is_rejected() {
    let mut candidate = envelope();
    candidate.version = 1 << 53;
    assert_eq!(
        candidate.validate(),
        Err(Error::IntegerOutOfRange {
            field: "version",
            value: 1 << 53
        })
    );
    candidate.version = (1 << 53) - 1;
    assert_eq!(candidate.validate(), Ok(()));
}

fn with_ciphertext_length(length: usize) -> RecordEnvelope {
    let mut value = envelope();
    value.ciphertext = Ciphertext::new(vec![0; length]);
    value
}

#[test]
fn ciphertext_must_be_the_tag_plus_a_non_zero_multiple_of_the_padding_block() {
    for length in [272, 16 + 512, 16 + 256 * 4095] {
        assert_eq!(
            with_ciphertext_length(length).validate(),
            Ok(()),
            "{length}"
        );
        let mut unsigned_value = unsigned();
        unsigned_value.ciphertext = Ciphertext::new(vec![0; length]);
        assert_eq!(unsigned_value.validate(), Ok(()), "unsigned {length}");
    }

    for length in [0, 1, 15, 16, 17, 271, 273, 16 + 511, 16 + 513] {
        assert_eq!(
            with_ciphertext_length(length).validate(),
            Err(Error::CiphertextBadLength { len: length }),
            "{length}"
        );
        let mut unsigned_value = unsigned();
        unsigned_value.ciphertext = Ciphertext::new(vec![0; length]);
        assert_eq!(
            unsigned_value.validate(),
            Err(Error::CiphertextBadLength { len: length }),
            "unsigned {length}"
        );
    }
}

#[test]
fn ciphertext_over_one_mebibyte_is_rejected() {
    // 1 MiB itself is not tag + multiple of 256, so the largest valid length
    // is 16 + 256 * 4095; the next valid shape is already over the limit.
    for length in [MAX_CIPHERTEXT_BYTES + 1, 16 + 256 * 4096] {
        assert_eq!(
            with_ciphertext_length(length).validate(),
            Err(Error::CiphertextTooLarge {
                len: length,
                limit: MAX_CIPHERTEXT_BYTES
            }),
            "{length}"
        );
    }
    assert_eq!(
        with_ciphertext_length(MAX_CIPHERTEXT_BYTES).validate(),
        Err(Error::CiphertextBadLength {
            len: MAX_CIPHERTEXT_BYTES
        })
    );
}

const ENVELOPE_JSON: &str = "{\"suite\":1,\"record_id\":\"22222222-2222-2222-2222-222222222222\",\"version\":3,\"key_id\":\"33333333-3333-3333-3333-333333333333\",\"deleted\":false,\"account_id\":\"1a1a1a1a-1a1a-1a1a-1a1a-1a1a1a1a1a1a\",\"device_id\":\"44444444-4444-4444-4444-444444444444\",\"nonce\":\"VVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVV\",\"ciphertext\":\"qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqo=\",\"signature\":\"ZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZg==\"}";

#[test]
fn json_wire_shape_is_pinned() {
    assert_eq!(serde_json::to_string(&envelope()).unwrap(), ENVELOPE_JSON);
    assert_eq!(
        serde_json::from_str::<RecordEnvelope>(ENVELOPE_JSON).unwrap(),
        envelope()
    );
}

#[test]
fn json_rejects_a_positional_array() {
    let value = envelope();
    let array = positional(vec![
        wire(&value.suite),
        wire(&value.record_id),
        value.version.to_string(),
        wire(&value.key_id),
        value.deleted.to_string(),
        wire(&value.account_id),
        wire(&value.device_id),
        wire(&value.nonce),
        wire(&value.ciphertext),
        wire(&value.signature),
    ]);
    assert!(serde_json::from_str::<RecordEnvelope>(&array).is_err());
    assert_eq!(
        serde_json::from_str::<RecordEnvelope>(ENVELOPE_JSON).unwrap(),
        value
    );
}

#[test]
fn json_rejects_unknown_fields_bad_types_and_unknown_suites() {
    let with_extra = ENVELOPE_JSON.replacen('{', "{\"extra\":1,", 1);
    assert!(serde_json::from_str::<RecordEnvelope>(&with_extra).is_err());

    let unknown_suite = ENVELOPE_JSON.replacen("\"suite\":1", "\"suite\":2", 1);
    assert!(serde_json::from_str::<RecordEnvelope>(&unknown_suite).is_err());

    let bad_bool = ENVELOPE_JSON.replacen("\"deleted\":false", "\"deleted\":\"no\"", 1);
    assert!(serde_json::from_str::<RecordEnvelope>(&bad_bool).is_err());

    let short_nonce = ENVELOPE_JSON.replacen(
        "VVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVV",
        "VVVVVVVVVVVVVVVVVVVVVVVVVVVVVVU=",
        1,
    );
    assert!(serde_json::from_str::<RecordEnvelope>(&short_nonce).is_err());

    let missing = ENVELOPE_JSON.replacen("\"version\":3,", "", 1);
    assert_ne!(missing, ENVELOPE_JSON);
    assert!(serde_json::from_str::<RecordEnvelope>(&missing).is_err());
}

#[test]
fn json_rejects_the_record_type_in_the_envelope() {
    for (field, member) in [
        ("collection", "\"collection\":\"snippet\""),
        ("format", "\"format\":2"),
    ] {
        let json = ENVELOPE_JSON.replacen('{', &format!("{{{member},"), 1);
        let error = serde_json::from_str::<RecordEnvelope>(&json)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(&format!("unknown field `{field}`")),
            "{error}"
        );
    }
}

#[test]
fn version_zero_survives_parsing_and_is_caught_by_validate() {
    let zero = ENVELOPE_JSON.replacen("\"version\":3", "\"version\":0", 1);
    let parsed: RecordEnvelope = serde_json::from_str(&zero).unwrap();
    assert_eq!(parsed.validate(), Err(Error::VersionZero));
}

fn header(collection: &str, local_id: &str, format: u32) -> RecordHeader {
    RecordHeader {
        collection: CollectionName::new(collection).unwrap(),
        local_id: LocalId::new(local_id).unwrap(),
        format,
    }
}

fn record_id_input(collection: &str, local_id: &str) -> Vec<u8> {
    header(collection, local_id, 1)
        .record_id_input(&space())
        .unwrap()
}

#[test]
fn record_id_input_vector() {
    let expected = cat(vec![
        string("dbflux-sync/v1/record-id"),
        uuid_bytes(0x11),
        string("snippet"),
        string("local-1"),
    ]);
    assert_eq!(
        hex_of(&record_id_input("snippet", "local-1")),
        hex_of(&expected)
    );
}

#[test]
fn record_id_input_depends_on_space_collection_and_local_id_but_not_format() {
    let base = record_id_input("snippet", "ab");

    let other_space = header("snippet", "ab", 1)
        .record_id_input(&SpaceId::new(uuid(0x12)))
        .unwrap();
    assert_ne!(other_space, base);
    assert_ne!(record_id_input("secret", "ab"), base);
    assert_ne!(record_id_input("snippet", "ac"), base);
    assert_eq!(
        header("snippet", "ab", 2)
            .record_id_input(&space())
            .unwrap(),
        base
    );
    assert_ne!(record_id_input("snippeta", "b"), base);
}

const HEADER_JSON: &str = "{\"collection\":\"snippet\",\"local_id\":\"local-1\",\"format\":2}";

#[test]
fn record_header_json_wire_shape_is_pinned() {
    let value = header("snippet", "local-1", 2);
    assert_eq!(wire(&value), HEADER_JSON);
    assert_eq!(
        serde_json::from_str::<RecordHeader>(HEADER_JSON).unwrap(),
        value
    );
}

#[test]
fn record_header_json_is_strict() {
    let long_local_id = "a".repeat(129);
    let rejected = [
        HEADER_JSON.replacen('{', "{\"x\":1,", 1),
        HEADER_JSON.replacen(",\"format\":2", "", 1),
        HEADER_JSON.replacen("snippet", "Snippet", 1),
        HEADER_JSON.replacen("local-1", "", 1),
        HEADER_JSON.replacen("local-1", &long_local_id, 1),
        positional(vec![wire("snippet"), wire("local-1"), "2".to_owned()]),
    ];

    for json in rejected {
        assert_ne!(json, HEADER_JSON);
        assert!(
            serde_json::from_str::<RecordHeader>(&json).is_err(),
            "{json}"
        );
    }
}
