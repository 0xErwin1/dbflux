#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use super::{KeyPurpose, SpaceEntry, SpaceOp, UnsignedSpaceEntry};
use crate::{
    AccountId, Author, DeviceId, Error, Hash, KeyCommitment, KeyId, Signature, SpaceId,
    test_support::{
        author, author_bytes, be64, bei64, cat, hash, hex_of, key_id, positional, signature, space,
        string, uuid, uuid_bytes, wire,
    },
};

const MS: i64 = 1_700_000_000_000;

fn entry(seq: u64, op: SpaceOp) -> SpaceEntry {
    SpaceEntry {
        seq,
        prev: if seq == 1 { Hash::ZERO } else { hash(0x88) },
        author: author(),
        created_at_ms: MS,
        op,
        signature: signature(),
    }
}

fn create() -> SpaceEntry {
    entry(1, SpaceOp::Create {})
}

fn introduce(purpose: KeyPurpose) -> SpaceOp {
    SpaceOp::IntroduceKey {
        key_id: key_id(),
        purpose,
        commitment: commitment(),
    }
}

fn commitment() -> KeyCommitment {
    KeyCommitment::new([0x77; 32])
}

fn retire() -> SpaceOp {
    SpaceOp::RetireKey { key_id: key_id() }
}

fn unsigned_of(value: SpaceEntry) -> UnsignedSpaceEntry {
    UnsignedSpaceEntry {
        seq: value.seq,
        prev: value.prev,
        author: value.author,
        created_at_ms: value.created_at_ms,
        op: value.op,
    }
}

/// Space id and entry fields from the README "Space chain" section.
fn body(seq: u64, prev: u8, op: Vec<u8>) -> Vec<u8> {
    cat(vec![
        uuid_bytes(0x11),
        be64(seq),
        vec![prev; 32],
        author_bytes(),
        bei64(MS),
        op,
    ])
}

fn assert_signature_input(value: &SpaceEntry, body: Vec<u8>) {
    let expected = cat(vec![string("dbflux-sync/v1/space-sig"), body]);
    assert_eq!(
        hex_of(&value.signature_input(&space()).unwrap()),
        hex_of(&expected)
    );
}

#[test]
fn create_vector_and_hash_input() {
    let fields = body(1, 0, vec![1]);
    assert_signature_input(&create(), fields.clone());

    let expected = cat(vec![
        string("dbflux-sync/v1/space-hash"),
        fields,
        vec![0x66; 64],
    ]);
    assert_eq!(
        hex_of(&create().hash_input(&space()).unwrap()),
        hex_of(&expected)
    );
}

#[test]
fn introduce_key_vector_for_every_purpose() {
    for (purpose, byte) in [
        (KeyPurpose::Records, 1u8),
        (KeyPurpose::Audit, 2),
        (KeyPurpose::RecordIds, 3),
    ] {
        let op = cat(vec![vec![2], uuid_bytes(0x33), vec![byte], vec![0x77; 32]]);
        assert_signature_input(&entry(2, introduce(purpose)), body(2, 0x88, op));
    }
}

#[test]
fn retire_key_vector() {
    let op = cat(vec![vec![3], uuid_bytes(0x33)]);
    assert_signature_input(&entry(2, retire()), body(2, 0x88, op));
}

#[test]
fn every_field_changes_the_signature_input() {
    let base_entry = entry(2, introduce(KeyPurpose::Records));
    let base = base_entry.signature_input(&space()).unwrap();
    assert_ne!(
        base_entry
            .signature_input(&SpaceId::new(uuid(0x12)))
            .unwrap(),
        base
    );

    let with_author = |author| SpaceEntry {
        author,
        ..base_entry.clone()
    };
    let with_op = |op| SpaceEntry {
        op,
        ..base_entry.clone()
    };
    let variants = [
        SpaceEntry {
            seq: 3,
            ..base_entry.clone()
        },
        SpaceEntry {
            prev: hash(0x89),
            ..base_entry.clone()
        },
        SpaceEntry {
            created_at_ms: MS + 1,
            ..base_entry.clone()
        },
        with_author(Author {
            account_id: AccountId::new(uuid(0x1b)),
            ..author()
        }),
        with_author(Author {
            device_id: DeviceId::new(uuid(0x45)),
            ..author()
        }),
        with_author(Author {
            identity_seq: 6,
            ..author()
        }),
        with_author(Author {
            identity_head: hash(0x9a),
            ..author()
        }),
        with_op(SpaceOp::IntroduceKey {
            key_id: KeyId::new(uuid(0x34)),
            purpose: KeyPurpose::Records,
            commitment: commitment(),
        }),
        with_op(introduce(KeyPurpose::Audit)),
        with_op(SpaceOp::IntroduceKey {
            key_id: key_id(),
            purpose: KeyPurpose::Records,
            commitment: KeyCommitment::new([0x78; 32]),
        }),
        // Same key id as the base: only the operation tag tells them apart.
        with_op(retire()),
    ];

    for (index, variant) in variants.iter().enumerate() {
        assert_ne!(
            variant.signature_input(&space()).unwrap(),
            base,
            "variant {index}"
        );
    }

    let other_signature = SpaceEntry {
        signature: Signature::new([0x67; 64]),
        ..base_entry.clone()
    };
    assert_eq!(other_signature.signature_input(&space()).unwrap(), base);
}

#[test]
fn unsigned_form_agrees_with_the_signed_form() {
    let unsigned = unsigned_of(create());
    assert_eq!(unsigned.validate(), Ok(()));
    assert_eq!(
        unsigned.signature_input(&space()).unwrap(),
        create().signature_input(&space()).unwrap()
    );
    assert_eq!(unsigned.with_signature(signature()), create());
}

fn assert_invalid(value: SpaceEntry, error: Error) {
    assert_eq!(value.validate(), Err(error.clone()));
    assert_eq!(unsigned_of(value).validate(), Err(error));
}

#[test]
fn valid_entries_validate() {
    assert_eq!(create().validate(), Ok(()));
    assert_eq!(
        entry(2, introduce(KeyPurpose::RecordIds)).validate(),
        Ok(())
    );
    assert_eq!(entry(2, retire()).validate(), Ok(()));
}

#[test]
fn create_is_only_the_first_entry() {
    assert_invalid(
        entry(2, SpaceOp::Create {}),
        Error::SpaceCreateNotFirst { seq: 2 },
    );
    assert_invalid(
        entry(1, introduce(KeyPurpose::Records)),
        Error::FirstSpaceEntryNotCreate,
    );
    assert_invalid(entry(1, retire()), Error::FirstSpaceEntryNotCreate);
}

#[test]
fn seq_and_prev_are_validated() {
    assert_invalid(SpaceEntry { seq: 0, ..create() }, Error::SequenceZero);
    assert_invalid(
        entry(1 << 53, retire()),
        Error::IntegerOutOfRange {
            field: "seq",
            value: 1 << 53,
        },
    );
    assert_invalid(
        SpaceEntry {
            prev: hash(1),
            ..create()
        },
        Error::FirstPrevNotZero,
    );
    assert_invalid(
        SpaceEntry {
            prev: Hash::ZERO,
            ..entry(2, retire())
        },
        Error::PrevZeroAfterFirst,
    );
}

#[test]
fn timestamp_and_author_are_validated() {
    let limit: i64 = 1 << 53;
    for value in [limit - 1, -(limit - 1)] {
        let candidate = SpaceEntry {
            created_at_ms: value,
            ..create()
        };
        assert_eq!(candidate.validate(), Ok(()), "{value}");
    }
    for value in [limit, -limit] {
        assert_invalid(
            SpaceEntry {
                created_at_ms: value,
                ..create()
            },
            Error::TimestampOutOfRange {
                field: "created_at_ms",
                value,
            },
        );
    }

    assert_invalid(
        SpaceEntry {
            author: Author {
                identity_seq: 0,
                ..author()
            },
            ..create()
        },
        Error::IdentitySeqZero,
    );
}

const AUTHOR_JSON: &str = "{\"account_id\":\"1a1a1a1a-1a1a-1a1a-1a1a-1a1a1a1a1a1a\",\"device_id\":\"44444444-4444-4444-4444-444444444444\",\"identity_seq\":5,\"identity_head\":\"mZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZk=\"}";
const ZERO_JSON: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
const PREV_JSON: &str = "iIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIg=";
const SIGNATURE_JSON: &str =
    "ZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZg==";
const CREATE_OP_JSON: &str = "{\"type\":\"create\"}";
const INTRODUCE_OP_JSON: &str = "{\"type\":\"introduce_key\",\"key_id\":\"33333333-3333-3333-3333-333333333333\",\"purpose\":3,\"commitment\":\"d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3c=\"}";
const RETIRE_OP_JSON: &str =
    "{\"type\":\"retire_key\",\"key_id\":\"33333333-3333-3333-3333-333333333333\"}";

fn entry_json(seq: u64, prev: &str, op: &str) -> String {
    format!(
        "{{\"seq\":{seq},\"prev\":\"{prev}\",\"author\":{AUTHOR_JSON},\"created_at_ms\":1700000000000,\"op\":{op},\"signature\":\"{SIGNATURE_JSON}\"}}"
    )
}

#[test]
fn json_wire_shapes_are_pinned() {
    for (value, json) in [
        (create(), entry_json(1, ZERO_JSON, CREATE_OP_JSON)),
        (
            entry(2, introduce(KeyPurpose::RecordIds)),
            entry_json(2, PREV_JSON, INTRODUCE_OP_JSON),
        ),
        (entry(2, retire()), entry_json(2, PREV_JSON, RETIRE_OP_JSON)),
    ] {
        assert_eq!(wire(&value), json);
        assert_eq!(serde_json::from_str::<SpaceEntry>(&json).unwrap(), value);
    }
}

#[test]
fn json_is_strict() {
    let ok = entry_json(2, PREV_JSON, RETIRE_OP_JSON);
    let introduce_json = entry_json(2, PREV_JSON, INTRODUCE_OP_JSON);
    let without_commitment = introduce_json.replacen(
        ",\"commitment\":\"d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3c=\"",
        "",
        1,
    );
    assert_ne!(without_commitment, introduce_json);

    let rejected = [
        without_commitment,
        introduce_json.replacen("d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3c=", "d3d3", 1),
        ok.replacen('{', "{\"x\":1,", 1),
        ok.replacen("\"created_at_ms\":1700000000000,", "", 1),
        ok.replacen("retire_key", "destroy_everything", 1),
        ok.replacen("\"retire_key\"", "\"retire_key\",\"x\":1", 1),
        ok.replacen("\"type\":\"retire_key\",", "", 1),
        entry_json(1, ZERO_JSON, "{\"type\":\"create\",\"x\":1}"),
        entry_json(
            1,
            ZERO_JSON,
            "{\"type\":\"create\",\"key_id\":\"33333333-3333-3333-3333-333333333333\"}",
        ),
        entry_json(
            2,
            PREV_JSON,
            &INTRODUCE_OP_JSON.replacen("\"purpose\":3", "\"purpose\":4", 1),
        ),
    ];

    for json in rejected {
        assert_ne!(json, ok);
        assert!(serde_json::from_str::<SpaceEntry>(&json).is_err(), "{json}");
    }

    assert_eq!(KeyPurpose::try_from(0), Err(Error::UnknownKeyPurpose(0)));
    assert_eq!(KeyPurpose::try_from(4), Err(Error::UnknownKeyPurpose(4)));
}

#[test]
fn json_rejects_positional_arrays() {
    let value = create();
    let entry_array = positional(vec![
        value.seq.to_string(),
        wire(&value.prev),
        wire(&value.author),
        value.created_at_ms.to_string(),
        wire(&value.op),
        wire(&value.signature),
    ]);
    assert!(serde_json::from_str::<SpaceEntry>(&entry_array).is_err());

    let create_array = positional(vec![wire("create")]);
    assert!(serde_json::from_str::<SpaceOp>(&create_array).is_err());
    let retire_array = positional(vec![wire("retire_key"), wire(&key_id())]);
    assert!(serde_json::from_str::<SpaceOp>(&retire_array).is_err());
    let op_in_entry = entry_json(2, PREV_JSON, &retire_array);
    assert!(serde_json::from_str::<SpaceEntry>(&op_in_entry).is_err());
}

fn distinct(start: u8, len: u8) -> Vec<u8> {
    (start..start + len).collect()
}

#[test]
fn distinct_byte_introduce_key_signature_input_vector() {
    let id = |start| uuid::Uuid::from_slice(&distinct(start, 16)).unwrap();
    let value = SpaceEntry {
        seq: 0x0102,
        prev: Hash::try_from(distinct(0x20, 32).as_slice()).unwrap(),
        author: Author {
            account_id: AccountId::new(id(0x40)),
            device_id: DeviceId::new(id(0x50)),
            identity_seq: 0x0304,
            identity_head: Hash::try_from(distinct(0x60, 32).as_slice()).unwrap(),
        },
        created_at_ms: 1_700_000_000_123,
        op: SpaceOp::IntroduceKey {
            key_id: KeyId::new(id(0x80)),
            purpose: KeyPurpose::Audit,
            commitment: KeyCommitment::try_from(distinct(0xa0, 32).as_slice()).unwrap(),
        },
        signature: signature(),
    };
    assert_eq!(value.validate(), Ok(()));

    let expected = concat!(
        "0000001864",
        "62666c75782d73796e632f76312f73706163652d736967",
        "909192939495969798999a9b9c9d9e9f",
        "0000000000000102",
        "202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f",
        "404142434445464748494a4b4c4d4e4f",
        "505152535455565758595a5b5c5d5e5f",
        "0000000000000304",
        "606162636465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f",
        "0000018bcfe5687b",
        "02",
        "808182838485868788898a8b8c8d8e8f",
        "02",
        "a0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebf",
    );
    let actual = value.signature_input(&SpaceId::new(id(0x90))).unwrap();
    assert_eq!(hex_of(&actual), expected);

    // The same fields under the hash label, then the signature.
    let hashed = value.hash_input(&SpaceId::new(id(0x90))).unwrap();
    let fields = &expected[(4 + "dbflux-sync/v1/space-sig".len()) * 2..];
    let label = "000000196462666c75782d73796e632f76312f73706163652d68617368";
    assert_eq!(
        hex_of(&hashed),
        format!("{label}{fields}{}", "66".repeat(64))
    );
}
