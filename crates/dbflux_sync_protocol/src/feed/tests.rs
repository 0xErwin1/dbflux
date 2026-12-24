#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use super::{Commit, CommitPush, Head, RecordRef, UnsignedCommit};
use crate::{
    AccountId, Author, Ciphertext, DeviceId, Error, Hash, RecordEnvelope, RecordId, SpaceId, Suite,
    encoding::labels,
    limits::MAX_RECORDS_PER_COMMIT,
    test_support::{
        account, author, author_bytes, be32, be64, bei64, cat, device, hash, hex_of, key_id, nonce,
        positional, signature, space, string, uuid, uuid_bytes, wire,
    },
};

fn record_ref(record_id_byte: u8, version: u64) -> RecordRef {
    RecordRef {
        record_id: RecordId::new(uuid(record_id_byte)),
        version,
        envelope_hash: hash(0x77),
    }
}

fn commit() -> Commit {
    Commit {
        seq: 2,
        prev: hash(0x88),
        author: author(),
        space_seq: 4,
        space_head: hash(0xab),
        created_at_ms: -7,
        records: vec![record_ref(0x22, 3), record_ref(0x23, 1)],
        signature: signature(),
    }
}

fn first_commit() -> Commit {
    Commit {
        seq: 1,
        prev: Hash::ZERO,
        ..commit()
    }
}

fn unsigned_of(commit: Commit) -> UnsignedCommit {
    UnsignedCommit {
        seq: commit.seq,
        prev: commit.prev,
        author: commit.author,
        space_seq: commit.space_seq,
        space_head: commit.space_head,
        created_at_ms: commit.created_at_ms,
        records: commit.records,
    }
}

/// Fields of the fixture after the label, from the README "Record feed" table.
fn fields() -> Vec<u8> {
    cat(vec![
        uuid_bytes(0x11),
        be64(2),
        vec![0x88; 32],
        author_bytes(),
        be64(4),
        vec![0xab; 32],
        bei64(-7),
        be32(2),
        uuid_bytes(0x22),
        be64(3),
        vec![0x77; 32],
        uuid_bytes(0x23),
        be64(1),
        vec![0x77; 32],
    ])
}

#[test]
fn commit_signature_input_vector() {
    let expected = cat(vec![string("dbflux-sync/v1/commit-sig"), fields()]);
    assert_eq!(
        hex_of(&commit().signature_input(&space()).unwrap()),
        hex_of(&expected)
    );
}

#[test]
fn commit_hash_input_vector() {
    let expected = cat(vec![
        string("dbflux-sync/v1/commit-hash"),
        fields(),
        vec![0x66; 64],
    ]);
    assert_eq!(
        hex_of(&commit().hash_input(&space()).unwrap()),
        hex_of(&expected)
    );
}

#[test]
fn commit_labels_differ_from_record_labels() {
    let signature_input = commit().signature_input(&space()).unwrap();
    let hash_input = commit().hash_input(&space()).unwrap();
    assert!(signature_input.starts_with(&string(labels::COMMIT_SIG)));
    assert!(hash_input.starts_with(&string(labels::COMMIT_HASH)));
    assert_ne!(signature_input[..29], hash_input[..29]);
}

#[test]
fn unsigned_form_agrees_with_the_signed_form() {
    let unsigned = unsigned_of(commit());
    assert_eq!(
        unsigned.signature_input(&space()).unwrap(),
        commit().signature_input(&space()).unwrap()
    );
    assert_eq!(unsigned.with_signature(signature()), commit());
}

#[test]
fn changing_any_field_changes_the_signature_input() {
    let base = commit().signature_input(&space()).unwrap();
    let mut variants = Vec::new();

    let mut other_seq = commit();
    other_seq.seq = 3;
    variants.push(other_seq);
    let mut other_prev = commit();
    other_prev.prev = hash(0x89);
    variants.push(other_prev);
    let mut other_account = commit();
    other_account.author.account_id = AccountId::new(uuid(0x1b));
    variants.push(other_account);
    let mut other_device = commit();
    other_device.author.device_id = DeviceId::new(uuid(0x45));
    variants.push(other_device);
    let mut other_identity_seq = commit();
    other_identity_seq.author.identity_seq = 6;
    variants.push(other_identity_seq);
    let mut other_identity_head = commit();
    other_identity_head.author.identity_head = hash(0x9a);
    variants.push(other_identity_head);
    let mut other_space_seq = commit();
    other_space_seq.space_seq = 5;
    variants.push(other_space_seq);
    let mut other_space_head = commit();
    other_space_head.space_head = hash(0xac);
    variants.push(other_space_head);
    let mut other_record_id = commit();
    other_record_id.records[0].record_id = RecordId::new(uuid(0x24));
    variants.push(other_record_id);
    let mut other_time = commit();
    other_time.created_at_ms = 0;
    variants.push(other_time);
    let mut other_version = commit();
    other_version.records[0].version = 4;
    variants.push(other_version);
    let mut other_envelope_hash = commit();
    other_envelope_hash.records[1].envelope_hash = hash(0x78);
    variants.push(other_envelope_hash);
    let mut reordered_records = commit();
    reordered_records.records.reverse();
    variants.push(reordered_records);

    assert_ne!(
        commit().signature_input(&SpaceId::new(uuid(0x12))).unwrap(),
        base
    );

    for (index, variant) in variants.iter().enumerate() {
        assert_ne!(
            variant.signature_input(&space()).unwrap(),
            base,
            "variant {index}"
        );
    }
}

#[test]
fn valid_commits_validate() {
    assert_eq!(commit().validate(), Ok(()));
    assert_eq!(first_commit().validate(), Ok(()));
    assert_eq!(unsigned_of(commit()).validate(), Ok(()));
}

#[test]
fn seq_zero_is_rejected() {
    let zero_seq = Commit { seq: 0, ..commit() };
    assert_eq!(zero_seq.validate(), Err(Error::SequenceZero));
}

#[test]
fn prev_must_be_zero_exactly_when_seq_is_one() {
    let nonzero_prev = Commit {
        seq: 1,
        prev: hash(1),
        ..commit()
    };
    assert_eq!(nonzero_prev.validate(), Err(Error::FirstPrevNotZero));

    let zero_prev_after_first = Commit {
        seq: 2,
        prev: Hash::ZERO,
        ..commit()
    };
    assert_eq!(
        zero_prev_after_first.validate(),
        Err(Error::PrevZeroAfterFirst)
    );
}

#[test]
fn an_empty_commit_is_rejected() {
    let empty_commit = Commit {
        records: Vec::new(),
        ..commit()
    };
    assert_eq!(empty_commit.validate(), Err(Error::EmptyCommit));
}

#[test]
fn more_than_256_records_are_rejected_and_256_are_accepted() {
    let many = |count: usize| -> Vec<RecordRef> {
        (0..count)
            .map(|index| RecordRef {
                record_id: RecordId::new(uuid::Uuid::from_u128(index as u128 + 1)),
                version: 1,
                envelope_hash: hash(1),
            })
            .collect()
    };

    let at_limit = Commit {
        records: many(MAX_RECORDS_PER_COMMIT),
        ..commit()
    };
    assert_eq!(at_limit.validate(), Ok(()));

    let over_limit = Commit {
        records: many(MAX_RECORDS_PER_COMMIT + 1),
        ..commit()
    };
    assert_eq!(
        over_limit.validate(),
        Err(Error::TooManyRecords {
            count: 257,
            limit: MAX_RECORDS_PER_COMMIT
        })
    );
}

#[test]
fn a_duplicate_record_id_is_rejected() {
    let duplicate = Commit {
        records: vec![record_ref(0x22, 1), record_ref(0x22, 2)],
        ..commit()
    };
    assert_eq!(
        duplicate.validate(),
        Err(Error::DuplicateRecordRef {
            record_id: uuid(0x22)
        })
    );
}

#[test]
fn space_seq_is_at_least_one_and_below_2_pow_53() {
    let with = |space_seq| Commit {
        space_seq,
        ..commit()
    };
    for space_seq in [1, (1 << 53) - 1] {
        assert_eq!(with(space_seq).validate(), Ok(()), "{space_seq}");
    }

    for (space_seq, error) in [
        (0, Error::SpaceSeqZero { field: "space_seq" }),
        (
            1 << 53,
            Error::IntegerOutOfRange {
                field: "space_seq",
                value: 1 << 53,
            },
        ),
    ] {
        assert_eq!(with(space_seq).validate(), Err(error.clone()));
        assert_eq!(unsigned_of(with(space_seq)).validate(), Err(error));
    }
}

#[test]
fn a_record_version_of_zero_is_rejected() {
    let zero_version = Commit {
        records: vec![record_ref(0x22, 0)],
        ..commit()
    };
    assert_eq!(zero_version.validate(), Err(Error::VersionZero));
}

#[test]
fn integers_at_or_above_2_pow_53_are_rejected() {
    let out_of_range_seq = Commit {
        seq: 1 << 53,
        ..commit()
    };
    assert_eq!(
        out_of_range_seq.validate(),
        Err(Error::IntegerOutOfRange {
            field: "seq",
            value: 1 << 53
        })
    );

    let out_of_range_identity_seq = Commit {
        author: Author {
            identity_seq: 1 << 53,
            ..author()
        },
        ..commit()
    };
    assert_eq!(
        out_of_range_identity_seq.validate(),
        Err(Error::IntegerOutOfRange {
            field: "identity_seq",
            value: 1 << 53
        })
    );

    let out_of_range_version = Commit {
        records: vec![record_ref(0x22, 1 << 53)],
        ..commit()
    };
    assert_eq!(
        out_of_range_version.validate(),
        Err(Error::IntegerOutOfRange {
            field: "version",
            value: 1 << 53
        })
    );
}

const RECORD_REF_JSON: &str = "{\"record_id\":\"22222222-2222-2222-2222-222222222222\",\"version\":3,\"envelope_hash\":\"d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3c=\"}";

#[test]
fn record_ref_json_wire_shape_is_pinned() {
    let value = record_ref(0x22, 3);
    assert_eq!(serde_json::to_string(&value).unwrap(), RECORD_REF_JSON);
    assert_eq!(
        serde_json::from_str::<RecordRef>(RECORD_REF_JSON).unwrap(),
        value
    );
}

const COMMIT_JSON: &str = "{\"seq\":1,\"prev\":\"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\",\"author\":{\"account_id\":\"1a1a1a1a-1a1a-1a1a-1a1a-1a1a1a1a1a1a\",\"device_id\":\"44444444-4444-4444-4444-444444444444\",\"identity_seq\":5,\"identity_head\":\"mZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZk=\"},\"space_seq\":4,\"space_head\":\"q6urq6urq6urq6urq6urq6urq6urq6urq6urq6urq6s=\",\"created_at_ms\":-7,\"records\":[{\"record_id\":\"22222222-2222-2222-2222-222222222222\",\"version\":3,\"envelope_hash\":\"d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3c=\"}],\"signature\":\"ZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZg==\"}";

fn pinned_commit() -> Commit {
    Commit {
        records: vec![record_ref(0x22, 3)],
        ..first_commit()
    }
}

#[test]
fn commit_json_wire_shape_is_pinned() {
    assert_eq!(
        serde_json::to_string(&pinned_commit()).unwrap(),
        COMMIT_JSON
    );
    assert_eq!(
        serde_json::from_str::<Commit>(COMMIT_JSON).unwrap(),
        pinned_commit()
    );
}

#[test]
fn commit_json_rejects_unknown_fields_and_bad_values() {
    let extra = COMMIT_JSON.replacen('{', "{\"extra\":1,", 1);
    assert!(serde_json::from_str::<Commit>(&extra).is_err());

    let short_prev =
        COMMIT_JSON.replacen("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "AAAA", 1);
    assert!(serde_json::from_str::<Commit>(&short_prev).is_err());

    let negative_seq = COMMIT_JSON.replacen("\"seq\":1", "\"seq\":-1", 1);
    assert!(serde_json::from_str::<Commit>(&negative_seq).is_err());

    let nested_extra = COMMIT_JSON.replacen("\"version\":3", "\"version\":3,\"x\":0", 1);
    assert!(serde_json::from_str::<Commit>(&nested_extra).is_err());
}

#[test]
fn head_json_wire_shape_is_pinned() {
    let head = Head {
        seq: 9,
        hash: hash(0x77),
    };
    let json = "{\"seq\":9,\"hash\":\"d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3c=\"}";
    assert_eq!(serde_json::to_string(&head).unwrap(), json);
    assert_eq!(serde_json::from_str::<Head>(json).unwrap(), head);
    assert!(serde_json::from_str::<Head>(&json.replacen('{', "{\"x\":1,", 1)).is_err());
}

#[test]
fn feed_messages_reject_positional_json_arrays() {
    let value = record_ref(0x22, 3);
    let record_ref_array = positional(vec![
        wire(&value.record_id),
        value.version.to_string(),
        wire(&value.envelope_hash),
    ]);
    assert!(serde_json::from_str::<RecordRef>(&record_ref_array).is_err());

    let nested_record_ref = COMMIT_JSON.replacen(RECORD_REF_JSON, &record_ref_array, 1);
    assert_ne!(nested_record_ref, COMMIT_JSON);
    assert!(serde_json::from_str::<Commit>(&nested_record_ref).is_err());

    let commit = pinned_commit();
    let commit_array = positional(vec![
        commit.seq.to_string(),
        wire(&commit.prev),
        wire(&commit.author),
        commit.space_seq.to_string(),
        wire(&commit.space_head),
        commit.created_at_ms.to_string(),
        positional(vec![record_ref_array]),
        wire(&commit.signature),
    ]);
    assert!(serde_json::from_str::<Commit>(&commit_array).is_err());

    let head = Head {
        seq: 9,
        hash: hash(0xd3),
    };
    let head_array = positional(vec![head.seq.to_string(), wire(&head.hash)]);
    assert!(serde_json::from_str::<Head>(&head_array).is_err());

    let value = push();
    let push_array = positional(vec![wire(&value.commit), wire(&value.records)]);
    assert!(serde_json::from_str::<CommitPush>(&push_array).is_err());
}

fn envelope_for(record_ref: &RecordRef) -> RecordEnvelope {
    RecordEnvelope {
        suite: Suite::V1,
        record_id: record_ref.record_id,
        version: record_ref.version,
        key_id: key_id(),
        deleted: false,
        account_id: account(),
        device_id: device(),
        nonce: nonce(),
        ciphertext: Ciphertext::new(vec![0xaa; 272]),
        signature: signature(),
    }
}

fn push() -> CommitPush {
    let commit = commit();
    let records = commit.records.iter().map(envelope_for).collect();
    CommitPush { commit, records }
}

#[test]
fn a_matching_push_validates_in_any_order() {
    assert_eq!(push().validate(), Ok(()));

    let mut reversed = push();
    reversed.records.reverse();
    assert_eq!(reversed.validate(), Ok(()));
}

#[test]
fn a_push_with_a_missing_or_extra_envelope_is_rejected() {
    let mut missing = push();
    missing.records.pop();
    assert_eq!(
        missing.validate(),
        Err(Error::PushRecordCountMismatch {
            envelopes: 1,
            refs: 2
        })
    );

    let mut extra = push();
    extra.records.push(envelope_for(&record_ref(0x30, 1)));
    assert_eq!(
        extra.validate(),
        Err(Error::PushRecordCountMismatch {
            envelopes: 3,
            refs: 2
        })
    );
}

#[test]
fn a_push_with_an_envelope_for_another_record_is_rejected() {
    let mut other = push();
    other.records[1] = envelope_for(&record_ref(0x99, 1));
    assert_eq!(
        other.validate(),
        Err(Error::PushMissingEnvelope {
            record_id: uuid(0x23)
        })
    );
}

#[test]
fn a_push_with_a_different_version_is_rejected() {
    let mut wrong = push();
    wrong.records[0].version = 4;
    assert_eq!(
        wrong.validate(),
        Err(Error::PushVersionMismatch {
            record_id: uuid(0x22),
            envelope: 4,
            reference: 3,
        })
    );
}

#[test]
fn a_push_with_an_envelope_from_another_account_is_rejected() {
    let mut other = push();
    other.records[1].account_id = AccountId::new(uuid(0x1b));
    assert_eq!(
        other.validate(),
        Err(Error::PushAccountMismatch {
            record_id: uuid(0x23),
            envelope: uuid(0x1b),
            commit: uuid(0x1a),
        })
    );
}

#[test]
fn a_push_with_an_envelope_from_another_device_is_rejected() {
    let mut other = push();
    other.records[1].device_id = DeviceId::new(uuid(0x45));
    assert_eq!(
        other.validate(),
        Err(Error::PushDeviceMismatch {
            record_id: uuid(0x23),
            envelope: uuid(0x45),
            commit: uuid(0x44),
        })
    );
}

#[test]
fn an_empty_feed_head_is_seq_zero_with_the_zero_hash() {
    let empty = Head {
        seq: 0,
        hash: Hash::ZERO,
    };
    assert_eq!(empty.validate(), Ok(()));

    let with_hash = Head {
        seq: 0,
        hash: hash(1),
    };
    assert_eq!(with_hash.validate(), Err(Error::EmptyFeedHeadHashNotZero));
}

#[test]
fn head_seq_at_or_above_2_pow_53_is_rejected() {
    let head = |seq| Head { seq, hash: hash(1) };
    assert_eq!(head((1 << 53) - 1).validate(), Ok(()));
    assert_eq!(
        head(1 << 53).validate(),
        Err(Error::IntegerOutOfRange {
            field: "seq",
            value: 1 << 53
        })
    );
}

#[test]
fn a_push_validates_its_commit_and_envelopes_first() {
    let mut bad_commit = push();
    bad_commit.commit.seq = 0;
    assert_eq!(bad_commit.validate(), Err(Error::SequenceZero));

    let mut bad_envelope = push();
    bad_envelope.records[0].ciphertext =
        Ciphertext::new(vec![0; crate::limits::MAX_CIPHERTEXT_BYTES + 1]);
    assert!(matches!(
        bad_envelope.validate(),
        Err(Error::CiphertextTooLarge { .. })
    ));
}

#[test]
fn a_push_checks_the_record_count_before_it_validates_envelopes() {
    let mut wrong = push();
    wrong.records.pop();
    wrong.records[0].ciphertext = Ciphertext::new(vec![0; crate::limits::MAX_CIPHERTEXT_BYTES + 1]);
    assert_eq!(
        wrong.validate(),
        Err(Error::PushRecordCountMismatch {
            envelopes: 1,
            refs: 2
        })
    );
}

#[test]
fn push_json_round_trips_and_nests_the_commit_and_records() {
    let value = push();
    let json = serde_json::to_string(&value).unwrap();
    assert!(json.starts_with("{\"commit\":{\"seq\":2,"));
    assert!(json.contains(",\"records\":[{\"suite\":1,"));
    assert_eq!(serde_json::from_str::<CommitPush>(&json).unwrap(), value);
    assert!(serde_json::from_str::<CommitPush>(&json.replacen('{', "{\"x\":1,", 1)).is_err());
}

#[test]
fn created_at_ms_must_be_strictly_between_minus_and_plus_2_pow_53() {
    let limit: i64 = 1 << 53;
    for value in [limit - 1, -(limit - 1), 0] {
        let candidate = Commit {
            created_at_ms: value,
            ..commit()
        };
        assert_eq!(candidate.validate(), Ok(()), "{value}");
    }
    for value in [limit, -limit, i64::MAX, i64::MIN] {
        let candidate = Commit {
            created_at_ms: value,
            ..commit()
        };
        assert_eq!(
            candidate.validate(),
            Err(Error::TimestampOutOfRange {
                field: "created_at_ms",
                value
            }),
            "{value}"
        );
        assert_eq!(
            unsigned_of(candidate).validate(),
            Err(Error::TimestampOutOfRange {
                field: "created_at_ms",
                value
            }),
            "unsigned {value}"
        );
    }
}

#[test]
fn author_and_space_pointer_are_required_wire_fields() {
    for (field, member) in [
        (
            "identity_head",
            ",\"identity_head\":\"mZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZk=\"",
        ),
        ("space_seq", "\"space_seq\":4,"),
        (
            "space_head",
            "\"space_head\":\"q6urq6urq6urq6urq6urq6urq6urq6urq6urq6urq6s=\",",
        ),
    ] {
        let missing = COMMIT_JSON.replacen(member, "", 1);
        let error = serde_json::from_str::<Commit>(&missing)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(&format!("missing field `{field}`")),
            "{error}"
        );
    }
}

fn commit_with(field: &str, value: &str) -> String {
    let (name, original) = match field {
        "seq" => ("\"seq\":", "1"),
        _ => ("\"created_at_ms\":", "-7"),
    };
    COMMIT_JSON.replacen(&format!("{name}{original}"), &format!("{name}{value}"), 1)
}

#[test]
fn integers_must_be_plain_json_numbers() {
    assert_eq!(
        serde_json::from_str::<Commit>(&commit_with("seq", "1"))
            .unwrap()
            .seq,
        1
    );

    for value in ["1.0", "1e0", "1E0", "\"1\"", "-0", "-0.0", "true", "null"] {
        assert!(
            serde_json::from_str::<Commit>(&commit_with("seq", value)).is_err(),
            "seq {value}"
        );
    }
    for value in ["-7.0", "-7e0", "\"-7\"", "-0", "0.0", "null"] {
        assert!(
            serde_json::from_str::<Commit>(&commit_with("created_at_ms", value)).is_err(),
            "created_at_ms {value}"
        );
    }
}

#[test]
fn a_duplicate_key_is_rejected() {
    let duplicate = COMMIT_JSON.replacen("{\"seq\":1,", "{\"seq\":1,\"seq\":1,", 1);
    let error = serde_json::from_str::<Commit>(&duplicate)
        .unwrap_err()
        .to_string();
    assert!(error.contains("duplicate field `seq`"), "{error}");
}

#[test]
fn identity_seq_must_be_at_least_one() {
    let with = |identity_seq| Commit {
        author: Author {
            identity_seq,
            ..author()
        },
        ..commit()
    };
    for identity_seq in [1, 2] {
        assert_eq!(with(identity_seq).validate(), Ok(()), "{identity_seq}");
    }
    assert_eq!(with(0).validate(), Err(Error::IdentitySeqZero));
    assert_eq!(unsigned_of(with(0)).validate(), Err(Error::IdentitySeqZero));
}

fn distinct(start: u8, len: u8) -> Vec<u8> {
    (start..start + len).collect()
}

#[test]
fn distinct_byte_commit_signature_input_vector() {
    let id = |start| uuid::Uuid::from_slice(&distinct(start, 16)).unwrap();
    let value = Commit {
        seq: 0x000F_EDCB_A987_6543,
        prev: Hash::try_from(
            distinct(0xe0, 31)
                .into_iter()
                .chain([0xff])
                .collect::<Vec<u8>>()
                .as_slice(),
        )
        .unwrap(),
        author: Author {
            account_id: AccountId::new(id(0x60)),
            device_id: DeviceId::new(id(0x40)),
            identity_seq: 0x0001_0000_0002_0003,
            identity_head: Hash::try_from(
                (0..32u32)
                    .map(|index| ((1 + 3 * index) % 256) as u8)
                    .collect::<Vec<u8>>()
                    .as_slice(),
            )
            .unwrap(),
        },
        space_seq: 0x0002_0000_0004_0006,
        space_head: Hash::try_from(distinct(0x70, 32).as_slice()).unwrap(),
        created_at_ms: -((1 << 53) - 1),
        records: vec![RecordRef {
            record_id: RecordId::new(id(0xb0)),
            version: 0x1_0000_0005,
            envelope_hash: Hash::try_from(
                hex::decode("051c334a61788fa6bdd4eb021930475e758ca3bad1e8ff162d445b7289a0b7ce")
                    .unwrap()
                    .as_slice(),
            )
            .unwrap(),
        }],
        signature: signature(),
    };
    assert_eq!(value.validate(), Ok(()));

    let expected = concat!(
        "000000196462666c75782d73796e632f76312f636f6d6d69742d736967",
        "909192939495969798999a9b9c9d9e9f",
        "000fedcba9876543",
        "e0e1e2e3e4e5e6e7e8e9eaebecedeeeff0f1f2f3f4f5f6f7f8f9fafbfcfdfeff",
        "606162636465666768696a6b6c6d6e6f",
        "404142434445464748494a4b4c4d4e4f",
        "0001000000020003",
        "0104070a0d101316191c1f2225282b2e3134373a3d404346494c4f5255585b5e",
        "0002000000040006",
        "707172737475767778797a7b7c7d7e7f808182838485868788898a8b8c8d8e8f",
        "ffe0000000000001",
        "00000001",
        "b0b1b2b3b4b5b6b7b8b9babbbcbdbebf",
        "0000000100000005",
        "051c334a61788fa6bdd4eb021930475e758ca3bad1e8ff162d445b7289a0b7ce",
    );
    let actual = value.signature_input(&SpaceId::new(id(0x90))).unwrap();
    assert_eq!(hex_of(&actual), expected);
}
