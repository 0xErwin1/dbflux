#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use super::{
    DeviceEntry, DeviceRole, IdentityEntry, IdentityOp, Signer, SpaceCutoff,
    UnacceptedIdentityEntry, UnacceptedOp, UnsignedIdentityEntry,
};
use crate::{
    AccountId, DeviceId, Error, Hash, PublicKey, Signature, SpaceId,
    test_support::{
        account, be32, be64, bei64, cat, device, hash, hex_of, positional, public_key, signature,
        string, uuid, uuid_bytes, wire,
    },
};

const MS: i64 = 1_700_000_000_000;

fn device_entry() -> DeviceEntry {
    DeviceEntry {
        device_id: device(),
        sign_public: public_key(0x99),
        kem_public: public_key(0xbb),
        role: DeviceRole::Full,
    }
}

fn device_entry_bytes(device_byte: u8) -> Vec<u8> {
    cat(vec![
        uuid_bytes(device_byte),
        vec![0x99; 32],
        vec![0xbb; 32],
        vec![1],
    ])
}

fn signer_device() -> Signer {
    Signer::Device {
        device_id: device(),
    }
}

fn entry(seq: u64, signer: Signer, op: IdentityOp) -> IdentityEntry {
    IdentityEntry {
        seq,
        prev: if seq == 1 { Hash::ZERO } else { hash(0x88) },
        signer,
        created_at_ms: MS,
        op,
        signature: signature(),
    }
}

fn acceptance() -> Signature {
    Signature::new([0x77; 64])
}

fn genesis_op() -> IdentityOp {
    IdentityOp::Genesis {
        first_device: device_entry(),
        recovery_sign_public: public_key(0xcc),
        recovery_kem_public: public_key(0xce),
        recovery_acceptance: acceptance(),
    }
}

fn genesis() -> IdentityEntry {
    entry(1, signer_device(), genesis_op())
}

fn cutoff(space_byte: u8, last_space_seq: u64, last_feed_seq: u64) -> SpaceCutoff {
    SpaceCutoff {
        space_id: SpaceId::new(uuid(space_byte)),
        last_space_seq,
        last_space_head: hash(0x71),
        last_feed_seq,
        last_feed_head: if last_feed_seq == 0 {
            Hash::ZERO
        } else {
            hash(0x72)
        },
    }
}

fn revoke_op(device_byte: u8, wipe: bool, cutoffs: Vec<SpaceCutoff>) -> IdentityOp {
    IdentityOp::RevokeDevice {
        device_id: DeviceId::new(uuid(device_byte)),
        wipe,
        cutoffs,
    }
}

fn authorization() -> Signature {
    Signature::new([0x55; 64])
}

fn set_recovery_op() -> IdentityOp {
    IdentityOp::SetRecovery {
        recovery_sign_public: public_key(0xcc),
        recovery_kem_public: public_key(0xce),
        recovery_authorization: authorization(),
        recovery_acceptance: acceptance(),
    }
}

fn prefix_for(seq: u64, prev: u8, signer: Vec<u8>) -> Vec<u8> {
    cat(vec![
        uuid_bytes(0x1a),
        be64(seq),
        vec![prev; 32],
        signer,
        bei64(MS),
    ])
}

fn signer_device_bytes() -> Vec<u8> {
    cat(vec![vec![1], uuid_bytes(0x44)])
}

fn sig_input(body: Vec<u8>) -> Vec<u8> {
    cat(vec![string("dbflux-sync/v1/identity-sig"), body])
}

#[test]
fn genesis_vector() {
    let body = cat(vec![
        prefix_for(1, 0, signer_device_bytes()),
        vec![1],
        device_entry_bytes(0x44),
        vec![0xcc; 32],
        vec![0xce; 32],
        vec![0x77; 64],
    ]);
    let actual = genesis().signature_input(&account()).unwrap();
    assert_eq!(hex_of(&actual), hex_of(&sig_input(body.clone())));

    let hash_expected = cat(vec![
        string("dbflux-sync/v1/identity-hash"),
        body,
        vec![0x66; 64],
    ]);
    assert_eq!(
        hex_of(&genesis().hash_input(&account()).unwrap()),
        hex_of(&hash_expected)
    );
}

#[test]
fn add_device_vector() {
    let other = DeviceEntry {
        device_id: DeviceId::new(uuid(0x45)),
        ..device_entry()
    };
    let e = entry(2, signer_device(), IdentityOp::AddDevice { device: other });
    let body = cat(vec![
        prefix_for(2, 0x88, signer_device_bytes()),
        vec![2],
        device_entry_bytes(0x45),
    ]);
    assert_eq!(
        hex_of(&e.signature_input(&account()).unwrap()),
        hex_of(&sig_input(body))
    );
}

#[test]
fn revoke_device_vectors_with_and_without_wipe_and_cutoffs() {
    let one = cat(vec![
        uuid_bytes(0x61),
        be64(3),
        vec![0x71; 32],
        be64(7),
        vec![0x72; 32],
    ]);
    let two = cat(vec![
        one.clone(),
        uuid_bytes(0x62),
        be64(4),
        vec![0x71; 32],
        be64(0),
        vec![0; 32],
    ]);
    let cases = [
        (vec![], cat(vec![be32(0)])),
        (vec![cutoff(0x61, 3, 7)], cat(vec![be32(1), one])),
        (
            vec![cutoff(0x61, 3, 7), cutoff(0x62, 4, 0)],
            cat(vec![be32(2), two]),
        ),
    ];

    for (cutoffs, cutoff_bytes) in cases {
        for (wipe, wipe_byte) in [(false, 0u8), (true, 1)] {
            let value = entry(2, Signer::Recovery, revoke_op(0x55, wipe, cutoffs.clone()));
            let body = cat(vec![
                prefix_for(2, 0x88, vec![2]),
                vec![3],
                uuid_bytes(0x55),
                vec![wipe_byte],
                cutoff_bytes.clone(),
            ]);
            assert_eq!(
                hex_of(&value.signature_input(&account()).unwrap()),
                hex_of(&sig_input(body))
            );
        }
    }
}

#[test]
fn set_recovery_vector() {
    let e = entry(3, signer_device(), set_recovery_op());
    let body = cat(vec![
        prefix_for(3, 0x88, signer_device_bytes()),
        vec![4],
        vec![0xcc; 32],
        vec![0xce; 32],
        vec![0x55; 64],
        vec![0x77; 64],
    ]);
    assert_eq!(
        hex_of(&e.signature_input(&account()).unwrap()),
        hex_of(&sig_input(body))
    );
}

#[test]
fn signature_and_hash_inputs_have_distinct_labels() {
    let sig = genesis().signature_input(&account()).unwrap();
    let hash_input = genesis().hash_input(&account()).unwrap();
    assert!(sig.starts_with(&string("dbflux-sync/v1/identity-sig")));
    assert!(hash_input.starts_with(&string("dbflux-sync/v1/identity-hash")));
    assert_ne!(sig[..4 + 27], hash_input[..4 + 27]);
}

#[test]
fn changing_any_field_changes_the_signature_input() {
    let base = genesis().signature_input(&account()).unwrap();
    let mut variants = Vec::new();

    variants.push(IdentityEntry {
        created_at_ms: MS + 1,
        ..genesis()
    });
    variants.push(IdentityEntry {
        signer: Signer::Recovery,
        ..genesis()
    });
    variants.push(IdentityEntry {
        prev: hash(1),
        ..genesis()
    });
    variants.push(IdentityEntry {
        seq: 2,
        ..genesis()
    });
    variants.push(entry(
        1,
        signer_device(),
        IdentityOp::Genesis {
            first_device: DeviceEntry {
                kem_public: public_key(0xbc),
                ..device_entry()
            },
            recovery_sign_public: public_key(0xcc),
            recovery_kem_public: public_key(0xce),
            recovery_acceptance: acceptance(),
        },
    ));
    variants.push(entry(
        1,
        signer_device(),
        IdentityOp::Genesis {
            first_device: device_entry(),
            recovery_sign_public: public_key(0xcd),
            recovery_kem_public: public_key(0xce),
            recovery_acceptance: acceptance(),
        },
    ));
    variants.push(entry(
        1,
        signer_device(),
        IdentityOp::Genesis {
            first_device: device_entry(),
            recovery_sign_public: public_key(0xcc),
            recovery_kem_public: public_key(0xcf),
            recovery_acceptance: acceptance(),
        },
    ));

    for (index, variant) in variants.iter().enumerate() {
        assert_ne!(
            variant.signature_input(&account()).unwrap(),
            base,
            "variant {index}"
        );
    }
}

#[test]
fn unsigned_form_agrees_with_the_signed_form() {
    let signed = genesis();
    let unsigned = UnsignedIdentityEntry {
        seq: signed.seq,
        prev: signed.prev,
        signer: signed.signer.clone(),
        created_at_ms: signed.created_at_ms,
        op: signed.op.clone(),
    };
    assert_eq!(unsigned.validate(), Ok(()));
    assert_eq!(
        unsigned.signature_input(&account()).unwrap(),
        signed.signature_input(&account()).unwrap()
    );
    assert_eq!(unsigned.with_signature(signature()), signed);
}

#[test]
fn valid_entries_validate() {
    assert_eq!(genesis().validate(), Ok(()));
    let all = [
        IdentityOp::AddDevice {
            device: device_entry(),
        },
        revoke_op(0x44, true, vec![cutoff(0x61, 1, 0)]),
        set_recovery_op(),
    ];
    for op in all {
        assert_eq!(entry(2, signer_device(), op).validate(), Ok(()));
    }
}

#[test]
fn seq_zero_is_rejected() {
    let e = IdentityEntry {
        seq: 0,
        ..genesis()
    };
    assert_eq!(e.validate(), Err(Error::SequenceZero));
}

#[test]
fn prev_must_be_zero_exactly_when_seq_is_one() {
    let e = IdentityEntry {
        prev: hash(1),
        ..genesis()
    };
    assert_eq!(e.validate(), Err(Error::FirstPrevNotZero));

    let e = IdentityEntry {
        prev: Hash::ZERO,
        ..entry(2, signer_device(), set_recovery_op())
    };
    assert_eq!(e.validate(), Err(Error::PrevZeroAfterFirst));
}

#[test]
fn genesis_after_seq_one_is_rejected() {
    let e = entry(2, signer_device(), genesis_op());
    assert_eq!(e.validate(), Err(Error::GenesisNotFirst { seq: 2 }));
}

#[test]
fn the_first_entry_must_be_genesis() {
    let e = entry(
        1,
        signer_device(),
        IdentityOp::AddDevice {
            device: device_entry(),
        },
    );
    assert_eq!(e.validate(), Err(Error::FirstEntryNotGenesis));
}

#[test]
fn genesis_must_be_signed_by_the_device_it_introduces() {
    let other = Signer::Device {
        device_id: DeviceId::new(uuid(0x45)),
    };
    assert_eq!(
        entry(1, other, genesis_op()).validate(),
        Err(Error::GenesisSignerMismatch)
    );
    assert_eq!(
        entry(1, Signer::Recovery, genesis_op()).validate(),
        Err(Error::GenesisSignerMismatch)
    );
}

#[test]
fn recovery_may_sign_add_and_revoke_only() {
    let allowed = [
        IdentityOp::AddDevice {
            device: device_entry(),
        },
        revoke_op(0x44, true, vec![cutoff(0x61, 1, 0)]),
    ];
    for op in allowed {
        assert_eq!(entry(2, Signer::Recovery, op).validate(), Ok(()));
    }

    assert_eq!(
        entry(2, Signer::Recovery, set_recovery_op()).validate(),
        Err(Error::RecoverySignerNotAllowed { op: "set_recovery" })
    );
}

#[test]
fn sequence_numbers_at_or_above_2_pow_53_are_rejected() {
    let e = entry(1 << 53, signer_device(), set_recovery_op());
    assert_eq!(
        e.validate(),
        Err(Error::IntegerOutOfRange {
            field: "seq",
            value: 1 << 53
        })
    );
}

const DEVICE_JSON: &str = "{\"device_id\":\"44444444-4444-4444-4444-444444444444\",\"sign_public\":\"mZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZk=\",\"kem_public\":\"u7u7u7u7u7u7u7u7u7u7u7u7u7u7u7u7u7u7u7u7u7s=\",\"role\":1}";
const SIGNATURE_JSON: &str =
    "ZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZg==";

fn entry_json(seq: u64, prev: &str, signer: &str, op: &str) -> String {
    format!(
        "{{\"seq\":{seq},\"prev\":\"{prev}\",\"signer\":{signer},\"created_at_ms\":1700000000000,\"op\":{op},\"signature\":\"{SIGNATURE_JSON}\"}}"
    )
}

const ZERO_JSON: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
const PREV_JSON: &str = "iIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIg=";
const SIGNER_DEVICE_JSON: &str =
    "{\"type\":\"device\",\"device_id\":\"44444444-4444-4444-4444-444444444444\"}";
const SIGNER_RECOVERY_JSON: &str = "{\"type\":\"recovery\"}";

fn assert_pinned(value: &IdentityEntry, json: &str) {
    assert_eq!(serde_json::to_string(value).unwrap(), json);
    assert_eq!(&serde_json::from_str::<IdentityEntry>(json).unwrap(), value);
}

#[test]
fn genesis_json_wire_shape_is_pinned() {
    let op = format!(
        "{{\"type\":\"genesis\",\"first_device\":{DEVICE_JSON},\"recovery_sign_public\":\"zMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMw=\",\"recovery_kem_public\":\"zs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs4=\",\"recovery_acceptance\":\"{}\"}}",
        acceptance_json()
    );
    assert_pinned(
        &genesis(),
        &entry_json(1, ZERO_JSON, SIGNER_DEVICE_JSON, &op),
    );
}

#[test]
fn add_device_json_wire_shape_is_pinned() {
    let op = format!("{{\"type\":\"add_device\",\"device\":{DEVICE_JSON}}}");
    let value = entry(
        2,
        signer_device(),
        IdentityOp::AddDevice {
            device: device_entry(),
        },
    );
    assert_pinned(&value, &entry_json(2, PREV_JSON, SIGNER_DEVICE_JSON, &op));
}

const REVOKE_OP_JSON: &str = "{\"type\":\"revoke_device\",\"device_id\":\"55555555-5555-5555-5555-555555555555\",\"wipe\":true,\"cutoffs\":[{\"space_id\":\"61616161-6161-6161-6161-616161616161\",\"last_space_seq\":3,\"last_space_head\":\"cXFxcXFxcXFxcXFxcXFxcXFxcXFxcXFxcXFxcXFxcXE=\",\"last_feed_seq\":7,\"last_feed_head\":\"cnJycnJycnJycnJycnJycnJycnJycnJycnJycnJycnI=\"}]}";

#[test]
fn revoke_device_json_wire_shape_is_pinned() {
    let value = entry(
        2,
        Signer::Recovery,
        revoke_op(0x55, true, vec![cutoff(0x61, 3, 7)]),
    );
    assert_pinned(
        &value,
        &entry_json(2, PREV_JSON, SIGNER_RECOVERY_JSON, REVOKE_OP_JSON),
    );
}

#[test]
fn revoke_device_json_is_strict_and_rejects_the_old_top_level_last_feed_seq() {
    let old = "{\"type\":\"revoke_device\",\"device_id\":\"55555555-5555-5555-5555-555555555555\",\"last_feed_seq\":7}";
    let both = REVOKE_OP_JSON.replacen("\"wipe\":true", "\"wipe\":true,\"last_feed_seq\":7", 1);
    for json in [old, both.as_str()] {
        let error = serde_json::from_str::<IdentityOp>(json)
            .unwrap_err()
            .to_string();
        assert!(error.contains("unknown field `last_feed_seq`"), "{error}");
    }

    let rejected = [
        REVOKE_OP_JSON.replacen("\"wipe\":true,", "", 1),
        REVOKE_OP_JSON.replacen("\"wipe\":true", "\"wipe\":1", 1),
        REVOKE_OP_JSON.replacen("\"last_space_seq\":3,", "", 1),
        REVOKE_OP_JSON.replacen(
            "\"last_space_head\":\"cXFxcXFxcXFxcXFxcXFxcXFxcXFxcXFxcXFxcXFxcXE=\",",
            "",
            1,
        ),
        REVOKE_OP_JSON.replacen(
            ",\"last_feed_head\":\"cnJycnJycnJycnJycnJycnJycnJycnJycnJycnJycnI=\"",
            "",
            1,
        ),
        REVOKE_OP_JSON.replacen("{\"space_id\"", "{\"x\":1,\"space_id\"", 1),
    ];
    for json in rejected {
        assert_ne!(json, REVOKE_OP_JSON);
        assert!(serde_json::from_str::<IdentityOp>(&json).is_err(), "{json}");
    }
}

/// 64 bytes of 0x77: 21 whole groups and one byte.
fn acceptance_json() -> String {
    format!("{}dw==", "d3d3".repeat(21))
}

fn authorization_json() -> String {
    format!("{}VQ==", "VVVV".repeat(21))
}

fn set_recovery_op_json() -> String {
    format!(
        "{{\"type\":\"set_recovery\",\"recovery_sign_public\":\"zMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMw=\",\"recovery_kem_public\":\"zs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs4=\",\"recovery_authorization\":\"{}\",\"recovery_acceptance\":\"{}\"}}",
        authorization_json(),
        acceptance_json()
    )
}

#[test]
fn set_recovery_json_wire_shape_is_pinned() {
    let value = entry(2, signer_device(), set_recovery_op());
    assert_pinned(
        &value,
        &entry_json(2, PREV_JSON, SIGNER_DEVICE_JSON, &set_recovery_op_json()),
    );
}

#[test]
fn json_rejects_unknown_types_fields_and_roles() {
    let ok = entry_json(2, PREV_JSON, SIGNER_DEVICE_JSON, &set_recovery_op_json());
    assert!(serde_json::from_str::<IdentityEntry>(&ok).is_ok());

    let unknown_op = ok.replacen("set_recovery", "destroy_everything", 1);
    assert!(serde_json::from_str::<IdentityEntry>(&unknown_op).is_err());

    let unknown_signer = ok.replacen("\"device\"", "\"server\"", 1);
    assert!(serde_json::from_str::<IdentityEntry>(&unknown_signer).is_err());

    let extra_in_op = ok.replacen("\"set_recovery\"", "\"set_recovery\",\"x\":1", 1);
    assert!(serde_json::from_str::<IdentityEntry>(&extra_in_op).is_err());

    let extra_in_entry = ok.replacen('{', "{\"x\":1,", 1);
    assert!(serde_json::from_str::<IdentityEntry>(&extra_in_entry).is_err());

    let missing_type = ok.replacen("\"type\":\"set_recovery\",", "", 1);
    assert!(serde_json::from_str::<IdentityEntry>(&missing_type).is_err());

    let bad_role = DEVICE_JSON.replacen("\"role\":1", "\"role\":2", 1);
    assert!(serde_json::from_str::<DeviceEntry>(&bad_role).is_err());
    assert_eq!(DeviceRole::try_from(2), Err(Error::UnknownDeviceRole(2)));
}

#[test]
fn space_key_operations_are_unknown_identity_operations() {
    for (name, json) in [
        (
            "introduce_key",
            "{\"type\":\"introduce_key\",\"key_id\":\"33333333-3333-3333-3333-333333333333\",\"purpose\":1}",
        ),
        (
            "retire_key",
            "{\"type\":\"retire_key\",\"key_id\":\"33333333-3333-3333-3333-333333333333\"}",
        ),
    ] {
        let error = serde_json::from_str::<IdentityOp>(json)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(&format!("unknown variant `{name}`")),
            "{error}"
        );
    }
}

#[test]
fn a_recovery_signer_with_extra_fields_is_rejected() {
    assert!(serde_json::from_str::<Signer>("{\"type\":\"recovery\"}").is_ok());
    assert!(
        serde_json::from_str::<Signer>(
            "{\"type\":\"recovery\",\"device_id\":\"44444444-4444-4444-4444-444444444444\"}"
        )
        .is_err()
    );
}

#[test]
fn identity_messages_reject_positional_json_arrays() {
    let device = device_entry();
    let device_array = positional(vec![
        wire(&device.device_id),
        wire(&device.sign_public),
        wire(&device.kem_public),
        wire(&device.role),
    ]);
    assert!(serde_json::from_str::<DeviceEntry>(&device_array).is_err());

    let nested_device = format!("{{\"type\":\"add_device\",\"device\":{device_array}}}");
    assert!(serde_json::from_str::<IdentityOp>(&nested_device).is_err());

    let op_array = positional(vec![wire("add_device"), device_array]);
    assert!(serde_json::from_str::<IdentityOp>(&op_array).is_err());

    let signer_array = positional(vec![wire("recovery")]);
    assert!(serde_json::from_str::<Signer>(&signer_array).is_err());
    let device_signer_array = positional(vec![wire("device"), wire(&device.device_id)]);
    assert!(serde_json::from_str::<Signer>(&device_signer_array).is_err());

    let value = genesis();
    let entry_array = positional(vec![
        value.seq.to_string(),
        wire(&value.prev),
        wire(&value.signer),
        value.created_at_ms.to_string(),
        wire(&value.op),
        wire(&value.signature),
    ]);
    assert!(serde_json::from_str::<IdentityEntry>(&entry_array).is_err());

    let set_recovery_array = positional(vec![
        wire("set_recovery"),
        wire(&public_key(0xcc)),
        wire(&public_key(0xce)),
        wire(&acceptance()),
    ]);
    let op_in_entry = entry_json(2, PREV_JSON, SIGNER_DEVICE_JSON, &set_recovery_array);
    assert!(serde_json::from_str::<IdentityEntry>(&op_in_entry).is_err());

    let signer_in_entry = entry_json(2, PREV_JSON, &signer_array, &set_recovery_op_json());
    assert!(serde_json::from_str::<IdentityEntry>(&signer_in_entry).is_err());

    let cutoff_array = positional(vec![
        wire(&SpaceId::new(uuid(0x61))),
        "3".to_owned(),
        wire(&hash(0x71)),
        "7".to_owned(),
        wire(&hash(0x72)),
    ]);
    assert!(serde_json::from_str::<SpaceCutoff>(&cutoff_array).is_err());
}

fn revoke(cutoffs: Vec<SpaceCutoff>) -> IdentityEntry {
    entry(2, signer_device(), revoke_op(0x44, false, cutoffs))
}

#[test]
fn cutoff_integers_are_bounded() {
    for (space_seq, feed_seq) in [(1, 0), ((1 << 53) - 1, (1 << 53) - 1)] {
        let value = revoke(vec![cutoff(0x61, space_seq, feed_seq)]);
        assert_eq!(value.validate(), Ok(()), "{space_seq} {feed_seq}");
    }

    let out_of_range = |field| Error::IntegerOutOfRange {
        field,
        value: 1 << 53,
    };
    for (last_space_seq, last_feed_seq, error) in [
        (
            0,
            0,
            Error::SpaceSeqZero {
                field: "last_space_seq",
            },
        ),
        (1 << 53, 0, out_of_range("last_space_seq")),
        (1, 1 << 53, out_of_range("last_feed_seq")),
    ] {
        let value = revoke(vec![cutoff(0x61, last_space_seq, last_feed_seq)]);
        assert_eq!(value.validate(), Err(error));
    }
}

#[test]
fn a_cutoff_at_an_empty_feed_carries_the_zero_hash() {
    let value = revoke(vec![SpaceCutoff {
        last_feed_head: hash(0x72),
        ..cutoff(0x61, 1, 0)
    }]);
    assert_eq!(value.validate(), Err(Error::EmptyFeedHeadHashNotZero));
}

#[test]
fn two_cutoffs_for_one_space_are_rejected() {
    let value = revoke(vec![cutoff(0x61, 1, 0), cutoff(0x61, 2, 3)]);
    assert_eq!(
        value.validate(),
        Err(Error::DuplicateSpaceCutoff {
            space_id: uuid(0x61)
        })
    );
}

#[test]
fn more_than_256_cutoffs_are_rejected_and_256_are_accepted() {
    let many = |count: u128| -> Vec<SpaceCutoff> {
        (1..=count)
            .map(|index| SpaceCutoff {
                space_id: SpaceId::new(uuid::Uuid::from_u128(index)),
                last_space_seq: 1,
                last_space_head: hash(0x71),
                last_feed_seq: 0,
                last_feed_head: Hash::ZERO,
            })
            .collect()
    };

    assert_eq!(revoke(many(256)).validate(), Ok(()));
    assert_eq!(
        revoke(many(257)).validate(),
        Err(Error::TooManyCutoffs {
            count: 257,
            limit: 256
        })
    );
}

#[test]
fn wipe_and_every_cutoff_field_change_the_signature_input() {
    let input = |wipe, cutoffs| {
        entry(2, signer_device(), revoke_op(0x44, wipe, cutoffs))
            .signature_input(&account())
            .unwrap()
    };
    let base = input(false, vec![cutoff(0x61, 3, 7)]);

    assert_ne!(input(true, vec![cutoff(0x61, 3, 7)]), base);
    assert_ne!(input(false, vec![cutoff(0x62, 3, 7)]), base);
    assert_ne!(input(false, vec![cutoff(0x61, 4, 7)]), base);
    assert_ne!(input(false, vec![cutoff(0x61, 3, 8)]), base);

    let other_space_head = SpaceCutoff {
        last_space_head: hash(0x73),
        ..cutoff(0x61, 3, 7)
    };
    assert_ne!(input(false, vec![other_space_head]), base);
    let other_feed_head = SpaceCutoff {
        last_feed_head: hash(0x73),
        ..cutoff(0x61, 3, 7)
    };
    assert_ne!(input(false, vec![other_feed_head]), base);
}

#[test]
fn created_at_ms_must_be_strictly_between_minus_and_plus_2_pow_53() {
    let limit: i64 = 1 << 53;
    for value in [limit - 1, -(limit - 1)] {
        let e = IdentityEntry {
            created_at_ms: value,
            ..genesis()
        };
        assert_eq!(e.validate(), Ok(()), "{value}");
    }
    for value in [limit, -limit] {
        let e = IdentityEntry {
            created_at_ms: value,
            ..genesis()
        };
        let expected = Err(Error::TimestampOutOfRange {
            field: "created_at_ms",
            value,
        });
        assert_eq!(e.validate(), expected, "{value}");
    }
}

#[test]
fn integers_must_be_plain_json_numbers() {
    let revoke_json = |seq: &str, space_seq: &str, feed_seq: &str, created: &str| {
        format!(
            "{{\"seq\":{seq},\"prev\":\"{PREV_JSON}\",\"signer\":{SIGNER_DEVICE_JSON},\"created_at_ms\":{created},\"op\":{{\"type\":\"revoke_device\",\"device_id\":\"44444444-4444-4444-4444-444444444444\",\"wipe\":false,\"cutoffs\":[{{\"space_id\":\"61616161-6161-6161-6161-616161616161\",\"last_space_seq\":{space_seq},\"last_space_head\":\"{PREV_JSON}\",\"last_feed_seq\":{feed_seq},\"last_feed_head\":\"{PREV_JSON}\"}}]}},\"signature\":\"{SIGNATURE_JSON}\"}}"
        )
    };
    let parses = |json: String| serde_json::from_str::<IdentityEntry>(&json).is_ok();
    assert!(parses(revoke_json("2", "1", "0", "5")));

    for bad in ["1.0", "1e0", "\"1\"", "-0", "-0.0"] {
        assert!(!parses(revoke_json(bad, "1", "0", "5")), "seq {bad}");
        assert!(!parses(revoke_json("2", bad, "0", "5")), "space seq {bad}");
        assert!(!parses(revoke_json("2", "1", bad, "5")), "feed seq {bad}");
        assert!(!parses(revoke_json("2", "1", "0", bad)), "created {bad}");
    }
}

#[test]
fn a_duplicate_type_or_role_key_is_rejected() {
    let op = set_recovery_op_json();
    let duplicate_type = op.replacen('{', "{\"type\":\"set_recovery\",", 1);
    assert!(serde_json::from_str::<IdentityOp>(&duplicate_type).is_err());

    let conflicting_type = op.replacen('}', ",\"type\":\"add_device\"}", 1);
    assert!(serde_json::from_str::<IdentityOp>(&conflicting_type).is_err());

    let duplicate_role = DEVICE_JSON.replacen("\"role\":1", "\"role\":1,\"role\":1", 1);
    let error = serde_json::from_str::<DeviceEntry>(&duplicate_role)
        .unwrap_err()
        .to_string();
    assert!(error.contains("duplicate field `role`"), "{error}");
}

#[test]
fn distinct_byte_revoke_device_signature_input_vector() {
    let value = IdentityEntry {
        seq: 0x0102,
        prev: Hash::try_from((0..32u8).map(|i| 0x55 + i).collect::<Vec<u8>>().as_slice()).unwrap(),
        signer: Signer::Recovery,
        created_at_ms: 1_700_000_000_123,
        op: IdentityOp::RevokeDevice {
            device_id: DeviceId::new(
                uuid::Uuid::from_slice(&(0x70..0x80).collect::<Vec<u8>>()).unwrap(),
            ),
            wipe: true,
            cutoffs: vec![SpaceCutoff {
                space_id: SpaceId::new(
                    uuid::Uuid::from_slice(&(0x80..0x90).collect::<Vec<u8>>()).unwrap(),
                ),
                last_space_seq: 0x0001_0203_0405_0607,
                last_space_head: Hash::try_from((0xb0..0xd0).collect::<Vec<u8>>().as_slice())
                    .unwrap(),
                last_feed_seq: 0x0010_0000_0000_0007,
                last_feed_head: Hash::try_from((0xd0..0xf0).collect::<Vec<u8>>().as_slice())
                    .unwrap(),
            }],
        },
        signature: signature(),
    };
    assert_eq!(value.validate(), Ok(()));

    let account =
        crate::AccountId::new(uuid::Uuid::from_slice(&(0xa0..0xb0).collect::<Vec<u8>>()).unwrap());
    let op_portion = concat!(
        "03",
        "707172737475767778797a7b7c7d7e7f",
        "01",
        "00000001",
        "808182838485868788898a8b8c8d8e8f",
        "0001020304050607",
        "b0b1b2b3b4b5b6b7b8b9babbbcbdbebfc0c1c2c3c4c5c6c7c8c9cacbcccdcecf",
        "0010000000000007",
        "d0d1d2d3d4d5d6d7d8d9dadbdcdddedfe0e1e2e3e4e5e6e7e8e9eaebecedeeef",
    );
    let expected = [
        concat!(
            "0000001b6462666c75782d73796e632f76312f6964656e746974792d736967",
            "a0a1a2a3a4a5a6a7a8a9aaabacadaeaf",
            "0000000000000102",
            "55565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f7071727374",
            "02",
            "0000018bcfe5687b",
        ),
        op_portion,
    ]
    .concat();
    let actual = hex_of(&value.signature_input(&account).unwrap());
    assert_eq!(actual, expected);
    assert!(actual.ends_with(op_portion));
}

fn accept_input(body: Vec<u8>) -> Vec<u8> {
    cat(vec![string("dbflux-sync/v1/recovery-accept-sig"), body])
}

#[test]
fn acceptance_input_vectors_stop_before_the_acceptance() {
    let genesis_body = cat(vec![
        prefix_for(1, 0, signer_device_bytes()),
        vec![1],
        device_entry_bytes(0x44),
        vec![0xcc; 32],
        vec![0xce; 32],
    ]);
    let set_recovery_body = cat(vec![
        prefix_for(3, 0x88, signer_device_bytes()),
        vec![4],
        vec![0xcc; 32],
        vec![0xce; 32],
        vec![0x55; 64],
    ]);
    let cases = [
        (genesis(), genesis_body),
        (
            entry(3, signer_device(), set_recovery_op()),
            set_recovery_body,
        ),
    ];

    for (value, body) in cases {
        let actual = value.acceptance_input(&account()).unwrap().unwrap();
        assert_eq!(hex_of(&actual), hex_of(&accept_input(body)));
    }
}

#[test]
fn only_operations_that_name_a_recovery_key_have_an_acceptance_input() {
    let others = [
        IdentityOp::AddDevice {
            device: device_entry(),
        },
        revoke_op(0x44, true, vec![cutoff(0x61, 1, 0)]),
    ];

    for op in others {
        let value = entry(2, signer_device(), op);
        assert_eq!(value.acceptance_input(&account()), Ok(None));
        assert_eq!(unsigned_of(&value).acceptance_input(&account()), Ok(None));
    }
}

fn unsigned_of(value: &IdentityEntry) -> UnsignedIdentityEntry {
    UnsignedIdentityEntry {
        seq: value.seq,
        prev: value.prev,
        signer: value.signer.clone(),
        created_at_ms: value.created_at_ms,
        op: value.op.clone(),
    }
}

#[test]
fn the_unaccepted_form_leads_to_the_signed_entry() {
    let cases = [
        (
            genesis(),
            UnacceptedOp::Genesis {
                first_device: device_entry(),
                recovery_sign_public: public_key(0xcc),
                recovery_kem_public: public_key(0xce),
            },
        ),
        (
            entry(2, signer_device(), set_recovery_op()),
            UnacceptedOp::SetRecovery {
                recovery_sign_public: public_key(0xcc),
                recovery_kem_public: public_key(0xce),
                recovery_authorization: authorization(),
            },
        ),
    ];

    for (signed, op) in cases {
        let unaccepted = UnacceptedIdentityEntry {
            seq: signed.seq,
            prev: signed.prev,
            signer: signed.signer.clone(),
            created_at_ms: signed.created_at_ms,
            op,
        };
        let input = unaccepted.acceptance_input(&account()).unwrap();
        assert_eq!(signed.acceptance_input(&account()), Ok(Some(input.clone())));

        let unsigned = unaccepted.with_acceptance(acceptance());
        assert_eq!(unsigned.acceptance_input(&account()), Ok(Some(input)));
        assert_eq!(unsigned.with_signature(signature()), signed);
    }
}

#[test]
fn the_acceptance_is_signed_and_hashed_but_is_not_its_own_input() {
    let other = Signature::new([0x78; 64]);
    let cases = [
        (
            genesis(),
            IdentityOp::Genesis {
                first_device: device_entry(),
                recovery_sign_public: public_key(0xcc),
                recovery_kem_public: public_key(0xce),
                recovery_acceptance: other,
            },
        ),
        (
            entry(2, signer_device(), set_recovery_op()),
            IdentityOp::SetRecovery {
                recovery_sign_public: public_key(0xcc),
                recovery_kem_public: public_key(0xce),
                recovery_authorization: authorization(),
                recovery_acceptance: other,
            },
        ),
    ];

    for (base, op) in cases {
        let changed = IdentityEntry { op, ..base.clone() };
        assert_ne!(
            changed.signature_input(&account()).unwrap(),
            base.signature_input(&account()).unwrap()
        );
        assert_ne!(
            changed.hash_input(&account()).unwrap(),
            base.hash_input(&account()).unwrap()
        );
        assert_eq!(
            changed.acceptance_input(&account()),
            base.acceptance_input(&account())
        );
    }
}

#[test]
fn json_without_a_recovery_acceptance_is_rejected() {
    let field = format!(",\"recovery_acceptance\":\"{}\"", acceptance_json());

    for value in [genesis(), entry(2, signer_device(), set_recovery_op())] {
        let json = wire(&value);
        assert!(json.contains(&field), "{json}");

        let without = json.replacen(&field, "", 1);
        let error = serde_json::from_str::<IdentityEntry>(&without)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("missing field `recovery_acceptance`"),
            "{error}"
        );
    }
}

/// `count` consecutive byte values from `first`.
fn run(first: u8, count: u8) -> Vec<u8> {
    (first..first + count).collect()
}

fn array<const N: usize>(first: u8) -> [u8; N] {
    <[u8; N]>::try_from(run(first, u8::try_from(N).unwrap())).unwrap()
}

#[test]
fn distinct_byte_genesis_and_set_recovery_vectors() {
    let account = AccountId::new(uuid::Uuid::from_bytes(array(0x00)));
    let device_id = DeviceId::new(uuid::Uuid::from_bytes(array(0x10)));
    let first_device = DeviceEntry {
        device_id,
        sign_public: PublicKey::new(array(0x20)),
        kem_public: PublicKey::new(array(0x40)),
        role: DeviceRole::Full,
    };
    let recovery_sign_public = PublicKey::new(array(0x60));
    let recovery_kem_public = PublicKey::new(array(0x90));
    let recovery_acceptance = Signature::new(array(0x80));

    let genesis_op_bytes = cat(vec![
        vec![1],
        run(0x10, 16),
        run(0x20, 32),
        run(0x40, 32),
        vec![1],
        run(0x60, 32),
        run(0x90, 32),
    ]);
    let recovery_authorization = Signature::new(array(0xa0));
    let set_recovery_op_bytes = cat(vec![vec![4], run(0x60, 32), run(0x90, 32), run(0xa0, 64)]);
    let cases = [
        (
            1,
            Hash::ZERO,
            vec![0; 32],
            IdentityOp::Genesis {
                first_device,
                recovery_sign_public,
                recovery_kem_public,
                recovery_acceptance,
            },
            genesis_op_bytes,
        ),
        (
            0x0102,
            Hash::new(array(0xc0)),
            run(0xc0, 32),
            IdentityOp::SetRecovery {
                recovery_sign_public,
                recovery_kem_public,
                recovery_authorization,
                recovery_acceptance,
            },
            set_recovery_op_bytes,
        ),
    ];

    for (seq, prev, prev_bytes, op, op_bytes) in cases {
        let value = IdentityEntry {
            seq,
            prev,
            signer: Signer::Device { device_id },
            created_at_ms: 1_700_000_000_123,
            op,
            signature: signature(),
        };
        let accepted = cat(vec![
            run(0x00, 16),
            be64(seq),
            prev_bytes,
            vec![1],
            run(0x10, 16),
            bei64(1_700_000_000_123),
            op_bytes,
        ]);
        let signed = cat(vec![accepted.clone(), run(0x80, 64)]);

        assert_eq!(value.validate(), Ok(()));
        assert_eq!(
            hex_of(&value.acceptance_input(&account).unwrap().unwrap()),
            hex_of(&accept_input(accepted))
        );
        assert_eq!(
            hex_of(&value.signature_input(&account).unwrap()),
            hex_of(&sig_input(signed.clone()))
        );
        assert_eq!(
            hex_of(&value.hash_input(&account).unwrap()),
            hex_of(&cat(vec![
                string("dbflux-sync/v1/identity-hash"),
                signed,
                vec![0x66; 64],
            ]))
        );
    }
}

#[test]
fn json_without_a_recovery_kem_public_is_rejected_and_it_is_covered_by_the_acceptance() {
    let field = format!(
        ",\"recovery_kem_public\":\"{}\"",
        "zs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs4="
    );

    for value in [genesis(), entry(2, signer_device(), set_recovery_op())] {
        let json = wire(&value);
        assert!(json.contains(&field), "{json}");

        let error = serde_json::from_str::<IdentityEntry>(&json.replacen(&field, "", 1))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("missing field `recovery_kem_public`"),
            "{error}"
        );

        let mut changed = value.clone();
        if let IdentityOp::Genesis {
            recovery_kem_public,
            ..
        }
        | IdentityOp::SetRecovery {
            recovery_kem_public,
            ..
        } = &mut changed.op
        {
            *recovery_kem_public = public_key(0xcf);
        }
        assert_ne!(
            changed.acceptance_input(&account()),
            value.acceptance_input(&account())
        );
    }
}

// The inputs of the README vector of a recovery authorization.
#[test]
fn the_authorization_input_holds_the_place_and_the_new_keys() {
    let account = AccountId::new(uuid::Uuid::from_bytes([0x11; 16]));
    let prev = Hash::new(array(0x40));
    let sign = PublicKey::new(array(0x00));
    let kem = PublicKey::new(array(0x20));
    let expected = cat(vec![
        string("dbflux-sync/v1/recovery-replace-sig"),
        vec![0x11; 16],
        be64(4),
        run(0x40, 32),
        run(0x00, 32),
        run(0x20, 32),
    ]);

    let actual = super::recovery_authorization_input(&account, 4, &prev, &sign, &kem).unwrap();
    assert_eq!(hex_of(&actual), hex_of(&expected));

    let entry = IdentityEntry {
        seq: 4,
        prev,
        signer: signer_device(),
        created_at_ms: MS,
        op: IdentityOp::SetRecovery {
            recovery_sign_public: sign,
            recovery_kem_public: kem,
            recovery_authorization: authorization(),
            recovery_acceptance: acceptance(),
        },
        signature: signature(),
    };
    assert_eq!(entry.authorization_input(&account), Ok(Some(actual)));
    assert_eq!(genesis().authorization_input(&account), Ok(None));
}

#[test]
fn json_without_a_recovery_authorization_is_rejected() {
    let field = format!(",\"recovery_authorization\":\"{}\"", authorization_json());
    let json = wire(&entry(2, signer_device(), set_recovery_op()));
    assert!(json.contains(&field), "{json}");

    let error = serde_json::from_str::<IdentityEntry>(&json.replacen(&field, "", 1))
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("missing field `recovery_authorization`"),
        "{error}"
    );
}
