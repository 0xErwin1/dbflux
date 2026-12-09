#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use super::{
    DeviceEntry, DeviceRole, IdentityEntry, IdentityOp, KeyPurpose, Signer, UnsignedIdentityEntry,
};
use crate::{
    DeviceId, Error, Hash, KeyId,
    test_support::{
        account, be64, bei64, cat, device, hash, hex_of, key_id, positional, public_key, signature,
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

fn genesis_op() -> IdentityOp {
    IdentityOp::Genesis {
        first_device: device_entry(),
        recovery_sign_public: public_key(0xcc),
    }
}

fn genesis() -> IdentityEntry {
    entry(1, signer_device(), genesis_op())
}

fn prefix_for(seq: u64, prev: u8, signer: Vec<u8>) -> Vec<u8> {
    cat(vec![
        uuid_bytes(0x11),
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
fn revoke_device_vector() {
    let e = entry(
        2,
        Signer::Recovery,
        IdentityOp::RevokeDevice {
            device_id: DeviceId::new(uuid(0x55)),
            last_feed_seq: 7,
        },
    );
    let body = cat(vec![
        prefix_for(2, 0x88, vec![2]),
        vec![3],
        uuid_bytes(0x55),
        be64(7),
    ]);
    assert_eq!(
        hex_of(&e.signature_input(&account()).unwrap()),
        hex_of(&sig_input(body))
    );
}

#[test]
fn set_recovery_vector() {
    let e = entry(
        3,
        signer_device(),
        IdentityOp::SetRecovery {
            recovery_sign_public: public_key(0xcc),
        },
    );
    let body = cat(vec![
        prefix_for(3, 0x88, signer_device_bytes()),
        vec![4],
        vec![0xcc; 32],
    ]);
    assert_eq!(
        hex_of(&e.signature_input(&account()).unwrap()),
        hex_of(&sig_input(body))
    );
}

#[test]
fn introduce_key_vector_for_both_purposes() {
    for (purpose, byte) in [(KeyPurpose::Records, 1u8), (KeyPurpose::Audit, 2u8)] {
        let e = entry(
            2,
            signer_device(),
            IdentityOp::IntroduceKey {
                key_id: key_id(),
                purpose,
            },
        );
        let body = cat(vec![
            prefix_for(2, 0x88, signer_device_bytes()),
            vec![5],
            uuid_bytes(0x33),
            vec![byte],
        ]);
        assert_eq!(
            hex_of(&e.signature_input(&account()).unwrap()),
            hex_of(&sig_input(body))
        );
    }
}

#[test]
fn retire_key_vector() {
    let e = entry(
        2,
        signer_device(),
        IdentityOp::RetireKey { key_id: key_id() },
    );
    let body = cat(vec![
        prefix_for(2, 0x88, signer_device_bytes()),
        vec![6],
        uuid_bytes(0x33),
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
        },
    ));
    variants.push(entry(
        1,
        signer_device(),
        IdentityOp::Genesis {
            first_device: device_entry(),
            recovery_sign_public: public_key(0xcd),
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
fn operations_with_the_same_fields_have_different_tags() {
    let revoke = entry(
        2,
        signer_device(),
        IdentityOp::RevokeDevice {
            device_id: device(),
            last_feed_seq: 7,
        },
    );
    let retire = entry(
        2,
        signer_device(),
        IdentityOp::RetireKey {
            key_id: KeyId::new(uuid(0x44)),
        },
    );
    assert_ne!(
        revoke.signature_input(&account()).unwrap(),
        retire.signature_input(&account()).unwrap()
    );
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
        IdentityOp::RevokeDevice {
            device_id: device(),
            last_feed_seq: 7,
        },
        IdentityOp::SetRecovery {
            recovery_sign_public: public_key(1),
        },
        IdentityOp::IntroduceKey {
            key_id: key_id(),
            purpose: KeyPurpose::Audit,
        },
        IdentityOp::RetireKey { key_id: key_id() },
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
        ..entry(
            2,
            signer_device(),
            IdentityOp::RetireKey { key_id: key_id() },
        )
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
        IdentityOp::RevokeDevice {
            device_id: device(),
            last_feed_seq: 7,
        },
    ];
    for op in allowed {
        assert_eq!(entry(2, Signer::Recovery, op).validate(), Ok(()));
    }

    let denied = [
        (
            IdentityOp::SetRecovery {
                recovery_sign_public: public_key(1),
            },
            "set_recovery",
        ),
        (
            IdentityOp::IntroduceKey {
                key_id: key_id(),
                purpose: KeyPurpose::Records,
            },
            "introduce_key",
        ),
        (IdentityOp::RetireKey { key_id: key_id() }, "retire_key"),
    ];
    for (op, name) in denied {
        assert_eq!(
            entry(2, Signer::Recovery, op).validate(),
            Err(Error::RecoverySignerNotAllowed { op: name })
        );
    }
}

#[test]
fn sequence_numbers_at_or_above_2_pow_53_are_rejected() {
    let e = entry(
        1 << 53,
        signer_device(),
        IdentityOp::RetireKey { key_id: key_id() },
    );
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
        "{{\"type\":\"genesis\",\"first_device\":{DEVICE_JSON},\"recovery_sign_public\":\"zMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMw=\"}}"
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

#[test]
fn revoke_device_json_wire_shape_is_pinned() {
    let op = "{\"type\":\"revoke_device\",\"device_id\":\"55555555-5555-5555-5555-555555555555\",\"last_feed_seq\":7}";
    let value = entry(
        2,
        Signer::Recovery,
        IdentityOp::RevokeDevice {
            device_id: DeviceId::new(uuid(0x55)),
            last_feed_seq: 7,
        },
    );
    assert_pinned(&value, &entry_json(2, PREV_JSON, SIGNER_RECOVERY_JSON, op));
}

#[test]
fn set_recovery_json_wire_shape_is_pinned() {
    let op = "{\"type\":\"set_recovery\",\"recovery_sign_public\":\"zMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMw=\"}";
    let value = entry(
        2,
        signer_device(),
        IdentityOp::SetRecovery {
            recovery_sign_public: public_key(0xcc),
        },
    );
    assert_pinned(&value, &entry_json(2, PREV_JSON, SIGNER_DEVICE_JSON, op));
}

#[test]
fn introduce_and_retire_key_json_wire_shapes_are_pinned() {
    let op = "{\"type\":\"introduce_key\",\"key_id\":\"33333333-3333-3333-3333-333333333333\",\"purpose\":2}";
    let value = entry(
        2,
        signer_device(),
        IdentityOp::IntroduceKey {
            key_id: key_id(),
            purpose: KeyPurpose::Audit,
        },
    );
    assert_pinned(&value, &entry_json(2, PREV_JSON, SIGNER_DEVICE_JSON, op));

    let op = "{\"type\":\"retire_key\",\"key_id\":\"33333333-3333-3333-3333-333333333333\"}";
    let value = entry(
        2,
        signer_device(),
        IdentityOp::RetireKey { key_id: key_id() },
    );
    assert_pinned(&value, &entry_json(2, PREV_JSON, SIGNER_DEVICE_JSON, op));
}

#[test]
fn json_rejects_unknown_types_fields_roles_and_purposes() {
    let retire = "{\"type\":\"retire_key\",\"key_id\":\"33333333-3333-3333-3333-333333333333\"}";
    let ok = entry_json(2, PREV_JSON, SIGNER_DEVICE_JSON, retire);
    assert!(serde_json::from_str::<IdentityEntry>(&ok).is_ok());

    let unknown_op = ok.replacen("retire_key", "destroy_everything", 1);
    assert!(serde_json::from_str::<IdentityEntry>(&unknown_op).is_err());

    let unknown_signer = ok.replacen("\"device\"", "\"server\"", 1);
    assert!(serde_json::from_str::<IdentityEntry>(&unknown_signer).is_err());

    let extra_in_op = ok.replacen("\"retire_key\"", "\"retire_key\",\"x\":1", 1);
    assert!(serde_json::from_str::<IdentityEntry>(&extra_in_op).is_err());

    let extra_in_entry = ok.replacen('{', "{\"x\":1,", 1);
    assert!(serde_json::from_str::<IdentityEntry>(&extra_in_entry).is_err());

    let missing_type = ok.replacen("\"type\":\"retire_key\",", "", 1);
    assert!(serde_json::from_str::<IdentityEntry>(&missing_type).is_err());

    let bad_role = DEVICE_JSON.replacen("\"role\":1", "\"role\":2", 1);
    assert!(serde_json::from_str::<DeviceEntry>(&bad_role).is_err());
    assert_eq!(DeviceRole::try_from(2), Err(Error::UnknownDeviceRole(2)));

    let bad_purpose = "{\"type\":\"introduce_key\",\"key_id\":\"33333333-3333-3333-3333-333333333333\",\"purpose\":3}";
    assert!(serde_json::from_str::<IdentityOp>(bad_purpose).is_err());
    assert_eq!(KeyPurpose::try_from(0), Err(Error::UnknownKeyPurpose(0)));
    assert_eq!(KeyPurpose::try_from(3), Err(Error::UnknownKeyPurpose(3)));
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

    let retire = "{\"type\":\"retire_key\",\"key_id\":\"33333333-3333-3333-3333-333333333333\"}";
    let retire_array = positional(vec![wire("retire_key"), wire(&key_id())]);
    let op_in_entry = entry_json(2, PREV_JSON, SIGNER_DEVICE_JSON, &retire_array);
    assert!(serde_json::from_str::<IdentityEntry>(&op_in_entry).is_err());

    let signer_in_entry = entry_json(2, PREV_JSON, &signer_array, retire);
    assert!(serde_json::from_str::<IdentityEntry>(&signer_in_entry).is_err());
}

fn revoke(last_feed_seq: u64) -> IdentityEntry {
    entry(
        2,
        signer_device(),
        IdentityOp::RevokeDevice {
            device_id: device(),
            last_feed_seq,
        },
    )
}

#[test]
fn last_feed_seq_is_zero_valid_and_below_2_pow_53() {
    for value in [0, 1, (1 << 53) - 1] {
        assert_eq!(revoke(value).validate(), Ok(()), "{value}");
    }
    assert_eq!(
        revoke(1 << 53).validate(),
        Err(Error::IntegerOutOfRange {
            field: "last_feed_seq",
            value: 1 << 53
        })
    );
}

#[test]
fn last_feed_seq_changes_the_signature_input() {
    assert_ne!(
        revoke(0).signature_input(&account()).unwrap(),
        revoke(1).signature_input(&account()).unwrap()
    );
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
    let revoke_json = |seq: &str, last: &str, created: &str| {
        format!(
            "{{\"seq\":{seq},\"prev\":\"{PREV_JSON}\",\"signer\":{SIGNER_DEVICE_JSON},\"created_at_ms\":{created},\"op\":{{\"type\":\"revoke_device\",\"device_id\":\"44444444-4444-4444-4444-444444444444\",\"last_feed_seq\":{last}}},\"signature\":\"{SIGNATURE_JSON}\"}}"
        )
    };
    assert!(serde_json::from_str::<IdentityEntry>(&revoke_json("2", "0", "5")).is_ok());

    for bad in ["1.0", "1e0", "\"1\"", "-0", "-0.0"] {
        assert!(serde_json::from_str::<IdentityEntry>(&revoke_json(bad, "0", "5")).is_err());
        assert!(serde_json::from_str::<IdentityEntry>(&revoke_json("2", bad, "5")).is_err());
        assert!(serde_json::from_str::<IdentityEntry>(&revoke_json("2", "0", bad)).is_err());
    }
}

#[test]
fn a_duplicate_type_or_role_key_is_rejected() {
    let duplicate_type = "{\"type\":\"retire_key\",\"type\":\"retire_key\",\"key_id\":\"33333333-3333-3333-3333-333333333333\"}";
    assert!(serde_json::from_str::<IdentityOp>(duplicate_type).is_err());

    let conflicting_type = "{\"type\":\"retire_key\",\"key_id\":\"33333333-3333-3333-3333-333333333333\",\"type\":\"introduce_key\"}";
    assert!(serde_json::from_str::<IdentityOp>(conflicting_type).is_err());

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
            last_feed_seq: 0x0010_0000_0000_0007,
        },
        signature: signature(),
    };
    assert_eq!(value.validate(), Ok(()));

    let account =
        crate::AccountId::new(uuid::Uuid::from_slice(&(0xa0..0xb0).collect::<Vec<u8>>()).unwrap());
    let op_portion = concat!("03", "707172737475767778797a7b7c7d7e7f", "0010000000000007");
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
