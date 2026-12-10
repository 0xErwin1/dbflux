#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use super::{KeyRecipient, KeyWrap, UnsignedKeyWrap};
use crate::{
    DeviceId, Error, KeyPurpose, WrappedKey,
    limits::MAX_WRAPPED_KEY_BYTES,
    test_support::{
        account, be64, bytes, cat, device, hash, hex_of, key_id, positional, signature, string,
        uuid, uuid_bytes, wire,
    },
};

fn wrap() -> KeyWrap {
    KeyWrap {
        key_id: key_id(),
        purpose: KeyPurpose::Records,
        recipient: KeyRecipient::Device {
            device_id: DeviceId::new(uuid(0x55)),
        },
        identity_seq: 5,
        identity_head: hash(0x99),
        sender: device(),
        wrapped: WrappedKey::new(vec![0xdd; 8]),
        signature: signature(),
    }
}

fn unsigned() -> UnsignedKeyWrap {
    let signed = wrap();
    UnsignedKeyWrap {
        key_id: signed.key_id,
        purpose: signed.purpose,
        recipient: signed.recipient,
        identity_seq: signed.identity_seq,
        identity_head: signed.identity_head,
        sender: signed.sender,
        wrapped: signed.wrapped,
    }
}

#[test]
fn signature_input_vector_for_a_device_recipient() {
    let expected = cat(vec![
        string("dbflux-sync/v1/key-wrap-sig"),
        uuid_bytes(0x11),
        uuid_bytes(0x33),
        vec![1],
        vec![1],
        uuid_bytes(0x55),
        be64(5),
        vec![0x99; 32],
        uuid_bytes(0x44),
        bytes(&[0xdd; 8]),
    ]);
    assert_eq!(
        hex_of(&wrap().signature_input(&account()).unwrap()),
        hex_of(&expected)
    );
}

#[test]
fn signature_input_vector_for_the_recovery_recipient_and_records_purpose() {
    let value = KeyWrap {
        recipient: KeyRecipient::Recovery,
        purpose: KeyPurpose::Records,
        ..wrap()
    };
    let expected = cat(vec![
        string("dbflux-sync/v1/key-wrap-sig"),
        uuid_bytes(0x11),
        uuid_bytes(0x33),
        vec![1],
        vec![2],
        be64(5),
        vec![0x99; 32],
        uuid_bytes(0x44),
        bytes(&[0xdd; 8]),
    ]);
    assert_eq!(
        hex_of(&value.signature_input(&account()).unwrap()),
        hex_of(&expected)
    );
}

#[test]
fn changing_any_field_changes_the_signature_input() {
    let base = wrap().signature_input(&account()).unwrap();
    let variants = [
        KeyWrap {
            key_id: crate::KeyId::new(uuid(0x34)),
            ..wrap()
        },
        KeyWrap {
            purpose: KeyPurpose::Audit,
            ..wrap()
        },
        KeyWrap {
            recipient: KeyRecipient::Recovery,
            ..wrap()
        },
        KeyWrap {
            recipient: KeyRecipient::Device {
                device_id: DeviceId::new(uuid(0x56)),
            },
            ..wrap()
        },
        KeyWrap {
            identity_head: hash(0x9a),
            ..wrap()
        },
        KeyWrap {
            identity_seq: 6,
            ..wrap()
        },
        KeyWrap {
            sender: DeviceId::new(uuid(0x45)),
            ..wrap()
        },
        KeyWrap {
            wrapped: WrappedKey::new(vec![0xdd; 9]),
            ..wrap()
        },
    ];

    for (index, variant) in variants.iter().enumerate() {
        assert_ne!(
            variant.signature_input(&account()).unwrap(),
            base,
            "variant {index}"
        );
    }
}

#[test]
fn the_signature_is_not_part_of_the_signature_input() {
    let other = KeyWrap {
        signature: crate::Signature::new([0x67; 64]),
        ..wrap()
    };
    assert_eq!(
        other.signature_input(&account()).unwrap(),
        wrap().signature_input(&account()).unwrap()
    );
}

#[test]
fn unsigned_form_agrees_with_the_signed_form() {
    assert_eq!(unsigned().validate(), Ok(()));
    assert_eq!(
        unsigned().signature_input(&account()).unwrap(),
        wrap().signature_input(&account()).unwrap()
    );
    assert_eq!(unsigned().with_signature(signature()), wrap());
}

#[test]
fn wrapped_key_over_one_kibibyte_is_rejected() {
    let at_limit = KeyWrap {
        wrapped: WrappedKey::new(vec![0; MAX_WRAPPED_KEY_BYTES]),
        ..wrap()
    };
    assert_eq!(at_limit.validate(), Ok(()));

    let over = KeyWrap {
        wrapped: WrappedKey::new(vec![0; MAX_WRAPPED_KEY_BYTES + 1]),
        ..wrap()
    };
    assert_eq!(
        over.validate(),
        Err(Error::WrappedKeyTooLarge {
            len: 1025,
            limit: MAX_WRAPPED_KEY_BYTES
        })
    );
}

#[test]
fn identity_seq_at_or_above_2_pow_53_is_rejected() {
    let value = KeyWrap {
        identity_seq: 1 << 53,
        ..wrap()
    };
    assert_eq!(
        value.validate(),
        Err(Error::IntegerOutOfRange {
            field: "identity_seq",
            value: 1 << 53
        })
    );
}

const WRAP_JSON: &str = "{\"key_id\":\"33333333-3333-3333-3333-333333333333\",\"purpose\":1,\"recipient\":{\"type\":\"device\",\"device_id\":\"55555555-5555-5555-5555-555555555555\"},\"identity_seq\":5,\"identity_head\":\"mZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZk=\",\"sender\":\"44444444-4444-4444-4444-444444444444\",\"wrapped\":\"3d3d3d3d3d0=\",\"signature\":\"ZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZg==\"}";

#[test]
fn json_wire_shape_is_pinned() {
    assert_eq!(serde_json::to_string(&wrap()).unwrap(), WRAP_JSON);
    assert_eq!(serde_json::from_str::<KeyWrap>(WRAP_JSON).unwrap(), wrap());
}

#[test]
fn recovery_recipient_json_has_only_the_type_field() {
    let value = KeyWrap {
        recipient: KeyRecipient::Recovery,
        ..wrap()
    };
    let json = serde_json::to_string(&value).unwrap();
    assert!(
        json.contains("\"recipient\":{\"type\":\"recovery\"}"),
        "{json}"
    );
    assert_eq!(serde_json::from_str::<KeyWrap>(&json).unwrap(), value);
}

#[test]
fn json_rejects_unknown_fields_recipients_and_purposes() {
    let extra = WRAP_JSON.replacen('{', "{\"x\":1,", 1);
    assert!(serde_json::from_str::<KeyWrap>(&extra).is_err());

    let unknown_recipient = WRAP_JSON.replacen("\"device\"", "\"server\"", 1);
    assert!(serde_json::from_str::<KeyWrap>(&unknown_recipient).is_err());

    let recovery_with_id = WRAP_JSON.replacen("\"device\"", "\"recovery\"", 1);
    assert!(serde_json::from_str::<KeyWrap>(&recovery_with_id).is_err());

    let bad_purpose = WRAP_JSON.replacen("\"purpose\":1", "\"purpose\":9", 1);
    assert!(serde_json::from_str::<KeyWrap>(&bad_purpose).is_err());

    let bad_wrapped = WRAP_JSON.replacen("3d3d3d3d3d0=", "3d3d3d3d3d0", 1);
    assert!(serde_json::from_str::<KeyWrap>(&bad_wrapped).is_err());
}

#[test]
fn json_rejects_positional_arrays() {
    let value = wrap();
    let recipient_array = positional(vec![wire("device"), wire(&DeviceId::new(uuid(0x55)))]);
    assert!(serde_json::from_str::<KeyRecipient>(&recipient_array).is_err());
    assert!(serde_json::from_str::<KeyRecipient>(&positional(vec![wire("recovery")])).is_err());

    let wrap_array = positional(vec![
        wire(&value.key_id),
        wire(&value.purpose),
        recipient_array.clone(),
        value.identity_seq.to_string(),
        wire(&value.identity_head),
        wire(&value.sender),
        wire(&value.wrapped),
        wire(&value.signature),
    ]);
    assert!(serde_json::from_str::<KeyWrap>(&wrap_array).is_err());

    let recipient_object = wire(&value.recipient);
    let nested = WRAP_JSON.replacen(&recipient_object, &recipient_array, 1);
    assert_ne!(nested, WRAP_JSON);
    assert!(serde_json::from_str::<KeyWrap>(&nested).is_err());
    assert_eq!(
        serde_json::from_str::<KeyWrap>(WRAP_JSON).unwrap(),
        value,
        "the object form still parses"
    );
}

fn bytes_from(start: u8, len: u8) -> Vec<u8> {
    (start..start + len).collect()
}

#[test]
fn independent_vector_with_identity_head() {
    // identity_seq exceeds 2^53, so this only checks the canonical bytes; the
    // vector is never passed through validate().
    let value = KeyWrap {
        key_id: crate::KeyId::new(uuid::Uuid::from_slice(&bytes_from(0x20, 16)).unwrap()),
        purpose: KeyPurpose::Audit,
        recipient: KeyRecipient::Recovery,
        identity_seq: 0x0123_4567_89ab_cdef,
        identity_head: crate::Hash::try_from(bytes_from(0x40, 32).as_slice()).unwrap(),
        sender: DeviceId::new(uuid::Uuid::from_slice(&bytes_from(0x30, 16)).unwrap()),
        wrapped: WrappedKey::new(vec![0xff, 0x00, 0x7f, 0x80, 0x01]),
        signature: signature(),
    };
    let account = crate::AccountId::new(uuid::Uuid::from_slice(&bytes_from(0, 16)).unwrap());
    let expected = concat!(
        "0000001b6462666c75782d73796e632f76312f6b65792d777261702d736967",
        "000102030405060708090a0b0c0d0e0f",
        "202122232425262728292a2b2c2d2e2f",
        "02",
        "02",
        "0123456789abcdef",
        "404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f",
        "303132333435363738393a3b3c3d3e3f",
        "00000005ff007f8001",
    );
    assert_eq!(hex_of(&value.signature_input(&account).unwrap()), expected);
}

#[test]
fn identity_head_changes_the_signature_input_and_is_part_of_the_wire_form() {
    let other = KeyWrap {
        identity_head: hash(0x9a),
        ..wrap()
    };
    assert_ne!(
        other.signature_input(&account()).unwrap(),
        wrap().signature_input(&account()).unwrap()
    );
    let missing = WRAP_JSON.replacen(
        "\"identity_head\":\"mZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZk=\",",
        "",
        1,
    );
    assert!(serde_json::from_str::<KeyWrap>(&missing).is_err());
    let short = WRAP_JSON.replacen("mZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZk=", "mZmZ", 1);
    assert!(serde_json::from_str::<KeyWrap>(&short).is_err());
}

#[test]
fn identity_seq_must_be_at_least_one() {
    for identity_seq in [1, 2] {
        let value = KeyWrap {
            identity_seq,
            ..wrap()
        };
        assert_eq!(value.validate(), Ok(()), "{identity_seq}");
    }
    let value = KeyWrap {
        identity_seq: 0,
        ..wrap()
    };
    assert_eq!(value.validate(), Err(Error::IdentitySeqZero));
    assert_eq!(unsigned_of(value).validate(), Err(Error::IdentitySeqZero));
}

fn unsigned_of(value: KeyWrap) -> UnsignedKeyWrap {
    UnsignedKeyWrap {
        key_id: value.key_id,
        purpose: value.purpose,
        recipient: value.recipient,
        identity_seq: value.identity_seq,
        identity_head: value.identity_head,
        sender: value.sender,
        wrapped: value.wrapped,
    }
}

#[test]
fn an_empty_wrapped_key_is_rejected() {
    let value = KeyWrap {
        wrapped: WrappedKey::new(Vec::new()),
        ..wrap()
    };
    assert_eq!(value.validate(), Err(Error::WrappedKeyEmpty));
    assert_eq!(unsigned_of(value).validate(), Err(Error::WrappedKeyEmpty));
}
