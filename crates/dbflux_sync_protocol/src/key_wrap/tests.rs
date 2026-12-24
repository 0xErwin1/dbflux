#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use super::{KeyRecipient, KeyWrap, UnsealedKeyWrap, UnsignedKeyWrap};
use crate::{
    AccountId, Author, DeviceId, Error, KeyPurpose, SpaceId, Suite, WrappedKey,
    limits::MAX_WRAPPED_KEY_BYTES,
    test_support::{
        account, author, author_bytes, be64, bytes, cat, hash, hex_of, key_id, positional,
        public_key, signature, space, string, uuid, uuid_bytes, wire,
    },
};

fn device_recipient() -> KeyRecipient {
    KeyRecipient::Device {
        account_id: account(),
        device_id: DeviceId::new(uuid(0x55)),
    }
}

fn recovery_recipient() -> KeyRecipient {
    KeyRecipient::Recovery {
        account_id: account(),
        recovery_kem_public: public_key(0xce),
    }
}

fn wrap() -> KeyWrap {
    KeyWrap {
        suite: Suite::V1,
        key_id: key_id(),
        purpose: KeyPurpose::Records,
        recipient: device_recipient(),
        sender: author(),
        space_seq: 4,
        space_head: hash(0xab),
        wrapped: WrappedKey::new(vec![0xdd; 8]),
        signature: signature(),
    }
}

fn unsigned() -> UnsignedKeyWrap {
    unsigned_of(wrap())
}

/// `space_id` and the fields before `wrapped`, under `label`.
fn expected_header(label: &str, recipient: Vec<u8>) -> Vec<u8> {
    cat(vec![
        string(label),
        uuid_bytes(0x11),
        vec![1],
        uuid_bytes(0x33),
        vec![1],
        recipient,
        author_bytes(),
        be64(4),
        vec![0xab; 32],
    ])
}

fn expected_input(recipient: Vec<u8>) -> Vec<u8> {
    cat(vec![
        expected_header("dbflux-sync/v1/key-wrap-sig", recipient),
        bytes(&[0xdd; 8]),
    ])
}

#[test]
fn signature_input_vector_for_a_device_recipient() {
    let recipient = cat(vec![vec![1], uuid_bytes(0x1a), uuid_bytes(0x55)]);
    assert_eq!(
        hex_of(&wrap().signature_input(&space()).unwrap()),
        hex_of(&expected_input(recipient))
    );
}

#[test]
fn signature_input_vector_for_the_recovery_recipient_and_records_purpose() {
    let value = KeyWrap {
        recipient: recovery_recipient(),
        purpose: KeyPurpose::Records,
        ..wrap()
    };
    let recipient = cat(vec![vec![2], uuid_bytes(0x1a), vec![0xce; 32]]);
    assert_eq!(
        hex_of(&value.signature_input(&space()).unwrap()),
        hex_of(&expected_input(recipient))
    );
}

#[test]
fn changing_any_field_changes_the_signature_input() {
    let base = wrap().signature_input(&space()).unwrap();
    assert_ne!(
        wrap().signature_input(&SpaceId::new(uuid(0x12))).unwrap(),
        base
    );

    let with_recipient = |recipient| KeyWrap {
        recipient,
        ..wrap()
    };
    let with_sender = |sender| KeyWrap { sender, ..wrap() };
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
            purpose: KeyPurpose::RecordIds,
            ..wrap()
        },
        with_recipient(recovery_recipient()),
        with_recipient(KeyRecipient::Device {
            account_id: account(),
            device_id: DeviceId::new(uuid(0x56)),
        }),
        with_recipient(KeyRecipient::Device {
            account_id: AccountId::new(uuid(0x1b)),
            device_id: DeviceId::new(uuid(0x55)),
        }),
        with_sender(Author {
            account_id: AccountId::new(uuid(0x1b)),
            ..author()
        }),
        with_sender(Author {
            device_id: DeviceId::new(uuid(0x45)),
            ..author()
        }),
        with_sender(Author {
            identity_seq: 6,
            ..author()
        }),
        with_sender(Author {
            identity_head: hash(0x9a),
            ..author()
        }),
        KeyWrap {
            space_seq: 5,
            ..wrap()
        },
        KeyWrap {
            space_head: hash(0xac),
            ..wrap()
        },
        KeyWrap {
            wrapped: WrappedKey::new(vec![0xdd; 9]),
            ..wrap()
        },
    ];

    for (index, variant) in variants.iter().enumerate() {
        assert_ne!(
            variant.signature_input(&space()).unwrap(),
            base,
            "variant {index}"
        );
    }

    let recovery = with_recipient(recovery_recipient());
    let other_recovery = with_recipient(KeyRecipient::Recovery {
        account_id: AccountId::new(uuid(0x1b)),
        recovery_kem_public: public_key(0xce),
    });
    let replaced_phrase = with_recipient(KeyRecipient::Recovery {
        account_id: account(),
        recovery_kem_public: public_key(0xcf),
    });
    assert_ne!(
        recovery.signature_input(&space()).unwrap(),
        replaced_phrase.signature_input(&space()).unwrap()
    );
    assert_ne!(
        recovery.signature_input(&space()).unwrap(),
        other_recovery.signature_input(&space()).unwrap()
    );
}

#[test]
fn the_signature_is_not_part_of_the_signature_input() {
    let other = KeyWrap {
        signature: crate::Signature::new([0x67; 64]),
        ..wrap()
    };
    assert_eq!(
        other.signature_input(&space()).unwrap(),
        wrap().signature_input(&space()).unwrap()
    );
}

#[test]
fn unsigned_form_agrees_with_the_signed_form() {
    assert_eq!(unsigned().validate(), Ok(()));
    assert_eq!(
        unsigned().signature_input(&space()).unwrap(),
        wrap().signature_input(&space()).unwrap()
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
fn sender_identity_seq_at_or_above_2_pow_53_is_rejected() {
    let value = KeyWrap {
        sender: Author {
            identity_seq: 1 << 53,
            ..author()
        },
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

#[test]
fn space_seq_is_at_least_one_and_below_2_pow_53() {
    let with = |space_seq| KeyWrap {
        space_seq,
        ..wrap()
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

const WRAP_JSON: &str = "{\"suite\":1,\"key_id\":\"33333333-3333-3333-3333-333333333333\",\"purpose\":1,\"recipient\":{\"type\":\"device\",\"account_id\":\"1a1a1a1a-1a1a-1a1a-1a1a-1a1a1a1a1a1a\",\"device_id\":\"55555555-5555-5555-5555-555555555555\"},\"sender\":{\"account_id\":\"1a1a1a1a-1a1a-1a1a-1a1a-1a1a1a1a1a1a\",\"device_id\":\"44444444-4444-4444-4444-444444444444\",\"identity_seq\":5,\"identity_head\":\"mZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZk=\"},\"space_seq\":4,\"space_head\":\"q6urq6urq6urq6urq6urq6urq6urq6urq6urq6urq6s=\",\"wrapped\":\"3d3d3d3d3d0=\",\"signature\":\"ZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZg==\"}";

#[test]
fn json_wire_shape_is_pinned() {
    assert_eq!(serde_json::to_string(&wrap()).unwrap(), WRAP_JSON);
    assert_eq!(serde_json::from_str::<KeyWrap>(WRAP_JSON).unwrap(), wrap());
}

#[test]
fn recovery_recipient_json_has_the_type_and_account() {
    let value = KeyWrap {
        recipient: recovery_recipient(),
        ..wrap()
    };
    let json = serde_json::to_string(&value).unwrap();
    assert!(
        json.contains(
            "\"recipient\":{\"type\":\"recovery\",\"account_id\":\"1a1a1a1a-1a1a-1a1a-1a1a-1a1a1a1a1a1a\",\"recovery_kem_public\":\"zs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs4=\"}"
        ),
        "{json}"
    );
    assert_eq!(serde_json::from_str::<KeyWrap>(&json).unwrap(), value);
}

#[test]
fn json_rejects_unknown_fields_recipients_and_purposes() {
    let rejected = [
        WRAP_JSON.replacen('{', "{\"x\":1,", 1),
        WRAP_JSON.replacen("\"type\":\"device\"", "\"type\":\"server\"", 1),
        WRAP_JSON.replacen("\"type\":\"device\"", "\"type\":\"recovery\"", 1),
        WRAP_JSON.replacen("\"purpose\":1", "\"purpose\":9", 1),
        WRAP_JSON.replacen("\"suite\":1", "\"suite\":2", 1),
        WRAP_JSON.replacen("\"suite\":1,", "", 1),
        WRAP_JSON.replacen("3d3d3d3d3d0=", "3d3d3d3d3d0", 1),
        WRAP_JSON.replacen("\"space_seq\":4,", "", 1),
        WRAP_JSON.replacen(
            "\"account_id\":\"1a1a1a1a-1a1a-1a1a-1a1a-1a1a1a1a1a1a\",",
            "",
            1,
        ),
        WRAP_JSON.replacen("q6urq6urq6urq6urq6urq6urq6urq6urq6urq6urq6s=", "q6ur", 1),
    ];

    for json in rejected {
        assert_ne!(json, WRAP_JSON);
        assert!(serde_json::from_str::<KeyWrap>(&json).is_err(), "{json}");
    }
}

#[test]
fn json_rejects_positional_arrays() {
    let value = wrap();
    let recipient_array = positional(vec![
        wire("device"),
        wire(&account()),
        wire(&DeviceId::new(uuid(0x55))),
    ]);
    assert!(serde_json::from_str::<KeyRecipient>(&recipient_array).is_err());
    let recovery_array = positional(vec![
        wire("recovery"),
        wire(&account()),
        wire(&public_key(0xce)),
    ]);
    assert!(serde_json::from_str::<KeyRecipient>(&recovery_array).is_err());

    let wrap_array = positional(vec![
        wire(&value.suite),
        wire(&value.key_id),
        wire(&value.purpose),
        wire(&value.recipient),
        wire(&value.sender),
        value.space_seq.to_string(),
        wire(&value.space_head),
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
    // identity_seq and space_seq exceed 2^53, so this only checks the canonical
    // bytes; the vector is never passed through validate().
    let id = |start| uuid::Uuid::from_slice(&bytes_from(start, 16)).unwrap();
    let value = KeyWrap {
        suite: Suite::V1,
        key_id: crate::KeyId::new(id(0x20)),
        purpose: KeyPurpose::Audit,
        recipient: KeyRecipient::Recovery {
            account_id: AccountId::new(id(0x60)),
            recovery_kem_public: crate::PublicKey::try_from(bytes_from(0xa0, 32).as_slice())
                .unwrap(),
        },
        sender: Author {
            account_id: AccountId::new(id(0x70)),
            device_id: DeviceId::new(id(0x30)),
            identity_seq: 0x0123_4567_89ab_cdef,
            identity_head: crate::Hash::try_from(bytes_from(0x40, 32).as_slice()).unwrap(),
        },
        space_seq: 0xfedc_ba98_7654_3210,
        space_head: crate::Hash::try_from(bytes_from(0x80, 32).as_slice()).unwrap(),
        wrapped: WrappedKey::new(vec![0xff, 0x00, 0x7f, 0x80, 0x01]),
        signature: signature(),
    };
    let expected = concat!(
        "0000001b6462666c75782d73796e632f76312f6b65792d777261702d736967",
        "000102030405060708090a0b0c0d0e0f",
        "01",
        "202122232425262728292a2b2c2d2e2f",
        "02",
        "02",
        "606162636465666768696a6b6c6d6e6f",
        "a0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebf",
        "707172737475767778797a7b7c7d7e7f",
        "303132333435363738393a3b3c3d3e3f",
        "0123456789abcdef",
        "404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f",
        "fedcba9876543210",
        "808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9f",
        "00000005ff007f8001",
    );
    let actual = value.signature_input(&SpaceId::new(id(0))).unwrap();
    assert_eq!(hex_of(&actual), expected);
}

#[test]
fn identity_head_changes_the_signature_input_and_is_part_of_the_wire_form() {
    let other = KeyWrap {
        sender: Author {
            identity_head: hash(0x9a),
            ..author()
        },
        ..wrap()
    };
    assert_ne!(
        other.signature_input(&space()).unwrap(),
        wrap().signature_input(&space()).unwrap()
    );

    let identity_head = "mZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZk=";
    let missing = WRAP_JSON.replacen(&format!(",\"identity_head\":\"{identity_head}\""), "", 1);
    let short = WRAP_JSON.replacen(identity_head, "mZmZ", 1);
    for json in [missing, short] {
        assert_ne!(json, WRAP_JSON);
        assert!(serde_json::from_str::<KeyWrap>(&json).is_err(), "{json}");
    }
}

#[test]
fn sender_identity_seq_must_be_at_least_one() {
    let with = |identity_seq| KeyWrap {
        sender: Author {
            identity_seq,
            ..author()
        },
        ..wrap()
    };
    for identity_seq in [1, 2] {
        assert_eq!(with(identity_seq).validate(), Ok(()), "{identity_seq}");
    }
    assert_eq!(with(0).validate(), Err(Error::IdentitySeqZero));
    assert_eq!(unsigned_of(with(0)).validate(), Err(Error::IdentitySeqZero));
}

fn unsigned_of(value: KeyWrap) -> UnsignedKeyWrap {
    UnsignedKeyWrap {
        suite: value.suite,
        key_id: value.key_id,
        purpose: value.purpose,
        recipient: value.recipient,
        sender: value.sender,
        space_seq: value.space_seq,
        space_head: value.space_head,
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

fn unsealed_of(value: KeyWrap) -> UnsealedKeyWrap {
    UnsealedKeyWrap {
        suite: value.suite,
        key_id: value.key_id,
        purpose: value.purpose,
        recipient: value.recipient,
        sender: value.sender,
        space_seq: value.space_seq,
        space_head: value.space_head,
    }
}

#[test]
fn the_hpke_info_is_the_fields_before_wrapped() {
    let recipient = cat(vec![vec![1], uuid_bytes(0x1a), uuid_bytes(0x55)]);
    let expected = expected_header("dbflux-sync/v1/key-wrap-info", recipient);
    let before = unsealed_of(wrap());

    assert_eq!(
        hex_of(&before.hpke_info(&space()).unwrap()),
        hex_of(&expected)
    );
    assert_eq!(
        hex_of(&wrap().hpke_info(&space()).unwrap()),
        hex_of(&expected)
    );
    assert_eq!(
        before.with_wrapped(WrappedKey::new(vec![0xdd; 8])),
        unsigned()
    );
}

#[test]
fn the_hpke_info_vector_for_the_recovery_recipient() {
    let value = KeyWrap {
        recipient: recovery_recipient(),
        ..wrap()
    };
    let recipient = cat(vec![vec![2], uuid_bytes(0x1a), vec![0xce; 32]]);

    assert_eq!(
        hex_of(&value.hpke_info(&space()).unwrap()),
        hex_of(&expected_header("dbflux-sync/v1/key-wrap-info", recipient))
    );
}
