#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use super::{
    EnrollmentCode, EnrollmentKind, EnrollmentReply, EnrollmentRequest, SealedEnrollment,
    SpaceHeads, request_id_info,
};
use crate::{
    Ciphertext, DeviceEntry, DeviceRole, Error, Hash, Head, RequestId, SpaceId, Suite,
    test_support::{
        account, cat, device, hash, hex_of, nonce, positional, public_key, space, string, uuid,
        uuid_bytes, wire,
    },
};

/// Code vectors assembled from the alphabet: 128 bits, then two zero bits.
const VECTORS: [([u8; 16], &str); 3] = [
    ([0; 16], "00000000000000000000000000"),
    // 25 groups of five ones, then 111 and the two zero bits: 28 is W.
    ([0xff; 16], "ZZZZZZZZZZZZZZZZZZZZZZZZZW"),
    // The values 0 to 24, then 110 and the two zero bits: 24 is R.
    (
        [
            0x00, 0x44, 0x32, 0x14, 0xc7, 0x42, 0x54, 0xb6, 0x35, 0xcf, 0x84, 0x65, 0x3a, 0x56,
            0xd7, 0xc6,
        ],
        "0123456789ABCDEFGHJKMNPQRR",
    ),
];

fn parsed(text: &str) -> Result<[u8; 16], Error> {
    EnrollmentCode::parse(text).map(|code| *code.as_bytes())
}

#[test]
fn code_vectors_format_and_parse() {
    for (bytes, text) in VECTORS {
        assert_eq!(EnrollmentCode::from_bytes(bytes).to_code_string(), text);
        assert_eq!(parsed(text), Ok(bytes), "{text}");
    }
}

#[test]
fn a_reader_ignores_hyphens_spaces_and_case() {
    let (bytes, _) = VECTORS[2];

    for text in [
        "0123456789abcdefghjkmnpqrr",
        "01234-56789-ABCDE-FGHJK-MNPQR-R",
        " 0123 4567 89ab CDEF ghjk MNPQ rr ",
        "--0123456789ABCDEFGHJKMNPQRR--",
    ] {
        assert_eq!(parsed(text), Ok(bytes), "{text}");
    }
}

#[test]
fn a_reader_reads_o_as_0_and_i_and_l_as_1() {
    let (bytes, _) = VECTORS[2];

    for text in [
        "O123456789ABCDEFGHJKMNPQRR",
        "oI23456789ABCDEFGHJKMNPQRR",
        "0i23456789ABCDEFGHJKMNPQRR",
        "0L23456789ABCDEFGHJKMNPQRR",
        "0l23456789ABCDEFGHJKMNPQRR",
    ] {
        assert_eq!(parsed(text), Ok(bytes), "{text}");
    }
}

#[test]
fn a_code_with_another_character_is_rejected() {
    for character in ['U', 'u', '_', '*', '=', '\t', '\n', 'é', '\u{2013}'] {
        let text = format!("{character}123456789ABCDEFGHJKMNPQRR");
        assert_eq!(
            parsed(&text),
            Err(Error::EnrollmentCodeCharacter),
            "{character:?}"
        );
    }
}

#[test]
fn a_code_has_26_characters() {
    for len in [0, 25, 27, 52] {
        assert_eq!(
            parsed(&"0".repeat(len)),
            Err(Error::EnrollmentCodeLength { len })
        );
    }
}

#[test]
fn a_code_whose_last_two_bits_are_not_zero_is_rejected() {
    const ALPHABET: &str = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";

    for (value, last) in ALPHABET.chars().enumerate() {
        let text = format!("{}{last}", "0".repeat(25));
        let expected = if value % 4 == 0 {
            let mut bytes = [0; 16];
            bytes[15] = u8::try_from(value >> 2).unwrap();
            Ok(bytes)
        } else {
            Err(Error::EnrollmentCodeTrailingBits)
        };

        assert_eq!(parsed(&text), expected, "{text}");
    }
}

#[test]
fn debug_never_prints_the_code() {
    for (bytes, _) in VECTORS {
        let debug = format!("{:?}", EnrollmentCode::from_bytes(bytes));
        assert_eq!(debug, "EnrollmentCode(redacted)");
    }
}

#[test]
fn derivation_info_is_the_label_alone() {
    assert_eq!(
        request_id_info().unwrap(),
        string("dbflux-sync/v1/enroll-id")
    );
    assert_eq!(
        EnrollmentKind::Request.key_info().unwrap(),
        string("dbflux-sync/v1/enroll-request")
    );
    assert_eq!(
        EnrollmentKind::Reply.key_info().unwrap(),
        string("dbflux-sync/v1/enroll-reply")
    );
    assert_eq!(
        hex_of(&request_id_info().unwrap()),
        "000000186462666c75782d73796e632f76312f656e726f6c6c2d6964"
    );
}

fn request_id() -> RequestId {
    RequestId::new(uuid(0x22))
}

fn sealed(len: usize) -> SealedEnrollment {
    SealedEnrollment {
        suite: Suite::V1,
        request_id: request_id(),
        nonce: nonce(),
        ciphertext: Ciphertext::new(vec![0xab; len]),
    }
}

#[test]
fn associated_data_vectors() {
    let cases = [
        (EnrollmentKind::Request, "dbflux-sync/v1/enroll-request"),
        (EnrollmentKind::Reply, "dbflux-sync/v1/enroll-reply"),
    ];

    for (kind, label) in cases {
        let expected = cat(vec![string(label), vec![1], uuid_bytes(0x22)]);
        assert_eq!(
            hex_of(&sealed(17).associated_data(kind).unwrap()),
            hex_of(&expected)
        );
        assert_eq!(
            kind.associated_data(Suite::V1, &request_id()).unwrap(),
            expected
        );
    }
}

const KINDS: [EnrollmentKind; 2] = [EnrollmentKind::Request, EnrollmentKind::Reply];

#[test]
fn a_sealed_ciphertext_holds_more_than_the_tag() {
    for kind in KINDS {
        for len in [0, 15, 16] {
            assert_eq!(
                sealed(len).validate(kind),
                Err(Error::EnrollmentCiphertextTooShort { len })
            );
        }
        assert_eq!(sealed(17).validate(kind), Ok(()));
    }
}

#[test]
fn the_ciphertext_limit_depends_on_the_kind() {
    let cases = [
        (EnrollmentKind::Request, 1024),
        (EnrollmentKind::Reply, 65_536),
    ];

    for (kind, limit) in cases {
        assert_eq!(sealed(limit).validate(kind), Ok(()));
        assert_eq!(
            sealed(limit + 1).validate(kind),
            Err(Error::CiphertextTooLarge {
                len: limit + 1,
                limit
            })
        );
    }
}

fn head(seq: u64, byte: u8) -> Head {
    Head {
        seq,
        hash: hash(byte),
    }
}

fn empty_head() -> Head {
    Head {
        seq: 0,
        hash: Hash::ZERO,
    }
}

fn space_heads() -> SpaceHeads {
    SpaceHeads {
        space_id: space(),
        space_head: head(3, 0x71),
        feed_head: empty_head(),
    }
}

fn reply(spaces: Vec<SpaceHeads>) -> EnrollmentReply {
    EnrollmentReply {
        account_id: account(),
        identity_head: head(2, 0x99),
        spaces,
    }
}

fn many_spaces(count: u128) -> Vec<SpaceHeads> {
    (0..count)
        .map(|index| SpaceHeads {
            space_id: SpaceId::new(uuid::Uuid::from_u128(index)),
            ..space_heads()
        })
        .collect()
}

/// Both validators apply the same rules to a space entry.
fn assert_space_heads(value: SpaceHeads, expected: Result<(), Error>) {
    assert_eq!(value.validate(), expected);
    assert_eq!(reply(vec![value]).validate(), expected);
}

#[test]
fn a_space_head_has_a_seq_of_at_least_1() {
    let value = SpaceHeads {
        space_head: empty_head(),
        ..space_heads()
    };
    assert_space_heads(
        value,
        Err(Error::HeadSeqZero {
            field: "space_head",
        }),
    );
}

#[test]
fn a_feed_head_may_be_empty_only_with_a_zero_hash() {
    assert_space_heads(space_heads(), Ok(()));
    let value = SpaceHeads {
        feed_head: head(0, 1),
        ..space_heads()
    };
    assert_space_heads(value, Err(Error::EmptyFeedHeadHashNotZero));
}

#[test]
fn head_seqs_stay_below_2_to_53() {
    let limit = 1_u64 << 53;
    let out_of_range = Err(Error::IntegerOutOfRange {
        field: "seq",
        value: limit,
    });
    let at = |seq| head(seq, 0x71);

    for (seq, expected) in [(limit - 1, Ok(())), (limit, out_of_range)] {
        let space = SpaceHeads {
            space_head: at(seq),
            ..space_heads()
        };
        assert_space_heads(space, expected.clone());

        let feed = SpaceHeads {
            feed_head: at(seq),
            ..space_heads()
        };
        assert_space_heads(feed, expected.clone());

        let identity = EnrollmentReply {
            identity_head: at(seq),
            ..reply(vec![])
        };
        assert_eq!(identity.validate(), expected);
    }
}

#[test]
fn an_identity_head_has_a_seq_of_at_least_1() {
    let value = EnrollmentReply {
        identity_head: empty_head(),
        ..reply(vec![])
    };
    assert_eq!(
        value.validate(),
        Err(Error::HeadSeqZero {
            field: "identity_head"
        })
    );
}

#[test]
fn a_reply_names_at_most_256_spaces() {
    assert_eq!(reply(vec![]).validate(), Ok(()));
    assert_eq!(reply(many_spaces(256)).validate(), Ok(()));
    assert_eq!(
        reply(many_spaces(257)).validate(),
        Err(Error::TooManySpaces {
            count: 257,
            limit: 256
        })
    );
}

#[test]
fn a_reply_names_each_space_once() {
    let again = SpaceHeads {
        space_head: head(4, 0x72),
        ..space_heads()
    };
    assert_eq!(
        reply(vec![space_heads(), again]).validate(),
        Err(Error::DuplicateSpaceHeads {
            space_id: uuid(0x11)
        })
    );
}

/// Parses the pinned form and rejects the positional, unknown, repeated and
/// missing-field forms of it.
fn assert_strict<T>(value: &T, fields: &[(&str, String)])
where
    T: serde::Serialize + serde::de::DeserializeOwned + PartialEq + std::fmt::Debug,
{
    let object = |fields: &[(&str, String)]| {
        let body: Vec<String> = fields
            .iter()
            .map(|(name, json)| format!(r#""{name}":{json}"#))
            .collect();
        format!("{{{}}}", body.join(","))
    };
    let good = object(fields);

    assert_eq!(wire(value), good);
    assert_eq!(&serde_json::from_str::<T>(&good).unwrap(), value);

    let mut bad = vec![
        positional(fields.iter().map(|(_, json)| json.clone()).collect()),
        object(&[fields, &[("extra", "1".to_owned())]].concat()),
        object(&[fields, &fields[..1]].concat()),
    ];
    for index in 0..fields.len() {
        let mut missing = fields.to_vec();
        missing.remove(index);
        bad.push(object(&missing));
    }

    for text in bad {
        assert!(serde_json::from_str::<T>(&text).is_err(), "{text}");
    }
}

fn zero_base64() -> String {
    format!("{}=", "A".repeat(43))
}

fn head_json(seq: u64, hash: &str) -> String {
    format!(r#"{{"seq":{seq},"hash":"{hash}"}}"#)
}

const REQUEST_ID_JSON: &str = r#""22222222-2222-2222-2222-222222222222""#;
const SPACE_ID_JSON: &str = r#""11111111-1111-1111-1111-111111111111""#;

#[test]
fn sealed_enrollment_json_is_pinned_and_strict() {
    assert_strict(
        &sealed(3),
        &[
            ("suite", "1".to_owned()),
            ("request_id", REQUEST_ID_JSON.to_owned()),
            ("nonce", format!(r#""{}""#, "VVVV".repeat(8))),
            ("ciphertext", r#""q6ur""#.to_owned()),
        ],
    );
}

#[test]
fn request_json_is_pinned_and_strict() {
    let value = EnrollmentRequest {
        device: DeviceEntry {
            device_id: device(),
            sign_public: public_key(0),
            kem_public: public_key(0),
            role: DeviceRole::Full,
        },
    };
    let entry = format!(
        r#"{{"device_id":"44444444-4444-4444-4444-444444444444","sign_public":"{key}","kem_public":"{key}","role":1}}"#,
        key = zero_base64()
    );

    assert_strict(&value, &[("device", entry)]);
}

#[test]
fn reply_and_space_heads_json_are_pinned_and_strict() {
    let zero = zero_base64();
    let space = SpaceHeads {
        space_id: space(),
        space_head: Head {
            seq: 3,
            hash: Hash::ZERO,
        },
        feed_head: empty_head(),
    };
    let space_fields = [
        ("space_id", SPACE_ID_JSON.to_owned()),
        ("space_head", head_json(3, &zero)),
        ("feed_head", head_json(0, &zero)),
    ];
    assert_strict(&space, &space_fields);

    let value = EnrollmentReply {
        account_id: account(),
        identity_head: Head {
            seq: 2,
            hash: Hash::ZERO,
        },
        spaces: vec![space],
    };
    let spaces = format!(
        r#"[{{"space_id":{SPACE_ID_JSON},"space_head":{},"feed_head":{}}}]"#,
        head_json(3, &zero),
        head_json(0, &zero)
    );
    assert_strict(
        &value,
        &[
            (
                "account_id",
                r#""1a1a1a1a-1a1a-1a1a-1a1a-1a1a1a1a1a1a""#.to_owned(),
            ),
            ("identity_head", head_json(2, &zero)),
            ("spaces", spaces),
        ],
    );
}
