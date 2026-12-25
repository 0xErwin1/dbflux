#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use super::{
    DeviceName, DeviceSystem, EnrollmentCode, EnrollmentKind, EnrollmentReply, EnrollmentRequest,
    SealedEnrollment, SpaceHeads, request_id_info,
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
        assert_eq!(
            EnrollmentCode::from_bytes(bytes).to_code_string().as_str(),
            text
        );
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

#[test]
fn a_sealed_reply_holds_more_than_the_tag_and_at_most_64_kib() {
    let kind = EnrollmentKind::Reply;

    for len in [0, 15, 16] {
        assert_eq!(
            sealed(len).validate(kind),
            Err(Error::EnrollmentCiphertextTooShort { len })
        );
    }

    assert_eq!(sealed(17).validate(kind), Ok(()));
    assert_eq!(sealed(65_536).validate(kind), Ok(()));
    assert_eq!(
        sealed(65_537).validate(kind),
        Err(Error::CiphertextTooLarge {
            len: 65_537,
            limit: 65_536
        })
    );
}

/// One size for every request, so the server learns nothing about the name.
#[test]
fn a_sealed_request_has_one_size() {
    let kind = EnrollmentKind::Request;
    assert_eq!(sealed(528).validate(kind), Ok(()));

    for actual in [0, 16, 17, 272, 527, 529, 784, 1024] {
        assert_eq!(
            sealed(actual).validate(kind),
            Err(Error::WrongLength {
                what: "enrollment request ciphertext",
                expected: 528,
                actual,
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

fn request(name: &str, system: DeviceSystem) -> EnrollmentRequest {
    EnrollmentRequest {
        device: DeviceEntry {
            device_id: device(),
            sign_public: public_key(0),
            kem_public: public_key(0),
            role: DeviceRole::Full,
        },
        name: DeviceName::new(name).unwrap(),
        system,
    }
}

#[test]
fn request_json_is_pinned_and_strict() {
    let entry = format!(
        r#"{{"device_id":"44444444-4444-4444-4444-444444444444","sign_public":"{key}","kem_public":"{key}","role":1}}"#,
        key = zero_base64()
    );

    assert_strict(
        &request("thinkpad", DeviceSystem::Linux),
        &[
            ("device", entry),
            ("name", r#""thinkpad""#.to_owned()),
            ("system", r#""linux""#.to_owned()),
        ],
    );
}

/// The longest request a sender writes, with every character of the name
/// escaped, fits the padded plaintext after its 4-byte length.
#[test]
fn the_longest_request_fits_its_padded_plaintext() {
    for character in ["\"", "\\"] {
        let json = wire(&request(&character.repeat(64), DeviceSystem::Windows));
        assert!(json.contains(&format!("\\{character}").repeat(64)));
        assert!(4 + json.len() <= 528 - 16, "{}", json.len());
    }
}

#[test]
fn a_device_name_is_1_to_64_bytes() {
    for name in ["a", &"a".repeat(64), &"\u{e9}".repeat(32)] {
        assert_eq!(DeviceName::new(name).unwrap().as_str(), name);
    }

    for (name, len) in [("", 0), (&*"a".repeat(65), 65), (&*"\u{e9}".repeat(33), 66)] {
        assert_eq!(
            DeviceName::new(name),
            Err(Error::DeviceNameLength { len, limit: 64 })
        );
    }
}

/// The name is shown where a person approves the device, so it cannot hide,
/// reorder or break the text around it.
#[test]
fn a_device_name_holds_only_visible_characters() {
    for name in [
        "Ana's MacBook (2)",
        "port\u{e1}til",
        "\u{5de5}\u{4f5c}",
        "\u{1f4bb}",
    ] {
        assert_eq!(DeviceName::new(name).unwrap().as_str(), name);
    }

    let rejected = [
        '\0',
        '\t',
        '\n',
        '\r',
        '\u{1b}',
        '\u{7f}',
        '\u{85}',
        '\u{ad}',
        '\u{61c}',
        '\u{180e}',
        '\u{200b}',
        '\u{200d}',
        '\u{200f}',
        '\u{2028}',
        '\u{2029}',
        '\u{202a}',
        '\u{202e}',
        '\u{2060}',
        '\u{2066}',
        '\u{2069}',
        '\u{206f}',
        '\u{feff}',
        '\u{fff9}',
        '\u{fffb}',
        '\u{e0001}',
        '\u{e007f}',
    ];

    for character in rejected {
        assert_eq!(
            DeviceName::new(format!("a{character}b")),
            Err(Error::DeviceNameCharacter),
            "{character:?}"
        );
    }
}

#[test]
fn a_device_name_has_no_space_at_its_ends() {
    assert!(DeviceName::new("a b").is_ok());

    for name in [" ", " a", "a ", "\u{a0}a", "a\u{3000}"] {
        assert_eq!(
            DeviceName::new(name),
            Err(Error::DeviceNameOuterSpace),
            "{name:?}"
        );
    }
}

#[test]
fn a_device_name_is_checked_when_it_is_read() {
    assert_eq!(
        serde_json::from_str::<DeviceName>(r#""desk-pc""#).unwrap(),
        DeviceName::new("desk-pc").unwrap()
    );

    for text in [r#""""#, r#""a\u202eb""#, r#"" a""#, "1", "null"] {
        assert!(serde_json::from_str::<DeviceName>(text).is_err(), "{text}");
    }
}

#[test]
fn a_device_system_is_one_of_four_words() {
    let cases = [
        (DeviceSystem::Linux, r#""linux""#),
        (DeviceSystem::Macos, r#""macos""#),
        (DeviceSystem::Windows, r#""windows""#),
        (DeviceSystem::Other, r#""other""#),
    ];

    for (system, json) in cases {
        assert_eq!(wire(&system), json);
        assert_eq!(serde_json::from_str::<DeviceSystem>(json).unwrap(), system);
    }

    for text in [
        r#""Linux""#,
        r#""""#,
        r#""freebsd""#,
        r#"{"linux":null}"#,
        "0",
    ] {
        assert!(
            serde_json::from_str::<DeviceSystem>(text).is_err(),
            "{text}"
        );
    }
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

#[test]
fn a_code_has_something_to_do_when_it_is_dropped() {
    assert!(std::mem::needs_drop::<EnrollmentCode>());
}

// The inputs of the README vectors of the check codes.
#[test]
fn the_check_inputs_are_those_of_the_readme() {
    let run = |start: u8| std::array::from_fn(|index| start + index as u8);
    let device = crate::DeviceEntry {
        device_id: crate::DeviceId::new(uuid::Uuid::from_bytes([0x22; 16])),
        sign_public: crate::PublicKey::new(run(0)),
        kem_public: crate::PublicKey::new(run(32)),
        role: crate::DeviceRole::Full,
    };
    let reply = crate::EnrollmentReply {
        account_id: crate::AccountId::new(uuid::Uuid::from_bytes([0x11; 16])),
        identity_head: crate::Head {
            seq: 3,
            hash: crate::Hash::new(run(64)),
        },
        // Listed against the order the input takes them in.
        spaces: [(0x33, 1, 160, 0), (0x22, 3, 96, 5)]
            .map(|(id, space_seq, space_hash, feed_seq)| crate::SpaceHeads {
                space_id: crate::SpaceId::new(uuid::Uuid::from_bytes([id; 16])),
                space_head: crate::Head {
                    seq: space_seq,
                    hash: crate::Hash::new(run(space_hash)),
                },
                feed_head: crate::Head {
                    seq: feed_seq,
                    hash: if feed_seq == 0 {
                        crate::Hash::ZERO
                    } else {
                        crate::Hash::new(run(128))
                    },
                },
            })
            .to_vec(),
    };

    assert_eq!(
        hex::encode(device.check_input().unwrap()),
        "0000001b6462666c75782d73796e632f76312f636865636b2d646576696365\
         22222222222222222222222222222222\
         000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\
         202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\
         01"
    );
    assert_eq!(
        hex::encode(reply.check_input().unwrap()),
        "0000001c6462666c75782d73796e632f76312f636865636b2d6163636f756e74\
         11111111111111111111111111111111\
         0000000000000003\
         404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f\
         00000002\
         22222222222222222222222222222222\
         0000000000000003\
         606162636465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f\
         0000000000000005\
         808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9f\
         33333333333333333333333333333333\
         0000000000000001\
         a0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebf\
         0000000000000000\
         0000000000000000000000000000000000000000000000000000000000000000"
    );
}

// The first 80 bits of the SHA-256 of the device vector.
#[test]
fn a_check_code_is_its_80_bits_in_16_characters() {
    let prefix = [0x80, 0x36, 0xb4, 0x8e, 0x2c, 0xb4, 0x3e, 0x34, 0xae, 0xcf];

    assert_eq!(super::check_code_text(&prefix), "G0VB93HCPGZ39BPF");
}
