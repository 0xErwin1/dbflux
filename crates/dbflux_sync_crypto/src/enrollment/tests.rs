use dbflux_sync_protocol::{
    AccountId, Ciphertext, DeviceEntry, DeviceId, DeviceName, DeviceRole, DeviceSystem,
    EnrollmentCode, EnrollmentKind, EnrollmentReply, EnrollmentRequest, Hash, Head, Nonce,
    PublicKey, RequestId, SealedEnrollment, SpaceHeads, SpaceId, Suite,
};
use uuid::Uuid;

use super::{EnrollmentKeys, generate_enrollment_code, generate_enrollment_code_with};
use crate::{aead, error::Error, random::tests::Script};

// The code is the bytes 0 to 15. Computed with Python's `hmac`, `hashlib` and
// `uuid`: HKDF-SHA256 with an empty salt and the label as info.
const REQUEST_ID: &str = "5c740a3f-e5d6-80a1-9d31-580b3c937e80";
const REQUEST_KEY: &str = "1bac6fcb7621c210f21959a14e16c4fb986a8f156031b14519ec31beb7f21d5a";
const REPLY_KEY: &str = "0a55ba83bbea2af0c912a24df602e7276fcb7667a71cc8a35acfdbc2d7a5a870";

fn keys() -> EnrollmentKeys {
    let code = EnrollmentCode::from_bytes(std::array::from_fn(|index| index as u8));
    EnrollmentKeys::from_code(&code).unwrap()
}

fn other_keys() -> EnrollmentKeys {
    EnrollmentKeys::from_code(&EnrollmentCode::from_bytes([9; 16])).unwrap()
}

fn uuid(byte: u8) -> Uuid {
    Uuid::from_bytes([byte; 16])
}

fn request(name: &str) -> EnrollmentRequest {
    EnrollmentRequest {
        device: DeviceEntry {
            device_id: DeviceId::new(uuid(2)),
            sign_public: PublicKey::new([3; 32]),
            kem_public: PublicKey::new([4; 32]),
            role: DeviceRole::Full,
        },
        name: DeviceName::new(name).unwrap(),
        system: DeviceSystem::Linux,
    }
}

fn head(seq: u64) -> Head {
    Head {
        seq,
        hash: Hash::new([5; 32]),
    }
}

fn reply(spaces: u128) -> EnrollmentReply {
    EnrollmentReply {
        account_id: AccountId::new(uuid(0xaa)),
        identity_head: head(2),
        spaces: (0..spaces)
            .map(|index| SpaceHeads {
                space_id: SpaceId::new(Uuid::from_u128(index)),
                space_head: head((1 << 53) - 1),
                feed_head: head((1 << 53) - 1),
            })
            .collect(),
    }
}

fn flip(sealed: &SealedEnrollment, position: usize) -> SealedEnrollment {
    let mut bytes = sealed.ciphertext.as_bytes().to_vec();
    bytes[position] ^= 1;
    SealedEnrollment {
        ciphertext: Ciphertext::new(bytes),
        ..sealed.clone()
    }
}

/// A message around any plaintext, as a holder of the code could make one.
fn forge(kind: EnrollmentKind, plaintext: &[u8]) -> SealedEnrollment {
    let keys = keys();
    let key = match kind {
        EnrollmentKind::Request => &keys.request_key,
        EnrollmentKind::Reply => &keys.reply_key,
    };
    let nonce = Nonce::new([8; 24]);
    let associated_data = kind.associated_data(Suite::V1, &keys.request_id()).unwrap();
    let mut buffer = plaintext.to_vec();
    aead::seal(key, &nonce, &associated_data, &mut buffer).unwrap();

    SealedEnrollment {
        suite: Suite::V1,
        request_id: keys.request_id(),
        nonce,
        ciphertext: Ciphertext::new(buffer),
    }
}

fn padded(json: &str) -> Vec<u8> {
    let mut bytes = u32::try_from(json.len()).unwrap().to_be_bytes().to_vec();
    bytes.extend(json.as_bytes());
    bytes.resize(512, 0);
    bytes
}

fn request_json(name: &str) -> String {
    format!(
        r#"{{"device":{{"device_id":"02020202-0202-0202-0202-020202020202","sign_public":"AwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwM=","kem_public":"BAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQ=","role":1}},"name":"{name}","system":"linux"}}"#
    )
}

#[test]
fn a_code_gives_the_request_id_and_both_keys() {
    let keys = keys();

    assert_eq!(keys.request_id().to_string(), REQUEST_ID);
    assert_eq!(hex::encode(keys.request_key.expose()), REQUEST_KEY);
    assert_eq!(hex::encode(keys.reply_key.expose()), REPLY_KEY);
}

#[test]
fn a_generated_code_is_16_drawn_bytes() {
    let drawn: Vec<u8> = (1..=16).collect();
    let code = generate_enrollment_code_with(&mut Script::new(drawn.clone())).unwrap();
    assert_eq!(code.as_bytes().to_vec(), drawn);

    let first = generate_enrollment_code().unwrap();
    let second = generate_enrollment_code().unwrap();
    assert_ne!(first.as_bytes(), second.as_bytes());

    let failed = generate_enrollment_code_with(&mut Script::new(vec![1; 15]));
    assert_eq!(failed.err(), Some(Error::Randomness));
}

#[test]
fn a_request_and_a_reply_are_opened_as_sealed() {
    let request = request("Laptop");
    let sealed = keys().seal_request(&request).unwrap();

    assert_eq!(sealed.request_id, keys().request_id());
    assert_eq!(keys().open_request(&sealed), Ok(request));

    let reply = reply(2);
    let sealed = keys().seal_reply(&reply).unwrap();

    assert_eq!(sealed.request_id, keys().request_id());
    assert_eq!(keys().open_reply(&sealed), Ok(reply));
}

#[test]
fn every_request_has_one_size_and_compact_json() {
    let longest = "\"".repeat(64);

    for name in ["a", "Laptop <w\u{e9}>", longest.as_str()] {
        let sealed = keys().seal_request(&request(name)).unwrap();

        assert_eq!(sealed.ciphertext.len(), 528);
        assert_eq!(sealed.validate(EnrollmentKind::Request), Ok(()));
    }

    let keys = keys();
    let sealed = keys.seal_request(&request("<w\\\u{e9}>")).unwrap();
    let associated_data = sealed.associated_data(EnrollmentKind::Request).unwrap();
    let opened = aead::open(
        &keys.request_key,
        &sealed.nonce,
        &associated_data,
        sealed.ciphertext.as_bytes(),
    )
    .unwrap();

    assert_eq!(opened.as_slice(), padded(&request_json("<w\\\\\u{e9}>")));
}

#[test]
fn a_reply_of_256_spaces_is_sealed() {
    let reply = reply(256);
    let sealed = keys().seal_reply(&reply).unwrap();

    assert_eq!(sealed.validate(EnrollmentKind::Reply), Ok(()));
    assert_eq!(keys().open_reply(&sealed), Ok(reply));
}

#[test]
fn a_nonce_is_never_reused_between_seals() {
    let first = keys().seal_request(&request("a")).unwrap();
    let second = keys().seal_request(&request("a")).unwrap();

    assert_ne!(first.nonce, second.nonce);
}

#[test]
fn another_code_or_another_request_id_is_refused() {
    let sealed = keys().seal_request(&request("Laptop")).unwrap();

    assert_eq!(
        other_keys().open_request(&sealed),
        Err(Error::RequestIdMismatch)
    );

    let mut relabelled = sealed.clone();
    relabelled.request_id = other_keys().request_id();
    assert_eq!(
        other_keys().open_request(&relabelled),
        Err(Error::Decryption)
    );
    assert_eq!(
        keys().open_request(&relabelled),
        Err(Error::RequestIdMismatch)
    );

    relabelled.request_id = RequestId::new(uuid(1));
    assert_eq!(
        keys().open_request(&relabelled),
        Err(Error::RequestIdMismatch)
    );
}

#[test]
fn a_change_of_a_message_is_a_failed_decryption() {
    let sealed = keys().seal_request(&request("Laptop")).unwrap();
    let mut nonce_changed = sealed.clone();
    nonce_changed.nonce = Nonce::new([0; 24]);

    for changed in [nonce_changed, flip(&sealed, 0), flip(&sealed, 527)] {
        assert_eq!(keys().open_request(&changed), Err(Error::Decryption));
    }

    let sealed = keys().seal_reply(&reply(1)).unwrap();
    let last = sealed.ciphertext.len() - 1;

    for changed in [flip(&sealed, 0), flip(&sealed, last)] {
        assert_eq!(keys().open_reply(&changed), Err(Error::Decryption));
    }
}

#[test]
fn a_request_cannot_be_returned_as_the_reply() {
    let request = keys().seal_request(&request("Laptop")).unwrap();

    assert_eq!(keys().open_reply(&request), Err(Error::Decryption));
}

#[test]
fn a_message_of_a_wrong_length_is_refused_before_it_is_opened() {
    let sealed = keys().seal_request(&request("Laptop")).unwrap();

    for length in [0, 527, 529] {
        let mut bytes = sealed.ciphertext.as_bytes().to_vec();
        bytes.resize(length, 0);
        let changed = SealedEnrollment {
            ciphertext: Ciphertext::new(bytes),
            ..sealed.clone()
        };

        assert!(matches!(
            keys().open_request(&changed),
            Err(Error::Protocol(_))
        ));
    }

    for length in [16, 64 * 1024 + 1] {
        let changed = SealedEnrollment {
            ciphertext: Ciphertext::new(vec![0; length]),
            ..sealed.clone()
        };

        assert!(matches!(
            keys().open_reply(&changed),
            Err(Error::Protocol(_))
        ));
    }
}

#[test]
fn the_padding_and_length_of_a_request_are_checked() {
    let good = padded(&request_json("a"));
    assert!(
        keys()
            .open_request(&forge(EnrollmentKind::Request, &good))
            .is_ok()
    );

    let mut dirty = good.clone();
    dirty[511] = 1;
    let mut long = good;
    long[..4].copy_from_slice(&600u32.to_be_bytes());

    for plaintext in [dirty, long] {
        let sealed = forge(EnrollmentKind::Request, &plaintext);

        assert_eq!(keys().open_request(&sealed), Err(Error::EnrollmentMessage));
    }
}

#[test]
fn a_request_that_breaks_a_rule_is_refused() {
    let json = request_json("a");

    for bad in [
        "not json".to_owned(),
        json.replace(r#""system":"linux""#, r#""system":"beos""#),
        json.replace(r#""name":"a""#, r#""name":" a""#),
        json.replace(r#""role":1"#, r#""role":1,"x":1"#),
        json.replace(r#""role":1"#, r#""role":2"#),
        format!("{json}{{}}"),
    ] {
        let sealed = forge(EnrollmentKind::Request, &padded(&bad));

        assert_eq!(
            keys().open_request(&sealed),
            Err(Error::EnrollmentMessage),
            "{bad}"
        );
    }
}

#[test]
fn a_reply_that_breaks_a_rule_is_neither_sealed_nor_opened() {
    let mut repeated = reply(1);
    repeated.spaces.push(repeated.spaces[0].clone());
    let mut empty_chain = reply(0);
    empty_chain.identity_head = Head {
        seq: 0,
        hash: Hash::ZERO,
    };

    for bad in [repeated, empty_chain, reply(257)] {
        assert_eq!(
            keys().seal_reply(&bad).err(),
            Some(Error::EnrollmentMessage)
        );

        let json = serde_json::to_vec(&bad).unwrap();
        let sealed = forge(EnrollmentKind::Reply, &json);
        assert_eq!(keys().open_reply(&sealed), Err(Error::EnrollmentMessage));
    }
}

#[test]
fn debug_shows_nothing() {
    assert_eq!(format!("{:?}", keys()), "EnrollmentKeys(redacted)");
}
