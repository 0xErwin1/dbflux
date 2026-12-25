use dbflux_sync_protocol::{
    AccountId, Ciphertext, CollectionName, DeviceId, KeyId, LocalId, Nonce, RecordEnvelope,
    RecordHeader, RecordId, Signature, SpaceId, Suite,
};
use uuid::Uuid;

use super::{OpenedRecord, RecordCipher, RecordDraft};
use crate::{
    aead,
    error::Error,
    random::tests::Script,
    space_key::{RecordIdsKey, RecordsKey},
    wiped::Wiped,
};

const MAX_CIPHERTEXT: usize = 1024 * 1024;
/// The largest multiple of 256 that fits the limit with its tag.
const MAX_PADDED: usize = 4095 * 256;

fn uuid(byte: u8) -> Uuid {
    Uuid::from_bytes([byte; 16])
}

fn space_id(byte: u8) -> SpaceId {
    SpaceId::new(uuid(byte))
}

fn secret_bytes(byte: u8) -> Wiped<32> {
    let mut bytes = Wiped::zeroed();
    *bytes.expose_mut() = [byte; 32];
    bytes
}

fn cipher_of(space: u8, key_id: u8, key: u8) -> RecordCipher {
    let records = RecordsKey::from_parts(KeyId::new(uuid(key_id)), secret_bytes(key));
    let ids = RecordIdsKey::from_parts(KeyId::new(uuid(0x44)), secret_bytes(0x55));

    RecordCipher::new(space_id(space), &records, &ids).unwrap()
}

fn cipher() -> RecordCipher {
    cipher_of(0x11, 0x33, 0x66)
}

fn header() -> RecordHeader {
    RecordHeader {
        collection: CollectionName::new("secret").unwrap(),
        local_id: LocalId::new("database-password").unwrap(),
        format: 2,
    }
}

const HEADER_JSON: &str = r#"{"collection":"secret","local_id":"database-password","format":2}"#;

fn draft<'a>(header: &'a RecordHeader, body: &'a [u8], deleted: bool) -> RecordDraft<'a> {
    RecordDraft {
        header,
        body,
        version: 3,
        deleted,
        account_id: AccountId::new(uuid(0xaa)),
        device_id: DeviceId::new(uuid(0xdd)),
    }
}

fn signed(cipher: &RecordCipher, body: &[u8], deleted: bool) -> RecordEnvelope {
    cipher
        .seal(draft(&header(), body, deleted))
        .unwrap()
        .with_signature(Signature::new([0; 64]))
}

/// An envelope around any plaintext, as a faulty or hostile writer that holds
/// the key could make one.
fn forge(plaintext: &[u8], deleted: bool) -> RecordEnvelope {
    let cipher = cipher();
    let record_id = cipher.seal(draft(&header(), b"", false)).unwrap().record_id;
    let mut envelope = RecordEnvelope {
        suite: Suite::V1,
        record_id,
        version: 3,
        key_id: cipher.key_id,
        deleted,
        account_id: AccountId::new(uuid(0xaa)),
        device_id: DeviceId::new(uuid(0xdd)),
        nonce: Nonce::new([9; 24]),
        ciphertext: Ciphertext::new(Vec::new()),
        signature: Signature::new([0; 64]),
    };
    let associated_data = envelope.associated_data(&cipher.space_id).unwrap();
    let mut buffer = plaintext.to_vec();
    aead::seal(
        &cipher.sealing,
        &envelope.nonce,
        &associated_data,
        &mut buffer,
    )
    .unwrap();
    envelope.ciphertext = Ciphertext::new(buffer);

    envelope
}

fn plaintext(header: &[u8], body: &[u8], total: usize) -> Vec<u8> {
    let mut bytes = Vec::new();
    for field in [header, body] {
        bytes.extend(u32::try_from(field.len()).unwrap().to_be_bytes());
        bytes.extend(field);
    }
    bytes.resize(total, 0);
    bytes
}

fn open_error(envelope: &RecordEnvelope) -> Option<Error> {
    cipher().open(envelope).err()
}

#[test]
fn a_sealed_record_is_opened_with_its_header_and_body() {
    let envelope = signed(&cipher(), b"hunter2", false);
    let opened = cipher().open(&envelope).unwrap();

    assert_eq!(opened.header, header());
    assert_eq!(opened.body.as_slice(), b"hunter2");
}

#[test]
fn the_envelope_takes_its_ids_from_the_keys_and_the_header() {
    let envelope = signed(&cipher(), b"hunter2", false);
    let ids = RecordIdsKey::from_parts(KeyId::new(uuid(0x44)), secret_bytes(0x55));

    assert_eq!(envelope.suite, Suite::V1);
    assert_eq!(envelope.key_id, KeyId::new(uuid(0x33)));
    assert_eq!(
        envelope.record_id,
        ids.record_id(&space_id(0x11), &header()).unwrap()
    );
    assert_eq!(envelope.version, 3);
    assert!(!envelope.deleted);
    assert_eq!(envelope.account_id, AccountId::new(uuid(0xaa)));
    assert_eq!(envelope.device_id, DeviceId::new(uuid(0xdd)));
    assert_eq!(envelope.ciphertext.len(), 256 + 16);
    assert_eq!(envelope.validate(), Ok(()));
}

#[test]
fn the_plaintext_has_the_layout_of_the_protocol() {
    let cipher = cipher();
    let envelope = signed(&cipher, b"hunter2", false);
    let associated_data = envelope.associated_data(&cipher.space_id).unwrap();

    let opened = aead::open(
        &cipher.sealing,
        &envelope.nonce,
        &associated_data,
        envelope.ciphertext.as_bytes(),
    )
    .unwrap();

    assert_eq!(
        opened.as_slice(),
        plaintext(HEADER_JSON.as_bytes(), b"hunter2", 256)
    );
}

#[test]
fn every_seal_draws_a_new_nonce() {
    let first = signed(&cipher(), b"hunter2", false);
    let second = signed(&cipher(), b"hunter2", false);

    assert_ne!(first.nonce, second.nonce);
    assert_ne!(first.ciphertext, second.ciphertext);
}

#[test]
fn a_failure_of_the_randomness_is_an_error() {
    let result = cipher().seal_with(&mut Script::new(vec![1; 23]), draft(&header(), b"", false));

    assert_eq!(result.err(), Some(Error::Randomness));
}

#[test]
fn a_change_of_any_sealed_region_is_a_failed_decryption() {
    let envelope = signed(&cipher(), b"hunter2", false);
    let mut cases = Vec::new();

    let mut changed = envelope.clone();
    let mut nonce = *changed.nonce.as_bytes();
    nonce[23] ^= 1;
    changed.nonce = Nonce::new(nonce);
    cases.push(("nonce", changed));

    for (name, position) in [("body", 0), ("padding", 200), ("tag", 256 + 15)] {
        let mut changed = envelope.clone();
        let mut bytes = changed.ciphertext.as_bytes().to_vec();
        bytes[position] ^= 1;
        changed.ciphertext = Ciphertext::new(bytes);
        cases.push((name, changed));
    }

    let mut changed = envelope.clone();
    changed.record_id = RecordId::new(uuid(1));
    cases.push(("record id", changed));

    let mut changed = envelope.clone();
    changed.version = 4;
    cases.push(("version", changed));

    let mut changed = envelope.clone();
    changed.deleted = true;
    cases.push(("deleted", changed));

    for (name, changed) in cases {
        assert_eq!(open_error(&changed), Some(Error::Decryption), "{name}");
    }
}

#[test]
fn another_space_or_another_key_cannot_open() {
    let envelope = signed(&cipher(), b"hunter2", false);

    assert_eq!(
        cipher_of(0x12, 0x33, 0x66).open(&envelope).err(),
        Some(Error::Decryption)
    );
    assert_eq!(
        cipher_of(0x11, 0x33, 0x67).open(&envelope).err(),
        Some(Error::Decryption)
    );
    assert_eq!(
        cipher_of(0x11, 0x34, 0x66).open(&envelope).err(),
        Some(Error::KeyIdMismatch)
    );
}

#[test]
fn a_truncated_or_extended_ciphertext_is_refused() {
    let envelope = signed(&cipher(), &[7; 300], false);
    let bytes = envelope.ciphertext.as_bytes();

    let resized = |length: usize| {
        let mut changed = envelope.clone();
        let mut bytes = bytes.to_vec();
        bytes.resize(length, 0);
        changed.ciphertext = Ciphertext::new(bytes);
        changed
    };

    for length in [0, 16, 271, 527, 529] {
        assert_eq!(
            open_error(&resized(length)),
            Some(Error::Protocol(
                dbflux_sync_protocol::Error::CiphertextBadLength { len: length }
            ))
        );
    }

    for length in [272, 784] {
        assert_eq!(open_error(&resized(length)), Some(Error::Decryption));
    }
}

#[test]
fn a_version_outside_the_wire_range_is_not_sealed() {
    for version in [0, 1 << 53] {
        let header = header();
        let mut draft = draft(&header, b"", false);
        draft.version = version;

        assert!(matches!(cipher().seal(draft), Err(Error::Protocol(_))));
    }
}

#[test]
fn a_tombstone_is_sealed_with_its_header_and_no_body() {
    let envelope = signed(&cipher(), b"", true);
    let opened = cipher().open(&envelope).unwrap();

    assert!(envelope.deleted);
    assert_eq!(opened.header, header());
    assert!(opened.body.is_empty());
}

#[test]
fn a_tombstone_with_a_body_is_neither_sealed_nor_opened() {
    let header = header();
    let sealed = cipher().seal(draft(&header, b"x", true));

    assert_eq!(sealed.err(), Some(Error::TombstoneWithBody));
    assert_eq!(
        open_error(&forge(&plaintext(HEADER_JSON.as_bytes(), b"x", 256), true)),
        Some(Error::TombstoneWithBody)
    );
}

#[test]
fn padding_must_be_zero_and_end_at_the_next_multiple_of_256() {
    let good = plaintext(HEADER_JSON.as_bytes(), b"body", 256);
    assert_eq!(open_error(&forge(&good, false)), None);

    for position in [good.len() - 1, HEADER_JSON.len() + 4 + 4 + 4] {
        let mut changed = good.clone();
        changed[position] = 1;

        assert_eq!(
            open_error(&forge(&changed, false)),
            Some(Error::PlaintextLayout),
            "{position}"
        );
    }

    let extra_block = plaintext(HEADER_JSON.as_bytes(), b"body", 512);
    assert_eq!(
        open_error(&forge(&extra_block, false)),
        Some(Error::PlaintextLayout)
    );
}

#[test]
fn length_fields_must_fit() {
    let good = plaintext(HEADER_JSON.as_bytes(), b"body", 256);
    let body_length_at = 4 + HEADER_JSON.len();

    for position in [0, body_length_at] {
        let mut changed = good.clone();
        changed[position..position + 4].copy_from_slice(&1000u32.to_be_bytes());

        assert_eq!(
            open_error(&forge(&changed, false)),
            Some(Error::PlaintextLayout),
            "{position}"
        );
    }
}

#[test]
fn a_header_the_strict_parser_refuses_is_refused() {
    let headers = [
        "not json",
        r#"["secret","database-password",2]"#,
        r#"{"collection":"secret","local_id":"database-password"}"#,
        r#"{"collection":"secret","local_id":"database-password","format":2,"x":1}"#,
        r#"{"collection":"secret","collection":"secret","local_id":"database-password","format":2}"#,
        r#"{"collection":"Secret","local_id":"database-password","format":2}"#,
        r#"{"collection":"secret","local_id":"","format":2}"#,
        r#"{"collection":"secret","local_id":"database-password","format":-0}"#,
        r#"{"collection":"secret","local_id":"database-password","format":2.0}"#,
        r#"{"collection":"secret","local_id":"database-password","format":2}{}"#,
    ];

    for header in headers {
        let envelope = forge(&plaintext(header.as_bytes(), b"", 256), false);

        assert_eq!(open_error(&envelope), Some(Error::RecordHeader), "{header}");
    }
}

#[test]
fn a_record_id_that_its_header_does_not_derive_is_refused() {
    let other = r#"{"collection":"secret","local_id":"other","format":2}"#;
    let envelope = forge(&plaintext(other.as_bytes(), b"", 256), false);

    assert_eq!(open_error(&envelope), Some(Error::RecordIdMismatch));
}

#[test]
fn the_largest_body_fits_the_limit_and_one_more_byte_does_not() {
    let largest = MAX_PADDED - 8 - HEADER_JSON.len();
    let body = vec![7; largest + 1];

    let envelope = signed(&cipher(), &body[..largest], false);
    assert_eq!(envelope.ciphertext.len(), MAX_PADDED + 16);
    assert!(envelope.ciphertext.len() <= MAX_CIPHERTEXT);
    assert_eq!(cipher().open(&envelope).unwrap().body.len(), largest);

    let header = header();
    let refused = cipher().seal(draft(&header, &body, false));
    assert_eq!(
        refused.err(),
        Some(Error::RecordTooLarge {
            len: MAX_PADDED + 256 + 16,
            limit: MAX_CIPHERTEXT
        })
    );
}

#[test]
fn the_longest_header_is_sealed() {
    let header = RecordHeader {
        collection: CollectionName::new("a".repeat(64)).unwrap(),
        local_id: LocalId::new("\u{1}".repeat(128)).unwrap(),
        format: u32::MAX,
    };
    let envelope = cipher()
        .seal(draft(&header, b"", false))
        .unwrap()
        .with_signature(Signature::new([0; 64]));

    assert_eq!(cipher().open(&envelope).unwrap().header, header);
}

#[test]
fn debug_shows_neither_the_keys_nor_the_content() {
    let opened = cipher()
        .open(&signed(&cipher(), b"hunter2", false))
        .unwrap();

    assert_eq!(format!("{:?}", cipher()), "RecordCipher(redacted)");
    assert_eq!(format!("{opened:?}"), "OpenedRecord(redacted)");
}

/// The same space and record-ids key under a newer records key.
fn newer_cipher() -> RecordCipher {
    cipher_of(0x11, 0x34, 0x77)
}

fn plaintext_under(cipher: &RecordCipher, envelope: &RecordEnvelope) -> Vec<u8> {
    let associated_data = envelope.associated_data(&cipher.space_id).unwrap();

    aead::open(
        &cipher.sealing,
        &envelope.nonce,
        &associated_data,
        envelope.ciphertext.as_bytes(),
    )
    .unwrap()
    .to_vec()
}

fn resealed(cipher: &RecordCipher, record: &OpenedRecord) -> RecordEnvelope {
    cipher
        .reseal(
            record,
            4,
            AccountId::new(uuid(0xab)),
            DeviceId::new(uuid(0xde)),
        )
        .unwrap()
        .with_signature(Signature::new([0; 64]))
}

#[test]
fn a_record_sealed_again_keeps_its_bytes_under_the_newer_key() {
    // Another field order, white space and an escape: still a header the
    // strict parser accepts, and not what this crate would write.
    let unusual =
        r#" { "format" : 2, "local_id":"database-password", "collection":"\u0073ecret" } "#;
    let bytes = plaintext(unusual.as_bytes(), b"hunter2", 256);
    let old = forge(&bytes, false);
    let record = cipher().open(&old).unwrap();

    let new = resealed(&newer_cipher(), &record);

    assert_eq!(plaintext_under(&newer_cipher(), &new), bytes);
    assert_eq!(new.record_id, old.record_id);
    assert_eq!(new.key_id, KeyId::new(uuid(0x34)));
    assert_eq!(new.version, 4);
    assert_eq!(new.account_id, AccountId::new(uuid(0xab)));
    assert_eq!(new.device_id, DeviceId::new(uuid(0xde)));
    assert!(!new.deleted);
    assert_eq!(newer_cipher().open(&new).unwrap().header, header());

    let still = cipher().open(&old).unwrap();
    assert_eq!(still.body.as_slice(), b"hunter2");
}

#[test]
fn a_record_sealed_again_ignores_changes_to_what_was_opened() {
    let mut record = cipher()
        .open(&signed(&cipher(), b"hunter2", false))
        .unwrap();
    record.header.local_id = LocalId::new("other").unwrap();
    record.body = zeroize::Zeroizing::new(b"changed".to_vec());

    let new = resealed(&newer_cipher(), &record);
    let opened = newer_cipher().open(&new).unwrap();

    assert_eq!(opened.header, header());
    assert_eq!(opened.body.as_slice(), b"hunter2");
}

#[test]
fn a_tombstone_sealed_again_stays_a_tombstone() {
    let record = cipher().open(&signed(&cipher(), b"", true)).unwrap();

    let new = resealed(&newer_cipher(), &record);

    assert!(new.deleted);
    assert!(newer_cipher().open(&new).unwrap().body.is_empty());
}

#[test]
fn sealing_again_draws_a_new_nonce_each_time() {
    let envelope = signed(&cipher(), b"hunter2", false);
    let record = cipher().open(&envelope).unwrap();

    let first = resealed(&cipher(), &record);
    let second = resealed(&cipher(), &record);

    assert_ne!(first.nonce, envelope.nonce);
    assert_ne!(first.nonce, second.nonce);
    assert_ne!(first.ciphertext, second.ciphertext);
}

#[test]
fn a_record_is_not_sealed_again_with_a_version_outside_the_wire_range() {
    let record = cipher().open(&signed(&cipher(), b"", false)).unwrap();

    for version in [0, 1 << 53] {
        let result = cipher().reseal(
            &record,
            version,
            AccountId::new(uuid(0xaa)),
            DeviceId::new(uuid(0xdd)),
        );

        assert!(matches!(result, Err(Error::Protocol(_))), "{version}");
    }
}

#[test]
fn a_record_is_not_sealed_again_for_another_space() {
    let record = cipher()
        .open(&signed(&cipher(), b"hunter2", false))
        .unwrap();
    let result = cipher_of(0x12, 0x34, 0x77).reseal(
        &record,
        4,
        AccountId::new(uuid(0xaa)),
        DeviceId::new(uuid(0xdd)),
    );

    assert_eq!(result.err(), Some(Error::RecordIdMismatch));
}
