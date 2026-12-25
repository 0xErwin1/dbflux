use dbflux_sync_protocol::{
    AccountId, Author, DeviceEntry, DeviceId, Hash, Head, KeyCommitment, KeyId, KeyPurpose,
    KeyRecipient, KeyWrap, PublicKey, Signature, SpaceId, Suite, WrappedKey,
};
use uuid::Uuid;

use super::{WrapRecipient, WrapTo, seal_to};
use crate::{
    device::DeviceKeys,
    error::Error,
    phrase::RecoveryPhrase,
    random::tests::Script,
    recovery::RecoveryKeys,
    space_key::{AuditKey, RecordIdsKey, RecordsKey, SpaceKey},
    wiped::Wiped,
};

fn uuid(byte: u8) -> Uuid {
    Uuid::from_bytes([byte; 16])
}

fn space_id() -> SpaceId {
    SpaceId::new(uuid(0x11))
}

fn account() -> AccountId {
    AccountId::new(uuid(0xaa))
}

fn author() -> Author {
    Author {
        account_id: account(),
        device_id: DeviceId::new(uuid(1)),
        identity_seq: 1,
        identity_head: Hash::new([2; 32]),
    }
}

fn head() -> Head {
    Head {
        seq: 3,
        hash: Hash::new([3; 32]),
    }
}

fn device() -> (DeviceKeys, DeviceEntry) {
    let keys = DeviceKeys::generate().unwrap();
    let entry = keys.entry(DeviceId::new(uuid(2)));
    (keys, entry)
}

fn recovery() -> RecoveryKeys {
    RecoveryPhrase::generate().unwrap().recovery_keys().unwrap()
}

fn key_of(key: &SpaceKey) -> [u8; 32] {
    match key {
        SpaceKey::Records(key) => *key.bytes(),
        SpaceKey::Audit(key) => *key.bytes(),
        SpaceKey::RecordIds(key) => *key.bytes(),
    }
}

fn wrap_to(key: &SpaceKey, recipient: WrapRecipient<'_>) -> KeyWrap {
    let sender = author();
    let to = WrapTo {
        recipient,
        sender: &sender,
        space_head: head(),
    };

    key.wrap(&space_id(), &to)
        .unwrap()
        .with_signature(Signature::new([0; 64]))
}

fn to_device(key: &SpaceKey, entry: &DeviceEntry) -> KeyWrap {
    wrap_to(
        key,
        WrapRecipient::Device {
            account_id: account(),
            device: entry,
        },
    )
}

fn to_recovery(key: &SpaceKey, recovery: &RecoveryKeys) -> KeyWrap {
    wrap_to(
        key,
        WrapRecipient::Recovery {
            account_id: account(),
            kem_public: recovery.kem_public(),
        },
    )
}

fn commitment_of(key: &SpaceKey) -> KeyCommitment {
    key.commitment(&space_id()).unwrap()
}

/// The commitment the chain holds for the key a test wraps. A wrap that is
/// refused earlier gets it too, so the refusal is not about the commitment.
fn records_key() -> SpaceKey {
    SpaceKey::Records(RecordsKey::generate().unwrap())
}

fn bytes(text: &str) -> Vec<u8> {
    hex::decode(text).unwrap()
}

// RFC 9180, appendix A.2.1: DHKEM(X25519, HKDF-SHA256), HKDF-SHA256,
// ChaCha20Poly1305, base mode, sequence number 0. `ikmE` is what the sender
// draws.
#[test]
fn matches_the_rfc_9180_vector_of_the_suite() {
    let ephemeral = bytes("909a9b35d3dc4713a5e72a4da274b55d3d3821a37e5d099e74a647db583a904b");
    let recipient: [u8; 32] =
        bytes("4310ee97d88cc1f088a5576c77ab0cf5c3ac797f3d95139c6c84b5429c59662a")
            .try_into()
            .unwrap();
    let info = bytes("4f6465206f6e2061204772656369616e2055726e");
    let mut buffer = bytes("4265617574792069732074727574682c20747275746820626561757479");

    let (encapsulated, tag) = seal_to(
        &mut Script::new(ephemeral),
        &recipient,
        &info,
        b"Count-0",
        &mut buffer,
    )
    .unwrap();
    buffer.extend(tag);

    assert_eq!(
        hex::encode(encapsulated),
        "1afa08d3dec047a643885163f1180476fa7ddb54c6a8029ea33f95796bf2ac4a"
    );
    assert_eq!(
        hex::encode(buffer),
        "1c5250d8034ec2b784ba2cfd69dbdb8af406cfe3ff938e131f0def8c8b60b4db21993c62ce81883d2dd1b51a28"
    );
}

#[test]
fn a_key_of_every_purpose_is_opened_by_its_device() {
    let (keys, entry) = device();

    for key in [
        records_key(),
        SpaceKey::Audit(AuditKey::generate().unwrap()),
        SpaceKey::RecordIds(RecordIdsKey::generate().unwrap()),
    ] {
        let opened = keys
            .unwrap_key(&space_id(), &to_device(&key, &entry), &commitment_of(&key))
            .unwrap();

        assert_eq!(opened.purpose(), key.purpose());
        assert_eq!(opened.key_id(), key.key_id());
        assert_eq!(key_of(&opened), key_of(&key));
    }
}

#[test]
fn a_wrap_to_recovery_is_opened_by_the_phrase() {
    let recovery = recovery();
    let key = records_key();
    let opened = recovery
        .unwrap_key(
            &space_id(),
            &to_recovery(&key, &recovery),
            &commitment_of(&key),
        )
        .unwrap();

    assert_eq!(opened.key_id(), key.key_id());
    assert_eq!(key_of(&opened), key_of(&key));
}

#[test]
fn the_wrap_says_which_key_it_carries_and_for_whom() {
    let (_, entry) = device();
    let recovery = recovery();
    let key = records_key();

    let wrap = to_device(&key, &entry);
    assert_eq!(wrap.suite, Suite::V1);
    assert_eq!(wrap.key_id, key.key_id());
    assert_eq!(wrap.purpose, KeyPurpose::Records);
    assert_eq!(
        wrap.recipient,
        KeyRecipient::Device {
            account_id: account(),
            device_id: entry.device_id
        }
    );
    assert_eq!(wrap.sender, author());
    assert_eq!((wrap.space_seq, wrap.space_head), (3, head().hash));
    assert_eq!(wrap.wrapped.len(), 32 + 32 + 16);
    assert_eq!(wrap.validate(), Ok(()));

    assert_eq!(
        to_recovery(&key, &recovery).recipient,
        KeyRecipient::Recovery {
            account_id: account(),
            recovery_kem_public: recovery.kem_public()
        }
    );
}

#[test]
fn two_wraps_of_one_key_differ() {
    let (_, entry) = device();
    let key = records_key();

    assert_ne!(
        to_device(&key, &entry).wrapped,
        to_device(&key, &entry).wrapped
    );
}

#[test]
fn another_recipient_cannot_open() {
    let (keys, entry) = device();
    let (other_keys, _) = device();
    let phrase_keys = recovery();
    let other_phrase_keys = recovery();
    let key = records_key();
    let wrap = to_device(&key, &entry);
    let recovery_wrap = to_recovery(&key, &phrase_keys);

    assert_eq!(
        other_keys
            .unwrap_key(&space_id(), &wrap, &commitment_of(&key))
            .err(),
        Some(Error::Decryption)
    );
    assert_eq!(
        keys.unwrap_key(&space_id(), &recovery_wrap, &commitment_of(&key))
            .err(),
        Some(Error::WrongRecipient)
    );
    assert_eq!(
        phrase_keys
            .unwrap_key(&space_id(), &wrap, &commitment_of(&key))
            .err(),
        Some(Error::WrongRecipient)
    );
    assert_eq!(
        other_phrase_keys
            .unwrap_key(&space_id(), &recovery_wrap, &commitment_of(&key))
            .err(),
        Some(Error::WrongRecipient)
    );
}

#[test]
fn a_wrap_opened_as_something_else_than_it_says_fails() {
    let (keys, entry) = device();
    let key = records_key();
    let wrap = to_device(&key, &entry);
    let commitment = commitment_of(&key);
    let mut cases = Vec::new();

    for (name, position) in [("encapsulated key", 0), ("ciphertext", 32), ("tag", 79)] {
        let mut changed = wrap.clone();
        let mut bytes = changed.wrapped.as_bytes().to_vec();
        bytes[position] ^= 1;
        changed.wrapped = WrappedKey::new(bytes);
        cases.push((name, changed));
    }

    let mut changed = wrap.clone();
    changed.key_id = KeyId::new(uuid(9));
    cases.push(("key id", changed));

    let mut changed = wrap.clone();
    changed.purpose = KeyPurpose::RecordIds;
    cases.push(("purpose", changed));

    let mut changed = wrap.clone();
    changed.recipient = KeyRecipient::Device {
        account_id: account(),
        device_id: DeviceId::new(uuid(9)),
    };
    cases.push(("recipient", changed));

    let mut changed = wrap.clone();
    changed.sender.device_id = DeviceId::new(uuid(9));
    cases.push(("sender", changed));

    let mut changed = wrap.clone();
    changed.space_seq = 4;
    cases.push(("space seq", changed));

    let mut changed = wrap.clone();
    changed.space_head = Hash::new([9; 32]);
    cases.push(("space head", changed));

    for (name, changed) in cases {
        let result = keys.unwrap_key(&space_id(), &changed, &commitment);
        assert_eq!(result.err(), Some(Error::Decryption), "{name}");
    }

    let other_space = keys.unwrap_key(&SpaceId::new(uuid(0x12)), &wrap, &commitment);
    assert_eq!(other_space.err(), Some(Error::Decryption));
}

#[test]
fn a_wrapped_key_of_another_length_is_refused() {
    let (keys, entry) = device();
    let key = records_key();
    let wrap = to_device(&key, &entry);
    let commitment = commitment_of(&key);

    for length in [1, 79, 81] {
        let mut changed = wrap.clone();
        let mut bytes = changed.wrapped.as_bytes().to_vec();
        bytes.resize(length, 0);
        changed.wrapped = WrappedKey::new(bytes);
        let result = keys.unwrap_key(&space_id(), &changed, &commitment);

        assert_eq!(result.err(), Some(Error::WrappedKeyLength), "{length}");
    }

    let mut empty = wrap;
    empty.wrapped = WrappedKey::new(Vec::new());
    assert_eq!(
        keys.unwrap_key(&space_id(), &empty, &commitment).err(),
        Some(Error::Protocol(
            dbflux_sync_protocol::Error::WrappedKeyEmpty
        ))
    );
}

#[test]
fn a_recipient_key_of_small_order_is_refused() {
    let (_, mut entry) = device();
    entry.kem_public = PublicKey::new([0; 32]);
    let sender = author();
    let to = WrapTo {
        recipient: WrapRecipient::Device {
            account_id: account(),
            device: &entry,
        },
        sender: &sender,
        space_head: head(),
    };

    assert_eq!(
        records_key().wrap(&space_id(), &to).err(),
        Some(Error::RecipientKey)
    );
}

#[test]
fn a_wrap_needs_a_space_chain_with_an_entry() {
    let (_, entry) = device();
    let sender = author();
    let to = WrapTo {
        recipient: WrapRecipient::Device {
            account_id: account(),
            device: &entry,
        },
        sender: &sender,
        space_head: Head {
            seq: 0,
            hash: Hash::ZERO,
        },
    };

    assert!(matches!(
        records_key().wrap(&space_id(), &to),
        Err(Error::Protocol(_))
    ));
}

#[test]
fn a_failure_of_the_randomness_is_an_error() {
    let (_, entry) = device();
    let mut buffer = [0; 32];
    let result = seal_to(
        &mut Script::new(vec![1; 31]),
        entry.kem_public.as_bytes(),
        b"",
        b"",
        &mut buffer,
    );

    assert_eq!(result.err(), Some(Error::Randomness));
}

/// The commitments that are not the one of `key` in this space.
fn wrong_commitments(key: &RecordsKey) -> Vec<(&'static str, KeyCommitment)> {
    let bytes = || {
        let mut copy = Wiped::zeroed();
        *copy.expose_mut() = *key.bytes();
        copy
    };
    let own = key.commitment(&space_id()).unwrap();
    let mut changed = *own.as_bytes();
    changed[31] ^= 1;

    vec![
        ("changed byte", KeyCommitment::new(changed)),
        (
            "another key",
            RecordsKey::generate()
                .unwrap()
                .commitment(&space_id())
                .unwrap(),
        ),
        (
            "another key id",
            RecordsKey::from_parts(KeyId::new(uuid(9)), bytes())
                .commitment(&space_id())
                .unwrap(),
        ),
        (
            "another space",
            key.commitment(&SpaceId::new(uuid(0x12))).unwrap(),
        ),
        (
            "another purpose",
            AuditKey::from_parts(key.key_id(), bytes())
                .commitment(&space_id())
                .unwrap(),
        ),
    ]
}

#[test]
fn a_key_that_does_not_match_the_commitment_is_not_given() {
    let (keys, entry) = device();
    let phrase_keys = recovery();
    let records = RecordsKey::generate().unwrap();
    let wrong = wrong_commitments(&records);
    let key = SpaceKey::Records(records);
    let wrap = to_device(&key, &entry);
    let recovery_wrap = to_recovery(&key, &phrase_keys);

    for (name, commitment) in wrong {
        assert_eq!(
            keys.unwrap_key(&space_id(), &wrap, &commitment).err(),
            Some(Error::CommitmentMismatch),
            "device, {name}"
        );
        assert_eq!(
            phrase_keys
                .unwrap_key(&space_id(), &recovery_wrap, &commitment)
                .err(),
            Some(Error::CommitmentMismatch),
            "recovery, {name}"
        );
    }
}
