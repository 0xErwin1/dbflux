//! What this crate makes is accepted by `dbflux_sync_verify`, and opens on the
//! other device.

use dbflux_sync_protocol::{
    AccountId, Author, CommitPush, DeviceEntry, DeviceId, DeviceName, DeviceSystem,
    EnrollmentReply, EnrollmentRequest, Hash, Head, IdentityEntry, IdentityOp, KeyCommitment,
    KeyWrap, RecordEnvelope, RecordHeader, RecordRef, Signer, SpaceEntry, SpaceHeads, SpaceId,
    SpaceOp, UnacceptedIdentityEntry, UnacceptedOp, UnsignedCommit, UnsignedIdentityEntry,
    UnsignedSpaceEntry,
};
use dbflux_sync_verify::{Feed, IdentityChain, Reader, SpaceChain, verify_join, verify_key_wrap};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    CheckCode, DeviceKeys, EnrollmentKeys, Error, RecordCipher, RecordDraft, RecordIdsKey,
    RecordsKey, RecoveryKeys, RecoveryPhrase, SpaceKey, WrapRecipient, WrapTo,
    generate_enrollment_code,
};

fn sha256(input: &[u8]) -> Hash {
    Hash::new(Sha256::digest(input).into())
}

fn uuid(byte: u8) -> Uuid {
    Uuid::from_bytes([byte; 16])
}

fn account() -> AccountId {
    AccountId::new(uuid(0xaa))
}

fn space_id() -> SpaceId {
    SpaceId::new(uuid(0x11))
}

struct Laptop {
    keys: DeviceKeys,
    device_id: DeviceId,
    identity: IdentityChain,
}

impl Laptop {
    fn author(&self) -> Author {
        let head = self.identity.head();

        Author {
            account_id: account(),
            device_id: self.device_id,
            identity_seq: head.seq,
            identity_head: head.hash,
        }
    }

    fn signed(&self, unsigned: UnsignedIdentityEntry) -> IdentityEntry {
        let input = unsigned.signature_input(&account()).unwrap();
        unsigned.with_signature(self.keys.sign(&input))
    }
}

fn genesis(phrase: &RecoveryPhrase) -> Laptop {
    genesis_of(account(), phrase)
}

fn genesis_of(account_id: AccountId, phrase: &RecoveryPhrase) -> Laptop {
    let keys = DeviceKeys::generate().unwrap();
    let device_id = DeviceId::new(uuid(1));
    let recovery = phrase.recovery_keys().unwrap();
    let unaccepted = UnacceptedIdentityEntry {
        seq: 1,
        prev: Hash::ZERO,
        signer: Signer::Device { device_id },
        created_at_ms: 0,
        op: UnacceptedOp::Genesis {
            first_device: keys.entry(device_id),
            recovery_sign_public: recovery.sign_public(),
            recovery_kem_public: recovery.kem_public(),
        },
    };
    let acceptance = recovery.sign(&unaccepted.acceptance_input(&account_id).unwrap());
    let unsigned = unaccepted.with_acceptance(acceptance);
    let input = unsigned.signature_input(&account_id).unwrap();
    let entry = unsigned.with_signature(keys.sign(&input));
    let identity = IdentityChain::genesis(account_id, &entry).unwrap();

    Laptop {
        keys,
        device_id,
        identity,
    }
}

fn space_of(laptop: &Laptop, records: &RecordsKey, ids: &RecordIdsKey) -> SpaceChain {
    let ops = [
        SpaceOp::Create {},
        SpaceOp::IntroduceKey {
            key_id: records.key_id(),
            purpose: dbflux_sync_protocol::KeyPurpose::Records,
            commitment: records.commitment(&space_id()).unwrap(),
        },
        SpaceOp::IntroduceKey {
            key_id: ids.key_id(),
            purpose: dbflux_sync_protocol::KeyPurpose::RecordIds,
            commitment: ids.commitment(&space_id()).unwrap(),
        },
    ];
    let mut entries: Vec<SpaceEntry> = Vec::new();
    let mut prev = Hash::ZERO;

    for (seq, op) in (1..).zip(ops) {
        let unsigned = UnsignedSpaceEntry {
            seq,
            prev,
            author: laptop.author(),
            created_at_ms: 0,
            op,
        };
        let input = unsigned.signature_input(&space_id()).unwrap();
        let entry = unsigned.with_signature(laptop.keys.sign(&input));
        prev = sha256(&entry.hash_input(&space_id()).unwrap());
        entries.push(entry);
    }

    SpaceChain::open(space_id(), &entries, &laptop.identity).unwrap()
}

fn sealed(laptop: &Laptop, cipher: &RecordCipher, local_id: &str, deleted: bool) -> RecordEnvelope {
    let header = RecordHeader {
        collection: dbflux_sync_protocol::CollectionName::new("snippet").unwrap(),
        local_id: dbflux_sync_protocol::LocalId::new(local_id).unwrap(),
        format: 1,
    };
    let unsigned = cipher
        .seal(RecordDraft {
            header: &header,
            body: if deleted { b"" } else { b"select 1" },
            version: 1,
            deleted,
            account_id: account(),
            device_id: laptop.device_id,
        })
        .unwrap();
    let input = unsigned.signature_input(&space_id()).unwrap();

    unsigned.with_signature(laptop.keys.sign(&input))
}

fn push_of(
    laptop: &Laptop,
    space: &SpaceChain,
    feed: &Feed,
    records: Vec<RecordEnvelope>,
) -> CommitPush {
    let refs = records
        .iter()
        .map(|envelope| RecordRef {
            record_id: envelope.record_id,
            version: envelope.version,
            envelope_hash: sha256(&envelope.hash_input(&space_id()).unwrap()),
        })
        .collect();
    let unsigned = UnsignedCommit {
        seq: feed.head().seq + 1,
        prev: feed.head().hash,
        author: laptop.author(),
        space_seq: space.head().seq,
        space_head: space.head().hash,
        created_at_ms: 0,
        records: refs,
    };
    let input = unsigned.signature_input(&space_id()).unwrap();

    CommitPush {
        commit: unsigned.with_signature(laptop.keys.sign(&input)),
        records,
    }
}

fn wrap_of(
    laptop: &Laptop,
    space: &SpaceChain,
    key: &SpaceKey,
    recipient: WrapRecipient<'_>,
) -> KeyWrap {
    let sender = laptop.author();
    let to = WrapTo {
        recipient,
        sender: &sender,
        space_head: space.head(),
    };
    let unsigned = key.wrap(&space_id(), &to).unwrap();
    let input = unsigned.signature_input(&space_id()).unwrap();

    unsigned.with_signature(laptop.keys.sign(&input))
}

/// The key of `wrap`, checked against the commitment the verified chain holds.
fn unwrapped(
    space: &SpaceChain,
    wrap: &KeyWrap,
    open: impl Fn(&KeyWrap, &KeyCommitment) -> Result<SpaceKey, Error>,
) -> SpaceKey {
    let commitment = space.key_commitment(&wrap.key_id).unwrap();

    open(wrap, &commitment).unwrap()
}

#[test]
fn a_chain_a_commit_wraps_and_an_enrollment_are_accepted() {
    let phrase = RecoveryPhrase::generate().unwrap();
    let mut laptop = genesis(&phrase);
    let records = SpaceKey::Records(RecordsKey::generate().unwrap());
    let ids = SpaceKey::RecordIds(RecordIdsKey::generate().unwrap());
    let (SpaceKey::Records(records_key), SpaceKey::RecordIds(ids_key)) = (&records, &ids) else {
        unreachable!("built as a records key and a record-ids key")
    };
    let mut space = space_of(&laptop, records_key, ids_key);

    // A commit with a record and a tombstone.
    let cipher = RecordCipher::new(space_id(), records_key, ids_key).unwrap();
    let mut feed = Feed::new(&space);
    let envelopes = vec![
        sealed(&laptop, &cipher, "kept", false),
        sealed(&laptop, &cipher, "removed", true),
    ];
    let push = push_of(&laptop, &space, &feed, envelopes);
    feed.apply_push(&push, &space, &laptop.identity).unwrap();

    // The phone asks to join.
    let code = generate_enrollment_code().unwrap();
    let typed = dbflux_sync_protocol::EnrollmentCode::parse(&code.to_code_string()).unwrap();
    let phone = DeviceKeys::generate().unwrap();
    let phone_id = DeviceId::new(uuid(2));
    let phone_session = EnrollmentKeys::from_code(&code).unwrap();
    let request = phone_session
        .seal_request(&EnrollmentRequest {
            device: phone.entry(phone_id),
            name: DeviceName::new("Phone").unwrap(),
            system: DeviceSystem::Other,
        })
        .unwrap();

    // The laptop approves it, wraps the keys to it and to recovery, and replies.
    let laptop_session = EnrollmentKeys::from_code(&typed).unwrap();
    let opened = laptop_session.open_request(&request).unwrap();
    let head = laptop.identity.head();
    let entry = laptop.signed(UnsignedIdentityEntry {
        seq: head.seq + 1,
        prev: head.hash,
        signer: Signer::Device {
            device_id: laptop.device_id,
        },
        created_at_ms: 0,
        op: IdentityOp::AddDevice {
            device: opened.device.clone(),
        },
    });
    laptop.identity.extend(&entry).unwrap();
    space.extend(&[], &laptop.identity).unwrap();

    let recovery = phrase.recovery_keys().unwrap();
    let mut wraps = Vec::new();
    for key in [&records, &ids] {
        let to_phone = WrapRecipient::Device {
            account_id: account(),
            device: &opened.device,
        };
        let to_recovery = WrapRecipient::Recovery {
            account_id: account(),
            kem_public: recovery.kem_public(),
        };
        wraps.push((
            wrap_of(&laptop, &space, key, to_phone),
            wrap_of(&laptop, &space, key, to_recovery),
        ));
    }

    let reply = laptop_session
        .seal_reply(&EnrollmentReply {
            account_id: account(),
            identity_head: laptop.identity.head(),
            spaces: vec![SpaceHeads {
                space_id: space_id(),
                space_head: space.head(),
                feed_head: Head {
                    seq: feed.head().seq,
                    hash: feed.head().hash,
                },
            }],
        })
        .unwrap();

    // The phone checks the reply and every wrap, then reads the record.
    let reply = phone_session.open_reply(&reply).unwrap();
    verify_join(
        &reply,
        &phone.entry(phone_id),
        &laptop.identity,
        &[(&space, &feed)],
    )
    .unwrap();

    let mut opened_keys = Vec::new();
    for (to_phone, to_recovery) in &wraps {
        verify_key_wrap(to_phone, &space, &laptop.identity, Reader::Device(phone_id)).unwrap();
        verify_key_wrap(to_recovery, &space, &laptop.identity, Reader::Recovery).unwrap();
        opened_keys.push(unwrapped(&space, to_phone, |wrap, commitment| {
            phone.unwrap_key(&space_id(), wrap, commitment)
        }));
        unwrapped(&space, to_recovery, |wrap, commitment| {
            recovery.unwrap_key(&space_id(), wrap, commitment)
        });
    }

    let [SpaceKey::Records(records), SpaceKey::RecordIds(ids)] = opened_keys.as_slice() else {
        unreachable!("wrapped as a records key and a record-ids key")
    };
    let phone_cipher = RecordCipher::new(space_id(), records, ids).unwrap();
    let record = phone_cipher.open(&push.records[0]).unwrap();

    assert_eq!(record.body.as_slice(), b"select 1");
    assert!(phone_cipher.open(&push.records[1]).unwrap().body.is_empty());
}

#[test]
fn both_devices_of_an_honest_enrollment_show_the_same_codes() {
    let laptop = genesis(&RecoveryPhrase::generate().unwrap());
    let code = generate_enrollment_code().unwrap();
    let (phone_session, laptop_session) = (
        EnrollmentKeys::from_code(&code).unwrap(),
        EnrollmentKeys::from_code(&code).unwrap(),
    );
    let phone = DeviceKeys::generate().unwrap();
    let phone_id = DeviceId::new(uuid(2));

    let request = phone_session
        .seal_request(&EnrollmentRequest {
            device: phone.entry(phone_id),
            name: DeviceName::new("Phone").unwrap(),
            system: DeviceSystem::Other,
        })
        .unwrap();
    let opened = laptop_session.open_request(&request).unwrap();

    assert_eq!(
        CheckCode::of_request(&opened).unwrap().to_string(),
        CheckCode::of_new_device(&phone, phone_id)
            .unwrap()
            .to_string()
    );

    let sent = EnrollmentReply {
        account_id: account(),
        identity_head: laptop.identity.head(),
        spaces: Vec::new(),
    };
    let stored = laptop_session.seal_reply(&sent).unwrap();
    let shown_by_laptop = laptop_session.open_reply(&stored).unwrap();
    let shown_by_phone = phone_session.open_reply(&stored).unwrap();

    assert_eq!(
        CheckCode::of_reply(&shown_by_laptop).unwrap().to_string(),
        CheckCode::of_reply(&shown_by_phone).unwrap().to_string()
    );
}

/// A reply of `laptop`'s account after it added `device`.
fn reply_adding(
    laptop: &mut Laptop,
    account_id: AccountId,
    device: &DeviceEntry,
) -> EnrollmentReply {
    let head = laptop.identity.head();
    let unsigned = UnsignedIdentityEntry {
        seq: head.seq + 1,
        prev: head.hash,
        signer: Signer::Device {
            device_id: laptop.device_id,
        },
        created_at_ms: 0,
        op: IdentityOp::AddDevice {
            device: device.clone(),
        },
    };
    let input = unsigned.signature_input(&account_id).unwrap();
    let entry = unsigned.with_signature(laptop.keys.sign(&input));
    laptop.identity.extend(&entry).unwrap();

    EnrollmentReply {
        account_id,
        identity_head: laptop.identity.head(),
        spaces: Vec::new(),
    }
}

// K2: an account made up around the genuine public keys passes every check of the
// new device; only the second code tells it apart.
#[test]
fn an_account_made_up_with_the_genuine_keys_gives_another_code() {
    let phrase = RecoveryPhrase::generate().unwrap();
    let phone = DeviceKeys::generate().unwrap();
    let entry = phone.entry(DeviceId::new(uuid(2)));
    let mut genuine = genesis(&phrase);
    let mut forged = genesis_of(
        AccountId::new(uuid(0xbb)),
        &RecoveryPhrase::generate().unwrap(),
    );

    let genuine_reply = reply_adding(&mut genuine, account(), &entry);
    let forged_reply = reply_adding(&mut forged, AccountId::new(uuid(0xbb)), &entry);

    verify_join(&genuine_reply, &entry, &genuine.identity, &[]).unwrap();
    verify_join(&forged_reply, &entry, &forged.identity, &[]).unwrap();
    assert_ne!(
        CheckCode::of_reply(&genuine_reply).unwrap().to_string(),
        CheckCode::of_reply(&forged_reply).unwrap().to_string()
    );
}

#[test]
fn only_the_words_in_force_let_a_device_set_others() {
    let phrase = RecoveryPhrase::generate().unwrap();
    let mut laptop = genesis(&phrase);
    let in_force = phrase.recovery_keys().unwrap();
    let replacement = RecoveryPhrase::generate().unwrap().recovery_keys().unwrap();
    let head = laptop.identity.head();
    let replacing = |authorized_by: &RecoveryKeys| {
        let unaccepted = UnacceptedIdentityEntry {
            seq: head.seq + 1,
            prev: head.hash,
            signer: Signer::Device {
                device_id: laptop.device_id,
            },
            created_at_ms: 0,
            op: UnacceptedOp::SetRecovery {
                recovery_sign_public: replacement.sign_public(),
                recovery_kem_public: replacement.kem_public(),
                recovery_authorization: authorized_by
                    .authorize_replacement(&account(), head, &replacement)
                    .unwrap(),
            },
        };
        let acceptance = replacement.sign(&unaccepted.acceptance_input(&account()).unwrap());

        laptop.signed(unaccepted.with_acceptance(acceptance))
    };
    let without_the_words = replacing(&replacement);
    let with_the_words = replacing(&in_force);

    assert_eq!(
        laptop.identity.extend(&without_the_words),
        Err(dbflux_sync_verify::Error::BadRecoveryAuthorization { seq: 2 })
    );
    assert_eq!(laptop.identity.extend(&with_the_words), Ok(()));
}

// The chain refuses a key that is not in its canonical encoding or is of small
// order, so none of those the crate makes may be either.
#[test]
fn every_generated_key_is_accepted_by_the_chain() {
    let first = RecoveryPhrase::generate().unwrap();
    let mut laptop = genesis(&first);
    let mut in_force = first.recovery_keys().unwrap();

    for index in 0..64_u128 {
        let device = DeviceKeys::generate()
            .unwrap()
            .entry(DeviceId::new(Uuid::from_u128(index)));
        let replacement = RecoveryPhrase::generate().unwrap().recovery_keys().unwrap();
        let head = laptop.identity.head();
        let added = laptop.signed(UnsignedIdentityEntry {
            seq: head.seq + 1,
            prev: head.hash,
            signer: Signer::Device {
                device_id: laptop.device_id,
            },
            created_at_ms: 0,
            op: IdentityOp::AddDevice { device },
        });
        laptop.identity.extend(&added).unwrap();

        let head = laptop.identity.head();
        let unaccepted = UnacceptedIdentityEntry {
            seq: head.seq + 1,
            prev: head.hash,
            signer: Signer::Device {
                device_id: laptop.device_id,
            },
            created_at_ms: 0,
            op: UnacceptedOp::SetRecovery {
                recovery_sign_public: replacement.sign_public(),
                recovery_kem_public: replacement.kem_public(),
                recovery_authorization: in_force
                    .authorize_replacement(&account(), head, &replacement)
                    .unwrap(),
            },
        };
        let acceptance = replacement.sign(&unaccepted.acceptance_input(&account()).unwrap());
        let replaced = laptop.signed(unaccepted.with_acceptance(acceptance));
        laptop.identity.extend(&replaced).unwrap();
        in_force = replacement;
    }
}

// Made with Python from the README alone (hmac, hashlib, X25519, ChaCha20-Poly1305
// and XChaCha20-Poly1305 of other libraries). The header and body and their
// lengths take exactly 256 bytes, so there is no padding.
#[test]
fn a_wrap_and_a_record_of_another_implementation_are_opened() {
    let wrap: KeyWrap = serde_json::from_str(r#"{"suite":1,"key_id":"33333333-3333-3333-3333-333333333333","purpose":1,"recipient":{"type":"recovery","account_id":"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa","recovery_kem_public":"hAzoks6PeR7Gs0CsYLLLn/gGcwz8Ln34UO+IurPYZ18="},"sender":{"account_id":"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa","device_id":"01010101-0101-0101-0101-010101010101","identity_seq":1,"identity_head":"AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI="},"space_seq":3,"space_head":"AwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwM=","wrapped":"EyxEK+AQ+9V+cmAzKKp25x/MwVA6riGTJ9FNnJmT9HLdGYM2QVa12H6N3QA6UqxPpeMZ9jMmWEVVX2jqEdmT+fxItdZQawXbRYSfS3UH1y0=","signature":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=="}"#).unwrap();
    let envelope: RecordEnvelope = serde_json::from_str(r#"{"suite":1,"record_id":"6dfd19ba-2305-8f0b-a696-3328d52c8338","version":1,"key_id":"33333333-3333-3333-3333-333333333333","deleted":false,"account_id":"01010101-0101-0101-0101-010101010101","device_id":"02020202-0202-0202-0202-020202020202","nonce":"QEFCQ0RFRkdISUpLTE1OT1BRUlNUVVZX","ciphertext":"Xgy10dWbDHsb7eKlogG7Wezfrw++6ft/Cyj4YUdDvO0L7oGdzVj7mvG5ppQ2g7U5RHi6cCScaWq9E0gk5hOUhj49HQV9G0BRq9e+q2ND0XfzcV9siti4r0vnstV+7c3gVPga2MUMYH3x36C0GwFplb4U7aYJfTdlpqqEUDnrcX+4m28wtwMv4H2lc+sLCUjyprmFzpRDCTI6nVtRmkPyzlR/Bsv7Xe9W+ITTxG2iT4nDbWMkyeIp/sPnuw1M7YxCv0p5IgV4V/q6/M55spJGndFX6TVybHhsU39fNTXTt9cwLnkmV07E7/l1A6ZG/rZd/IIPiphsoBsr3Wo4HaWVJat/96jyf0Ue9JjhZrUo1Qw=","signature":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=="}"#).unwrap();
    let phrase = "abandon amount liar amount expire adjust cage candy arch gather drum bullet absurd math era live bid rhythm alien crouch range attend journey unaware";
    let recovery = RecoveryPhrase::parse(phrase)
        .unwrap()
        .recovery_keys()
        .unwrap();
    let commitment = "0a37d6c92920e566859314e18d114a3da23e36ab07f62f45291d32a0cdd36ca0";
    let commitment = KeyCommitment::try_from(hex::decode(commitment).unwrap().as_slice()).unwrap();

    let SpaceKey::Records(records) = recovery
        .unwrap_key(&space_id(), &wrap, &commitment)
        .unwrap()
    else {
        unreachable!("the wrap says it carries a records key")
    };
    let mut bytes = crate::wiped::Wiped::zeroed();
    *bytes.expose_mut() = *records.bytes();
    let ids = RecordIdsKey::from_parts(records.key_id(), bytes);
    let opened = RecordCipher::new(space_id(), &records, &ids)
        .unwrap()
        .open(&envelope)
        .unwrap();

    assert_eq!(envelope.ciphertext.len(), 256 + 16);
    assert_eq!(opened.body.as_slice(), [7; 199]);
}
