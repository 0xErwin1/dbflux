//! The envelope rules, the server's push and the attacks on envelopes.

use dbflux_sync_protocol::{
    AccountId, Ciphertext, CommitPush, Error as ProtocolError, Hash, Head, KeyPurpose,
    RecordEnvelope, Signature,
};

use super::{assert_rejected, current_envelopes};
use crate::{
    Feed,
    error::{Error, Subject},
    test_support::{
        IDS_KEY, LAPTOP, NEW_KEY, PHONE, RECORDS_KEY, World, claiming, envelope, head_of,
        introduce, key_id, push, record_id, retire, sign, space_entry, space_id, uuid,
    },
};

/// Record 1 at version 1 by the laptop, record 2 by the phone.
fn world() -> World {
    let mut world = World::new();
    world.commit(LAPTOP, 1, 1);
    world.commit(PHONE, 2, 1);
    world
}

/// `envelope` signed again, after a change, by the laptop.
fn resigned(mut envelope: RecordEnvelope) -> RecordEnvelope {
    let input = envelope.signature_input(&space_id()).unwrap();
    envelope.signature = sign(&LAPTOP.signing_key(), &input);
    envelope
}

fn check(world: &World, envelope: &RecordEnvelope) -> Result<(), Error> {
    let mut feed = world.feed.clone();
    feed.verify_envelope(envelope, &world.space, &world.identity)
}

fn assert_push_rejected(world: &World, push: &CommitPush, expected: Error) {
    let mut feed: Feed = world.feed.clone();

    assert_eq!(
        feed.apply_push(push, &world.space, &world.identity),
        Err(expected)
    );
    assert_eq!(feed, world.feed);
}

/// A push by the laptop whose commit names `record` exactly as it is. The server
/// rejects it with `server`; a client accepts the commit and rejects the
/// envelope with `client`.
fn assert_bad_envelope(record: RecordEnvelope, server: Error, client: Error) {
    let mut world = world();
    let bad = world.next(LAPTOP, vec![record.clone()]);

    assert_push_rejected(&world, &bad, server);
    world
        .feed
        .apply(
            std::slice::from_ref(&bad.commit),
            &world.space,
            &world.identity,
        )
        .unwrap();
    assert_eq!(check(&world, &record), Err(client));
}

#[test]
fn current_envelopes_are_accepted_also_under_a_key_retired_since() {
    let mut world = world();
    world.space_op(LAPTOP, introduce(NEW_KEY, KeyPurpose::Records));
    world.space_op(LAPTOP, retire(RECORDS_KEY));

    for envelope in current_envelopes(&world) {
        assert_eq!(check(&world, &envelope), Ok(()));
    }
}

#[test]
fn an_envelope_of_an_unknown_record_is_rejected() {
    assert_eq!(
        check(&world(), &envelope(LAPTOP, 9, 1, RECORDS_KEY)),
        Err(Error::UnknownRecord {
            record_id: record_id(9)
        })
    );
}

#[test]
fn another_envelope_of_the_known_version_is_rejected() {
    let world = world();
    let other = envelope(PHONE, 1, 1, RECORDS_KEY);
    let expected = Error::EnvelopeHashMismatch {
        seq: 1,
        record_id: record_id(1),
    };

    assert_eq!(check(&world, &other), Err(expected));

    let mut push = world.next(LAPTOP, vec![envelope(LAPTOP, 3, 1, RECORDS_KEY)]);
    push.records = vec![envelope(LAPTOP, 3, 1, NEW_KEY)];
    assert_push_rejected(
        &world,
        &push,
        Error::EnvelopeHashMismatch {
            seq: 3,
            record_id: record_id(3),
        },
    );
}

#[test]
fn an_envelope_of_another_account_is_rejected() {
    let mut record = envelope(LAPTOP, 3, 1, RECORDS_KEY);
    record.account_id = AccountId::new(uuid(0xbb));

    assert_bad_envelope(
        resigned(record),
        Error::Malformed {
            subject: Subject::Commit,
            seq: 3,
            source: ProtocolError::PushAccountMismatch {
                record_id: uuid(3),
                envelope: uuid(0xbb),
                commit: uuid(0xaa),
            },
        },
        Error::RecordWriterMismatch {
            seq: 3,
            record_id: record_id(3),
        },
    );
}

#[test]
fn an_envelope_of_another_device_is_rejected() {
    assert_bad_envelope(
        envelope(PHONE, 3, 1, RECORDS_KEY),
        Error::Malformed {
            subject: Subject::Commit,
            seq: 3,
            source: ProtocolError::PushDeviceMismatch {
                record_id: uuid(3),
                envelope: uuid(PHONE.0),
                commit: uuid(LAPTOP.0),
            },
        },
        Error::RecordWriterMismatch {
            seq: 3,
            record_id: record_id(3),
        },
    );
}

#[test]
fn an_envelope_with_another_signature_is_rejected() {
    let mut record = envelope(LAPTOP, 3, 1, RECORDS_KEY);
    record.signature = Signature::new([1; 64]);
    let expected = Error::BadSignature {
        subject: Subject::Record,
        seq: 3,
    };

    assert_bad_envelope(record, expected.clone(), expected);
}

#[test]
fn a_well_signed_envelope_with_a_bad_shape_is_rejected() {
    let mut record = envelope(LAPTOP, 3, 1, RECORDS_KEY);
    record.ciphertext = Ciphertext::new(vec![1; 116]);
    let source = ProtocolError::CiphertextBadLength { len: 116 };

    assert_bad_envelope(
        resigned(record),
        Error::Malformed {
            subject: Subject::Commit,
            seq: 3,
            source: source.clone(),
        },
        Error::Malformed {
            subject: Subject::Record,
            seq: 3,
            source,
        },
    );
}

#[test]
fn an_envelope_needs_a_records_key() {
    // The record-ids key, and one the space never had.
    for sealed_under in [IDS_KEY, 0x99] {
        let expected = Error::RecordKeyNotUsable {
            seq: 3,
            record_id: record_id(3),
            key_id: key_id(sealed_under),
        };

        assert_bad_envelope(
            envelope(LAPTOP, 3, 1, sealed_under),
            expected.clone(),
            expected,
        );
    }
}

#[test]
fn the_key_must_be_usable_at_the_space_seq_of_the_commit() {
    let mut world = World::new();
    let before = world.space.head();
    world.space_op(LAPTOP, introduce(NEW_KEY, KeyPurpose::Records));
    world.space_op(LAPTOP, retire(RECORDS_KEY));

    // Not yet introduced, and already retired.
    for (space_at, sealed_under) in [(before, NEW_KEY), (world.space.head(), RECORDS_KEY)] {
        let record = envelope(LAPTOP, 1, 1, sealed_under);
        let commit = push(
            world.feed.head(),
            world.author(LAPTOP),
            LAPTOP,
            space_at,
            vec![record.clone()],
        );
        let expected = Error::RecordKeyNotUsable {
            seq: 1,
            record_id: record_id(1),
            key_id: key_id(sealed_under),
        };

        assert_push_rejected(&world, &commit, expected.clone());

        let mut client = world.clone();
        client
            .feed
            .apply(&[commit.commit], &client.space, &client.identity)
            .unwrap();
        assert_eq!(check(&client, &record), Err(expected));
    }
}

#[test]
fn a_push_is_checked_and_applied_as_one() {
    let world = world();
    let good = envelope(LAPTOP, 3, 1, RECORDS_KEY);
    let bad = envelope(LAPTOP, 4, 1, IDS_KEY);
    let commit = world.next(LAPTOP, vec![good, bad]);

    assert_push_rejected(
        &world,
        &commit,
        Error::RecordKeyNotUsable {
            seq: 3,
            record_id: record_id(4),
            key_id: key_id(IDS_KEY),
        },
    );
}

#[test]
fn a4_a9_an_older_version_is_not_accepted_as_the_newest() {
    let mut world = World::new();
    world.commit(LAPTOP, 1, 1);
    world.commit(PHONE, 1, 2);
    let older = world.log[0].records[0].clone();

    assert_eq!(
        check(&world, &older),
        Err(Error::WrongRecordVersion {
            seq: 2,
            record_id: record_id(1),
            expected: 2,
            found: 1,
        })
    );
    // Relabelled as version 2, it is another envelope.
    let mut relabelled = older;
    relabelled.version = 2;
    assert_eq!(
        check(&world, &resigned(relabelled)),
        Err(Error::EnvelopeHashMismatch {
            seq: 2,
            record_id: record_id(1),
        })
    );
}

#[test]
fn a4_a_withheld_envelope_leaves_the_state_usable() {
    let mut world = World::new();
    world.commit(LAPTOP, 1, 1);
    let held = world.feed.record(&record_id(1));

    // Version 2 is applied, but its envelope never arrives.
    world.commit(LAPTOP, 1, 2);
    assert_ne!(world.feed.record(&record_id(1)), held);

    world.commit(PHONE, 2, 1);
    assert_eq!(check(&world, &world.log[2].records[0].clone()), Ok(()));
    world.commit(PHONE, 1, 3);
    assert_eq!(check(&world, &world.log[3].records[0].clone()), Ok(()));
}

#[test]
fn a2_no_envelope_of_a_revoked_device_is_accepted_above_its_cutoff() {
    for with_cutoff in [true, false] {
        let mut world = World::new();
        world.commit(LAPTOP, 1, 1);

        if with_cutoff {
            world.revoke_phone();
        } else {
            world.revoke_phone_with(Vec::new());
        }

        for (record, version) in [(1, 2), (5, 1)] {
            let written = envelope(PHONE, record, version, RECORDS_KEY);
            let commit = push(
                world.feed.head(),
                claiming(&world.identity, PHONE, 2),
                PHONE,
                world.space.head(),
                vec![written.clone()],
            );
            let expected = Error::RevokedWriter {
                subject: Subject::Commit,
                seq: 2,
                device_id: PHONE.id(),
                last_seq: with_cutoff.then_some(1),
            };

            assert_rejected(&world, std::slice::from_ref(&commit), expected.clone());
            assert_push_rejected(&world, &commit, expected);
            assert!(check(&world, &written).is_err());
        }
    }
}

#[test]
fn an_envelope_is_not_accepted_from_a_history_a_new_revocation_rejects() {
    let mut world = World::new();
    let before = world.cutoff();
    world.commit(PHONE, 1, 1);
    world.revoke_phone_with(vec![before]);

    assert_eq!(
        check(&world, &world.log[0].records[0].clone()),
        Err(Error::RevokedWriter {
            subject: Subject::Commit,
            seq: 1,
            device_id: PHONE.id(),
            last_seq: Some(0),
        })
    );
}

#[test]
fn an_envelope_is_not_accepted_below_a_cutoff_not_reached() {
    let mut world = World::new();
    world.commit(LAPTOP, 1, 1);
    let mut ahead = world.cutoff();
    ahead.last_feed_seq = 2;
    ahead.last_feed_head = Hash::new([9; 32]);
    world.revoke_phone_with(vec![ahead]);

    assert_eq!(
        check(&world, &world.log[0].records[0].clone()),
        Err(Error::CutoffNotReached {
            subject: Subject::Commit,
            seq: 2,
            head: 1,
        })
    );
}

#[test]
fn a9_a_fork_at_the_next_seq_is_rejected() {
    let base = world();
    let mut real = base.clone();
    real.commit(LAPTOP, 1, 2);
    let mut fork = base.clone();
    fork.commit(PHONE, 2, 2);
    fork.commit(PHONE, 2, 3);
    let forked = fork.log[3].clone();
    assert_eq!(head_of(&fork.log[2]).seq, real.feed.head().seq);

    assert_rejected(
        &real,
        std::slice::from_ref(&forked),
        Error::PrevMismatch {
            subject: Subject::Commit,
            seq: 4,
        },
    );
    assert_ne!(
        real.feed.head(),
        Head {
            seq: 3,
            hash: forked.commit.prev,
        }
    );
}

/// A device that has not noticed a rotation writes after its records were
/// rewritten, under the key about to be retired.
#[test]
fn b2_a_late_commit_under_the_old_key_is_refused_during_a_rotation() {
    let mut world = world();
    world.rotate();
    let record = envelope(PHONE, 1, 2, RECORDS_KEY);
    let late = world.next(PHONE, vec![record.clone()]);
    let expected = Error::RecordKeyNotUsable {
        seq: 3,
        record_id: record_id(1),
        key_id: key_id(RECORDS_KEY),
    };

    assert_push_rejected(&world, &late, expected.clone());

    world
        .feed
        .apply(&[late.commit], &world.space, &world.identity)
        .unwrap();
    assert_eq!(check(&world, &record), Err(expected));
}

#[test]
fn a_commit_from_before_a_rotation_keeps_its_old_key() {
    let mut world = world();
    let old = world.log[0].records[0].clone();
    world.rotate();

    assert_eq!(check(&world, &old), Ok(()));
}

/// The revoked device holds every key introduced before its revocation.
#[test]
fn the_server_refuses_a_key_older_than_a_revocation() {
    let mut world = world();
    world.revoke_phone();
    let stale = world.next(LAPTOP, vec![envelope(LAPTOP, 3, 1, RECORDS_KEY)]);
    let predates = Error::KeyPredatesRevocation {
        seq: 3,
        key_id: key_id(RECORDS_KEY),
        revocation_seq: 3,
    };

    assert_push_rejected(&world, &stale, predates);

    // An entry that claims not to have seen the revocation does not help.
    let mut claimed = world.clone();
    let entry = space_entry(
        claimed.space.head(),
        claiming(&claimed.identity, LAPTOP, 2),
        LAPTOP,
        introduce(NEW_KEY, KeyPurpose::Records),
    );
    claimed
        .space
        .extend(std::slice::from_ref(&entry), &claimed.identity)
        .unwrap();
    let under_it = claimed.next(LAPTOP, vec![envelope(LAPTOP, 3, 1, NEW_KEY)]);
    assert_push_rejected(
        &claimed,
        &under_it,
        Error::KeyPredatesRevocation {
            seq: 3,
            key_id: key_id(NEW_KEY),
            revocation_seq: 3,
        },
    );

    world.rotate();
    world.commit(LAPTOP, 3, 1);
}

/// The server writes to its database between the check and the state change.
#[test]
fn a_push_is_checked_without_changing_the_feed() {
    let world = world();
    let good = world.next(LAPTOP, vec![envelope(LAPTOP, 3, 1, RECORDS_KEY)]);
    let bad = world.next(LAPTOP, vec![envelope(LAPTOP, 3, 1, IDS_KEY)]);
    let mut feed = world.feed.clone();

    assert_eq!(
        feed.check_push(&good, &world.space, &world.identity),
        Ok(())
    );
    assert_eq!(
        feed.check_push(&bad, &world.space, &world.identity),
        Err(Error::RecordKeyNotUsable {
            seq: 3,
            record_id: record_id(3),
            key_id: key_id(IDS_KEY),
        })
    );
    assert_eq!(feed, world.feed);
    assert_eq!(
        feed.apply_push(&good, &world.space, &world.identity),
        Ok(())
    );
    assert_eq!(feed.head(), head_of(&good));
}
