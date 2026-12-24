//! One test per numbered check of the commit rules.

use dbflux_sync_protocol::{Commit, Error as ProtocolError, Hash, Head, KeyPurpose};

use super::assert_rejected;
use crate::{
    Feed, SpaceChain,
    error::{Error, Subject},
    test_support::{
        By, Dev, LAPTOP, NEW_KEY, PHONE, RECORDS_KEY, TABLET, World, add, append, claiming,
        envelope, head_of, introduce, push, record_id, retire, sign, space_id, uuid,
    },
};

const SUBJECT: Subject = Subject::Commit;

/// Two commits applied: record 1 at version 1 by the laptop, record 2 by the phone.
fn world() -> World {
    let mut world = World::new();
    world.commit(LAPTOP, 1, 1);
    world.commit(PHONE, 2, 1);
    world
}

fn write(writer: Dev) -> Vec<dbflux_sync_protocol::RecordEnvelope> {
    vec![envelope(writer, 3, 1, RECORDS_KEY)]
}

#[test]
fn check1_a_commit_must_extend_the_applied_head() {
    let world = world();
    let head = world.feed.head();
    let on = |at| {
        push(
            at,
            world.author(LAPTOP),
            LAPTOP,
            world.space.head(),
            write(LAPTOP),
        )
    };
    let skipped = on(Head {
        seq: 3,
        hash: head.hash,
    });
    let forked = on(Head {
        seq: 2,
        hash: Hash::new([9; 32]),
    });

    assert_rejected(
        &world,
        &[skipped],
        Error::NotNext {
            subject: SUBJECT,
            expected: 3,
            found: 4,
        },
    );
    assert_rejected(
        &world,
        &[forked],
        Error::PrevMismatch {
            subject: SUBJECT,
            seq: 3,
        },
    );
}

#[test]
fn a9_an_older_feed_is_rejected() {
    let world = world();

    assert_rejected(
        &world,
        &world.log[..1],
        Error::NotNext {
            subject: SUBJECT,
            expected: 3,
            found: 1,
        },
    );
}

#[test]
fn a9_a_fork_of_the_applied_feed_is_rejected() {
    let mut fork = World::new();
    fork.commit(PHONE, 7, 1);
    fork.commit(PHONE, 8, 1);
    fork.commit(PHONE, 9, 1);

    assert_rejected(
        &world(),
        &fork.log[2..],
        Error::PrevMismatch {
            subject: SUBJECT,
            seq: 3,
        },
    );
}

#[test]
fn a_batch_with_one_bad_commit_applies_none() {
    let world = world();
    let good = world.next(LAPTOP, write(LAPTOP));
    let repeated = push(
        head_of(&good),
        world.author(LAPTOP),
        LAPTOP,
        world.space.head(),
        write(LAPTOP),
    );

    assert_rejected(
        &world,
        &[good, repeated],
        Error::VersionNotNext {
            seq: 4,
            record_id: record_id(3),
            expected: 2,
            found: 1,
        },
    );
}

#[test]
fn check2_the_author_must_be_valid() {
    let mut world = world();
    append(&mut world.identity, By::Device(LAPTOP), add(TABLET));
    let by = |author, signer| {
        push(
            world.feed.head(),
            author,
            signer,
            world.space.head(),
            write(signer),
        )
    };

    let mut beyond = world.author(LAPTOP);
    beyond.identity_seq = 4;
    assert_rejected(
        &world,
        &[by(beyond, LAPTOP)],
        Error::UnknownIdentitySeq {
            subject: SUBJECT,
            seq: 3,
            identity_seq: 4,
        },
    );

    let mut other_head = world.author(LAPTOP);
    other_head.identity_head = Hash::new([9; 32]);
    assert_rejected(
        &world,
        &[by(other_head, LAPTOP)],
        Error::IdentityHeadMismatch {
            subject: SUBJECT,
            seq: 3,
            identity_seq: 3,
        },
    );

    assert_rejected(
        &world,
        &[by(claiming(&world.identity, TABLET, 2), TABLET)],
        Error::AuthorDeviceNotActive {
            subject: SUBJECT,
            seq: 3,
            device_id: TABLET.id(),
        },
    );

    let mut foreign = world.author(LAPTOP);
    foreign.account_id = dbflux_sync_protocol::AccountId::new(uuid(0xbb));
    let mut records = write(LAPTOP);
    records[0].account_id = foreign.account_id;
    let commit = push(
        world.feed.head(),
        foreign.clone(),
        LAPTOP,
        world.space.head(),
        records,
    );
    assert_rejected(
        &world,
        &[commit],
        Error::ForeignAccount {
            subject: SUBJECT,
            seq: 3,
            account_id: foreign.account_id,
        },
    );
}

#[test]
fn check2_the_identity_seq_never_goes_back() {
    let mut world = world();
    append(&mut world.identity, By::Device(LAPTOP), add(TABLET));
    world.commit(TABLET, 4, 1);
    let older = push(
        world.feed.head(),
        claiming(&world.identity, PHONE, 2),
        PHONE,
        world.space.head(),
        write(PHONE),
    );

    assert_rejected(
        &world,
        &[older],
        Error::IdentitySeqWentBack {
            subject: SUBJECT,
            seq: 4,
        },
    );
}

#[test]
fn check3_the_space_position_must_be_verified_and_never_go_back() {
    let mut world = World::new();
    let created = world.space.head();
    world.space_op(LAPTOP, introduce(NEW_KEY, KeyPurpose::Audit));
    world.commit(LAPTOP, 1, 1);
    let at = |space_at| {
        push(
            world.feed.head(),
            world.author(LAPTOP),
            LAPTOP,
            space_at,
            write(LAPTOP),
        )
    };

    assert_rejected(&world, &[at(created)], Error::SpaceSeqWentBack { seq: 2 });
    assert_rejected(
        &world,
        &[at(Head {
            seq: 4,
            hash: Hash::new([9; 32]),
        })],
        Error::SpaceHeadMismatch {
            subject: SUBJECT,
            seq: 2,
            space_seq: 4,
        },
    );
    assert_rejected(
        &world,
        &[at(Head {
            seq: 5,
            hash: world.space.head().hash,
        })],
        Error::UnknownSpaceSeq {
            subject: SUBJECT,
            seq: 2,
            space_seq: 5,
        },
    );
}

#[test]
fn check4_the_commit_signature_must_be_the_authors() {
    let world = world();
    let forged = push(
        world.feed.head(),
        world.author(LAPTOP),
        Dev(0xee),
        world.space.head(),
        write(LAPTOP),
    );

    assert_rejected(
        &world,
        &[forged],
        Error::BadSignature {
            subject: SUBJECT,
            seq: 3,
        },
    );
}

#[test]
fn check5_a9_a_record_version_neither_skips_nor_repeats() {
    let world = world();

    for version in [1, 3] {
        let commit = world.next(LAPTOP, vec![envelope(LAPTOP, 1, version, RECORDS_KEY)]);

        assert_rejected(
            &world,
            &[commit],
            Error::VersionNotNext {
                seq: 3,
                record_id: record_id(1),
                expected: 2,
                found: version,
            },
        );
    }

    let commit = world.next(LAPTOP, vec![envelope(LAPTOP, 3, 2, RECORDS_KEY)]);
    assert_rejected(
        &world,
        &[commit],
        Error::VersionNotNext {
            seq: 3,
            record_id: record_id(3),
            expected: 1,
            found: 2,
        },
    );
}

#[test]
fn check3_no_record_is_written_before_the_space_has_a_record_ids_key() {
    let mut world = World::new();
    let without_ids = &world.entries[..2];
    world.space = SpaceChain::open(space_id(), without_ids, &world.identity).unwrap();
    world.feed = Feed::new(&world.space);
    let early_head = world.space.head();
    let early = world.next(LAPTOP, write(LAPTOP));
    let expected = Error::RecordIdsKeyMissing {
        seq: 1,
        space_seq: 2,
    };

    assert_rejected(&world, &[early], expected.clone());

    // Still rejected once the key exists, for a commit that predates it.
    world
        .space
        .extend(&world.entries[2..], &world.identity)
        .unwrap();
    let predates = push(
        world.feed.head(),
        world.author(LAPTOP),
        LAPTOP,
        early_head,
        write(LAPTOP),
    );
    assert_rejected(&world, &[predates], expected);
    world.commit(LAPTOP, 3, 1);
}

#[test]
fn a_well_signed_commit_with_a_bad_shape_is_rejected() {
    let world = world();
    let mut push = world.next(LAPTOP, write(LAPTOP));
    let commit: &mut Commit = &mut push.commit;
    commit.created_at_ms = 1 << 53;
    let input = commit.signature_input(&space_id()).unwrap();
    commit.signature = sign(&LAPTOP.signing_key(), &input);

    assert_rejected(
        &world,
        &[push],
        Error::Malformed {
            subject: SUBJECT,
            seq: 3,
            source: ProtocolError::TimestampOutOfRange {
                field: "created_at_ms",
                value: 1 << 53,
            },
        },
    );
}

#[test]
fn the_shape_of_the_whole_batch_is_checked_first() {
    let world = world();
    let mut forged = world.next(LAPTOP, write(LAPTOP));
    forged.commit.signature = dbflux_sync_protocol::Signature::new([1; 64]);
    let mut empty = world.next(LAPTOP, write(LAPTOP));
    empty.commit.records.clear();

    assert_rejected(
        &world,
        &[forged, empty],
        Error::Malformed {
            subject: SUBJECT,
            seq: 3,
            source: ProtocolError::EmptyCommit,
        },
    );
}

#[test]
fn a_server_refuses_a_commit_behind_the_space_head_that_a_reader_accepts() {
    let mut world = world();
    let before = world.space.head();
    world.space_op(LAPTOP, introduce(NEW_KEY, KeyPurpose::Records));
    world.space_op(LAPTOP, retire(RECORDS_KEY));
    let behind = push(
        world.feed.head(),
        world.author(LAPTOP),
        LAPTOP,
        before,
        write(LAPTOP),
    );
    let mut server = world.feed.clone();

    assert_eq!(
        server.apply_push(&behind, &world.space, &world.identity),
        Err(Error::SpaceSeqNotHead {
            seq: 3,
            space_seq: 3,
            head: 5,
        })
    );
    assert_eq!(server, world.feed);

    let mut reader = world.feed.clone();
    assert_eq!(
        reader.apply(
            std::slice::from_ref(&behind.commit),
            &world.space,
            &world.identity
        ),
        Ok(())
    );
    assert_eq!(reader.head(), head_of(&behind));
}

/// Joining (README "Enrollment"): the heads a new device is told are looked up in
/// the chains it verified itself.
#[test]
fn a_told_head_is_checked_against_each_verified_chain() {
    let world = world();
    let identity = world.identity.head();
    let space = world.space.head();
    let feed = world.feed.head();

    assert_eq!(world.identity.hash_at(identity.seq), Some(identity.hash));
    assert_eq!(world.space.hash_at(space.seq), Some(space.hash));
    assert_eq!(world.feed.hash_at(feed.seq), Some(feed.hash));
    assert_eq!(world.feed.hash_at(1), Some(head_of(&world.log[0]).hash));

    // Each chain ends before the named seq.
    assert_eq!(world.identity.hash_at(identity.seq + 1), None);
    assert_eq!(world.space.hash_at(space.seq + 1), None);
    assert_eq!(world.feed.hash_at(feed.seq + 1), None);

    // Only the feed has an empty head.
    assert_eq!(world.feed.hash_at(0), Some(Hash::ZERO));
    assert_eq!(Feed::new(&world.space).hash_at(0), Some(Hash::ZERO));
    assert_eq!(Feed::new(&world.space).hash_at(1), None);
    assert_eq!(world.identity.hash_at(0), None);
    assert_eq!(world.space.hash_at(0), None);
}

/// Reads race with other devices (README "Reading"): a position beyond what the
/// reader has, or an envelope newer than it knows, has its own error, and the
/// same message passes after fetching. A forgery still fails then.
#[test]
fn b3_a_reader_that_is_behind_hears_so_and_succeeds_after_fetching() {
    let mut server = world();
    let mut client = server.clone();

    append(&mut server.identity, By::Device(LAPTOP), add(TABLET));
    server.commit(TABLET, 3, 1);
    let under_new_identity = server.log[2].commit.clone();
    let apply = |client: &mut World, commit: &dbflux_sync_protocol::Commit| {
        client.feed.apply(
            std::slice::from_ref(commit),
            &client.space,
            &client.identity,
        )
    };

    assert_eq!(
        apply(&mut client, &under_new_identity),
        Err(Error::UnknownIdentitySeq {
            subject: SUBJECT,
            seq: 3,
            identity_seq: 3,
        })
    );
    client.identity = server.identity.clone();
    assert_eq!(apply(&mut client, &under_new_identity), Ok(()));

    server.space_op(LAPTOP, introduce(NEW_KEY, KeyPurpose::Records));
    server.commit(LAPTOP, 3, 2);
    let newer = server.log[3].records[0].clone();
    let under_new_key = server.log[3].commit.clone();

    assert_eq!(
        client
            .feed
            .verify_envelope(&newer, &client.space, &client.identity),
        Err(Error::WrongRecordVersion {
            seq: 3,
            record_id: record_id(3),
            expected: 1,
            found: 2,
        })
    );
    assert_eq!(
        apply(&mut client, &under_new_key),
        Err(Error::UnknownSpaceSeq {
            subject: SUBJECT,
            seq: 4,
            space_seq: 4,
        })
    );
    client.space = server.space.clone();
    assert_eq!(apply(&mut client, &under_new_key), Ok(()));
    assert_eq!(
        client
            .feed
            .verify_envelope(&newer, &client.space, &client.identity),
        Ok(())
    );
}
