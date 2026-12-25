#![allow(clippy::unwrap_used)]

use dbflux_sync_protocol::{AccountId, Hash, Head, KeyCommitment, KeyPurpose, SpaceEntry, SpaceOp};

use super::SpaceChain;
use crate::{
    IdentityChain,
    error::{Error, Subject},
    test_support::{
        By, IDS_KEY, LAPTOP, NEW_KEY, PHONE, RECORDS_KEY, TABLET, World, account, add, append,
        author, claiming, commitment, cutoff, genesis_entry, head_after, introduce, key_id,
        laptop_chain, new_space_entries, retire, space_entry, space_id, uuid,
    },
};

const SUBJECT: Subject = Subject::SpaceEntry;

fn assert_rejected(world: &World, entries: &[SpaceEntry], expected: Error) {
    let mut space = world.space.clone();

    assert_eq!(space.extend(entries, &world.identity), Err(expected));
    assert_eq!(space, world.space);
}

#[test]
fn keys_are_usable_between_introduction_and_retirement() {
    let mut world = World::new();
    world.space_op(LAPTOP, introduce(NEW_KEY, KeyPurpose::Records));
    world.space_op(PHONE, retire(RECORDS_KEY));

    let usable = |key, seq| {
        world
            .space
            .key_usable(&key_id(key), KeyPurpose::Records, seq)
    };

    assert!(!usable(RECORDS_KEY, 1));
    assert!(usable(RECORDS_KEY, 2));
    assert!(usable(RECORDS_KEY, 4));
    assert!(!usable(RECORDS_KEY, 5));
    assert!(!usable(NEW_KEY, 3));
    assert!(usable(NEW_KEY, 5));
    assert!(!usable(NEW_KEY, 6));
    assert!(!usable(IDS_KEY, 5));
    assert_eq!(world.space.head().seq, 5);
    assert_eq!(world.space.hash_at(5), Some(world.space.head().hash));
}

#[test]
fn a1_a_space_created_by_another_account_is_rejected() {
    let other = AccountId::new(uuid(0xbb));
    let theirs = IdentityChain::genesis(other, &genesis_entry(other, TABLET)).unwrap();
    let invented = new_space_entries(&theirs, TABLET);
    let mine = World::new().identity;

    assert_eq!(
        SpaceChain::open(space_id(), &invented, &mine),
        Err(Error::ForeignAccount {
            subject: SUBJECT,
            seq: 1,
            account_id: other,
        })
    );
    assert_ne!(other, account());
}

#[test]
fn an_empty_space_chain_is_rejected() {
    let identity = World::new().identity;

    assert_eq!(
        SpaceChain::open(space_id(), &[], &identity),
        Err(Error::NotNext {
            subject: SUBJECT,
            expected: 1,
            found: 0,
        })
    );
}

#[test]
fn an_entry_must_extend_the_head_and_be_signed_by_its_author() {
    let world = World::new();
    let head = world.space.head();
    let op = || introduce(NEW_KEY, KeyPurpose::Records);
    let skipped = space_entry(
        Head {
            seq: 4,
            hash: head.hash,
        },
        world.author(LAPTOP),
        LAPTOP,
        op(),
    );
    let forked = space_entry(
        Head {
            seq: 3,
            hash: Hash::new([9; 32]),
        },
        world.author(LAPTOP),
        LAPTOP,
        op(),
    );
    let forged = space_entry(head, world.author(LAPTOP), PHONE, op());

    assert_rejected(
        &world,
        &[skipped],
        Error::NotNext {
            subject: SUBJECT,
            expected: 4,
            found: 5,
        },
    );
    assert_rejected(
        &world,
        &[forked],
        Error::PrevMismatch {
            subject: SUBJECT,
            seq: 4,
        },
    );
    assert_rejected(
        &world,
        &[forged],
        Error::BadSignature {
            subject: SUBJECT,
            seq: 4,
        },
    );
}

#[test]
fn a_batch_with_one_bad_entry_applies_none() {
    let world = World::new();
    let good = world.next_space(LAPTOP, introduce(NEW_KEY, KeyPurpose::Records));
    let retired = space_entry(
        head_after(&good),
        world.author(LAPTOP),
        LAPTOP,
        retire(RECORDS_KEY),
    );
    let bad = space_entry(
        head_after(&retired),
        world.author(LAPTOP),
        PHONE,
        retire(NEW_KEY),
    );

    assert_rejected(
        &world,
        &[good, retired, bad],
        Error::BadSignature {
            subject: SUBJECT,
            seq: 6,
        },
    );
}

#[test]
fn the_identity_seq_of_entries_never_goes_back() {
    let mut world = World::new();
    append(&mut world.identity, By::Device(LAPTOP), add(TABLET));
    world.space_op(LAPTOP, introduce(NEW_KEY, KeyPurpose::Audit));
    let older = space_entry(
        world.space.head(),
        claiming(&world.identity, PHONE, 2),
        PHONE,
        retire(NEW_KEY),
    );

    assert_rejected(
        &world,
        &[older],
        Error::IdentitySeqWentBack {
            subject: SUBJECT,
            seq: 5,
        },
    );
}

#[test]
fn key_entries_that_break_a_key_rule_are_rejected() {
    let world = World::new();
    let cases = [
        (
            introduce(RECORDS_KEY, KeyPurpose::Audit),
            Error::KeyIdReused {
                seq: 4,
                key_id: key_id(RECORDS_KEY),
            },
        ),
        (
            introduce(NEW_KEY, KeyPurpose::RecordIds),
            Error::SecondRecordIdsKey {
                seq: 4,
                key_id: key_id(NEW_KEY),
            },
        ),
        (
            retire(IDS_KEY),
            Error::RecordIdsKeyRetired {
                seq: 4,
                key_id: key_id(IDS_KEY),
            },
        ),
    ];

    for (op, expected) in cases {
        let entry = world.next_space(LAPTOP, op);
        assert_rejected(&world, &[entry], expected);
    }

    let second_create = world.next_space(LAPTOP, SpaceOp::Create {});
    let mut space = world.space.clone();
    assert!(matches!(
        space.extend(&[second_create], &world.identity),
        Err(Error::Malformed { seq: 4, .. })
    ));
    assert_eq!(space, world.space);
}

#[test]
fn a2_a_revoked_device_cannot_write_above_its_cutoff_with_an_older_identity_seq() {
    let mut world = World::new();
    world.revoke_phone();
    let entry = space_entry(
        world.space.head(),
        claiming(&world.identity, PHONE, 2),
        PHONE,
        introduce(NEW_KEY, KeyPurpose::Records),
    );

    assert_rejected(
        &world,
        &[entry],
        Error::RevokedWriter {
            subject: SUBJECT,
            seq: 4,
            device_id: PHONE.id(),
            last_seq: Some(3),
        },
    );
}

#[test]
fn a2_a_revoked_device_writes_nothing_in_a_space_without_a_cutoff() {
    let mut world = World::new();
    world.space_op(PHONE, introduce(NEW_KEY, KeyPurpose::Audit));
    world.revoke_phone_with(Vec::new());

    assert_eq!(
        SpaceChain::open(space_id(), &world.entries, &world.identity),
        Err(Error::RevokedWriter {
            subject: SUBJECT,
            seq: 4,
            device_id: PHONE.id(),
            last_seq: None,
        })
    );
}

#[test]
fn a3_replaced_entries_below_the_cutoff_are_rejected() {
    let mut world = World::new();
    let base = world.clone();
    world.space_op(PHONE, introduce(NEW_KEY, KeyPurpose::Audit));
    world.revoke_phone();

    let replaced = space_entry(
        base.space.head(),
        claiming(&world.identity, PHONE, 2),
        PHONE,
        introduce(0x66, KeyPurpose::Audit),
    );
    let mut victim = base.space.clone();

    assert_eq!(
        victim.extend(&[replaced], &world.identity),
        Err(Error::CutoffHashMismatch {
            subject: SUBJECT,
            seq: 4,
        })
    );
    assert_eq!(victim, base.space);
}

#[test]
fn a_chain_that_does_not_reach_a_cutoff_is_rejected() {
    let mut world = World::new();
    let short = world.entries.clone();
    world.space_op(PHONE, introduce(NEW_KEY, KeyPurpose::Audit));
    world.revoke_phone();

    assert_eq!(
        SpaceChain::open(space_id(), &short, &world.identity),
        Err(Error::CutoffNotReached {
            subject: SUBJECT,
            seq: 4,
            head: 3,
        })
    );
    SpaceChain::open(space_id(), &world.entries, &world.identity).unwrap();
}

#[test]
fn a5_entries_above_a_cutoff_learned_later_are_reported() {
    let mut world = World::new();
    let before = world.cutoff();
    world.space_op(PHONE, introduce(NEW_KEY, KeyPurpose::Audit));
    world.revoke_phone_with(vec![before]);
    let expected = Err(Error::RevokedWriter {
        subject: SUBJECT,
        seq: 4,
        device_id: PHONE.id(),
        last_seq: Some(3),
    });

    assert_eq!(world.space.clone().check_cutoffs(&world.identity), expected);
    assert_eq!(world.space.clone().extend(&[], &world.identity), expected);
}

#[test]
fn a_cutoff_keeps_the_entries_below_it() {
    let mut world = World::new();
    world.space_op(PHONE, introduce(NEW_KEY, KeyPurpose::Audit));
    world.revoke_phone();
    world.space_op(LAPTOP, retire(NEW_KEY));

    let rebuilt = SpaceChain::open(space_id(), &world.entries, &world.identity).unwrap();
    assert_eq!(rebuilt, world.space);
}

#[test]
fn a_cutoff_of_another_space_does_not_apply() {
    let mut world = World::new();
    let mut other = cutoff(world.space.head(), world.feed.head());
    other.space_id = dbflux_sync_protocol::SpaceId::new(uuid(0x12));
    world.revoke_phone_with(vec![other]);

    world.space.clone().check_cutoffs(&world.identity).unwrap();
    let entry = space_entry(
        world.space.head(),
        author(&world.identity, LAPTOP),
        LAPTOP,
        introduce(NEW_KEY, KeyPurpose::Records),
    );
    world.space.extend(&[entry], &world.identity).unwrap();
}

#[test]
fn only_an_introduced_key_that_is_not_retired_is_retired() {
    let mut world = World::new();
    let unknown = world.next_space(LAPTOP, retire(NEW_KEY));
    assert_rejected(
        &world,
        &[unknown],
        Error::RetiredKeyUnknown {
            seq: 4,
            key_id: key_id(NEW_KEY),
        },
    );

    world.space_op(LAPTOP, retire(RECORDS_KEY));
    let again = world.next_space(LAPTOP, retire(RECORDS_KEY));
    assert_rejected(
        &world,
        &[again],
        Error::KeyAlreadyRetired {
            seq: 5,
            key_id: key_id(RECORDS_KEY),
        },
    );
}

#[test]
fn the_shape_of_every_entry_is_checked_before_any_is_applied() {
    let world = World::new();
    let forged = space_entry(
        world.space.head(),
        world.author(LAPTOP),
        PHONE,
        introduce(NEW_KEY, KeyPurpose::Records),
    );
    let mut late = world.next_space(LAPTOP, retire(RECORDS_KEY));
    late.created_at_ms = 1 << 53;
    late.seq = 5;

    let mut space = world.space.clone();
    assert!(matches!(
        space.extend(&[forged, late], &world.identity),
        Err(Error::Malformed { seq: 5, .. })
    ));
    assert_eq!(space, world.space);
}

#[test]
fn a_new_revocation_is_checked_against_the_entries_already_held() {
    let mut world = World::new();
    let before = world.cutoff();
    world.space_op(PHONE, introduce(NEW_KEY, KeyPurpose::Audit));
    world.revoke_phone_with(vec![before]);
    let next = world.next_space(LAPTOP, retire(NEW_KEY));

    for batch in [&[next][..], &[]] {
        assert_rejected(
            &world,
            batch,
            Error::RevokedWriter {
                subject: SUBJECT,
                seq: 4,
                device_id: PHONE.id(),
                last_seq: Some(3),
            },
        );
    }
}

#[test]
fn the_cutoff_of_another_space_allows_nothing_here() {
    let mut world = World::new();
    let mut other = world.cutoff();
    other.space_id = dbflux_sync_protocol::SpaceId::new(uuid(0x12));
    other.last_space_seq = 100;
    world.revoke_phone_with(vec![other]);
    let entry = space_entry(
        world.space.head(),
        claiming(&world.identity, PHONE, 2),
        PHONE,
        introduce(NEW_KEY, KeyPurpose::Records),
    );

    assert_rejected(
        &world,
        &[entry],
        Error::RevokedWriter {
            subject: SUBJECT,
            seq: 4,
            device_id: PHONE.id(),
            last_seq: None,
        },
    );
}

#[test]
fn a_key_is_usable_only_for_its_purpose() {
    let world = World::new();
    let usable = |purpose| world.space.key_usable(&key_id(RECORDS_KEY), purpose, 3);

    assert!(usable(KeyPurpose::Records));
    assert!(!usable(KeyPurpose::Audit));
    assert!(!usable(KeyPurpose::RecordIds));
}

#[test]
fn a_key_reports_the_identity_seq_of_the_entry_that_introduced_it() {
    let mut world = World::new();
    world.revoke_phone();
    world.space_op(LAPTOP, introduce(NEW_KEY, KeyPurpose::Records));
    let introduced = |key| world.space.introducing_identity_seq(&key_id(key));

    assert_eq!(introduced(RECORDS_KEY), Some(2));
    assert_eq!(introduced(NEW_KEY), Some(3));
    assert_eq!(introduced(0x99), None);
}

#[test]
fn the_lists_a_rotation_needs() {
    use crate::test_support::{IDS_KEY, NEW_KEY, RECORDS_KEY, World, key_id};
    let mut world = World::new();
    let records = |byte| (key_id(byte), dbflux_sync_protocol::KeyPurpose::Records);
    let ids = (key_id(IDS_KEY), dbflux_sync_protocol::KeyPurpose::RecordIds);

    assert_eq!(world.space.unretired_keys(), [records(RECORDS_KEY), ids]);
    assert_eq!(world.space.newest_records_key(1), None);
    assert_eq!(world.space.newest_records_key(3), Some(key_id(RECORDS_KEY)));
    assert_eq!(world.space.newest_records_key(4), None);

    world.rotate();
    assert_eq!(world.space.newest_records_key(3), Some(key_id(RECORDS_KEY)));
    assert_eq!(world.space.newest_records_key(4), Some(key_id(NEW_KEY)));

    world.space_op(
        crate::test_support::LAPTOP,
        crate::test_support::retire(RECORDS_KEY),
    );
    assert_eq!(world.space.unretired_keys(), [ids, records(NEW_KEY)]);

    // Retiring the newest does not bring an older one back.
    world.space_op(
        crate::test_support::LAPTOP,
        crate::test_support::retire(NEW_KEY),
    );
    assert_eq!(world.space.newest_records_key(6), None);
}

#[test]
fn a_reader_is_given_the_commitment_of_each_introduced_key() {
    let mut world = World::new();

    for key in [RECORDS_KEY, IDS_KEY] {
        assert_eq!(
            world.space.key_commitment(&key_id(key)),
            Some(commitment(key))
        );
    }
    assert_eq!(world.space.key_commitment(&key_id(NEW_KEY)), None);

    world.space_op(LAPTOP, introduce(NEW_KEY, KeyPurpose::Records));
    world.space_op(LAPTOP, retire(RECORDS_KEY));

    assert_eq!(
        world.space.key_commitment(&key_id(NEW_KEY)),
        Some(commitment(NEW_KEY))
    );
    assert_eq!(
        world.space.key_commitment(&key_id(RECORDS_KEY)),
        Some(commitment(RECORDS_KEY))
    );
}

#[test]
fn a_changed_commitment_breaks_the_signature_and_the_hash() {
    let world = World::new();
    let entry = world.next_space(LAPTOP, introduce(NEW_KEY, KeyPurpose::Records));
    let mut changed = entry.clone();
    let SpaceOp::IntroduceKey { commitment, .. } = &mut changed.op else {
        unreachable!("built as introduce_key")
    };
    let mut bytes = *commitment.as_bytes();
    bytes[31] ^= 1;
    *commitment = KeyCommitment::new(bytes);

    assert_ne!(head_after(&changed), head_after(&entry));
    assert_rejected(
        &world,
        &[changed],
        Error::BadSignature {
            subject: SUBJECT,
            seq: 4,
        },
    );
}

#[test]
fn a_page_may_end_below_a_cutoff_and_the_whole_chain_may_not() {
    let mut world = World::new();
    world.space_op(LAPTOP, introduce(NEW_KEY, KeyPurpose::Records));
    world.revoke_phone();
    let (first, rest) = world.entries.split_at(2);

    assert!(SpaceChain::open(space_id(), first, &world.identity).is_err());
    let mut space = SpaceChain::open_page(space_id(), first, &world.identity).unwrap();
    assert!(matches!(
        space.extend(&[], &world.identity),
        Err(Error::CutoffNotReached { .. })
    ));

    space.extend_page(rest, &world.identity).unwrap();
    space.extend(&[], &world.identity).unwrap();
    assert_eq!(space.head(), world.space.head());
}

#[test]
fn a_page_still_breaks_no_cutoff() {
    let mut world = World::new();
    let cut = world.space.head();
    world.space_op(PHONE, introduce(NEW_KEY, KeyPurpose::Records));
    world.revoke_phone_with(vec![cutoff(cut, world.feed.head())]);

    let result = SpaceChain::open_page(space_id(), &world.entries, &world.identity);

    assert!(
        matches!(result, Err(Error::RevokedWriter { .. })),
        "{result:?}"
    );
}

#[test]
fn a_prefix_is_the_chain_as_it_was_at_that_entry() {
    let world = World::new();
    let identity = &world.identity;
    // Written before the phone was added: their `identity_seq` is lower.
    let mut entries = new_space_entries(&laptop_chain(), LAPTOP);
    let ops = [
        (PHONE, introduce(NEW_KEY, KeyPurpose::Records)),
        (LAPTOP, retire(RECORDS_KEY)),
    ];
    for (writer, op) in ops {
        let head = head_after(entries.last().unwrap());
        entries.push(space_entry(head, author(identity, writer), writer, op));
    }
    let chain = SpaceChain::open(space_id(), &entries, identity).unwrap();

    for (seq, held) in (1..=entries.len()).map(|held| (held as u64, &entries[..held])) {
        let opened = SpaceChain::open(space_id(), held, identity).unwrap();
        assert_eq!(chain.prefix(seq), Some(opened), "{seq}");
    }
    assert_eq!(chain.prefix(0), None);
    assert_eq!(chain.prefix(chain.head().seq + 1), None);
}

#[test]
fn a_prefix_goes_on_only_with_the_entry_that_followed_it() {
    let world = World::new();
    let mut entries = new_space_entries(&world.identity, LAPTOP);
    let last = entries.pop().unwrap();
    let before = entries.pop().unwrap();
    let mut prefix = world.space.prefix(before.seq - 1).unwrap();

    assert_eq!(
        prefix.extend(std::slice::from_ref(&last), &world.identity),
        Err(Error::NotNext {
            subject: SUBJECT,
            expected: before.seq,
            found: last.seq,
        })
    );
    prefix.extend(&[before, last], &world.identity).unwrap();
}
