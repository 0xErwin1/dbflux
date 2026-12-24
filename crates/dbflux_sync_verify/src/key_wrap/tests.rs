#![allow(clippy::unwrap_used)]

use dbflux_sync_protocol::{
    AccountId, DeviceId, Hash, Head, KeyPurpose, KeyRecipient, KeyWrap, WrappedKey,
};

use super::{Reader, verify_key_wrap};
use crate::{
    IdentityChain,
    error::{Error, Subject},
    test_support::{
        By, Dev, IDS_KEY, LAPTOP, NEW_KEY, PHONE, RECORDS_KEY, RECOVERY_SEED, TABLET, World,
        account, add, append, author, claiming, genesis_entry, introduce, key_id, key_wrap,
        recovery_kem, retire, set_recovery, sign, space_id, uuid,
    },
};

const PHONE_READS: Reader = Reader::Device(DeviceId::new(uuid::Uuid::from_bytes([2; 16])));

fn to_device(dev: Dev) -> KeyRecipient {
    KeyRecipient::Device {
        account_id: account(),
        device_id: dev.id(),
    }
}

fn to_recovery() -> KeyRecipient {
    KeyRecipient::Recovery {
        account_id: account(),
        recovery_kem_public: recovery_kem(RECOVERY_SEED),
    }
}

/// The laptop wraps the records key at the current heads.
fn wrap(world: &World, recipient: KeyRecipient) -> KeyWrap {
    key_wrap(
        world.author(LAPTOP),
        LAPTOP,
        recipient,
        RECORDS_KEY,
        KeyPurpose::Records,
        world.space.head(),
    )
}

fn check(world: &World, wrap: &KeyWrap, reader: Reader) -> Result<(), Error> {
    verify_key_wrap(wrap, &world.space, &world.identity, reader)
}

#[test]
fn a_device_and_a_recovery_reader_accept_their_wraps() {
    let world = World::new();

    assert_eq!(
        check(&world, &wrap(&world, to_device(PHONE)), PHONE_READS),
        Ok(())
    );
    assert_eq!(
        check(&world, &wrap(&world, to_recovery()), Reader::Recovery),
        Ok(())
    );
}

#[test]
fn a7_a_wrap_for_another_reader_is_rejected() {
    let world = World::new();
    let other = AccountId::new(uuid(0xbb));
    let cases = [
        (to_device(LAPTOP), PHONE_READS),
        (to_recovery(), PHONE_READS),
        (to_device(PHONE), Reader::Recovery),
        (
            KeyRecipient::Recovery {
                account_id: other,
                recovery_kem_public: recovery_kem(RECOVERY_SEED),
            },
            Reader::Recovery,
        ),
        (
            KeyRecipient::Device {
                account_id: other,
                device_id: PHONE.id(),
            },
            PHONE_READS,
        ),
    ];

    for (recipient, reader) in cases {
        assert_eq!(
            check(&world, &wrap(&world, recipient), reader),
            Err(Error::WrapNotForReader { seq: 3 })
        );
    }
}

#[test]
fn a7_a_wrap_from_a_device_revoked_later_is_rejected() {
    let mut world = World::new();
    let sent = key_wrap(
        world.author(PHONE),
        PHONE,
        to_recovery(),
        RECORDS_KEY,
        KeyPurpose::Records,
        world.space.head(),
    );
    assert_eq!(check(&world, &sent, Reader::Recovery), Ok(()));

    world.revoke_phone();

    assert_eq!(
        check(&world, &sent, Reader::Recovery),
        Err(Error::WrapSenderRevoked {
            seq: 3,
            device_id: PHONE.id(),
        })
    );
}

#[test]
fn a7_a_wrap_of_a_retired_key_is_rejected() {
    let mut world = World::new();
    let old = wrap(&world, to_recovery());
    world.space_op(LAPTOP, introduce(NEW_KEY, KeyPurpose::Records));
    world.space_op(LAPTOP, retire(RECORDS_KEY));

    assert_eq!(
        check(&world, &old, Reader::Recovery),
        Err(Error::WrapKeyRetired {
            seq: 3,
            key_id: key_id(RECORDS_KEY),
        })
    );
}

#[test]
fn a7_a_wrap_with_another_purpose_is_rejected() {
    let world = World::new();
    let wrap = key_wrap(
        world.author(LAPTOP),
        LAPTOP,
        to_recovery(),
        IDS_KEY,
        KeyPurpose::Records,
        world.space.head(),
    );

    assert_eq!(
        check(&world, &wrap, Reader::Recovery),
        Err(Error::WrapPurposeMismatch {
            seq: 3,
            key_id: key_id(IDS_KEY),
        })
    );
}

#[test]
fn a_wrap_of_a_key_not_introduced_by_its_space_seq_is_rejected() {
    let mut world = World::new();
    let before = world.space.head();
    world.space_op(LAPTOP, introduce(NEW_KEY, KeyPurpose::Records));
    let early = key_wrap(
        world.author(LAPTOP),
        LAPTOP,
        to_recovery(),
        NEW_KEY,
        KeyPurpose::Records,
        before,
    );

    assert_eq!(
        check(&world, &early, Reader::Recovery),
        Err(Error::WrapKeyNotIntroduced {
            seq: 3,
            key_id: key_id(NEW_KEY),
        })
    );
}

#[test]
fn a_wrap_must_name_the_verified_space_head() {
    let world = World::new();
    let at = |seq, hash| {
        key_wrap(
            world.author(LAPTOP),
            LAPTOP,
            to_recovery(),
            RECORDS_KEY,
            KeyPurpose::Records,
            Head { seq, hash },
        )
    };

    assert_eq!(
        check(&world, &at(3, Hash::new([9; 32])), Reader::Recovery),
        Err(Error::SpaceHeadMismatch {
            subject: Subject::KeyWrap,
            seq: 3,
            space_seq: 3,
        })
    );
    assert_eq!(
        check(&world, &at(4, world.space.head().hash), Reader::Recovery),
        Err(Error::UnknownSpaceSeq {
            subject: Subject::KeyWrap,
            seq: 4,
            space_seq: 4,
        })
    );
}

#[test]
fn a_wrap_needs_a_valid_sender_and_signature() {
    let mut world = World::new();
    append(&mut world.identity, By::Device(LAPTOP), add(TABLET));
    let from = |sender, signer| {
        key_wrap(
            sender,
            signer,
            to_recovery(),
            RECORDS_KEY,
            KeyPurpose::Records,
            world.space.head(),
        )
    };

    // Not yet in the chain at the identity seq it claims.
    assert_eq!(
        check(
            &world,
            &from(claiming(&world.identity, TABLET, 2), TABLET),
            Reader::Recovery
        ),
        Err(Error::AuthorDeviceNotActive {
            subject: Subject::KeyWrap,
            seq: 3,
            device_id: TABLET.id(),
        })
    );
    // The server signs in the laptop's name.
    assert_eq!(
        check(
            &world,
            &from(author(&world.identity, LAPTOP), Dev(0xee)),
            Reader::Recovery
        ),
        Err(Error::BadSignature {
            subject: Subject::KeyWrap,
            seq: 3,
        })
    );
}

#[test]
fn a1_a_wrap_from_an_invented_account_is_rejected() {
    let world = World::new();
    let other = AccountId::new(uuid(0xbb));
    let theirs = IdentityChain::genesis(other, &genesis_entry(other, TABLET)).unwrap();
    let wrap = key_wrap(
        author(&theirs, TABLET),
        TABLET,
        to_recovery(),
        RECORDS_KEY,
        KeyPurpose::Records,
        world.space.head(),
    );

    assert_eq!(
        check(&world, &wrap, Reader::Recovery),
        Err(Error::ForeignAccount {
            subject: Subject::KeyWrap,
            seq: 3,
            account_id: other,
        })
    );
}

#[test]
fn a_wrap_against_a_space_chain_short_of_a_cutoff_is_rejected() {
    let mut world = World::new();
    let wrap = wrap(&world, to_recovery());
    let mut ahead = world.cutoff();
    ahead.last_space_seq = 4;
    world.revoke_phone_with(vec![ahead]);

    assert_eq!(
        check(&world, &wrap, Reader::Recovery),
        Err(Error::CutoffNotReached {
            subject: Subject::SpaceEntry,
            seq: 4,
            head: 3,
        })
    );
}

#[test]
fn a_well_signed_wrap_with_a_bad_shape_is_rejected() {
    let world = World::new();

    for len in [0, 1025] {
        let mut wrap = wrap(&world, to_recovery());
        wrap.wrapped = WrappedKey::new(vec![1; len]);
        let input = wrap.signature_input(&space_id()).unwrap();
        wrap.signature = sign(&LAPTOP.signing_key(), &input);

        assert!(matches!(
            check(&world, &wrap, Reader::Recovery),
            Err(Error::Malformed {
                subject: Subject::KeyWrap,
                seq: 3,
                ..
            })
        ));
    }
}

#[test]
fn a_wrap_is_not_checked_against_a_stale_or_foreign_identity_chain() {
    let mut world = World::new();
    let older = world.identity.clone();
    append(&mut world.identity, By::Device(LAPTOP), add(TABLET));
    world.space_op(LAPTOP, introduce(NEW_KEY, KeyPurpose::Records));
    let wrap = wrap(&world, to_recovery());
    let other = AccountId::new(uuid(0xbb));
    let foreign = IdentityChain::genesis(other, &genesis_entry(other, TABLET)).unwrap();

    assert_eq!(
        verify_key_wrap(&wrap, &world.space, &older, Reader::Recovery),
        Err(Error::StaleIdentityChain { seq: 3 })
    );
    assert_eq!(
        verify_key_wrap(&wrap, &world.space, &foreign, Reader::Recovery),
        Err(Error::OtherAccount {
            expected: account(),
            found: other,
        })
    );
}

#[test]
fn a_wrap_to_a_new_device_ends_with_its_senders_revocation() {
    let mut world = World::new();
    append(&mut world.identity, By::Device(PHONE), add(TABLET));
    let reader = Reader::Device(TABLET.id());
    let from = |world: &World, sender| {
        key_wrap(
            world.author(sender),
            sender,
            to_device(TABLET),
            RECORDS_KEY,
            KeyPurpose::Records,
            world.space.head(),
        )
    };
    let approved = from(&world, PHONE);
    assert_eq!(check(&world, &approved, reader), Ok(()));

    world.revoke_phone();

    assert_eq!(
        check(&world, &approved, reader),
        Err(Error::WrapSenderRevoked {
            seq: 3,
            device_id: PHONE.id(),
        })
    );
    assert_eq!(check(&world, &from(&world, LAPTOP), reader), Ok(()));
}

#[test]
fn a7_a_wrap_for_a_replaced_phrase_is_rejected() {
    let mut world = World::new();
    let old = wrap(&world, to_recovery());
    assert_eq!(check(&world, &old, Reader::Recovery), Ok(()));

    append(&mut world.identity, By::Device(LAPTOP), set_recovery(91));
    let new = wrap(
        &world,
        KeyRecipient::Recovery {
            account_id: account(),
            recovery_kem_public: recovery_kem(91),
        },
    );

    assert_eq!(
        check(&world, &old, Reader::Recovery),
        Err(Error::WrapNotForReader { seq: 3 })
    );
    assert_eq!(check(&world, &new, Reader::Recovery), Ok(()));
}

#[test]
fn a_wrap_ahead_of_the_readers_space_chain_is_behind_not_forged() {
    let mut world = World::new();
    let behind = world.space.clone();
    world.rotate();
    let ahead = key_wrap(
        world.author(LAPTOP),
        LAPTOP,
        to_recovery(),
        NEW_KEY,
        KeyPurpose::Records,
        world.space.head(),
    );

    assert_eq!(
        verify_key_wrap(&ahead, &behind, &world.identity, Reader::Recovery),
        Err(Error::UnknownSpaceSeq {
            subject: Subject::KeyWrap,
            seq: 4,
            space_seq: 4,
        })
    );
    assert_eq!(check(&world, &ahead, Reader::Recovery), Ok(()));
}
