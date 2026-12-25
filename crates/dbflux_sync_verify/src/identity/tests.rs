#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use dbflux_sync_protocol::{
    AccountId, Error as ProtocolError, Hash, IdentityEntry, IdentityOp, PublicKey, Signature,
    Signer, UnsignedIdentityEntry,
};

use super::IdentityChain;
use crate::{
    error::{Error, Subject},
    test_support::{
        By, Dev, LAPTOP, PHONE, RECOVERY_SEED, TABLET, account, add, append, genesis_entry, key,
        laptop_chain, next_entry, public, recovery_kem, revoke, set_recovery, sign, signed_entry,
        two_device_chain, uuid,
    },
};

const SUBJECT: Subject = Subject::IdentityEntry;

/// The entry is rejected with `expected` and the chain keeps its state.
fn assert_rejected(
    chain: &IdentityChain,
    entry: &dbflux_sync_protocol::IdentityEntry,
    expected: Error,
) {
    let mut after = chain.clone();

    assert_eq!(after.extend(entry), Err(expected));
    assert_eq!(&after, chain);
}

#[test]
fn several_devices_join_and_each_is_active_from_its_entry() {
    let mut chain = two_device_chain();
    append(&mut chain, By::Device(PHONE), add(TABLET));

    assert_eq!(chain.head().seq, 3);
    assert_eq!(chain.hash_at(3), Some(chain.head().hash));
    assert_eq!(chain.hash_at(0), None);
    assert_eq!(chain.hash_at(4), None);
    assert!(chain.is_active_at(&LAPTOP.id(), 1));
    assert!(!chain.is_active_at(&PHONE.id(), 1));
    assert!(chain.is_active_at(&PHONE.id(), 2));
    assert!(chain.is_active_at(&TABLET.id(), 3));
    assert!(!chain.is_active_at(&TABLET.id(), 4));
    assert_eq!(chain.revocation(&TABLET.id()), None);
}

#[test]
fn a_revocation_ends_a_device_and_reports_the_wipe_order() {
    for wipe in [false, true] {
        let mut chain = two_device_chain();
        append(
            &mut chain,
            By::Device(LAPTOP),
            revoke(PHONE, wipe, Vec::new()),
        );

        assert!(chain.is_active_at(&PHONE.id(), 2));
        assert!(!chain.is_active_at(&PHONE.id(), 3));

        let revocation = chain.revocation(&PHONE.id()).unwrap();
        assert_eq!((revocation.seq, revocation.wipe), (3, wipe));
    }
}

#[test]
fn a_device_joins_with_the_recovery_phrase() {
    let mut chain = laptop_chain();
    assert_eq!(chain.recovery_sign_public(), public(&key(RECOVERY_SEED)));

    append(&mut chain, By::Recovery(RECOVERY_SEED), add(PHONE));
    append(
        &mut chain,
        By::Recovery(RECOVERY_SEED),
        revoke(LAPTOP, false, Vec::new()),
    );

    assert!(chain.is_active_at(&PHONE.id(), 3));
    assert!(!chain.is_active_at(&LAPTOP.id(), 3));
}

#[test]
fn a_genesis_signed_by_another_key_is_rejected() {
    let other = AccountId::new(uuid(0xbb));
    let entry = genesis_entry(account(), LAPTOP);

    assert_eq!(
        IdentityChain::genesis(other, &entry),
        Err(Error::BadSignature {
            subject: SUBJECT,
            seq: 1
        })
    );
}

#[test]
fn a_chain_cannot_start_above_the_genesis() {
    let entry = signed_entry(
        account(),
        2,
        Hash::new([9; 32]),
        By::Device(LAPTOP),
        add(PHONE),
    );

    assert_eq!(
        IdentityChain::genesis(account(), &entry),
        Err(Error::NotNext {
            subject: SUBJECT,
            expected: 1,
            found: 2
        })
    );
}

#[test]
fn a_malformed_entry_is_rejected() {
    let chain = laptop_chain();
    let entry = next_entry(&chain, By::Recovery(RECOVERY_SEED), set_recovery(91));

    assert_rejected(
        &chain,
        &entry,
        Error::Malformed {
            subject: SUBJECT,
            seq: 2,
            source: ProtocolError::RecoverySignerNotAllowed { op: "set_recovery" },
        },
    );
}

#[test]
fn an_entry_must_extend_the_head() {
    let chain = two_device_chain();
    let head = chain.head();
    let skipped = signed_entry(account(), 4, head.hash, By::Device(LAPTOP), add(TABLET));
    let forked = signed_entry(
        account(),
        3,
        Hash::new([9; 32]),
        By::Device(LAPTOP),
        add(TABLET),
    );

    assert_rejected(
        &chain,
        &skipped,
        Error::NotNext {
            subject: SUBJECT,
            expected: 3,
            found: 4,
        },
    );
    assert_rejected(
        &chain,
        &forked,
        Error::PrevMismatch {
            subject: SUBJECT,
            seq: 3,
        },
    );
}

#[test]
fn a_signer_must_be_an_active_device() {
    let chain = laptop_chain();
    let entry = next_entry(&chain, By::Device(PHONE), add(TABLET));

    assert_rejected(
        &chain,
        &entry,
        Error::SignerNotActive {
            seq: 2,
            device_id: PHONE.id(),
        },
    );
}

#[test]
fn only_an_active_device_is_revoked() {
    let mut chain = two_device_chain();
    append(
        &mut chain,
        By::Device(LAPTOP),
        revoke(PHONE, false, Vec::new()),
    );

    for target in [PHONE, TABLET] {
        let entry = next_entry(&chain, By::Device(LAPTOP), revoke(target, true, Vec::new()));

        assert_rejected(
            &chain,
            &entry,
            Error::RevokedDeviceNotActive {
                seq: 4,
                device_id: target.id(),
            },
        );
    }
}

#[test]
fn a6_a_revoked_device_cannot_order_a_wipe() {
    let mut chain = two_device_chain();
    append(
        &mut chain,
        By::Device(LAPTOP),
        revoke(PHONE, false, Vec::new()),
    );
    let wipe = next_entry(&chain, By::Device(PHONE), revoke(LAPTOP, true, Vec::new()));

    assert_rejected(
        &chain,
        &wipe,
        Error::SignerNotActive {
            seq: 4,
            device_id: PHONE.id(),
        },
    );
    assert_eq!(chain.revocation(&LAPTOP.id()), None);
}

#[test]
fn a6_the_server_cannot_order_a_wipe() {
    let chain = two_device_chain();
    let as_device = next_entry(&chain, By::Forged(LAPTOP), revoke(PHONE, true, Vec::new()));
    let as_recovery = next_entry(&chain, By::Recovery(0xee), revoke(PHONE, true, Vec::new()));

    for entry in [as_device, as_recovery] {
        assert_rejected(
            &chain,
            &entry,
            Error::BadSignature {
                subject: SUBJECT,
                seq: 3,
            },
        );
    }
}

#[test]
fn a6_another_account_naming_the_same_device_cannot_order_a_wipe() {
    let chain = two_device_chain();
    let other = AccountId::new(uuid(0xbb));
    let mut theirs = IdentityChain::genesis(other, &genesis_entry(other, TABLET)).unwrap();
    append(&mut theirs, By::Device(TABLET), add(PHONE));
    let their_wipe = append(
        &mut theirs,
        By::Device(TABLET),
        revoke(PHONE, true, Vec::new()),
    );

    assert_rejected(
        &chain,
        &their_wipe,
        Error::PrevMismatch {
            subject: SUBJECT,
            seq: 3,
        },
    );

    // Spliced onto this chain's head, but signed for their account.
    let head = chain.head();
    let spliced = signed_entry(
        other,
        3,
        head.hash,
        By::Device(LAPTOP),
        revoke(PHONE, true, Vec::new()),
    );

    assert_rejected(
        &chain,
        &spliced,
        Error::BadSignature {
            subject: SUBJECT,
            seq: 3,
        },
    );
    assert_eq!(chain.revocation(&PHONE.id()), None);
}

#[test]
fn a8_a_device_id_is_never_reused() {
    let mut chain = two_device_chain();
    append(
        &mut chain,
        By::Device(LAPTOP),
        revoke(PHONE, false, Vec::new()),
    );

    for (dev, by) in [
        (PHONE, By::Device(LAPTOP)),
        (LAPTOP, By::Recovery(RECOVERY_SEED)),
    ] {
        let entry = next_entry(&chain, by, add(dev));

        assert_rejected(
            &chain,
            &entry,
            Error::DeviceIdReused {
                seq: 4,
                device_id: dev.id(),
            },
        );
    }
}

#[test]
fn a8_a_replaced_recovery_key_signs_nothing() {
    let mut chain = laptop_chain();
    append(&mut chain, By::Device(LAPTOP), set_recovery(91));
    let old = next_entry(&chain, By::Recovery(RECOVERY_SEED), add(PHONE));

    assert_rejected(
        &chain,
        &old,
        Error::BadSignature {
            subject: SUBJECT,
            seq: 3,
        },
    );
    append(&mut chain, By::Recovery(91), add(PHONE));
    assert_eq!(chain.recovery_sign_public(), public(&key(91)));
}

#[test]
fn a10_a_device_that_has_not_seen_a_revocation_accepts_the_fork_and_then_rejects_the_real_chain() {
    let mut real = two_device_chain();
    let mut victim = real.clone();
    let revocation = append(
        &mut real,
        By::Device(LAPTOP),
        revoke(PHONE, false, Vec::new()),
    );
    let later = append(&mut real, By::Device(LAPTOP), add(TABLET));

    let fork = next_entry(&victim, By::Device(PHONE), revoke(LAPTOP, true, Vec::new()));
    assert_eq!(victim.extend(&fork), Ok(()));
    assert!(matches!(
        fork.op,
        IdentityOp::RevokeDevice { wipe: true, .. }
    ));

    assert_rejected(
        &victim,
        &revocation,
        Error::NotNext {
            subject: SUBJECT,
            expected: 4,
            found: 3,
        },
    );
    assert_rejected(
        &victim,
        &later,
        Error::PrevMismatch {
            subject: SUBJECT,
            seq: 4,
        },
    );
}

#[test]
fn a_well_signed_genesis_with_a_bad_shape_is_rejected() {
    let mut entry = genesis_entry(account(), LAPTOP);
    entry.signer = dbflux_sync_protocol::Signer::Device {
        device_id: PHONE.id(),
    };
    let input = entry.signature_input(&account()).unwrap();
    entry.signature = crate::test_support::sign(&LAPTOP.signing_key(), &input);

    assert_eq!(
        IdentityChain::genesis(account(), &entry),
        Err(Error::Malformed {
            subject: SUBJECT,
            seq: 1,
            source: ProtocolError::GenesisSignerMismatch,
        })
    );
}

/// The device the server made up.
const SERVER: Dev = Dev(0xee);

fn victim_recovery() -> PublicKey {
    public(&key(RECOVERY_SEED))
}

fn acceptance_of(entry: &IdentityEntry) -> Signature {
    match &entry.op {
        IdentityOp::Genesis {
            recovery_acceptance,
            ..
        }
        | IdentityOp::SetRecovery {
            recovery_acceptance,
            ..
        } => *recovery_acceptance,
        other => panic!("{other:?} names no recovery key"),
    }
}

fn server_genesis_op(recovery_acceptance: Signature) -> IdentityOp {
    IdentityOp::Genesis {
        first_device: SERVER.entry(),
        recovery_sign_public: victim_recovery(),
        recovery_kem_public: recovery_kem(RECOVERY_SEED),
        recovery_acceptance,
    }
}

fn victim_set_recovery_op(recovery_acceptance: Signature) -> IdentityOp {
    IdentityOp::SetRecovery {
        recovery_sign_public: victim_recovery(),
        recovery_kem_public: recovery_kem(RECOVERY_SEED),
        recovery_acceptance,
    }
}

/// `entry`'s acceptance input signed by `signer`: what someone without the
/// recovery phrase can produce for exactly this entry.
fn accepted_by(account_id: AccountId, mut entry: IdentityEntry, signer: Dev) -> Signature {
    entry.signature = Signature::new([0; 64]);
    let input = entry.acceptance_input(&account_id).unwrap().unwrap();

    sign(&signer.signing_key(), &input)
}

/// Every acceptance someone without the victim's phrase has for `entry`.
fn forged_acceptances(account_id: AccountId, entry: &IdentityEntry) -> Vec<Signature> {
    let real_genesis = genesis_entry(account(), LAPTOP);
    let real_chain = IdentityChain::genesis(account(), &real_genesis).unwrap();
    let real_change = next_entry(&real_chain, By::Device(LAPTOP), set_recovery(RECOVERY_SEED));

    vec![
        Signature::new([7; 64]),
        acceptance_of(&real_genesis),
        acceptance_of(&real_change),
        accepted_by(account_id, entry.clone(), SERVER),
    ]
}

#[test]
fn a1_an_invented_account_cannot_name_the_victims_recovery_key() {
    for account_id in [AccountId::new(uuid(0xbb)), account()] {
        let build = |acceptance| {
            signed_entry(
                account_id,
                1,
                Hash::ZERO,
                By::Device(SERVER),
                server_genesis_op(acceptance),
            )
        };
        let draft = build(Signature::new([0; 64]));

        for acceptance in forged_acceptances(account_id, &draft) {
            assert_eq!(
                IdentityChain::genesis(account_id, &build(acceptance)),
                Err(Error::BadRecoveryAcceptance { seq: 1 })
            );
        }
    }
}

#[test]
fn a1_an_attackers_account_cannot_change_to_the_victims_recovery_key() {
    for account_id in [AccountId::new(uuid(0xbb)), account()] {
        let chain = IdentityChain::genesis(account_id, &genesis_entry(account_id, SERVER)).unwrap();
        let build = |acceptance| {
            next_entry(
                &chain,
                By::Device(SERVER),
                victim_set_recovery_op(acceptance),
            )
        };
        let draft = build(Signature::new([0; 64]));

        for acceptance in forged_acceptances(account_id, &draft) {
            assert_rejected(
                &chain,
                &build(acceptance),
                Error::BadRecoveryAcceptance { seq: 2 },
            );
        }
    }
}

#[test]
fn a_later_valid_entry_does_not_cover_an_unaccepted_one() {
    let mut chain = laptop_chain();
    let unaccepted = next_entry(
        &chain,
        By::Device(LAPTOP),
        victim_set_recovery_op(Signature::new([7; 64])),
    );
    let after = signed_entry(
        account(),
        3,
        crate::crypto::sha256(&unaccepted.hash_input(&account()).unwrap()),
        By::Device(LAPTOP),
        set_recovery(91),
    );

    assert_rejected(&chain, &unaccepted, Error::BadRecoveryAcceptance { seq: 2 });
    assert_rejected(
        &chain,
        &after,
        Error::NotNext {
            subject: SUBJECT,
            expected: 2,
            found: 3,
        },
    );
    append(&mut chain, By::Device(LAPTOP), set_recovery(91));
}

type Edit = fn(&mut UnsignedIdentityEntry);

/// The same entry with one thing changed about where the recovery key saw it.
fn elsewhere(entry: &IdentityEntry, edit: Edit) -> UnsignedIdentityEntry {
    let mut moved = UnsignedIdentityEntry {
        seq: entry.seq,
        prev: entry.prev,
        signer: entry.signer.clone(),
        created_at_ms: entry.created_at_ms,
        op: entry.op.clone(),
    };
    edit(&mut moved);
    moved
}

#[test]
fn an_acceptance_holds_only_where_it_was_made() {
    let chain = two_device_chain();
    let honest = next_entry(&chain, By::Device(LAPTOP), set_recovery(91));
    let other = AccountId::new(uuid(0xbb));
    let moves: [(AccountId, Edit); 4] = [
        (account(), |entry| entry.seq += 1),
        (account(), |entry| entry.prev = Hash::new([9; 32])),
        (account(), |entry| {
            entry.signer = Signer::Device {
                device_id: PHONE.id(),
            };
        }),
        (other, |_| {}),
    ];

    for (signed_for, edit) in moves {
        let input = elsewhere(&honest, edit)
            .acceptance_input(&signed_for)
            .unwrap()
            .unwrap();
        let mut op = honest.op.clone();
        if let IdentityOp::SetRecovery {
            recovery_acceptance,
            ..
        } = &mut op
        {
            *recovery_acceptance = sign(&key(91), &input);
        }

        assert_rejected(
            &chain,
            &next_entry(&chain, By::Device(LAPTOP), op),
            Error::BadRecoveryAcceptance { seq: 3 },
        );
    }

    assert_eq!(chain.clone().extend(&honest), Ok(()));
}

#[test]
fn a_genesis_acceptance_does_not_hold_for_another_first_device() {
    let real = genesis_entry(account(), LAPTOP);
    let swapped = signed_entry(
        account(),
        1,
        Hash::ZERO,
        By::Device(LAPTOP),
        IdentityOp::Genesis {
            first_device: dbflux_sync_protocol::DeviceEntry {
                kem_public: PublicKey::new([9; 32]),
                ..LAPTOP.entry()
            },
            recovery_sign_public: victim_recovery(),
            recovery_kem_public: recovery_kem(RECOVERY_SEED),
            recovery_acceptance: acceptance_of(&real),
        },
    );

    assert_eq!(
        IdentityChain::genesis(account(), &swapped),
        Err(Error::BadRecoveryAcceptance { seq: 1 })
    );
}

/// The neutral point: a signature of all zeros but `R` passes a lax verifier for
/// any message.
#[test]
fn a_small_order_recovery_key_accepts_nothing() {
    let mut neutral = [0; 32];
    neutral[0] = 1;
    let mut signature = [0; 64];
    signature[0] = 1;
    let chain = laptop_chain();
    let entry = next_entry(
        &chain,
        By::Device(LAPTOP),
        IdentityOp::SetRecovery {
            recovery_sign_public: PublicKey::new(neutral),
            recovery_kem_public: recovery_kem(RECOVERY_SEED),
            recovery_acceptance: Signature::new(signature),
        },
    );

    assert_rejected(&chain, &entry, Error::BadRecoveryAcceptance { seq: 2 });
}

/// README "Joining" and "Approval": the caller compares the whole entry, not
/// only the signing key.
#[test]
fn the_entry_a_device_was_added_with_is_readable() {
    let mut chain = two_device_chain();

    assert_eq!(chain.device_entry(&LAPTOP.id()), Some(&LAPTOP.entry()));
    assert_eq!(chain.device_entry(&PHONE.id()), Some(&PHONE.entry()));
    assert_eq!(chain.device_entry(&TABLET.id()), None);

    append(
        &mut chain,
        By::Device(LAPTOP),
        revoke(PHONE, false, Vec::new()),
    );
    assert_eq!(chain.device_entry(&PHONE.id()), Some(&PHONE.entry()));
}

/// The server would otherwise choose where the space keys are sealed to.
#[test]
fn the_recovery_kem_key_is_covered_by_the_acceptance() {
    let chain = laptop_chain();
    let mut entry = next_entry(&chain, By::Device(LAPTOP), set_recovery(91));
    if let IdentityOp::SetRecovery {
        recovery_kem_public,
        ..
    } = &mut entry.op
    {
        *recovery_kem_public = PublicKey::new([9; 32]);
    }
    let input = entry.signature_input(&account()).unwrap();
    entry.signature = sign(&LAPTOP.signing_key(), &input);

    assert_rejected(&chain, &entry, Error::BadRecoveryAcceptance { seq: 2 });
}

#[test]
fn the_lists_a_revocation_and_a_rotation_need() {
    let mut chain = two_device_chain();
    assert_eq!(chain.newest_revocation_seq(), None);
    assert!(chain.active_devices().eq([&LAPTOP.entry(), &PHONE.entry()]));

    append(
        &mut chain,
        By::Device(LAPTOP),
        revoke(PHONE, false, Vec::new()),
    );
    append(&mut chain, By::Device(LAPTOP), add(TABLET));
    assert_eq!(chain.newest_revocation_seq(), Some(3));
    assert!(
        chain
            .active_devices()
            .eq([&LAPTOP.entry(), &TABLET.entry()])
    );

    append(
        &mut chain,
        By::Device(LAPTOP),
        revoke(TABLET, false, Vec::new()),
    );
    assert_eq!(chain.newest_revocation_seq(), Some(5));
}

#[test]
fn a_phrase_is_the_newest_only_with_both_of_its_keys() {
    let mut chain = laptop_chain();
    let old = (public(&key(RECOVERY_SEED)), recovery_kem(RECOVERY_SEED));
    let new = (public(&key(91)), recovery_kem(91));
    assert!(chain.has_recovery_keys(&old.0, &old.1));

    append(&mut chain, By::Device(LAPTOP), set_recovery(91));

    assert!(chain.has_recovery_keys(&new.0, &new.1));
    assert_eq!(chain.recovery_kem_public(), new.1);
    for (sign, kem) in [old, (new.0, old.1), (old.0, new.1)] {
        assert!(!chain.has_recovery_keys(&sign, &kem));
    }
}

#[test]
fn the_chain_says_who_added_each_device_and_who_set_the_phrase() {
    let mut chain = two_device_chain();
    let laptop = Signer::Device {
        device_id: LAPTOP.id(),
    };
    let phone = Signer::Device {
        device_id: PHONE.id(),
    };
    assert_eq!(chain.added_by(&LAPTOP.id()), Some(laptop.clone()));
    assert_eq!(chain.added_by(&PHONE.id()), Some(laptop.clone()));
    assert_eq!(chain.added_by(&TABLET.id()), None);
    assert_eq!(chain.recovery_set_by(), laptop);

    append(&mut chain, By::Recovery(RECOVERY_SEED), add(TABLET));
    append(&mut chain, By::Device(PHONE), set_recovery(91));
    append(
        &mut chain,
        By::Device(LAPTOP),
        revoke(PHONE, false, Vec::new()),
    );

    assert_eq!(chain.added_by(&TABLET.id()), Some(Signer::Recovery));
    assert_eq!(chain.added_by(&PHONE.id()), Some(laptop));
    assert_eq!(chain.recovery_set_by(), phone);
}
