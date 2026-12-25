#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use dbflux_sync_protocol::{
    AccountId, DeviceEntry, Error as ProtocolError, Hash, IdentityEntry, IdentityOp, PublicKey,
    Signature, Signer, UnacceptedOp, UnsignedIdentityEntry, recovery_authorization_input,
};

use ed25519_dalek::Verifier as _;

use super::IdentityChain;
use crate::{
    error::{Error, Subject},
    test_support::{
        By, Change, Dev, LAPTOP, PHONE, RECOVERY_SEED, TABLET, account, add, append, genesis_entry,
        key, laptop_chain, next_entry, public, recovery_kem, replace_recovery, revoke,
        set_recovery, sign, signed_entry, two_device_chain, uuid,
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
        recovery_authorization: Signature::new([7; 64]),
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
            recovery_authorization: Signature::new([7; 64]),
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
    // The genesis set the first recovery key: there was no phrase before it.
    assert_eq!(chain.recovery_set_by(), None);

    append(&mut chain, By::Recovery(RECOVERY_SEED), add(TABLET));
    append(&mut chain, By::Device(PHONE), set_recovery(91));
    append(
        &mut chain,
        By::Device(LAPTOP),
        revoke(PHONE, false, Vec::new()),
    );

    assert_eq!(chain.added_by(&TABLET.id()), Some(Signer::Recovery));
    assert_eq!(chain.added_by(&PHONE.id()), Some(laptop));
    assert_eq!(chain.recovery_set_by(), Some(phone));
}

/// The encodings of the points of small order, as libsodium lists them in
/// `has_small_order`: of the X25519 `u` coordinate and of an Ed25519 point. Each
/// also counts with the top bit set.
const SMALL_ORDER_KEM: [&str; 7] = [
    "0000000000000000000000000000000000000000000000000000000000000000",
    "0100000000000000000000000000000000000000000000000000000000000000",
    "e0eb7a7c3b41b8ae1656e3faf19fc46ada098deb9c32b1fd866205165f49b800",
    "5f9c95bca3508c24b1d0b1559c83ef5b04445cc4581c8e86d8224eddd09f1157",
    "ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
    "edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
    "eeffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
];

const SMALL_ORDER_SIGN: [&str; 7] = [
    "0000000000000000000000000000000000000000000000000000000000000000",
    "0100000000000000000000000000000000000000000000000000000000000000",
    "26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc05",
    "c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac037a",
    "ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
    "edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
    "eeffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
];

fn small_order(list: [&str; 7]) -> impl Iterator<Item = PublicKey> {
    list.into_iter().flat_map(|hex| {
        let bytes: [u8; 32] = std::array::from_fn(|index| {
            u8::from_str_radix(&hex[index * 2..index * 2 + 2], 16).unwrap()
        });
        let mut high = bytes;
        high[31] |= 0x80;

        [PublicKey::new(bytes), PublicKey::new(high)]
    })
}

fn small_order_at(seq: u64, field: &'static str) -> Error {
    Error::SmallOrderKey { seq, field }
}

#[test]
fn a_device_with_a_small_order_kem_key_is_not_added() {
    for kem_public in small_order(SMALL_ORDER_KEM) {
        let mut chain = laptop_chain();
        let before = chain.clone();
        let device = DeviceEntry {
            kem_public,
            ..PHONE.entry()
        };
        let entry = next_entry(&chain, By::Device(LAPTOP), IdentityOp::AddDevice { device });

        assert_eq!(chain.extend(&entry), Err(small_order_at(2, "kem_public")));
        assert_eq!(chain, before);
    }
}

#[test]
fn a_device_with_a_small_order_sign_key_is_not_added() {
    for sign_public in small_order(SMALL_ORDER_SIGN) {
        let mut chain = laptop_chain();
        let before = chain.clone();
        let device = DeviceEntry {
            sign_public,
            ..PHONE.entry()
        };
        let entry = next_entry(&chain, By::Device(LAPTOP), IdentityOp::AddDevice { device });

        assert_eq!(chain.extend(&entry), Err(small_order_at(2, "sign_public")));
        assert_eq!(chain, before);
    }
}

fn genesis_with(first_device: DeviceEntry, recovery_kem_public: PublicKey) -> IdentityEntry {
    let change = Change::Accepted {
        op: UnacceptedOp::Genesis {
            first_device,
            recovery_sign_public: public(&key(RECOVERY_SEED)),
            recovery_kem_public,
        },
        by_seed: RECOVERY_SEED,
    };

    signed_entry(account(), 1, Hash::ZERO, By::Device(LAPTOP), change)
}

#[test]
fn a_genesis_whose_device_has_a_small_order_kem_key_is_refused() {
    for kem_public in small_order(SMALL_ORDER_KEM) {
        let device = DeviceEntry {
            kem_public,
            ..LAPTOP.entry()
        };
        let entry = genesis_with(device, recovery_kem(RECOVERY_SEED));

        assert_eq!(
            IdentityChain::genesis(account(), &entry),
            Err(small_order_at(1, "kem_public"))
        );
    }
}

#[test]
fn a_genesis_with_a_small_order_recovery_kem_key_is_refused() {
    for recovery_kem_public in small_order(SMALL_ORDER_KEM) {
        let entry = genesis_with(LAPTOP.entry(), recovery_kem_public);

        assert_eq!(
            IdentityChain::genesis(account(), &entry),
            Err(small_order_at(1, "recovery_kem_public"))
        );
    }
}

#[test]
fn a_small_order_recovery_kem_key_is_not_set() {
    for recovery_kem_public in small_order(SMALL_ORDER_KEM) {
        let mut chain = laptop_chain();
        let before = chain.clone();
        let change = Change::Replacement {
            from_seed: RECOVERY_SEED,
            recovery_sign_public: public(&key(91)),
            recovery_kem_public,
            by_seed: 91,
        };
        let entry = next_entry(&chain, By::Device(LAPTOP), change);

        assert_eq!(
            chain.extend(&entry),
            Err(small_order_at(2, "recovery_kem_public"))
        );
        assert_eq!(chain, before);
    }
}

// The recovery signing key has to sign its own acceptance, and the strict check
// of that signature already refuses a key of small order.
#[test]
fn a_small_order_recovery_sign_key_cannot_accept() {
    for recovery_sign_public in small_order(SMALL_ORDER_SIGN) {
        let mut chain = laptop_chain();
        let change = Change::Replacement {
            from_seed: RECOVERY_SEED,
            recovery_sign_public,
            recovery_kem_public: recovery_kem(91),
            by_seed: 91,
        };
        let entry = next_entry(&chain, By::Device(LAPTOP), change);

        assert_eq!(
            chain.extend(&entry),
            Err(Error::BadRecoveryAcceptance { seq: 2 })
        );
    }
}

/// A `set_recovery` to the phrase of 91, accepted by it, with `authorization`.
fn replacing_with(chain: &IdentityChain, authorization: Signature) -> IdentityEntry {
    let change = Change::Accepted {
        op: UnacceptedOp::SetRecovery {
            recovery_sign_public: public(&key(91)),
            recovery_kem_public: recovery_kem(91),
            recovery_authorization: authorization,
        },
        by_seed: 91,
    };

    next_entry(chain, By::Device(LAPTOP), change)
}

#[test]
fn a_device_without_the_phrase_in_force_cannot_set_another() {
    let chain = two_device_chain();
    let head = chain.head();
    let input = recovery_authorization_input(
        &account(),
        head.seq + 1,
        &head.hash,
        &public(&key(91)),
        &recovery_kem(91),
    )
    .unwrap();
    // The signing device, another one, the new phrase and nothing at all.
    let others = [
        sign(&LAPTOP.signing_key(), &input),
        sign(&PHONE.signing_key(), &input),
        sign(&key(91), &input),
        Signature::new([0; 64]),
    ];

    for authorization in others {
        assert_rejected(
            &chain,
            &replacing_with(&chain, authorization),
            Error::BadRecoveryAuthorization { seq: 3 },
        );
    }

    let honest = replacing_with(&chain, sign(&key(RECOVERY_SEED), &input));
    assert_eq!(chain.clone().extend(&honest), Ok(()));
}

#[test]
fn a_replaced_phrase_authorizes_nothing() {
    let mut chain = laptop_chain();
    append(&mut chain, By::Device(LAPTOP), set_recovery(91));

    let stale = next_entry(
        &chain,
        By::Device(LAPTOP),
        replace_recovery(RECOVERY_SEED, 92),
    );
    assert_rejected(&chain, &stale, Error::BadRecoveryAuthorization { seq: 3 });

    append(&mut chain, By::Device(LAPTOP), replace_recovery(91, 92));
}

#[test]
fn an_authorization_holds_only_for_its_place_and_keys() {
    let chain = two_device_chain();
    let head = chain.head();
    let (account_id, seq, prev) = (account(), head.seq + 1, head.hash);
    let (new_sign, new_kem) = (public(&key(91)), recovery_kem(91));
    let elsewhere = [
        (AccountId::new(uuid(0xbb)), seq, prev, new_sign, new_kem),
        (account_id, seq + 1, prev, new_sign, new_kem),
        (account_id, seq, Hash::new([9; 32]), new_sign, new_kem),
        (account_id, seq, prev, public(&key(92)), new_kem),
        (account_id, seq, prev, new_sign, recovery_kem(92)),
    ];

    for (account_id, seq, prev, sign_public, kem_public) in elsewhere {
        let input =
            recovery_authorization_input(&account_id, seq, &prev, &sign_public, &kem_public)
                .unwrap();
        let entry = replacing_with(&chain, sign(&key(RECOVERY_SEED), &input));

        assert_rejected(&chain, &entry, Error::BadRecoveryAuthorization { seq: 3 });
    }
}

#[test]
fn a_device_that_recovery_adds_needs_good_keys_too() {
    for kem_public in small_order(SMALL_ORDER_KEM) {
        let mut chain = laptop_chain();
        let device = DeviceEntry {
            kem_public,
            ..PHONE.entry()
        };
        let entry = next_entry(
            &chain,
            By::Recovery(RECOVERY_SEED),
            IdentityOp::AddDevice { device },
        );

        assert_eq!(chain.extend(&entry), Err(small_order_at(2, "kem_public")));
    }
}

#[test]
fn the_new_rules_hold_at_any_place_in_the_chain() {
    let mut chain = two_device_chain();
    append(&mut chain, By::Device(LAPTOP), add(TABLET));

    let unauthorized = next_entry(&chain, By::Device(LAPTOP), replace_recovery(91, 91));
    assert_rejected(
        &chain,
        &unauthorized,
        Error::BadRecoveryAuthorization { seq: 4 },
    );

    let device = DeviceEntry {
        device_id: dbflux_sync_protocol::DeviceId::new(uuid(4)),
        sign_public: PublicKey::new([0; 32]),
        ..PHONE.entry()
    };
    let weak = next_entry(&chain, By::Device(LAPTOP), IdentityOp::AddDevice { device });
    assert_rejected(&chain, &weak, small_order_at(4, "sign_public"));
}

/// `first`, then 30 bytes of `0xff`, then `last`: the values around 2^255 - 19.
fn near_prime(first: u8, last: u8) -> PublicKey {
    let mut bytes = [0xff; 32];
    bytes[0] = first;
    bytes[31] = last;

    PublicKey::new(bytes)
}

/// Keys of no small order that are not in their canonical encoding: `u` = 2 and
/// `u` = 18 written from 2^255 - 19 up, and a key with the top bit set.
fn non_canonical_kem() -> [PublicKey; 3] {
    let mut top_bit = *PHONE.entry().kem_public.as_bytes();
    top_bit[31] |= 0x80;

    [
        near_prime(0xef, 0x7f),
        near_prime(0xff, 0x7f),
        PublicKey::new(top_bit),
    ]
}

/// `y` = 3 written from 2^255 - 19 up, which is a point, and `y` = 2, which no
/// point has.
fn non_canonical_sign() -> [PublicKey; 2] {
    let mut no_point = [0; 32];
    no_point[0] = 2;

    [near_prime(0xf0, 0x7f), PublicKey::new(no_point)]
}

fn non_canonical_at(seq: u64, field: &'static str) -> Error {
    Error::NonCanonicalKey { seq, field }
}

#[test]
fn a_device_with_a_key_in_another_encoding_is_not_added() {
    let kem = non_canonical_kem().map(|kem_public| {
        let device = DeviceEntry {
            kem_public,
            ..PHONE.entry()
        };
        (device, "kem_public")
    });
    let sign = non_canonical_sign().map(|sign_public| {
        let device = DeviceEntry {
            sign_public,
            ..PHONE.entry()
        };
        (device, "sign_public")
    });

    for (device, field) in kem.into_iter().chain(sign) {
        let chain = laptop_chain();
        for by in [By::Device(LAPTOP), By::Recovery(RECOVERY_SEED)] {
            let op = IdentityOp::AddDevice {
                device: device.clone(),
            };
            let entry = next_entry(&chain, by, op);

            assert_rejected(&chain, &entry, non_canonical_at(2, field));
        }
    }
}

#[test]
fn a_genesis_with_a_key_in_another_encoding_is_refused() {
    let honest_sign = public(&key(RECOVERY_SEED));
    let honest_kem = recovery_kem(RECOVERY_SEED);
    let genesis = |first_device, recovery_sign_public, recovery_kem_public| {
        let change = Change::Accepted {
            op: UnacceptedOp::Genesis {
                first_device,
                recovery_sign_public,
                recovery_kem_public,
            },
            by_seed: RECOVERY_SEED,
        };
        signed_entry(account(), 1, Hash::ZERO, By::Device(LAPTOP), change)
    };
    let mut cases = Vec::new();
    for kem_public in non_canonical_kem() {
        let device = DeviceEntry {
            kem_public,
            ..LAPTOP.entry()
        };
        cases.push((genesis(device, honest_sign, honest_kem), "kem_public"));
        cases.push((
            genesis(LAPTOP.entry(), honest_sign, kem_public),
            "recovery_kem_public",
        ));
    }
    for sign_public in non_canonical_sign() {
        let device = DeviceEntry {
            sign_public,
            ..LAPTOP.entry()
        };
        cases.push((genesis(device, honest_sign, honest_kem), "sign_public"));
        cases.push((
            genesis(LAPTOP.entry(), sign_public, honest_kem),
            "recovery_sign_public",
        ));
    }

    for (entry, field) in cases {
        assert_eq!(
            IdentityChain::genesis(account(), &entry),
            Err(non_canonical_at(1, field))
        );
    }
}

#[test]
fn a_recovery_key_in_another_encoding_is_not_set() {
    let kem =
        non_canonical_kem().map(|kem_public| (public(&key(91)), kem_public, "recovery_kem_public"));
    let sign = non_canonical_sign()
        .map(|sign_public| (sign_public, recovery_kem(91), "recovery_sign_public"));

    for (recovery_sign_public, recovery_kem_public, field) in kem.into_iter().chain(sign) {
        let chain = laptop_chain();
        let change = Change::Replacement {
            from_seed: RECOVERY_SEED,
            recovery_sign_public,
            recovery_kem_public,
            by_seed: 91,
        };
        let entry = next_entry(&chain, By::Device(LAPTOP), change);

        assert_rejected(&chain, &entry, non_canonical_at(2, field));
    }
}

/// A signature whose `R` is the neutral point and whose `S` is `k * a`: the lax
/// equation holds for it, and only the strict check refuses an `R` of small
/// order. Made with Python from the signing seed of the phrase in force.
#[test]
fn an_authorization_is_checked_strictly() {
    const S: &str = "fa5041cdadc35e4738b1002f590291cda77460f8a6ebc8900c1290f40904240b";
    let chain = laptop_chain();
    let head = chain.head();
    let input = recovery_authorization_input(
        &account(),
        head.seq + 1,
        &head.hash,
        &public(&key(91)),
        &recovery_kem(91),
    )
    .unwrap();
    let mut bytes = [0; 64];
    bytes[0] = 1;
    for (index, byte) in bytes[32..].iter_mut().enumerate() {
        *byte = u8::from_str_radix(&S[index * 2..index * 2 + 2], 16).unwrap();
    }

    // Without this the test would pass on any wrong signature.
    let lax = ed25519_dalek::Signature::from_bytes(&bytes);
    assert!(
        key(RECOVERY_SEED)
            .verifying_key()
            .verify(&input, &lax)
            .is_ok()
    );

    assert_rejected(
        &chain,
        &replacing_with(&chain, Signature::new(bytes)),
        Error::BadRecoveryAuthorization { seq: 2 },
    );
}
