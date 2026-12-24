#![allow(clippy::unwrap_used)]

use dbflux_sync_protocol::{AccountId, Challenge, Login, Origin, Signer, UnsignedLogin};
use ed25519_dalek::SigningKey;

use super::{LoginSigner, verify_login, verify_login_signature};
use crate::{
    error::Error,
    test_support::{
        By, LAPTOP, PHONE, RECOVERY_SEED, TABLET, World, account, append, key, public,
        set_recovery, sign, two_device_chain, uuid,
    },
};

fn origin(value: &str) -> Origin {
    Origin::new(value).unwrap()
}

fn here() -> Origin {
    origin("https://sync.example.com")
}

fn login(account_id: AccountId, signer: Signer, with: &SigningKey, to: &Origin) -> Login {
    let unsigned = UnsignedLogin {
        account_id,
        signer,
        challenge: Challenge::new([5; 32]),
    };
    let input = unsigned.signature_input(to).unwrap();

    unsigned.with_signature(sign(with, &input))
}

fn device(id: dbflux_sync_protocol::DeviceId) -> Signer {
    Signer::Device { device_id: id }
}

#[test]
fn a_login_tells_an_active_device_a_revoked_one_and_recovery_apart() {
    let mut world = World::new();
    world.revoke_phone();
    let check = |signer, with: &SigningKey| {
        verify_login(
            &login(account(), signer, with, &here()),
            &here(),
            &world.identity,
        )
    };

    assert_eq!(
        check(device(LAPTOP.id()), &LAPTOP.signing_key()),
        Ok(LoginSigner::ActiveDevice(LAPTOP.id()))
    );
    assert_eq!(
        check(device(PHONE.id()), &PHONE.signing_key()),
        Ok(LoginSigner::RevokedDevice(PHONE.id()))
    );
    assert_eq!(
        check(Signer::Recovery, &key(RECOVERY_SEED)),
        Ok(LoginSigner::Recovery(public(&key(RECOVERY_SEED))))
    );
}

#[test]
fn a_login_is_rejected_for_another_key_origin_account_or_device() {
    let mut chain = two_device_chain();
    let other = AccountId::new(uuid(0xbb));
    let check = |login: &Login, chain: &crate::IdentityChain| verify_login(login, &here(), chain);
    let laptop = device(LAPTOP.id());

    let forged = login(account(), laptop.clone(), &PHONE.signing_key(), &here());
    assert_eq!(check(&forged, &chain), Err(Error::BadLoginSignature));

    let relayed = login(
        account(),
        laptop.clone(),
        &LAPTOP.signing_key(),
        &origin("https://evil.example.com"),
    );
    assert_eq!(check(&relayed, &chain), Err(Error::BadLoginSignature));

    let foreign = login(other, laptop, &LAPTOP.signing_key(), &here());
    assert_eq!(
        check(&foreign, &chain),
        Err(Error::OtherAccount {
            expected: account(),
            found: other,
        })
    );

    let unknown = login(
        account(),
        device(TABLET.id()),
        &TABLET.signing_key(),
        &here(),
    );
    assert_eq!(
        check(&unknown, &chain),
        Err(Error::UnknownLoginDevice {
            device_id: TABLET.id()
        })
    );

    let old_phrase = login(account(), Signer::Recovery, &key(RECOVERY_SEED), &here());
    assert_eq!(
        check(&old_phrase, &chain),
        Ok(LoginSigner::Recovery(public(&key(RECOVERY_SEED))))
    );
    append(&mut chain, By::Device(LAPTOP), set_recovery(91));
    assert_eq!(check(&old_phrase, &chain), Err(Error::BadLoginSignature));
}

/// README "Login": what a session allows is checked again on every request.
#[test]
fn the_rights_of_a_signer_follow_the_chain() {
    let mut world = World::new();
    let laptop = LoginSigner::ActiveDevice(LAPTOP.id());
    let phone = LoginSigner::ActiveDevice(PHONE.id());
    let phrase = LoginSigner::Recovery(public(&key(RECOVERY_SEED)));

    for signer in [laptop, phone, phrase] {
        assert_eq!(signer.now(&world.identity), Some(signer));
    }
    assert_eq!(
        LoginSigner::ActiveDevice(TABLET.id()).now(&world.identity),
        None
    );

    world.revoke_phone();
    append(&mut world.identity, By::Device(LAPTOP), set_recovery(91));

    let revoked = LoginSigner::RevokedDevice(PHONE.id());
    assert_eq!(laptop.now(&world.identity), Some(laptop));
    assert_eq!(phone.now(&world.identity), Some(revoked));
    assert_eq!(revoked.now(&world.identity), Some(revoked));
    assert_eq!(phrase.now(&world.identity), None);
}

#[test]
fn a_login_signature_is_checked_against_one_key() {
    let public = |dev: crate::test_support::Dev| dev.entry().sign_public;
    let signed = login(
        account(),
        device(LAPTOP.id()),
        &LAPTOP.signing_key(),
        &here(),
    );
    let bad = Err(Error::BadLoginSignature);
    let mut other_challenge = signed.clone();
    other_challenge.challenge = Challenge::new([6; 32]);

    let check = verify_login_signature;
    assert_eq!(check(&signed, &here(), &public(LAPTOP)), Ok(()));
    assert_eq!(check(&signed, &here(), &public(PHONE)), bad);
    assert_eq!(check(&other_challenge, &here(), &public(LAPTOP)), bad);
    assert_eq!(
        check(
            &signed,
            &origin("https://evil.example.com"),
            &public(LAPTOP)
        ),
        bad
    );
}
