//! M4, M6, M7 and M8: changing the choice of kinds.

use super::super::cuts::{fail_writes_after, heal};
use super::super::exchange::rotate_keys;
use super::*;

#[test]
fn off_without_deletion_stops_the_kind_everywhere_and_keeps_every_copy() {
    let (world, mut laptop, mut phone) = synced();
    laptop.device.sql(
        "UPDATE snp_snippets SET body = 'edited here' WHERE id = 's1'",
        &[],
    );
    let before = head(&world, &laptop);

    laptop.set(&world, SNIPPET, Choice::Off).expect("off");

    assert_eq!(account_choice(&world, &laptop), Some(((true, 0), OFF)));
    // The choice is all that went up.
    assert_eq!(head(&world, &laptop), before + 1);
    assert_eq!(laptop.enabled(), [(QUERY, true)]);
    assert_eq!(
        laptop.kinds(),
        [(QUERY, KindState::On), (SNIPPET, KindState::Off)]
    );
    assert_eq!(
        laptop.texts(),
        ["edited here", "query one", "query two", "snippet two"]
    );

    phone.sync(&world);
    assert_eq!(phone.enabled(), [(QUERY, true)]);
    assert_eq!(phone.texts(), EVERY_TEXT);
    laptop.sync(&world);
    assert_eq!(head(&world, &laptop), before + 1);
    assert_eq!(live(&world, &phone, SNIPPET, &["s1", "s2"]), ["s1", "s2"]);
}

#[test]
fn what_the_account_already_says_is_not_sent_again() {
    let (world, mut laptop, phone) = synced();
    laptop.set(&world, SNIPPET, Choice::Off).expect("off");
    let before = head(&world, &laptop);

    laptop.set(&world, SNIPPET, Choice::Off).expect("again");
    laptop.set(&world, QUERY, Choice::On).expect("on already");

    assert_eq!(head(&world, &phone), before);
}

#[test]
fn on_again_grows_the_counter_and_waits_for_a_first_sync_everywhere() {
    let (world, mut laptop, mut phone) = synced();
    laptop.set(&world, SNIPPET, Choice::Off).expect("off");
    phone.sync(&world);

    laptop.set(&world, SNIPPET, Choice::On).expect("on");

    assert_eq!(
        account_choice(&world, &laptop),
        Some(((true, 0), (true, 1)))
    );
    assert_eq!(laptop.enabled(), [(QUERY, true)]);
    assert_eq!(laptop.sync(&world).waiting, [SNIPPET]);
    assert_eq!(phone.sync(&world).waiting, [SNIPPET]);
    assert_eq!(laptop.texts(), EVERY_TEXT);
}

#[test]
fn a_choice_that_cannot_be_read_is_never_written_over() {
    let (world, mut laptop, phone) = synced();
    write_choice(&world, &phone, b"{}".to_vec());
    let before = head(&world, &laptop);

    for choice in [Choice::Off, Choice::On, Choice::OffAndDelete] {
        let error = laptop.set(&world, SNIPPET, choice).expect_err("unreadable");
        assert!(matches!(error, ChoiceError::Unreadable), "{error:?}");
    }
    assert_eq!(head(&world, &laptop), before);

    write(
        &world,
        &phone,
        &[(
            PREFERENCES,
            PREFERENCES_ID,
            FORMAT + 1,
            Some(b"{}".to_vec()),
        )],
    );
    let error = laptop.set(&world, SNIPPET, Choice::Off).expect_err("newer");
    assert!(matches!(error, ChoiceError::Newer), "{error:?}");
    assert_eq!(head(&world, &laptop), before + 1);
    assert_eq!(laptop.enabled(), [(QUERY, true), (SNIPPET, true)]);
}

#[test]
fn two_devices_that_change_the_choice_at_once_keep_both_changes() {
    // Before each of the requests in which the laptop can be overtaken.
    for number in 1..=8 {
        let (world, mut laptop, mut phone) = synced();
        let mut done = false;
        let Peer {
            engine,
            device,
            machine,
            ..
        } = &mut laptop;
        let tracking = &mut device.tracking;
        let there = &world;

        let ran = paused_while(
            &world,
            nth(number, |_| true),
            || {
                done = true;
                phone
                    .set(&world, QUERY, Choice::Off)
                    .expect("off on the phone");
            },
            move |_| {
                let mut replica = machine.replica(there);
                let mut session = machine.session(there);
                engine.set_kind(&mut replica, &mut session, tracking, SNIPPET, Choice::Off)
            },
        );
        world.honest_again();

        ran.unwrap_or_else(|error| panic!("request {number}: {error:?}"));
        if done {
            assert_eq!(
                account_choice(&world, &laptop),
                Some((OFF, OFF)),
                "request {number}"
            );
        }
        laptop.sync(&world);
        phone.sync(&world);
        assert_eq!(laptop.enabled(), phone.enabled(), "request {number}");
    }
}

/// Cuts the request after `left` of a change of choice, then asks again.
/// `true` once there is no request left to cut.
fn set_under_a_cut(left: usize, done: bool, choice: Choice, every_off: bool) -> bool {
    let (world, mut laptop, mut phone) = synced();
    if every_off {
        laptop.set(&world, QUERY, Choice::Off).expect("off");
        laptop.set(&world, SNIPPET, Choice::Off).expect("off");
    }
    let kind_on = matches!(choice, Choice::On);
    let context = format!("cut {left}, done {done}, {choice:?}, all off {every_off}");
    let before = head(&world, &laptop);
    world.cut_after(left, done);

    let ran = laptop.set(&world, SNIPPET, choice);

    let unreached = world.cut_pending();
    assert!(unreached || ran.is_err() || done, "{context}: {ran:?}");
    if ran.is_err() {
        laptop.restart(&world);
        laptop.set(&world, SNIPPET, choice).expect("again");
    }
    // Sent once, however it ended the first time. With every kind off nothing
    // says that the first one was stored, so the same choice may go again.
    let after = head(&world, &phone);
    let again = u64::from(every_off);
    assert!(
        (before + 1..=before + 1 + again).contains(&after),
        "{context}: {before} then {after}"
    );
    let (_, snippet) = account_choice(&world, &phone).expect("choice");
    assert_eq!(snippet.0, kind_on, "{context}");
    laptop.sync(&world);
    phone.sync(&world);
    assert_eq!(head(&world, &phone), after, "{context}");
    assert_eq!(laptop.open_commits(), 0, "{context}");
    assert!(
        laptop.enabled().iter().all(|(kind, _)| *kind != SNIPPET),
        "{context}"
    );
    assert_eq!(laptop.texts(), EVERY_TEXT, "{context}");
    assert_eq!(phone.texts(), EVERY_TEXT, "{context}");

    unreached
}

fn every_cut_of_set(choice: Choice, every_off: bool) {
    for done in [false, true] {
        let mut left = 0;
        while !set_under_a_cut(left, done, choice, every_off) {
            left += 1;
        }
        assert!(left > 2, "only {left} requests");
    }
}

#[test]
fn a_kind_goes_off_after_a_cut_at_any_request() {
    every_cut_of_set(Choice::Off, false);
}

#[test]
fn a_kind_goes_on_after_a_cut_at_any_request() {
    every_cut_of_set(Choice::On, true);
}

/// M8 and the order of the save and the turning off.
#[test]
fn off_goes_on_after_an_error_at_any_write() {
    let mut left = 0;
    loop {
        let (world, mut laptop, mut phone) = synced();
        let context = format!("write {left}");
        fail_writes_after(&laptop, left);

        let ran = laptop.set(&world, SNIPPET, Choice::Off);

        heal(&laptop);
        let reached = ran.is_err();
        if reached {
            laptop.set(&world, SNIPPET, Choice::Off).expect("again");
        }
        laptop.sync(&world);
        phone.sync(&world);
        assert_eq!(laptop.enabled(), [(QUERY, true)], "{context}");
        assert_eq!(phone.enabled(), [(QUERY, true)], "{context}");
        assert_eq!(laptop.open_commits(), 0, "{context}");
        assert_eq!(laptop.texts(), EVERY_TEXT, "{context}");
        if !reached {
            break;
        }
        left += 1;
    }
    assert!(left > 3, "only {left} writes");
}

#[test]
fn a_choice_sealed_again_by_a_rotation_is_built_on() {
    let (world, mut laptop, mut phone) = synced();
    laptop.set(&world, QUERY, Choice::Off).expect("off");
    phone.sync(&world);
    rotate_keys(&world, &phone);

    laptop.set(&world, SNIPPET, Choice::Off).expect("off");

    assert_eq!(account_choice(&world, &laptop), Some((OFF, OFF)));
    phone.sync(&world);
    assert_eq!(phone.enabled(), []);
}

/// Another device's rotation may be halfway, so the keys are asked once more
/// before the person is asked about them.
#[test]
fn keys_missing_once_are_asked_again() {
    let (world, mut laptop, _phone) = synced();
    let mut missing = true;
    world.tamper_replies(move |request, reply| {
        if request.path.ends_with("/key-wraps") && std::mem::take(&mut missing) {
            return Reply::json(serde_json::json!({ "key_wraps": [] }));
        }
        reply
    });

    laptop.set(&world, SNIPPET, Choice::Off).expect("off");

    assert_eq!(account_choice(&world, &laptop), Some(((true, 0), OFF)));
}

const LAST: i64 = (1 << 53) - 1;

#[test]
fn a_counter_at_its_limit_is_an_error_before_anything_is_sent() {
    let (world, mut laptop, phone) = synced();
    write_choice(&world, &phone, choice((true, 0), (false, LAST)));
    laptop.sync(&world);
    let commits = world.commit_bodies().len();

    let error = laptop.set(&world, SNIPPET, Choice::On).expect_err("limit");

    assert!(
        matches!(error, ChoiceError::CounterAtLimit(SNIPPET)),
        "{error:?}"
    );
    assert_eq!(world.commit_bodies().len(), commits);

    write_choice(&world, &phone, choice((true, 0), (true, LAST)));
    let preview = laptop.preview(&world).expect("preview");
    laptop
        .accept(&world, &preview, &laptop.backup("on.db"))
        .expect("accept");
    laptop.sync(&world);
    let commits = world.commit_bodies().len();
    let error = laptop
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect_err("limit");
    assert!(
        matches!(error, ChoiceError::CounterAtLimit(SNIPPET)),
        "{error:?}"
    );
    assert_eq!(world.commit_bodies().len(), commits);
    // The counter stays, so the kind can still go off.
    laptop.set(&world, SNIPPET, Choice::Off).expect("off");
}
