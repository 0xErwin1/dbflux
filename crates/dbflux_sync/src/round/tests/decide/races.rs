//! Decisions of two devices at once: a new choice is built on the version it
//! is sent over, and a choice written while it is read is read again.

use dbflux_storage::bootstrap::StorageRuntime;

use super::preview::waiting;
use super::*;

fn is_envelope_read(request: &Request) -> bool {
    request.path.ends_with("/envelopes/read")
}

/// `set_kind` of `peer`, during which `during` runs before the request `at`
/// picks.
fn set_meanwhile(
    world: &World,
    peer: &mut Peer,
    kind: SyncCollection,
    choice: Choice,
    at: impl FnMut(&Request) -> bool + Send + 'static,
    during: impl FnMut(),
) -> Result<(), ChoiceError> {
    let Peer {
        engine,
        device,
        machine,
        ..
    } = peer;
    let tracking = &mut device.tracking;
    let ran = paused_while(world, at, during, move |_| {
        let mut replica = machine.replica(world);
        let mut session = machine.session(world);
        engine
            .set_kind(&mut replica, &mut session, tracking, kind, choice)
            .map(drop)
            .map_err(|not_set| not_set.error)
    });
    world.honest_again();
    ran
}

#[test]
fn a_choice_of_another_device_about_the_other_kind_is_not_undone() {
    let mut undone = Vec::new();
    for other in [Choice::Off, Choice::OffAndDelete] {
        for number in 1..=16 {
            let (world, mut laptop, mut phone) = synced();
            let mut done = false;

            let ran = set_meanwhile(
                &world,
                &mut laptop,
                SNIPPET,
                Choice::OffAndDelete,
                nth(number, |_| true),
                || {
                    done = true;
                    phone.set(&world, QUERY, other).expect("phone");
                },
            );

            ran.unwrap_or_else(|error| panic!("{other:?} request {number}: {error:?}"));
            let counter = i64::from(other == Choice::OffAndDelete);
            let got = account_choice(&world, &phone);
            if done && got != Some(((false, counter), (false, 1))) {
                undone.push((other, number, got));
            }
        }
    }
    assert!(undone.is_empty(), "{undone:?}");
}

#[test]
fn a_device_that_was_away_keeps_its_copies_through_two_deletions_at_once() {
    let mut lost = Vec::new();
    for number in 1..=16 {
        let (world, mut peers) = devices(&["laptop", "phone", "tablet"]);
        for peer in &peers {
            peer.enable(&world);
        }
        let mut tablet = peers.pop().expect("tablet");
        let mut phone = peers.pop().expect("phone");
        let mut laptop = peers.pop().expect("laptop");
        laptop.device.query("q1", "n", "query one");
        laptop.device.snippet("s1", "n", "a", "snippet one");
        settle(&world, &mut [&mut laptop, &mut phone, &mut tablet]);
        let before = tablet.texts();

        let _either = set_meanwhile(
            &world,
            &mut laptop,
            SNIPPET,
            Choice::OffAndDelete,
            nth(number, |_| true),
            || {
                phone
                    .set(&world, QUERY, Choice::OffAndDelete)
                    .expect("phone");
                phone.sync(&world);
            },
        );
        for _ in 0..3 {
            tablet.sync(&world);
            laptop.sync(&world);
            phone.sync(&world);
        }

        if tablet.texts() != before {
            lost.push((number, tablet.texts()));
        }
    }
    assert!(lost.is_empty(), "{lost:?}");
}

#[test]
fn a_deletion_that_was_accepted_deletes_also_after_the_kind_went_off_and_on() {
    let mut told_and_not_done = Vec::new();
    for number in 1..=16 {
        let (world, mut laptop, mut phone) = synced();
        let mut before_it_was_stored = false;

        let ran = set_meanwhile(
            &world,
            &mut laptop,
            SNIPPET,
            Choice::OffAndDelete,
            nth(number, |_| true),
            || {
                // Once it is stored, what the other device says later wins.
                let chosen = account_choice(&world, &phone);
                if chosen.is_some_and(|(_, snippet)| !snippet.0) {
                    return;
                }
                before_it_was_stored = true;
                phone.set(&world, SNIPPET, Choice::Off).expect("off");
                phone.set(&world, SNIPPET, Choice::On).expect("on");
            },
        );
        for _ in 0..3 {
            laptop.sync(&world);
            phone.sync(&world);
        }

        let live = every_live(&world, &phone, SNIPPET);
        if before_it_was_stored && ran.is_ok() && !live.is_empty() {
            told_and_not_done.push((number, account_choice(&world, &phone), live));
        }
    }
    assert!(told_and_not_done.is_empty(), "{told_and_not_done:?}");
}

/// A laptop that has followed the phone turning queries off.
fn with_a_choice() -> (World, Peer, Peer) {
    let (world, mut laptop, mut phone) = synced();
    phone.set(&world, QUERY, Choice::Off).expect("off");
    laptop.sync(&world);
    (world, laptop, phone)
}

/// Every envelope read of a call, with the phone writing the choice again
/// while the server answers it.
const READS: std::ops::RangeInclusive<usize> = 1..=4;

#[test]
fn a_choice_written_while_a_round_read_it_is_read_again() {
    for number in READS {
        let (world, mut laptop, mut phone) = with_a_choice();
        laptop
            .set(&world, SNIPPET, Choice::OffAndDelete)
            .expect("off");

        let round = run_meanwhile(&world, &mut laptop, nth(number, is_envelope_read), || {
            phone.set(&world, QUERY, Choice::On).expect("phone");
        })
        .expect("round");

        assert!(!round.choice_unreadable, "read {number}: {round:?}");
        // The round did all it would have done.
        assert_eq!(
            laptop.kinds()[1],
            (SNIPPET, KindState::Off),
            "read {number}"
        );
    }
}

#[test]
fn a_choice_written_while_it_is_changed_is_read_again() {
    for number in READS {
        let (world, mut laptop, mut phone) = with_a_choice();

        let ran = set_meanwhile(
            &world,
            &mut laptop,
            SNIPPET,
            Choice::Off,
            nth(number, is_envelope_read),
            || phone.set(&world, QUERY, Choice::On).expect("phone"),
        );

        ran.unwrap_or_else(|error| panic!("read {number}: {error:?}"));
    }
}

#[test]
fn a_choice_written_while_a_preview_read_it_is_read_again() {
    for number in READS {
        let (world, mut laptop, mut phone) = with_a_choice();
        laptop.set(&world, QUERY, Choice::On).expect("on");
        let Peer {
            engine,
            device,
            machine,
            ..
        } = &mut laptop;
        let tracking = &mut device.tracking;
        let there = &world;

        let preview = paused_while(
            &world,
            nth(number, is_envelope_read),
            || {
                phone.set(&world, SNIPPET, Choice::Off).expect("phone");
            },
            move |_| {
                engine.preview(
                    &mut machine.replica(there),
                    &mut machine.session(there),
                    tracking,
                )
            },
        );
        world.honest_again();

        let preview = preview.unwrap_or_else(|error| panic!("preview, read {number}: {error:?}"));
        // A choice that was being written is no record that cannot be read.
        assert!(
            preview.unreadable.is_empty(),
            "read {number}: {:?}",
            preview.unreadable
        );
    }
}

#[test]
fn a_choice_written_while_an_accept_read_it_is_read_again() {
    for number in READS {
        let (world, mut laptop, mut phone) = with_a_choice();
        laptop.set(&world, QUERY, Choice::On).expect("on");
        let preview = laptop.preview(&world).expect("preview");
        let backup = laptop.backup("before.db");
        let Peer {
            engine,
            device,
            machine,
            ..
        } = &mut laptop;
        // A runtime cannot cross threads, so the accept opens its own.
        let database = device.runtime.dbflux_db_path().to_path_buf();
        let there = &world;

        let accepted = paused_while(
            &world,
            nth(number, is_envelope_read),
            || {
                phone.set(&world, SNIPPET, Choice::Off).expect("phone");
            },
            move |_| {
                let runtime = StorageRuntime::for_path(database).expect("runtime");
                let tracking = runtime.change_tracking().expect("tracking");
                engine.accept(
                    &mut machine.replica(there),
                    &mut machine.session(there),
                    &tracking,
                    &preview,
                    &backup,
                )
            },
        );
        world.honest_again();

        accepted.unwrap_or_else(|error| panic!("accept, read {number}: {error:?}"));
    }
}

/// The first choice is sent and its answer is lost. The account still says what
/// is asked for next, which is no reason to do nothing: the first could be
/// stored after it.
#[test]
fn a_choice_whose_answer_was_lost_does_not_win_over_the_next_one() {
    for (first, next) in [
        (Choice::OffAndDelete, Choice::On),
        (Choice::Off, Choice::On),
        (Choice::OffAndDelete, Choice::Off),
    ] {
        let (world, mut laptop, phone) = synced();
        never_arrives(&world);
        laptop.set(&world, SNIPPET, first).expect_err("lost");
        world.honest_again();
        let lost = world.commit_bodies().pop().expect("commit");

        laptop.set(&world, SNIPPET, next).expect("next");
        let late = world.store_late(&lost);
        laptop.sync(&world);

        let context = format!("{first:?} then {next:?}");
        assert!(!late, "{context}");
        assert_eq!(laptop.open_commits(), 0, "{context}");
        assert_eq!(
            live(&world, &phone, SNIPPET, &["s1", "s2"]).len(),
            2,
            "{context}"
        );
        let on = next == Choice::On;
        assert_eq!(
            laptop.enabled(),
            [(QUERY, true), (SNIPPET, true)][..1 + usize::from(on)]
        );
    }
}

/// Turning on what is on writes nothing while no choice of this device is open.
#[test]
fn a_choice_the_account_has_already_sends_nothing() {
    let (world, mut laptop, _phone) = synced();
    let before = world.commit_bodies().len();

    laptop.set(&world, SNIPPET, Choice::On).expect("on");

    assert_eq!(world.commit_bodies().len(), before);
}

/// With every kind off here there is nowhere to save that a choice was sent, so
/// one that was lost cannot be told from none.
#[test]
fn a_lost_choice_does_not_win_on_a_device_that_syncs_nothing_yet() {
    let (world, _laptop, mut phone) = waiting();
    never_arrives(&world);
    phone
        .set(&world, SNIPPET, Choice::Off)
        .expect_err("the answer is lost");
    world.honest_again();
    let lost = world.commit_bodies().pop().expect("commit");

    phone.set(&world, SNIPPET, Choice::On).expect("on");

    assert!(!world.store_late(&lost));
    let (_, snippet) = account_choice(&world, &phone).expect("choice");
    assert!(snippet.0);
    assert_eq!(phone.enabled(), []);
}

/// Accepting is the first thing saved here, and says nothing of what was sent
/// before it.
#[test]
fn a_choice_lost_before_an_acceptance_does_not_win_over_the_ones_after_it() {
    let (world, mut laptop, mut phone) = waiting();
    never_arrives(&world);
    phone
        .set(&world, SNIPPET, Choice::Off)
        .expect_err("the answer is lost");
    world.honest_again();
    let lost = world.commit_bodies().pop().expect("commit");
    phone.restart(&world);

    let preview = phone.preview(&world).expect("preview");
    let backup = phone.backup("lost.db");
    phone.accept(&world, &preview, &backup).expect("accept");
    phone.set(&world, SNIPPET, Choice::On).expect("on");

    assert!(!world.store_late(&lost));
    phone.sync(&world);
    laptop.sync(&world);
    assert_eq!(phone.enabled(), [(QUERY, true), (SNIPPET, true)]);
    assert_eq!(laptop.enabled(), phone.enabled());
}

/// A device that syncs one kind already keeps what it sends.
#[test]
fn an_acceptance_sends_nothing_where_choices_are_kept() {
    let (world, mut laptop, _phone) = synced();
    laptop.set(&world, SNIPPET, Choice::Off).expect("off");
    laptop.set(&world, SNIPPET, Choice::On).expect("on");
    let preview = laptop.preview(&world).expect("preview");
    let before = world.commit_bodies().len();

    let backup = laptop.backup("kept.db");
    laptop.accept(&world, &preview, &backup).expect("accept");

    assert_eq!(world.commit_bodies().len(), before);
}
