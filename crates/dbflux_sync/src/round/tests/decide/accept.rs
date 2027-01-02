//! M3: accepting a first sync.

use super::super::cuts::{fail_writes_after, heal};
use super::preview::waiting;
use super::*;

/// Every text once, the one both had and both versions of the conflict.
const MERGED: [&str; 7] = [
    "from laptop",
    "from phone",
    "mine",
    "my churn",
    "same",
    "their churn",
    "theirs",
];

fn merged(world: &World, laptop: &mut Peer, phone: &mut Peer, context: &str) {
    phone.restart(world);
    settle(world, &mut [laptop, phone]);
    assert_eq!(laptop.items(), phone.items(), "{context}");
    assert_eq!(phone.texts(), MERGED, "{context}");
    assert_eq!(
        phone.enabled(),
        [(QUERY, true), (SNIPPET, true)],
        "{context}"
    );
}

#[test]
fn it_saves_a_backup_and_turns_the_kinds_on_for_the_rounds() {
    let (world, mut laptop, mut phone) = waiting();
    let preview = phone.preview(&world).expect("preview");
    let backup = phone.backup("before-sync.db");

    let on = phone.accept(&world, &preview, &backup).expect("accept");

    assert_eq!(on, [QUERY, SNIPPET]);
    assert!(backup.exists());
    assert_eq!(phone.enabled(), [(QUERY, false), (SNIPPET, false)]);
    merged(&world, &mut laptop, &mut phone, "accept");
}

#[test]
fn the_same_accept_twice_makes_no_second_backup() {
    let (world, _laptop, mut phone) = waiting();
    let preview = phone.preview(&world).expect("preview");
    let backup = phone.backup("before-sync.db");
    phone.accept(&world, &preview, &backup).expect("accept");
    let second = phone.backup("second.db");

    let on = phone.accept(&world, &preview, &second).expect("again");

    assert!(on.is_empty());
    assert!(!second.exists());
}

#[test]
fn a_backup_that_fails_changes_nothing() {
    let (world, _laptop, mut phone) = waiting();
    let preview = phone.preview(&world).expect("preview");
    let taken = phone.backup("taken.db");
    std::fs::write(&taken, "a file of the person").expect("file");
    let before = head(&world, &phone);

    let error = phone.accept(&world, &preview, &taken).expect_err("exists");

    assert!(matches!(error, ChoiceError::Backup(_)), "{error:?}");
    assert_eq!(
        std::fs::read_to_string(&taken).expect("file"),
        "a file of the person"
    );
    assert_eq!(phone.enabled(), []);
    assert_eq!(head(&world, &phone), before);
}

#[test]
fn a_kind_that_is_no_longer_on_stops_it_before_the_backup() {
    let (world, laptop, mut phone) = waiting();
    let preview = phone.preview(&world).expect("preview");
    write_choice(&world, &laptop, choice((true, 0), OFF));
    let backup = phone.backup("before-sync.db");

    let error = phone.accept(&world, &preview, &backup).expect_err("off");

    assert!(
        matches!(error, ChoiceError::NoLongerOn(SNIPPET)),
        "{error:?}"
    );
    assert!(!backup.exists());
    assert_eq!(phone.enabled(), []);
}

#[test]
fn another_counter_than_the_preview_had_stops_it() {
    let (world, laptop, mut phone) = waiting();
    let preview = phone.preview(&world).expect("preview");
    write_choice(&world, &laptop, choice((true, 0), (true, 2)));
    let backup = phone.backup("before-sync.db");

    let error = phone
        .accept(&world, &preview, &backup)
        .expect_err("changed");

    assert!(matches!(error, ChoiceError::ChangedElsewhere), "{error:?}");
    assert!(!backup.exists());
    assert_eq!(phone.enabled(), []);
}

/// The process can die between any two of its steps. With queries synced
/// already, so that the tracking tables exist to fail a write of.
#[test]
fn an_error_at_any_write_turns_on_nothing_or_everything() {
    let mut left = 0;
    loop {
        let (world, mut laptop, mut phone) = waiting();
        phone.enable_kind(&world, QUERY, 0);
        phone.sync(&world);
        let preview = phone.preview(&world).expect("preview");
        let context = format!("write {left}");
        let backup = phone.backup("before-sync.db");
        fail_writes_after(&phone, left);

        let ran = phone.accept(&world, &preview, &backup);

        let enabled = phone.enabled();
        heal(&phone);
        if let Err(error) = &ran {
            assert_eq!(enabled, [(QUERY, true)], "{context}");
            assert!(
                matches!(error, ChoiceError::NotTurnedOn { backup: kept, .. } if *kept == backup),
                "{context}: {error:?}"
            );
            assert!(backup.exists(), "{context}");
            phone
                .accept(&world, &preview, &phone.backup("again.db"))
                .expect("again");
        }
        merged(&world, &mut laptop, &mut phone, &context);
        if ran.is_ok() {
            break;
        }
        left += 1;
    }
    assert!(left > 0, "only {left} writes");
}

#[test]
fn a_cut_at_any_request_turns_on_nothing_or_everything() {
    let mut left = 0;
    loop {
        let (world, mut laptop, mut phone) = waiting();
        let preview = phone.preview(&world).expect("preview");
        let backup = phone.backup("before-sync.db");
        let context = format!("cut {left}");
        world.cut_after(left, false);

        let ran = phone.accept(&world, &preview, &backup);

        let unreached = world.cut_pending();
        if ran.is_err() {
            assert_eq!(phone.enabled(), [], "{context}");
            assert!(!backup.exists(), "{context}");
            phone.accept(&world, &preview, &backup).expect("again");
        }
        merged(&world, &mut laptop, &mut phone, &context);
        if unreached {
            break;
        }
        left += 1;
    }
    assert!(left > 1, "only {left} requests");
}

#[test]
fn it_saves_the_version_of_the_choice_with_the_kinds() {
    let (world, laptop, mut phone) = waiting();
    write_choice(&world, &laptop, choice((true, 0), (true, 0)));
    let preview = phone.preview(&world).expect("preview");

    phone
        .accept(&world, &preview, &phone.backup("before-sync.db"))
        .expect("accept");

    let saved = phone
        .device
        .tracking
        .preferences()
        .expect("preferences")
        .expect("saved");
    assert_eq!(
        u64::try_from(saved.version).ok(),
        version(&world, &laptop, PREFERENCES, PREFERENCES_ID)
    );
}

#[test]
fn a_preview_of_another_space_is_refused_before_anything() {
    let (world, _laptop, mut phone) = waiting();
    let preview = phone.preview(&world).expect("preview");
    let (other, mut peers) = devices(&["phone"]);
    let elsewhere = &mut peers[0];
    let backup = elsewhere.backup("before-sync.db");
    let requests = other.requests();

    let error = elsewhere
        .accept(&other, &preview, &backup)
        .expect_err("another space");

    assert!(
        matches!(error, ChoiceError::PreviewOfAnotherSpace),
        "{error:?}"
    );
    assert_eq!(other.requests(), requests);
    assert!(!backup.exists());
    assert_eq!(elsewhere.enabled(), []);
}

/// Of the tracking that is turned on, whatever else the caller holds.
#[test]
fn the_backup_is_of_the_database_that_is_turned_on() {
    let (world, _laptop, mut phone) = waiting();
    let preview = phone.preview(&world).expect("preview");
    let backup = phone.backup("before-sync.db");
    let items = phone.items();

    let mut replica = phone.machine.replica(&world);
    let mut session = phone.machine.session(&world);
    phone
        .engine
        .accept(
            &mut replica,
            &mut session,
            &phone.device.tracking,
            &preview,
            &backup,
        )
        .expect("accept");

    let copy = dbflux_storage::bootstrap::StorageRuntime::for_path(backup).expect("backup");
    let tracking = copy.change_tracking().expect("tracking");
    let held: BTreeMap<_, _> = SyncCollection::FIRST
        .into_iter()
        .flat_map(|kind| tracking.rows(kind).expect("rows"))
        .map(|row| ((row.content.collection(), row.id), row.content))
        .collect();
    assert_eq!(held, items);
}

/// Its public parts can be filled in by hand, and no account was read for it.
#[test]
fn a_preview_that_no_account_gave_is_refused() {
    let (world, _laptop, mut phone) = waiting();
    let given = phone.preview(&world).expect("preview");
    let mut made = Preview::default();
    made.kinds.clone_from(&given.kinds);
    let backup = phone.backup("made.db");

    let error = phone.accept(&world, &made, &backup).expect_err("refused");

    assert!(
        matches!(error, ChoiceError::PreviewOfAnotherSpace),
        "{error:?}"
    );
    assert!(!backup.exists());
    assert_eq!(phone.enabled(), []);
}
