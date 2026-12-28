use std::{fs, path::PathBuf};

use dbflux_storage::SyncCollection;
use dbflux_sync::{Choice, KindState};
use dbflux_sync_client::test_support::{Reply, account};

use super::*;
use crate::sync::worker::{PreviewView, Reason, Refused};

/// An account with one query, and this device joined with one of its own and
/// no kind turned on.
fn rig() -> (Rig, Peer) {
    let (world, laptop, _) = account();
    let mut rig = Rig::new(world);
    join(&rig, &laptop);
    let mut peer = Peer::of(&rig.world, laptop);
    peer.enable(&rig.world);
    save_query(&peer.runtime, "theirs", "SELECT 1");
    peer.sync(&rig.world);
    rig.start();
    rig.save_query("mine", "SELECT 2");
    rig.sync_now();

    (rig, peer)
}

fn previewed(rig: &Rig) -> (RequestId, PreviewView) {
    let told = rig.ask(Request::Preview);
    assert_eq!(told.answer(), Answer::Done);
    let FlowStep::Preview(view) = told.step(told.id) else {
        panic!("expected a preview: {:?}", told.events);
    };

    (told.id, *view)
}

fn state_of(rig: &Rig, kind: SyncCollection) -> (KindState, bool, usize) {
    let kinds = rig.state().kinds;
    let held = kinds.iter().find(|held| held.kind == kind).expect("kind");

    (held.state, held.waiting, held.items)
}

fn backups(rig: &Rig) -> PathBuf {
    rig.database.with_file_name("backups")
}

#[test]
fn a_preview_changes_nothing_and_accepting_it_turns_the_kinds_on() {
    let (rig, _peer) = rig();
    assert_eq!(state_of(&rig, QUERY), (KindState::Off, true, 1));

    let (flow, view) = previewed(&rig);

    let counts = view
        .kinds
        .iter()
        .find(|(kind, _)| *kind == QUERY)
        .expect("queries")
        .1;
    assert_eq!((counts.added_here, counts.added_to_account), (1, 1));
    assert_eq!(view.backup.parent(), Some(backups(&rig).as_path()));
    let name = view
        .backup
        .file_name()
        .expect("name")
        .to_string_lossy()
        .into_owned();
    assert!(
        name.starts_with("before-sync-dbflux-") && name.ends_with(".db"),
        "{name}"
    );
    assert!(!view.backup.exists());
    assert_eq!(rig.queries(), ["SELECT 2"]);
    // Rounds go on while the person reads.
    rig.advance(secs(30));
    assert_eq!(rig.status(), Status::UpToDate);

    let told = rig.say(flow, Step::Accept);

    assert_eq!(told.answer(), Answer::Done);
    assert!(told.closed(flow));
    assert!(view.backup.exists());
    assert_eq!(rig.queries(), ["SELECT 1", "SELECT 2"]);
    assert_eq!(state_of(&rig, QUERY), (KindState::On, false, 2));
}

#[test]
fn a_second_backup_of_the_day_gets_its_own_name() {
    let (rig, _peer) = rig();
    let (flow, first) = previewed(&rig);
    rig.ask(Request::Cancel(flow));
    fs::create_dir_all(backups(&rig)).expect("directory");
    fs::write(&first.backup, "taken").expect("file");

    let (_, second) = previewed(&rig);

    assert_ne!(second.backup, first.backup);
    let stem = first
        .backup
        .file_stem()
        .expect("stem")
        .to_string_lossy()
        .into_owned();
    assert_eq!(
        second.backup.file_name().expect("name").to_string_lossy(),
        format!("{stem}-1.db")
    );
}

#[test]
fn only_the_preview_that_is_shown_is_accepted() {
    let (rig, _peer) = rig();
    let (flow, _) = previewed(&rig);
    let told = rig.ask(Request::Preview);
    assert_eq!(told.answer(), Answer::Refused(Refused::FlowOpen));
    let told = rig.say(told.id, Step::Accept);
    assert_eq!(told.answer(), Answer::Refused(Refused::NotNow));
    let told = rig.ask(Request::Cancel(flow));
    assert!(told.closed(flow));

    let told = rig.say(flow, Step::Accept);

    assert_eq!(told.answer(), Answer::Refused(Refused::NotNow));
    assert!(!backups(&rig).exists());
    assert_eq!(rig.queries(), ["SELECT 2"]);
}

#[test]
fn a_preview_that_the_account_moved_from_is_not_accepted() {
    let (rig, mut peer) = rig();
    let (flow, _) = previewed(&rig);
    let tracking = peer.runtime.change_tracking().expect("tracking");
    let mut replica = peer.machine.replica(&rig.world);
    let mut session = peer.machine.session(&rig.world);
    let mut engine = Engine::of(
        peer.machine.host(&rig.world),
        rig.world.space_of(),
        "laptop",
    )
    .expect("engine");
    for kind in [QUERY, SNIPPET] {
        engine
            .set_kind(&mut replica, &mut session, &tracking, kind, Choice::Off)
            .expect("off");
    }
    peer.sync(&rig.world);

    let told = rig.say(flow, Step::Accept);

    assert_eq!(told.answer(), Answer::Failed(Reason::ChangedElsewhere));
    assert!(told.closed(flow));
    assert_eq!(rig.queries(), ["SELECT 2"]);
}

#[test]
fn a_backup_that_fails_turns_nothing_on_and_can_be_tried_again() {
    let (rig, _peer) = rig();
    let (flow, _) = previewed(&rig);
    fs::write(backups(&rig), "in the way").expect("file");

    let told = rig.say(flow, Step::Accept);

    assert!(
        matches!(told.answer(), Answer::Failed(Reason::Backup(_))),
        "{:?}",
        told.events
    );
    assert!(!told.closed(flow));
    assert_eq!(rig.queries(), ["SELECT 2"]);
    fs::remove_file(backups(&rig)).expect("remove");
    let told = rig.say(flow, Step::Accept);
    assert_eq!(told.answer(), Answer::Done);
    assert_eq!(rig.queries(), ["SELECT 1", "SELECT 2"]);
}

#[test]
fn a_preview_needs_an_account_and_a_server_that_answers() {
    let (rig, _peer) = rig();
    rig.world.answer_instead(|_| Some(Reply::dropped()));
    let told = rig.ask(Request::Preview);
    assert_eq!(told.answer(), Answer::Failed(Reason::Offline));
    assert!(told.steps(told.id).is_empty());

    let (world, _laptop, _) = account();
    let mut off = Rig::new(world);
    off.start();
    let told = off.ask(Request::Preview);
    assert_eq!(told.answer(), Answer::Refused(Refused::NoAccount));
}

#[test]
fn a_backup_whose_name_was_taken_gets_another_that_is_shown() {
    let (rig, _peer) = rig();
    let (flow, first) = previewed(&rig);
    fs::create_dir_all(backups(&rig)).expect("directory");
    fs::write(&first.backup, "taken").expect("file");

    let told = rig.say(flow, Step::Accept);

    assert!(
        matches!(told.answer(), Answer::Failed(Reason::Backup(_))),
        "{:?}",
        told.events
    );
    let FlowStep::Preview(view) = told.step(flow) else {
        panic!("expected the preview again: {:?}", told.events);
    };
    assert_ne!(view.backup, first.backup);
    let told = rig.say(flow, Step::Accept);
    assert_eq!(told.answer(), Answer::Done, "{:?}", told.events);
    assert!(view.backup.exists());
}

#[test]
fn accepting_tells_what_changed_also_when_the_first_round_fails() {
    let (rig, _peer) = rig();
    let (flow, _) = previewed(&rig);
    // The server is gone once the kinds are on here.
    let database = rig.database.clone();
    rig.world.answer_instead(move |_| {
        let runtime = StorageRuntime::for_path(database.clone()).expect("runtime");
        let tracking = runtime.change_tracking().expect("tracking");
        let on = !tracking.enabled().expect("enabled").is_empty();
        on.then(Reply::dropped)
    });
    rig.events();

    let told = rig.say(flow, Step::Accept);

    assert_eq!(told.answer(), Answer::Done);
    assert_eq!(rig.status(), Status::Offline);
    assert!(
        told.events.iter().any(|event| matches!(
            event,
            SyncEvent::ItemsChanged(kinds) if kinds.contains(&QUERY) && kinds.contains(&SNIPPET)
        )),
        "{:?}",
        told.events
    );
}

#[test]
fn a_backup_that_cannot_be_made_says_where() {
    let (rig, _peer) = rig();
    let (flow, _) = previewed(&rig);
    // A file where the directory of the backups goes.
    fs::write(backups(&rig), "in the way").expect("file");

    let told = rig.say(flow, Step::Accept);

    let Answer::Failed(Reason::Backup(message)) = told.answer() else {
        panic!("expected a failed backup: {:?}", told.events);
    };
    let directory = backups(&rig).display().to_string();
    assert!(message.contains(&directory), "{message}");
}
