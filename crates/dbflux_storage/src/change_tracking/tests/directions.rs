//! The record of the two choices of each kind on this desktop: what is kept,
//! when it is written, and what it does to the kind here.

use super::*;

const BOTH_OFF: KindDirections = KindDirections {
    upload: false,
    download: false,
};

fn chosen(upload: bool, download: bool) -> KindDirections {
    KindDirections { upload, download }
}

#[test]
fn both_choices_are_on_until_the_desktop_chooses() {
    let fixture = Fixture::new();

    // Readable while tracking is off: the choice is of this desktop and is
    // made before the first sync of a kind, not of the account.
    assert_eq!(
        fixture.tracking.directions().expect("directions"),
        SyncCollection::ALL
            .into_iter()
            .map(|kind| (kind, KindDirections::default()))
            .collect::<Vec<_>>()
    );
    assert_eq!(fixture.count("SELECT COUNT(*) FROM cfg_sync_directions"), 0);
}

#[test]
fn a_choice_that_changes_nothing_writes_nothing() {
    let fixture = Fixture::new();

    fixture
        .tracking
        .set_direction(QUERY, KindDirections::default())
        .expect("the default");
    assert_eq!(fixture.count("SELECT COUNT(*) FROM cfg_sync_directions"), 0);

    fixture
        .tracking
        .set_direction(QUERY, chosen(false, true))
        .expect("chosen");
    fixture
        .tracking
        .set_direction(QUERY, chosen(false, true))
        .expect("again");
    assert_eq!(fixture.count("SELECT COUNT(*) FROM cfg_sync_directions"), 1);
    assert_eq!(
        fixture.tracking.direction(QUERY).expect("direction"),
        chosen(false, true)
    );
}

#[test]
fn both_off_stops_the_kind_here_and_keeps_its_items() {
    let fixture = Fixture::enabled();
    let (id, _) = fixture.snippet();

    fixture
        .tracking
        .set_direction(SNIPPET, BOTH_OFF)
        .expect("chosen");

    // The kind is not synced here, as the account turning it off does here,
    // and the copies stay.
    assert_eq!(
        fixture
            .tracking
            .enabled()
            .expect("enabled")
            .into_iter()
            .map(|kind| kind.collection)
            .collect::<Vec<_>>(),
        [QUERY]
    );
    let kept = format!("SELECT COUNT(*) FROM snp_snippets WHERE id = '{id}'");
    assert_eq!(fixture.count(&kept), 1);
    assert_eq!(
        fixture.count("SELECT COUNT(*) FROM syn_records WHERE collection = 'snippet'"),
        0
    );
}

#[test]
fn one_box_off_keeps_the_kind_synced_here() {
    let fixture = Fixture::enabled();
    let query = fixture.query();

    fixture
        .tracking
        .set_direction(QUERY, chosen(true, false))
        .expect("chosen");

    // The kind is still on: an item that is already on both sides moves in
    // both directions whatever the choices say.
    assert_eq!(fixture.tracking.enabled().expect("enabled").len(), 2);
    assert_eq!(
        fixture.tracking.direction(QUERY).expect("direction"),
        chosen(true, false)
    );
    let _ = query;
}

#[test]
fn a_choice_saved_without_stopping_leaves_the_kind_as_it_is() {
    let fixture = Fixture::enabled();
    let (id, _) = fixture.snippet();

    fixture
        .tracking
        .set_direction_without_stopping(SNIPPET, BOTH_OFF)
        .expect("chosen");

    // The choice is saved and the kind goes on syncing, as one that is being
    // deleted from the server has to: stopping it here would cancel the
    // deletion.
    assert_eq!(fixture.tracking.enabled().expect("enabled").len(), 2);
    assert_eq!(
        fixture.tracking.direction(SNIPPET).expect("direction"),
        BOTH_OFF
    );
    let kept = format!("SELECT COUNT(*) FROM snp_snippets WHERE id = '{id}'");
    assert_eq!(fixture.count(&kept), 1);
}

#[test]
fn turning_a_box_on_again_makes_the_kind_wait_for_its_first_sync() {
    let fixture = Fixture::enabled();
    let (id, _) = fixture.snippet();
    fixture
        .tracking
        .set_direction(SNIPPET, chosen(true, false))
        .expect("download off");

    fixture
        .tracking
        .set_direction(SNIPPET, KindDirections::default())
        .expect("on again");

    // The kind waits for the review of a first sync, so that nothing goes up
    // or down before it, and the copies stay.
    assert_eq!(
        fixture
            .tracking
            .enabled()
            .expect("enabled")
            .into_iter()
            .map(|kind| kind.collection)
            .collect::<Vec<_>>(),
        [QUERY]
    );
    let kept = format!("SELECT COUNT(*) FROM snp_snippets WHERE id = '{id}'");
    assert_eq!(fixture.count(&kept), 1);
    assert_eq!(
        fixture.tracking.direction(SNIPPET).expect("direction"),
        KindDirections::default()
    );
}

#[test]
fn the_choice_stays_while_no_kind_is_synced() {
    let fixture = Fixture::enabled();

    fixture
        .tracking
        .set_direction(QUERY, BOTH_OFF)
        .expect("chosen");
    fixture
        .tracking
        .set_direction(SNIPPET, BOTH_OFF)
        .expect("chosen");

    // The tracking tables went with the last kind; the choice is not of them.
    assert_eq!(fixture.tracking_objects(), 0);
    assert_eq!(
        fixture.tracking.directions().expect("directions"),
        [
            (QUERY, BOTH_OFF),
            (SNIPPET, BOTH_OFF),
            (SyncCollection::SshTunnel, KindDirections::default())
        ]
    );
    // A build that does not know the table would leave the rows alone.
    assert_eq!(fixture.count("SELECT COUNT(*) FROM cfg_sync_directions"), 2);
}

#[test]
fn the_choice_of_a_kind_this_build_does_not_know_is_not_read() {
    let fixture = Fixture::new();
    fixture.sql(
        "INSERT INTO cfg_sync_directions (collection, upload, download)
         VALUES ('a kind of a newer build', 0, 1)",
    );

    assert_eq!(
        fixture.tracking.directions().expect("directions"),
        SyncCollection::ALL
            .into_iter()
            .map(|kind| (kind, KindDirections::default()))
            .collect::<Vec<_>>()
    );
}

#[test]
fn a_newer_tracking_format_refuses_the_change_and_keeps_the_choice_readable() {
    let fixture = Fixture::enabled();
    fixture.sql("UPDATE syn_meta SET format = 5");

    assert_eq!(
        fixture.tracking.direction(QUERY).expect("readable"),
        KindDirections::default()
    );

    let error = fixture
        .tracking
        .set_direction(QUERY, chosen(false, true))
        .expect_err("a newer format");

    assert!(
        matches!(error, StorageError::TrackingNewerFormat { found: 5 }),
        "{error:?}"
    );
    // Neither the choice nor the kind changed.
    assert_eq!(fixture.count("SELECT COUNT(*) FROM cfg_sync_directions"), 0);
    assert_eq!(
        fixture.tracking.direction(QUERY).expect("readable"),
        KindDirections::default()
    );
}

#[test]
fn a_write_that_fails_changes_nothing() {
    let fixture = Fixture::enabled();
    fixture.sql(
        "CREATE TRIGGER refuse_direction BEFORE INSERT ON cfg_sync_directions
         BEGIN SELECT RAISE(ABORT, 'disk full'); END;",
    );

    let error = fixture
        .tracking
        .set_direction(SNIPPET, chosen(false, true))
        .expect_err("full");

    assert!(matches!(error, StorageError::Sqlite { .. }), "{error:?}");
    // Neither the choice nor the state of the kind changed.
    assert_eq!(fixture.count("SELECT COUNT(*) FROM cfg_sync_directions"), 0);
    assert_eq!(fixture.tracking.enabled().expect("enabled").len(), 2);
}
