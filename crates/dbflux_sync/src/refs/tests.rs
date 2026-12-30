//! The seam of a reference that may be missing: what a view asks of an item
//! whose named record has not arrived on this desktop (S4).
//!
//! The kinds of today name no record, so their items are always whole; the
//! stand-in of [`ConnectionStandIn`] is what a kind whose items name records
//! will be, and the tests ask of it what the engine will ask of the real one.

use dbflux_sync_client::test_support::{World, account};

use super::*;
use crate::kind::{self, Kind};
use crate::plan::tests::{Device, QUERY, SNIPPET, snippet_content};

/// An engine over a server that is never asked anything: the asks of a
/// reference need no round.
fn an_engine() -> (World, Engine) {
    let (world, machine, _words) = account();
    let engine = Engine::of(machine.host(&world), world.space_of(), "laptop").expect("engine");

    (world, engine)
}

#[test]
fn what_an_item_names_that_is_not_here_is_told_and_nothing_is_done_to_it() {
    let device = Device::on();
    device.snippet("here", "a snippet", "pre", "SELECT 1");

    // The item names a record that is here and one that is not.
    let connection = ConnectionStandIn::naming(&[(SNIPPET, "here"), (SNIPPET, "not-here")]);
    let before = device.snapshot();

    let missing = not_here(&device.tracking, &connection.names()).expect("the ask");

    // What is missing is told, in the order the item names it; what is here
    // is not.
    assert_eq!(
        missing,
        vec![Ref {
            kind: SNIPPET,
            id: "not-here".to_string(),
        }]
    );

    // The item is kept and the ask wrote nothing anywhere.
    assert_eq!(
        connection,
        ConnectionStandIn::naming(&[(SNIPPET, "here"), (SNIPPET, "not-here")])
    );
    assert_eq!(device.snapshot(), before, "the ask wrote nothing");
}

#[test]
fn the_missing_piece_resolves_the_item_without_a_new_edit() {
    let device = Device::on();
    let connection = ConnectionStandIn::naming(&[(SNIPPET, "s2")]);
    assert_eq!(
        not_here(&device.tracking, &connection.names()).expect("the ask"),
        vec![Ref {
            kind: SNIPPET,
            id: "s2".to_string(),
        }],
        "it lacks what has not arrived"
    );

    // The piece arrives, as a round writes it here.
    device.synced("s2", 1, snippet_content("arrives", "pre", "SELECT 2"));

    assert!(
        not_here(&device.tracking, &connection.names())
            .expect("the ask")
            .is_empty(),
        "the item is whole without a new edit of it"
    );
    assert_eq!(
        connection.names(),
        vec![Ref {
            kind: SNIPPET,
            id: "s2".to_string(),
        }],
        "the item still names it: nothing rewrote the id"
    );
}

#[test]
fn editing_is_read_only_while_a_named_piece_is_missing() {
    let (_world, engine) = an_engine();
    let device = Device::on();
    device.query("q1", "a query", "SELECT 1");

    // An item that is whole can be edited here.
    assert!(
        engine
            .editable(&device.tracking, QUERY, "q1")
            .expect("the ask")
    );

    // An item that names a record that is missing is read-only until the
    // piece arrives: `editable` answers with the references that are not
    // here, the same ask the stand-in makes.
    let connection = ConnectionStandIn::naming(&[(SNIPPET, "s2")]);
    assert!(
        !not_here(&device.tracking, &connection.names())
            .expect("the ask")
            .is_empty()
    );
    device.synced("s2", 1, snippet_content("arrives", "pre", "SELECT 2"));
    assert!(
        not_here(&device.tracking, &connection.names())
            .expect("the ask")
            .is_empty(),
        "it can be edited once the piece has arrived"
    );
}

#[test]
fn the_ask_opens_no_round_and_needs_no_server() {
    // Connecting never depends on sync (S7): the asks of a reference read the
    // local items only, so they answer with the server away and nothing of
    // the account is asked.
    let (_world, engine) = an_engine();
    let device = Device::on();
    device.snippet("s1", "a snippet", "pre", "SELECT 1");

    let before = device.snapshot();
    assert_eq!(
        engine.lacking(&device.tracking).expect("the ask"),
        Vec::new(),
        "the kinds of today name no record"
    );
    assert!(
        engine
            .editable(&device.tracking, SNIPPET, "s1")
            .expect("the ask")
    );
    assert_eq!(device.snapshot(), before, "the ask wrote nothing");
}

/// The rule is of the kind: what an item names is asked of the descriptor,
/// and no kind of today names another record.
#[test]
fn the_kinds_of_today_name_nothing() {
    let contents = [
        kind::read(SNIPPET.name(), br#"{"name":"n","prefix":"pre","language":"sql","body":"SELECT 1"}"#)
            .expect("a body of a kind of today"),
        kind::read(
            QUERY.name(),
            br#"{"name":"n","sql":"SELECT 1","is_favorite":false,"created_at":"2026-01-01T00:00:00Z"}"#,
        )
        .expect("a body of a kind of today"),
    ];

    for content in contents {
        assert!(
            kind::names(&content).is_empty(),
            "{:?} names no record",
            content.collection()
        );
    }
}
