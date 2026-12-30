//! References that may be missing through real rounds (S4): what another
//! device sends resolves the item that names it here without a new edit, and
//! a deletion elsewhere deletes nothing else here.
//!
//! The kinds of today name no record, so the item that names one is the
//! stand-in of [`ConnectionStandIn`], what the connection kind will be; what
//! it names travels the real rounds with two and three devices.

use dbflux_storage::SyncCollection;

use super::*;
use crate::kind::Kind;
use crate::refs::{ConnectionStandIn, Ref, not_here};

#[test]
fn a_piece_that_a_third_desktop_sends_resolves_the_item_here() {
    let (world, mut peers) = devices(&["laptop", "phone", "desktop"]);
    let mut desktop = peers.pop().expect("desktop");
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    for peer in [&mut laptop, &mut phone, &mut desktop] {
        peer.enable(&world);
    }

    // The laptop's item names a snippet that is not here: no device has it.
    let connection = ConnectionStandIn::naming(&[(SyncCollection::Snippet, "s2")]);
    assert_eq!(
        not_here(&laptop.device.tracking, &connection.names()).expect("the ask"),
        vec![Ref {
            kind: SyncCollection::Snippet,
            id: "s2".to_string(),
        }]
    );

    // The desktop creates it; real rounds bring it here.
    desktop.device.snippet("s2", "arrives", "sel", "SELECT 2");
    settle(&world, &mut [&mut laptop, &mut phone, &mut desktop]);

    assert!(
        not_here(&laptop.device.tracking, &connection.names())
            .expect("the ask")
            .is_empty(),
        "the item is whole without a new edit of it"
    );
    assert_eq!(
        connection.names(),
        vec![Ref {
            kind: SyncCollection::Snippet,
            id: "s2".to_string(),
        }],
        "nothing rewrote the id it names"
    );

    // What a view asks of the items of today, over the same rounds: none
    // lacks, every one can be edited.
    assert_eq!(
        laptop
            .engine
            .lacking(&laptop.device.tracking)
            .expect("the ask"),
        Vec::new()
    );
    assert!(
        laptop
            .engine
            .editable(&laptop.device.tracking, SyncCollection::Snippet, "s2")
            .expect("the ask")
    );
}

#[test]
fn a_deletion_elsewhere_deletes_nothing_else_here() {
    let (world, mut laptop, mut phone) = two();

    laptop.device.snippet("s1", "shared", "sel", "SELECT 1");
    laptop.device.query("q1", "of the laptop", "SELECT 3");
    settle(&world, &mut [&mut laptop, &mut phone]);

    // The laptop's item names the shared snippet: it is here.
    let connection = ConnectionStandIn::naming(&[(SyncCollection::Snippet, "s1")]);
    assert!(
        not_here(&laptop.device.tracking, &connection.names())
            .expect("the ask")
            .is_empty()
    );

    // The phone deletes it; the deletion travels through real rounds.
    phone
        .device
        .sql("DELETE FROM snp_snippets WHERE id = 's1'", &[]);
    settle(&world, &mut [&mut laptop, &mut phone]);

    // The item lacks it again, kept: no cascade rewrote or deleted it, and
    // nothing else was deleted with the piece it named.
    assert_eq!(
        not_here(&laptop.device.tracking, &connection.names()).expect("the ask"),
        vec![Ref {
            kind: SyncCollection::Snippet,
            id: "s1".to_string(),
        }]
    );
    assert_eq!(
        connection.names(),
        vec![Ref {
            kind: SyncCollection::Snippet,
            id: "s1".to_string(),
        }],
        "the item is kept, still naming what it lost"
    );
    assert!(
        !laptop
            .device
            .tracking
            .has(SyncCollection::Snippet, "s1")
            .expect("the ask")
    );
    assert!(
        laptop
            .device
            .tracking
            .has(SyncCollection::SavedSqlQuery, "q1")
            .expect("the ask")
    );
}
