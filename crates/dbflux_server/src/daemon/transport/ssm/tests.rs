//! The check around a dial, with the port changing hands where a test cannot
//! make the kernel do it.

use std::cell::Cell;

use super::dial_while_ours;

#[test]
fn a_port_that_is_not_the_tunnels_is_not_connected_to() {
    let connected = Cell::new(false);

    let dialled = dial_while_ours(
        || Some("not ours".to_string()),
        || {
            connected.set(true);
            Ok(())
        },
    );

    assert!(dialled.is_err());
    assert!(!connected.get(), "the port was connected to");
}

#[test]
fn a_port_that_changes_hands_during_the_dial_gives_no_stream() {
    let taken = Cell::new(false);

    let dialled = dial_while_ours(
        || taken.get().then(|| "not ours".to_string()),
        || {
            taken.set(true);
            Ok(())
        },
    );

    assert!(dialled.is_err(), "{dialled:?}");
}
