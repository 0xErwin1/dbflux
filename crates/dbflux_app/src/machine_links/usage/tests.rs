use dbflux_machine_link::LinkState;
use uuid::Uuid;

use super::{ServerTracker, links_settled};

fn id(byte: u8) -> Uuid {
    uuid::Builder::from_random_bytes([byte; 16]).into_uuid()
}

fn connected(server_id: Option<Uuid>) -> LinkState {
    LinkState::Connected {
        server_version: "1.0.0".to_string(),
        capabilities: Vec::new(),
        server_id,
        egress_mode: None,
    }
}

#[test]
fn a_connected_link_with_a_server_id_is_seen() {
    let tracker = ServerTracker::default();

    tracker.observe("m1", &connected(Some(id(1))));

    let seen = tracker.seen();
    assert_eq!(seen.listed, vec![id(1)]);
    assert_eq!(seen.total, 1);
}

#[test]
fn a_server_that_sends_no_id_and_other_states_are_not_seen() {
    let tracker = ServerTracker::default();

    tracker.observe("m1", &connected(None));
    tracker.observe("m2", &LinkState::Connecting { attempt: 0 });
    tracker.observe("m3", &LinkState::Stopped);

    let seen = tracker.seen();
    assert!(seen.listed.is_empty());
    assert_eq!(seen.total, 0);
}

#[test]
fn two_machines_on_one_server_count_once() {
    let tracker = ServerTracker::default();

    tracker.observe("m1", &connected(Some(id(1))));
    tracker.observe("m2", &connected(Some(id(1))));

    assert_eq!(tracker.seen().total, 1);
}

#[test]
fn more_than_eight_servers_list_eight_in_a_stable_order_and_count_all() {
    let tracker = ServerTracker::default();
    for byte in (1..=11).rev() {
        tracker.observe(&format!("m{byte}"), &connected(Some(id(byte))));
    }

    let seen = tracker.seen();

    assert_eq!(seen.total, 11);
    assert_eq!(seen.listed.len(), 8);
    let mut sorted = seen.listed.clone();
    sorted.sort();
    assert_eq!(seen.listed, sorted, "a stable order, whatever the arrival");
    assert_eq!(tracker.seen(), seen, "the same answer twice");
}

#[test]
fn an_unlinked_machine_stops_counting_its_server() {
    let tracker = ServerTracker::default();
    tracker.observe("m1", &connected(Some(id(1))));
    tracker.observe("m2", &connected(Some(id(2))));

    tracker.forget("m1");

    let seen = tracker.seen();
    assert_eq!(seen.listed, vec![id(2)]);
    assert_eq!(seen.total, 1);
}

#[test]
fn a_reconnect_to_another_server_replaces_the_machine_entry() {
    let tracker = ServerTracker::default();
    tracker.observe("m1", &connected(Some(id(1))));

    tracker.observe("m1", &connected(Some(id(2))));

    assert_eq!(tracker.seen().listed, vec![id(2)]);
}

#[test]
fn links_are_settled_when_none_is_still_connecting() {
    let settled = [
        connected(None),
        LinkState::Stopped,
        LinkState::Unreachable {
            reason: dbflux_machine_link::UnreachableReason::Handshake("x".to_string()),
            attempt: 1,
            retry_in: std::time::Duration::from_secs(1),
        },
    ];
    assert!(links_settled(settled.iter()));
    assert!(links_settled(std::iter::empty()));
    assert!(!links_settled(
        [connected(None), LinkState::Connecting { attempt: 0 }].iter()
    ));
}

#[cfg(feature = "telemetry")]
mod credits {
    use dbflux_core::observability::usage::{FEATURE_COUNT, UsageController, UsageFeature};

    use super::*;

    fn counts(controller: &mut UsageController) -> [u16; FEATURE_COUNT] {
        let mut taken = [0; FEATURE_COUNT];
        controller
            .commit::<()>(|counts| {
                taken = counts;
                Ok(())
            })
            .expect("gate")
            .expect("commit");
        taken
    }

    fn enabled() -> UsageController {
        let mut controller = UsageController::new();
        controller.set_enabled(true).expect("enable");
        controller
    }

    #[test]
    fn a_machine_reaching_connected_credits_linked_machine_once_per_session() {
        let mut controller = enabled();
        let tracker = ServerTracker::default();
        tracker.set_usage_source(controller.source());

        tracker.observe("m1", &connected(Some(id(1))));
        tracker.observe("m1", &LinkState::Connecting { attempt: 0 });
        tracker.observe("m1", &connected(Some(id(1))));
        tracker.observe("m2", &connected(None));

        assert_eq!(
            counts(&mut controller)[UsageFeature::LinkedMachine as usize],
            2,
            "one per machine, however often it reconnects"
        );
    }

    #[test]
    fn nothing_is_credited_while_usage_is_disabled_or_unset() {
        let mut controller = UsageController::new();
        let tracker = ServerTracker::default();
        tracker.observe("m1", &connected(None));
        tracker.set_usage_source(controller.source());
        tracker.observe("m2", &connected(None));

        assert_eq!(counts(&mut controller), [0; FEATURE_COUNT]);
        assert_eq!(tracker.seen().total, 0, "no id, nothing to count");
    }

    #[test]
    fn an_unlinked_machine_can_be_credited_again_when_it_is_linked_anew() {
        let mut controller = enabled();
        let tracker = ServerTracker::default();
        tracker.set_usage_source(controller.source());

        tracker.observe("m1", &connected(None));
        tracker.forget("m1");
        tracker.observe("m1", &connected(None));

        assert_eq!(
            counts(&mut controller)[UsageFeature::LinkedMachine as usize],
            2
        );
    }
}
