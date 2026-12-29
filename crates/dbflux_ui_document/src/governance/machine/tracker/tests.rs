use dbflux_app::machine_links::LinkEvent;
use dbflux_ipc::daemon_socket::{
    OperatorEvent, OperatorEventFrame, PendingApprovalSummary, ProfileSummary,
};

use super::ApprovalTracker;

fn summary(pending_id: &str, created_at: i64) -> PendingApprovalSummary {
    PendingApprovalSummary {
        pending_id: pending_id.to_string(),
        actor_id: "claude".to_string(),
        connection_id: "profile-1".to_string(),
        tool_id: "update_records".to_string(),
        classification: "Write".to_string(),
        status: "pending".to_string(),
        created_at_epoch_ms: created_at,
    }
}

fn pending(sequence: u64, lost: u64, id: &str, created_at: i64) -> LinkEvent {
    LinkEvent::Frame(OperatorEventFrame::new(
        sequence,
        lost,
        OperatorEvent::ApprovalPending {
            approval: summary(id, created_at),
        },
    ))
}

fn decided(sequence: u64, id: &str) -> LinkEvent {
    LinkEvent::Frame(OperatorEventFrame::new(
        sequence,
        0,
        OperatorEvent::ApprovalDecided {
            approval: summary(id, 0),
        },
    ))
}

fn expired(sequence: u64, id: &str) -> LinkEvent {
    LinkEvent::Frame(OperatorEventFrame::new(
        sequence,
        0,
        OperatorEvent::ApprovalExpired {
            approval: summary(id, 0),
        },
    ))
}

fn tracker() -> ApprovalTracker {
    let mut tracker = ApprovalTracker::default();
    tracker.follow("m1", "vps-agents", true);
    tracker
}

fn apply_list(tracker: &mut ApprovalTracker, pending: Vec<PendingApprovalSummary>) {
    let read = tracker.begin_read("m1").expect("followed");
    assert!(tracker.finish_read("m1", read, Some(pending)));
}

fn ids(tracker: &ApprovalTracker) -> Vec<String> {
    tracker
        .snapshot("m1")
        .expect("followed")
        .approvals
        .into_iter()
        .map(|approval| approval.pending_id)
        .collect()
}

#[test]
fn a_pushed_approval_adds_one_and_a_decision_or_expiry_removes_one() {
    let mut tracker = tracker();
    apply_list(&mut tracker, vec![summary("a", 100)]);

    assert!(!tracker.link_event("m1", pending(1, 0, "b", 200)));
    assert_eq!(ids(&tracker), ["a", "b"]);

    assert!(!tracker.link_event("m1", decided(2, "a")));
    assert_eq!(ids(&tracker), ["b"]);

    assert!(!tracker.link_event("m1", expired(3, "b")));
    assert!(ids(&tracker).is_empty());
}

#[test]
fn an_event_seen_twice_counts_once() {
    let mut tracker = tracker();

    tracker.link_event("m1", pending(1, 0, "a", 100));
    tracker.link_event("m1", pending(1, 0, "a", 100));
    tracker.link_event("m1", pending(2, 0, "a", 100));

    assert_eq!(ids(&tracker), ["a"]);
}

#[test]
fn a_decision_for_a_call_not_listed_changes_nothing() {
    let mut tracker = tracker();
    apply_list(&mut tracker, vec![summary("a", 100)]);

    tracker.link_event("m1", decided(1, "ghost"));

    assert_eq!(ids(&tracker), ["a"]);
}

#[test]
fn lost_events_ask_for_the_lists_again() {
    let mut tracker = tracker();
    tracker.link_event("m1", pending(1, 0, "a", 100));

    let gap = tracker.link_event("m1", pending(4, 0, "d", 400));
    assert!(gap, "a hole in the sequence means events are gone");

    let mut counted = ApprovalTracker::default();
    counted.follow("m1", "vps-agents", true);
    counted.link_event("m1", pending(1, 0, "a", 100));
    assert!(
        counted.link_event("m1", pending(2, 2, "b", 200)),
        "the machine reports it dropped events"
    );
}

#[test]
fn the_list_read_after_a_resync_replaces_what_the_events_built() {
    let mut tracker = tracker();
    tracker.link_event("m1", pending(1, 0, "a", 100));
    tracker.link_event("m1", pending(4, 0, "d", 400));

    apply_list(&mut tracker, vec![summary("d", 400), summary("e", 500)]);

    assert_eq!(ids(&tracker), ["d", "e"]);
}

#[test]
fn a_reconnect_restarts_the_numbering_and_asks_for_the_lists() {
    let mut tracker = tracker();
    tracker.link_event("m1", pending(1, 0, "a", 100));
    tracker.link_event("m1", pending(2, 0, "b", 200));

    assert!(tracker.link_event("m1", LinkEvent::Resync));
    apply_list(&mut tracker, vec![summary("b", 200)]);
    assert!(!tracker.link_event("m1", pending(1, 0, "c", 300)));

    assert_eq!(ids(&tracker), ["b", "c"]);
}

#[test]
fn losing_the_link_keeps_the_last_known_calls_and_marks_them_stale() {
    let mut tracker = tracker();
    apply_list(&mut tracker, vec![summary("a", 100), summary("b", 200)]);

    tracker.set_reachable("m1", false);

    let snapshot = tracker.snapshot("m1").expect("followed");
    assert!(snapshot.stale);
    assert_eq!(snapshot.approvals.len(), 2);
    assert!(snapshot.approvals.iter().all(|approval| approval.stale));

    tracker.set_reachable("m1", true);
    let snapshot = tracker.snapshot("m1").expect("followed");
    assert!(!snapshot.stale);
    assert!(snapshot.approvals.iter().all(|approval| !approval.stale));
}

#[test]
fn a_call_names_its_connection_when_the_machine_reported_it() {
    let mut tracker = tracker();
    apply_list(&mut tracker, vec![summary("a", 100)]);
    assert_eq!(
        tracker.snapshot("m1").expect("followed").approvals[0].connection,
        "profile-1",
        "the id stands in until the names arrive"
    );

    tracker.apply_profiles(
        "m1",
        vec![
            serde_json::from_value::<ProfileSummary>(serde_json::json!({
                "id": "profile-1",
                "name": "shop-eu",
                "driver": "postgres",
                "environment": null,
                "read_only": false,
                "secret_source": "none",
                "driver_metadata": null
            }))
            .expect("profile summary"),
        ],
    );

    assert_eq!(
        tracker.snapshot("m1").expect("followed").approvals[0].connection,
        "shop-eu"
    );
}

#[test]
fn an_unfollowed_machine_has_no_snapshot() {
    let mut tracker = tracker();
    tracker.unfollow("m1");

    assert!(tracker.snapshot("m1").is_none());
    assert!(tracker.followed().is_empty());
    assert!(!tracker.link_event("m1", pending(1, 0, "a", 1)));
}
