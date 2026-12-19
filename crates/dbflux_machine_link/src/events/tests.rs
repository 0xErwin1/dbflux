use dbflux_ipc::daemon_socket::{OperatorEvent, OperatorEventFrame, PendingApprovalSummary};

use super::*;

fn approval(pending_id: &str) -> PendingApprovalSummary {
    PendingApprovalSummary {
        pending_id: pending_id.to_string(),
        actor_id: "agent".to_string(),
        connection_id: "connection".to_string(),
        tool_id: "update_records".to_string(),
        classification: "Write".to_string(),
        status: "pending".to_string(),
        created_at_epoch_ms: 1,
    }
}

fn frame(sequence: u64, lost: u64, pending_id: &str) -> OperatorEventFrame {
    OperatorEventFrame::new(
        sequence,
        lost,
        OperatorEvent::ApprovalPending {
            approval: approval(pending_id),
        },
    )
}

#[test]
fn frames_in_order_are_applied_without_a_resync() {
    let mut intake = EventIntake::new();

    let first = intake.take(frame(1, 0, "a"));
    let second = intake.take(frame(2, 0, "b"));

    assert!(first.event.is_some() && !first.resync);
    assert!(second.event.is_some() && !second.resync);
}

#[test]
fn a_frame_whose_sequence_does_not_advance_is_dropped() {
    let mut intake = EventIntake::new();
    intake.take(frame(1, 0, "a"));
    intake.take(frame(2, 0, "b"));

    let repeated = intake.take(frame(2, 0, "b"));
    let older = intake.take(frame(1, 0, "a"));

    assert!(repeated.event.is_none() && !repeated.resync);
    assert!(older.event.is_none() && !older.resync);
}

#[test]
fn a_gap_in_the_sequence_applies_the_event_and_asks_for_a_resync() {
    let mut intake = EventIntake::new();
    intake.take(frame(1, 0, "a"));

    let after_gap = intake.take(frame(4, 0, "d"));

    assert!(after_gap.event.is_some());
    assert!(after_gap.resync);
    assert!(!intake.take(frame(5, 0, "e")).resync);
}

#[test]
fn a_growing_lost_counter_asks_for_one_resync() {
    let mut intake = EventIntake::new();
    intake.take(frame(1, 0, "a"));

    let lost = intake.take(frame(2, 3, "b"));
    let next = intake.take(frame(3, 3, "c"));

    assert!(lost.resync);
    assert!(!next.resync);
}

#[test]
fn a_new_connection_starts_the_sequence_again() {
    let mut intake = EventIntake::new();
    intake.take(frame(1, 5, "a"));
    intake.take(frame(2, 5, "b"));

    intake.reconnected();
    let first = intake.take(frame(1, 0, "c"));

    assert!(first.event.is_some());
    assert!(!first.resync);
}

#[test]
fn an_event_this_build_does_not_know_is_not_applied() {
    let mut intake = EventIntake::new();

    let unknown = intake.take(OperatorEventFrame::new(1, 0, OperatorEvent::Unknown));

    assert!(unknown.event.is_none());
    assert!(!unknown.resync);
    assert!(!intake.take(frame(2, 0, "a")).resync);
}

#[test]
fn a_link_event_resync_resets_the_intake() {
    let mut intake = EventIntake::new();
    intake.take(frame(1, 0, "a"));

    let outcome = intake.take_link_event(LinkEvent::Resync);

    assert!(outcome.resync);
    assert!(outcome.event.is_none());
    assert!(intake.take(frame(1, 0, "b")).event.is_some());
}
