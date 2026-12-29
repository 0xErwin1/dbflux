use dbflux_ipc::daemon_socket::{
    OperatorEvent, OperatorReply, PendingApprovalSummary, RowEstimate, error_code,
};

use super::*;

fn approval(pending_id: &str, created_at_epoch_ms: i64) -> PendingApprovalSummary {
    PendingApprovalSummary {
        pending_id: pending_id.to_string(),
        actor_id: "agent".to_string(),
        connection_id: "connection".to_string(),
        tool_id: "update_records".to_string(),
        classification: "Write".to_string(),
        status: "pending".to_string(),
        created_at_epoch_ms,
    }
}

fn ids(book: &ApprovalBook) -> Vec<&str> {
    book.items()
        .iter()
        .map(|item| item.pending_id.as_str())
        .collect()
}

#[test]
fn a_list_replaces_the_book_oldest_first_and_marks_nothing_new() {
    let mut book = ApprovalBook::new();

    book.replace(vec![
        approval("b", 20),
        approval("a", 10),
        approval("c", 30),
    ]);

    assert_eq!(ids(&book), ["a", "b", "c"]);
    assert!(!book.is_fresh("a"));
}

#[test]
fn a_pushed_approval_is_added_in_order_and_marked_new() {
    let mut book = ApprovalBook::new();
    book.replace(vec![approval("a", 10), approval("c", 30)]);

    let change = book.apply(&OperatorEvent::ApprovalPending {
        approval: approval("b", 20),
    });

    assert_eq!(change, BookChange::Added("b".to_string()));
    assert_eq!(ids(&book), ["a", "b", "c"]);
    assert!(book.is_fresh("b"));
}

#[test]
fn the_same_approval_pushed_twice_is_one_entry() {
    let mut book = ApprovalBook::new();
    let event = OperatorEvent::ApprovalPending {
        approval: approval("a", 10),
    };

    assert_eq!(book.apply(&event), BookChange::Added("a".to_string()));
    assert_eq!(book.apply(&event), BookChange::None);

    assert_eq!(ids(&book), ["a"]);
}

#[test]
fn a_decision_or_an_expiry_removes_the_approval() {
    let mut book = ApprovalBook::new();
    book.replace(vec![approval("a", 10), approval("b", 20)]);

    let decided = book.apply(&OperatorEvent::ApprovalDecided {
        approval: approval("a", 10),
    });
    let expired = book.apply(&OperatorEvent::ApprovalExpired {
        approval: approval("b", 20),
    });

    assert_eq!(decided, BookChange::Removed("a".to_string()));
    assert_eq!(expired, BookChange::Removed("b".to_string()));
    assert!(book.items().is_empty());
}

#[test]
fn removing_what_is_not_there_changes_nothing() {
    let mut book = ApprovalBook::new();
    book.replace(vec![approval("a", 10)]);

    let change = book.apply(&OperatorEvent::ApprovalDecided {
        approval: approval("zzz", 1),
    });

    assert_eq!(change, BookChange::None);
    assert_eq!(ids(&book), ["a"]);
}

#[test]
fn an_event_about_the_store_leaves_the_book_alone() {
    let mut book = ApprovalBook::new();
    book.replace(vec![approval("a", 10)]);

    let change = book.apply(&OperatorEvent::Unknown);

    assert_eq!(change, BookChange::None);
}

#[test]
fn a_new_list_keeps_what_was_new_only_while_it_is_still_pending() {
    let mut book = ApprovalBook::new();
    book.apply(&OperatorEvent::ApprovalPending {
        approval: approval("b", 20),
    });
    book.apply(&OperatorEvent::ApprovalPending {
        approval: approval("c", 30),
    });

    book.replace(vec![approval("b", 20)]);

    assert!(book.is_fresh("b"));
    assert!(!book.is_fresh("c"));
}

#[test]
fn looking_at_an_approval_ends_its_new_mark() {
    let mut book = ApprovalBook::new();
    book.apply(&OperatorEvent::ApprovalPending {
        approval: approval("b", 20),
    });

    book.seen("b");

    assert!(!book.is_fresh("b"));
}

fn decided(status: &str) -> OperatorReply {
    OperatorReply::ExecutionDecided {
        pending_id: "a".to_string(),
        status: status.to_string(),
    }
}

fn error(code: &str) -> OperatorReply {
    OperatorReply::Error {
        code: code.to_string(),
        message: "the machine says no".to_string(),
        confirmation: None,
        file_kind: None,
    }
}

#[test]
fn a_decided_reply_is_the_decision_that_was_asked_for() {
    assert_eq!(
        interpret_decision(&decided("approved"), Decision::Approve),
        DecisionOutcome::Applied(Decision::Approve)
    );
    assert_eq!(
        interpret_decision(&decided("rejected"), Decision::Reject),
        DecisionOutcome::Applied(Decision::Reject)
    );
}

#[test]
fn a_missing_audit_row_leaves_the_decision_standing_and_says_not_to_decide_again() {
    assert_eq!(
        interpret_decision(&error(error_code::AUDIT_UNAVAILABLE), Decision::Approve),
        DecisionOutcome::NotAudited {
            decision: Decision::Approve,
            message: "the machine says no".to_string()
        }
    );
}

#[test]
fn a_pending_that_is_gone_was_decided_elsewhere() {
    assert_eq!(
        interpret_decision(&error(error_code::PENDING_NOT_FOUND), Decision::Reject),
        DecisionOutcome::AlreadyDecided
    );
}

#[test]
fn any_other_error_keeps_its_code_and_message() {
    assert_eq!(
        interpret_decision(&error(error_code::APPROVAL_FAILED), Decision::Approve),
        DecisionOutcome::Failed {
            code: "approval_failed".to_string(),
            message: "the machine says no".to_string()
        }
    );
}

#[test]
fn a_reply_that_is_not_a_decision_is_a_failure_not_a_success() {
    assert!(matches!(
        interpret_decision(&OperatorReply::StoreUnlocked, Decision::Approve),
        DecisionOutcome::Failed { .. }
    ));
}

#[test]
fn the_estimate_reads_as_a_count_or_as_the_reason_it_is_missing() {
    let exact = RowEstimate::Available {
        rows: 12,
        exact: true,
        method: "count".to_string(),
    };
    let estimated = RowEstimate::Available {
        rows: 1204,
        exact: false,
        method: "count".to_string(),
    };
    let missing = RowEstimate::Unavailable {
        reason: "no predicate".to_string(),
    };

    assert_eq!(
        estimate_line(&exact),
        EstimateLine::Rows {
            rows: 12,
            exact: true
        }
    );
    assert_eq!(
        estimate_line(&estimated),
        EstimateLine::Rows {
            rows: 1204,
            exact: false
        }
    );
    assert_eq!(
        estimate_line(&missing),
        EstimateLine::Unavailable {
            reason: "no predicate".to_string()
        }
    );
}

#[test]
fn a_list_keeps_what_was_pushed_after_its_request() {
    let mut book = ApprovalBook::new();
    book.replace(vec![approval("a", 10)]);
    let read = book.begin_read();
    book.apply(&OperatorEvent::ApprovalPending {
        approval: approval("b", 20),
    });
    book.apply(&OperatorEvent::ApprovalDecided {
        approval: approval("a", 10),
    });

    assert!(book.finish_read(read, Some(vec![approval("a", 10)])));

    assert_eq!(ids(&book), ["b"]);
    assert!(book.is_fresh("b"));
}

#[test]
fn the_reply_of_a_superseded_read_is_discarded() {
    let mut book = ApprovalBook::new();
    let older = book.begin_read();
    let newer = book.begin_read();

    assert!(book.finish_read(newer, Some(vec![approval("b", 20)])));
    assert!(!book.finish_read(older, Some(vec![approval("a", 10)])));

    assert_eq!(ids(&book), ["b"]);
}

#[test]
fn a_failed_read_keeps_the_list_and_stops_recording() {
    let mut book = ApprovalBook::new();
    book.replace(vec![approval("a", 10)]);
    let read = book.begin_read();

    assert!(book.finish_read(read, None));

    assert_eq!(ids(&book), ["a"]);
    assert!(book.since_read.is_none());
}

#[test]
fn a_call_opened_during_a_read_is_not_marked_new_again() {
    let mut book = ApprovalBook::new();
    let read = book.begin_read();
    book.apply(&OperatorEvent::ApprovalPending {
        approval: approval("b", 20),
    });
    book.seen("b");

    assert!(book.finish_read(read, Some(Vec::new())));

    assert_eq!(ids(&book), ["b"]);
    assert!(!book.is_fresh("b"));
}
