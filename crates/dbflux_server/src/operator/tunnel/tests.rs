//! The audit row decision for a request whose transfer records its own end.

use super::{AuditPlan, records_request_row};

fn row_ending_with_transfer() -> AuditPlan {
    AuditPlan {
        kind: "object_read",
        audited: true,
        statement: false,
        classification: "Read".to_string(),
        environment: "allow",
        target: None,
        ends_with_transfer: true,
        store_event: None,
        store_request: false,
    }
}

#[test]
fn a_transfer_that_recorded_its_failure_is_not_recorded_again() {
    let audit = row_ending_with_transfer();

    assert!(!records_request_row(&audit, true, true));
}

#[test]
fn a_refusal_before_admission_keeps_its_request_row() {
    let audit = row_ending_with_transfer();

    assert!(records_request_row(&audit, true, false));
}

#[test]
fn a_successful_transfer_begin_records_only_when_it_ends() {
    let audit = row_ending_with_transfer();

    assert!(!records_request_row(&audit, false, false));
    assert!(!records_request_row(&audit, false, true));
}

#[test]
fn a_request_that_does_not_end_with_a_transfer_is_audited_as_usual() {
    let mut audit = row_ending_with_transfer();
    audit.ends_with_transfer = false;

    assert!(records_request_row(&audit, true, true));
    assert!(records_request_row(&audit, true, false));
}
