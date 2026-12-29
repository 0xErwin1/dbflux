//! Moved from the module's inline tests.

use std::time::Duration;

use dbflux_core::ConnectionProfile;
use dbflux_core::observability::types::EventOutcome;

use crate::operator::audit::*;

#[test]
fn rows_within_the_allowance_are_written() {
    let mut audit = RefusalAudit::new(2, Duration::from_secs(60));
    let now = std::time::Instant::now();

    assert_eq!(
        audit.decide(7, "peer_not_authorized", now),
        RefusalRecord::Row
    );
    assert_eq!(
        audit.decide(7, "peer_not_authorized", now),
        RefusalRecord::Row
    );
}

#[test]
fn rows_past_the_allowance_are_counted_and_reported_on_the_next_window() {
    let mut audit = RefusalAudit::new(1, Duration::from_secs(60));
    let now = std::time::Instant::now();

    assert_eq!(
        audit.decide(7, "peer_not_authorized", now),
        RefusalRecord::Row
    );
    assert_eq!(
        audit.decide(7, "peer_not_authorized", now),
        RefusalRecord::Suppressed
    );
    assert_eq!(
        audit.decide(7, "peer_not_authorized", now),
        RefusalRecord::Suppressed
    );

    let later = now + Duration::from_secs(61);
    match audit.decide(7, "peer_not_authorized", later) {
        RefusalRecord::RowAndSuppressed(closed) => {
            assert_eq!(closed.suppressed, 2, "both suppressed refusals are said");
        }
        other => panic!("the next window reports what it suppressed: {other:?}"),
    }
}

#[test]
fn the_reasons_are_counted_separately() {
    let mut audit = RefusalAudit::new(1, Duration::from_secs(60));
    let now = std::time::Instant::now();

    assert_eq!(
        audit.decide(7, "peer_not_authorized", now),
        RefusalRecord::Row
    );
    assert_eq!(
        audit.decide(7, "per_uid_connection_cap", now),
        RefusalRecord::Row
    );
}

#[test]
fn the_flush_reports_what_windows_suppressed_and_clears_the_registry() {
    let mut audit = RefusalAudit::new(1, Duration::from_secs(60));
    let now = std::time::Instant::now();

    audit.decide(7, "peer_not_authorized", now);
    audit.decide(7, "peer_not_authorized", now);
    audit.decide(9, "peer_not_authorized", now);

    let pending = audit.flush();
    assert_eq!(pending.len(), 1, "only uid 7 suppressed a refusal");
    assert_eq!(pending[0].uid, 7);
    assert_eq!(pending[0].reason, "peer_not_authorized");
    assert_eq!(pending[0].closed.suppressed, 1);

    assert!(
        audit.flush().is_empty(),
        "a flushed window has nothing left to say"
    );
    assert!(
        audit.windows.is_empty(),
        "a flush leaves no window behind: over a long run a peer that never \
         returns must not grow the registry"
    );
}

#[test]
fn a_driver_failure_message_never_reaches_the_audit_row() {
    let profile = ConnectionProfile::new(
        "leaky",
        dbflux_core::DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: "db.example.com".to_string(),
            port: 5432,
            user: "app".to_string(),
            database: "app".to_string(),
            ssl_mode: None,
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    );

    // A driver's failure text can quote the statement — the token a
    // syntax error names, the value a cast refused. A secret inside such
    // a fragment must not reach the audit database.
    let event = statement_event(
        7,
        &profile,
        StatementOutcome {
            classification: "Write",
            environment: "allow",
            confirmation: "not_required",
            outcome: EventOutcome::Failure,
            error_code: Some("execution_failed"),
            error_message: Some(
                "the driver said: 'DROP TABLE users' with secret 'do-not-leak-this'",
            ),
            driver_request: None,
            target: None,
        },
    );

    assert_eq!(
        event.error_code.as_deref(),
        Some("execution_failed"),
        "the row keeps the code"
    );
    let message = event.error_message.as_deref().expect("a message");
    assert!(
        !message.contains("do-not-leak-this") && !message.contains("DROP TABLE"),
        "the driver's raw text never reaches the audit row: {message}"
    );
}

#[test]
fn the_channel_s_own_refusal_messages_reach_the_audit_row() {
    let profile = ConnectionProfile::new(
        "guarded",
        dbflux_core::DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: "db.example.com".to_string(),
            port: 5432,
            user: "app".to_string(),
            database: "app".to_string(),
            ssl_mode: None,
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    );

    // The channel's own refusals are its own text, not a driver's: they
    // stay in the row, where an operator reads why.
    let event = statement_event(
        7,
        &profile,
        StatementOutcome {
            classification: "Write",
            environment: "refuse",
            confirmation: "not_required",
            outcome: EventOutcome::Failure,
            error_code: Some("read_only"),
            error_message: Some("profile 'guarded' is read-only; the channel refuses"),
            driver_request: None,
            target: None,
        },
    );

    assert_eq!(
        event.error_message.as_deref(),
        Some("profile 'guarded' is read-only; the channel refuses")
    );
}

#[test]
fn a_copy_that_is_not_durable_is_a_warning_event_and_a_durable_one_is_info() {
    use dbflux_core::observability::types::EventSeverity;

    let durable = copy_event(1000, "src", "new", "db", 2, None, None);
    assert_eq!(durable.level, EventSeverity::Info);

    let not_durable = copy_event(1000, "src", "new", "db", 2, Some("sync failed"), None);
    assert_eq!(not_durable.level, EventSeverity::Warn);
    assert!(
        not_durable.summary.contains("not durable"),
        "{}",
        not_durable.summary
    );
}
