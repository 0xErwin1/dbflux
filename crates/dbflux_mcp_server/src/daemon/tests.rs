//! The accept loop's own limits (C2', C11).
//!
//! Two things here keep a broken or hostile peer from harming the daemon itself:
//! a transient accept failure is retried instead of ending the process, and the
//! audit rows a refusal produces are rate-limited per uid so a reconnect loop
//! cannot grow the audit log without bound.

use std::io;
use std::time::{Duration, Instant, SystemTime};

use dbflux_ipc::daemon_socket::DaemonSocketError;

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use super::refusals::{
    REFUSAL_AUDIT_ROWS_PER_WINDOW, REFUSAL_AUDIT_WINDOW, RefusalAudit, RefusalRecord,
    RefusalWindowClosed,
};
use super::{
    ACCEPT_BACKOFF, ACCEPT_ESCALATION_THRESHOLD, ACCEPT_MAX_BACKOFF, AcceptFailureMonitor,
    AcceptStep, ConnectionTasks, accept_escalation_summary, accept_step, errno_text,
    suppressed_refusal_summary,
};

/// The refusal reason the daemon records, so the allowance is per reason too.
const REASON: &str = "peer_not_authorized";

fn accept_failure(errno: libc::c_int) -> DaemonSocketError {
    DaemonSocketError::AcceptFailed {
        path: "/run/dbflux/agent.sock".into(),
        source: io::Error::from_raw_os_error(errno),
    }
}

#[test]
fn a_transient_accept_failure_backs_off_and_keeps_accepting() {
    for errno in [
        libc::ECONNABORTED,
        libc::EINTR,
        libc::EMFILE,
        libc::ENFILE,
        libc::ENOBUFS,
        libc::ENOMEM,
    ] {
        assert!(
            matches!(accept_step(&accept_failure(errno)), AcceptStep::Retry),
            "errno {errno} must not stop the accept loop"
        );
    }
}

#[test]
fn the_accept_escalation_names_the_errno_as_a_number() {
    assert_eq!(errno_text(Some(24)), "errno 24");
    assert_eq!(errno_text(None), "no errno");

    let summary = accept_escalation_summary(Some(24));
    assert!(
        summary.contains("errno 24"),
        "an operator reads the errno, not its debug form: {summary}"
    );
    assert!(
        !summary.contains("Some("),
        "the summary is not a debug dump: {summary}"
    );
}

#[test]
fn any_other_accept_failure_stops_the_accept_loop() {
    for errno in [libc::EBADF, libc::ENOTSOCK, libc::EACCES, libc::EINVAL] {
        assert!(
            matches!(accept_step(&accept_failure(errno)), AcceptStep::Stop),
            "errno {errno} is not something a retry fixes"
        );
    }
}

#[test]
fn the_refusal_audit_records_at_most_its_rows_per_window_and_aggregates_the_rest() {
    let window = Duration::from_secs(60);
    let mut audit = RefusalAudit::new(3, window);
    let opened = Instant::now();

    for row in 1..=3 {
        assert_eq!(
            audit.decide(7, REASON, opened + Duration::from_secs(row)),
            RefusalRecord::Row,
            "row {row} is inside the window's allowance"
        );
    }
    // A reconnect loop past the allowance writes nothing until the window closes.
    for suppressed in 1..=4 {
        assert_eq!(
            audit.decide(
                7,
                REASON,
                opened + Duration::from_secs(3) + Duration::from_millis(suppressed)
            ),
            RefusalRecord::Suppressed,
            "refusal {suppressed} past the allowance is only counted"
        );
    }

    // The window closes: one aggregated row reports what it suppressed, and the
    // refusal that opened the new window is recorded as its first row.
    let closed = match audit.decide(7, REASON, opened + window + Duration::from_secs(1)) {
        RefusalRecord::RowAndSuppressed(closed) => closed,
        other => panic!("the window must report what it suppressed, got {other:?}"),
    };
    assert_eq!(closed.suppressed, 4);
    assert_eq!(
        audit.decide(7, REASON, opened + window + Duration::from_secs(2)),
        RefusalRecord::Row
    );
}

#[test]
fn each_uid_has_its_own_refusal_window() {
    let mut audit = RefusalAudit::new(1, Duration::from_secs(60));
    let opened = Instant::now();

    assert_eq!(audit.decide(7, REASON, opened), RefusalRecord::Row);
    assert_eq!(audit.decide(7, REASON, opened), RefusalRecord::Suppressed);

    assert_eq!(
        audit.decide(8, REASON, opened),
        RefusalRecord::Row,
        "one agent's reconnect loop must not silence another agent's refusal"
    );
}

#[test]
fn the_backoff_grows_to_its_cap_and_escalates_once() {
    let mut monitor = AcceptFailureMonitor::default();

    // The first retries back off from the base delay and then cap.
    let first = monitor.after_transient();
    assert_eq!(first.backoff, ACCEPT_BACKOFF);
    assert!(!first.report, "one failure is noise, not an event");

    let mut previous = first.backoff;
    for _ in 1..ACCEPT_ESCALATION_THRESHOLD - 1 {
        let step = monitor.after_transient();
        assert!(
            !step.report,
            "nothing is reported before the threshold is reached"
        );
        assert!(
            step.backoff >= previous,
            "the backoff never shrinks while failures continue"
        );
        assert!(
            step.backoff <= ACCEPT_MAX_BACKOFF,
            "the backoff is capped at {ACCEPT_MAX_BACKOFF:?}"
        );
        previous = step.backoff;
    }

    assert!(
        monitor.after_transient().report,
        "the failure that reaches the threshold is reported"
    );
    assert_eq!(
        monitor.after_transient().backoff,
        ACCEPT_MAX_BACKOFF,
        "escalation happens at the cap, not past it"
    );
    assert!(
        !monitor.after_transient().report,
        "the event is written once, not on every further failure"
    );
}

#[test]
fn the_accept_backoff_caps_at_five_seconds() {
    // The number is part of what an operator is told when the daemon cannot accept.
    assert_eq!(ACCEPT_MAX_BACKOFF, Duration::from_secs(5));
    assert_eq!(
        super::backoff_after(1_000),
        ACCEPT_MAX_BACKOFF,
        "a run of failures long enough to notice is capped, not exponential forever"
    );
}

#[test]
fn a_successful_accept_clears_the_escalation() {
    let mut monitor = AcceptFailureMonitor::default();
    for _ in 0..=ACCEPT_ESCALATION_THRESHOLD {
        monitor.after_transient();
    }

    monitor.after_accept();

    let step = monitor.after_transient();
    assert_eq!(
        step.backoff, ACCEPT_BACKOFF,
        "a connection that arrived resets the backoff to the base delay"
    );
    assert!(!step.report, "and the escalation starts over");

    // The call above is the first failure of the new run, so this fills up to one
    // before the threshold and the next call reaches it.
    for _ in 1..ACCEPT_ESCALATION_THRESHOLD - 1 {
        assert!(
            !monitor.after_transient().report,
            "the second run stays quiet until it reaches the threshold"
        );
    }
    assert!(
        monitor.after_transient().report,
        "a second run of failures escalates again"
    );
}

#[test]
fn suppressed_refusals_are_reported_when_the_audit_is_flushed() {
    let mut audit = RefusalAudit::new(1, Duration::from_secs(3600));
    let opened = Instant::now();
    assert_eq!(audit.decide(7, REASON, opened), RefusalRecord::Row);
    for suppressed in 1..=3 {
        assert_eq!(
            audit.decide(7, REASON, opened + Duration::from_secs(suppressed)),
            RefusalRecord::Suppressed
        );
    }

    let flushed = audit.flush();
    assert_eq!(flushed.len(), 1, "one entry per uid and reason");
    assert_eq!(flushed[0].uid, 7);
    assert_eq!(flushed[0].reason, REASON);
    assert_eq!(flushed[0].closed.suppressed, 3);

    assert!(
        audit.flush().is_empty(),
        "a flushed count is not reported twice"
    );
}

#[test]
fn a_flushed_refusal_window_does_not_count_its_refusals_twice() {
    let window = Duration::from_secs(3600);
    let mut audit = RefusalAudit::new(1, window);
    let opened = Instant::now();
    assert_eq!(audit.decide(7, REASON, opened), RefusalRecord::Row);
    for suppressed in 1..=3 {
        assert_eq!(
            audit.decide(7, REASON, opened + Duration::from_millis(suppressed)),
            RefusalRecord::Suppressed
        );
    }

    let flushed = audit.flush();
    assert_eq!(flushed.len(), 1, "one entry per uid and reason");
    assert_eq!(flushed[0].closed.suppressed, 3);
    assert!(
        audit.flush().is_empty(),
        "a flushed count is not reported a second time"
    );

    // Refusals after the flush are new counts, and the next window reports only
    // those: the flushed three are already in the audit log.
    for suppressed in 4..=5 {
        assert_eq!(
            audit.decide(7, REASON, opened + Duration::from_millis(suppressed)),
            RefusalRecord::Suppressed
        );
    }
    let closed = match audit.decide(7, REASON, opened + window + Duration::from_secs(1)) {
        RefusalRecord::RowAndSuppressed(closed) => closed,
        other => panic!("the next window reports what it suppressed, got {other:?}"),
    };
    assert_eq!(
        closed.suppressed, 2,
        "the window counts only the refusals after the flush"
    );
}

#[test]
fn the_aggregated_row_names_the_window_it_covers() {
    let opened = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let closed = RefusalWindowClosed {
        suppressed: 9,
        opened_at: opened,
        closed_at: opened + Duration::from_secs(60),
    };

    let summary =
        suppressed_refusal_summary(7, std::path::Path::new("/run/dbflux/agent.sock"), &closed);

    let opening = chrono::DateTime::<chrono::Utc>::from(opened)
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let closing = chrono::DateTime::<chrono::Utc>::from(opened + Duration::from_secs(60))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    assert!(summary.contains("Suppressed 9"), "{summary}");
    assert!(summary.contains(&opening), "{summary}");
    assert!(summary.contains(&closing), "{summary}");
    assert!(
        !summary.contains("the last audit window"),
        "the row says which window it covers: {summary}"
    );
}

#[test]
fn the_production_allowance_bounds_a_reconnect_loop() {
    // The numbers are part of the guarantee an operator reads in the docs.
    assert_eq!(REFUSAL_AUDIT_ROWS_PER_WINDOW, 5);
    assert_eq!(REFUSAL_AUDIT_WINDOW, Duration::from_secs(60));
}

/// Marks a connection task as ended however it ends: by returning, or by being
/// aborted, which is how a shutdown stops one.
struct EndedOnDrop(Arc<AtomicBool>);

impl Drop for EndedOnDrop {
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

#[tokio::test]
async fn stopping_the_connections_ends_every_task_the_daemon_holds() {
    let connections = ConnectionTasks::default();
    let ended = Arc::new(AtomicBool::new(false));
    for _ in 0..2 {
        // The guard is created here, not inside the task: a task aborted before its
        // first poll is dropped whole, and only what it captured is dropped with it.
        let ended = EndedOnDrop(Arc::clone(&ended));
        connections.remember(tokio::spawn(async move {
            let _ended = ended;
            std::future::pending::<()>().await;
        }));
    }
    // A connection that already ended is not an error either.
    connections.remember(tokio::spawn(async {}));

    let errors = connections.stop_all(Duration::from_secs(5)).await;

    assert!(
        errors.is_empty(),
        "stopping the connections reported {errors:?}"
    );
    assert!(
        ended.load(std::sync::atomic::Ordering::SeqCst),
        "a connection that was still serving is ended by the stop"
    );
}

#[tokio::test]
async fn a_finished_connection_is_forgotten_when_the_next_one_is_remembered() {
    let connections = ConnectionTasks::default();
    connections.remember(tokio::spawn(async {}));
    tokio::time::sleep(Duration::from_millis(20)).await;

    connections.remember(tokio::spawn(std::future::pending::<()>()));

    assert_eq!(
        connections.len(),
        1,
        "the registry does not grow with connections that already ended"
    );
}
