//! How the accept loop backs off, escalates and decides to stop.

use std::time::Duration;

use dbflux_ipc::daemon_socket::DaemonSocketError;

/// How long the accept loop waits after the first transient accept failure before
/// trying again. Short enough that a connection arriving in the meantime is not
/// lost for long, long enough that a persistent `EMFILE` does not spin.
pub(crate) const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

/// The longest the accept loop waits between retries. A resource exhaustion that
/// lasts must not turn into a tight loop.
pub(crate) const ACCEPT_MAX_BACKOFF: Duration = Duration::from_secs(5);

/// How many consecutive transient accept failures the loop tolerates before it
/// writes one audit row: fifty retries at the base delay is about five seconds of a
/// daemon that accepts nothing, which an operator must be able to see.
pub(crate) const ACCEPT_ESCALATION_THRESHOLD: usize = 50;

/// What one transient accept failure asks of the loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TransientAccept {
    /// How long to wait before accepting again.
    pub backoff: Duration,
    /// Whether this failure is the one to report.
    pub report: bool,
}

/// Counts consecutive transient accept failures, so the loop backs off further the
/// longer it fails and reports the exhaustion once.
#[derive(Debug, Default)]
pub(crate) struct AcceptFailureMonitor {
    consecutive: usize,
    reported: bool,
}

impl AcceptFailureMonitor {
    /// Records one transient failure: the backoff to wait and whether it is the one
    /// this run must report.
    pub(crate) fn after_transient(&mut self) -> TransientAccept {
        self.consecutive = self.consecutive.saturating_add(1);
        let report = self.consecutive == ACCEPT_ESCALATION_THRESHOLD && !self.reported;
        if report {
            self.reported = true;
        }
        TransientAccept {
            backoff: backoff_after(self.consecutive),
            report,
        }
    }

    /// A peer arrived: the listener works, so the next failure starts over.
    pub(crate) fn after_accept(&mut self) {
        self.consecutive = 0;
        self.reported = false;
    }
}

/// The backoff after `consecutive` transient failures: the base delay, doubled per
/// failure, capped.
pub(crate) fn backoff_after(consecutive: usize) -> Duration {
    let doublings = u32::try_from(consecutive.saturating_sub(1))
        .unwrap_or(u32::MAX)
        .min(6);
    let millis = ACCEPT_BACKOFF
        .as_millis()
        .saturating_mul(1u128 << doublings)
        .min(ACCEPT_MAX_BACKOFF.as_millis());
    Duration::from_millis(u64::try_from(millis).unwrap_or(u64::MAX))
}

/// What the escalation row says: how long the socket has failed and how far the
/// loop backs off, which is what an operator needs to act on it.
pub(crate) fn accept_escalation_summary(errno: Option<i32>) -> String {
    format!(
        "The agent socket has failed to accept for {ACCEPT_ESCALATION_THRESHOLD} consecutive \
         attempts ({}); the daemon is still running and backing off to {ACCEPT_MAX_BACKOFF:?}",
        errno_text(errno)
    )
}

/// The errno of a failed accept, said the way an operator reads it: `errno 24`,
/// not `Some(24)`.
pub(crate) fn errno_text(errno: Option<i32>) -> String {
    match errno {
        Some(code) => format!("errno {code}"),
        None => "no errno".to_string(),
    }
}

/// What the accept loop does after `accept` failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AcceptStep {
    /// The failure is transient: back off and accept again. How long to wait is
    /// the loop's own business: [`AcceptFailureMonitor`] grows the delay while the
    /// listener keeps failing.
    Retry,
    /// The failure says the listener is unusable: stop with the error.
    Stop,
}

/// Decides whether a failed accept is retried or ends the accept loop (C11).
///
/// The kernel reports a connection aborted between the handshake and the accept,
/// an interrupted call, and exhausted descriptors, buffers or memory as transient
/// `accept` failures: they say nothing about the listener itself, so ending the
/// daemon over one would be a self-inflicted outage. Everything else — a closed
/// listener, a descriptor that is not a socket, a permission the kernel denies —
/// is permanent and stops the loop with the error.
pub(crate) fn accept_step(error: &DaemonSocketError) -> AcceptStep {
    if error.is_transient_accept() {
        AcceptStep::Retry
    } else {
        AcceptStep::Stop
    }
}
