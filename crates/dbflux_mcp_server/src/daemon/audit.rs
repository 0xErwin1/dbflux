//! The daemon's audit writes: refusal rows, escalations and the queue that
//! carries them off the accept loop (F18).

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use dbflux_core::observability::EventOrigin;
use dbflux_core::observability::EventSink;
use dbflux_core::observability::actions;
use dbflux_core::observability::types::{EventCategory, EventOutcome, EventRecord, EventSeverity};
use dbflux_ipc::daemon_socket::{DaemonSocketError, PeerRefusal};

use super::DaemonServer;
use super::accept_policy::{
    ACCEPT_ESCALATION_THRESHOLD, ACCEPT_MAX_BACKOFF, accept_escalation_summary,
};
use super::audit_actions::{
    SYSTEM_ACCEPT_ESCALATED, SYSTEM_AUDIT_ROWS_DROPPED, SYSTEM_CLIENT_TEARDOWN_FAILED,
};
use super::audit_queue::{AuditJob, Enqueued};
use super::first_byte::MAX_PENDING_PER_UID;
use super::refusals::{RefusalRecord, RefusalWindowClosed, SuppressedRefusals};
use super::request_rate::{PeerScope, RATE_LIMITED};

/// How long the daemon waits for one audit row to be written.
///
/// A database wedged longer than this must not hold the accept loop, the
/// signal select or the shutdown with it.
pub(crate) const AUDIT_WRITE_BOUND: Duration = Duration::from_secs(6);

/// How long the storage layer retries a locked database for one audit row. It
/// is shorter than [`AUDIT_WRITE_BOUND`], so a row is either committed before
/// the bound or abandoned before it: the blocking task cannot commit a row
/// after the daemon reported the write as not done.
pub(crate) const AUDIT_WRITE_DEADLINE: Duration = Duration::from_secs(4);

/// The summary of the aggregated refusal row: the count and the window it covers.
pub(crate) fn suppressed_refusal_summary(
    peer_uid: u32,
    socket_path: &Path,
    closed: &RefusalWindowClosed,
) -> String {
    format!(
        "Suppressed {} further agent connection refusals from uid {peer_uid} on {} between {} and \
         {}",
        closed.suppressed,
        socket_path.display(),
        window_timestamp(closed.opened_at),
        window_timestamp(closed.closed_at)
    )
}

/// The aggregate for requests refused by the rate: the connection was not.
pub(crate) fn suppressed_rate_summary(
    peer_uid: u32,
    socket_path: &Path,
    closed: &RefusalWindowClosed,
) -> String {
    format!(
        "Suppressed {} further over-rate requests from uid {peer_uid} on {} between {} and {}",
        closed.suppressed,
        socket_path.display(),
        window_timestamp(closed.opened_at),
        window_timestamp(closed.closed_at)
    )
}

fn window_timestamp(at: std::time::SystemTime) -> String {
    chrono::DateTime::<chrono::Utc>::from(at).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

impl DaemonServer {
    /// Records a refused peer, which is exactly what a uid allowlist rejects.
    pub(super) async fn record_refusal(&self, refusal: &PeerRefusal) {
        let peer_uid = refusal.peer_uid();
        let socket_path = refusal.socket_path();
        match self.refusal_record(peer_uid, "peer_not_authorized") {
            RefusalRecord::Suppressed => {}
            RefusalRecord::Row => {
                self.record_peer_event(
                    peer_uid,
                    socket_path,
                    "peer_not_authorized",
                    format!(
                        "Refused an agent connection from uid {peer_uid} on {}",
                        socket_path.display()
                    ),
                    "daemon_peer_not_authorized",
                )
                .await;
            }
            RefusalRecord::RowAndSuppressed(closed) => {
                for window in &closed {
                    self.record_suppressed(peer_uid, socket_path, window, "peer_not_authorized")
                        .await;
                }
                self.record_peer_event(
                    peer_uid,
                    socket_path,
                    "peer_not_authorized",
                    format!(
                        "Refused an agent connection from uid {peer_uid} on {}",
                        socket_path.display()
                    ),
                    "daemon_peer_not_authorized",
                )
                .await;
            }
        }
    }

    /// Records a request refused for exceeding the uid's rate (C11, F10), under
    /// the same per-uid row allowance as the other refusals, so a flood writes a
    /// bounded number of rows and an aggregate.
    pub(super) async fn record_rate_refusal(&self, scope: &PeerScope) {
        let (uid, path) = (scope.uid, scope.socket_path.as_path());
        let decision =
            self.refusal_record_scoped(uid, RATE_LIMITED, scope.operator_link.as_deref());
        match decision {
            RefusalRecord::Suppressed => {}
            RefusalRecord::Row => self.record_rate_row(scope, path).await,
            RefusalRecord::RowAndSuppressed(closed) => {
                for window in &closed {
                    self.record_suppressed(uid, path, window, RATE_LIMITED)
                        .await;
                }
                self.record_rate_row(scope, path).await;
            }
        }
    }

    pub(super) async fn record_rate_row(&self, scope: &PeerScope, socket_path: &Path) {
        if let Some(client) = scope.operator_link.as_deref() {
            self.record_linked_rate_row(scope.uid, client).await;
            return;
        }
        let uid = scope.uid;
        self.record_peer_event(
            uid,
            socket_path,
            RATE_LIMITED,
            format!(
                "Refused a request from uid {uid} on {}: it is over the rate of {} requests per \
                 second (burst {})",
                socket_path.display(),
                self.request_rates.refill_per_second(),
                self.request_rates.burst()
            ),
            RATE_LIMITED,
        )
        .await;
    }

    async fn record_linked_rate_row(&self, operator_uid: u32, client: &str) {
        let summary = format!(
            "Refused a request from operator uid {operator_uid} on the operator link for client \
             '{client}': it is over the rate of {} requests per second (burst {})",
            self.request_rates.refill_per_second(),
            self.request_rates.burst()
        );
        self.record_linked_rate_event(
            operator_uid,
            client,
            summary,
            serde_json::json!({
                "reason": RATE_LIMITED,
                "operator_uid": operator_uid,
                "client": client,
                "via": "operator_link",
                "origin": "operator_link",
            }),
        )
        .await;
    }

    async fn record_linked_rate_suppressed(
        &self,
        operator_uid: u32,
        client: &str,
        closed: &RefusalWindowClosed,
    ) {
        let summary = format!(
            "Suppressed {} further over-rate requests from operator uid {operator_uid} on the operator \
             link for client '{client}' between {} and {}",
            closed.suppressed,
            window_timestamp(closed.opened_at),
            window_timestamp(closed.closed_at)
        );
        self.record_linked_rate_event(
            operator_uid,
            client,
            summary,
            serde_json::json!({
                "reason": RATE_LIMITED,
                "operator_uid": operator_uid,
                "client": client,
                "via": "operator_link",
                "origin": "operator_link",
                "suppressed": closed.suppressed,
            }),
        )
        .await;
    }

    async fn record_linked_rate_event(
        &self,
        operator_uid: u32,
        client: &str,
        summary: String,
        details: serde_json::Value,
    ) {
        let actor = dbflux_mcp::server::request_context::operator_link_actor(operator_uid, client);
        let event = EventRecord::new(
            chrono::Utc::now().timestamp_millis(),
            EventSeverity::Warn,
            EventCategory::Mcp,
            EventOutcome::Failure,
        )
        .with_typed_action(actions::MCP_AUTHORIZE)
        .with_origin(EventOrigin::local())
        .with_actor_id(actor)
        .with_object_ref("operator_link", client.to_string())
        .with_summary(summary)
        .with_details_json(details.to_string())
        .with_error(
            RATE_LIMITED,
            "the request was refused; the connection stays open",
        );
        self.emit_audit_row(event, "unable to record the refused agent link request")
            .await;
    }

    /// Records a peer that was allowed but arrived above its per-uid cap (C11).
    pub(super) async fn record_capped(&self, peer_uid: u32, socket_path: &Path) {
        let summary = format!(
            "Refused an agent connection from uid {peer_uid} on {}: the per-uid cap of {} \
             connections is in use",
            socket_path.display(),
            self.limits.max_connections_per_uid()
        );
        self.record_cap(
            peer_uid,
            socket_path,
            "per_uid_connection_cap",
            summary,
            "daemon_connection_cap_reached",
        )
        .await;
    }

    /// Records a peer refused because its uid already has the most connections
    /// that have not spoken yet.
    pub(super) async fn record_pending_capped(&self, peer_uid: u32, socket_path: &Path) {
        let summary = format!(
            "Refused an agent connection from uid {peer_uid} on {}: {MAX_PENDING_PER_UID} \
             connections of this uid have not sent a first byte yet",
            socket_path.display()
        );
        self.record_cap(
            peer_uid,
            socket_path,
            "per_uid_pending_cap",
            summary,
            "daemon_pending_cap_reached",
        )
        .await;
    }

    pub(super) async fn record_cap(
        &self,
        peer_uid: u32,
        socket_path: &Path,
        reason: &'static str,
        summary: String,
        details_reason: &'static str,
    ) {
        match self.refusal_record(peer_uid, reason) {
            RefusalRecord::Suppressed => {}
            RefusalRecord::Row => {
                self.record_peer_event(peer_uid, socket_path, reason, summary, details_reason)
                    .await;
            }
            RefusalRecord::RowAndSuppressed(closed) => {
                for window in &closed {
                    self.record_suppressed(peer_uid, socket_path, window, reason)
                        .await;
                }
                self.record_peer_event(peer_uid, socket_path, reason, summary, details_reason)
                    .await;
            }
        }
    }

    /// Writes the suppressed refusal counts the allowlist is still holding.
    ///
    /// Called when the accept loop stops; without it the refusals a window counted
    /// after its allowance was spent would be lost.
    pub async fn flush_refusals(&self, socket_path: &Path) {
        self.flush_refusals_until(socket_path, None).await;
    }

    /// Writes the held suppressed counts, giving up at `deadline` when one is
    /// given. Returns how many suppressed refusals were discarded because the
    /// deadline passed before their summary was written; the summary being
    /// written when it passed counts as discarded.
    pub(super) async fn flush_refusals_until(
        &self,
        socket_path: &Path,
        deadline: Option<tokio::time::Instant>,
    ) -> usize {
        let pending: Vec<SuppressedRefusals> = {
            let mut refusals = match self.refusals.lock() {
                Ok(refusals) => refusals,
                Err(poisoned) => poisoned.into_inner(),
            };
            refusals.flush()
        };
        let mut discarded = 0;
        for suppressed in pending {
            if discarded > 0 {
                discarded += suppressed.closed.suppressed;
                continue;
            }
            let count = suppressed.closed.suppressed;
            let write = self.record_suppressed(
                suppressed.uid,
                socket_path,
                &suppressed.closed,
                suppressed.reason,
            );
            match deadline {
                Some(deadline) => {
                    if tokio::time::timeout_at(deadline, write).await.is_err() {
                        discarded += count;
                    }
                }
                None => write.await,
            }
        }
        discarded
    }

    /// What the refusal allowance says about writing one more row for `uid`.
    pub(super) fn refusal_record(&self, peer_uid: u32, reason: &'static str) -> RefusalRecord {
        self.refusal_record_scoped(peer_uid, reason, None)
    }

    pub(super) fn refusal_record_scoped(
        &self,
        peer_uid: u32,
        reason: &'static str,
        operator_link: Option<&str>,
    ) -> RefusalRecord {
        let mut refusals = match self.refusals.lock() {
            Ok(refusals) => refusals,
            Err(poisoned) => poisoned.into_inner(),
        };
        refusals.decide_scoped(peer_uid, reason, operator_link, std::time::Instant::now())
    }

    /// Records one row for the refusals an earlier window suppressed.
    pub(super) async fn record_suppressed(
        &self,
        peer_uid: u32,
        socket_path: &Path,
        closed: &RefusalWindowClosed,
        reason: &'static str,
    ) {
        if reason == RATE_LIMITED
            && let Some(client) = closed.operator_link.as_deref()
        {
            self.record_linked_rate_suppressed(peer_uid, client, closed)
                .await;
            return;
        }
        let fallback_socket;
        let socket_path = if socket_path.as_os_str().is_empty() {
            fallback_socket = lock_ignoring_poison(&self.audit_socket).clone();
            match fallback_socket.as_deref() {
                Some(path) => path,
                None => {
                    log::warn!(
                        "no agent socket path to record a suppressed refusal from uid {peer_uid}"
                    );
                    return;
                }
            }
        } else {
            socket_path
        };
        self.record_peer_event(
            peer_uid,
            socket_path,
            reason,
            if reason == RATE_LIMITED {
                suppressed_rate_summary(peer_uid, socket_path, closed)
            } else {
                suppressed_refusal_summary(peer_uid, socket_path, closed)
            },
            reason,
        )
        .await;
    }

    /// Hands one row to the audit writer so the caller never waits for the
    /// database. With no writer running (outside the accept loop) the row is
    /// written here instead, still bounded.
    pub(super) async fn emit_audit_row(&self, event: EventRecord, failure: &'static str) {
        self.report_dropped_rows().await;
        match self.audit_queue.enqueue(AuditJob { event, failure }) {
            Enqueued::Queued | Enqueued::Dropped => {}
            Enqueued::NoWriter(job) => self.write_audit_row(job.event, job.failure).await,
        }
    }

    /// Writes every queued row, in order, until the queue is closed and empty.
    pub(super) async fn drain_audit_rows(
        &self,
        mut receiver: tokio::sync::mpsc::Receiver<AuditJob>,
    ) {
        while let Some(job) = receiver.recv().await {
            self.write_audit_row(job.event, job.failure).await;
            self.audit_queue.row_written();
        }
    }

    /// Opens the audit queue and starts the writer task that drains it.
    pub(super) fn start_audit_writer(&self, socket_path: &Path) {
        let receiver = self.audit_queue.open();
        let daemon = self.clone();
        let handle = tokio::spawn(async move { daemon.drain_audit_rows(receiver).await });
        *lock_ignoring_poison(&self.audit_writer) = Some(handle);
        *lock_ignoring_poison(&self.audit_socket) = Some(socket_path.to_path_buf());
    }

    /// Writes one aggregate row for the audit rows the full queue dropped, when
    /// there are any and the queue has room again.
    pub(super) async fn report_dropped_rows(&self) {
        let count = self.audit_queue.take_dropped();
        if count == 0 {
            return;
        }
        if let Some(job) = self
            .audit_queue
            .enqueue_aggregate(dropped_rows_job(count), count)
        {
            self.write_audit_row(job.event, job.failure).await;
        }
    }

    /// Stops the daemon's audit writing: writes what refusals the allowance still
    /// holds, closes the queue, waits for the writer to write everything queued
    /// and then writes the aggregate of any rows the full queue dropped. One
    /// deadline of `bound` covers all of it. If the bound passes, the rows still
    /// queued are lost and their number is logged.
    ///
    /// `accept_peers` calls it when the loop ends by itself. A caller that drops
    /// `accept_peers` instead (a signal handler racing it in a `select!`) must call
    /// it afterwards, after [`Self::stop_connections`] and
    /// [`Self::shutdown_clients`], or the queued rows are not written;
    /// `dbflux-server`'s teardown does. Calling it again is harmless.
    pub async fn shutdown(&self, bound: Duration) {
        let deadline = tokio::time::Instant::now() + bound;
        let socket_path = lock_ignoring_poison(&self.audit_socket).clone();
        if let Some(socket_path) = socket_path {
            let discarded = self
                .flush_refusals_until(&socket_path, Some(deadline))
                .await;
            if discarded > 0 {
                log::warn!(
                    "the suppressed refusal counts were not all confirmed written within \
                     {}ms; {discarded} suppressed refusals may be missing from the audit log \
                     (a write still in flight can land after the deadline)",
                    bound.as_millis()
                );
            }
        }
        self.audit_queue.close();

        let handle = lock_ignoring_poison(&self.audit_writer).take();
        if let Some(mut handle) = handle {
            match tokio::time::timeout_at(deadline, &mut handle).await {
                Ok(Ok(())) => {}
                Ok(Err(join_error)) => {
                    log::warn!("the audit writer did not finish cleanly: {join_error}")
                }
                Err(_) => {
                    handle.abort();
                    log::warn!(
                        "the audit writer did not drain within {}ms; {} queued audit rows are lost",
                        bound.as_millis(),
                        self.audit_queue.outstanding()
                    );
                }
            }
        }

        // The queue was full whenever a count is left: nothing can be queued any
        // more, so the aggregate is written directly, after the rows it follows.
        let count = self.audit_queue.take_dropped();
        if count > 0 {
            let job = dropped_rows_job(count);
            let written =
                tokio::time::timeout_at(deadline, self.write_audit_row(job.event, job.failure))
                    .await;
            if written.is_err() {
                log::warn!(
                    "{count} dropped audit rows were not reported within {}ms",
                    bound.as_millis()
                );
            }
        }
    }

    /// Writes one audit row off the async task, bounded.
    ///
    /// `record` reaches a blocking mutex and a SQLite `INSERT`, which under
    /// contention waits for the lock up to [`AUDIT_WRITE_DEADLINE`]. Run
    /// inline it would block the executor thread the accept loop and its signal
    /// select share, and during teardown it would delay the second-signal
    /// handler; on the blocking pool it only delays the row. `failure` names the
    /// row in the warning a failed write logs.
    pub(super) async fn write_audit_row(&self, event: EventRecord, failure: &'static str) {
        // The row only needs `record`, so this path depends on the sink the
        // governance services emit through, not on the audit implementation.
        let sink: Arc<dyn EventSink> = {
            let runtime = self.state.runtime.read().await;
            // `AuditService` is `Clone` over shared state, so this is a handle.
            Arc::new(
                runtime
                    .audit_service()
                    .with_write_deadline(AUDIT_WRITE_DEADLINE),
            )
        };
        let written = tokio::time::timeout(
            AUDIT_WRITE_BOUND,
            tokio::task::spawn_blocking(move || sink.record(event)),
        )
        .await;
        match written {
            Ok(Ok(Ok(_record))) => {}
            Ok(Ok(Err(error))) => log::warn!("{failure}: {error}"),
            Ok(Err(join_error)) => {
                log::warn!("{failure}: the write did not finish cleanly ({join_error})")
            }
            Err(_) => log::warn!(
                "{failure}: the write did not finish within {}ms",
                AUDIT_WRITE_BOUND.as_millis()
            ),
        }
    }

    /// Records that a client could not be torn down cleanly when the daemon stopped.
    ///
    /// The daemon is exiting, but a panicking or wedged teardown is something the
    /// operator must be able to see afterwards: it means a session or a hook may
    /// have been left behind.
    pub(super) async fn record_teardown_failure(&self, message: &str) {
        let event = EventRecord::new(
            chrono::Utc::now().timestamp_millis(),
            EventSeverity::Error,
            EventCategory::System,
            EventOutcome::Failure,
        )
        .with_action(SYSTEM_CLIENT_TEARDOWN_FAILED)
        .with_origin(EventOrigin::mcp())
        .with_actor_id("system")
        .with_object_ref("daemon", "client_teardown")
        .with_summary(format!(
            "A client was not torn down cleanly while the daemon stopped: {message}"
        ))
        .with_details_json(serde_json::json!({ "message": message }).to_string())
        .with_error(
            "client_teardown_failed",
            "the client's sessions or hooks may be left behind",
        );

        self.write_audit_row(event, "unable to record the failed client teardown")
            .await;
    }

    /// Records that the listener has been failing long enough that an operator must
    /// see it: the daemon keeps accepting, but it is not accepting anything.
    pub(super) async fn record_accept_escalation(&self, error: &DaemonSocketError) {
        let errno = match error {
            DaemonSocketError::AcceptFailed { source, .. } => source.raw_os_error(),
            _ => None,
        };

        let event = EventRecord::new(
            chrono::Utc::now().timestamp_millis(),
            EventSeverity::Error,
            EventCategory::System,
            EventOutcome::Failure,
        )
        .with_action(SYSTEM_ACCEPT_ESCALATED)
        .with_origin(EventOrigin::mcp())
        .with_actor_id("system")
        .with_object_ref("agent_socket", "accept")
        .with_summary(accept_escalation_summary(errno))
        .with_details_json(
            serde_json::json!({
                "consecutive_failures": ACCEPT_ESCALATION_THRESHOLD,
                "errno": errno,
                "backoff_millis": u64::try_from(ACCEPT_MAX_BACKOFF.as_millis()).unwrap_or(u64::MAX),
            })
            .to_string(),
        )
        .with_error("accept_escalated", "the agent socket is not accepting");

        self.emit_audit_row(event, "unable to record the accept escalation")
            .await;
    }

    /// Records one refusal in the daemon's audit trail.
    ///
    /// The actor is the kernel-attested uid, never a name the peer chose: a
    /// refused peer has no client id, and inventing one would let a caller write
    /// audit rows as someone else.
    pub(super) async fn record_peer_event(
        &self,
        peer_uid: u32,
        socket_path: &Path,
        error_code: &'static str,
        summary: String,
        details_reason: &'static str,
    ) {
        let event = EventRecord::new(
            chrono::Utc::now().timestamp_millis(),
            EventSeverity::Warn,
            EventCategory::Mcp,
            EventOutcome::Failure,
        )
        .with_typed_action(actions::MCP_AUTHORIZE)
        .with_origin(EventOrigin::mcp())
        .with_actor_id(format!("agent-uid-{peer_uid}"))
        .with_object_ref("agent_socket", socket_path.display().to_string())
        .with_summary(summary)
        .with_details_json(
            serde_json::json!({
                "reason": details_reason,
                "peer_uid": peer_uid,
                "socket_path": socket_path.display().to_string(),
            })
            .to_string(),
        )
        .with_error(
            error_code,
            if error_code == RATE_LIMITED {
                "the request was refused; the connection stays open"
            } else {
                "the agent connection was refused"
            },
        );

        self.emit_audit_row(event, "unable to record the refused agent connection")
            .await;
    }
}

/// The aggregate row for `count` audit rows a full queue dropped.
fn dropped_rows_job(count: usize) -> AuditJob {
    let event = EventRecord::new(
        chrono::Utc::now().timestamp_millis(),
        EventSeverity::Warn,
        EventCategory::System,
        EventOutcome::Failure,
    )
    .with_action(SYSTEM_AUDIT_ROWS_DROPPED)
    .with_origin(EventOrigin::mcp())
    .with_actor_id("system")
    .with_object_ref("agent_socket", "audit_queue")
    .with_summary(format!(
        "{count} audit rows were dropped because the daemon's audit queue was full"
    ))
    .with_details_json(serde_json::json!({ "dropped_rows": count }).to_string())
    .with_error(
        "audit_rows_dropped",
        "the audit database was not keeping up",
    );
    AuditJob {
        event,
        failure: "unable to record the dropped audit rows",
    }
}

fn lock_ignoring_poison<T>(mutex: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}
