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

use super::audit_queue::{AUDIT_QUEUE_CAPACITY, AuditJob, AuditQueue, Enqueued};
use super::frame::MAX_FRAME_BYTES;
use super::refusals::{
    REFUSAL_AUDIT_ROWS_PER_WINDOW, REFUSAL_AUDIT_WINDOW, RefusalAudit, RefusalRecord,
    RefusalWindowClosed,
};
use super::request_rate::{DEFAULT_REQUEST_BURST, DEFAULT_REQUEST_REFILL_PER_SECOND, RequestRates};
use super::{
    ACCEPT_BACKOFF, ACCEPT_ESCALATION_THRESHOLD, ACCEPT_MAX_BACKOFF, AcceptFailureMonitor,
    AcceptStep, ConnectionTasks, DaemonLimits, DaemonServer, accept_escalation_summary,
    accept_step, agent_transport, errno_text, suppressed_refusal_summary,
};

use crate::connection_cache::ConnectionCache;
use crate::state::ServerState;
use dbflux_approval::InMemoryPendingExecutionStore;
use dbflux_ipc::daemon_socket::{
    DaemonSocketOptions, PeerPolicy, SocketDirectoryPolicy, UidIdentityMap, bind_daemon_listener,
    current_uid, verify_socket_directory,
};
use dbflux_mcp::McpRuntime;
use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use tokio::sync::RwLock;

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
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].suppressed, 4);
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
fn suppressed_refusals_keep_each_link_client_distinguishable() {
    let mut audit = RefusalAudit::new(1, Duration::from_secs(60));
    let opened = Instant::now();
    let reason = super::request_rate::RATE_LIMITED;

    assert_eq!(
        audit.decide_scoped(7, reason, Some("claude"), opened),
        RefusalRecord::Row
    );
    assert_eq!(
        audit.decide_scoped(7, reason, Some("claude"), opened),
        RefusalRecord::Suppressed
    );
    assert_eq!(
        audit.decide_scoped(7, reason, Some("other"), opened),
        RefusalRecord::Suppressed,
        "the row allowance stays shared per uid and reason"
    );

    let closed =
        match audit.decide_scoped(7, reason, Some("claude"), opened + Duration::from_secs(61)) {
            RefusalRecord::RowAndSuppressed(closed) => closed,
            other => panic!("the window must report its clients, got {other:?}"),
        };
    assert_eq!(closed.len(), 2, "one aggregate per link client: {closed:?}");
    assert!(closed.iter().any(|window| {
        window.operator_link.as_deref() == Some("claude") && window.suppressed == 1
    }));
    assert!(closed.iter().any(|window| {
        window.operator_link.as_deref() == Some("other") && window.suppressed == 1
    }));
}

#[tokio::test]
async fn a_suppressed_link_rate_refusal_keeps_its_operator_link_identity() {
    let audit_path = dbflux_audit::temp_sqlite_path("daemon_link_suppressed.sqlite");
    let audit_service =
        dbflux_audit::AuditService::new_sqlite(&audit_path).expect("test audit service");
    let daemon = DaemonServer::new(
        daemon_state_with_audit(audit_service),
        DaemonLimits::new(2, Duration::from_secs(30)),
    );
    let now = SystemTime::now();
    let closed = RefusalWindowClosed {
        suppressed: 3,
        opened_at: now,
        closed_at: now,
        operator_link: Some("claude".to_string()),
    };

    daemon
        .record_suppressed(
            4242,
            std::path::Path::new(""),
            &closed,
            super::request_rate::RATE_LIMITED,
        )
        .await;

    let rows = daemon
        .state
        .runtime
        .read()
        .await
        .audit_service()
        .query_extended(&dbflux_audit::query::AuditQueryFilter::default())
        .expect("read the audit log");
    assert_eq!(rows.len(), 1, "{rows:?}");
    let row = &rows[0];
    assert_eq!(
        row.actor_id,
        dbflux_mcp::server::request_context::operator_link_actor(4242, "claude")
    );
    assert_eq!(row.object_id.as_deref(), Some("claude"), "{row:?}");
    assert!(
        row.summary
            .as_deref()
            .is_some_and(|summary| summary.contains("Suppressed 3")),
        "{row:?}"
    );
    let details = row.details_json.as_deref().expect("details");
    assert!(details.contains("\"client\":\"claude\""), "{details}");
    assert!(details.contains("\"via\":\"operator_link\""), "{details}");
}

#[tokio::test]
async fn an_agent_socket_aggregate_closed_by_a_link_refusal_keeps_the_socket_path() {
    let daemon = daemon_with_burst(1, "daemon_mixed_rate_window.sqlite");
    let socket = "/run/dbflux/agent.sock";
    *daemon.audit_socket.lock().expect("the audit socket lock") =
        Some(std::path::PathBuf::from(socket));
    *daemon.refusals.lock().expect("the refusals lock") =
        RefusalAudit::new(1, Duration::from_millis(200));
    let opened = std::time::Instant::now();
    {
        let mut refusals = daemon.refusals.lock().expect("the refusals lock");
        assert_eq!(
            refusals.decide(9, super::request_rate::RATE_LIMITED, opened),
            RefusalRecord::Row
        );
        assert_eq!(
            refusals.decide(9, super::request_rate::RATE_LIMITED, opened),
            RefusalRecord::Suppressed
        );
    }
    let link_scope = super::request_rate::PeerScope::operator_link(9, "claude");
    let decision = {
        let mut refusals = daemon.refusals.lock().expect("the refusals lock");
        refusals.decide_scoped(
            9,
            super::request_rate::RATE_LIMITED,
            Some("claude"),
            opened + Duration::from_secs(1),
        )
    };
    let closed = match decision {
        RefusalRecord::RowAndSuppressed(closed) => closed,
        other => panic!("the link refusal closes the window: {other:?}"),
    };
    assert!(
        closed
            .iter()
            .any(|window| { window.operator_link.is_none() && window.suppressed == 1 })
    );
    for window in &closed {
        daemon
            .record_suppressed(
                9,
                std::path::Path::new(""),
                window,
                super::request_rate::RATE_LIMITED,
            )
            .await;
    }
    daemon
        .record_rate_row(&link_scope, std::path::Path::new(""))
        .await;

    let rows = daemon
        .state
        .runtime
        .read()
        .await
        .audit_service()
        .query_extended(&dbflux_audit::query::AuditQueryFilter::default())
        .expect("read the audit log");
    let aggregate = rows
        .iter()
        .find(|row| {
            row.actor_id == "agent-uid-9"
                && row
                    .summary
                    .as_deref()
                    .is_some_and(|summary| summary.contains("Suppressed 1"))
        })
        .unwrap_or_else(|| panic!("the agent-socket aggregate was recorded: {rows:?}"));
    assert_eq!(aggregate.object_type.as_deref(), Some("agent_socket"));
    assert_eq!(
        aggregate.object_id.as_deref(),
        Some(socket),
        "{aggregate:?}"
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
    assert_eq!(closed.len(), 1);
    assert_eq!(
        closed[0].suppressed, 2,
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
        operator_link: None,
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
    let finished = tokio::spawn(async {});
    let finished_probe = finished.abort_handle();
    connections.remember(finished);
    while !finished_probe.is_finished() {
        tokio::task::yield_now().await;
    }

    connections.remember(tokio::spawn(std::future::pending::<()>()));

    assert_eq!(
        connections.len(),
        1,
        "the registry does not grow with connections that already ended"
    );
}

/// A uid the test process is not, so a connection it makes is refused.
fn other_uid() -> u32 {
    let uid = current_uid();
    if uid == u32::MAX { uid - 1 } else { uid + 1 }
}

/// The state a daemon test serves from: one audit service of the test's choosing
/// and nothing else configured.
pub(super) fn daemon_state_with_audit(audit_service: dbflux_audit::AuditService) -> ServerState {
    ServerState {
        client_id: "daemon-test".to_string(),
        runtime: Arc::new(RwLock::new(McpRuntime::new(
            audit_service,
            Arc::new(InMemoryPendingExecutionStore::default()),
        ))),
        profile_manager: Arc::new(RwLock::new(
            dbflux_core::ProfileManager::with_profiles_and_errors(Vec::new(), HashMap::new()),
        )),
        auth_profile_manager: Arc::new(RwLock::new(dbflux_core::AuthProfileManager::default())),
        driver_registry: Arc::new(HashMap::new()),
        auth_provider_registry: Arc::new(HashMap::new()),
        secret_provider_registry: Arc::new(HashMap::new()),
        driver_settings: Arc::new(HashMap::new()),
        connection_cache: Arc::new(RwLock::new(ConnectionCache::new())),
        connection_setup_lock: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
        detached_processes: Arc::new(crate::state::DetachedProcessRegistry::new()),
        secret_manager: Arc::new(dbflux_core::SecretManager::new(Box::new(
            dbflux_core::NoopSecretStore,
        ))),
        mcp_enabled_by_default: true,
        profile_store_path: None,
        closing: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        hooks_enabled: true,
        egress: dbflux_core::EgressMode::Local,
    }
}

/// Binds the agent socket in a short scratch directory the test owns, returning
/// the listener and the path to connect to.
async fn bound_agent_socket() -> (
    dbflux_ipc::daemon_socket::DaemonListener,
    std::path::PathBuf,
) {
    let directory = tempfile::Builder::new()
        .prefix("dbxd-daemon-")
        .tempdir_in("/tmp")
        .expect("scratch directory");
    // Keep the directory alive as long as the listener: the socket lives in it.
    let directory = directory.keep();
    std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700))
        .expect("the scratch directory is private to this test");
    let policy = SocketDirectoryPolicy::new([current_uid()]);
    let verified = verify_socket_directory(&directory, &policy)
        .expect("the scratch directory passes the socket directory check");
    let listener = bind_daemon_listener(
        &verified,
        &DaemonSocketOptions::new("agents", current_uid()),
    )
    .await
    .expect("bind the agent socket");
    let path = listener.socket_path().to_path_buf();
    (listener, path)
}

/// Takes the audit database's write lock and holds it until the guard drops.
///
/// `BEGIN EXCLUSIVE` has succeeded when this returns, so every audit write the
/// test makes afterwards really waits on a wedged database; there is no window in
/// which a late-starting holder lets the write through. A failure to take the lock
/// fails the test here, at the cause. The storage-boundary policy keeps every
/// other crate from opening SQLite itself, so the guard comes from the public
/// test-support seam.
fn hold_audit_write_lock(
    path: &std::path::Path,
) -> dbflux_storage::test_support::ExclusiveWriteLock {
    dbflux_storage::test_support::ExclusiveWriteLock::hold(path)
        .expect("take the audit database's write lock")
}

/// A refusal whose audit row cannot be written must not stop the daemon's
/// runtime: the write runs on the blocking pool, so the executor thread the
/// accept loop and its signal select share keeps making progress while SQLite
/// waits out its busy timeout.
#[tokio::test(flavor = "current_thread")]
async fn a_blocked_audit_write_does_not_stop_the_daemons_runtime() {
    let audit_path = dbflux_audit::temp_sqlite_path("daemon_blocked_audit_write.sqlite");
    let audit_service =
        dbflux_audit::AuditService::new_sqlite(&audit_path).expect("test audit service");
    let daemon = DaemonServer::new(
        daemon_state_with_audit(audit_service),
        DaemonLimits::new(2, Duration::from_secs(60)),
    );

    // The identity map holds another uid, so the connection this test makes is
    // refused — the refusal is what writes an audit row.
    let identities = UidIdentityMap::new([(other_uid(), "someone-else")]).expect("identity map");
    let peer_policy = PeerPolicy::from_identity_map(&identities);

    // Hold the audit database's write lock, so the refusal's INSERT waits
    // instead of completing.
    let wedge = hold_audit_write_lock(&audit_path);

    let (listener, socket_path) = bound_agent_socket().await;
    let accepting = tokio::spawn({
        let daemon = daemon.clone();
        async move {
            daemon
                .accept_peers(&listener, &peer_policy, &identities)
                .await
        }
    });
    let client = tokio::net::UnixStream::connect(&socket_path)
        .await
        .expect("connect as a refused peer");

    // While the refusal's audit write waits on the wedged database, the runtime
    // this test shares with the accept loop must still make progress: a timer on
    // the same executor fires on time.
    let started = Instant::now();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "the executor stayed responsive while the audit write was blocked, \
         but the sleep took {}ms",
        started.elapsed().as_millis()
    );

    accepting.abort();
    drop(client);
    drop(wedge);
}

/// One frame past the byte cap fails the read half, which is what closes an
/// oversized connection: rmcp's transport would otherwise buffer the line it is
/// reading without a bound of its own, while the peer keeps trickling bytes and
/// refreshing the idle deadline.
#[tokio::test]
async fn a_frame_past_the_cap_fails_the_agent_transport_read() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (client_side, daemon_side) = tokio::io::duplex(64 * 1024);
    let (_client_read, mut client_write) = tokio::io::split(client_side);
    let (daemon_read, daemon_write) = tokio::io::split(daemon_side);
    let (mut transport_read, _transport_write) =
        agent_transport(daemon_read, daemon_write, Duration::from_secs(60));

    // One frame larger than the cap, with no newline in it.
    let payload = vec![b'x'; MAX_FRAME_BYTES + 1];
    let writer = tokio::spawn(async move {
        client_write
            .write_all(&payload)
            .await
            .expect("write the oversized frame");
    });

    let mut buffer = [0u8; 64 * 1024];
    let refused = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            match transport_read.read(&mut buffer).await {
                Ok(0) => panic!("the oversized frame was accepted to the end of the stream"),
                Ok(_) => continue,
                Err(error) => return error,
            }
        }
    })
    .await
    .expect("the oversized frame is refused within the deadline");
    writer.await.expect("the writer task");

    assert_eq!(
        refused.kind(),
        std::io::ErrorKind::InvalidData,
        "the refusal says what happened: {refused}"
    );
}

/// One MCP `initialize` request, newline-delimited as the transport reads it.
const INITIALIZE_REQUEST: &str = concat!(
    r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","#,
    r#""capabilities":{},"clientInfo":{"name":"daemon-test","version":"0"}}}"#,
    "\n"
);

/// Sends an `initialize` over `stream` and returns the first line the daemon
/// answers with, or `None` when it closed the connection without answering.
async fn initialize_over(stream: &mut tokio::net::UnixStream, within: Duration) -> Option<String> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    stream.write_all(INITIALIZE_REQUEST.as_bytes()).await.ok()?;
    let mut reader = tokio::io::BufReader::new(stream);
    let mut line = String::new();
    let read = tokio::time::timeout(within, reader.read_line(&mut line))
        .await
        .ok()?
        .ok()?;
    (read > 0).then_some(line)
}

fn own_identity() -> UidIdentityMap {
    UidIdentityMap::new([(current_uid(), "daemon-test-agent")]).expect("identity map")
}

/// A cold start leaves dead connections queued: the forwarder's root-peer
/// reconnects close theirs unwritten. Those must not take the per-uid slots the
/// real connection needs.
#[tokio::test]
async fn dead_and_silent_connections_queued_before_the_accept_loop_do_not_take_the_per_uid_slots() {
    let audit_path = dbflux_audit::temp_sqlite_path("daemon_cold_start.sqlite");
    let audit_service =
        dbflux_audit::AuditService::new_sqlite(&audit_path).expect("test audit service");
    let daemon = DaemonServer::new(
        daemon_state_with_audit(audit_service),
        DaemonLimits::new(2, Duration::from_secs(30)),
    );
    let identities = own_identity();
    let peer_policy = PeerPolicy::from_identity_map(&identities);
    let (listener, socket_path) = bound_agent_socket().await;

    for _ in 0..3 {
        drop(
            tokio::net::UnixStream::connect(&socket_path)
                .await
                .expect("queue a connection that is dropped unwritten"),
        );
    }
    // Two silent connections that stay open: with a cap of 2, a slot taken at
    // accept time would leave none for the real connection below.
    let mut silent = Vec::new();
    for _ in 0..2 {
        silent.push(
            tokio::net::UnixStream::connect(&socket_path)
                .await
                .expect("queue a silent connection"),
        );
    }
    let mut real = tokio::net::UnixStream::connect(&socket_path)
        .await
        .expect("queue the real connection");

    let accepting = tokio::spawn({
        let daemon = daemon.clone();
        async move {
            daemon
                .accept_peers(&listener, &peer_policy, &identities)
                .await
        }
    });

    let answer = initialize_over(&mut real, Duration::from_secs(10)).await;
    drop(silent);
    accepting.abort();

    let answer = answer.expect("the real connection gets an initialize response, not EOF");
    assert!(answer.contains("\"result\""), "{answer}");
}

/// A connection that has not spoken never takes a slot, so a peer that connects and says nothing cannot starve the uid.
#[tokio::test]
async fn a_silent_connection_never_takes_the_uids_only_slot() {
    let audit_path = dbflux_audit::temp_sqlite_path("daemon_silent_peer.sqlite");
    let audit_service =
        dbflux_audit::AuditService::new_sqlite(&audit_path).expect("test audit service");
    let daemon = DaemonServer::new(
        daemon_state_with_audit(audit_service),
        DaemonLimits::new(1, Duration::from_secs(30)),
    );
    let identities = own_identity();
    let peer_policy = PeerPolicy::from_identity_map(&identities);
    let (listener, socket_path) = bound_agent_socket().await;
    let accepting = tokio::spawn({
        let daemon = daemon.clone();
        async move {
            daemon
                .accept_peers(&listener, &peer_policy, &identities)
                .await
        }
    });

    // Silent, and kept open: it must not hold the only slot.
    let _silent = tokio::net::UnixStream::connect(&socket_path)
        .await
        .expect("connect and stay silent");
    let mut real = tokio::net::UnixStream::connect(&socket_path)
        .await
        .expect("connect the real peer");

    let answer = initialize_over(&mut real, Duration::from_secs(10)).await;
    accepting.abort();
    assert!(
        answer.is_some(),
        "a silent peer must not take the uid's only slot"
    );
}

/// The refusal and cap audit rows are written off the accept loop: a database
/// that is wedged delays the row, never a legitimate peer.
///
/// The event is the one the accept loop itself writes: a uid with
/// `MAX_PENDING_PER_UID` connections that have not spoken has its next one
/// closed and audited right there, not in a spawned peer task. A loop that
/// awaited the blocked write would neither close that socket nor accept the
/// legitimate peer that follows, before the lock is released.
#[tokio::test]
async fn a_wedged_audit_write_does_not_delay_accepting_a_legitimate_peer() {
    use tokio::io::AsyncReadExt;

    let audit_path = dbflux_audit::temp_sqlite_path("daemon_wedged_accept.sqlite");
    let audit_service =
        dbflux_audit::AuditService::new_sqlite(&audit_path).expect("test audit service");
    let daemon = DaemonServer::new(
        daemon_state_with_audit(audit_service),
        DaemonLimits::new(1, Duration::from_secs(30)),
    );
    let identities = own_identity();
    let peer_policy = PeerPolicy::from_identity_map(&identities);
    let (listener, socket_path) = bound_agent_socket().await;
    let accepting = tokio::spawn({
        let daemon = daemon.clone();
        async move {
            daemon
                .accept_peers(&listener, &peer_policy, &identities)
                .await
        }
    });

    let mut silent = Vec::new();
    for _ in 0..super::first_byte::MAX_PENDING_PER_UID {
        silent.push(
            tokio::net::UnixStream::connect(&socket_path)
                .await
                .expect("connect a peer that fills the pending cap"),
        );
    }

    let wedge = hold_audit_write_lock(&audit_path);

    // Over the pending cap: the accept loop closes it and hands its audit row
    // over. Seeing EOF while the lock is held proves the loop did not wait.
    let started = Instant::now();
    let mut excess = tokio::net::UnixStream::connect(&socket_path)
        .await
        .expect("connect the peer over the pending cap");
    let mut byte = [0u8; 1];
    let closed = tokio::time::timeout(Duration::from_secs(2), excess.read(&mut byte))
        .await
        .expect("the accept loop closed the excess peer without waiting for the audit write");
    assert!(
        matches!(closed, Ok(0) | Err(_)),
        "the excess peer is closed unanswered: {closed:?}"
    );

    // The pending slots free when those peers leave; the next peer must be
    // served well inside the time the wedged row would take.
    drop(silent);
    let served = loop {
        let mut next = tokio::net::UnixStream::connect(&socket_path)
            .await
            .expect("connect the legitimate peer");
        if initialize_over(&mut next, Duration::from_secs(10))
            .await
            .is_some()
        {
            break started.elapsed();
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the legitimate peer was never served"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    accepting.abort();

    assert!(
        served < Duration::from_secs(2),
        "accepting waited {}ms on the wedged audit write",
        served.as_millis()
    );
    drop(wedge);
}

fn queued_row(failure: &'static str) -> AuditJob {
    use dbflux_core::observability::types::{EventCategory, EventOutcome, EventSeverity};

    AuditJob {
        event: dbflux_core::observability::types::EventRecord::new(
            0,
            EventSeverity::Warn,
            EventCategory::System,
            EventOutcome::Failure,
        ),
        failure,
    }
}

#[tokio::test]
async fn closing_the_audit_queue_still_hands_over_every_queued_row() {
    let queue = AuditQueue::default();
    let mut receiver = queue.open();
    for _ in 0..3 {
        assert!(matches!(queue.enqueue(queued_row("row")), Enqueued::Queued));
    }

    queue.close();

    let mut drained = 0;
    while receiver.recv().await.is_some() {
        drained += 1;
    }
    assert_eq!(drained, 3, "the flush on shutdown loses no queued row");
}

#[tokio::test]
async fn a_full_audit_queue_drops_the_new_row_instead_of_waiting() {
    let queue = AuditQueue::default();
    let _receiver = queue.open();
    for _ in 0..AUDIT_QUEUE_CAPACITY {
        assert!(matches!(queue.enqueue(queued_row("row")), Enqueued::Queued));
    }

    assert!(matches!(
        queue.enqueue(queued_row("row")),
        Enqueued::Dropped
    ));
}

#[test]
fn without_a_writer_the_audit_row_is_handed_back_to_the_caller() {
    let queue = AuditQueue::default();
    assert!(matches!(
        queue.enqueue(queued_row("row")),
        Enqueued::NoWriter(_)
    ));
}

#[test]
fn the_daemons_own_audit_actions_are_named_in_one_place() {
    assert_eq!(
        super::audit_actions::SYSTEM_ACCEPT_ESCALATED,
        "system_accept_escalated"
    );
    assert_eq!(
        super::audit_actions::SYSTEM_CLIENT_TEARDOWN_FAILED,
        "system_client_teardown_failed"
    );
}

#[tokio::test(start_paused = true)]
async fn the_request_bucket_refuses_above_the_burst_and_refills_with_time() {
    let rates = RequestRates::new(3, 1);
    for _ in 0..3 {
        assert!(rates.try_take(7), "inside the burst");
    }
    assert!(!rates.try_take(7), "the burst is spent");
    assert!(rates.try_take(8), "another uid has its own bucket");

    tokio::time::advance(Duration::from_millis(999)).await;
    assert!(!rates.try_take(7), "one millisecond short of a token");
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(rates.try_take(7), "a request after the refill succeeds");
    assert!(!rates.try_take(7), "and that token is spent");
}

#[tokio::test(start_paused = true)]
async fn the_request_bucket_does_not_overflow_on_extreme_values() {
    let rates = RequestRates::new(u32::MAX, u32::MAX);
    assert!(rates.try_take(1));
    tokio::time::advance(Duration::from_secs(10 * 365 * 24 * 3600)).await;
    assert!(
        rates.try_take(1),
        "a very long idle refills to the cap, not past it"
    );
}

#[test]
fn the_mcp_tracing_filter_silences_only_the_mcp_transport() {
    assert!(super::is_mcp_tracing_target("rmcp"));
    assert!(super::is_mcp_tracing_target("rmcp::service"));
    assert!(!super::is_mcp_tracing_target("rmcp_macros"));
    assert!(!super::is_mcp_tracing_target("dbflux_mcp_server::daemon"));
}

#[test]
fn the_production_request_rate_is_documented_and_bounded() {
    assert_eq!(DEFAULT_REQUEST_BURST, 100);
    assert_eq!(DEFAULT_REQUEST_REFILL_PER_SECOND, 50);
    let limits = DaemonLimits::new(2, Duration::from_secs(30));
    assert_eq!(limits.request_burst(), DEFAULT_REQUEST_BURST);
    assert_eq!(
        limits.request_refill_per_second(),
        DEFAULT_REQUEST_REFILL_PER_SECOND
    );
}

/// One line-oriented JSON-RPC client over a raw socket.
struct RawClient {
    reader: tokio::io::BufReader<tokio::io::ReadHalf<tokio::net::UnixStream>>,
    writer: tokio::io::WriteHalf<tokio::net::UnixStream>,
}

impl RawClient {
    async fn connect(path: &std::path::Path) -> Self {
        let (read, writer) = tokio::io::split(
            tokio::net::UnixStream::connect(path)
                .await
                .expect("connect"),
        );
        Self {
            reader: tokio::io::BufReader::new(read),
            writer,
        }
    }

    async fn call(&mut self, line: &str) -> serde_json::Value {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

        self.writer
            .write_all(format!("{line}\n").as_bytes())
            .await
            .expect("send");
        let mut answer = String::new();
        tokio::time::timeout(Duration::from_secs(10), self.reader.read_line(&mut answer))
            .await
            .expect("an answer inside the deadline")
            .expect("read");
        serde_json::from_str(&answer).expect("one JSON-RPC line")
    }

    async fn notify(&mut self, line: &str) {
        use tokio::io::AsyncWriteExt;

        self.writer
            .write_all(format!("{line}\n").as_bytes())
            .await
            .expect("send");
    }
}

async fn rate_limited_daemon(
    burst: u32,
) -> (
    tokio::task::JoinHandle<()>,
    std::path::PathBuf,
    DaemonServer,
) {
    let audit_path = dbflux_audit::temp_sqlite_path("daemon_request_rate.sqlite");
    let audit_service =
        dbflux_audit::AuditService::new_sqlite(&audit_path).expect("test audit service");
    // One token per hour: no refill happens inside a test, which keeps the
    // end-to-end assertions free of clocks. Refill is proven on the bucket itself.
    let daemon = DaemonServer::new(
        daemon_state_with_audit(audit_service),
        DaemonLimits::new(4, Duration::from_secs(30)).with_request_rate(burst, 0),
    );
    let identities = own_identity();
    let peer_policy = PeerPolicy::from_identity_map(&identities);
    let (listener, socket_path) = bound_agent_socket().await;
    let accepting = tokio::spawn({
        let daemon = daemon.clone();
        async move {
            if let Err(error) = daemon
                .accept_peers(&listener, &peer_policy, &identities)
                .await
            {
                eprintln!("the test accept loop stopped: {error}");
            }
        }
    });
    (accepting, socket_path, daemon)
}

const PING: &str = r#"{"jsonrpc":"2.0","id":ID,"method":"ping"}"#;

#[tokio::test]
async fn a_request_above_the_rate_gets_a_json_rpc_error_and_the_connection_stays_usable() {
    let (accepting, socket_path, _daemon) = rate_limited_daemon(3).await;
    let mut client = RawClient::connect(&socket_path).await;

    let initialized = client.call(INITIALIZE_REQUEST.trim_end()).await;
    assert!(initialized.get("result").is_some(), "{initialized}");
    client
        .notify(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#)
        .await;
    let allowed = client.call(&PING.replace("ID", "2")).await;
    assert!(
        allowed.get("result").is_some(),
        "the third frame is the last token: {allowed}"
    );

    let refused = client.call(&PING.replace("ID", "3")).await;
    assert_eq!(
        refused["id"], 3,
        "the refusal answers that request: {refused}"
    );
    assert_eq!(refused["error"]["code"], -32600);
    assert_eq!(refused["error"]["data"]["code"], "rate_limited");
    assert_eq!(refused["error"]["data"]["burst"], 3);

    let again = client.call(&PING.replace("ID", "4")).await;
    assert_eq!(
        again["error"]["data"]["code"], "rate_limited",
        "still open: {again}"
    );
    accepting.abort();
}

#[tokio::test]
async fn reconnecting_does_not_reset_the_request_bucket() {
    let (accepting, socket_path, _daemon) = rate_limited_daemon(2).await;

    let mut first = RawClient::connect(&socket_path).await;
    assert!(
        first
            .call(INITIALIZE_REQUEST.trim_end())
            .await
            .get("result")
            .is_some()
    );
    first
        .notify(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#)
        .await;
    let spent = first.call(&PING.replace("ID", "2")).await;
    assert_eq!(spent["error"]["data"]["code"], "rate_limited");
    drop(first);

    let mut second = RawClient::connect(&socket_path).await;
    let refused = second.call(INITIALIZE_REQUEST.trim_end()).await;
    assert_eq!(
        refused["error"]["data"]["code"], "rate_limited",
        "a fresh connection of the same uid starts with the spent bucket: {refused}"
    );
    accepting.abort();
}

/// The last frame of a half-closed stream has no newline, but it is a request
/// like any other: it is charged, and when the bucket is spent the client still
/// reads the refusal before the daemon closes the socket.
#[tokio::test]
async fn an_unterminated_last_frame_is_charged_and_its_refusal_is_delivered() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    let (accepting, socket_path, daemon) = rate_limited_daemon(3).await;
    let mut stream = tokio::net::UnixStream::connect(&socket_path)
        .await
        .expect("connect");
    let script = format!(
        "{INITIALIZE_REQUEST}{}\n{}\n{}",
        r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
        PING.replace("ID", "2"),
        PING.replace("ID", "3")
    );
    stream.write_all(script.as_bytes()).await.expect("write");
    stream.shutdown().await.expect("half-close");
    let mut reader = tokio::io::BufReader::new(&mut stream);
    let mut replies: Vec<serde_json::Value> = Vec::new();
    loop {
        let mut line = String::new();
        match tokio::time::timeout(Duration::from_secs(5), reader.read_line(&mut line)).await {
            Ok(Ok(read)) if read > 0 => {
                replies.push(serde_json::from_str(&line).expect("one JSON-RPC line"));
            }
            _ => break,
        }
    }
    accepting.abort();
    // The abort drops the accept loop, which closes the queue; `shutdown` is what
    // the daemon's own stop runs, so the refusal row is on disk when it returns.
    daemon.shutdown(Duration::from_secs(10)).await;

    let refusal = replies
        .iter()
        .find(|reply| reply["id"] == 3)
        .unwrap_or_else(|| panic!("request 3 was answered: {replies:?}"));
    assert!(
        refusal.get("result").is_none(),
        "request 3 never reached the MCP server: {refusal}"
    );
    assert_eq!(
        refusal["error"]["data"]["code"], "rate_limited",
        "{refusal}"
    );
    assert_eq!(
        audit_rows_with(&daemon, super::request_rate::RATE_LIMITED).await,
        1,
        "the refusal of the unterminated frame was audited once"
    );
}

#[tokio::test]
async fn silent_connections_of_one_uid_are_bounded() {
    let audit_path = dbflux_audit::temp_sqlite_path("daemon_silent_flood.sqlite");
    let audit_service =
        dbflux_audit::AuditService::new_sqlite(&audit_path).expect("test audit service");
    let daemon = DaemonServer::new(
        daemon_state_with_audit(audit_service),
        DaemonLimits::new(1, Duration::from_secs(30)),
    );
    let identities = own_identity();
    let peer_policy = PeerPolicy::from_identity_map(&identities);
    let (listener, socket_path) = bound_agent_socket().await;
    let accepting = tokio::spawn({
        let daemon = daemon.clone();
        async move {
            daemon
                .accept_peers(&listener, &peer_policy, &identities)
                .await
        }
    });

    const CONNECTS: usize = 64;
    let mut reads = tokio::task::JoinSet::new();
    for _ in 0..CONNECTS {
        let mut stream = tokio::net::UnixStream::connect(&socket_path)
            .await
            .expect("connect silently");
        reads.spawn(async move {
            use tokio::io::AsyncReadExt;
            let mut byte = [0u8; 1];
            // `true` only when the daemon closed this socket.
            matches!(stream.read(&mut byte).await, Ok(0) | Err(_))
        });
    }

    // The refused connections observe EOF at once; the pending ones stay open for
    // the five-second first-byte wait, so seeing exactly the excess closed well
    // before that proves the cap and not the deadline: a cap that admitted one
    // fewer would close one more, and one that admitted one more, one fewer.
    const _: () = assert!(super::first_byte::MAX_PENDING_PER_UID < CONNECTS);
    let excess = CONNECTS - super::first_byte::MAX_PENDING_PER_UID;
    let mut closed = 0;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while closed < excess {
        match tokio::time::timeout_at(deadline, reads.join_next()).await {
            Ok(Some(Ok(true))) => closed += 1,
            _ => break,
        }
    }
    let one_more = tokio::time::timeout(Duration::from_millis(300), reads.join_next()).await;
    accepting.abort();
    assert_eq!(
        closed, excess,
        "connections past the pending cap are closed at accept"
    );
    assert!(
        one_more.is_err(),
        "no connection beyond the excess was closed: {one_more:?}"
    );
}

fn probe_event<'daemon>(
    daemon: &'daemon DaemonServer,
    code: &'static str,
) -> impl std::future::Future<Output = ()> + 'daemon {
    daemon.record_peer_event(
        7,
        std::path::Path::new("/run/dbflux/agent.sock"),
        code,
        "probe".to_string(),
        code,
    )
}

async fn audit_rows_with(daemon: &DaemonServer, code: &str) -> usize {
    daemon
        .state
        .runtime
        .read()
        .await
        .audit_service()
        .query_extended(&dbflux_audit::query::AuditQueryFilter::default())
        .expect("read the audit log")
        .iter()
        .filter(|event| event.error_code.as_deref() == Some(code))
        .count()
}

#[tokio::test]
async fn shutdown_writes_every_queued_audit_row() {
    let audit_path = dbflux_audit::temp_sqlite_path("daemon_shutdown_drain.sqlite");
    let audit_service =
        dbflux_audit::AuditService::new_sqlite(&audit_path).expect("test audit service");
    let daemon = DaemonServer::new(
        daemon_state_with_audit(audit_service),
        DaemonLimits::new(2, Duration::from_secs(30)),
    );
    // The accept loop is gone (a signal dropped it): only the writer and the
    // queue are left, which is exactly what `shutdown` must drain.
    daemon.start_audit_writer(std::path::Path::new("/run/dbflux/agent.sock"));
    for _ in 0..5 {
        probe_event(&daemon, "shutdown_probe").await;
    }

    daemon.shutdown(Duration::from_secs(10)).await;

    assert_eq!(audit_rows_with(&daemon, "shutdown_probe").await, 5);
    assert_eq!(daemon.audit_queue.outstanding(), 0);
}

#[tokio::test]
async fn dropped_audit_rows_are_reported_in_one_aggregate_when_room_returns() {
    let audit_path = dbflux_audit::temp_sqlite_path("daemon_dropped_rows.sqlite");
    let audit_service =
        dbflux_audit::AuditService::new_sqlite(&audit_path).expect("test audit service");
    let daemon = DaemonServer::new(
        daemon_state_with_audit(audit_service),
        DaemonLimits::new(2, Duration::from_secs(30)),
    );
    // A queue nobody drains, so it fills.
    let mut receiver = daemon.audit_queue.open();
    for _ in 0..AUDIT_QUEUE_CAPACITY + 3 {
        probe_event(&daemon, "drop_probe").await;
    }
    while receiver.try_recv().is_ok() {}

    probe_event(&daemon, "drop_probe").await;

    let mut aggregate = None;
    while let Ok(job) = receiver.try_recv() {
        if job.event.action == "system_audit_rows_dropped" {
            aggregate = Some(job.event);
        }
    }
    let aggregate = aggregate.expect("one aggregate row says rows were dropped");
    assert!(
        aggregate
            .details_json
            .as_deref()
            .is_some_and(|details| details.contains("\"dropped_rows\":3")),
        "{aggregate:?}"
    );
}

#[tokio::test]
async fn a_peer_event_row_is_handed_off_without_waiting_for_the_database() {
    let audit_path = dbflux_audit::temp_sqlite_path("daemon_handoff.sqlite");
    let audit_service =
        dbflux_audit::AuditService::new_sqlite(&audit_path).expect("test audit service");
    let daemon = DaemonServer::new(
        daemon_state_with_audit(audit_service),
        DaemonLimits::new(2, Duration::from_secs(30)),
    );
    daemon.start_audit_writer(std::path::Path::new("/run/dbflux/agent.sock"));
    let wedge = hold_audit_write_lock(&audit_path);

    // Whether or not the hold has begun, handing the row over must not wait on
    // the database: it returns as soon as the row is queued.
    let started = Instant::now();
    probe_event(&daemon, "handoff_probe").await;
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "handing a row over took {}ms",
        started.elapsed().as_millis()
    );
    drop(wedge);
}

/// A reader that yields `prefix` and then fails the way the frame cap or the idle
/// deadline fail a read.
struct ReadsThenFails {
    prefix: Option<Vec<u8>>,
}

impl tokio::io::AsyncRead for ReadsThenFails {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        _context: &mut std::task::Context<'_>,
        buffer: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match self.prefix.take() {
            Some(prefix) => {
                buffer.put_slice(&prefix);
                std::task::Poll::Ready(Ok(()))
            }
            None => std::task::Poll::Ready(Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "a frame past the cap",
            ))),
        }
    }
}

fn daemon_with_burst(burst: u32, file: &str) -> DaemonServer {
    let audit_path = dbflux_audit::temp_sqlite_path(file);
    let audit_service =
        dbflux_audit::AuditService::new_sqlite(&audit_path).expect("test audit service");
    DaemonServer::new(
        daemon_state_with_audit(audit_service),
        DaemonLimits::new(2, Duration::from_secs(30)).with_request_rate(burst, 0),
    )
}

/// A frame the read error cut off was never completed, so it spends nothing: the
/// next connection of the uid would otherwise inherit a bucket drained by bytes
/// that were never a request.
#[tokio::test]
async fn a_partial_frame_cut_off_by_a_read_error_is_not_charged() {
    let daemon = daemon_with_burst(1, "daemon_partial_frame.sqlite");
    let scope = super::request_rate::PeerScope::agent_socket(4242, "/run/dbflux/agent.sock".into());
    let (refusals, mut refused) = super::request_rate::refusal_channel();
    let peer = ReadsThenFails {
        prefix: Some(br#"{"jsonrpc":"2.0","id":1,"meth"#.to_vec()),
    };

    super::request_rate::forward_inbound(peer, tokio::io::sink(), daemon.clone(), scope, refusals)
        .await;

    assert!(
        daemon.request_rates().try_take(4242),
        "the uid's only token is still there"
    );
    assert!(refused.try_recv().is_err(), "nothing was refused either");
}

/// The shutdown bound is one deadline for the whole stop, flush included: several
/// contended refusal summaries written inline must not stretch it.
#[tokio::test]
async fn shutdown_keeps_its_bound_while_the_refusal_flush_waits_on_the_database() {
    let audit_path = dbflux_audit::temp_sqlite_path("daemon_shutdown_bound.sqlite");
    let audit_service =
        dbflux_audit::AuditService::new_sqlite(&audit_path).expect("test audit service");
    let daemon = DaemonServer::new(
        daemon_state_with_audit(audit_service),
        DaemonLimits::new(2, Duration::from_secs(30)),
    );
    // No writer and no queue: the accept loop is gone, so the flush writes inline.
    *daemon.audit_socket.lock().expect("the audit socket lock") =
        Some("/run/dbflux/agent.sock".into());
    for uid in [11, 12, 13] {
        for _ in 0..=REFUSAL_AUDIT_ROWS_PER_WINDOW + 1 {
            daemon.refusal_record(uid, REASON);
        }
    }
    let wedge = hold_audit_write_lock(&audit_path);

    let started = Instant::now();
    daemon.shutdown(Duration::from_millis(500)).await;
    let took = started.elapsed();
    drop(wedge);

    assert!(
        took < Duration::from_secs(3),
        "shutdown(500ms) took {}ms: the flush ran outside the bound",
        took.as_millis()
    );
}

/// Sets a flag when the future that owns it is dropped, which is what aborting
/// or finishing a task does to its body.
struct DropFlag(Arc<std::sync::atomic::AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

/// A writer that cannot drain within the bound is stopped, not left running
/// detached where nothing can await it again.
#[tokio::test]
async fn shutdown_aborts_an_audit_writer_that_misses_the_drain_deadline() {
    let daemon = DaemonServer::new(
        daemon_state_with_audit(
            dbflux_audit::AuditService::new_sqlite(dbflux_audit::temp_sqlite_path(
                "daemon_writer_abort.sqlite",
            ))
            .expect("test audit service"),
        ),
        DaemonLimits::new(2, Duration::from_secs(30)),
    );
    let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = DropFlag(dropped.clone());
    *daemon.audit_writer.lock().expect("the audit writer lock") = Some(tokio::spawn(async move {
        let _flag = flag;
        std::future::pending::<()>().await;
    }));

    daemon.shutdown(Duration::from_millis(100)).await;
    tokio::task::yield_now().await;

    assert!(
        dropped.load(std::sync::atomic::Ordering::SeqCst),
        "the writer that missed the deadline was still running after shutdown returned"
    );
}

/// A drain cut short by the connection ending still leaves the writer owned by
/// the guard, so dropping the guard stops it.
#[tokio::test]
async fn a_cancelled_output_drain_leaves_the_writer_owned_by_the_bridge() {
    let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = DropFlag(dropped.clone());
    let inbound = tokio::spawn(std::future::pending::<()>());
    let outbound = tokio::spawn(async move {
        let _flag = flag;
        std::future::pending::<()>().await;
    });
    let mut bridge = super::request_rate::ConnectionBridge::new(inbound, outbound);

    let cancelled = tokio::time::timeout(Duration::from_millis(50), bridge.drain_output()).await;
    assert!(cancelled.is_err(), "the drain was still waiting");
    drop(bridge);
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    assert!(
        dropped.load(std::sync::atomic::Ordering::SeqCst),
        "the writer outlived the bridge that was cancelled mid-drain"
    );
}

/// Summaries the flush could not write inside the deadline are counted, not
/// silently lost.
#[tokio::test]
async fn a_timed_out_refusal_flush_reports_how_many_counts_it_discarded() {
    let audit_path = dbflux_audit::temp_sqlite_path("daemon_flush_discard.sqlite");
    let daemon = DaemonServer::new(
        daemon_state_with_audit(
            dbflux_audit::AuditService::new_sqlite(&audit_path).expect("test audit service"),
        ),
        DaemonLimits::new(2, Duration::from_secs(30)),
    );
    for uid in [11, 12, 13] {
        for _ in 0..REFUSAL_AUDIT_ROWS_PER_WINDOW + 2 {
            daemon.refusal_record(uid, REASON);
        }
    }
    let wedge = hold_audit_write_lock(&audit_path);

    let discarded = daemon
        .flush_refusals_until(
            std::path::Path::new("/run/dbflux/agent.sock"),
            Some(tokio::time::Instant::now() + Duration::from_millis(200)),
        )
        .await;
    drop(wedge);

    assert_eq!(discarded, 6, "three uids, two suppressed counts each");
}

/// Rows the full queue dropped are reported once more at shutdown even when the
/// queue is still full at that moment: the count is not left behind.
#[tokio::test]
async fn shutdown_persists_the_dropped_rows_aggregate_when_the_queue_is_full() {
    let audit_path = dbflux_audit::temp_sqlite_path("daemon_final_aggregate.sqlite");
    let audit_service =
        dbflux_audit::AuditService::new_sqlite(&audit_path).expect("test audit service");
    let daemon = DaemonServer::new(
        daemon_state_with_audit(audit_service),
        DaemonLimits::new(2, Duration::from_secs(30)),
    );
    // The queue is open with nobody draining it, so it fills and three rows drop.
    let receiver = daemon.audit_queue.open();
    // An empty summary makes the audit service reject the row before it reaches
    // SQLite: these rows only occupy the queue, and writing 256 real ones takes
    // long enough on a busy machine to use up the shutdown deadline.
    for _ in 0..AUDIT_QUEUE_CAPACITY + 3 {
        daemon
            .record_peer_event(
                7,
                std::path::Path::new("/run/dbflux/agent.sock"),
                "final_aggregate_probe",
                String::new(),
                "final_aggregate_probe",
            )
            .await;
    }
    // The writer starts only now, when the queue is already full: the aggregate
    // cannot be enqueued before shutdown closes the queue.
    let writer = tokio::spawn({
        let daemon = daemon.clone();
        async move { daemon.drain_audit_rows(receiver).await }
    });
    *daemon.audit_writer.lock().expect("the writer slot") = Some(writer);

    daemon.shutdown(Duration::from_secs(20)).await;

    let dropped: Vec<Option<String>> = daemon
        .state
        .runtime
        .read()
        .await
        .audit_service()
        .query_extended(&dbflux_audit::query::AuditQueryFilter::default())
        .expect("read the audit log")
        .into_iter()
        .filter(|event| event.error_code.as_deref() == Some("audit_rows_dropped"))
        .map(|event| event.details_json)
        .collect();
    assert_eq!(
        dropped,
        [Some(r#"{"dropped_rows":3}"#.to_string())],
        "one aggregate row says three rows were dropped"
    );
}

/// First-byte timeouts are log-only: they must not reach the audit allowance the
/// shutdown flush writes rows from.
#[tokio::test]
async fn silent_peer_timeouts_are_logged_with_their_own_throttle_and_never_audited() {
    let daemon = daemon_with_burst(1, "daemon_silent_throttle.sqlite");
    let path = std::path::Path::new("/run/dbflux/agent.sock");
    let start = Instant::now();

    let logged: Vec<Option<String>> = (0..REFUSAL_AUDIT_ROWS_PER_WINDOW + 2)
        .map(|_| daemon.silent_peer_line(7, path, start))
        .collect();
    assert_eq!(
        logged.iter().filter(|line| line.is_some()).count(),
        REFUSAL_AUDIT_ROWS_PER_WINDOW,
        "one line per allowed timeout, then silence: {logged:?}"
    );

    let after_window = daemon
        .silent_peer_line(7, path, start + REFUSAL_AUDIT_WINDOW)
        .expect("the next window logs again");
    assert!(
        after_window.contains("2 more"),
        "the suppressed count is logged when the window rolls over: {after_window}"
    );

    let audited = daemon
        .refusals
        .lock()
        .expect("the refusal allowance")
        .flush();
    assert!(
        audited.is_empty(),
        "first-byte timeouts left nothing for the audit flush: {audited:?}"
    );
}

/// A server whose output has already ended must not cost the peer a refusal that
/// was queued before: the writer drains what it owes, whatever the select picks
/// first. The race it guards is random, so the case runs many times.
#[tokio::test]
async fn the_writer_delivers_queued_refusals_when_the_server_output_ends() {
    use tokio::io::AsyncReadExt;

    for attempt in 0..64 {
        let (sender, receiver) = super::request_rate::refusal_channel();
        assert_eq!(
            sender.send(b"{\"refused\":true}\n".to_vec()).await,
            super::request_rate::RefusalSent::Sent
        );
        drop(sender);
        let (peer_side, mut client) = tokio::io::duplex(4096);

        super::request_rate::forward_outbound(tokio::io::empty(), peer_side, receiver)
            .await
            .expect("the writer finishes cleanly");

        let mut delivered = String::new();
        client
            .read_to_string(&mut delivered)
            .await
            .expect("read what the peer received");
        assert_eq!(
            delivered, "{\"refused\":true}\n",
            "attempt {attempt}: the refusal reached the peer"
        );
    }
}

/// A refusal's id can be as large as a frame, so the replies queued for a peer
/// that does not read are bounded by bytes: what does not fit waits, and one
/// reply larger than the whole budget is never queued.
#[tokio::test]
async fn queued_refusals_are_bounded_by_bytes_and_oversized_ones_are_not_queued() {
    use super::request_rate::{RefusalSent, refusal_channel_with};

    let (sender, mut receiver) = refusal_channel_with(1000);
    assert_eq!(sender.send(vec![b'a'; 600]).await, RefusalSent::Sent);

    // Polled once, first: a send that fits would complete here.
    tokio::select! {
        biased;
        _ = sender.send(vec![b'b'; 600]) => {
            panic!("a second 600-byte reply fits the 1000-byte budget while the first is queued")
        }
        () = std::future::ready(()) => {}
    }
    assert_eq!(sender.send(vec![b'c'; 1001]).await, RefusalSent::TooLarge);

    drop(receiver.recv().await.expect("the first reply"));
    assert_eq!(
        sender.send(vec![b'd'; 600]).await,
        RefusalSent::Sent,
        "the share returns once the writer has dropped the written reply"
    );
}

#[tokio::test]
async fn a_refused_request_with_an_id_larger_than_the_budget_closes_the_connection() {
    let daemon = daemon_with_burst(0, "daemon_oversized_refusal.sqlite");
    let scope = super::request_rate::PeerScope::agent_socket(4343, "/run/dbflux/agent.sock".into());
    let (refusals, mut refused) = super::request_rate::refusal_channel_with(256);
    let frame = format!(
        "{{\"jsonrpc\":\"2.0\",\"id\":\"{}\",\"method\":\"ping\"}}\n",
        "x".repeat(1024)
    );
    let mut server = Vec::new();

    super::request_rate::forward_inbound(frame.as_bytes(), &mut server, daemon, scope, refusals)
        .await;

    assert!(
        refused.try_recv().is_err(),
        "the oversized reply was not queued"
    );
    assert!(server.is_empty(), "the refused request was not forwarded");
}

/// Every byte is looked at once, however the chunks arrive: the work to find a
/// frame's end is linear in the frame, not quadratic.
#[test]
fn the_line_buffer_examines_each_byte_once() {
    let mut lines = super::lines::LineBuffer::default();
    let chunk = vec![b'x'; 16 * 1024];
    let chunks = 256;
    for _ in 0..chunks {
        lines.push(&chunk);
        assert!(lines.next_line().is_none());
    }
    assert_eq!(lines.examined, chunk.len() * chunks);

    lines.push(b"tail\nsecond\nthird");
    assert_eq!(
        lines.next_line().map(<[u8]>::len),
        Some(chunk.len() * chunks + 5)
    );
    assert_eq!(lines.next_line(), Some(&b"second\n"[..]));
    assert!(lines.next_line().is_none());
    assert_eq!(lines.unterminated(), b"third");
    assert_eq!(
        lines.examined,
        chunk.len() * chunks + b"tail\nsecond\nthird".len(),
        "the second push only looked at its own bytes"
    );
}
