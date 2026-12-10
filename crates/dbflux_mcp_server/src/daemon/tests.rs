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

use super::frame::MAX_FRAME_BYTES;
use super::refusals::{
    REFUSAL_AUDIT_ROWS_PER_WINDOW, REFUSAL_AUDIT_WINDOW, RefusalAudit, RefusalRecord,
    RefusalWindowClosed,
};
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

/// A uid the test process is not, so a connection it makes is refused.
fn other_uid() -> u32 {
    let uid = current_uid();
    if uid == u32::MAX { uid - 1 } else { uid + 1 }
}

/// The state a daemon test serves from: one audit service of the test's choosing
/// and nothing else configured.
fn daemon_state_with_audit(audit_service: dbflux_audit::AuditService) -> ServerState {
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

/// Holds an audit database's write lock for a little over three seconds, the
/// way a contended database would: an exclusive transaction that stays busy.
/// The hold is calibrated on this machine, so it is the same seconds
/// everywhere, and it is taken through the public test-support seam — no code
/// outside `dbflux_storage` opens SQLite itself.
///
/// The thread is detached on purpose: the lock only has to outlive the test's
/// assertions, and it ends with the test process.
fn hold_audit_write_lock(path: impl Into<std::path::PathBuf>) {
    let path = path.into();
    // One million recursive-CTE rows, timed, is this machine's rate.
    let calibration = "WITH RECURSIVE rate(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM rate \
                       WHERE x < 1000000) SELECT count(*) FROM rate";
    let started = Instant::now();
    dbflux_storage::test_support::execute_batch_at(&path, calibration)
        .expect("calibrate the audit write lock hold");
    let per_million_seconds = started.elapsed().as_secs_f64().max(1e-6);

    // Enough rows to hold a little over three seconds at that rate — past the
    // two seconds the responsiveness assertion allows, below the five-second
    // busy timeout the storage layer gives the waiting write.
    let rows = ((3.5 / per_million_seconds).ceil() as u64).saturating_mul(1_000_000);
    std::thread::spawn(move || {
        let hold = format!(
            "BEGIN EXCLUSIVE; \
             WITH RECURSIVE hold(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM hold WHERE x < {rows}) \
             SELECT count(*) FROM hold;"
        );
        // The hold ends when the transaction does; a failure to take it makes
        // the responsiveness assertion below fail for the wrong reason, so it
        // is surfaced here instead.
        if let Err(error) = dbflux_storage::test_support::execute_batch_at(&path, &hold) {
            panic!("hold the audit database: {error}");
        }
    });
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
    hold_audit_write_lock(&audit_path);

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
    // The write lock ends with the detached hold thread — or with this
    // process, whichever comes first.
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
