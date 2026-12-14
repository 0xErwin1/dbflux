#![cfg(unix)]
//! The daemon stops when a unit or an operator stops it (C3, C11).
//!
//! A daemon that is killed leaves two things behind: an audit trail that says
//! nothing about the refusals it was counting, and a socket file the next start
//! has to work around. These tests send SIGTERM, the signal a unit stops the
//! daemon with, and check what an operator can observe afterwards.

#![expect(
    clippy::expect_used,
    reason = "the helper that reads a refusal count out of an audit row aborts when the row does \
              not have the shape the daemon writes"
)]

mod support;

use std::process::Stdio;
use std::time::{Duration, Instant};

use support::{
    AGENT_CLIENT_ID, DaemonProcess, client_info, current_uid, forwarder_binary, other_uid,
    seed_trusted_client,
};

/// What the daemon exits with when a second signal stops it before its teardown
/// finished.
const FORCED_STOP: i32 = 3;

/// The storage layer's busy timeout: how long a blocked write to the daemon's
/// database waits before it fails. The wedged teardown parks its refusal
/// flush inside this window.
const BUSY_TIMEOUT_SECS: u64 = 5;

/// The rows one uid may write per window before the audit allowance suppresses
/// the rest. The daemon's production value.
const REFUSAL_ROWS_PER_WINDOW: usize = 5;

/// Refusals made past the allowance, which only a flush can report.
const SUPPRESSED_REFUSALS: usize = 3;

#[test]
fn sigterm_stops_the_daemon_cleanly_removes_the_dev_socket_and_flushes_suppressed_refusals() {
    let uid = current_uid();
    // The map names neither this process's uid nor the operator uid, so every
    // connection this test makes is refused, which is what the aggregate row is
    // about.
    let mut daemon = DaemonProcess::start(
        &[(other_uid(other_uid(uid)), "somebody-else")],
        |_runtime| {},
    );

    // Fill the allowance and observe it: a refusal row is written only after the
    // peer was dropped, so the audit table is what says the refusal was counted.
    for attempt in 1..=REFUSAL_ROWS_PER_WINDOW {
        daemon.refuse_once();
        let refusals = daemon.wait_for_refusals(attempt);
        assert_eq!(
            refusals.len(),
            attempt,
            "the allowance admits {attempt} rows: {}",
            daemon.stderr_log()
        );
    }

    // Past the allowance the daemon only counts, and those counts are what the
    // signal has to flush. The accept loop handles one peer at a time and records
    // a refusal before accepting the next, so once this connection has been
    // closed, every earlier refusal has been counted; only the last one can still
    // be in flight when the signal arrives.
    for _ in 0..SUPPRESSED_REFUSALS {
        daemon.refuse_once();
    }
    assert!(
        daemon.suppressed_refusal_aggregates().is_empty(),
        "an open window writes no aggregate before the daemon stops: {}",
        daemon.stderr_log()
    );

    daemon.send_sigterm();

    let status = daemon.wait_for_exit();
    assert_eq!(
        status.code(),
        Some(0),
        "a signal is a clean stop, not a failure: {}",
        daemon.stderr_log()
    );
    assert!(
        !daemon.socket_path().exists(),
        "the development run removes the socket it bound, so the next start binds afresh"
    );

    let aggregates = daemon.suppressed_refusal_aggregates();
    assert_eq!(
        aggregates.len(),
        1,
        "one aggregated row per uid and reason: {}",
        daemon.stderr_log()
    );
    let summary = aggregates[0]
        .summary
        .as_deref()
        .expect("the aggregate row says what it reports");
    assert!(
        summary.contains("Suppressed"),
        "the row says what it reports: {summary}"
    );
    assert!(
        summary.contains("refusals from uid"),
        "the row names the uid the refusals came from: {summary}"
    );
    let reported = reported_count(summary);
    assert!(
        (SUPPRESSED_REFUSALS - 1..=SUPPRESSED_REFUSALS).contains(&reported),
        "the row reports the refusals the allowance suppressed ({SUPPRESSED_REFUSALS} were made, \
         at most the last still in flight): {summary}"
    );
}

/// The count in a row that reads "Suppressed 3 further agent connection refusals…".
fn reported_count(summary: &str) -> usize {
    summary
        .split_whitespace()
        .nth(1)
        .and_then(|count| count.parse().ok())
        .expect("the aggregate row starts with the number it reports")
}

#[test]
fn sigint_stops_the_daemon_cleanly_and_removes_the_dev_socket() {
    let uid = current_uid();
    let mut daemon = DaemonProcess::start(&[(uid, AGENT_CLIENT_ID)], seed_trusted_client);
    let pid = daemon.pid();

    daemon.send_sigint();

    let status = daemon.wait_for_exit_within(Duration::from_secs(10));
    assert_eq!(
        status.code(),
        Some(0),
        "SIGINT is how an operator stops a foreground daemon, and it is a clean stop: {}",
        daemon.stderr_log()
    );
    assert!(
        !daemon.is_running(),
        "the process {pid} the test signalled has ended"
    );
    assert!(
        !daemon.socket_path().exists(),
        "the development run removes the socket it bound"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_open_agent_session_is_closed_when_the_daemon_stops() {
    let uid = current_uid();
    let mut daemon = DaemonProcess::start(&[(uid, AGENT_CLIENT_ID)], seed_trusted_client);

    let client = daemon
        .connect(client_info("an-agent-holding-a-session"))
        .await
        .expect("an authorized peer completes the MCP handshake");
    let tools = client
        .peer()
        .list_all_tools()
        .await
        .expect("tools/list over the agent socket");
    assert!(tools.len() >= 30, "the session is serving requests");

    daemon.send_sigterm();

    // The connection ends before the client's state is torn down: a still-connected
    // agent could otherwise call a tool, or reopen a session, while it is being
    // disconnected.
    let closed = tokio::time::timeout(Duration::from_secs(5), client.waiting()).await;
    assert!(
        closed.is_ok(),
        "the daemon closes an open agent session while it stops, instead of leaving it to serve: {}",
        daemon.stderr_log()
    );

    let status = daemon.wait_for_exit();
    assert_eq!(status.code(), Some(0), "{}", daemon.stderr_log());
}

#[tokio::test(flavor = "multi_thread")]
async fn sigterm_with_an_open_forwarder_session_ends_both_processes() {
    let Some(forwarder) = forwarder_binary() else {
        return;
    };
    let uid = current_uid();
    let mut daemon = DaemonProcess::start(&[(uid, AGENT_CLIENT_ID)], seed_trusted_client);

    let mut forwarder = tokio::process::Command::new(forwarder)
        .arg("--socket")
        .arg(daemon.socket_path())
        .arg("--dev")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start the forwarder as the forced command would");
    let stdin = forwarder.stdin.take().expect("the forwarder's stdin");
    let stdout = forwarder.stdout.take().expect("the forwarder's stdout");

    let client = rmcp::serve_client(
        client_info("an-agent-behind-the-forwarder"),
        (stdout, stdin),
    )
    .await
    .expect("the MCP handshake travels through the forwarder");
    let tools = client
        .peer()
        .list_all_tools()
        .await
        .expect("tools/list through the forwarder");
    assert!(tools.len() >= 30, "the forwarder carries a live session");

    daemon.send_sigterm();

    let forwarder_exit = tokio::time::timeout(Duration::from_secs(10), forwarder.wait())
        .await
        .expect("the forwarder ends when the daemon stops")
        .expect("wait for the forwarder");
    assert_eq!(
        forwarder_exit.code(),
        Some(0),
        "the forwarder sees a clean end, not a killed pipe"
    );

    let status = daemon.wait_for_exit_within(Duration::from_secs(10));
    assert_eq!(status.code(), Some(0), "{}", daemon.stderr_log());
}

#[test]
fn sigterm_with_an_idle_raw_connection_does_not_wait_for_the_idle_timeout() {
    let uid = current_uid();
    let mut daemon = DaemonProcess::start(&[(uid, AGENT_CLIENT_ID)], seed_trusted_client);

    // A peer that connected and then said nothing: the configuration gives it 60
    // idle seconds, and a stop must not spend them.
    let _idle = std::os::unix::net::UnixStream::connect(daemon.socket_path())
        .expect("an agent that connects and stays silent");
    // The accept loop takes connections in order, so a second peer that
    // completes its MCP handshake proves the idle one was accepted before it.
    // (The daemon is non-dumpable, so its /proc entries are not readable to
    // count descriptors.)
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime for the marker handshake");
    let marker = runtime
        .block_on(daemon.connect(client_info("the-marker")))
        .expect("the marker peer completes the handshake");
    runtime.block_on(marker.cancel()).expect("close the marker");

    daemon.send_sigterm();

    let status = daemon.wait_for_exit_within(Duration::from_secs(5));
    assert_eq!(
        status.code(),
        Some(0),
        "an idle connection is ended by the shutdown, not by waiting out its idle timeout: {}",
        daemon.stderr_log()
    );
    assert!(!daemon.socket_path().exists());
}

#[test]
fn a_file_planted_at_the_dev_socket_path_survives_the_shutdown() {
    let uid = current_uid();
    let mut daemon = DaemonProcess::start(&[(uid, AGENT_CLIENT_ID)], seed_trusted_client);
    let socket_path = daemon.socket_path();

    // Something replaced the socket after the bind. The daemon recorded the device
    // and inode of the file it created, so this one is not its to delete.
    std::fs::remove_file(&socket_path).expect("take the bound socket out of the way");
    std::fs::write(&socket_path, b"a file the daemon never created").expect("plant a file");

    daemon.send_sigterm();

    let status = daemon.wait_for_exit();
    assert_eq!(status.code(), Some(0), "{}", daemon.stderr_log());
    assert_eq!(
        std::fs::read(&socket_path).expect("the planted file is still there"),
        b"a file the daemon never created",
        "a shutdown removes the socket it bound, and nothing else"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_signal_during_the_shutdown_stops_the_daemon_immediately() {
    let (mut daemon, _wedge, shutdown_started) = wedged_mid_teardown().await;

    // The teardown is parked in the audit flush's busy timeout with seconds to
    // go, so the second signal must stop the daemon now instead of waiting
    // for the write.
    daemon.send_sigint();

    let status = daemon.wait_for_exit_within(Duration::from_secs(10));
    assert_eq!(
        status.code(),
        Some(FORCED_STOP),
        "a second signal stops the daemon now, with a code that is not a clean stop: {}",
        daemon.stderr_log()
    );
    assert!(
        daemon.socket_path().exists(),
        "a forced stop does not finish the teardown, so the development socket stays where it was"
    );
    assert!(
        shutdown_started.elapsed() < Duration::from_secs(4),
        "the forced stop is immediate: measured from the signal that started the shutdown, \\
         it must not wait out the wedged flush's {}s busy timeout",
        BUSY_TIMEOUT_SECS
    );
}

/// The control of the test above, on the same fixture: without a second
/// signal the wedged teardown still ends cleanly — the flush waits out its
/// busy timeout, the teardown finishes, the stop is a clean one. It also
/// proves the wedge is real: the daemon cannot exit before the flush's
/// busy timeout has passed, so the forced-stop test above cannot pass by
/// accident on a fixture whose teardown finished early.
#[tokio::test(flavor = "multi_thread")]
async fn without_a_second_signal_the_wedged_teardown_still_stops_cleanly() {
    let (mut daemon, _wedge, shutdown_started) = wedged_mid_teardown().await;

    // The wedged teardown waits out the flush's busy timeout and then the
    // agent socket's audit drain, which has its own 15 s bound.
    let status = daemon.wait_for_exit_within(Duration::from_secs(40));
    assert_eq!(
        status.code(),
        Some(0),
        "without a second signal the teardown completes, however long its flush took: {}",
        daemon.stderr_log()
    );
    assert!(!daemon.is_running(), "the daemon has ended");
    assert!(
        !daemon.socket_path().exists(),
        "the finished teardown removed the development socket"
    );
    assert!(
        shutdown_started.elapsed() >= Duration::from_secs(BUSY_TIMEOUT_SECS - 1),
        "the wedged flush cannot have finished sooner than its busy timeout; \
         the wedge did not hold"
    );
}

/// The daemon the forced-stop tests stop: wedged in the middle of a teardown
/// that cannot finish by itself, deterministically.
///
/// The teardown of an idle daemon completes in well under a millisecond, so
/// queueing two signals while it is stopped and resuming it races the
/// teardown against the signal handler — the first signal's handler may not
/// have run before the teardown ends, which is how the test used to flake on
/// fast runners. This fixture removes the race instead of shrinking it:
///
/// - a refusal flush with something to write: the authorized uid fills its
///   per-uid connection cap (the MCP session plus three silent peers), so
///   further connects are refused the way an unauthorized uid's are, through
///   the same audit allowance — the first rows are written, the rest are
///   suppressed, and only the teardown's flush writes them;
/// - a teardown step that cannot finish: the test holds the write lock of
///   the daemon's database, so the flush's audit row waits out the storage
///   layer's five-second busy timeout for as long as the guard lives;
/// - an observable marker that the teardown is running: stopping the
///   connections is the teardown's first step, so the client's session
///   ending proves the daemon is inside the teardown and the flush is next.
///
/// A second signal sent after the marker therefore lands while the flush is
/// still waiting; without one, the flush waits out its timeout and the stop
/// is clean.
async fn wedged_mid_teardown() -> (
    DaemonProcess,
    dbflux_storage::test_support::ExclusiveWriteLock,
    Instant,
) {
    let uid = current_uid();
    let daemon = DaemonProcess::start(&[(uid, AGENT_CLIENT_ID)], seed_trusted_client);

    // The uid's first connection slot: an authorized session that is serving.
    let client = daemon
        .connect(client_info("an-agent-in-the-teardowns-way"))
        .await
        .expect("an authorized peer completes the MCP handshake");
    let tools = client
        .peer()
        .list_all_tools()
        .await
        .expect("tools/list over the agent socket");
    assert!(tools.len() >= 30, "the session is serving requests");

    // Three more silent peers fill the per-uid cap the configuration sets, so
    // every connect after them is refused — and counted by the audit
    // allowance, which is what the teardown's flush has to write. A capped
    // peer is closed only after its refusal was recorded, so each helper call
    // returning proves its count landed.
    let _silent_peers: Vec<_> = (0..3).map(|_| daemon.idle_connection()).collect();
    for _ in 0..REFUSAL_ROWS_PER_WINDOW + SUPPRESSED_REFUSALS {
        daemon.refuse_once();
    }
    assert!(
        daemon.suppressed_refusal_aggregates().is_empty(),
        "the suppressed counts are pending for the flush, nothing was written yet: {}",
        daemon.stderr_log()
    );

    // Park the flush: the write lock makes its audit row wait out the busy
    // timeout instead of landing.
    let wedge = dbflux_storage::test_support::ExclusiveWriteLock::hold(&daemon.database_path())
        .expect("wedge the daemon's database");

    // The measurements both tests assert start here, before the signal: the
    // daemon spends the flush's whole busy timeout inside the shutdown, so
    // timing from the signal keeps the wedged window inside the measurement
    // however long the runner takes to get back to the test thread.
    let shutdown_started = Instant::now();
    daemon.send_sigterm();

    // The marker: the teardown stops the connections first, so the client's
    // session ending proves the daemon is inside its teardown. `waiting`
    // consumes the client — its end is the observation.
    let closed = tokio::time::timeout(Duration::from_secs(5), client.waiting()).await;
    assert!(
        closed.is_ok(),
        "stopping the connections is the teardown's first step: {}",
        daemon.stderr_log()
    );

    (daemon, wedge, shutdown_started)
}
