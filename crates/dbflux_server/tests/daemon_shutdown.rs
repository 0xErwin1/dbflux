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
use std::time::Duration;

use support::{
    AGENT_CLIENT_ID, DaemonProcess, client_info, current_uid, forwarder_binary, other_uid,
    seed_trusted_client,
};

/// What the daemon exits with when a second signal stops it before its teardown
/// finished.
const FORCED_STOP: i32 = 3;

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
    std::thread::sleep(Duration::from_millis(100));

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

#[test]
fn a_second_signal_during_the_shutdown_stops_the_daemon_immediately() {
    let uid = current_uid();
    let mut daemon = DaemonProcess::start(&[(uid, AGENT_CLIENT_ID)], seed_trusted_client);

    // Freeze the daemon so both signals are delivered before it can run either
    // handler, then resume it: the first stops the accept loop and the second
    // arrives while the teardown is still pending.
    daemon.send_signal(libc::SIGSTOP);
    daemon.send_sigterm();
    daemon.send_sigint();
    daemon.send_signal(libc::SIGCONT);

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
}
