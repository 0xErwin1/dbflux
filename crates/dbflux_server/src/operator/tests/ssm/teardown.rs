//! When a tunnel ends: while its driver is still connecting, when its CLI
//! exits first, and how the plugin is asked to close its session.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use dbflux_core::{ConnectionProfile, DbConfig, EgressPlan};
use serde_json::{Value, json};

use super::super::harness::{FakeDatabase, Harness, Peer, ProfileSetup, ProxyRow};
use super::fake_cli::{BOUND, Cli, HeldPort, SIGNED_IN, assert_gone, assert_running, isolated};
use super::{HOST, assert_connected, browse, connect, daemon, daemon_with, ssm_access};

/// A connect that stays inside the driver: it dialled through the tunnel and
/// the far end never speaks.
struct Stalled {
    cli: Cli,
    harness: Harness,
    peer: Peer,
    session_id: String,
    waiting: u64,
    _silent: TcpListener,
}

async fn stalled(home: &Path, setup: ProfileSetup) -> Stalled {
    let cli = Cli::new(home);
    let silent = TcpListener::bind("127.0.0.1:0").expect("the silent database");
    cli.set(
        "target",
        &silent.local_addr().expect("an address").to_string(),
    );
    let mut database = FakeDatabase::new();
    database.stall_connect = true;
    let harness = daemon_with(database, setup).await;
    let mut peer = harness.full_peer().await;
    let session_id = peer.open_session(&harness.profile_id).await;
    let waiting = peer.send(browse(&session_id)).await;
    let deadline = Instant::now() + BOUND;
    while harness
        .database
        .transported
        .lock()
        .expect("transported")
        .is_empty()
    {
        assert!(Instant::now() < deadline, "the driver never dialled");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_running(cli.groups()[0]).await;
    Stalled {
        cli,
        harness,
        peer,
        session_id,
        waiting,
        _silent: silent,
    }
}

#[tokio::test]
async fn a_cancel_ends_the_tunnel_while_the_driver_connects() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let mut test = stalled(&home, ProfileSetup::default()).await;

    let cancelled = test
        .peer
        .call(json!({"op": "cancel_statement", "session_id": test.session_id}))
        .await;

    assert_eq!(cancelled["outcome"], "requested", "{cancelled}");
    assert_gone(&test.cli.groups()).await;
    let reply = test.peer.answer(test.waiting).await;
    assert_eq!(reply["code"], "connect_failed", "{reply}");
    assert!(reply.to_string().contains("cancelled"), "{reply}");
}

#[tokio::test]
async fn closing_the_session_ends_the_tunnel_while_the_driver_connects() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let mut test = stalled(&home, ProfileSetup::default()).await;

    let closed = test
        .peer
        .call(json!({"op": "close_session", "session_id": test.session_id}))
        .await;

    assert_eq!(closed["type"], "session_closed", "{closed}");
    assert_gone(&test.cli.groups()).await;
}

#[tokio::test]
async fn a_disconnect_ends_the_tunnel_while_the_driver_connects() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let test = stalled(&home, ProfileSetup::default()).await;

    drop(test.peer);

    assert_gone(&test.cli.groups()).await;
}

#[tokio::test]
async fn removing_the_connection_ends_the_tunnel_while_the_driver_connects() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let mut test = stalled(&home, ProfileSetup::default()).await;

    let removed = test
        .peer
        .call(json!({"op": "remove_profile", "profile_id": test.harness.profile_id}))
        .await;

    assert_eq!(removed["type"], "profile_removed", "{removed}");
    assert_gone(&test.cli.groups()).await;
}

#[tokio::test]
async fn a_driver_that_never_finishes_loses_its_tunnel_at_the_limit() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let mut test = stalled(
        &home,
        ProfileSetup {
            driver_connect_limit: Some(Duration::from_secs(2)),
            ..ProfileSetup::default()
        },
    )
    .await;

    let reply = test.peer.answer_within(test.waiting, BOUND).await;

    assert_eq!(reply["code"], "connect_failed", "{reply}");
    assert!(reply.to_string().contains("timed out"), "{reply}");
    assert_gone(&test.cli.groups()).await;
}

/// Kills one process this test's fake CLI started.
fn kill_process(pid: u32) {
    let killed = Command::new("sh")
        .args(["-c", &format!("kill -9 {pid}")])
        .status()
        .expect("kill");
    assert!(killed.success());
}

/// Waits for `pid` to stop running, whatever else its group does.
async fn assert_process_gone(pid: u32) {
    let deadline = Instant::now() + BOUND;
    let running = || {
        std::fs::read_to_string(format!("/proc/{pid}/stat"))
            .ok()
            .and_then(|stat| stat.rsplit_once(')').map(|(_, rest)| rest.to_string()))
            .is_some_and(|rest| !rest.trim_start().starts_with('Z'))
    };
    while running() {
        assert!(Instant::now() < deadline, "process {pid} is still running");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn connected(home: &Path, mode: &str) -> (Cli, Harness, Peer, String) {
    let cli = Cli::new(home);
    cli.set("mode", mode);
    let harness = daemon(ProfileSetup::default()).await;
    let mut peer = harness.full_peer().await;
    let (session_id, reply) = connect(&harness, &mut peer).await;
    assert_connected(&reply);
    (cli, harness, peer, session_id)
}

#[tokio::test]
async fn a_cli_that_exits_first_takes_the_plugin_with_it_at_once() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let (cli, _harness, _peer, _session) = connected(&home, "ok").await;
    let group = cli.groups()[0];
    let plugin: u32 = cli.number("plugin").await;

    kill_process(group.unsigned_abs());

    // No request asks for the connection.
    assert_process_gone(plugin).await;
    assert_gone(&[group]).await;
}

#[tokio::test]
async fn the_plugin_is_asked_to_close_its_session_before_it_is_killed() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let (cli, _harness, mut peer, session_id) = connected(&home, "ok").await;

    peer.call(json!({"op": "close_session", "session_id": session_id}))
        .await;

    assert_gone(&cli.groups()).await;
    assert_eq!(cli.read("interrupted"), "SIGINT");
}

#[tokio::test]
async fn a_plugin_that_ignores_the_request_is_killed_and_nobody_waits_for_it() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let (cli, _harness, mut peer, session_id) = connected(&home, "stubborn").await;
    let asked = Instant::now();

    let closed: Value = peer
        .call(json!({"op": "close_session", "session_id": session_id}))
        .await;

    assert_eq!(closed["type"], "session_closed", "{closed}");
    assert!(
        asked.elapsed() < Duration::from_secs(2),
        "{:?}",
        asked.elapsed()
    );
    assert_gone(&cli.groups()).await;
    assert_eq!(cli.read("interrupted"), "SIGINT");
}

#[tokio::test]
async fn shutting_the_tunnels_down_leaves_nothing_when_it_returns() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let (cli, harness, _peer, _session) = connected(&home, "stubborn").await;
    let tunnels = std::sync::Arc::clone(&harness.ssm_tunnels);
    let asked = Instant::now();

    tokio::task::spawn_blocking(move || tunnels.close())
        .await
        .expect("join");

    assert!(
        asked.elapsed() < Duration::from_secs(4),
        "{:?}",
        asked.elapsed()
    );
    assert_gone(&cli.groups()).await;
}

/// The profile as a connect path plans it.
async fn planned(harness: &Harness) -> EgressPlan {
    let profile = harness.server.state.profile_manager.read().await.profiles[0].clone();
    let transport = harness
        .server
        .state
        .egress
        .transport_for(&profile)
        .expect("a transport")
        .expect("a daemon");
    let planning = tokio::task::spawn_blocking(move || transport.plan(&profile, "ssm-test"));
    tokio::time::timeout(BOUND, planning)
        .await
        .expect("the plan ends")
        .expect("join")
        .expect("planned")
}

#[tokio::test]
async fn a_port_taken_after_the_plugin_died_is_never_dialled() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    cli.set("mode", "lingering");
    let harness = daemon(ProfileSetup::default()).await;
    let plan = planned(&harness).await;
    let dialer = plan.dialer.expect("a tunnel");
    let plugin: u32 = cli.number("plugin").await;
    // Held before the plugin dies: a free port could go to any process.
    let held = HeldPort::hold(cli.number("port").await);
    kill_process(plugin);
    assert_process_gone(plugin).await;
    // The CLI still runs, so only the port's owner says the tunnel is gone.
    assert_running(cli.groups()[0]).await;
    let thief = held.listen();
    thief.set_nonblocking(true).expect("nonblocking");

    let dialled = dialer.dial(HOST, 5432);

    assert!(dialled.is_err(), "{dialled:?}");
    assert!(thief.accept().is_err(), "the daemon dialled the thief");
}

#[tokio::test]
async fn a_socket_table_that_cannot_be_read_fails_the_connect_at_once() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    let harness = daemon(ProfileSetup {
        ssm_socket_table: Some("/proc/self/net/no-such-table"),
        ..ProfileSetup::default()
    })
    .await;
    let mut peer = harness.full_peer().await;
    let session_id = peer.open_session(&harness.profile_id).await;
    let waiting = peer.send(browse(&session_id)).await;

    // Well inside the 30 seconds a tunnel has to come up.
    let reply = peer.answer_within(waiting, BOUND).await;

    assert_eq!(reply["code"], "connect_failed", "{reply}");
    let message = reply["message"].as_str().expect("a message");
    assert!(
        message.contains("/proc/self/net/no-such-table"),
        "{message}"
    );
    assert_eq!(cli.read("args"), "", "the CLI was started");
}

/// A connection with SSM access whose driver is configured by URL or service.
fn by_url(config: DbConfig) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new("by-url", config);
    ssm_access(&mut profile);
    profile
}

#[tokio::test]
async fn the_preflight_and_the_server_agree_on_a_driver_configured_by_url() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let harness = daemon(ProfileSetup::default()).await;
    let transport = harness
        .server
        .state
        .egress
        .transport_for(&by_url(DbConfig::default_s3()))
        .expect("a transport")
        .expect("a daemon");

    for config in [
        DbConfig::default_dynamodb(),
        DbConfig::default_cloudwatch_logs(),
        DbConfig::default_s3(),
        DbConfig::default_aws_secrets(),
    ] {
        let profile = by_url(config);
        let driver = &harness.server.state.driver_registry[&profile.driver_id()];
        for mode in [
            dbflux_core::DaemonEgressMode::Strict,
            dbflux_core::DaemonEgressMode::Relaxed,
        ] {
            let preflight = driver.daemon_egress_refusal(&profile, mode);

            assert!(preflight.is_some(), "{} {mode:?}", profile.driver_id());
        }
        let transport = std::sync::Arc::clone(&transport);
        let planned =
            tokio::task::spawn_blocking(move || transport.plan(&profile, "ssm-test").map(drop))
                .await
                .expect("join");
        assert!(planned.is_err(), "{planned:?}");
    }
    assert_eq!(Cli::new(&home).read("args"), "", "the CLI was started");
}

/// An HTTP proxy that opens the tunnel and then says nothing.
fn silent_proxy() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("the proxy");
    let port = listener.local_addr().expect("an address").port();
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for mut client in listener.incoming().flatten() {
            client.set_read_timeout(Some(BOUND)).expect("a timeout");
            let mut request = Vec::new();
            let mut byte = [0_u8; 1];
            while !request.ends_with(b"\r\n\r\n") && client.read_exact(&mut byte).is_ok() {
                request.push(byte[0]);
            }
            client
                .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                .expect("answer");
            held.push(client);
        }
    });
    port
}

#[tokio::test]
async fn a_cancel_is_read_while_the_driver_connects_over_a_proxy() {
    let mut database = FakeDatabase::new();
    database.stall_connect = true;
    let harness = Harness::start_with(
        database,
        ProfileSetup {
            proxy_row: Some(ProxyRow {
                port: silent_proxy(),
                ..ProxyRow::default()
            }),
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session_id = peer.open_session(&harness.profile_id).await;
    let waiting = peer.send(browse(&session_id)).await;
    let deadline = Instant::now() + BOUND;
    while harness
        .database
        .transported
        .lock()
        .expect("transported")
        .is_empty()
    {
        assert!(Instant::now() < deadline, "the driver never dialled");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let cancel = peer
        .send(json!({"op": "cancel_statement", "session_id": session_id}))
        .await;
    let cancelled = peer.answer_within(cancel, BOUND).await;

    assert_eq!(cancelled["outcome"], "requested", "{cancelled}");
    let reply = peer.answer(waiting).await;
    assert_eq!(reply["code"], "connect_failed", "{reply}");
}
