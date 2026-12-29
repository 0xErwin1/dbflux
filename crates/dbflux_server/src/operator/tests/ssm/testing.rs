//! A test of an SSM connection leaves no `aws` process behind.

use std::net::TcpListener;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::super::profile_edit::{put, read, unchanged};
use super::fake_cli::{Cli, SIGNED_IN, assert_gone, assert_running, isolated};
use super::{daemon_with, ssm_access};
use crate::operator::tests::harness::{FakeDatabase, Harness, Peer, ProfileSetup};

async fn saved(database: FakeDatabase) -> (Harness, Peer, Value) {
    let harness = daemon_with(database, ProfileSetup::default()).await;
    put(&harness, &harness.profile_id, ssm_access).await;
    let mut peer = harness.full_peer().await;
    let settings = unchanged(&read(&mut peer, &harness.profile_id).await);
    let op = json!({"op": "test_profile", "test_id": "t", "stored": true, "settings": settings});
    (harness, peer, op)
}

fn stalling() -> FakeDatabase {
    let mut database = FakeDatabase::new();
    database.stall_connect = true;
    database
}

/// The far end of the tunnel: it accepts and never speaks.
fn silent_database(cli: &Cli) -> TcpListener {
    let silent = TcpListener::bind("127.0.0.1:0").expect("the silent database");
    cli.set(
        "target",
        &silent.local_addr().expect("an address").to_string(),
    );
    silent
}

async fn wait_for_the_dial(harness: &Harness) {
    let deadline = Instant::now() + Duration::from_secs(20);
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
}

#[tokio::test]
async fn a_test_that_opens_closes_its_tunnel() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    let (_harness, mut peer, op) = saved(FakeDatabase::new()).await;

    let answer = peer.call(op).await;

    assert_eq!(answer["type"], "profile_tested", "{answer}");
    assert_gone(&cli.groups()).await;
}

#[tokio::test]
async fn a_cancel_of_a_test_ends_its_tunnel() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    let silent = silent_database(&cli);
    let (harness, mut peer, op) = saved(stalling()).await;
    let waiting = peer.send(op).await;
    wait_for_the_dial(&harness).await;
    assert_running(cli.groups()[0]).await;

    let cancelled = peer
        .call(json!({"op": "cancel_profile_test", "test_id": "t"}))
        .await;

    assert_eq!(cancelled["type"], "profile_test_cancelled", "{cancelled}");
    assert_gone(&cli.groups()).await;
    let answer = peer.answer(waiting).await;
    assert_eq!(answer["code"], "connect_failed", "{answer}");
    drop(silent);
}

#[tokio::test]
async fn a_dropped_link_ends_the_tunnel_of_a_test() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    let silent = silent_database(&cli);
    let (harness, mut peer, op) = saved(stalling()).await;
    peer.send(op).await;
    wait_for_the_dial(&harness).await;

    drop(peer);

    assert_gone(&cli.groups()).await;
    drop(silent);
}

#[tokio::test]
async fn a_daemon_stop_ends_the_tunnel_of_a_test() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    let silent = silent_database(&cli);
    let (harness, mut peer, op) = saved(stalling()).await;
    peer.send(op).await;
    wait_for_the_dial(&harness).await;

    harness
        .server
        .stop_connections(Duration::from_secs(5))
        .await;
    harness.server.close_sessions(Duration::from_secs(5)).await;

    assert_gone(&cli.groups()).await;
    drop(silent);
}
