//! The operator channel of a daemon in relaxed egress mode.

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;

use dbflux_core::{DaemonEgressMode, ProxyKind};
use serde_json::json;

use super::harness::{FakeDatabase, Harness, ProfileSetup, ProxyRow};

/// An HTTP CONNECT proxy that accepts every tunnel and holds it open.
fn connect_proxy() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("address").port();
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for mut stream in listener.incoming().flatten() {
            let Ok(clone) = stream.try_clone() else {
                continue;
            };
            let mut reader = BufReader::new(clone);
            let mut line = String::new();
            while line != "\r\n" {
                line.clear();
                if reader.read_line(&mut line).unwrap_or(0) == 0 {
                    break;
                }
            }
            if stream
                .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                .is_ok()
            {
                held.push(stream);
            }
        }
    });
    port
}

#[tokio::test]
async fn the_hello_names_the_daemons_egress_mode() {
    for (egress_mode, name) in [
        (DaemonEgressMode::Strict, "strict"),
        (DaemonEgressMode::Relaxed, "relaxed"),
    ] {
        let harness = Harness::start_with(
            FakeDatabase::new(),
            ProfileSetup {
                egress_mode,
                ..ProfileSetup::default()
            },
        )
        .await;

        let peer = harness.full_peer().await;

        assert_eq!(peer.hello["egress_mode"], name);
    }
}

#[tokio::test]
async fn a_session_behind_a_proxy_runs_over_a_forwarding_port_for_a_driver_without_streams() {
    let proxy = |egress_mode| ProfileSetup {
        egress_mode,
        driver_without_streams: true,
        with_profile_store: true,
        proxy_row: Some(ProxyRow {
            kind: ProxyKind::Http,
            port: connect_proxy(),
            username: None,
            password: None,
            no_proxy: None,
            enabled: true,
            store_locked: false,
            ca_pem: None,
            ca_path: None,
            stored_ca: None,
        }),
        ..ProfileSetup::default()
    };

    let strict = Harness::start_with(FakeDatabase::new(), proxy(DaemonEgressMode::Strict)).await;
    let mut peer = strict.full_peer().await;
    let refused = peer
        .call(json!({"op": "open_session", "profile_id": strict.profile_id}))
        .await;
    assert_eq!(refused["type"], "session_opened", "{refused}");
    let session = refused["session_id"]
        .as_str()
        .expect("a session")
        .to_string();
    let answer = peer.execute(&session, "SELECT 1").await;
    assert_eq!(answer["code"], "egress_unverifiable", "{answer}");

    let relaxed = Harness::start_with(FakeDatabase::new(), proxy(DaemonEgressMode::Relaxed)).await;
    let mut peer = relaxed.full_peer().await;
    let session = peer.open_session(&relaxed.profile_id).await;
    let answer = peer.execute(&session, "SELECT 1").await;
    assert_eq!(answer["type"], "statement_executed", "{answer}");
}
