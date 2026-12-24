//! The operator channel of a daemon in relaxed egress mode.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use dbflux_approval::ExecutionPlan;
use dbflux_core::{
    ConnectionProfile, DaemonEgressMode, DbConfig, DbDriver, ExecutionClassification, FormValues,
    ProfileManager, ProxyKind, own_listening_tcp_sockets,
};
use serde_json::json;
use tokio::sync::RwLock;

use super::harness::{FakeDatabase, Harness, ProfileSetup, ProxyRow};
use crate::daemon::egress::admit_loaded_profiles;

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

fn proxy_row() -> ProxyRow {
    ProxyRow {
        kind: ProxyKind::Http,
        port: connect_proxy(),
        ..ProxyRow::default()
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

#[tokio::test]
async fn a_mongodb_session_and_its_approval_preview_run_in_relaxed_only() {
    for (egress_mode, served) in [
        (DaemonEgressMode::Strict, false),
        (DaemonEgressMode::Relaxed, true),
    ] {
        let harness = Harness::start_with(
            FakeDatabase::new(),
            ProfileSetup {
                egress_mode,
                mongodb: true,
                ..ProfileSetup::default()
            },
        )
        .await;
        let mut peer = harness.full_peer().await;

        let opened = peer
            .call(json!({"op": "open_session", "profile_id": harness.profile_id}))
            .await;
        assert_eq!(opened["type"] == "session_opened", served, "{opened}");

        let pending_id = queue_delete(&harness).await;
        let detail = peer
            .call(json!({"op": "get_pending_approval", "pending_id": pending_id}))
            .await;
        let reason = detail["detail"]["sample"]["reason"]
            .as_str()
            .unwrap_or_default();
        assert_eq!(!reason.contains("mongodb"), served, "{detail}");
        assert_eq!(
            harness.database.own_connects.load(Ordering::SeqCst) > 0,
            served,
            "{detail}"
        );
    }
}

async fn queue_delete(harness: &Harness) -> String {
    let plan = ExecutionPlan {
        connection_id: harness.profile_id.clone(),
        actor_id: "agent-a".to_string(),
        tool_id: "delete_records".to_string(),
        classification: ExecutionClassification::Destructive,
        payload: json!({"table": "orders", "where": {"status": "cancelled"}}),
    };
    let runtime = harness.server.state.runtime.read().await;
    runtime
        .approval_service()
        .store()
        .create_pending(&plan, None)
        .expect("queue the execution")
        .id
        .to_string()
}

#[tokio::test]
async fn the_forwarding_port_is_closed_when_the_driver_fails_to_connect() {
    let mut database = FakeDatabase::new();
    database.refuse_own_connects = true;
    let harness = Harness::start_with(
        database,
        ProfileSetup {
            egress_mode: DaemonEgressMode::Relaxed,
            driver_without_streams: true,
            with_profile_store: true,
            proxy_row: Some(proxy_row()),
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;

    let answer = peer
        .call(json!({"op": "open_session", "profile_id": harness.profile_id}))
        .await;
    if let Some(session) = answer["session_id"].as_str() {
        let executed = peer.execute(session, "SELECT 1").await;
        assert_eq!(executed["code"], "connect_failed", "{executed}");
    }

    let ports = harness.database.own_ports.lock().expect("ports").clone();
    assert!(!ports.is_empty(), "the driver was pointed at a port");
    let listening = own_listening_tcp_sockets();
    for port in ports {
        assert!(
            !listening.iter().any(|(open, _)| *open == port),
            "port {port} is still open"
        );
    }
}

#[tokio::test]
async fn loaded_profiles_are_admitted_for_the_mode_the_daemon_runs_in() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let mut postgres = ConnectionProfile::new("pg", DbConfig::default_postgres());
    if let DbConfig::Postgres { ssl_mode, .. } = &mut postgres.config {
        *ssl_mode = Some("disable".to_string());
    }
    let mut mongodb = ConnectionProfile::new("docs", DbConfig::default_mongodb());
    mongodb.connection_settings = Some(FormValues::from([(
        "ssh_host_key_pin".to_string(),
        "SHA256:pinned".to_string(),
    )]));
    let (postgres_id, mongodb_id) = (postgres.id, mongodb.id);
    let mut drivers: HashMap<String, Arc<dyn DbDriver>> = HashMap::new();
    drivers.insert(
        "postgres".to_string(),
        Arc::new(dbflux_driver_postgres::PostgresDriver::new()),
    );
    drivers.insert(
        "mongodb".to_string(),
        Arc::new(dbflux_driver_mongodb::MongoDriver::new()),
    );
    let mut state = harness.server.state.clone();
    state.driver_registry = Arc::new(drivers);
    state.profile_manager = Arc::new(RwLock::new(ProfileManager::with_profiles_and_errors(
        vec![postgres, mongodb],
        HashMap::new(),
    )));
    let setting = |profile: &ConnectionProfile, key: &str| {
        profile
            .connection_settings
            .as_ref()
            .and_then(|settings| settings.get(key))
            .cloned()
    };

    admit_loaded_profiles(&state, DaemonEgressMode::Relaxed).await;
    {
        let manager = state.profile_manager.read().await;
        for profile in &manager.profiles {
            assert_eq!(manager.profile_load_error(profile.id), None);
            assert_eq!(setting(profile, "egress_tls"), None);
        }
        let mongodb = manager.find_by_id(mongodb_id).expect("kept");
        assert_eq!(
            setting(mongodb, "ssh_host_key_pin").as_deref(),
            Some("SHA256:pinned")
        );
    }

    admit_loaded_profiles(&state, DaemonEgressMode::Strict).await;
    let manager = state.profile_manager.read().await;
    assert_eq!(manager.profile_load_error(postgres_id), None);
    let postgres = manager.find_by_id(postgres_id).expect("kept");
    assert_eq!(setting(postgres, "egress_tls").as_deref(), Some("true"));
    let refusal = manager
        .profile_load_error(mongodb_id)
        .expect("strict refuses MongoDB");
    assert!(refusal.contains("'mongodb'"), "{refusal}");
}
