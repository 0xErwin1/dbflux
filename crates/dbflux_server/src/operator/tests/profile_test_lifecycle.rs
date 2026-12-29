//! What a connection test connects with, whom it is visible to, and how it
//! ends.

use std::net::TcpListener;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use dbflux_core::{ConnectionProfile, DaemonEgressMode, DbConfig, ProxyKind, QueryResult};
use serde_json::{Value, json};
use uuid::Uuid;

use super::harness::{FakeDatabase, Harness, ProfileSetup, ProxyRow, execute_op};
use super::profile_edit::{copy, entry, machine, postgres, put, read, unchanged};
use super::proxy::{FakeProxy, through};

fn test_op(id: &str, stored: bool, settings: Value) -> Value {
    json!({"op": "test_profile", "test_id": id, "stored": stored, "settings": settings})
}

fn new_settings(profile: &ConnectionProfile) -> Value {
    json!({"profile": serde_json::to_value(profile).expect("serialize")})
}

fn with_uri(text: &str) -> ConnectionProfile {
    let mut profile = postgres();
    if let DbConfig::Postgres { use_uri, uri, .. } = &mut profile.config {
        *use_uri = true;
        *uri = Some(text.to_string());
    }
    profile
}

fn running_tests(harness: &Harness) -> usize {
    let sessions = harness.server.sessions.lock().expect("sessions");
    sessions
        .keys()
        .filter(|key| key.starts_with("profile-test/"))
        .count()
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < deadline, "never happened: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn serving(database: FakeDatabase) -> Harness {
    Harness::start_with(
        database,
        ProfileSetup {
            with_profile_store: true,
            unlocked_store: true,
            ..ProfileSetup::default()
        },
    )
    .await
}

fn gated() -> (FakeDatabase, mpsc::Sender<()>) {
    let (release, gate) = mpsc::channel();
    let mut database = FakeDatabase::new();
    database.own_connect_gate = Some(Mutex::new(gate));
    (database, release)
}

#[tokio::test(flavor = "multi_thread")]
async fn an_edited_saved_proxy_is_seen_by_its_own_test_only() {
    let saved = FakeProxy::start("HTTP/1.1 200 Connection established\r\n\r\n", None);
    let edited = TcpListener::bind("127.0.0.1:0").expect("the edited proxy");
    let edited_port = edited.local_addr().expect("an address").port();
    let harness = through(
        ProxyRow {
            kind: ProxyKind::Http,
            port: saved.port,
            ..ProxyRow::default()
        },
        ProfileSetup {
            unlocked_store: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    put(&harness, &harness.profile_id, |_| {}).await;
    let mut peer = harness.full_peer().await;
    let mut settings = unchanged(&read(&mut peer, &harness.profile_id).await);
    let saved_id: Uuid = settings["proxy_profile"]["id"]
        .as_str()
        .expect("the row's id")
        .parse()
        .expect("a uuid");
    settings["proxy_profile"]["port"] = json!(edited_port);

    let waiting = peer.send(test_op("t", true, settings)).await;
    let held = tokio::task::spawn_blocking(move || edited.accept().expect("the test dials"))
        .await
        .expect("accept");

    assert!(harness.server.store.staged_proxy(saved_id).is_none());
    let mut other = harness.full_peer().await;
    let session = other.open_session(&harness.profile_id).await;
    let answer = other
        .call(json!({"op": "browse_schema", "session_id": session}))
        .await;
    assert_ne!(answer["type"], "error", "{answer}");
    assert!(saved.request().starts_with("CONNECT"));

    peer.call(json!({"op": "cancel_profile_test", "test_id": "t"}))
        .await;
    assert_eq!(peer.answer(waiting).await["code"], "connect_failed");
    drop(held);
}

#[tokio::test]
async fn a_test_signs_in_as_a_connect_after_saving_does() {
    let stored = || vec![entry("password", "fake-stored")];
    let new_uri = "postgres://bob:fake-new@db2.example.com:5432/d";
    let bases = [
        ("field", postgres(), stored()),
        (
            "uri with a password",
            with_uri("postgres://app:fake%40uri@db.example.com:5432/d"),
            Vec::new(),
        ),
        (
            "uri and field",
            with_uri("postgres://app@db.example.com:5432/d"),
            stored(),
        ),
        (
            "uri parameter",
            with_uri("postgres://app@db.example.com:5432/d?password=fake-param"),
            Vec::new(),
        ),
    ];
    for (name, profile, entries) in bases {
        for change in ["keep", "type", "clear", "new uri", "new uri and type"] {
            if name == "field" && change.starts_with("new uri") {
                continue;
            }
            let harness = machine().await;
            let mut peer = harness.full_peer().await;
            let id = copy(&mut peer, &profile, entries.clone()).await;
            let mut settings = unchanged(&read(&mut peer, &id).await);
            if change.ends_with("type") {
                settings["secrets"] = json!([entry("password", "fake-typed")]);
            }
            if change == "clear" {
                settings["cleared"] = json!(["password"]);
            }
            if change.starts_with("new uri") {
                settings["profile"]["config"]["Postgres"]["uri"] = json!(new_uri);
            }

            let tested = peer.call(test_op("t", true, settings.clone())).await;
            let in_test = harness.database.own_logins.lock().expect("logins").pop();
            let saved = peer
                .call(json!({"op": "update_profile", "update": settings}))
                .await;
            if saved["type"] == "error" {
                assert_eq!(tested["code"], saved["code"], "{name}, {change}: {tested}");
                continue;
            }
            let session = peer.open_session(&id).await;
            peer.call(json!({"op": "browse_schema", "session_id": session}))
                .await;
            let after = harness.database.own_logins.lock().expect("logins").pop();

            assert_eq!(
                tested["type"], "profile_tested",
                "{name}, {change}: {tested}"
            );
            assert_eq!(
                format!("{in_test:?}"),
                format!("{after:?}"),
                "{name}, {change}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_real_driver_error_never_holds_an_encoded_password() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            with_profile_store: true,
            unlocked_store: true,
            real_drivers: true,
            egress_mode: DaemonEgressMode::Relaxed,
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    for text in [
        "postgres://app:qzj%40xkv@127.0.0.1:1/d",
        "postgres://app:qzj%40xkv@127.0.0.1:bad/d",
        "postgres://app:qzj%40xkv@127.0.0.1:1/d?sslmode=nope",
        "postgres://app@127.0.0.1:1/d?password=qzj%40xkv",
        "host=127.0.0.1 port=bad password=qzjxkv",
    ] {
        let answer = peer
            .call(test_op("t", false, new_settings(&with_uri(text))))
            .await;
        assert_eq!(answer["type"], "error", "{answer}");
        let shown = answer.to_string();
        assert!(!shown.contains("qzj") && !shown.contains("xkv"), "{shown}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_link_ends_a_test_although_another_cancel_is_stuck() {
    let (database, release) = gated();
    let (finish, finished) = mpsc::channel::<()>();
    let (free_cancel, cancel_gate) = mpsc::channel::<()>();
    let finished = Mutex::new(finished);
    let mut database = database.with_executor(move |_| {
        let waiting = finished.lock().expect("the statement's gate");
        waiting.recv_timeout(Duration::from_secs(20)).ok();
        Ok(QueryResult::empty())
    });
    database.cancel_gate = Some(Mutex::new(cancel_gate));
    let harness = serving(database).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    release.send(()).expect("let the session connect");
    peer.send(execute_op(&session, "SELECT 1")).await;
    until("the statement runs", || {
        !harness.database.executed().is_empty()
    })
    .await;
    peer.send(test_op("t", false, new_settings(&postgres())))
        .await;
    until("the test connects", || {
        harness.database.own_connects.load(Ordering::SeqCst) == 2
    })
    .await;

    drop(peer);
    tokio::time::sleep(Duration::from_secs(2)).await;
    let left = running_tests(&harness);
    drop((free_cancel, finish, release));

    assert_eq!(left, 0, "the test outlived its connection");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_running_test_is_no_session_a_client_can_use_or_close() {
    let (database, release) = gated();
    let harness = serving(database).await;
    let mut peer = harness.full_peer().await;
    let settings = new_settings(&postgres());
    let waiting = peer.send(test_op("t", false, settings)).await;
    until("the test connects", || {
        harness.database.own_connects.load(Ordering::SeqCst) == 1
    })
    .await;
    let key = {
        let sessions = harness.server.sessions.lock().expect("sessions");
        sessions.keys().next().cloned().expect("the running test")
    };

    for op in ["close_session", "browse_schema", "cancel_statement"] {
        let answer = peer.call(json!({"op": op, "session_id": key})).await;
        assert_eq!(answer["code"], "session_not_found", "{op}: {answer}");
    }

    assert_eq!(running_tests(&harness), 1, "the test keeps its place");
    peer.call(json!({"op": "cancel_profile_test", "test_id": "t"}))
        .await;
    assert_eq!(peer.answer(waiting).await["code"], "connect_failed");
    drop(release);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_driver_panic_over_a_proxy_gives_the_place_back() {
    let proxy = FakeProxy::start("HTTP/1.1 200 Connection established\r\n\r\n", None);
    let harness = through(
        ProxyRow {
            kind: ProxyKind::Http,
            port: proxy.port,
            ..ProxyRow::default()
        },
        ProfileSetup {
            unlocked_store: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    put(&harness, &harness.profile_id, |_| {}).await;
    let mut peer = harness.full_peer().await;
    let settings = unchanged(&read(&mut peer, &harness.profile_id).await);
    // The fake driver panics on a poisoned record of its connects.
    let database = Arc::clone(&harness.database);
    std::thread::spawn(move || {
        let _held = database.transported.lock().expect("the record");
        panic!("poison the record");
    })
    .join()
    .expect_err("the thread panics");

    let answer = peer.call(test_op("t", true, settings)).await;

    assert_eq!(answer["type"], "error", "{answer}");
    assert_eq!(running_tests(&harness), 0);
    let rows = format!("{:?}", harness.audit_rows().await);
    assert!(rows.contains("operator_test_profile"), "{rows}");
}
