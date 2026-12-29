//! Testing the settings of the connection form on the machine: the connection
//! opens with what was typed and what the machine already stores, closes, and
//! nothing is written.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use dbflux_core::{ConnectionProfile, DbConfig};
use secrecy::{ExposeSecret, SecretString};
use serde_json::{Value, json};

use super::harness::{FakeDatabase, Harness, Peer, ProfileSetup};
use super::profile_edit::{
    copy, database, entry, machine, postgres, read, stored, tunnelled, unchanged,
};
use crate::store::{Passphrase, Store};

const PASSWORD: &str = "fake-db-password-4d2a";
const NEW_PASSWORD: &str = "fake-new-password-4d2a";
const TUNNEL_PASSWORD: &str = "fake-tunnel-password-4d2a";
const CA: &str = "-----BEGIN CERTIFICATE-----\nfakecabody4d2a\n-----END CERTIFICATE-----";
const PLANTED: [&str; 4] = [PASSWORD, NEW_PASSWORD, TUNNEL_PASSWORD, "fakecabody4d2a"];

fn test_op(stored: bool, settings: Value) -> Value {
    json!({"op": "test_profile", "test_id": "t-1", "stored": stored, "settings": settings})
}

fn new_settings(profile: &ConnectionProfile, secrets: Vec<Value>) -> Value {
    json!({
        "profile": serde_json::to_value(profile).expect("serialize"),
        "secrets": secrets,
    })
}

fn assert_nothing_planted(text: &str) {
    for value in PLANTED {
        assert!(!text.contains(value), "{value} leaked into {text}");
    }
}

/// The password of each connect the driver was asked for.
fn logins(harness: &Harness) -> Vec<Option<String>> {
    harness
        .database
        .own_logins
        .lock()
        .expect("logins")
        .iter()
        .map(|(_, password)| password.clone())
        .collect()
}

/// Everything a test must leave as it found it: the profile database's rows,
/// the store's file, and the registry.
async fn written(harness: &Harness) -> (String, Vec<u8>, String) {
    let runtime = dbflux_storage::StorageRuntime::for_path(database(harness)).expect("open");
    let config = dbflux_app::config_loader::load_config(&runtime).expect("load");
    let rows = format!("{:?} {:?}", config.profiles, config.proxy_profiles);
    let store = std::fs::read(harness.server.store.path()).unwrap_or_default();
    let registry = format!(
        "{:?}",
        harness.server.state.profile_manager.read().await.profiles
    );
    (rows, store, registry)
}

async fn test_rows(harness: &Harness) -> Vec<String> {
    harness
        .audit_rows()
        .await
        .iter()
        .map(|row| format!("{row:?}"))
        .filter(|row| row.contains("operator_test_profile"))
        .collect()
}

async fn copied(peer: &mut Peer) -> String {
    copy(peer, &postgres(), vec![entry("password", PASSWORD)]).await
}

#[tokio::test]
async fn an_unchanged_stored_connection_is_tested_with_its_stored_password() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = copied(&mut peer).await;
    let settings = unchanged(&read(&mut peer, &id).await);
    let before = written(&harness).await;

    let answer = peer.call(test_op(true, settings)).await;

    assert_eq!(answer["type"], "profile_tested", "{answer}");
    assert_eq!(answer["test_id"], "t-1", "{answer}");
    assert!(answer["rtt_ms"].is_u64(), "{answer}");
    assert_eq!(logins(&harness), [Some(PASSWORD.to_string())]);
    assert_eq!(written(&harness).await, before);
    let rows = test_rows(&harness).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(
        rows[0].contains(&id) && rows[0].contains("shop"),
        "{rows:?}"
    );
    assert_nothing_planted(&format!("{answer} {:?}", harness.audit_rows().await));
}

#[tokio::test]
async fn a_new_password_is_the_one_used_and_is_not_stored() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = copied(&mut peer).await;
    let mut settings = unchanged(&read(&mut peer, &id).await);
    settings["secrets"] = json!([entry("password", NEW_PASSWORD)]);
    let before = written(&harness).await;

    let answer = peer.call(test_op(true, settings)).await;

    assert_eq!(answer["type"], "profile_tested", "{answer}");
    assert_eq!(logins(&harness), [Some(NEW_PASSWORD.to_string())]);
    assert_eq!(stored(&harness, &id, "password").as_deref(), Some(PASSWORD));
    assert_eq!(written(&harness).await, before);
}

#[tokio::test]
async fn a_cleared_password_is_not_used() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = copied(&mut peer).await;
    let mut settings = unchanged(&read(&mut peer, &id).await);
    settings["cleared"] = json!(["password"]);

    let answer = peer.call(test_op(true, settings)).await;

    assert_eq!(answer["type"], "profile_tested", "{answer}");
    assert_eq!(logins(&harness), [None]);
    assert_eq!(stored(&harness, &id, "password").as_deref(), Some(PASSWORD));
}

#[tokio::test]
async fn a_new_connection_is_tested_and_not_stored() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let settings = new_settings(&postgres(), vec![entry("password", NEW_PASSWORD)]);
    let before = written(&harness).await;

    let answer = peer.call(test_op(false, settings)).await;

    assert_eq!(answer["type"], "profile_tested", "{answer}");
    assert_eq!(logins(&harness), [Some(NEW_PASSWORD.to_string())]);
    assert_eq!(written(&harness).await, before);
    let rows = test_rows(&harness).await;
    assert!(
        rows[0].contains("new connection") && rows[0].contains("shop"),
        "{rows:?}"
    );
}

#[tokio::test]
async fn a_new_connection_without_a_name_is_tested() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let mut profile = postgres();
    profile.name = String::new();

    let answer = peer
        .call(test_op(false, new_settings(&profile, Vec::new())))
        .await;

    assert_eq!(answer["type"], "profile_tested", "{answer}");
}

#[tokio::test]
async fn new_tls_files_reach_the_driver_and_are_removed_afterwards() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let mut profile = postgres();
    if let DbConfig::Postgres { host, .. } = &mut profile.config {
        *host = "127.0.0.1".to_string();
    }

    let answer = peer
        .call(test_op(
            false,
            new_settings(&profile, vec![entry("tls_root_ca", CA)]),
        ))
        .await;

    // The daemon dials carried-file connections itself; whether a database
    // answers on this machine does not matter.
    assert_nothing_planted(&answer.to_string());
    let path = harness.database.transported.lock().expect("transported")[0]
        .profile
        .config
        .carried_file_path(dbflux_core::CarriedFileKind::TlsRootCa)
        .expect("the driver was given the file");
    assert!(!std::path::Path::new(&path).exists(), "{path}");
}

#[tokio::test]
async fn a_driver_failure_is_reported_without_the_credentials() {
    let mut fake = FakeDatabase::new();
    fake.refuse_own_connects = true;
    fake.refusals_echo_the_login = true;
    let harness = Harness::start_with(
        fake,
        ProfileSetup {
            with_profile_store: true,
            unlocked_store: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let settings = new_settings(&postgres(), vec![entry("password", NEW_PASSWORD)]);
    let before = written(&harness).await;

    let answer = peer.call(test_op(false, settings)).await;

    assert_eq!(answer["code"], "connect_failed", "{answer}");
    assert!(
        answer.to_string().contains("the database said no"),
        "{answer}"
    );
    assert_eq!(written(&harness).await, before);
    let rows = test_rows(&harness).await;
    assert!(rows[0].contains("connect_failed"), "{rows:?}");
    assert_nothing_planted(&format!("{answer} {:?}", harness.audit_rows().await));
}

/// A daemon whose driver refuses every login and repeats it.
async fn echoing() -> Harness {
    let mut fake = FakeDatabase::new();
    fake.refuse_own_connects = true;
    fake.refusals_echo_the_login = true;
    Harness::start_with(
        fake,
        ProfileSetup {
            with_profile_store: true,
            unlocked_store: true,
            ..ProfileSetup::default()
        },
    )
    .await
}

async fn refusal_for(harness: &Harness, profile: &ConnectionProfile, password: &str) -> String {
    let mut peer = harness.full_peer().await;
    let settings = new_settings(profile, vec![entry("password", password)]);
    let answer = peer.call(test_op(false, settings)).await;
    assert_eq!(answer["code"], "connect_failed", "{answer}");
    answer["message"].as_str().expect("a message").to_string()
}

#[tokio::test]
async fn a_value_the_settings_show_is_left_in_the_drivers_message() {
    let harness = echoing().await;
    let mut profile = postgres();
    if let DbConfig::Postgres { user, database, .. } = &mut profile.config {
        *user = "said".to_string();
        *database = "orders".to_string();
    }

    for password in ["said", "orders", "example"] {
        let message = refusal_for(&harness, &profile, password).await;
        assert!(
            message.ends_with(&format!("the database said no to Some(\"{password}\")")),
            "{message}"
        );
    }
}

#[tokio::test]
async fn a_very_short_value_is_replaced_only_where_it_stands_alone() {
    let harness = echoing().await;

    let message = refusal_for(&harness, &postgres(), "ai").await;

    assert!(
        message.ends_with("the database said no to Some(\"***\")"),
        "{message}"
    );
    let message = refusal_for(&harness, &postgres(), "at").await;
    assert!(message.contains("the database said no"), "{message}");
}

#[tokio::test]
async fn a_new_connection_keeps_the_size_limit_of_a_copy() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let huge = "x".repeat(crate::store::MAX_SECRET_BYTES + 1);
    let settings = new_settings(&postgres(), vec![entry("password", &huge)]);

    let answer = peer.call(test_op(false, settings)).await;

    assert_eq!(answer["code"], "invalid_profile", "{}", answer["code"]);
    assert!(logins(&harness).is_empty());
}

#[tokio::test]
async fn strict_mode_refuses_a_driver_without_verified_tls() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            mongodb: true,
            with_profile_store: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let profile = ConnectionProfile::new("docs", DbConfig::default_mongodb());

    let answer = peer
        .call(test_op(false, new_settings(&profile, Vec::new())))
        .await;

    assert_eq!(answer["code"], "driver_unavailable", "{answer}");
    assert_eq!(harness.database.own_connects.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_locked_store_refuses_only_the_test_that_needs_a_stored_credential() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            with_profile_store: true,
            via_store: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    harness.initialize_store();
    super::profile_edit::put(&harness, &harness.profile_id, |_| {}).await;
    let mut peer = harness.full_peer().await;
    let settings = unchanged(&read(&mut peer, &harness.profile_id).await);

    let refused = peer.call(test_op(true, settings.clone())).await;
    assert_eq!(refused["code"], "secrets_locked", "{refused}");
    assert!(logins(&harness).is_empty());

    let mut typed = settings;
    typed["secrets"] = json!([entry("password", NEW_PASSWORD)]);
    let answer = peer.call(test_op(true, typed)).await;
    assert_eq!(answer["type"], "profile_tested", "{answer}");

    let answer = peer
        .call(test_op(
            false,
            new_settings(&postgres(), vec![entry("password", NEW_PASSWORD)]),
        ))
        .await;
    assert_eq!(answer["type"], "profile_tested", "{answer}");
    assert_eq!(logins(&harness).len(), 2);
}

#[tokio::test]
async fn a_locked_store_needs_the_bastion_password_only_when_it_was_not_typed() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            with_profile_store: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    harness.initialize_store();
    let mut profile = tunnelled();
    // A closed loopback port: the dial is refused at once.
    profile.config.assign_ssh_tunnel(
        Some(dbflux_core::SshTunnelConfig {
            host: "127.0.0.1".to_string(),
            port: 1,
            user: "ops".to_string(),
            auth_method: dbflux_core::SshAuthMethod::Password,
            ssh_config_host: None,
        }),
        None,
    );
    profile.id = harness.profile_id.parse().expect("a uuid");
    super::profile_edit::put(&harness, &harness.profile_id, |saved| *saved = profile).await;
    let mut peer = harness.full_peer().await;
    let settings = unchanged(&read(&mut peer, &harness.profile_id).await);

    let refused = peer.call(test_op(true, settings.clone())).await;
    assert_eq!(refused["code"], "secrets_locked", "{refused}");

    let mut typed = settings;
    typed["secrets"] = json!([entry("ssh_secret", TUNNEL_PASSWORD)]);
    let dialled = peer.call(test_op(true, typed)).await;
    assert_eq!(dialled["code"], "connect_failed", "{dialled}");
    assert_nothing_planted(&format!("{dialled} {:?}", harness.audit_rows().await));
}

/// A daemon whose driver connects only once the returned sender says so.
async fn gated() -> (Harness, std::sync::mpsc::Sender<()>) {
    let (release, gate) = std::sync::mpsc::channel();
    let mut fake = FakeDatabase::new();
    fake.own_connect_gate = Some(std::sync::Mutex::new(gate));
    let harness = Harness::start_with(
        fake,
        ProfileSetup {
            with_profile_store: true,
            unlocked_store: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    (harness, release)
}

async fn wait_for_connects(harness: &Harness, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while harness.database.own_connects.load(Ordering::SeqCst) < count {
        assert!(Instant::now() < deadline, "the driver was never asked");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn wait_for_a_row(harness: &Harness) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(row) = test_rows(harness).await.pop() {
            return row;
        }
        assert!(Instant::now() < deadline, "the test was never audited");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn a_cancel_ends_a_test_that_is_connecting() {
    let (harness, release) = gated().await;
    let mut peer = harness.full_peer().await;
    let waiting = peer
        .send(test_op(false, new_settings(&postgres(), Vec::new())))
        .await;
    wait_for_connects(&harness, 1).await;

    let cancelled = peer
        .call(json!({"op": "cancel_profile_test", "test_id": "t-1"}))
        .await;

    assert_eq!(cancelled["type"], "profile_test_cancelled", "{cancelled}");
    let answer = peer.answer(waiting).await;
    assert_eq!(answer["code"], "connect_failed", "{answer}");
    assert!(answer.to_string().contains("cancelled"), "{answer}");
    assert!(harness.server.sessions.lock().expect("sessions").is_empty());
    release.send(()).ok();
}

#[tokio::test]
async fn a_dropped_link_ends_a_test_that_is_connecting_and_it_is_audited() {
    let (harness, release) = gated().await;
    let mut peer = harness.full_peer().await;
    peer.send(test_op(false, new_settings(&postgres(), Vec::new())))
        .await;
    wait_for_connects(&harness, 1).await;

    drop(peer);

    let row = wait_for_a_row(&harness).await;
    assert!(row.contains("connect_failed"), "{row}");
    assert!(harness.server.sessions.lock().expect("sessions").is_empty());
    release.send(()).ok();
}

#[tokio::test]
async fn a_cancel_of_no_running_test_is_refused() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;

    let answer = peer
        .call(json!({"op": "cancel_profile_test", "test_id": "t-1"}))
        .await;

    assert_eq!(answer["code"], "session_not_found", "{answer}");
}

#[tokio::test]
async fn running_tests_count_against_the_session_allowance() {
    let (harness, release) = gated().await;
    let mut peer = harness.full_peer().await;
    for _ in 0..crate::operator::MAX_SESSIONS_PER_CONNECTION {
        peer.open_session(&harness.profile_id).await;
    }

    let answer = peer
        .call(test_op(false, new_settings(&postgres(), Vec::new())))
        .await;

    assert_eq!(answer["code"], "too_many_sessions", "{answer}");
    drop(release);
}

#[tokio::test]
async fn a_connection_that_did_not_declare_the_capability_cannot_test_or_list() {
    let harness = machine().await;
    let mut peer = harness.peer(&["sessions", "profile_edit"]).await;

    for op in [
        test_op(false, new_settings(&postgres(), Vec::new())),
        json!({"op": "cancel_profile_test", "test_id": "t-1"}),
        json!({"op": "list_drivers"}),
    ] {
        let answer = peer.call(op).await;
        assert_eq!(answer["code"], "not_supported", "{answer}");
    }
}

async fn served(setup: ProfileSetup) -> Vec<String> {
    let harness = Harness::start_with(FakeDatabase::new(), setup).await;
    let mut peer = harness.full_peer().await;
    let answer = peer.call(json!({"op": "list_drivers"})).await;
    assert_eq!(answer["type"], "drivers", "{answer}");
    answer["drivers"]
        .as_array()
        .expect("drivers")
        .iter()
        .map(|driver| {
            assert!(driver["metadata"].is_object(), "{driver}");
            driver["id"].as_str().expect("an id").to_string()
        })
        .collect()
}

#[tokio::test]
async fn strict_mode_leaves_out_a_driver_it_refuses() {
    let setup = |egress_mode| ProfileSetup {
        real_drivers: true,
        egress_mode,
        ..ProfileSetup::default()
    };

    let strict = served(setup(dbflux_core::DaemonEgressMode::Strict)).await;
    let relaxed = served(setup(dbflux_core::DaemonEgressMode::Relaxed)).await;

    assert_eq!(strict, ["postgres"]);
    assert_eq!(relaxed, ["mongodb", "postgres"]);
}

#[test]
fn what_is_staged_is_read_and_never_reaches_the_file() {
    let directory = tempfile::tempdir().expect("a directory");
    let path = directory.path().join("store.bin");
    let passphrase = Passphrase::new(b"a passphrase for the staging test".to_vec());
    Store::init(
        &path,
        &passphrase,
        &crate::store::Argon2Params::new(8, 1, 1),
    )
    .expect("initialize");
    let store = crate::store::SecretStoreHandle::open(&path);

    // Locked: staged values are read all the same.
    let staged = store.stage(
        vec![("password".to_string(), SecretString::from(PASSWORD))],
        None,
    );
    let id = staged.profile_id().to_string();
    assert_eq!(
        store.get(&id, "password").expect("staged").expose_secret(),
        PASSWORD
    );
    assert_eq!(store.status(), crate::store::StoreStatus::Locked);
    assert!(store.get(&id, "ssh_secret").is_err());

    store.unlock(&passphrase).expect("unlock");
    let other = SecretString::from(NEW_PASSWORD);
    store.set("p", "password", &other).expect("set");
    store
        .set_batch("p", &[("ssh_secret", &other)])
        .expect("set a batch");
    store
        .set_batch_removing("p", &[], &["ssh_secret"])
        .expect("remove from a batch");
    store
        .remove_profile(&id)
        .expect("removing it from the file");
    store.unlock(&passphrase).expect("unlock again");

    let names = Store::unlock(&path, &passphrase)
        .expect("open")
        .entry_names()
        .expect("names");
    assert_eq!(names, [("p".to_string(), "password".to_string())]);
    assert!(store.get(&id, "password").is_ok());

    drop(staged);
    assert!(store.get(&id, "password").is_err());
}
