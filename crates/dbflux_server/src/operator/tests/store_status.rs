//! The store's status over the operator protocol, and the hints an unlock
//! refusal carries: frame in, frame out.

use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

use super::harness::{FakeDatabase, Harness, ProfileSetup, STORE_PASSPHRASE};
use crate::store::StoreSecretProvider;

fn now_ms() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("after the epoch")
            .as_millis(),
    )
    .expect("fits")
}

async fn stored() -> Harness {
    Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            via_store: true,
            ..ProfileSetup::default()
        },
    )
    .await
}

fn unlock_op(passphrase: &str) -> Value {
    json!({"op": "unlock_store", "passphrase": passphrase})
}

#[tokio::test]
async fn the_hello_advertises_the_store_status_capability() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let peer = harness.full_peer().await;

    let capabilities = peer.hello["capabilities"].as_array().expect("a list");
    assert!(
        capabilities.contains(&json!("store_status")),
        "{capabilities:?}"
    );
}

#[tokio::test]
async fn a_store_that_was_never_initialized_reports_not_initialized() {
    let harness = stored().await;
    let before = now_ms();
    let mut peer = harness.full_peer().await;

    let answer = peer.call(json!({"op": "store_status"})).await;

    assert_eq!(answer["type"], "store_status", "{answer}");
    assert_eq!(answer["state"], "not_initialized", "{answer}");
    assert_eq!(answer["unavailable_profiles"], 1, "{answer}");
    assert_eq!(answer["agent_calls_refused"], 0, "{answer}");
    let started = answer["started_at_epoch_ms"]
        .as_i64()
        .expect("a start time");
    assert!(
        started <= before + 1_000 && started > before - 60_000,
        "{started} vs {before}"
    );
}

#[tokio::test]
async fn a_locked_store_counts_the_profiles_it_makes_unavailable_and_unlocking_clears_them() {
    let harness = stored().await;
    harness.initialize_store();
    let mut peer = harness.full_peer().await;

    let locked = peer.call(json!({"op": "store_status"})).await;
    assert_eq!(locked["state"], "locked", "{locked}");
    assert_eq!(locked["unavailable_profiles"], 1, "{locked}");

    let unlocked = peer
        .call(unlock_op(&String::from_utf8_lossy(STORE_PASSPHRASE)))
        .await;
    assert_eq!(unlocked["type"], "store_unlocked", "{unlocked}");

    let after = peer.call(json!({"op": "store_status"})).await;
    assert_eq!(after["state"], "unlocked", "{after}");
    assert_eq!(after["unavailable_profiles"], 0, "{after}");
}

#[tokio::test]
async fn a_profile_that_needs_no_store_is_never_counted_as_unavailable() {
    let harness = Harness::start(FakeDatabase::new()).await;
    harness.initialize_store();
    let mut peer = harness.full_peer().await;

    let answer = peer.call(json!({"op": "store_status"})).await;

    assert_eq!(answer["state"], "locked", "{answer}");
    assert_eq!(answer["unavailable_profiles"], 0, "{answer}");
}

#[tokio::test]
async fn a_refusal_of_the_agent_socket_provider_is_counted_and_the_operators_is_not() {
    use dbflux_core::DynSecretProvider as _;

    let harness = stored().await;
    harness.initialize_store();
    let mut peer = harness.full_peer().await;
    let store = harness.server.store.clone();

    let agent_side = StoreSecretProvider::new(store.clone());
    for _ in 0..2 {
        let refusal = agent_side
            .get_secret("11111111-1111-1111-1111-111111111111/password", None)
            .await
            .expect_err("the store is locked");
        assert!(refusal.to_string().contains("secrets_locked"), "{refusal}");
    }
    let operator_side = StoreSecretProvider::observing_lock(
        store,
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
    );
    operator_side
        .get_secret("11111111-1111-1111-1111-111111111111/password", None)
        .await
        .expect_err("the store is locked");

    let answer = peer.call(json!({"op": "store_status"})).await;
    assert_eq!(
        answer["agent_calls_refused"], 2,
        "only what the agent socket's provider refused: {answer}"
    );
    assert!(
        answer.to_string().find("actor").is_none(),
        "a count names nobody: {answer}"
    );
}

#[tokio::test]
async fn a_client_that_did_not_declare_the_capability_is_refused_the_operation() {
    let harness = stored().await;
    let mut peer = harness
        .peer(&["sessions", "copy_profile", "approvals", "audit", "unlock"])
        .await;

    let answer = peer.call(json!({"op": "store_status"})).await;

    assert_eq!(answer["type"], "error", "{answer}");
    assert_eq!(answer["code"], "not_supported", "{answer}");
}

#[tokio::test]
async fn wrong_passphrases_report_the_attempts_left_and_then_the_wait() {
    let harness = stored().await;
    harness.initialize_store();
    let mut peer = harness.full_peer().await;

    for expected_left in [2, 1] {
        let answer = peer.call(unlock_op("not the passphrase")).await;
        assert_eq!(answer["type"], "unlock_refused", "{answer}");
        assert_eq!(answer["code"], "wrong_passphrase", "{answer}");
        assert_eq!(answer["attempts_left"], expected_left, "{answer}");
        assert_eq!(answer["retry_after_ms"], 0, "{answer}");
    }

    // The third wrong passphrase uses the last free attempt: the wait starts.
    let answer = peer.call(unlock_op("not the passphrase")).await;
    assert_eq!(answer["code"], "wrong_passphrase", "{answer}");
    assert_eq!(answer["attempts_left"], 0, "{answer}");
    let wait = answer["retry_after_ms"].as_u64().expect("a wait");
    assert!((1..=2_000).contains(&wait), "{answer}");

    // An attempt inside the wait is not even checked, and says how long is left.
    let answer = peer
        .call(unlock_op(&String::from_utf8_lossy(STORE_PASSPHRASE)))
        .await;
    assert_eq!(answer["type"], "unlock_refused", "{answer}");
    assert_eq!(answer["code"], "unlock_throttled", "{answer}");
    assert_eq!(answer["attempts_left"], 0, "{answer}");
    assert!(
        answer["retry_after_ms"].as_u64().expect("a wait") > 0,
        "{answer}"
    );
}

#[tokio::test]
async fn a_client_without_the_capability_sees_the_unlock_refusals_it_always_saw() {
    let harness = stored().await;
    harness.initialize_store();
    let mut peer = harness
        .peer(&["sessions", "copy_profile", "approvals", "audit", "unlock"])
        .await;

    let answer = peer.call(unlock_op("not the passphrase")).await;

    assert_eq!(answer["type"], "error", "{answer}");
    assert_eq!(answer["code"], "wrong_passphrase", "{answer}");
    assert!(answer.get("attempts_left").is_none(), "{answer}");
    assert!(answer.get("retry_after_ms").is_none(), "{answer}");
}

#[tokio::test]
async fn a_missing_store_refuses_the_unlock_as_it_always_did() {
    let harness = stored().await;
    let mut peer = harness.full_peer().await;

    let answer = peer.call(unlock_op("anything")).await;

    assert_eq!(answer["type"], "error", "{answer}");
    assert_eq!(answer["code"], "store_not_initialized", "{answer}");
}

#[tokio::test]
async fn a_proxied_profile_is_counted_while_the_store_is_locked_and_not_once_it_is_open() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            via_proxy: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    harness.initialize_store();
    let mut peer = harness.full_peer().await;

    let locked = peer.call(json!({"op": "store_status"})).await;
    assert_eq!(locked["state"], "locked", "{locked}");
    assert_eq!(
        locked["unavailable_profiles"], 1,
        "a saved proxy's credentials live in the store: {locked}"
    );

    let unlocked = peer
        .call(unlock_op(&String::from_utf8_lossy(STORE_PASSPHRASE)))
        .await;
    assert_eq!(unlocked["type"], "store_unlocked", "{unlocked}");
    let after = peer.call(json!({"op": "store_status"})).await;
    assert_eq!(after["unavailable_profiles"], 0, "{after}");
}

#[test]
fn a_profile_that_keeps_only_a_carried_file_in_the_store_waits_for_the_store() {
    use dbflux_core::{CarriedFileKind, ConnectionProfile, DbConfig};
    use dbflux_ipc::daemon_socket::{OperatorSecret, SecretValue};

    use crate::operator::copy::normalize_copied_profile;
    use crate::operator::store_status::needs_the_store;

    let secret = |kind: CarriedFileKind| OperatorSecret {
        field: kind.secret_name().to_string(),
        value: SecretValue::new(
            "-----BEGIN CERTIFICATE-----\nMIIBplanted\n-----END CERTIFICATE-----\n",
        ),
    };
    let plain = ConnectionProfile::new("plain", DbConfig::default_postgres());
    assert!(!needs_the_store(&plain));

    let mut profile = ConnectionProfile::new("carried", DbConfig::default_postgres());
    profile.config.set_carried_file_path(
        CarriedFileKind::TlsRootCa,
        Some("/desktop/pki/root".to_string()),
    );
    let normalized =
        normalize_copied_profile(profile, vec![secret(CarriedFileKind::TlsRootCa)], None)
            .expect("the copy is accepted");

    assert!(
        needs_the_store(&normalized.profile),
        "a profile whose CA lives in the store cannot connect while it is locked"
    );
}
