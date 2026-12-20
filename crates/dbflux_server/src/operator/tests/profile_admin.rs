//! Removing a connection from the machine and replacing one of its stored
//! credentials over the operator protocol: every state the dialogs show, every
//! refusal, and that no credential value reaches a log, an audit row, an error
//! or an event.

use std::sync::{Mutex, Once};
use std::time::Duration;

use dbflux_approval::ExecutionPlan;
use dbflux_core::{ConnectionEnvironment, ExecutionClassification, ValueRef};
use secrecy::{ExposeSecret, SecretString};
use serde_json::{Value, json};

use super::harness::{FakeDatabase, Harness, ProfileSetup, STORE_PASSPHRASE};
use crate::operator::{PROXY_SECRET_ENTRY, SSH_SECRET_ENTRY};
use crate::store::STORE_PROVIDER_ID;

const OLD_PASSWORD: &str = "old-db-password-3f9a";
const NEW_PASSWORD: &str = "new-db-password-3f9a";
const OLD_TUNNEL_PASSWORD: &str = "old-tunnel-password-3f9a";
const NEW_TUNNEL_PASSWORD: &str = "new-tunnel-password-3f9a";
const NEW_PASSPHRASE: &str = "new-key-passphrase-3f9a";
const CERTIFICATE: &str =
    "-----BEGIN CERTIFICATE-----\nMIIDdzCCAl+planted3f9a\n-----END CERTIFICATE-----";
const TLS_KEY: &str =
    "-----BEGIN PRIVATE KEY-----\nMIIEvgIBADANplanted3f9a\n-----END PRIVATE KEY-----";
const OPENSSH_KEY: &str = "-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC1rZXktplanted3f9a\n-----END OPENSSH PRIVATE KEY-----";

static RECORDS: Mutex<Vec<String>> = Mutex::new(Vec::new());

struct CapturingLogger;

impl log::Log for CapturingLogger {
    fn enabled(&self, _metadata: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        if let Ok(mut records) = RECORDS.lock() {
            records.push(format!("{} {}", record.target(), record.args()));
        }
    }

    fn flush(&self) {}
}

static LOGGER: CapturingLogger = CapturingLogger;
static INSTALL: Once = Once::new();

/// Records every log line of this test process. Run with `cargo nextest`,
/// which gives each test a process of its own, as the repository's runner
/// does.
fn capture_logs() {
    INSTALL.call_once(|| {
        log::set_logger(&LOGGER).expect("no other test installs a logger");
        log::set_max_level(log::LevelFilter::Trace);
    });
}

fn setup(environment: Option<ConnectionEnvironment>) -> ProfileSetup {
    ProfileSetup {
        name: Some("shop-eu"),
        environment,
        with_profile_store: true,
        unlocked_store: true,
        via_store: true,
        with_tunnel: true,
        event_poll: Some(Duration::from_millis(20)),
        ..ProfileSetup::default()
    }
}

/// A server whose one profile is persisted in the daemon's database and whose
/// store holds the database password and the tunnel password.
async fn start(environment: Option<ConnectionEnvironment>) -> Harness {
    start_with(setup(environment)).await
}

async fn start_with(setup: ProfileSetup) -> Harness {
    let harness = Harness::start_with(FakeDatabase::new(), setup).await;
    persist_profile(&harness).await;
    let store = &harness.server.store;
    if store.status() == crate::store::StoreStatus::Unlocked {
        store
            .set(
                &harness.profile_id,
                "password",
                &SecretString::from(OLD_PASSWORD),
            )
            .expect("keep the password");
        store
            .set(
                &harness.profile_id,
                SSH_SECRET_ENTRY,
                &SecretString::from(OLD_TUNNEL_PASSWORD),
            )
            .expect("keep the tunnel password");
    }
    harness
}

async fn persist_profile(harness: &Harness) {
    let manager = harness.server.state.profile_manager.read().await;
    let profile = manager
        .profiles
        .first()
        .expect("the harness profile")
        .clone();
    let path = harness
        .server
        .state
        .profile_store_path
        .clone()
        .expect("a profile database");
    dbflux_app::config_loader::save_profile_at(&path, &profile).expect("persist the profile");
}

fn profile_row_exists(harness: &Harness) -> bool {
    let path = harness
        .server
        .state
        .profile_store_path
        .clone()
        .expect("a profile database");
    dbflux_storage::repositories::connection_profiles::ConnectionProfileRepository::open_at(&path)
        .expect("open the profile database")
        .get(&harness.profile_id)
        .expect("read the profile row")
        .is_some()
}

fn stored(harness: &Harness, name: &str) -> Option<String> {
    harness
        .server
        .store
        .get(&harness.profile_id, name)
        .ok()
        .map(|secret| secret.expose_secret().to_string())
}

async fn queue_pending(harness: &Harness, tool: &str, actor: &str) -> String {
    let plan = ExecutionPlan {
        connection_id: harness.profile_id.clone(),
        actor_id: actor.to_string(),
        tool_id: tool.to_string(),
        classification: ExecutionClassification::Write,
        payload: json!({"table": "orders"}),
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

async fn bind_agents(harness: &Harness) {
    let mut runtime = harness.server.state.runtime.write().await;
    runtime
        .upsert_trusted_client_mut(dbflux_mcp::TrustedClientDto {
            id: "dbflux-agent-claude".to_string(),
            name: "Claude".to_string(),
            issuer: None,
            active: true,
        })
        .expect("client");
    runtime
        .upsert_policy_mut(dbflux_mcp::ToolPolicyDto {
            id: "ask-before-write".to_string(),
            allowed_tools: vec!["update_records".to_string()],
            allowed_classes: Vec::new(),
            approval_classes: vec!["write".to_string()],
        })
        .expect("policy");
    runtime
        .save_connection_policy_assignment_mut(
            serde_json::from_value(json!({
                "connection_id": harness.profile_id,
                "assignments": [{
                    "actor_id": "dbflux-agent-claude",
                    "scope": {"connection_id": harness.profile_id},
                    "role_ids": [],
                    "policy_ids": ["ask-before-write"],
                }],
            }))
            .expect("an assignment"),
        )
        .expect("assignment");
}

async fn assignments_of(harness: &Harness) -> usize {
    harness
        .server
        .state
        .runtime
        .read()
        .await
        .policy_assignments_for_engine()
        .len()
}

async fn unlocked(peer: &mut super::harness::Peer) {
    let answer = peer
        .call(json!({
            "op": "unlock_store",
            "passphrase": String::from_utf8_lossy(STORE_PASSPHRASE),
        }))
        .await;
    assert_eq!(answer["type"], "store_unlocked", "{answer}");
}

fn remove(profile_id: &str) -> Value {
    json!({"op": "remove_profile", "profile_id": profile_id})
}

fn replace(profile_id: &str, kind: &str, value: &str) -> Value {
    json!({"op": "replace_secret", "profile_id": profile_id, "kind": kind, "value": value})
}

fn block_audit_of(harness: &Harness, action: &str) {
    dbflux_storage::test_support::execute_batch_at(
        &harness.audit_path(),
        &format!(
            "CREATE TRIGGER block_row BEFORE INSERT ON aud_audit_events \
             WHEN NEW.action = '{action}' AND NEW.outcome = 'success' \
             BEGIN SELECT RAISE(ABORT, 'the audit table refuses this row'); END;"
        ),
    )
    .expect("block the audit rows");
}

async fn set_profile(harness: &Harness, change: impl FnOnce(&mut dbflux_core::ConnectionProfile)) {
    let mut manager = harness.server.state.profile_manager.write().await;
    let profile = manager.profiles.first_mut().expect("the harness profile");
    change(profile);
}

fn store_reference(entry: &str, profile_id: &str) -> ValueRef {
    ValueRef::Secret {
        provider: STORE_PROVIDER_ID.to_string(),
        locator: format!("{profile_id}/{entry}"),
        json_key: None,
    }
}

// ---------------------------------------------------------------------------
// profile_impact
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_impact_lists_what_a_removal_would_touch() {
    let harness = start(None).await;
    bind_agents(&harness).await;
    let first = queue_pending(&harness, "update_records", "dbflux-agent-claude").await;
    queue_pending(&harness, "alter_table", "dbflux-agent-cursor").await;
    let mut peer = harness.full_peer().await;
    peer.open_session(&harness.profile_id).await;

    let answer = peer
        .call(json!({"op": "profile_impact", "profile_id": harness.profile_id}))
        .await;

    assert_eq!(answer["type"], "profile_impact", "{answer}");
    let impact = &answer["impact"];
    assert_eq!(impact["name"], "shop-eu");
    assert_eq!(impact["requires_typed_confirmation"], false);
    assert!(impact["confirmation"].is_null(), "{impact}");
    assert_eq!(
        impact["pending_approvals"].as_array().expect("list").len(),
        2
    );
    assert!(
        impact["pending_approvals"]
            .as_array()
            .expect("list")
            .iter()
            .any(|pending| pending["pending_id"] == first.as_str()),
        "{impact}"
    );
    assert_eq!(
        impact["bound_agents"],
        json!([{
            "actor_id": "dbflux-agent-claude",
            "label": "Claude",
            "role_ids": [],
            "policy_ids": ["ask-before-write"],
            "asks_approval": true,
        }])
    );
    let kinds: Vec<&Value> = impact["secrets"]
        .as_array()
        .expect("slots")
        .iter()
        .map(|slot| &slot["kind"])
        .collect();
    assert_eq!(
        kinds,
        vec!["database_password", "tunnel_password"],
        "{impact}"
    );
    assert_eq!(impact["secrets"][0]["stored"], true);
    assert_eq!(impact["secrets"][1]["detail"], "ops@127.0.0.1");
    assert_eq!(impact["tunnel_host"], "127.0.0.1");
    assert_eq!(impact["open_sessions"], 1);
    assert!(
        !answer.to_string().contains(OLD_PASSWORD),
        "no stored value in the impact: {answer}"
    );
}

#[tokio::test]
async fn the_impact_of_a_production_connection_carries_the_challenge() {
    let harness = start(Some(ConnectionEnvironment::Production)).await;
    let mut peer = harness.full_peer().await;

    let answer = peer
        .call(json!({"op": "profile_impact", "profile_id": harness.profile_id}))
        .await;

    let impact = &answer["impact"];
    assert_eq!(impact["requires_typed_confirmation"], true, "{answer}");
    assert_eq!(impact["confirmation"]["phrase"], "shop-eu", "{answer}");
    assert_eq!(
        impact["confirmation"]["reasons"],
        json!(["production_removal"])
    );
    assert!(
        impact["confirmation"]["token"]
            .as_str()
            .is_some_and(|token| !token.is_empty())
    );
}

#[tokio::test]
async fn the_impact_says_nothing_is_known_about_stored_values_while_the_store_is_locked() {
    let harness = start_with(ProfileSetup {
        unlocked_store: false,
        ..setup(None)
    })
    .await;
    harness.initialize_store();
    let mut peer = harness.full_peer().await;

    let answer = peer
        .call(json!({"op": "profile_impact", "profile_id": harness.profile_id}))
        .await;

    assert_eq!(answer["type"], "profile_impact", "{answer}");
    assert!(
        answer["impact"]["secrets"][0]["stored"].is_null(),
        "{answer}"
    );
}

#[tokio::test]
async fn the_admin_operations_need_the_capability_in_the_hello() {
    let harness = start(None).await;
    let mut peer = harness.peer(&["sessions"]).await;

    for operation in [
        json!({"op": "profile_impact", "profile_id": harness.profile_id}),
        remove(&harness.profile_id),
        replace(&harness.profile_id, "database_password", NEW_PASSWORD),
    ] {
        let answer = peer.call(operation).await;
        assert_eq!(answer["type"], "error", "{answer}");
        assert_eq!(answer["code"], "not_supported", "{answer}");
    }
    assert!(profile_row_exists(&harness));
    assert_eq!(stored(&harness, "password").as_deref(), Some(OLD_PASSWORD));
}

#[tokio::test]
async fn an_unknown_profile_is_refused_by_every_admin_operation() {
    let harness = start(None).await;
    let mut peer = harness.full_peer().await;
    let unknown = uuid::Uuid::new_v4().to_string();

    for operation in [
        json!({"op": "profile_impact", "profile_id": unknown}),
        remove(&unknown),
        replace(&unknown, "database_password", NEW_PASSWORD),
    ] {
        let answer = peer.call(operation).await;
        assert_eq!(answer["code"], "unknown_profile", "{answer}");
    }
}

// ---------------------------------------------------------------------------
// remove_profile
// ---------------------------------------------------------------------------

#[tokio::test]
async fn removing_a_connection_deletes_it_its_stored_values_and_closes_its_sessions() {
    let harness = start(None).await;
    bind_agents(&harness).await;
    let mut peer = harness.full_peer().await;
    let mut watcher = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.call(remove(&harness.profile_id)).await;

    assert_eq!(answer["type"], "profile_removed", "{answer}");
    assert_eq!(answer["profile_id"], harness.profile_id.as_str());
    assert_eq!(answer["agents_bound"], 1, "{answer}");
    assert!(answer.get("warning").is_none(), "{answer}");

    let listed = peer.call(json!({"op": "list_profiles"})).await;
    assert_eq!(listed["profiles"], json!([]), "{listed}");
    assert!(!profile_row_exists(&harness), "the profile row is deleted");
    assert_eq!(stored(&harness, "password"), None, "the password is gone");
    assert_eq!(stored(&harness, SSH_SECRET_ENTRY), None);
    let after = peer.execute(&session, "SELECT 1").await;
    assert_eq!(
        after["code"], "session_not_found",
        "the connection's sessions are closed: {after}"
    );
    assert_eq!(
        assignments_of(&harness).await,
        1,
        "the policy is reported, never edited"
    );

    let event = watcher.next_event().await;
    assert_eq!(event["event"], "profile_removed", "{event}");
    assert_eq!(event["profile_id"], harness.profile_id.as_str());
}

#[tokio::test]
async fn a_removal_is_audited_with_the_operator_and_without_any_value() {
    let harness = start(None).await;
    let mut peer = harness.full_peer().await;

    peer.call(remove(&harness.profile_id)).await;

    let rows = harness.audit_rows().await;
    let row = rows
        .iter()
        .find(|row| {
            row.action.as_deref() == Some("operator_remove_profile")
                && row.outcome.as_deref() == Some("success")
        })
        .expect("the removal left a row");
    assert_eq!(row.actor_id, "operator-uid-4242");
    assert_eq!(row.object_id.as_deref(), Some(harness.profile_id.as_str()));
    let text = format!("{row:?}");
    for value in [OLD_PASSWORD, OLD_TUNNEL_PASSWORD] {
        assert!(!text.contains(value), "{text}");
    }
}

#[tokio::test]
async fn a_removal_is_refused_while_approvals_are_pending_and_lists_them() {
    let harness = start(None).await;
    let first = queue_pending(&harness, "update_records", "dbflux-agent-claude").await;
    let second = queue_pending(&harness, "alter_table", "dbflux-agent-cursor").await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.call(remove(&harness.profile_id)).await;

    assert_eq!(answer["type"], "removal_refused", "{answer}");
    assert_eq!(answer["code"], "approvals_pending", "{answer}");
    let ids: Vec<&str> = answer["pending"]
        .as_array()
        .expect("the pending calls")
        .iter()
        .filter_map(|pending| pending["pending_id"].as_str())
        .collect();
    assert!(
        ids.contains(&first.as_str()) && ids.contains(&second.as_str()),
        "{answer}"
    );
    assert!(profile_row_exists(&harness), "nothing was removed");
    assert_eq!(stored(&harness, "password").as_deref(), Some(OLD_PASSWORD));
    let alive = peer
        .call(json!({"op": "cancel_statement", "session_id": session}))
        .await;
    assert_eq!(
        alive["type"], "statement_cancelled",
        "the session stays open: {alive}"
    );

    // The refusal is audited, and a decided execution no longer blocks.
    for pending_id in [first, second] {
        let decided = peer
            .call(json!({"op": "reject_execution", "pending_id": pending_id, "reason": "no"}))
            .await;
        assert_ne!(decided["type"], "error", "{decided}");
    }
    let removed = peer.call(remove(&harness.profile_id)).await;
    assert_eq!(removed["type"], "profile_removed", "{removed}");
}

#[tokio::test]
async fn a_locked_store_refuses_the_removal_of_a_connection_that_holds_stored_values() {
    let harness = start_with(ProfileSetup {
        unlocked_store: false,
        ..setup(None)
    })
    .await;
    harness.initialize_store();
    let mut peer = harness.full_peer().await;

    let answer = peer.call(remove(&harness.profile_id)).await;

    assert_eq!(answer["type"], "error", "{answer}");
    assert_eq!(answer["code"], "secrets_locked", "{answer}");
    assert!(profile_row_exists(&harness), "nothing was removed");

    unlocked(&mut peer).await;
    let again = peer.call(remove(&harness.profile_id)).await;
    assert_eq!(again["type"], "profile_removed", "{again}");
}

#[tokio::test]
async fn a_connection_with_nothing_stored_is_removed_while_the_store_is_locked() {
    let harness = start_with(ProfileSetup {
        unlocked_store: false,
        via_store: false,
        with_tunnel: false,
        ..setup(None)
    })
    .await;
    harness.initialize_store();
    let mut peer = harness.full_peer().await;

    let answer = peer.call(remove(&harness.profile_id)).await;

    assert_eq!(answer["type"], "profile_removed", "{answer}");
    assert!(!profile_row_exists(&harness));
}

#[tokio::test]
async fn a_removal_whose_audit_row_cannot_be_written_applies_nothing() {
    let harness = start(None).await;
    block_audit_of(&harness, "operator_remove_profile");
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.call(remove(&harness.profile_id)).await;

    assert_eq!(answer["type"], "error", "{answer}");
    assert_eq!(answer["code"], "audit_unavailable", "{answer}");
    assert!(profile_row_exists(&harness), "the row stays");
    assert_eq!(stored(&harness, "password").as_deref(), Some(OLD_PASSWORD));
    let listed = peer.call(json!({"op": "list_profiles"})).await;
    assert_eq!(listed["profiles"].as_array().expect("profiles").len(), 1);
    let alive = peer
        .call(json!({"op": "cancel_statement", "session_id": session}))
        .await;
    assert_eq!(alive["type"], "statement_cancelled", "{alive}");
}

#[tokio::test]
async fn a_production_removal_needs_the_connections_name_typed() {
    let harness = start(Some(ConnectionEnvironment::Production)).await;
    let mut peer = harness.full_peer().await;

    let asked = peer.call(remove(&harness.profile_id)).await;
    assert_eq!(asked["code"], "confirmation_required", "{asked}");
    assert_eq!(asked["confirmation"]["phrase"], "shop-eu", "{asked}");
    assert!(profile_row_exists(&harness), "nothing was removed");

    let token = asked["confirmation"]["token"].as_str().expect("token");
    let mut confirmed = remove(&harness.profile_id);
    confirmed["confirmation"] = json!({"token": token, "phrase": "shop-eu"});
    let answer = peer.call(confirmed).await;

    assert_eq!(answer["type"], "profile_removed", "{answer}");
    assert!(!profile_row_exists(&harness));
}

#[tokio::test]
async fn a_wrong_phrase_spends_the_token_and_the_next_challenge_is_fresh() {
    let harness = start(Some(ConnectionEnvironment::Production)).await;
    let mut peer = harness.full_peer().await;
    let asked = peer.call(remove(&harness.profile_id)).await;
    let token = asked["confirmation"]["token"]
        .as_str()
        .expect("token")
        .to_string();

    let mut wrong = remove(&harness.profile_id);
    wrong["confirmation"] = json!({"token": token, "phrase": "shop-us"});
    let refused = peer.call(wrong).await;
    assert_eq!(refused["code"], "confirmation_refused", "{refused}");
    let fresh = refused["confirmation"]["token"]
        .as_str()
        .expect("a fresh challenge");
    assert_ne!(fresh, token);
    assert!(profile_row_exists(&harness), "nothing was removed");

    // The spent token does not work, even with the right phrase.
    let mut replay = remove(&harness.profile_id);
    replay["confirmation"] = json!({"token": token, "phrase": "shop-eu"});
    let replayed = peer.call(replay).await;
    assert_eq!(replayed["code"], "confirmation_refused", "{replayed}");
    assert!(profile_row_exists(&harness));

    let mut right = remove(&harness.profile_id);
    right["confirmation"] =
        json!({"token": replayed["confirmation"]["token"], "phrase": "shop-eu"});
    let removed = peer.call(right).await;
    assert_eq!(removed["type"], "profile_removed", "{removed}");
}

#[tokio::test]
async fn a_removal_token_is_single_use_and_belongs_to_its_connection() {
    let harness = start(Some(ConnectionEnvironment::Production)).await;
    let mut peer = harness.full_peer().await;
    let mut other = harness.full_peer().await;
    let asked = peer.call(remove(&harness.profile_id)).await;
    let token = asked["confirmation"]["token"]
        .as_str()
        .expect("token")
        .to_string();

    // Another protocol connection cannot use it.
    let mut stolen = remove(&harness.profile_id);
    stolen["confirmation"] = json!({"token": token, "phrase": "shop-eu"});
    let refused = other.call(stolen).await;
    assert_eq!(refused["code"], "confirmation_refused", "{refused}");

    // Using it spent it: the owner's own attempt is refused too.
    let mut confirmed = remove(&harness.profile_id);
    confirmed["confirmation"] = json!({"token": token, "phrase": "shop-eu"});
    let first = peer.call(confirmed.clone()).await;
    assert_eq!(
        first["code"], "confirmation_refused",
        "the token was spent: {first}"
    );
    assert!(profile_row_exists(&harness));
}

#[tokio::test]
async fn an_accepted_confirmation_cannot_be_used_twice() {
    let harness = start(Some(ConnectionEnvironment::Production)).await;
    queue_pending(&harness, "update_records", "dbflux-agent-claude").await;
    let mut peer = harness.full_peer().await;
    let asked = peer.call(remove(&harness.profile_id)).await;
    let token = asked["confirmation"]["token"]
        .as_str()
        .expect("token")
        .to_string();
    let mut confirmed = remove(&harness.profile_id);
    confirmed["confirmation"] = json!({"token": token, "phrase": "shop-eu"});

    let pending = peer.call(confirmed.clone()).await;
    assert_eq!(pending["type"], "removal_refused", "{pending}");
    let replayed = peer.call(confirmed).await;

    assert_eq!(replayed["code"], "confirmation_refused", "{replayed}");
    assert!(profile_row_exists(&harness));
}

#[tokio::test]
async fn an_expired_removal_token_is_refused() {
    let harness = start_with(ProfileSetup {
        confirmation_ttl: Some(Duration::from_millis(30)),
        ..setup(Some(ConnectionEnvironment::Production))
    })
    .await;
    let mut peer = harness.full_peer().await;
    let asked = peer.call(remove(&harness.profile_id)).await;
    let token = asked["confirmation"]["token"]
        .as_str()
        .expect("token")
        .to_string();
    tokio::time::sleep(Duration::from_millis(80)).await;

    let mut late = remove(&harness.profile_id);
    late["confirmation"] = json!({"token": token, "phrase": "shop-eu"});
    let answer = peer.call(late).await;

    assert_eq!(answer["code"], "confirmation_refused", "{answer}");
    assert!(profile_row_exists(&harness));
}

#[tokio::test]
async fn a_client_that_cannot_confirm_never_removes_a_production_connection() {
    let harness = start(Some(ConnectionEnvironment::Production)).await;
    let mut peer = harness.peer(&["sessions", "profile_admin"]).await;

    let asked = peer.call(remove(&harness.profile_id)).await;
    assert_eq!(asked["code"], "confirmation_required", "{asked}");
    assert!(
        asked.get("confirmation").is_none(),
        "no challenge to answer: {asked}"
    );

    let mut forged = remove(&harness.profile_id);
    forged["confirmation"] = json!({"token": "ab".repeat(16), "phrase": "shop-eu"});
    let answer = peer.call(forged).await;
    assert_eq!(answer["code"], "confirmation_refused", "{answer}");
    assert!(profile_row_exists(&harness));
}

#[tokio::test]
async fn other_environments_are_removed_without_a_typed_phrase() {
    for environment in [
        None,
        Some(ConnectionEnvironment::Development),
        Some(ConnectionEnvironment::Staging),
    ] {
        let harness = start(environment).await;
        let mut peer = harness.full_peer().await;

        let answer = peer.call(remove(&harness.profile_id)).await;

        assert_eq!(
            answer["type"], "profile_removed",
            "{environment:?}: {answer}"
        );
    }
}

#[tokio::test]
async fn removing_a_connection_removes_the_saved_proxy_only_it_used() {
    let harness = start_with(ProfileSetup {
        with_tunnel: false,
        via_store: false,
        proxy_row: Some(super::harness::ProxyRow {
            username: Some("svc"),
            password: Some("planted-proxy-secret-3f9a"),
            ..super::harness::ProxyRow::default()
        }),
        ..setup(None)
    })
    .await;
    let proxy_id = harness.server.state.profile_manager.read().await.profiles[0]
        .proxy_profile_id
        .expect("the proxy");
    let path = harness
        .server
        .state
        .profile_store_path
        .clone()
        .expect("path");
    let mut peer = harness.full_peer().await;

    let answer = peer.call(remove(&harness.profile_id)).await;

    assert_eq!(answer["type"], "profile_removed", "{answer}");
    assert!(
        dbflux_app::config_loader::load_proxy_profile_at(&path, proxy_id)
            .expect("read the proxy row")
            .is_none(),
        "the proxy row only this connection used is gone"
    );
    assert_eq!(stored(&harness, PROXY_SECRET_ENTRY), None);
}

// ---------------------------------------------------------------------------
// replace_secret
// ---------------------------------------------------------------------------

#[tokio::test]
async fn replacing_the_database_password_overwrites_it_and_closes_the_sessions() {
    let harness = start(None).await;
    let pending = queue_pending(&harness, "update_records", "dbflux-agent-claude").await;
    let mut peer = harness.full_peer().await;
    let mut watcher = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer
        .call(replace(
            &harness.profile_id,
            "database_password",
            NEW_PASSWORD,
        ))
        .await;

    assert_eq!(answer["type"], "secret_replaced", "{answer}");
    assert_eq!(answer["kind"], "database_password");
    assert_eq!(answer["sessions_closed"], 1, "{answer}");
    assert_eq!(stored(&harness, "password").as_deref(), Some(NEW_PASSWORD));
    assert_eq!(
        stored(&harness, SSH_SECRET_ENTRY).as_deref(),
        Some(OLD_TUNNEL_PASSWORD),
        "only the named kind changes"
    );
    let after = peer.execute(&session, "SELECT 1").await;
    assert_eq!(after["code"], "session_not_found", "{after}");

    // The next session opens and the call waiting for a person is untouched,
    // so it runs with the new value when it is approved.
    let reopened = peer
        .call(json!({"op": "open_session", "profile_id": harness.profile_id}))
        .await;
    assert_eq!(reopened["type"], "session_opened", "{reopened}");
    let waiting = peer.call(json!({"op": "list_pending_approvals"})).await;
    assert_eq!(
        waiting["pending"][0]["pending_id"],
        pending.as_str(),
        "{waiting}"
    );
    assert_eq!(waiting["pending"][0]["status"], "pending");

    let event = watcher.next_event().await;
    assert_eq!(event["event"], "secret_replaced", "{event}");
    assert_eq!(event["kind"], "database_password");
    assert!(!event.to_string().contains(NEW_PASSWORD), "{event}");
}

#[tokio::test]
async fn a_replacement_is_audited_with_the_kind_and_never_the_value() {
    let harness = start(None).await;
    let mut peer = harness.full_peer().await;

    peer.call(replace(
        &harness.profile_id,
        "tunnel_password",
        NEW_TUNNEL_PASSWORD,
    ))
    .await;

    let rows = harness.audit_rows().await;
    let row = rows
        .iter()
        .find(|row| row.action.as_deref() == Some("operator_replace_secret"))
        .expect("the replacement left a row");
    assert_eq!(row.actor_id, "operator-uid-4242");
    let text = format!("{row:?}");
    assert!(text.contains("tunnel_password"), "{text}");
    for value in [OLD_TUNNEL_PASSWORD, NEW_TUNNEL_PASSWORD] {
        assert!(!text.contains(value), "{text}");
    }
    assert_eq!(
        stored(&harness, SSH_SECRET_ENTRY).as_deref(),
        Some(NEW_TUNNEL_PASSWORD)
    );
}

#[tokio::test]
async fn a_locked_store_refuses_a_replacement_and_keeps_the_old_value() {
    let harness = start_with(ProfileSetup {
        unlocked_store: false,
        ..setup(None)
    })
    .await;
    harness.initialize_store();
    let mut peer = harness.full_peer().await;

    let answer = peer
        .call(replace(
            &harness.profile_id,
            "database_password",
            NEW_PASSWORD,
        ))
        .await;

    assert_eq!(answer["type"], "error", "{answer}");
    assert_eq!(answer["code"], "secrets_locked", "{answer}");
    assert!(!answer.to_string().contains(NEW_PASSWORD), "{answer}");

    unlocked(&mut peer).await;
    assert_eq!(
        stored(&harness, "password"),
        None,
        "the refused value was not kept anywhere"
    );
    let again = peer
        .call(replace(
            &harness.profile_id,
            "database_password",
            NEW_PASSWORD,
        ))
        .await;
    assert_eq!(again["type"], "secret_replaced", "{again}");
}

#[tokio::test]
async fn a_replacement_whose_audit_row_cannot_be_written_stores_nothing() {
    let harness = start(None).await;
    block_audit_of(&harness, "operator_replace_secret");
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer
        .call(replace(
            &harness.profile_id,
            "database_password",
            NEW_PASSWORD,
        ))
        .await;

    assert_eq!(answer["code"], "audit_unavailable", "{answer}");
    assert_eq!(stored(&harness, "password").as_deref(), Some(OLD_PASSWORD));
    let alive = peer
        .call(json!({"op": "cancel_statement", "session_id": session}))
        .await;
    assert_eq!(
        alive["type"], "statement_cancelled",
        "the session stays open: {alive}"
    );
}

#[tokio::test]
async fn only_the_kinds_the_connection_carries_can_be_replaced() {
    let harness = start(None).await;
    let mut peer = harness.full_peer().await;

    for (kind, value) in [
        ("proxy_password", "value-3f9a"),
        ("tunnel_private_key", OPENSSH_KEY),
    ] {
        let answer = peer.call(replace(&harness.profile_id, kind, value)).await;
        assert_eq!(answer["code"], "secret_not_carried", "{kind}: {answer}");
    }
    let certificate = peer
        .call(json!({
            "op": "replace_secret",
            "profile_id": harness.profile_id,
            "kind": "tls_client_certificate",
            "value": CERTIFICATE,
            "second_value": TLS_KEY,
        }))
        .await;
    assert_eq!(certificate["code"], "secret_not_carried", "{certificate}");
    assert_eq!(stored(&harness, "password").as_deref(), Some(OLD_PASSWORD));
}

#[tokio::test]
async fn a_value_of_the_wrong_shape_is_refused_without_quoting_it() {
    let harness = start(None).await;
    set_profile(&harness, |profile| {
        let id = profile.id.to_string();
        profile.value_refs.insert(
            "tls_client_cert".to_string(),
            store_reference("tls_client_cert", &id),
        );
        profile.value_refs.insert(
            "tls_client_key".to_string(),
            store_reference("tls_client_key", &id),
        );
    })
    .await;
    let mut peer = harness.full_peer().await;
    let cases = [
        replace(&harness.profile_id, "database_password", ""),
        json!({"op": "replace_secret", "profile_id": harness.profile_id,
               "kind": "database_password", "value": NEW_PASSWORD, "second_value": "extra-3f9a"}),
        json!({"op": "replace_secret", "profile_id": harness.profile_id,
               "kind": "tls_client_certificate", "value": "not a pem 3f9a", "second_value": TLS_KEY}),
        json!({"op": "replace_secret", "profile_id": harness.profile_id,
               "kind": "tls_client_certificate", "value": CERTIFICATE, "second_value": OPENSSH_KEY}),
        json!({"op": "replace_secret", "profile_id": harness.profile_id,
               "kind": "tls_client_certificate", "value": CERTIFICATE}),
    ];

    for case in cases {
        let answer = peer.call(case.clone()).await;
        assert_eq!(answer["code"], "invalid_request", "{case}: {answer}");
        let text = answer.to_string();
        for quoted in ["not a pem 3f9a", "planted3f9a", "extra-3f9a", NEW_PASSWORD] {
            assert!(!text.contains(quoted), "{quoted} was quoted: {text}");
        }
    }
    assert_eq!(
        stored(&harness, "tls_client_cert"),
        None,
        "nothing was stored"
    );
    assert_eq!(stored(&harness, "password").as_deref(), Some(OLD_PASSWORD));
}

#[tokio::test]
async fn the_tls_certificate_and_key_are_replaced_together() {
    let harness = start(None).await;
    set_profile(&harness, |profile| {
        let id = profile.id.to_string();
        profile.value_refs.insert(
            "tls_client_cert".to_string(),
            store_reference("tls_client_cert", &id),
        );
        profile.value_refs.insert(
            "tls_client_key".to_string(),
            store_reference("tls_client_key", &id),
        );
    })
    .await;
    let mut peer = harness.full_peer().await;

    let answer = peer
        .call(json!({
            "op": "replace_secret",
            "profile_id": harness.profile_id,
            "kind": "tls_client_certificate",
            "value": CERTIFICATE,
            "second_value": TLS_KEY,
        }))
        .await;

    assert_eq!(answer["type"], "secret_replaced", "{answer}");
    assert_eq!(
        stored(&harness, "tls_client_cert").as_deref(),
        Some(CERTIFICATE)
    );
    assert_eq!(stored(&harness, "tls_client_key").as_deref(), Some(TLS_KEY));
}

#[tokio::test]
async fn a_new_tunnel_key_replaces_the_old_passphrase_or_removes_it() {
    let harness = start(None).await;
    set_profile(&harness, |profile| {
        let id = profile.id.to_string();
        profile.config.assign_ssh_tunnel(
            Some(dbflux_core::SshTunnelConfig {
                host: "127.0.0.1".to_string(),
                port: 1,
                user: "ops".to_string(),
                auth_method: dbflux_core::SshAuthMethod::PrivateKey { key_path: None },
                ssh_config_host: None,
            }),
            None,
        );
        profile.value_refs.insert(
            "ssh_private_key".to_string(),
            store_reference("ssh_private_key", &id),
        );
    })
    .await;
    let mut peer = harness.full_peer().await;

    let with_passphrase = peer
        .call(json!({
            "op": "replace_secret",
            "profile_id": harness.profile_id,
            "kind": "tunnel_private_key",
            "value": OPENSSH_KEY,
            "second_value": NEW_PASSPHRASE,
        }))
        .await;
    assert_eq!(
        with_passphrase["type"], "secret_replaced",
        "{with_passphrase}"
    );
    assert_eq!(
        stored(&harness, "ssh_private_key").as_deref(),
        Some(OPENSSH_KEY)
    );
    assert_eq!(
        stored(&harness, SSH_SECRET_ENTRY).as_deref(),
        Some(NEW_PASSPHRASE)
    );

    let without = peer
        .call(replace(
            &harness.profile_id,
            "tunnel_private_key",
            OPENSSH_KEY,
        ))
        .await;
    assert_eq!(without["type"], "secret_replaced", "{without}");
    assert_eq!(
        stored(&harness, SSH_SECRET_ENTRY),
        None,
        "a key without a passphrase does not keep the old key's"
    );
}

#[tokio::test]
async fn the_proxy_password_is_replaced_when_the_saved_proxy_authenticates() {
    let harness = start_with(ProfileSetup {
        with_tunnel: false,
        via_store: false,
        proxy_row: Some(super::harness::ProxyRow {
            username: Some("svc"),
            password: Some("planted-proxy-secret-3f9a"),
            ..super::harness::ProxyRow::default()
        }),
        ..setup(None)
    })
    .await;
    let mut peer = harness.full_peer().await;

    let impact = peer
        .call(json!({"op": "profile_impact", "profile_id": harness.profile_id}))
        .await;
    assert_eq!(
        impact["impact"]["secrets"][0]["kind"], "proxy_password",
        "{impact}"
    );

    let answer = peer
        .call(replace(
            &harness.profile_id,
            "proxy_password",
            "rotated-proxy-3f9a",
        ))
        .await;

    assert_eq!(answer["type"], "secret_replaced", "{answer}");
    assert_eq!(
        stored(&harness, PROXY_SECRET_ENTRY).as_deref(),
        Some("rotated-proxy-3f9a")
    );
}

#[tokio::test]
async fn no_credential_value_reaches_a_log_an_audit_row_an_error_or_an_event() {
    capture_logs();
    let harness = start(None).await;
    let mut peer = harness.full_peer().await;
    let mut watcher = harness.full_peer().await;
    let mut frames: Vec<Value> = Vec::new();
    frames.push(
        peer.call(replace(
            &harness.profile_id,
            "database_password",
            NEW_PASSWORD,
        ))
        .await,
    );
    frames.push(
        peer.call(replace(
            &harness.profile_id,
            "tunnel_password",
            NEW_TUNNEL_PASSWORD,
        ))
        .await,
    );
    // Refusals carry the value too, and must not echo it.
    frames.push(
        peer.call(replace(
            &harness.profile_id,
            "proxy_password",
            "refused-3f9a",
        ))
        .await,
    );
    frames.push(
        peer.call(json!({
            "op": "replace_secret", "profile_id": harness.profile_id,
            "kind": "database_password", "value": "refused-second-3f9a", "second_value": "x",
        }))
        .await,
    );
    frames.push(watcher.next_event().await);
    frames.push(watcher.next_event().await);
    frames.push(peer.call(remove(&harness.profile_id)).await);

    let carried = [
        NEW_PASSWORD,
        NEW_TUNNEL_PASSWORD,
        "refused-3f9a",
        "refused-second-3f9a",
    ];
    let logs = RECORDS.lock().expect("the captured records").join("\n");
    let audit = format!("{:?}", harness.audit_rows().await);
    let frames = serde_json::to_string(&frames).expect("frames");
    let debug_output = format!(
        "{:?}",
        dbflux_ipc::daemon_socket::OperatorOp::ReplaceSecret {
            profile_id: "p".to_string(),
            kind: dbflux_ipc::daemon_socket::SecretKind::DatabasePassword,
            value: dbflux_ipc::daemon_socket::SecretValue::new(NEW_PASSWORD),
            second_value: None,
        }
    );

    for value in carried
        .iter()
        .copied()
        .chain([OLD_PASSWORD, OLD_TUNNEL_PASSWORD])
    {
        assert!(!frames.contains(value), "{value} reached a frame: {frames}");
        assert!(
            !logs.contains(value),
            "{value} reached a log record: {logs}"
        );
        assert!(
            !audit.contains(value),
            "{value} reached an audit row: {audit}"
        );
        assert!(
            !debug_output.contains(value),
            "{value} reached Debug output"
        );
    }
}

// ---------------------------------------------------------------------------
// The agents' sessions
// ---------------------------------------------------------------------------

#[derive(Default)]
struct RecordingAgents {
    closed: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl crate::operator::AgentSessions for RecordingAgents {
    async fn close_sessions_of(&self, profile_id: &str) -> u32 {
        self.closed
            .lock()
            .expect("the record")
            .push(profile_id.to_string());
        2
    }
}

fn with_agents(harness: &mut Harness) -> std::sync::Arc<RecordingAgents> {
    let agents = std::sync::Arc::new(RecordingAgents::default());
    std::sync::Arc::get_mut(&mut harness.server)
        .expect("no peer holds the server yet")
        .agent_sessions = Some(agents.clone());
    agents
}

#[tokio::test]
async fn a_replacement_closes_the_agents_sessions_on_the_connection_too() {
    let mut harness = start(None).await;
    let agents = with_agents(&mut harness);
    let mut peer = harness.full_peer().await;
    peer.open_session(&harness.profile_id).await;

    let answer = peer
        .call(replace(
            &harness.profile_id,
            "database_password",
            NEW_PASSWORD,
        ))
        .await;

    assert_eq!(answer["type"], "secret_replaced", "{answer}");
    assert_eq!(
        answer["sessions_closed"], 3,
        "one operator session, two agents: {answer}"
    );
    assert_eq!(
        *agents.closed.lock().expect("the record"),
        vec![harness.profile_id.clone()]
    );
}

#[tokio::test]
async fn a_removal_closes_the_agents_sessions_and_a_refusal_does_not() {
    let mut harness = start(None).await;
    let agents = with_agents(&mut harness);
    queue_pending(&harness, "update_records", "dbflux-agent-claude").await;
    let mut peer = harness.full_peer().await;

    let refused = peer.call(remove(&harness.profile_id)).await;
    assert_eq!(refused["type"], "removal_refused", "{refused}");
    assert!(agents.closed.lock().expect("the record").is_empty());

    let pending = peer.call(json!({"op": "list_pending_approvals"})).await;
    let pending_id = pending["pending"][0]["pending_id"]
        .as_str()
        .expect("id")
        .to_string();
    peer.call(json!({"op": "reject_execution", "pending_id": pending_id, "reason": "no"}))
        .await;
    let removed = peer.call(remove(&harness.profile_id)).await;

    assert_eq!(removed["type"], "profile_removed", "{removed}");
    assert_eq!(agents.closed.lock().expect("the record").len(), 1);
}

#[tokio::test]
async fn a_refused_replacement_leaves_the_agents_sessions_open() {
    let mut harness = start(None).await;
    let agents = with_agents(&mut harness);
    let mut peer = harness.full_peer().await;

    let answer = peer
        .call(replace(&harness.profile_id, "proxy_password", "x"))
        .await;

    assert_eq!(answer["code"], "secret_not_carried", "{answer}");
    assert!(agents.closed.lock().expect("the record").is_empty());
}
