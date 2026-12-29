//! Edits that carry an AWS SSO auth profile. Every test runs in a child
//! process whose `HOME` is a temporary directory, as the copy tests do.

use std::path::PathBuf;
use std::time::Duration;

use dbflux_core::{ConnectionProfile, DbConfig};
use serde_json::{Value, json};
use uuid::Uuid;

use super::copy_auth::{config, config_path, daemon, isolated_home_in, seed_config, sso_fields};
use super::harness::{FakeDatabase, Harness, Peer, ProfileSetup};
use super::profile_edit::{block_profile_writes, copy, postgres, read, saved, unchanged, update};

const MINE: &str = "# mine, no final newline\n[default]\nregion = eu-west-1";

fn home(test: &str) -> Option<PathBuf> {
    isolated_home_in(module_path!(), test, &[])
}

fn dynamo() -> ConnectionProfile {
    ConnectionProfile::new(
        "orders",
        DbConfig::DynamoDB {
            region: "eu-west-1".to_string(),
            profile: None,
            endpoint: None,
            table: None,
        },
    )
}

/// The update that binds the connection to the desktop's auth profile.
async fn with_auth(peer: &mut Peer, id: &str) -> Value {
    let auth_id = Uuid::new_v4();
    let mut change = unchanged(&read(peer, id).await);
    change["profile"]["auth_profile_id"] = json!(auth_id);
    change["profile"]["config"]["DynamoDB"]["profile"] = json!("dev");
    change["auth_profile"] = json!({
        "id": auth_id,
        "name": "dev",
        "provider_id": "aws-sso",
        "fields": sso_fields(),
    });
    change
}

#[tokio::test]
async fn an_update_that_sends_an_auth_profile_writes_it_and_binds_it() {
    let Some(home) = home("an_update_that_sends_an_auth_profile_writes_it_and_binds_it") else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    let id = copy(&mut peer, &dynamo(), Vec::new()).await;
    let change = with_auth(&mut peer, &id).await;

    let answer = update(&mut peer, change).await;

    assert_eq!(answer["type"], "profile_updated", "{answer}");
    assert_eq!(answer["auth_profile_name"], "dev", "{answer}");
    assert_eq!(answer["auth_profile_added"], true, "{answer}");
    assert!(config(&home).contains("[profile dev]"));
    assert!(
        saved(&harness, &id)
            .expect("saved")
            .auth_profile_id
            .is_some()
    );
    assert_eq!(read(&mut peer, &id).await["auth_profile_name"], "dev");
}

#[tokio::test]
async fn an_update_that_cannot_be_saved_takes_the_auth_profile_back() {
    let Some(home) = home("an_update_that_cannot_be_saved_takes_the_auth_profile_back") else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    let id = copy(&mut peer, &dynamo(), Vec::new()).await;
    let before = saved(&harness, &id);
    let change = with_auth(&mut peer, &id).await;
    seed_config(&home, MINE);
    block_profile_writes(&harness);

    let answer = update(&mut peer, change).await;

    assert_eq!(answer["code"], "internal", "{answer}");
    assert_eq!(
        std::fs::read(config_path(&home)).expect("bytes"),
        MINE.as_bytes()
    );
    assert_eq!(saved(&harness, &id), before);
}

#[tokio::test]
async fn an_update_and_a_copy_with_auth_profiles_do_not_wait_on_each_other() {
    if home("an_update_and_a_copy_with_auth_profiles_do_not_wait_on_each_other").is_none() {
        return;
    }
    let harness = daemon().await;
    let mut editor = harness.full_peer().await;
    let mut copier = harness.full_peer().await;
    let id = copy(&mut editor, &dynamo(), Vec::new()).await;
    let change = with_auth(&mut editor, &id).await;
    let mut other = dynamo();
    let auth_id = Uuid::new_v4();
    other.auth_profile_id = Some(auth_id);

    // The update is first in line for the registry; the copy arrives while it
    // waits.
    let held = harness.server.state.profile_manager.write().await;
    let edit = editor
        .send(json!({"op": "update_profile", "update": change}))
        .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let copied = copier
        .send(json!({
            "op": "copy_profile",
            "profile": serde_json::to_value(&other).expect("serialize"),
            "auth_profile": {
                "id": auth_id,
                "name": "dev",
                "provider_id": "aws-sso",
                "fields": sso_fields(),
            },
        }))
        .await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    drop(held);

    // Each read is bounded, so a deadlock fails the test instead of hanging it.
    let edit = editor.answer(edit).await;
    let copied = copier.answer(copied).await;
    assert_eq!(edit["type"], "profile_updated", "{edit}");
    assert_eq!(copied["type"], "profile_copied_with_auth", "{copied}");
}

#[tokio::test]
async fn an_update_refused_after_its_auth_profile_was_written_takes_it_back() {
    let Some(home) = home("an_update_refused_after_its_auth_profile_was_written_takes_it_back")
    else {
        return;
    };
    let mut database = FakeDatabase::new();
    database.refused_auth_profile = Some(dbflux_core::auth::aws_profile_uuid("aws-sso", "dev"));
    let harness = Harness::start_with(
        database,
        ProfileSetup {
            aws: true,
            unlocked_store: true,
            with_profile_store: true,
            egress_mode: dbflux_core::DaemonEgressMode::Relaxed,
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let id = copy(&mut peer, &postgres(), Vec::new()).await;
    let before = saved(&harness, &id);
    let auth_id = Uuid::new_v4();
    let mut change = unchanged(&read(&mut peer, &id).await);
    change["profile"]["auth_profile_id"] = json!(auth_id);
    change["auth_profile"] = json!({
        "id": auth_id,
        "name": "dev",
        "provider_id": "aws-sso",
        "fields": sso_fields(),
    });
    seed_config(&home, MINE);

    let answer = update(&mut peer, change).await;

    assert_eq!(answer["code"], "driver_unavailable", "{answer}");
    assert_eq!(
        std::fs::read(config_path(&home)).expect("bytes"),
        MINE.as_bytes()
    );
    assert_eq!(saved(&harness, &id), before);
}

/// The test of a new connection that carries the desktop's auth profile.
fn test_of_a_new_dynamo_connection() -> Value {
    let auth_id = Uuid::new_v4();
    let mut profile = dynamo();
    profile.auth_profile_id = Some(auth_id);
    json!({
        "op": "test_profile",
        "test_id": "new",
        "settings": {
            "profile": serde_json::to_value(&profile).expect("serialize"),
            "auth_profile": {
                "id": auth_id,
                "name": "dev",
                "provider_id": "aws-sso",
                "fields": sso_fields(),
            },
        },
    })
}

#[tokio::test]
async fn a_test_with_an_auth_profile_the_machine_lacks_is_refused_and_writes_no_config() {
    let Some(home) =
        home("a_test_with_an_auth_profile_the_machine_lacks_is_refused_and_writes_no_config")
    else {
        return;
    };
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    seed_config(&home, MINE);

    let answer = peer.call(test_of_a_new_dynamo_connection()).await;

    assert_eq!(answer["code"], "invalid_profile", "{answer}");
    assert!(
        answer.to_string().contains("save the connection"),
        "{answer}"
    );
    assert_eq!(
        std::fs::read(config_path(&home)).expect("bytes"),
        MINE.as_bytes()
    );
}

#[tokio::test]
async fn a_test_with_an_auth_profile_the_machine_has_asks_for_its_login() {
    let Some(home) = home("a_test_with_an_auth_profile_the_machine_has_asks_for_its_login") else {
        return;
    };
    // As the daemon does at start: no login is ever started by a connect.
    dbflux_aws::egress::enter_daemon_mode();
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    let id = copy(&mut peer, &dynamo(), Vec::new()).await;
    let change = with_auth(&mut peer, &id).await;
    assert_eq!(update(&mut peer, change).await["type"], "profile_updated");
    let before = config(&home);

    let answer = peer.call(test_of_a_new_dynamo_connection()).await;

    assert_eq!(answer["type"], "login_required", "{answer}");
    assert_eq!(answer["auth_profile"], "dev", "{answer}");
    assert_eq!(config(&home), before);
}

#[tokio::test]
async fn a_saved_auth_profile_is_found_although_its_session_was_renamed() {
    let name = "a_saved_auth_profile_is_found_although_its_session_was_renamed";
    let Some(home) = isolated_home_in(module_path!(), name, &[]) else {
        return;
    };
    dbflux_aws::egress::enter_daemon_mode();
    seed_config(
        &home,
        "[sso-session corp]\nsso_start_url = https://another-org.awsapps.example/start\n\
         sso_region = us-east-1\n",
    );
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;
    let settings = test_of_a_new_dynamo_connection()["settings"].clone();
    let mut save = settings.clone();
    save["op"] = json!("copy_profile");
    let saved = peer.call(save).await;
    assert_eq!(saved["type"], "profile_copied_with_auth", "{saved}");

    let before = config(&home);

    let answer = peer
        .call(json!({"op": "test_profile", "test_id": "t", "settings": settings}))
        .await;

    assert_eq!(answer["type"], "login_required", "{answer}");
    assert_eq!(config(&home), before);
}

#[tokio::test]
async fn an_auth_profile_that_assumes_another_role_is_not_the_one_tested() {
    let name = "an_auth_profile_that_assumes_another_role_is_not_the_one_tested";
    let Some(home) = isolated_home_in(module_path!(), name, &[]) else {
        return;
    };
    dbflux_aws::egress::enter_daemon_mode();
    seed_config(
        &home,
        "[profile dev]\nsso_session = corp\nsso_account_id = 111122223333\n\
         sso_role_name = ReadOnly\nregion = eu-west-1\n\
         role_arn = arn:aws:iam::999999999999:role/Admin\nsource_profile = base\n\
         [sso-session corp]\nsso_start_url = https://fake-org.awsapps.example/start\n\
         sso_region = us-east-1\nsso_registration_scopes = sso:account:access\n",
    );
    let harness = daemon().await;
    let mut peer = harness.full_peer().await;

    let before = config(&home);

    let answer = peer.call(test_of_a_new_dynamo_connection()).await;

    // Saving would add `dev-2`, so the machine does not have this one yet.
    assert_eq!(answer["code"], "invalid_profile", "{answer}");
    assert_eq!(config(&home), before);
}
