//! A profile that goes through a proxy is kept and never connected directly:
//! the daemon cannot dial through a proxy it can verify (C1'), and a direct
//! connection would skip the hop the operator asked for.

use serde_json::json;

use super::harness::{FakeDatabase, Harness, ProfileSetup};

async fn proxied() -> Harness {
    Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            via_proxy: true,
            ..ProfileSetup::default()
        },
    )
    .await
}

#[tokio::test]
async fn a_statement_on_a_proxied_profile_is_refused_as_unverifiable_and_nothing_reaches_the_database()
 {
    let harness = proxied().await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT 1").await;

    assert_eq!(answer["type"], "error", "{answer}");
    assert_eq!(answer["code"], "egress_unverifiable", "{answer}");
    assert!(
        answer["message"]
            .as_str()
            .is_some_and(|message| message.contains("proxy")),
        "{answer}"
    );
    assert!(harness.database.executed().is_empty());
}

#[tokio::test]
async fn the_schema_calls_refuse_a_proxied_profile_the_same_way() {
    let harness = proxied().await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer
        .call(json!({"op": "list_databases", "session_id": session}))
        .await;

    assert_eq!(answer["code"], "egress_unverifiable", "{answer}");
    assert_eq!(harness.database.catalog_calls(), 0);
}

#[tokio::test]
async fn startup_hardening_records_why_a_proxied_profile_does_not_connect() {
    let harness = proxied().await;

    crate::daemon::egress::harden_loaded_profiles(&harness.server.state).await;

    let manager = harness.server.state.profile_manager.read().await;
    let id = harness.profile_id.parse().expect("a profile id");
    assert!(
        manager
            .profile_load_error(id)
            .is_some_and(|error| error.contains("proxy")),
        "the agent path reads this error and refuses the profile"
    );
    assert_eq!(manager.profiles.len(), 1, "the profile is kept");
}
