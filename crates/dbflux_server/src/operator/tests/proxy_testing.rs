//! Testing settings whose proxy, or proxy password, is not saved.

use dbflux_core::{ProxyAuth, ProxyKind, ProxyProfile};
use serde_json::{Value, json};

use super::profile_edit::{database, entry, put, read, stored, unchanged};
use super::proxy::{FakeProxy, basic_row, through};
use crate::operator::PROXY_SECRET_ENTRY;
use crate::operator::tests::harness::{FakeDatabase, Harness, ProfileSetup};

const PROXY_PASSWORD: &str = "fake-new-proxy-password";
// base64("alice:fake-new-proxy-password")
const LOGIN: &str = "YWxpY2U6ZmFrZS1uZXctcHJveHktcGFzc3dvcmQ=";

fn proxy_rows(harness: &Harness) -> String {
    let runtime = dbflux_storage::StorageRuntime::for_path(database(harness)).expect("open");
    let config = dbflux_app::config_loader::load_config(&runtime).expect("load");
    format!("{:?}", config.proxy_profiles)
}

fn test_op(stored: bool, settings: Value) -> Value {
    json!({"op": "test_profile", "test_id": "t", "stored": stored, "settings": settings})
}

#[tokio::test]
async fn a_changed_proxy_password_is_the_one_used_and_is_not_stored() {
    let proxy = FakeProxy::established();
    let harness = through(
        basic_row(&proxy),
        ProfileSetup {
            unlocked_store: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    put(&harness, &harness.profile_id, |_| {}).await;
    let mut peer = harness.full_peer().await;
    let mut settings = unchanged(&read(&mut peer, &harness.profile_id).await);
    settings["secrets"] = json!([entry("proxy_secret", PROXY_PASSWORD)]);
    let before = proxy_rows(&harness);

    let answer = peer.call(test_op(true, settings)).await;

    assert_eq!(answer["type"], "profile_tested", "{answer}");
    let request = proxy.request();
    assert!(request.contains(LOGIN), "{request}");
    assert_eq!(
        stored(&harness, &harness.profile_id, PROXY_SECRET_ENTRY).as_deref(),
        Some("s3cret-proxy-password")
    );
    assert_eq!(proxy_rows(&harness), before);
}

#[tokio::test]
async fn an_unsaved_proxy_is_used_and_no_row_is_written() {
    let proxy = FakeProxy::start("HTTP/1.1 200 Connection established\r\n\r\n", None);
    let harness = Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            with_profile_store: true,
            unlocked_store: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let mut row = ProxyProfile::new("new-proxy", ProxyKind::Http);
    row.host = "127.0.0.1".to_string();
    row.port = proxy.port;
    row.auth = ProxyAuth::None;
    let mut profile = super::profile_edit::postgres();
    profile.proxy_profile_id = Some(row.id);
    profile.access_kind = Some(dbflux_core::AccessKind::Proxy {
        proxy_profile_id: row.id,
    });
    let before = proxy_rows(&harness);

    let answer = peer
        .call(test_op(
            false,
            json!({
                "profile": serde_json::to_value(&profile).expect("serialize"),
                "proxy_profile": serde_json::to_value(&row).expect("serialize"),
            }),
        ))
        .await;

    assert_eq!(answer["type"], "profile_tested", "{answer}");
    assert!(proxy.request().starts_with("CONNECT db.example.com:5432"));
    assert!(answer["rtt_ms"].is_null(), "{answer}");
    assert_eq!(proxy_rows(&harness), before);
}
