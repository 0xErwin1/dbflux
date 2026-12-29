//! Reading and editing a connection of the machine over the operator protocol.
//! Every connection here is put on the machine by `copy_profile`, the way the
//! desktop puts it there.

use std::time::Duration;

use dbflux_core::{ConnectionProfile, DbConfig, SshAuthMethod, SshTunnelConfig, ValueRef};
use secrecy::ExposeSecret;
use serde_json::{Value, json};

use super::harness::{FakeDatabase, Harness, Peer, ProfileSetup};
use crate::store::STORE_PROVIDER_ID;

const PASSWORD: &str = "fake-db-password-71ce";
const NEW_PASSWORD: &str = "fake-new-password-71ce";
const TUNNEL_PASSWORD: &str = "fake-tunnel-password-71ce";
const PASSPHRASE: &str = "fake-passphrase-71ce";
const URI_PASSWORD: &str = "fakeuripassword71ce";
const KEY: &str =
    "-----BEGIN OPENSSH PRIVATE KEY-----\nfakekeybody71ce\n-----END OPENSSH PRIVATE KEY-----";
const PIN: &str = "SHA256:47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU";
const PLANTED: [&str; 6] = [
    PASSWORD,
    NEW_PASSWORD,
    TUNNEL_PASSWORD,
    PASSPHRASE,
    URI_PASSWORD,
    "fakekeybody71ce",
];

pub(super) async fn machine() -> Harness {
    Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            with_profile_store: true,
            unlocked_store: true,
            event_poll: Some(Duration::from_millis(20)),
            ..ProfileSetup::default()
        },
    )
    .await
}

pub(super) fn postgres() -> ConnectionProfile {
    let mut config = DbConfig::default_postgres();
    if let DbConfig::Postgres { host, ssl_mode, .. } = &mut config {
        *host = "db.example.com".to_string();
        *ssl_mode = Some("verify-full".to_string());
    }
    ConnectionProfile::new("shop", config)
}

pub(super) fn tunnelled() -> ConnectionProfile {
    let mut profile = postgres();
    profile.config.assign_ssh_tunnel(
        Some(SshTunnelConfig {
            host: "bastion.example.com".to_string(),
            port: 22,
            user: "ops".to_string(),
            auth_method: SshAuthMethod::Password,
            ssh_config_host: None,
        }),
        None,
    );
    profile
}

pub(super) fn entry(field: &str, value: &str) -> Value {
    json!({"field": field, "value": value})
}

/// Copies `profile` to the machine and returns the id it has there.
pub(super) async fn copy(
    peer: &mut Peer,
    profile: &ConnectionProfile,
    entries: Vec<Value>,
) -> String {
    copy_with(peer, profile, entries, json!({})).await
}

pub(super) async fn copy_with(
    peer: &mut Peer,
    profile: &ConnectionProfile,
    entries: Vec<Value>,
    extra: Value,
) -> String {
    let mut op = json!({
        "op": "copy_profile",
        "profile": serde_json::to_value(profile).expect("serialize"),
        "secrets": entries,
        "bastion_host_key": null,
    });
    if let (Some(op), Value::Object(extra)) = (op.as_object_mut(), extra) {
        op.extend(extra);
    }
    let answer = peer.call(op).await;
    assert_eq!(answer["type"], "profile_copied", "{answer}");
    answer["profile_id"].as_str().expect("an id").to_string()
}

pub(super) async fn read(peer: &mut Peer, id: &str) -> Value {
    let answer = peer
        .call(json!({"op": "read_profile", "profile_id": id}))
        .await;
    assert_eq!(answer["type"], "profile_settings", "{answer}");
    answer["settings"].clone()
}

/// The update the desktop sends for the settings it read, changing nothing.
pub(super) fn unchanged(settings: &Value) -> Value {
    json!({
        "profile": settings["profile"],
        "proxy_profile": settings["proxy_profile"],
    })
}

pub(super) async fn update(peer: &mut Peer, change: Value) -> Value {
    peer.call(json!({"op": "update_profile", "update": change}))
        .await
}

pub(super) async fn updated(peer: &mut Peer, change: Value) -> Value {
    let answer = update(peer, change).await;
    assert_eq!(answer["type"], "profile_updated", "{answer}");
    answer
}

pub(super) fn stored(harness: &Harness, id: &str, name: &str) -> Option<String> {
    harness
        .server
        .store
        .get(id, name)
        .ok()
        .map(|value| value.expose_secret().to_string())
}

/// The profile as the daemon serves it.
pub(super) async fn live(harness: &Harness, id: &str) -> Option<ConnectionProfile> {
    harness
        .server
        .state
        .profile_manager
        .read()
        .await
        .find_by_id(id.parse().expect("a uuid"))
        .cloned()
}

pub(super) fn database(harness: &Harness) -> std::path::PathBuf {
    harness
        .server
        .state
        .profile_store_path
        .clone()
        .expect("a profile database")
}

/// The profile as the daemon's database keeps it.
pub(super) fn saved(harness: &Harness, id: &str) -> Option<ConnectionProfile> {
    let runtime = dbflux_storage::StorageRuntime::for_path(database(harness)).expect("open");
    dbflux_app::config_loader::load_config(&runtime)
        .expect("load")
        .profiles
        .into_iter()
        .find(|profile| profile.id.to_string() == id)
}

/// Writes `profile` as the server's own configuration would, past the copy.
pub(super) async fn put(harness: &Harness, id: &str, change: impl FnOnce(&mut ConnectionProfile)) {
    let mut manager = harness.server.state.profile_manager.write().await;
    let uuid = id.parse().expect("a uuid");
    let mut profile = manager.find_by_id(uuid).cloned().expect("the profile");
    change(&mut profile);
    dbflux_app::config_loader::save_profile_at(&database(harness), &profile).expect("persist");
    manager.update(profile);
}

pub(super) fn block_profile_writes(harness: &Harness) {
    dbflux_storage::test_support::execute_batch_at(
        &database(harness),
        "CREATE TRIGGER block_insert BEFORE INSERT ON cfg_connection_profiles \
         BEGIN SELECT RAISE(ABORT, 'the profile table refuses this row'); END; \
         CREATE TRIGGER block_update BEFORE UPDATE ON cfg_connection_profiles \
         BEGIN SELECT RAISE(ABORT, 'the profile table refuses this row'); END;",
    )
    .expect("block the profile rows");
}

fn assert_nothing_planted(text: &str) {
    for value in PLANTED {
        assert!(!text.contains(value), "{value} leaked into {text}");
    }
}

pub(super) async fn update_rows(harness: &Harness) -> Vec<String> {
    harness
        .audit_rows()
        .await
        .iter()
        .map(|row| format!("{row:?}"))
        .filter(|row| row.contains("operator_update_profile"))
        .collect()
}

#[tokio::test]
async fn a_read_returns_the_settings_and_only_says_what_is_stored() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = copy(
        &mut peer,
        &tunnelled(),
        vec![
            entry("password", PASSWORD),
            entry("ssh_secret", TUNNEL_PASSWORD),
        ],
    )
    .await;

    let settings = read(&mut peer, &id).await;

    assert_eq!(settings["profile"]["id"], json!(id));
    assert_eq!(settings["profile"]["name"], "shop");
    assert_eq!(
        settings["profile"]["config"]["Postgres"]["host"],
        "db.example.com"
    );
    assert_eq!(
        settings["stored"],
        json!([
            {"name": "password", "stored": true},
            {"name": "ssh_secret", "stored": true},
        ])
    );
    assert!(settings["profile"]["value_refs"]["password"].is_null());
    assert_nothing_planted(&settings.to_string());
}

#[tokio::test]
async fn a_read_with_a_locked_store_does_not_know_what_is_stored() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            with_profile_store: true,
            via_store: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    put(&harness, &harness.profile_id, |_| {}).await;
    let mut peer = harness.full_peer().await;

    let settings = read(&mut peer, &harness.profile_id).await;

    assert_eq!(
        settings["stored"],
        json!([{"name": "password", "stored": null}])
    );
}

#[tokio::test]
async fn an_update_without_changes_leaves_the_profile_and_the_store_as_they_were() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let mut source = tunnelled();
    source.connection_settings = Some(
        [("ssh_host_key_pin".to_string(), PIN.to_string())]
            .into_iter()
            .collect(),
    );
    let id = copy(
        &mut peer,
        &source,
        vec![
            entry("password", PASSWORD),
            entry("ssh_secret", TUNNEL_PASSWORD),
        ],
    )
    .await;
    put(&harness, &id, |profile| {
        profile
            .value_refs
            .insert("user".to_string(), ValueRef::env("PGUSER"));
        profile.hooks = Some(
            serde_json::from_value(json!({
                "pre_connect": [{"command": "true"}],
                "post_connect": [],
                "pre_disconnect": [],
                "post_disconnect": [],
            }))
            .expect("hooks"),
        );
    })
    .await;
    let before = (live(&harness, &id).await, saved(&harness, &id));

    let mut settings = read(&mut peer, &id).await;
    assert!(settings["profile"]["hooks"].is_null());
    // The connection form does not keep a setting it has no field for.
    if let Some(kept) = settings["profile"]["connection_settings"].as_object_mut() {
        kept.remove("ssh_host_key_pin");
    }
    updated(&mut peer, unchanged(&settings)).await;

    assert_eq!((live(&harness, &id).await, saved(&harness, &id)), before);
    assert_eq!(stored(&harness, &id, "password").as_deref(), Some(PASSWORD));
    assert_eq!(
        stored(&harness, &id, "ssh_secret").as_deref(),
        Some(TUNNEL_PASSWORD)
    );
}

#[tokio::test]
async fn a_rename_keeps_the_credentials_is_audited_and_tells_the_other_desktops() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let mut editor = harness.full_peer().await;
    let mut older = harness.peer(&["push_events", "profile_admin"]).await;
    let id = copy(&mut peer, &postgres(), vec![entry("password", PASSWORD)]).await;
    let session = peer.open_session(&id).await;
    let mut settings = read(&mut peer, &id).await;
    settings["profile"]["name"] = json!("shop-eu");

    let answer = updated(&mut peer, unchanged(&settings)).await;

    assert_eq!(answer["profile_id"], json!(id));
    assert_eq!(answer["sessions_closed"], 1);
    assert_eq!(live(&harness, &id).await.expect("live").name, "shop-eu");
    assert_eq!(saved(&harness, &id).expect("saved").name, "shop-eu");
    assert_eq!(stored(&harness, &id, "password").as_deref(), Some(PASSWORD));
    let closed = peer.execute(&session, "select 1").await;
    assert_eq!(closed["code"], "session_not_found", "{closed}");

    let event = loop {
        let frame = editor.read_line().await.expect("an event");
        if frame["event"] == "profile_updated" {
            break frame;
        }
    };
    assert_eq!(event["profile_id"], json!(id));
    // The next frame the older client reads is the reply, not the event.
    let next = older.send(json!({"op": "list_profiles"})).await;
    let frame = older.read_line().await.expect("a frame");
    assert_eq!(frame["id"], json!(next), "{frame}");

    let rows = update_rows(&harness).await;
    let row = rows.first().expect("an audit row");
    assert!(
        row.contains("operator-uid-4242") && row.contains(&id),
        "{row}"
    );
    assert!(row.contains("fields") && row.contains("name"), "{row}");
    assert_nothing_planted(&format!("{rows:?}{event}{answer}"));
}

#[tokio::test]
async fn a_first_password_is_stored_and_a_cleared_one_leaves_the_store() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = copy(&mut peer, &postgres(), Vec::new()).await;
    let settings = read(&mut peer, &id).await;
    assert_eq!(settings["stored"], json!([]));

    let mut change = unchanged(&settings);
    change["secrets"] = json!([entry("password", PASSWORD)]);
    let answer = updated(&mut peer, change).await;

    assert_eq!(stored(&harness, &id, "password").as_deref(), Some(PASSWORD));
    let profile = live(&harness, &id).await.expect("live");
    assert_eq!(
        profile.value_refs.get("password"),
        Some(&ValueRef::Secret {
            provider: STORE_PROVIDER_ID.to_string(),
            locator: format!("{id}/password"),
            json_key: None,
        })
    );
    assert_eq!(
        saved(&harness, &id).expect("saved").value_refs,
        profile.value_refs
    );
    let rows = update_rows(&harness).await;
    assert!(rows[0].contains(r#"\"stored\":[\"password\"]"#), "{rows:?}");
    assert_nothing_planted(&format!("{answer}{rows:?}"));

    let mut change = unchanged(&read(&mut peer, &id).await);
    change["cleared"] = json!(["password"]);
    updated(&mut peer, change).await;

    assert_eq!(stored(&harness, &id, "password"), None);
    assert!(saved(&harness, &id).expect("saved").value_refs.is_empty());
}

#[tokio::test]
async fn a_tunnel_switched_to_a_key_drops_the_tunnel_password() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = copy(
        &mut peer,
        &tunnelled(),
        vec![entry("ssh_secret", TUNNEL_PASSWORD)],
    )
    .await;

    let mut settings = read(&mut peer, &id).await;
    settings["profile"]["config"]["Postgres"]["ssh_tunnel"]["auth_method"] =
        serde_json::to_value(SshAuthMethod::PrivateKey { key_path: None }).expect("serialize");
    let mut change = unchanged(&settings);
    change["secrets"] = json!([entry("ssh_private_key", KEY)]);
    updated(&mut peer, change).await;

    assert_eq!(stored(&harness, &id, "ssh_secret"), None);
    assert_eq!(
        stored(&harness, &id, "ssh_private_key").as_deref(),
        Some(KEY)
    );

    // A passphrase, then the tunnel goes: nothing of it stays.
    let mut change = unchanged(&read(&mut peer, &id).await);
    change["secrets"] = json!([entry("ssh_secret", PASSPHRASE)]);
    updated(&mut peer, change).await;
    assert_eq!(
        stored(&harness, &id, "ssh_secret").as_deref(),
        Some(PASSPHRASE)
    );

    let mut settings = read(&mut peer, &id).await;
    settings["profile"]["config"]["Postgres"]["ssh_tunnel"] = Value::Null;
    updated(&mut peer, unchanged(&settings)).await;

    assert_eq!(stored(&harness, &id, "ssh_secret"), None);
    assert_eq!(stored(&harness, &id, "ssh_private_key"), None);
    assert!(saved(&harness, &id).expect("saved").value_refs.is_empty());
}

#[tokio::test]
async fn a_refused_update_changes_nothing_and_is_audited() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = copy(
        &mut peer,
        &tunnelled(),
        vec![
            entry("password", PASSWORD),
            entry("ssh_secret", TUNNEL_PASSWORD),
        ],
    )
    .await;
    let session = peer.open_session(&id).await;
    let before = (live(&harness, &id).await, saved(&harness, &id));
    let settings = read(&mut peer, &id).await;

    let mut outside = unchanged(&settings);
    outside["profile"]["value_refs"] =
        json!({"user": serde_json::to_value(ValueRef::env("PGUSER")).expect("serialize")});
    let mut nameless = unchanged(&settings);
    nameless["profile"]["name"] = json!("  ");
    let mut cleared_tunnel = unchanged(&settings);
    cleared_tunnel["cleared"] = json!(["ssh_secret"]);
    let mut slashed = unchanged(&settings);
    slashed["secrets"] = json!([entry("a/b", NEW_PASSWORD)]);

    for (change, code) in [
        (outside, "forbidden_reference"),
        (nameless, "invalid_profile"),
        (cleared_tunnel, "forbidden_reference"),
        (slashed, "forbidden_reference"),
    ] {
        let answer = update(&mut peer, change).await;
        assert_eq!(answer["type"], "error", "{answer}");
        assert_eq!(answer["code"], code, "{answer}");
        assert_nothing_planted(&answer.to_string());
    }

    assert_eq!((live(&harness, &id).await, saved(&harness, &id)), before);
    assert_eq!(stored(&harness, &id, "password").as_deref(), Some(PASSWORD));
    assert_eq!(
        stored(&harness, &id, "ssh_secret").as_deref(),
        Some(TUNNEL_PASSWORD)
    );
    let still_open = peer.execute(&session, "select 1").await;
    assert_ne!(still_open["code"], "session_not_found", "{still_open}");
    let rows = update_rows(&harness).await;
    assert_eq!(rows.len(), 4, "{rows:?}");
    assert_nothing_planted(&format!("{rows:?}"));
}

#[tokio::test]
async fn a_profile_that_cannot_be_saved_keeps_the_previous_credentials() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = copy(&mut peer, &postgres(), vec![entry("password", PASSWORD)]).await;
    let before = (live(&harness, &id).await, saved(&harness, &id));
    let mut settings = read(&mut peer, &id).await;
    settings["profile"]["name"] = json!("shop-eu");
    block_profile_writes(&harness);

    let mut change = unchanged(&settings);
    change["secrets"] = json!([entry("password", NEW_PASSWORD), entry("token", PASSPHRASE)]);
    let answer = update(&mut peer, change).await;

    assert_eq!(answer["type"], "error", "{answer}");
    assert_eq!(answer["code"], "internal", "{answer}");
    assert_eq!((live(&harness, &id).await, saved(&harness, &id)), before);
    assert_eq!(stored(&harness, &id, "password").as_deref(), Some(PASSWORD));
    assert_eq!(stored(&harness, &id, "token"), None);
    let rows = update_rows(&harness).await;
    assert!(rows.iter().any(|row| row.contains("internal")), "{rows:?}");
    assert_nothing_planted(&format!("{answer}{rows:?}"));
}

#[tokio::test]
async fn an_update_whose_audit_row_cannot_be_written_applies_nothing() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = copy(&mut peer, &postgres(), vec![entry("password", PASSWORD)]).await;
    let before = saved(&harness, &id);
    let settings = read(&mut peer, &id).await;
    dbflux_storage::test_support::execute_batch_at(
        &harness.audit_path(),
        "CREATE TRIGGER block_row BEFORE INSERT ON aud_audit_events \
         WHEN NEW.action = 'operator_update_profile' AND NEW.outcome = 'success' \
         BEGIN SELECT RAISE(ABORT, 'the audit table refuses this row'); END;",
    )
    .expect("block the audit rows");

    let mut change = unchanged(&settings);
    change["profile"]["name"] = json!("shop-eu");
    change["secrets"] = json!([entry("password", NEW_PASSWORD)]);
    let answer = update(&mut peer, change).await;

    assert_eq!(answer["code"], "audit_unavailable", "{answer}");
    assert_eq!(saved(&harness, &id), before);
    assert_eq!(stored(&harness, &id, "password").as_deref(), Some(PASSWORD));
}

#[tokio::test]
async fn a_locked_store_refuses_the_update_of_a_connection_that_holds_credentials() {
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
    let id = harness.profile_id.clone();
    put(&harness, &id, |_| {}).await;
    let mut peer = harness.full_peer().await;
    let settings = read(&mut peer, &id).await;
    let before = (live(&harness, &id).await, saved(&harness, &id));

    let mut change = unchanged(&settings);
    change["profile"]["name"] = json!("shop-eu");
    let answer = update(&mut peer, change).await;

    assert_eq!(answer["code"], "secrets_locked", "{answer}");
    assert_eq!((live(&harness, &id).await, saved(&harness, &id)), before);
}

#[tokio::test]
async fn a_removal_racing_an_update_leaves_nothing_behind() {
    let harness = machine().await;
    let mut remover = harness.full_peer().await;
    let mut editor = harness.full_peer().await;
    for _ in 0..8 {
        let id = copy(&mut editor, &postgres(), vec![entry("password", PASSWORD)]).await;
        let mut change = unchanged(&read(&mut editor, &id).await);
        change["secrets"] = json!([entry("password", NEW_PASSWORD)]);

        let (removed, edited) = tokio::join!(
            remover.call(json!({"op": "remove_profile", "profile_id": id})),
            update(&mut editor, change),
        );

        assert_eq!(removed["type"], "profile_removed", "{removed}");
        assert!(
            edited["type"] == "profile_updated" || edited["code"] == "unknown_profile",
            "{edited}"
        );
        assert_eq!(live(&harness, &id).await, None);
        assert_eq!(saved(&harness, &id), None);
        assert_eq!(stored(&harness, &id, "password"), None);
    }
}

#[tokio::test]
async fn a_password_inside_the_uri_is_not_sent_back_and_follows_the_uri() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = copy(&mut peer, &postgres(), Vec::new()).await;
    let uri = format!("postgres://app:{URI_PASSWORD}@db.example.com/app?sslmode=verify-full");
    put(&harness, &id, |profile| {
        if let DbConfig::Postgres {
            use_uri, uri: slot, ..
        } = &mut profile.config
        {
            *use_uri = true;
            *slot = Some(uri.clone());
        }
    })
    .await;
    let before = (live(&harness, &id).await, saved(&harness, &id));

    let settings = read(&mut peer, &id).await;
    assert_nothing_planted(&settings.to_string());
    assert_eq!(
        settings["profile"]["config"]["Postgres"]["uri"],
        "postgres://app@db.example.com/app?sslmode=verify-full"
    );
    assert_eq!(
        settings["stored"],
        json!([{"name": "password", "stored": true}])
    );
    updated(&mut peer, unchanged(&settings)).await;
    assert_eq!((live(&harness, &id).await, saved(&harness, &id)), before);

    let mut change = unchanged(&settings);
    change["profile"]["config"]["Postgres"]["uri"] =
        json!("postgres://app@other.example.com/app?sslmode=verify-full");
    updated(&mut peer, change).await;

    assert_eq!(
        stored(&harness, &id, "password").as_deref(),
        Some(URI_PASSWORD)
    );
    let profile = saved(&harness, &id).expect("saved");
    assert!(profile.value_refs.contains_key("password"));
    assert!(!format!("{profile:?}").contains(URI_PASSWORD));
}

#[tokio::test]
async fn a_password_typed_into_the_uri_goes_to_the_store() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = copy(&mut peer, &postgres(), Vec::new()).await;
    let mut change = unchanged(&read(&mut peer, &id).await);
    change["profile"]["config"]["Postgres"]["use_uri"] = json!(true);
    change["profile"]["config"]["Postgres"]["uri"] = json!(format!(
        "postgres://app:{URI_PASSWORD}@db.example.com/app?sslmode=verify-full"
    ));

    updated(&mut peer, change).await;

    assert_eq!(
        stored(&harness, &id, "password").as_deref(),
        Some(URI_PASSWORD)
    );
    assert!(!format!("{:?}", saved(&harness, &id)).contains(URI_PASSWORD));
}

#[tokio::test]
async fn a_changed_tunnel_host_keeps_the_password_and_drops_the_old_pin() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = copy_with(
        &mut peer,
        &tunnelled(),
        vec![entry("ssh_secret", TUNNEL_PASSWORD)],
        json!({"bastion_host_key": PIN}),
    )
    .await;

    let mut settings = read(&mut peer, &id).await;
    settings["profile"]["config"]["Postgres"]["ssh_tunnel"]["host"] = json!("new.example.com");
    updated(&mut peer, unchanged(&settings)).await;

    assert_eq!(
        stored(&harness, &id, "ssh_secret").as_deref(),
        Some(TUNNEL_PASSWORD)
    );
    let profile = saved(&harness, &id).expect("saved");
    assert!(
        profile
            .connection_settings
            .is_none_or(|settings| !settings.contains_key("ssh_host_key_pin"))
    );
}

#[tokio::test]
async fn a_saved_proxy_is_read_kept_and_replaced_in_its_row() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let mut proxy = dbflux_core::ProxyProfile::new("corp", dbflux_core::ProxyKind::Https);
    proxy.host = "proxy.example.com".to_string();
    proxy.port = 3128;
    proxy.auth = dbflux_core::ProxyAuth::Basic {
        username: "app".to_string(),
    };
    let mut source = postgres();
    source.proxy_profile_id = Some(proxy.id);
    source.access_kind = Some(dbflux_core::AccessKind::Proxy {
        proxy_profile_id: proxy.id,
    });
    let id = copy_with(
        &mut peer,
        &source,
        vec![entry("proxy_secret", PASSWORD)],
        json!({"proxy_profile": serde_json::to_value(&proxy).expect("serialize")}),
    )
    .await;
    let before = (live(&harness, &id).await, saved(&harness, &id));
    let row = before
        .1
        .as_ref()
        .and_then(|profile| profile.proxy_profile_id)
        .expect("a proxy");

    let mut settings = read(&mut peer, &id).await;
    assert_eq!(settings["proxy_profile"]["host"], "proxy.example.com");
    assert_eq!(
        settings["stored"],
        json!([{"name": "proxy_secret", "stored": true}])
    );
    updated(&mut peer, unchanged(&settings)).await;
    assert_eq!((live(&harness, &id).await, saved(&harness, &id)), before);

    settings["proxy_profile"]["port"] = json!(8443);
    updated(&mut peer, unchanged(&settings)).await;
    assert_eq!(read(&mut peer, &id).await["proxy_profile"]["port"], 8443);
    assert_eq!(saved(&harness, &id), before.1);

    settings["proxy_profile"] = Value::Null;
    settings["profile"]["proxy_profile_id"] = Value::Null;
    settings["profile"]["access_kind"] = Value::Null;
    updated(&mut peer, unchanged(&settings)).await;
    assert_eq!(stored(&harness, &id, "proxy_secret"), None);
    assert!(
        dbflux_app::config_loader::load_proxy_profile_at(&database(&harness), row)
            .expect("read")
            .is_none()
    );
}

#[tokio::test]
async fn reading_and_editing_need_the_capability() {
    let harness = machine().await;
    let mut peer = harness.peer(&["profile_admin"]).await;

    for op in [
        json!({"op": "read_profile", "profile_id": harness.profile_id}),
        json!({"op": "update_profile", "update": {"profile": {}}}),
    ] {
        let answer = peer.call(op).await;
        assert_eq!(answer["code"], "not_supported", "{answer}");
    }
}

#[tokio::test]
async fn another_saved_proxy_or_tunnel_never_gets_the_password_of_the_old_one() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let mut proxy = dbflux_core::ProxyProfile::new("corp", dbflux_core::ProxyKind::Https);
    proxy.host = "proxy.example.com".to_string();
    proxy.port = 3128;
    proxy.auth = dbflux_core::ProxyAuth::Basic {
        username: "app".to_string(),
    };
    let mut source = postgres();
    source.proxy_profile_id = Some(proxy.id);
    source.access_kind = Some(dbflux_core::AccessKind::Proxy {
        proxy_profile_id: proxy.id,
    });
    let proxied = copy_with(
        &mut peer,
        &source,
        vec![entry("proxy_secret", PASSWORD)],
        json!({"proxy_profile": serde_json::to_value(&proxy).expect("serialize")}),
    )
    .await;
    let tunnelled = copy(
        &mut peer,
        &tunnelled(),
        vec![entry("ssh_secret", TUNNEL_PASSWORD)],
    )
    .await;

    let mut other = proxy.clone();
    other.id = uuid::Uuid::new_v4();
    other.host = "other-proxy.example.com".to_string();
    let mut change = unchanged(&read(&mut peer, &proxied).await);
    change["proxy_profile"] = serde_json::to_value(&other).expect("serialize");
    change["profile"]["proxy_profile_id"] = json!(other.id);
    change["profile"]["access_kind"] = serde_json::to_value(dbflux_core::AccessKind::Proxy {
        proxy_profile_id: other.id,
    })
    .expect("serialize");
    let refused = update(&mut peer, change.clone()).await;
    assert_eq!(refused["code"], "forbidden_reference", "{refused}");

    change["secrets"] = json!([entry("proxy_secret", NEW_PASSWORD)]);
    updated(&mut peer, change).await;
    assert_eq!(
        stored(&harness, &proxied, "proxy_secret").as_deref(),
        Some(NEW_PASSWORD)
    );

    let mut settings = read(&mut peer, &tunnelled).await;
    let saved_tunnel = dbflux_core::SshTunnelProfile {
        id: uuid::Uuid::new_v4(),
        name: "other bastion".to_string(),
        config: SshTunnelConfig {
            host: "other-bastion.example.com".to_string(),
            port: 22,
            user: "ops".to_string(),
            auth_method: SshAuthMethod::Password,
            ssh_config_host: None,
        },
        save_secret: true,
    };
    settings["profile"]["config"]["Postgres"]["ssh_tunnel"] = Value::Null;
    settings["profile"]["access_kind"] = serde_json::to_value(dbflux_core::AccessKind::Ssh {
        ssh_tunnel_profile_id: saved_tunnel.id,
    })
    .expect("serialize");
    let mut change = unchanged(&settings);
    change["ssh_tunnel_profile"] = serde_json::to_value(&saved_tunnel).expect("serialize");
    let refused = update(&mut peer, change).await;
    assert_eq!(refused["code"], "forbidden_reference", "{refused}");
    assert_eq!(
        stored(&harness, &tunnelled, "ssh_secret").as_deref(),
        Some(TUNNEL_PASSWORD)
    );
}
