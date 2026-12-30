//! Editing a connection while something else changes the same state: another
//! operation, a row that cannot be written, a second connection that shares a
//! saved proxy.

use std::path::PathBuf;
use std::time::Duration;

use dbflux_core::{AccessKind, ProxyAuth, ProxyKind, ProxyProfile, SshAuthMethod, SshTunnelConfig};
use serde_json::{Value, json};

use super::harness::{Harness, Peer};
use super::profile_edit::{
    block_profile_writes, copy, copy_with, database, entry, live, machine, postgres, put, read,
    saved, stored, tunnelled, unchanged, update, update_rows, updated,
};

const OLD: &str = "fake-old-value-90bd";
const NEW: &str = "fake-new-value-90bd";

fn corp_proxy() -> ProxyProfile {
    let mut proxy = ProxyProfile::new("corp", ProxyKind::Https);
    proxy.host = "proxy.example.com".to_string();
    proxy.port = 3128;
    proxy.auth = ProxyAuth::Basic {
        username: "app".to_string(),
    };
    proxy
}

/// A connection that goes through `corp_proxy`, and the id of its proxy row.
async fn proxied(harness: &Harness, peer: &mut Peer) -> (String, uuid::Uuid) {
    let proxy = corp_proxy();
    let mut source = postgres();
    source.proxy_profile_id = Some(proxy.id);
    source.access_kind = Some(AccessKind::Proxy {
        proxy_profile_id: proxy.id,
    });
    let id = copy_with(
        peer,
        &source,
        vec![entry("proxy_secret", OLD)],
        json!({"proxy_profile": serde_json::to_value(&proxy).expect("serialize")}),
    )
    .await;
    let row = saved(harness, &id)
        .and_then(|profile| profile.proxy_profile_id)
        .expect("a proxy row");
    (id, row)
}

fn proxy_row(harness: &Harness, row: uuid::Uuid) -> Option<ProxyProfile> {
    dbflux_app::config_loader::load_proxy_profile_at(&database(harness), row).expect("read")
}

fn block(harness: &Harness, sql: &str) {
    dbflux_storage::test_support::execute_batch_at(&database(harness), sql).expect("block rows");
}

fn without_tunnel(settings: &Value) -> Value {
    let mut change = unchanged(settings);
    change["profile"]["config"]["Postgres"]["ssh_tunnel"] = Value::Null;
    change
}

fn replace(id: &str, kind: &str, value: &str) -> Value {
    json!({"op": "replace_secret", "profile_id": id, "kind": kind, "value": value})
}

#[tokio::test]
async fn a_replacement_waits_for_the_registry_and_checks_the_connection_again() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let (id, row) = proxied(&harness, &mut peer).await;

    let held = harness.server.state.profile_manager.read().await;
    let sent = peer.send(replace(&id, "proxy_password", NEW)).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        stored(&harness, &id, "proxy_secret").as_deref(),
        Some(OLD),
        "nothing is written without the registry's write lock"
    );
    let mut proxy = proxy_row(&harness, row).expect("the row");
    proxy.auth = ProxyAuth::None;
    dbflux_app::config_loader::save_proxy_profile_at(&database(&harness), &proxy).expect("save");
    drop(held);

    let answer = peer.answer(sent).await;
    assert_eq!(answer["code"], "secret_not_carried", "{answer}");
    assert_eq!(stored(&harness, &id, "proxy_secret").as_deref(), Some(OLD));
}

#[tokio::test]
async fn an_update_against_a_replacement_leaves_no_credential_of_a_removed_tunnel() {
    let harness = machine().await;
    let mut editor = harness.full_peer().await;
    let mut replacer = harness.full_peer().await;
    for _ in 0..8 {
        let id = copy(&mut editor, &tunnelled(), vec![entry("ssh_secret", OLD)]).await;
        let change = without_tunnel(&read(&mut editor, &id).await);

        let (edited, replaced) = tokio::join!(
            update(&mut editor, change),
            replacer.call(replace(&id, "tunnel_password", NEW)),
        );

        assert_eq!(edited["type"], "profile_updated", "{edited}");
        assert!(
            replaced["type"] == "secret_replaced" || replaced["code"] == "secret_not_carried",
            "{replaced}"
        );
        assert_eq!(stored(&harness, &id, "ssh_secret"), None);
    }
}

#[tokio::test]
async fn a_replacement_reaches_the_proxy_the_connect_path_dials() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let (id, _) = proxied(&harness, &mut peer).await;
    put(&harness, &id, |profile| profile.proxy_profile_id = None).await;

    let answer = peer.call(replace(&id, "proxy_password", NEW)).await;

    assert_eq!(answer["type"], "secret_replaced", "{answer}");
}

#[tokio::test]
async fn a_proxy_row_that_cannot_be_saved_changes_nothing() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let (id, row) = proxied(&harness, &mut peer).await;
    let before = (saved(&harness, &id), proxy_row(&harness, row));
    let mut change = unchanged(&read(&mut peer, &id).await);
    change["proxy_profile"]["port"] = json!(8443);
    change["secrets"] = json!([entry("proxy_secret", NEW)]);
    block(
        &harness,
        "CREATE TRIGGER block_proxy BEFORE UPDATE ON cfg_proxy_profiles \
         BEGIN SELECT RAISE(ABORT, 'the proxy table refuses this row'); END; \
         CREATE TRIGGER block_proxy_insert BEFORE INSERT ON cfg_proxy_profiles \
         BEGIN SELECT RAISE(ABORT, 'the proxy table refuses this row'); END;",
    );

    let answer = update(&mut peer, change).await;

    assert_eq!(answer["code"], "internal", "{answer}");
    assert_eq!((saved(&harness, &id), proxy_row(&harness, row)), before);
    assert_eq!(stored(&harness, &id, "proxy_secret").as_deref(), Some(OLD));
}

#[tokio::test]
async fn an_update_that_cannot_be_undone_says_so_in_its_own_words() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let (id, _) = proxied(&harness, &mut peer).await;
    let mut change = unchanged(&read(&mut peer, &id).await);
    change["profile"]["name"] = json!("shop-eu");
    change["proxy_profile"]["port"] = json!(8443);
    block_profile_writes(&harness);
    // The new row can be written and the old one cannot be put back.
    block(
        &harness,
        "CREATE TRIGGER block_restore BEFORE UPDATE ON cfg_proxy_profiles \
         WHEN NEW.port = 3128 \
         BEGIN SELECT RAISE(ABORT, 'the old row is refused'); END;",
    );

    let answer = update(&mut peer, change).await;

    let message = answer["message"].as_str().expect("a message");
    assert!(message.contains("the proxy row"), "{message}");
    assert!(message.contains("save it again"), "{message}");
    assert!(!message.contains("copy"), "{message}");
    assert!(!message.contains("remove it"), "{message}");
    let rows = update_rows(&harness).await;
    assert!(
        rows.iter().any(|row| row.contains("update_incomplete")),
        "{rows:?}"
    );
}

#[tokio::test]
async fn a_proxy_two_connections_use_is_never_rewritten_under_the_other() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let (first, row) = proxied(&harness, &mut peer).await;
    let (second, _) = proxied(&harness, &mut peer).await;
    put(&harness, &second, |profile| {
        profile.proxy_profile_id = Some(row);
        profile.access_kind = Some(AccessKind::Proxy {
            proxy_profile_id: row,
        });
    })
    .await;
    let shared = proxy_row(&harness, row).expect("the shared row");

    let mut change = unchanged(&read(&mut peer, &first).await);
    change["proxy_profile"]["port"] = json!(8443);
    updated(&mut peer, change).await;

    let own = saved(&harness, &first)
        .and_then(|profile| profile.proxy_profile_id)
        .expect("a row of its own");
    assert_ne!(own, row);
    assert_eq!(proxy_row(&harness, own).expect("the new row").port, 8443);
    assert_eq!(proxy_row(&harness, row), Some(shared.clone()));

    let mut change = unchanged(&read(&mut peer, &second).await);
    change["proxy_profile"] = Value::Null;
    change["profile"]["proxy_profile_id"] = Value::Null;
    change["profile"]["access_kind"] = Value::Null;
    updated(&mut peer, change).await;

    assert_eq!(
        proxy_row(&harness, row),
        None,
        "the last user took the row with it"
    );
    assert!(proxy_row(&harness, own).is_some());
}

#[tokio::test]
async fn a_tunnel_moved_to_a_key_file_of_the_server_drops_the_old_passphrase() {
    use std::os::unix::fs::PermissionsExt;

    let scratch = tempfile::tempdir().expect("scratch directory");
    std::fs::set_permissions(scratch.path(), std::fs::Permissions::from_mode(0o700))
        .expect("make it private");
    let key: PathBuf = scratch.path().join("id_fake");
    std::fs::write(&key, "not a key").expect("write the file");
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).expect("set the mode");

    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let mut source = postgres();
    source.config.assign_ssh_tunnel(
        Some(SshTunnelConfig {
            host: "bastion.example.com".to_string(),
            port: 22,
            user: "ops".to_string(),
            auth_method: SshAuthMethod::PrivateKey { key_path: None },
            ssh_config_host: None,
        }),
        None,
    );
    let id = copy(
        &mut peer,
        &source,
        vec![
            entry(
                "ssh_private_key",
                "-----BEGIN OPENSSH PRIVATE KEY-----\nfake\n-----END OPENSSH PRIVATE KEY-----",
            ),
            entry("ssh_secret", OLD),
        ],
    )
    .await;

    let mut change = unchanged(&read(&mut peer, &id).await);
    change["profile"]["config"]["Postgres"]["ssh_tunnel"]["auth_method"] =
        serde_json::to_value(SshAuthMethod::PrivateKey {
            key_path: Some(key.clone()),
        })
        .expect("serialize");
    updated(&mut peer, change).await;

    assert_eq!(stored(&harness, &id, "ssh_secret"), None);
    assert_eq!(stored(&harness, &id, "ssh_private_key"), None);
    assert!(live(&harness, &id).await.is_some());
}

#[tokio::test]
async fn a_replaced_key_keeps_the_stored_passphrase_unless_it_is_cleared() {
    let key = |body: &str| {
        format!("-----BEGIN OPENSSH PRIVATE KEY-----\n{body}\n-----END OPENSSH PRIVATE KEY-----")
    };
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let mut source = postgres();
    source.config.assign_ssh_tunnel(
        Some(SshTunnelConfig {
            host: "bastion.example.com".to_string(),
            port: 22,
            user: "ops".to_string(),
            auth_method: SshAuthMethod::PrivateKey { key_path: None },
            ssh_config_host: None,
        }),
        None,
    );
    let id = copy(
        &mut peer,
        &source,
        vec![
            entry("ssh_private_key", &key("old")),
            entry("ssh_secret", OLD),
        ],
    )
    .await;

    let mut change = unchanged(&read(&mut peer, &id).await);
    change["secrets"] = json!([entry("ssh_private_key", &key("new"))]);
    updated(&mut peer, change).await;

    assert_eq!(stored(&harness, &id, "ssh_private_key"), Some(key("new")));
    assert_eq!(stored(&harness, &id, "ssh_secret").as_deref(), Some(OLD));

    let mut change = unchanged(&read(&mut peer, &id).await);
    change["secrets"] = json!([entry("ssh_private_key", &key("third"))]);
    change["cleared"] = json!(["ssh_secret"]);
    updated(&mut peer, change).await;

    assert_eq!(stored(&harness, &id, "ssh_secret"), None);
}

/// Records `error` as the profile's load error, as the daemon's loader does.
async fn fail_to_load(harness: &Harness, id: &str, error: &str) {
    let mut manager = harness.server.state.profile_manager.write().await;
    let uuid: uuid::Uuid = id.parse().expect("a uuid");
    let index = manager
        .profiles
        .iter()
        .position(|profile| profile.id == uuid)
        .expect("the profile");
    let profile = manager.remove(index).expect("the profile");
    manager.add_with_load_error(profile, error.to_string());
}

async fn load_error(harness: &Harness, id: &str) -> Option<String> {
    harness
        .server
        .state
        .profile_manager
        .read()
        .await
        .profile_load_error(id.parse().expect("a uuid"))
        .map(str::to_string)
}

#[tokio::test]
async fn an_update_keeps_a_load_error_whose_cause_it_does_not_touch() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = copy(&mut peer, &postgres(), Vec::new()).await;
    fail_to_load(&harness, &id, "hook 'audit' has no executable definition").await;
    let mut change = unchanged(&read(&mut peer, &id).await);
    change["profile"]["name"] = json!("shop-eu");

    updated(&mut peer, change).await;

    assert_eq!(
        load_error(&harness, &id).await.as_deref(),
        Some("hook 'audit' has no executable definition")
    );
}

#[tokio::test]
async fn stored_hooks_that_cannot_be_read_are_never_rewritten() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = copy(&mut peer, &postgres(), Vec::new()).await;
    put(&harness, &id, |profile| {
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
    block(
        &harness,
        "UPDATE cfg_connection_profile_hooks SET hook_kind = 'from-a-newer-build'",
    );
    let change = unchanged(&read(&mut peer, &id).await);

    let answer = update(&mut peer, change).await;

    assert_eq!(answer["code"], "invalid_profile", "{answer}");
    assert!(
        answer["message"]
            .as_str()
            .expect("a message")
            .contains("hooks"),
        "{answer}"
    );
}

#[tokio::test]
async fn an_update_that_fixes_an_egress_refusal_clears_it() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = copy(&mut peer, &postgres(), Vec::new()).await;
    let sqlite = dbflux_core::DbConfig::default_sqlite();
    put(&harness, &id, |profile| {
        let mut replaced = dbflux_core::ConnectionProfile::new("shop", sqlite);
        replaced.id = profile.id;
        *profile = replaced;
    })
    .await;
    let mut probe = live(&harness, &id).await.expect("live");
    let refusal = crate::daemon::egress::admit_profile(
        &harness.server.state.driver_registry,
        &mut probe,
        dbflux_core::DaemonEgressMode::Strict,
    )
    .expect_err("sqlite has no strict gate");
    fail_to_load(&harness, &id, &refusal).await;
    let mut change = unchanged(&read(&mut peer, &id).await);
    let fixed = postgres();
    change["profile"]["config"] = serde_json::to_value(&fixed.config).expect("serialize");
    change["profile"]["kind"] = json!(fixed.kind);
    change["profile"]["driver_id"] = json!(fixed.driver_id);

    updated(&mut peer, change).await;

    assert_eq!(load_error(&harness, &id).await, None);
}

#[tokio::test]
async fn removing_a_connection_removes_the_proxy_row_only_its_access_names() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let (id, row) = proxied(&harness, &mut peer).await;
    put(&harness, &id, |profile| profile.proxy_profile_id = None).await;

    let answer = peer
        .call(json!({"op": "remove_profile", "profile_id": id}))
        .await;

    assert_eq!(answer["type"], "profile_removed", "{answer}");
    assert_eq!(proxy_row(&harness, row), None);
}

#[tokio::test]
async fn an_external_driver_connection_is_left_alone() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = copy(&mut peer, &postgres(), Vec::new()).await;
    put(&harness, &id, |profile| {
        profile.config = dbflux_core::DbConfig::External {
            kind: dbflux_core::DbKind::Postgres,
            values: [("host".to_string(), "db.example.com".to_string())]
                .into_iter()
                .collect(),
        };
    })
    .await;
    let before = live(&harness, &id).await;

    let read = peer
        .call(json!({"op": "read_profile", "profile_id": id}))
        .await;
    assert_eq!(read["code"], "invalid_profile", "{read}");
    let answer = update(
        &mut peer,
        json!({"profile": serde_json::to_value(&before).expect("serialize")}),
    )
    .await;
    assert_eq!(answer["code"], "invalid_profile", "{answer}");
    assert_eq!(live(&harness, &id).await, before);
}

#[tokio::test]
async fn a_connection_is_never_changed_to_one_of_an_external_driver() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = copy(&mut peer, &postgres(), Vec::new()).await;
    let before = (live(&harness, &id).await, saved(&harness, &id));
    let mut changed = before.0.clone().expect("the connection");
    changed.config = dbflux_core::DbConfig::External {
        kind: dbflux_core::DbKind::Postgres,
        values: Default::default(),
    };

    let answer = update(
        &mut peer,
        json!({"profile": serde_json::to_value(&changed).expect("serialize")}),
    )
    .await;

    assert_eq!(answer["code"], "invalid_profile", "{answer}");
    assert_eq!((live(&harness, &id).await, saved(&harness, &id)), before);
}

#[tokio::test]
async fn a_removal_goes_on_when_the_proxy_row_cannot_be_deleted() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let (id, row) = proxied(&harness, &mut peer).await;
    block(
        &harness,
        "CREATE TRIGGER block_proxy_delete BEFORE DELETE ON cfg_proxy_profiles \
         BEGIN SELECT RAISE(ABORT, 'the proxy table keeps this row'); END;",
    );

    let answer = peer
        .call(json!({"op": "remove_profile", "profile_id": id}))
        .await;

    assert_eq!(answer["type"], "profile_removed", "{answer}");
    let warning = answer["warning"].as_str().expect("a warning");
    assert!(warning.contains(&row.to_string()), "{warning}");
    assert_eq!(stored(&harness, &id, "proxy_secret"), None);
    let gone = peer
        .call(json!({"op": "read_profile", "profile_id": id}))
        .await;
    assert_eq!(gone["code"], "unknown_profile", "{gone}");
}

/// The registry's lock is held while a URI is read, so a long one must not
/// take long.
#[tokio::test]
async fn a_very_long_uri_is_read_in_one_pass() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = copy(&mut peer, &postgres(), Vec::new()).await;
    let mut changed = live(&harness, &id).await.expect("the connection");
    let dbflux_core::DbConfig::Postgres { use_uri, uri, .. } = &mut changed.config else {
        panic!("a PostgreSQL connection");
    };
    *use_uri = true;
    *uri = Some(format!(
        "postgres://app@db.example.com/shop?x{}",
        "=".repeat(1_000_000)
    ));

    let answered = tokio::time::timeout(
        Duration::from_secs(30),
        update(
            &mut peer,
            json!({"profile": serde_json::to_value(&changed).expect("serialize")}),
        ),
    )
    .await;

    assert!(answered.is_ok(), "the update is still reading the URI");
}
