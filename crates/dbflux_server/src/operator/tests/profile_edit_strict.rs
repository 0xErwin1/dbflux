//! When a URI carries its own password. Withholding errs on the side of
//! caution; refusing a new password and dropping the stored one do not: a
//! harmless URI must keep its stored password and take a new one.

use dbflux_core::{DbConfig, ValueRef};
use secrecy::SecretString;
use serde_json::{Value, json};

use super::harness::{Harness, Peer};
use super::profile_edit::{entry, machine, put, read, unchanged, update, updated};
use super::profile_edit_redaction::{connection, postgres_uri, set, used};
use crate::store::STORE_PROVIDER_ID;

const STORED: &str = "stored-password-5e1c";
const NEW: &str = "new-password-5e1c";
const URI: &str = "/config/Postgres/uri";

/// URIs without a password that look as if they had one.
const HARMLESS: [&str; 6] = [
    "postgres://app@db:5432/d?application_name=me@corp",
    "postgres://app@db:5432/d?allow_cleartext_password=true",
    "postgres://app@db:5432/d?sslpassword=keyphrase",
    "postgres://app@db:5432/d?bypass=1",
    "postgres://app@db:5432/d?options=a:b@c",
    "postgres://db:5432/d?user=me@corp",
];

/// A connection with `uri` and its password in the store.
async fn with_stored_password(harness: &Harness, peer: &mut Peer, uri: &str) -> String {
    let id = connection(harness, peer, postgres_uri(uri.to_string())).await;
    harness
        .server
        .store
        .set(&id, "password", &SecretString::from(STORED))
        .expect("keep the password");
    put(harness, &id, |profile| {
        profile.value_refs.insert(
            "password".to_string(),
            ValueRef::Secret {
                provider: STORE_PROVIDER_ID.to_string(),
                locator: format!("{}/password", profile.id),
                json_key: None,
            },
        );
    })
    .await;
    id
}

/// The URI and the password a connect hands the driver.
async fn connect(harness: &Harness, peer: &mut Peer, id: &str) -> (Option<String>, Option<String>) {
    let session = peer.open_session(id).await;
    let answer = peer.execute(&session, "select 1").await;
    assert_eq!(answer["type"], "statement_executed", "{answer}");
    let logins = harness.database.own_logins.lock().expect("logins");
    let (config, password) = logins.last().expect("a connect").clone();
    let uri = match config {
        DbConfig::Postgres { uri, .. } => uri,
        _ => None,
    };
    (uri, password)
}

fn moved_to(uri: &str) -> String {
    uri.replace("db:5432", "db2:5432")
}

#[tokio::test]
async fn a_new_host_keeps_the_stored_password_of_a_harmless_uri() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let mut failures = Vec::new();

    for uri in HARMLESS {
        let id = with_stored_password(&harness, &mut peer, uri).await;
        let mut change = unchanged(&read(&mut peer, &id).await);
        set(&mut change, URI, json!(moved_to(uri)));
        updated(&mut peer, change).await;

        let stored = used(&harness, &id).password;
        let login = connect(&harness, &mut peer, &id).await;
        if stored.as_deref() != Some(STORED)
            || login != (Some(moved_to(uri)), Some(STORED.to_string()))
        {
            failures.push(format!("{uri}: stored {stored:?}, connect {login:?}"));
        }
    }

    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn a_new_password_in_the_field_is_taken_for_a_harmless_uri() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let mut failures = Vec::new();

    for uri in HARMLESS {
        let id = with_stored_password(&harness, &mut peer, uri).await;
        let mut change = unchanged(&read(&mut peer, &id).await);
        change["secrets"] = json!([entry("password", NEW)]);
        let answer = update(&mut peer, change).await;
        if answer["type"] != "profile_updated" {
            failures.push(format!("{uri}: {answer}"));
            continue;
        }

        let stored = used(&harness, &id).password;
        let login = connect(&harness, &mut peer, &id).await;
        if stored.as_deref() != Some(NEW) || login != (Some(uri.to_string()), Some(NEW.to_string()))
        {
            failures.push(format!("{uri}: stored {stored:?}, connect {login:?}"));
        }
    }

    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn a_uri_that_cannot_be_read_for_certain_never_deletes_the_stored_password() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let undecided = "postgres://app:typed/tail@db2:5432/d";
    let id = with_stored_password(&harness, &mut peer, "postgres://app@db:5432/d").await;
    let mut change = unchanged(&read(&mut peer, &id).await);
    set(&mut change, URI, json!(undecided));
    updated(&mut peer, change).await;

    assert_eq!(used(&harness, &id).password.as_deref(), Some(STORED));

    // And it cannot take a new one beside it either.
    let before = used(&harness, &id);
    let mut change = unchanged(&read(&mut peer, &id).await);
    change["secrets"] = json!([entry("password", NEW)]);
    let answer = update(&mut peer, change).await;
    assert_eq!(answer["code"], "invalid_profile", "{answer}");
    assert_eq!(used(&harness, &id), before);
}

#[tokio::test]
async fn another_driver_drops_the_withheld_uri_of_the_old_one() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let uri = format!("postgres://app@db:5432/d?password={STORED}");
    let id = connection(&harness, &mut peer, postgres_uri(uri)).await;
    let mut change = unchanged(&read(&mut peer, &id).await);
    let mut mysql = DbConfig::default_mysql();
    if let DbConfig::MySQL { ssl_mode, host, .. } = &mut mysql {
        *ssl_mode = Some("verify-full".to_string());
        *host = "db.example.com".to_string();
    }
    change["profile"]["config"] = serde_json::to_value(&mysql).expect("serialize");
    change["profile"]["kind"] = serde_json::to_value(mysql.kind()).expect("serialize");
    change["profile"]["driver_id"] = Value::String("mysql".to_string());

    updated(&mut peer, change).await;

    let after = used(&harness, &id);
    assert_eq!(after.config, mysql, "{after:?}");
    assert!(!after.holds(STORED), "{after:?}");
}
