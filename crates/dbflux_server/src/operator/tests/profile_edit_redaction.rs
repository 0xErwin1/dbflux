//! What a read and an update do with a credential written inside a setting, for
//! every driver whose config can hold one: it is never sent, an unchanged
//! update keeps it, a changed host keeps it too, and no redaction marker is
//! ever stored.

use std::collections::HashMap;

use dbflux_core::{ConnectionProfile, DbConfig, DbKind, InfluxVersion, ValueRef};
use serde_json::{Value, json};

use super::harness::{Harness, Peer};
use super::profile_edit::{
    copy, machine, postgres, put, read, saved, stored, unchanged, update, updated,
};

/// Part of every planted credential.
const PLANTED: &str = "fakesecret";

/// Puts a connection with `config` on the machine, past the copy.
async fn connection(harness: &Harness, peer: &mut Peer, config: DbConfig) -> String {
    let id = copy(peer, &postgres(), Vec::new()).await;
    put(harness, &id, |profile| {
        let mut replaced = ConnectionProfile::new("shop", config);
        replaced.id = profile.id;
        *profile = replaced;
    })
    .await;
    id
}

fn uri_config(mut config: DbConfig, text: &str) -> DbConfig {
    match &mut config {
        DbConfig::Postgres {
            use_uri,
            uri,
            ssl_mode,
            ..
        }
        | DbConfig::MySQL {
            use_uri,
            uri,
            ssl_mode,
            ..
        } => {
            *use_uri = true;
            *uri = Some(text.to_string());
            *ssl_mode = Some("verify-full".to_string());
        }
        DbConfig::Redshift { use_uri, uri, .. }
        | DbConfig::Redis { use_uri, uri, .. }
        | DbConfig::SqlServer { use_uri, uri, .. } => {
            *use_uri = true;
            *uri = Some(text.to_string());
        }
        _ => panic!("a URI driver"),
    }
    config
}

fn influx(url: &str) -> DbConfig {
    DbConfig::InfluxDB {
        version: InfluxVersion::V1,
        url: url.to_string(),
        org: None,
        default_bucket: None,
        retention_policy: None,
        user: None,
        request_timeout_seconds: None,
    }
}

/// The drivers that take a connection URI or string.
fn uri_cases() -> Vec<(&'static str, DbConfig)> {
    vec![
        (
            "postgres",
            uri_config(
                DbConfig::default_postgres(),
                "postgres://app:fakesecret@old.example.com/app?sslmode=verify-full",
            ),
        ),
        (
            "postgres with an unencoded slash",
            uri_config(
                DbConfig::default_postgres(),
                "postgres://app:fakesecret/tail@old.example.com/app",
            ),
        ),
        (
            "postgres with a password parameter",
            uri_config(
                DbConfig::default_postgres(),
                "postgres://app@old.example.com/app?password=fakesecret&application_name=x",
            ),
        ),
        (
            "mysql",
            uri_config(
                DbConfig::default_mysql(),
                "mysql://app:fakesecret@old.example.com:3306/app",
            ),
        ),
        (
            "redis without a user",
            uri_config(
                DbConfig::default_redis(),
                "rediss://:fakesecret@old.example.com:6379/0",
            ),
        ),
        (
            "sqlserver ado",
            uri_config(
                DbConfig::default_sqlserver(),
                "Server=old.example.com;User Id=sa;Password=fakesecret;Encrypt=true",
            ),
        ),
        (
            "sqlserver quoted ado",
            uri_config(
                DbConfig::default_sqlserver(),
                "Server=old.example.com;Password=\"fakesecret;tail\";Encrypt=true",
            ),
        ),
        (
            "sqlserver jdbc",
            uri_config(
                DbConfig::default_sqlserver(),
                "jdbc:sqlserver://old.example.com;user=sa;password=fakesecret",
            ),
        ),
    ]
}

/// The drivers that name an endpoint or a URL.
fn url_cases() -> Vec<(&'static str, DbConfig)> {
    let endpoint = "http://key:fakesecret@old.example.com:8000".to_string();
    let coordinator = "https://app:fakesecret@old.example.com:8443".to_string();
    vec![
        (
            "dynamodb",
            DbConfig::DynamoDB {
                region: "eu-west-1".to_string(),
                profile: None,
                endpoint: Some(endpoint.clone()),
                table: None,
            },
        ),
        (
            "cloudwatch",
            DbConfig::CloudWatchLogs {
                region: "eu-west-1".to_string(),
                profile: None,
                endpoint: Some(endpoint.clone()),
            },
        ),
        (
            "s3",
            DbConfig::S3 {
                region: "eu-west-1".to_string(),
                profile: None,
                access_key_id: None,
                endpoint: Some(endpoint.clone()),
                path_style: true,
            },
        ),
        (
            "aws secrets",
            DbConfig::AwsSecrets {
                region: "eu-west-1".to_string(),
                profile: None,
                access_key_id: None,
                endpoint: Some(endpoint),
            },
        ),
        (
            "influxdb",
            influx("http://admin:fakesecret@old.example.com:8086"),
        ),
        (
            "influxdb p parameter",
            influx("http://old.example.com:8086?u=admin&p=fakesecret"),
        ),
        (
            "clickhouse",
            DbConfig::ClickHouse {
                url: coordinator.clone(),
                user: "app".to_string(),
                database: "app".to_string(),
                request_timeout_seconds: None,
            },
        ),
        (
            "trino",
            DbConfig::Trino {
                url: coordinator.clone(),
                user: "app".to_string(),
                catalog: None,
                schema: None,
                request_timeout_seconds: None,
            },
        ),
        (
            "presto",
            DbConfig::Presto {
                url: coordinator,
                user: "app".to_string(),
                catalog: None,
                schema: None,
                request_timeout_seconds: None,
            },
        ),
        (
            "turso",
            DbConfig::Turso {
                url: "libsql://old.example.com?authToken=fakesecret".to_string(),
            },
        ),
    ]
}

/// What an update could lose: egress admission adds its own setting beside.
fn kept_parts(harness: &Harness, id: &str) -> Option<(DbConfig, HashMap<String, ValueRef>)> {
    saved(harness, id).map(|profile| (profile.config, profile.value_refs))
}

fn move_host(value: &Value) -> Value {
    serde_json::from_str(
        &value
            .to_string()
            .replace("old.example.com", "new.example.com"),
    )
    .expect("still JSON")
}

#[tokio::test]
async fn a_credential_inside_a_setting_is_never_sent_and_never_lost() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let mut failures = Vec::new();

    // One connection per driver shape that can hold a credential in a setting.
    for (name, config) in uri_cases().into_iter().chain(url_cases()) {
        let id = connection(&harness, &mut peer, config).await;
        let before = kept_parts(&harness, &id);
        let settings = read(&mut peer, &id).await;
        let sent = settings.to_string();
        if sent.contains(PLANTED) || sent.contains("***") {
            failures.push(format!("{name}: the read sent {sent}"));
            continue;
        }

        let answer = update(&mut peer, unchanged(&settings)).await;
        if answer["type"] != "profile_updated" || kept_parts(&harness, &id) != before {
            failures.push(format!(
                "{name}: an unchanged update gave {answer} and {:?}",
                kept_parts(&harness, &id)
            ));
            continue;
        }

        let mut change = unchanged(&settings);
        change["profile"] = move_host(&change["profile"]);
        let answer = update(&mut peer, change).await;
        let row = format!("{:?}", saved(&harness, &id));
        let kept = row.contains(PLANTED)
            || stored(&harness, &id, "password").is_some_and(|value| value.contains(PLANTED));
        if answer["type"] != "profile_updated"
            || !row.contains("new.example.com")
            || row.contains("***")
            || !kept
        {
            failures.push(format!("{name}: a new host gave {answer} and {row}"));
        }
    }

    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn a_literal_reference_and_driver_values_are_redacted_like_the_config() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = connection(
        &harness,
        &mut peer,
        uri_config(
            DbConfig::default_postgres(),
            "postgres://old.example.com/app",
        ),
    )
    .await;
    put(&harness, &id, |profile| {
        profile.value_refs.insert(
            "uri".to_string(),
            ValueRef::literal("postgres://app:fakesecret@old.example.com/app"),
        );
    })
    .await;
    let before = kept_parts(&harness, &id);

    let settings = read(&mut peer, &id).await;
    assert!(!settings.to_string().contains(PLANTED), "{settings}");
    assert_eq!(settings["stored"], json!([{"name": "uri", "stored": true}]));
    updated(&mut peer, unchanged(&settings)).await;
    assert_eq!(kept_parts(&harness, &id), before);

    let values = HashMap::from([
        (
            "uri".to_string(),
            "custom://app:fakesecret@old.example.com".to_string(),
        ),
        ("password".to_string(), "fakesecret".to_string()),
    ]);
    let external = connection(
        &harness,
        &mut peer,
        DbConfig::External {
            kind: DbKind::Postgres,
            values,
        },
    )
    .await;
    let settings = read(&mut peer, &external).await;
    assert!(!settings.to_string().contains(PLANTED), "{settings}");
    assert!(!settings.to_string().contains("***"), "{settings}");

    // Strict egress has no gate for MongoDB, so only the read is served here.
    let mut mongodb = DbConfig::default_mongodb();
    if let DbConfig::MongoDB { use_uri, uri, .. } = &mut mongodb {
        *use_uri = true;
        *uri = Some(
            "mongodb://app:fakesecret@old.example.com,two.example.com/app\
             ?authMechanismProperties=AWS_SESSION_TOKEN:fakesecret"
                .to_string(),
        );
    }
    let mongodb = connection(&harness, &mut peer, mongodb).await;
    let settings = read(&mut peer, &mongodb).await;
    assert!(!settings.to_string().contains(PLANTED), "{settings}");
    assert!(!settings.to_string().contains("***"), "{settings}");
}

#[tokio::test]
async fn a_credential_that_cannot_be_put_back_refuses_the_update_and_names_the_field() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = connection(
        &harness,
        &mut peer,
        influx("http://admin:fakesecret@old.example.com:8086"),
    )
    .await;
    let before = saved(&harness, &id);
    let mut change = unchanged(&read(&mut peer, &id).await);
    change["profile"]["config"]["InfluxDB"]["url"] = json!("http://new.example.com:8086");

    let answer = update(&mut peer, change.clone()).await;

    assert_eq!(answer["code"], "invalid_profile", "{answer}");
    let message = answer["message"].as_str().expect("a message");
    assert!(message.contains("'url'"), "{message}");
    assert!(!message.contains(PLANTED), "{message}");
    assert_eq!(saved(&harness, &id), before);

    change["cleared"] = json!(["url"]);
    updated(&mut peer, change).await;
    assert!(!format!("{:?}", saved(&harness, &id)).contains(PLANTED));
}
