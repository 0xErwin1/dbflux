//! What a read and an update do with a credential written inside a setting, for
//! every driver whose config has a URI, a URL, an endpoint or free-form
//! values. "What the driver would use" is the profile row and the store.

use std::collections::HashMap;

use dbflux_core::{ConnectionProfile, DaemonEgressMode, DbConfig, InfluxVersion, ValueRef};
use serde_json::{Value, json};

use super::harness::{FakeDatabase, Harness, Peer, ProfileSetup};
use super::profile_edit::{
    copy, entry, machine, put, read, saved, stored, unchanged, update, updated,
};

/// Every part of the stored credential holds one of these.
const OLD: [&str; 2] = ["Azz", "Bzz"];
const OLD_PASSWORD: &str = "Azz-old";
const NEW_PASSWORD: &str = "Nzz-new";

/// How a stored setting is served.
#[derive(Clone, Copy, PartialEq)]
enum Rule {
    /// Sent without the URI's password.
    Stripped,
    /// A connection URI sent empty, with its own password inside.
    Withheld,
    /// An endpoint sent empty; its credential is not the password field.
    Endpoint,
}

struct Case {
    name: &'static str,
    rule: Rule,
    /// The setting's text, `{}` standing for the password.
    template: &'static str,
    config: fn(String) -> DbConfig,
    /// Where the setting is in the sent profile.
    at: &'static str,
}

impl Case {
    fn text(&self, password: &str) -> String {
        self.template.replace("{}", password)
    }

    /// A text the user types anew: nothing of the old credential in it.
    fn new_text(&self) -> String {
        self.text(NEW_PASSWORD).replace("Bzz", "Mzz")
    }

    /// The name the setting has in `cleared`.
    fn setting(&self) -> &'static str {
        self.at.rsplit('/').next().unwrap_or_default()
    }
}

fn uri_config(mut config: DbConfig, text: String) -> DbConfig {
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
            *uri = Some(text);
            *ssl_mode = Some("verify-full".to_string());
        }
        DbConfig::Redshift { use_uri, uri, .. }
        | DbConfig::Redis { use_uri, uri, .. }
        | DbConfig::MongoDB { use_uri, uri, .. }
        | DbConfig::SqlServer { use_uri, uri, .. } => {
            *use_uri = true;
            *uri = Some(text);
        }
        _ => panic!("a URI driver"),
    }
    config
}

fn postgres_uri(text: String) -> DbConfig {
    uri_config(DbConfig::default_postgres(), text)
}

fn sqlserver_uri(text: String) -> DbConfig {
    uri_config(DbConfig::default_sqlserver(), text)
}

fn influx(url: String) -> DbConfig {
    DbConfig::InfluxDB {
        version: InfluxVersion::V1,
        url,
        org: None,
        default_bucket: None,
        retention_policy: None,
        user: None,
        request_timeout_seconds: None,
    }
}

fn case(
    name: &'static str,
    rule: Rule,
    template: &'static str,
    at: &'static str,
    config: fn(String) -> DbConfig,
) -> Case {
    Case {
        name,
        rule,
        template,
        config,
        at,
    }
}

fn postgres_cases() -> Vec<Case> {
    use Rule::{Stripped, Withheld};
    let at = "/config/Postgres/uri";
    [
        (
            "postgres",
            Stripped,
            "postgres://app:{}@old.example.com/app?sslmode=verify-full",
        ),
        (
            "unencoded slash",
            Withheld,
            "postgres://app:{}/Bzz@old.example.com/app",
        ),
        (
            "unencoded at",
            Withheld,
            "postgres://app:{}@Bzz/x@old.example.com/app",
        ),
        (
            "password parameter",
            Withheld,
            "postgres://app@old.example.com/app?password={}&application_name=x",
        ),
        (
            "hash in a parameter",
            Withheld,
            "postgres://app@old.example.com/app?password={}#Bzz",
        ),
        (
            "semicolon in a parameter",
            Withheld,
            "postgres://app@old.example.com/app?password={};Bzz",
        ),
        (
            "libpq keywords",
            Withheld,
            "host=old.example.com user=app password = {} dbname=app",
        ),
    ]
    .into_iter()
    .map(|(name, rule, template)| case(name, rule, template, at, postgres_uri))
    .collect()
}

fn sqlserver_cases() -> Vec<Case> {
    let at = "/config/SqlServer/uri";
    let mut cases: Vec<Case> = [
        (
            "ado",
            "Server=old.example.com;User Id=sa;Password={};Encrypt=true",
        ),
        (
            "ado without a server key",
            "Database=d;User Id=u;Password={}",
        ),
        (
            "quoted ado",
            "Server=old.example.com;PWD=\"{};Bzz\";Encrypt=true",
        ),
        (
            "jdbc with braces",
            "jdbc:sqlserver://old.example.com;user=sa;password={{};Bzz}",
        ),
    ]
    .into_iter()
    .map(|(name, template)| case(name, Rule::Withheld, template, at, sqlserver_uri))
    .collect();
    cases.push(case(
        "sqlserver url",
        Rule::Stripped,
        "sqlserver://sa:{}@old.example.com:1433/app",
        at,
        sqlserver_uri,
    ));
    cases
}

fn other_uri_cases() -> Vec<Case> {
    use Rule::Stripped;
    vec![
        case(
            "mysql",
            Stripped,
            "mysql://app:{}@old.example.com:3306/app",
            "/config/MySQL/uri",
            |text| uri_config(DbConfig::default_mysql(), text),
        ),
        case(
            "redshift",
            Stripped,
            "postgres://app:{}@old.example.com:5439/app",
            "/config/Redshift/uri",
            |text| uri_config(DbConfig::default_redshift(), text),
        ),
        case(
            "redis without a user",
            Stripped,
            "rediss://:{}@old.example.com:6379/0",
            "/config/Redis/uri",
            |text| uri_config(DbConfig::default_redis(), text),
        ),
        case(
            "clickhouse",
            Stripped,
            "https://app:{}@old.example.com:8443",
            "/config/ClickHouse/url",
            |url| DbConfig::ClickHouse {
                url,
                user: "app".to_string(),
                database: "app".to_string(),
                request_timeout_seconds: None,
            },
        ),
        case(
            "trino",
            Stripped,
            "https://app:{}@old.example.com:8443",
            "/config/Trino/url",
            |url| DbConfig::Trino {
                url,
                user: "app".to_string(),
                catalog: None,
                schema: None,
                request_timeout_seconds: None,
            },
        ),
        case(
            "presto",
            Stripped,
            "https://app:{}@old.example.com:8443",
            "/config/Presto/url",
            |url| DbConfig::Presto {
                url,
                user: "app".to_string(),
                catalog: None,
                schema: None,
                request_timeout_seconds: None,
            },
        ),
    ]
}

fn free_form_cases() -> Vec<Case> {
    use Rule::{Endpoint, Withheld};
    let endpoint = "http://key:{}@old.example.com:8000";
    vec![
        case(
            "influxdb",
            Withheld,
            "http://admin:{}@old.example.com:8086",
            "/config/InfluxDB/url",
            influx,
        ),
        case(
            "influxdb p parameter",
            Withheld,
            "http://old.example.com:8086?u=admin&p={}",
            "/config/InfluxDB/url",
            influx,
        ),
        case(
            "turso",
            Withheld,
            "libsql://old.example.com?authToken={}",
            "/config/Turso/url",
            |url| DbConfig::Turso { url },
        ),
        case(
            "dynamodb",
            Endpoint,
            endpoint,
            "/config/DynamoDB/endpoint",
            |endpoint| DbConfig::DynamoDB {
                region: "eu-west-1".to_string(),
                profile: None,
                endpoint: Some(endpoint),
                table: None,
            },
        ),
        case(
            "cloudwatch",
            Endpoint,
            endpoint,
            "/config/CloudWatchLogs/endpoint",
            |endpoint| DbConfig::CloudWatchLogs {
                region: "eu-west-1".to_string(),
                profile: None,
                endpoint: Some(endpoint),
            },
        ),
        case(
            "s3",
            Endpoint,
            endpoint,
            "/config/S3/endpoint",
            |endpoint| DbConfig::S3 {
                region: "eu-west-1".to_string(),
                profile: None,
                access_key_id: None,
                endpoint: Some(endpoint),
                path_style: true,
            },
        ),
        case(
            "aws secrets",
            Endpoint,
            endpoint,
            "/config/AwsSecrets/endpoint",
            |endpoint| DbConfig::AwsSecrets {
                region: "eu-west-1".to_string(),
                profile: None,
                access_key_id: None,
                endpoint: Some(endpoint),
            },
        ),
    ]
}

/// Puts a connection with `config` on the machine, past the copy.
async fn connection(harness: &Harness, peer: &mut Peer, config: DbConfig) -> String {
    let base = if matches!(config, DbConfig::MongoDB { .. }) {
        DbConfig::default_mongodb()
    } else {
        let mut base = DbConfig::default_postgres();
        if let DbConfig::Postgres { ssl_mode, .. } = &mut base {
            *ssl_mode = Some("verify-full".to_string());
        }
        base
    };
    let id = copy(peer, &ConnectionProfile::new("shop", base), Vec::new()).await;
    put(harness, &id, |profile| {
        let mut replaced = ConnectionProfile::new("shop", config);
        replaced.id = profile.id;
        *profile = replaced;
    })
    .await;
    id
}

/// What the driver would use: the row's settings and the stored password.
#[derive(Debug, PartialEq)]
struct Used {
    config: DbConfig,
    value_refs: HashMap<String, ValueRef>,
    password: Option<String>,
}

impl Used {
    fn holds(&self, part: &str) -> bool {
        format!("{self:?}").contains(part)
    }

    fn holds_the_old(&self) -> bool {
        OLD.iter().any(|part| self.holds(part))
    }
}

fn used(harness: &Harness, id: &str) -> Used {
    let profile = saved(harness, id).expect("saved");
    Used {
        config: profile.config,
        value_refs: profile.value_refs,
        password: stored(harness, id, "password"),
    }
}

/// Runs every operation on a fresh connection of `case`; returns what failed.
async fn run(harness: &Harness, peer: &mut Peer, case: &Case) -> Vec<String> {
    let mut failures = Vec::new();
    let mut fail = |what: &str, detail: String| {
        failures.push(format!("{}: {what}: {detail}", case.name));
    };
    let start = (case.config)(case.text(OLD_PASSWORD));

    let id = connection(harness, peer, start.clone()).await;
    let before = used(harness, &id);
    let settings = read(peer, &id).await;
    let sent = settings.to_string();
    let named = if case.rule == Rule::Stripped {
        "password"
    } else {
        case.setting()
    };
    if OLD.iter().any(|part| sent.contains(part))
        || sent.contains("***")
        || !settings["stored"]
            .as_array()
            .is_some_and(|stored| stored.iter().any(|item| item["name"] == named))
    {
        fail("read", sent);
        return failures;
    }

    let answer = update(peer, unchanged(&settings)).await;
    if answer["type"] != "profile_updated" || used(harness, &id) != before {
        fail("unchanged", format!("{answer} {:?}", used(harness, &id)));
    }

    let mut change = unchanged(&settings);
    set(&mut change, case.at, json!(case.new_text()));
    let answer = update(peer, change).await;
    let after = used(harness, &id);
    if answer["type"] != "profile_updated" || after.holds_the_old() || !after.holds(NEW_PASSWORD) {
        fail("new password in the text", format!("{answer} {after:?}"));
    }

    let id = connection(harness, peer, start.clone()).await;
    let before = used(harness, &id);
    let mut change = unchanged(&read(peer, &id).await);
    change["secrets"] = json!([entry("password", NEW_PASSWORD)]);
    let answer = update(peer, change).await;
    let after = used(harness, &id);
    let kept = match case.rule {
        Rule::Stripped => {
            answer["type"] == "profile_updated"
                && !after.holds_the_old()
                && after.password.as_deref() == Some(NEW_PASSWORD)
        }
        Rule::Withheld => answer["code"] == "invalid_profile" && after == before,
        Rule::Endpoint => {
            answer["type"] == "profile_updated"
                && after.config == before.config
                && after.password.as_deref() == Some(NEW_PASSWORD)
        }
    };
    if !kept {
        fail("new password in the field", format!("{answer} {after:?}"));
    }

    let mut names = vec![case.setting()];
    if case.rule == Rule::Stripped {
        names.push("password");
    }
    for name in names {
        let id = connection(harness, peer, start.clone()).await;
        let mut change = unchanged(&read(peer, &id).await);
        change["cleared"] = json!([name]);
        let answer = update(peer, change).await;
        let after = used(harness, &id);
        if answer["type"] != "profile_updated" || after.holds_the_old() {
            fail(&format!("cleared {name}"), format!("{answer} {after:?}"));
        }
    }

    if case.rule == Rule::Stripped {
        let id = connection(harness, peer, start).await;
        let mut change = unchanged(&read(peer, &id).await);
        let edited = change["profile"]
            .pointer(case.at)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .replace("old.example.com", "new.example.com");
        set(&mut change, case.at, json!(edited));
        let answer = update(peer, change).await;
        let after = used(harness, &id);
        if answer["type"] != "profile_updated"
            || !after.holds("new.example.com")
            || after.password.as_deref() != Some(OLD_PASSWORD)
            || format!("{:?}", after.config).contains(OLD_PASSWORD)
        {
            fail("new host", format!("{answer} {after:?}"));
        }
    }
    failures
}

/// Writes `value` into the sent profile of an update.
fn set(change: &mut Value, at: &str, value: Value) {
    if let Some(slot) = change["profile"].pointer_mut(at) {
        *slot = value;
    }
}

async fn check(harness: &Harness, cases: Vec<Case>) {
    let mut peer = harness.full_peer().await;
    let mut failures = Vec::new();
    for case in &cases {
        failures.extend(run(harness, &mut peer, case).await);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn postgres_texts() {
    check(&machine().await, postgres_cases()).await;
}

#[tokio::test]
async fn sqlserver_texts() {
    check(&machine().await, sqlserver_cases()).await;
}

#[tokio::test]
async fn uri_and_url_drivers() {
    check(&machine().await, other_uri_cases()).await;
}

#[tokio::test]
async fn endpoints_and_free_form_values() {
    check(&machine().await, free_form_cases()).await;
}

#[tokio::test]
async fn mongodb_texts() {
    // Strict egress has no gate for MongoDB.
    let harness = Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            with_profile_store: true,
            unlocked_store: true,
            mongodb: true,
            egress_mode: DaemonEgressMode::Relaxed,
            ..ProfileSetup::default()
        },
    )
    .await;
    let at = "/config/MongoDB/uri";
    let config: fn(String) -> DbConfig = |text| uri_config(DbConfig::default_mongodb(), text);
    check(
        &harness,
        vec![
            case(
                "mongodb",
                Rule::Stripped,
                "mongodb://app:{}@old.example.com/app",
                at,
                config,
            ),
            case(
                "mongodb session token",
                Rule::Withheld,
                "mongodb://app:{}@old.example.com/app?authMechanismProperties=AWS_SESSION_TOKEN:Bzz",
                at,
                config,
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_new_uri_of_another_shape_leaves_nothing_of_the_old_password() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let postgres = "postgres://app:{}@new.example.com/app";
    let sqlserver = "sqlserver://sa:{}@new.example.com:1433/app";
    let mut failures = Vec::new();

    for case in postgres_cases().iter().chain(&sqlserver_cases()) {
        if case.rule != Rule::Withheld {
            continue;
        }
        // With and without a password the machine had stored beside the URI.
        for beside in [false, true] {
            let id = connection(&harness, &mut peer, (case.config)(case.text(OLD_PASSWORD))).await;
            if beside {
                let mut change = unchanged(&read(&mut peer, &id).await);
                set(
                    &mut change,
                    case.at,
                    json!("postgres://app@old.example.com/app"),
                );
                change["secrets"] = json!([entry("password", OLD_PASSWORD)]);
                updated(&mut peer, change).await;
            }
            let shape = if case.setting() == "uri" && case.at.contains("SqlServer") {
                sqlserver
            } else {
                postgres
            };
            let mut change = unchanged(&read(&mut peer, &id).await);
            set(
                &mut change,
                case.at,
                json!(shape.replace("{}", NEW_PASSWORD)),
            );
            updated(&mut peer, change).await;
            let after = used(&harness, &id);
            if after.holds_the_old() || after.password.as_deref() != Some(NEW_PASSWORD) {
                failures.push(format!("{}: {after:?}", case.name));
            }
        }
    }

    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn a_new_uri_with_a_password_that_cannot_be_split_drops_the_stored_one() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = connection(
        &harness,
        &mut peer,
        postgres_uri("postgres://app@old.example.com/app".to_string()),
    )
    .await;
    let mut change = unchanged(&read(&mut peer, &id).await);
    change["secrets"] = json!([entry("password", OLD_PASSWORD)]);
    updated(&mut peer, change).await;

    let text = format!("postgres://app:{NEW_PASSWORD}/tail@old.example.com/app");
    let mut change = unchanged(&read(&mut peer, &id).await);
    set(&mut change, "/config/Postgres/uri", json!(text));
    updated(&mut peer, change).await;

    let after = used(&harness, &id);
    assert_eq!(after.password, None, "{after:?}");
    assert!(
        after.holds(NEW_PASSWORD) && !after.holds_the_old(),
        "{after:?}"
    );
}

#[tokio::test]
async fn a_text_without_a_credential_is_sent_as_it_is() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    for (config, at) in [
        (
            influx("http://old.example.com:8086".to_string()),
            "/config/InfluxDB/url",
        ),
        (
            sqlserver_uri("Server=old.example.com;Database=d;User Id=sa".to_string()),
            "/config/SqlServer/uri",
        ),
        (
            postgres_uri("postgres://app@old.example.com:5432/app".to_string()),
            "/config/Postgres/uri",
        ),
    ] {
        let id = connection(&harness, &mut peer, config.clone()).await;
        let settings = read(&mut peer, &id).await;
        let kept = serde_json::to_value(&config).expect("serialize");
        assert_eq!(
            settings["profile"].pointer(at),
            kept.pointer(at.trim_start_matches("/config")),
            "{settings}"
        );
        assert_eq!(settings["stored"], json!([]), "{settings}");
    }
}

#[tokio::test]
async fn a_literal_reference_and_a_secret_field_are_withheld_like_the_config() {
    let harness = machine().await;
    let mut peer = harness.full_peer().await;
    let id = connection(
        &harness,
        &mut peer,
        postgres_uri("postgres://old.example.com/app".to_string()),
    )
    .await;
    put(&harness, &id, |profile| {
        profile.value_refs.insert(
            "uri".to_string(),
            ValueRef::literal(format!("postgres://app:{OLD_PASSWORD}@old.example.com/app")),
        );
        profile
            .value_refs
            .insert("password".to_string(), ValueRef::literal(OLD_PASSWORD));
    })
    .await;
    let before = used(&harness, &id);

    let settings = read(&mut peer, &id).await;
    assert!(!settings.to_string().contains("Azz"), "{settings}");
    assert_eq!(
        settings["stored"],
        json!([{"name": "password", "stored": true}, {"name": "uri", "stored": true}])
    );
    updated(&mut peer, unchanged(&settings)).await;
    assert_eq!(used(&harness, &id), before);
}
