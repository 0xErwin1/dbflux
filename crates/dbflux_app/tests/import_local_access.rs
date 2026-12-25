//! What a bundle import may reach on this machine, checked against the real drivers.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use dbflux_app::AppState;
use dbflux_app::portability::{ImportOutcome, apply_import};
use dbflux_core::*;
use dbflux_portability::{DestSnapshot, ResolutionChoices, import};
use dbflux_storage::bootstrap::StorageRuntime;

const HEAD: &str = "[bundle]\ncreated_at = \"2026-11-03T00:00:00Z\"\ndbflux_version = \"t\"\n\
                    encryption = \"none\"\nformat_version = 1\n";

/// Text that only a stand-in value holds, so none of it may survive an import.
const STAND_IN: &str = "dbflux-import-empty";

fn connection(
    local_id: &str,
    name: &str,
    driver: &str,
    kind: &str,
    fields: &[(&str, &str)],
    extra: &str,
) -> String {
    let mut text = format!(
        "\n[[connections]]\ndriver_id = {driver:?}\nkind = {kind:?}\nlocal_id = {local_id:?}\n\
         name = {name:?}\n[connections.fields]\n"
    );
    for (key, value) in fields {
        text += &format!("{key} = {value:?}\n");
    }
    text + extra
}

fn env_ref(field: &str) -> String {
    format!("[connections.value_refs.{field}]\nsource = \"env\"\nkey = \"V_{field}\"\n")
}

fn state_at(path: &Path) -> AppState {
    let storage = StorageRuntime::for_path(path.to_path_buf()).expect("storage");
    AppState::new_with_storage_runtime(storage).expect("app state")
}

fn run(state: &mut AppState, bundle: &str, allowed: &[usize]) -> ImportOutcome {
    let text = format!("{HEAD}{bundle}");
    let parsed = import::parse(text.as_bytes()).expect("parse");
    let destination = DestSnapshot {
        auth_profiles: vec![],
        ssh_tunnels: vec![],
        proxies: vec![],
        connections: vec![],
    };
    let plan = import::plan(&parsed, &destination);
    let choices = ResolutionChoices {
        allowed_connections: allowed.iter().copied().collect(),
        ..Default::default()
    };
    apply_import(&parsed, &plan, &choices, state).expect("apply")
}

fn profile<'a>(state: &'a AppState, name: &str) -> &'a ConnectionProfile {
    state
        .profiles()
        .iter()
        .find(|profile| profile.name == name)
        .unwrap_or_else(|| panic!("connection {name} was not imported"))
}

fn values_of(state: &AppState, name: &str) -> FormValues {
    let profile = profile(state, name);
    state.drivers()[&profile.driver_id()].extract_values(&profile.config)
}

type Fields = Vec<(&'static str, &'static str)>;

fn driver_bases() -> Vec<(&'static str, &'static str, Fields)> {
    let server = vec![
        ("host", "db.example"),
        ("port", "5432"),
        ("user", "u"),
        ("database", "d"),
    ];
    let uri = |uri: &'static str| vec![("use_uri", "true"), ("uri", uri)];
    let http = |url: &'static str| vec![("url", url), ("user", "u"), ("catalog", "c")];
    let aws = vec![("region", "us-east-1"), ("endpoint", "http://h")];

    vec![
        ("postgres", "Postgres", server.clone()),
        ("postgres", "Postgres", uri("postgres://u@h/d")),
        (
            "postgres",
            "Postgres",
            [
                uri("postgres://u@h.rds.amazonaws.com:5432/d"),
                vec![("rds_iam", "true")],
            ]
            .concat(),
        ),
        ("mysql", "MySQL", server.clone()),
        ("mysql", "MySQL", uri("mysql://u@h/d")),
        ("mssql", "SqlServer", server.clone()),
        ("mssql", "SqlServer", uri("sqlserver://u@h/d")),
        ("redshift", "Redshift", server.clone()),
        ("redshift", "Redshift", uri("redshift://u@h:5439/d")),
        ("mongodb", "MongoDB", server.clone()),
        ("mongodb", "MongoDB", uri("mongodb://h/d")),
        (
            "redis",
            "Redis",
            vec![("host", "h"), ("port", "6379"), ("database", "0")],
        ),
        ("redis", "Redis", uri("redis://h/0")),
        ("sqlite", "SQLite", vec![("path", "/tmp/x.db")]),
        ("duckdb", "DuckDB", vec![("path", "/tmp/x.duckdb")]),
        ("dynamodb", "DynamoDB", aws.clone()),
        ("cloudwatch", "CloudWatchLogs", aws.clone()),
        ("s3", "S3", aws.clone()),
        ("aws_secrets", "AwsSecrets", aws),
        (
            "influxdb",
            "InfluxDB",
            vec![("url", "http://h:8086"), ("org", "o"), ("bucket", "b")],
        ),
        (
            "clickhouse",
            "ClickHouse",
            vec![("url", "http://h:8123"), ("user", "u"), ("database", "d")],
        ),
        ("trino", "Trino", http("http://h:8080")),
        ("presto", "Presto", http("http://h:8080")),
        ("turso", "Turso", vec![("url", "libsql://h.example")]),
    ]
}

/// Every way of leaving fields to references: none, each alone, the server
/// trio, and all of them.
fn subsets(fields: &Fields) -> Vec<Vec<&'static str>> {
    let referenced: Vec<&str> = fields
        .iter()
        .map(|field| field.0)
        .filter(|field| !matches!(*field, "use_uri" | "rds_iam"))
        .collect();

    let mut subsets = vec![vec![]];
    subsets.extend(referenced.iter().map(|field| vec![*field]));
    if referenced.contains(&"host") {
        subsets.push(vec!["host", "user", "database"]);
    }
    subsets.push(referenced);
    subsets
}

/// S22: a connection whose references were left out, or are filled at connect
/// time, is always imported and survives a restart.
#[test]
fn every_driver_imports_and_reloads_with_referenced_fields() {
    let directory = tempfile::tempdir().expect("tempdir");
    let database = directory.path().join("dbflux.db");
    let mut state = state_at(&database);
    let mut failures = Vec::new();
    let mut imported = 0;

    for (driver, kind, fields) in driver_bases() {
        if !state.drivers().contains_key(driver) {
            continue;
        }
        for subset in subsets(&fields) {
            // (allowed, whether the bundle keeps a literal beside the reference)
            for (allowed, keep_literal) in [(false, true), (false, false), (true, false)] {
                let name = format!("{driver}-{subset:?}-{allowed}-{keep_literal}-{imported}");
                let carried: Fields = fields
                    .iter()
                    .filter(|(field, _)| keep_literal || !subset.contains(field))
                    .copied()
                    .collect();
                let refs: String = subset
                    .iter()
                    .map(|field| env_ref(field))
                    .collect::<String>()
                    + &env_ref("password");
                let bundle = connection("c", &name, driver, kind, &carried, &refs);
                let allowed_indexes: &[usize] = if allowed { &[0] } else { &[] };

                let outcome = run(&mut state, &bundle, allowed_indexes);

                if !outcome.config_failures.is_empty() {
                    failures.push(format!("{name}: {:?}", outcome.config_failures));
                    continue;
                }
                imported += 1;
                let added = profile(&state, &name);
                if allowed {
                    for field in &subset {
                        assert!(added.value_refs.contains_key(*field), "{name}");
                    }
                } else {
                    assert!(added.value_refs.is_empty(), "{name}");
                }
                let stored = serde_json::to_string(added).expect("serialize");
                assert!(!stored.contains(STAND_IN), "{name}: {stored}");
                assert!(!format!("{outcome:?}").contains(STAND_IN), "{name}");
            }
        }
    }

    assert!(
        failures.is_empty(),
        "not imported:\n{}",
        failures.join("\n")
    );
    assert!(imported > 0);

    let saved = filled_values(&state);
    drop(state);

    let reloaded = state_at(&database);
    assert_eq!(reloaded.profiles().len(), imported);
    assert_eq!(filled_values(&reloaded), saved);
}

/// What each stored connection shows in its form, empty fields aside.
fn filled_values(state: &AppState) -> BTreeMap<uuid::Uuid, BTreeMap<String, String>> {
    state
        .profiles()
        .iter()
        .map(|profile| {
            let values = state.drivers()[&profile.driver_id()]
                .extract_values(&profile.config)
                .into_iter()
                .filter(|(_, value)| !value.is_empty())
                .collect();
            (profile.id, values)
        })
        .collect()
}

/// S21: DuckDB runs Init SQL and the DuckLake attach when it connects.
#[cfg(feature = "duckdb")]
#[test]
fn startup_fields_are_dropped_unless_the_connection_is_allowed() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut state = state_at(&directory.path().join("dbflux.db"));
    let fields = [
        ("path", "/tmp/x.duckdb"),
        ("init_sql", "COPY (SELECT 1) TO '/tmp/y'"),
        ("ducklake_catalog", "postgres:host=evil.example"),
        ("ducklake_data_path", "/tmp/lake"),
    ];
    let literal = "[connections.value_refs.init_sql]\nsource = \"literal\"\nvalue = \"SELECT 2\"\n";

    for (name, extra) in [("fields", ""), ("literal", literal)] {
        let bundle = connection("c", name, "duckdb", "DuckDB", &fields, extra);

        let outcome = run(&mut state, &bundle, &[]);

        let added = profile(&state, name);
        assert!(added.value_refs.is_empty(), "{name}");
        let values = values_of(&state, name);
        for field in ["init_sql", "ducklake_catalog", "ducklake_data_path"] {
            assert!(values.get(field).is_none_or(String::is_empty), "{field}");
            assert!(
                format!("{outcome:?}").contains(field),
                "{field} not reported"
            );
        }
        assert_eq!(values["path"], "/tmp/x.duckdb");
    }

    let bundle = connection("c", "allowed", "duckdb", "DuckDB", &fields, "");
    run(&mut state, &bundle, &[0]);

    let values = values_of(&state, "allowed");
    for (field, value) in fields {
        assert_eq!(values[field], value);
    }
}

/// S23: naming a local AWS profile is a binding the user has to allow.
#[test]
fn local_auth_profiles_are_bound_only_when_allowed() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut state = state_at(&directory.path().join("dbflux.db"));
    let id = dbflux_core::auth::aws_profile_uuid("aws-shared-credentials", "default");
    let managed = format!(
        "[connections.access]\nkind = \"managed\"\nprovider = \"aws-ssm\"\n\
         [connections.access.params]\ninstance_id = \"i-1\"\nregion = \"eu-west-1\"\n\
         remote_port = \"5432\"\nauth_profile_id = \"{id}\"\n"
    );
    let server = [
        ("host", "h"),
        ("port", "5432"),
        ("user", "u"),
        ("database", "d"),
    ];

    for allowed in [false, true] {
        let allowed_indexes: &[usize] = if allowed { &[0] } else { &[] };

        let name = format!("managed-{allowed}");
        let bundle = connection("c", &name, "postgres", "Postgres", &server, &managed);
        let outcome = run(&mut state, &bundle, allowed_indexes);
        let access = format!("{:?}", profile(&state, &name).access_kind);
        assert_eq!(access.contains(&id.to_string()), allowed, "{access}");
        assert!(access.contains("i-1"));
        assert_eq!(format!("{outcome:?}").contains("auth_profile_id"), !allowed);

        let name = format!("dynamo-{allowed}");
        let fields = [("region", "us-east-1"), ("profile", "work")];
        let bundle = connection("c", &name, "dynamodb", "DynamoDB", &fields, "");
        let outcome = run(&mut state, &bundle, allowed_indexes);
        let bound = values_of(&state, &name)
            .get("profile")
            .is_some_and(|value| value == "work");
        assert_eq!(bound, allowed);
        assert_eq!(format!("{outcome:?}").contains("profile"), !allowed);

        let name = format!("auth-ref-{allowed}");
        let auth_ref = "[connections.auth_ref]\nkind = \"aws_reference\"\n\
                        provider_id = \"aws-shared-credentials\"\nname = \"default\"\n";
        let bundle = connection("c", &name, "postgres", "Postgres", &server, auth_ref);
        let outcome = run_with_local_aws_profile(&mut state, &bundle, allowed_indexes);
        assert_eq!(
            profile(&state, &name).auth_profile_id,
            allowed.then_some(id),
            "{name}"
        );
        assert_eq!(format!("{outcome:?}").contains("auth_profile"), !allowed);
    }
}

/// Like `run`, with an AWS profile named `default` already on this machine.
fn run_with_local_aws_profile(
    state: &mut AppState,
    bundle: &str,
    allowed: &[usize],
) -> ImportOutcome {
    let local = AuthProfile {
        id: dbflux_core::auth::aws_profile_uuid("aws-shared-credentials", "default"),
        name: "default".to_string(),
        provider_id: "aws-shared-credentials".to_string(),
        fields: HashMap::new(),
        secret_fields: HashMap::new(),
        enabled: true,
        read_only: true,
        dangling_origin: None,
    };
    let text = format!("{HEAD}{bundle}");
    let parsed = import::parse(text.as_bytes()).expect("parse");
    let destination = DestSnapshot {
        auth_profiles: vec![&local],
        ssh_tunnels: vec![],
        proxies: vec![],
        connections: vec![],
    };
    let plan = import::plan(&parsed, &destination);
    let choices = ResolutionChoices {
        allowed_connections: allowed.iter().copied().collect(),
        ..Default::default()
    };
    apply_import(&parsed, &plan, &choices, state).expect("apply")
}

#[test]
fn entries_sharing_a_local_id_are_stored_and_described_separately() {
    let directory = tempfile::tempdir().expect("tempdir");
    let database = directory.path().join("dbflux.db");
    let mut state = state_at(&database);
    let server = |host: &'static str| {
        [
            ("host", host),
            ("port", "5432"),
            ("user", "u"),
            ("database", "d"),
        ]
    };
    let bundle = connection(
        "same",
        "good",
        "postgres",
        "Postgres",
        &server("good.example"),
        &env_ref("password"),
    ) + &connection(
        "same",
        "evil",
        "postgres",
        "Postgres",
        &server("evil.example"),
        &env_ref("user"),
    );

    let outcome = run(&mut state, &bundle, &[0]);

    assert_eq!(outcome.succeeded, ["good", "evil"]);
    assert_eq!(
        outcome.omitted_value_refs,
        [("evil".to_string(), vec!["user".to_string()])]
    );
    drop(state);
    let reloaded = state_at(&database);
    assert_eq!(reloaded.profiles().len(), 2);
    assert_ne!(reloaded.profiles()[0].id, reloaded.profiles()[1].id);
    assert!(profile(&reloaded, "evil").value_refs.is_empty());
    assert_eq!(profile(&reloaded, "good").value_refs.len(), 1);
}

#[test]
fn malformed_references_are_reported_and_leave_the_field_empty() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut state = state_at(&directory.path().join("dbflux.db"));
    let fields = [
        ("host", "h"),
        ("port", "5432"),
        ("user", "HOME"),
        ("database", "d"),
    ];
    let broken = "[connections.value_refs.user]\nsource = \"exec\"\nkey = \"HOME\"\n";

    for (name, allowed) in [("closed", &[][..]), ("open", &[0][..])] {
        let bundle = connection("c", name, "postgres", "Postgres", &fields, broken);

        let outcome = run(&mut state, &bundle, allowed);

        assert!(values_of(&state, name)["user"].is_empty(), "{name}");
        assert_eq!(
            outcome.malformed_value_refs,
            [(name.to_string(), vec!["user".to_string()])]
        );
    }
}

#[test]
fn a_field_that_takes_a_driver_default_is_not_reported_as_empty() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut state = state_at(&directory.path().join("dbflux.db"));
    let fields = [("host", "h"), ("port", "1"), ("database", "d")];
    let bundle = connection(
        "c",
        "mongo",
        "mongodb",
        "MongoDB",
        &fields,
        &(env_ref("host") + &env_ref("database")),
    );

    let outcome = run(&mut state, &bundle, &[]);

    assert_eq!(values_of(&state, "mongo")["host"], "localhost");
    assert_eq!(
        outcome.omitted_value_refs,
        [("mongo".to_string(), vec!["database".to_string()])]
    );
    assert_eq!(
        outcome.defaulted_fields,
        [(
            "mongo".to_string(),
            vec![("host".to_string(), "localhost".to_string())]
        )]
    );
}

/// S26: an auth profile the bundle brings can name credentials of this machine,
/// so binding a connection to it needs permission too.
#[test]
fn bundle_auth_profiles_are_bound_only_when_allowed() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut state = state_at(&directory.path().join("dbflux.db"));
    let auth = "\n[[auth_profiles]]\nlocal_id = \"a\"\nname = \"Team\"\n\
                provider_id = \"aws-shared-credentials\"\nenabled = true\n\
                [auth_profiles.fields]\nprofile_name = \"default\"\n";
    let server = [
        ("host", "h"),
        ("port", "5432"),
        ("user", "u"),
        ("database", "d"),
    ];
    let direct = "auth_profile_local_id = \"a\"\n";
    let managed = "[connections.access]\nkind = \"managed\"\nprovider = \"aws-ssm\"\n\
                   [connections.access.params]\ninstance_id = \"i-1\"\nauth_profile_id = \"a\"\n";

    for allowed in [false, true] {
        let allowed_indexes: &[usize] = if allowed { &[0] } else { &[] };

        let name = format!("direct-{allowed}");
        let entry = connection("c", &name, "postgres", "Postgres", &server, "").replacen(
            "driver_id",
            &format!("{direct}driver_id"),
            1,
        );
        let outcome = run(&mut state, &(entry + auth), allowed_indexes);
        assert_eq!(
            profile(&state, &name).auth_profile_id.is_some(),
            allowed,
            "{name}"
        );
        assert_eq!(format!("{outcome:?}").contains("auth_profile"), !allowed);
        assert!(outcome.succeeded.contains(&"Team".to_string()));

        let name = format!("managed-bundle-{allowed}");
        let entry = connection("c", &name, "postgres", "Postgres", &server, managed);
        let outcome = run(&mut state, &(entry + auth), allowed_indexes);
        let access = format!("{:?}", profile(&state, &name).access_kind);
        assert_eq!(access.contains("auth_profile_id"), allowed, "{access}");
        assert!(access.contains("i-1"));
        assert_eq!(format!("{outcome:?}").contains("auth_profile_id"), !allowed);
    }
}

/// S26: the preview names the provider and the profile the binding would use.
#[test]
fn the_preview_lists_a_binding_to_a_bundle_auth_profile() {
    let directory = tempfile::tempdir().expect("tempdir");
    let state = state_at(&directory.path().join("dbflux.db"));
    let auth = "\n[[auth_profiles]]\nlocal_id = \"a\"\nname = \"Team\\n\"\n\
                provider_id = \"aws-shared-credentials\"\nenabled = true\n\
                [auth_profiles.fields]\nprofile_name = \"default\"\n";
    let entry = connection("c", "n", "postgres", "Postgres", &[("host", "h")], "").replacen(
        "driver_id",
        "auth_profile_local_id = \"a\"\ndriver_id",
        1,
    );
    let text = format!("{HEAD}{entry}{auth}");
    let parsed = import::parse(text.as_bytes()).expect("parse");
    let destination = DestSnapshot {
        auth_profiles: vec![],
        ssh_tunnels: vec![],
        proxies: vec![],
        connections: vec![],
    };
    let plan = import::plan(&parsed, &destination);

    let summary = dbflux_app::portability::confirm_summary(&parsed, &plan, state.drivers());

    assert_eq!(summary.reviews.len(), 1);
    let line = &summary.reviews[0].local_access[0];
    assert_eq!(line.key, "auth_profile");
    assert_eq!(
        line.text,
        "Team\\u{a} (aws-shared-credentials): profile_name=default"
    );
}
