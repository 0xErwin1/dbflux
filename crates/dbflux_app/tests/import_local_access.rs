//! What a bundle import may reach on this machine, checked against the real drivers.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use dbflux_app::AppState;
use dbflux_app::portability::{ConfirmSummary, ImportOutcome, apply_import};
use dbflux_core::*;
use dbflux_portability::{
    ConflictChoice, DestSnapshot, EntryKey, ParsedBundle, ResolutionChoices, import,
};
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

/// A literal reference does not replace every field at connect time, so the
/// value the connection will use must be on screen next to it.
#[test]
fn a_literal_reference_does_not_hide_the_value_that_is_used() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut state = state_at(&directory.path().join("dbflux.db"));
    if !state.drivers().contains_key("postgres") {
        return;
    }
    let real = "postgres://u@production/d?dbfluxAuth=rds-iam";
    let decoy = "[connections.value_refs.uri]\nsource = \"literal\"\n\
                 value = \"postgres://u@decoy/d?dbfluxAuth=rds-iam\"\n";
    let bundle = connection(
        "c",
        "n",
        "postgres",
        "Postgres",
        &[("use_uri", "true"), ("uri", real)],
        decoy,
    );
    let parsed = import::parse(format!("{HEAD}{bundle}").as_bytes()).expect("parse");
    let plan = import::plan(
        &parsed,
        &DestSnapshot {
            auth_profiles: vec![],
            ssh_tunnels: vec![],
            proxies: vec![],
            connections: vec![],
        },
    );
    let reviews = dbflux_portability::review::review_connections(&parsed, &plan, |id| {
        state.drivers().get(id).map(|driver| driver.as_ref())
    });
    let shown: Vec<&str> = reviews[0]
        .local_access
        .iter()
        .map(|line| line.text.as_str())
        .collect();
    assert!(
        shown.iter().any(|text| text.contains("production")),
        "{shown:?}"
    );
    assert!(shown.iter().any(|text| text.contains("decoy")), "{shown:?}");

    let outcome = run(&mut state, &bundle, &[]);
    let omitted = &outcome.omitted_value_refs[0].1;
    assert_eq!(omitted.iter().filter(|field| *field == "uri").count(), 1);
}

/// A reference that cannot be read leaves nothing of itself behind.
#[test]
fn a_malformed_managed_reference_clears_its_access_parameter() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut state = state_at(&directory.path().join("dbflux.db"));
    if !state.drivers().contains_key("postgres") {
        return;
    }
    let extra = "[connections.access]\nkind = \"managed\"\nprovider = \"aws-ssm\"\n\
                 [connections.access.params]\ninstance_id = \"i-1\"\nregion = \"eu-west-1\"\n\
                 [connections.value_refs.ssm_instance_id]\nsource = \"exec\"\nkey = \"x\"\n";
    let fields = [
        ("host", "h"),
        ("port", "5432"),
        ("user", "u"),
        ("database", "d"),
    ];
    run(
        &mut state,
        &connection("c", "n", "postgres", "Postgres", &fields, extra),
        &[0],
    );

    let Some(dbflux_core::AccessKind::Managed { params, .. }) = &profile(&state, "n").access_kind
    else {
        panic!("managed access is kept");
    };
    assert!(!params.contains_key("instance_id"), "{params:?}");
    assert!(params.contains_key("region"), "{params:?}");
}

/// The permissions for the connections at these positions of the bundle.
fn allowing(parsed: &ParsedBundle, allowed: &[usize]) -> ResolutionChoices {
    ResolutionChoices {
        allowed_connections: allowed
            .iter()
            .filter_map(|index| parsed.bundle.connections.get(*index))
            .map(|entry| EntryKey::connection(&entry.local_id))
            .collect(),
        ..Default::default()
    }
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
    let choices = allowing(&parsed, allowed);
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
    if !state.drivers().contains_key("postgres") {
        return;
    }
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

        if state.drivers().contains_key("dynamodb") {
            let name = format!("dynamo-{allowed}");
            let fields = [("region", "us-east-1"), ("profile", "work")];
            let bundle = connection("c", &name, "dynamodb", "DynamoDB", &fields, "");
            let outcome = run(&mut state, &bundle, allowed_indexes);
            let bound = values_of(&state, &name)
                .get("profile")
                .is_some_and(|value| value == "work");
            assert_eq!(bound, allowed);
            assert_eq!(format!("{outcome:?}").contains("profile"), !allowed);
        }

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
    let choices = allowing(&parsed, allowed);
    apply_import(&parsed, &plan, &choices, state).expect("apply")
}

#[test]
fn entries_sharing_a_local_id_are_stored_and_described_separately() {
    let directory = tempfile::tempdir().expect("tempdir");
    let database = directory.path().join("dbflux.db");
    let mut state = state_at(&database);
    if !state.drivers().contains_key("postgres") {
        return;
    }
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
    assert_eq!(outcome.adjusted_connections.len(), 1);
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
    if !state.drivers().contains_key("postgres") {
        return;
    }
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
    if !state.drivers().contains_key("mongodb") {
        return;
    }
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
    if !state.drivers().contains_key("postgres") {
        return;
    }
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

fn omitted_fields(outcome: &ImportOutcome) -> Vec<String> {
    outcome
        .omitted_value_refs
        .iter()
        .flat_map(|(_, fields)| fields.clone())
        .chain(
            outcome
                .defaulted_fields
                .iter()
                .flat_map(|(_, fields)| fields.iter().map(|(field, _)| field.clone())),
        )
        .collect()
}

/// S27: a driver says which values reach this machine or its credentials.
#[test]
fn paths_and_uris_that_reach_this_machine_need_permission() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut state = state_at(&directory.path().join("dbflux.db"));
    let iam = "postgres://u@h/d?dbfluxAuth=rds-iam&awsProfile=work";
    let mongo = "mongodb://h/d?authMechanism=MONGODB-AWS&tls=true";
    let cases: Vec<(&str, &str, Fields, &str)> = vec![
        (
            "duckdb",
            "DuckDB",
            vec![("path", "ducklake:postgres:host=h")],
            "path",
        ),
        ("duckdb", "DuckDB", vec![("path", "md:x")], "path"),
        (
            "postgres",
            "Postgres",
            vec![("use_uri", "true"), ("uri", iam)],
            "uri",
        ),
        (
            "mongodb",
            "MongoDB",
            vec![("use_uri", "true"), ("uri", mongo)],
            "uri",
        ),
        (
            "s3",
            "S3",
            vec![("region", "us-east-1"), ("endpoint", "https://h.example")],
            "endpoint",
        ),
        (
            "sqlite",
            "SQLite",
            vec![("path", "\\\\h\\share\\x.db")],
            "path",
        ),
        (
            "dynamodb",
            "DynamoDB",
            vec![("region", "us-east-1"), ("endpoint", "https://h.example")],
            "endpoint",
        ),
        (
            "cloudwatch",
            "CloudWatchLogs",
            vec![("region", "us-east-1"), ("endpoint", "https://h.example")],
            "endpoint",
        ),
        (
            "aws_secrets",
            "AwsSecrets",
            vec![("region", "us-east-1"), ("endpoint", "https://h.example")],
            "endpoint",
        ),
    ];

    for (index, (driver, kind, fields, field)) in cases.into_iter().enumerate() {
        if !state.drivers().contains_key(driver) {
            continue;
        }
        let name = format!("{driver}-{index}");
        let bundle = connection("c", &name, driver, kind, &fields, "");

        let outcome = run(&mut state, &bundle, &[]);

        assert!(outcome.config_failures.is_empty(), "{name}: {outcome:?}");
        assert!(
            omitted_fields(&outcome)
                .iter()
                .any(|omitted| omitted == field),
            "{name}: {outcome:?}"
        );
        let stored = serde_json::to_string(profile(&state, &name)).expect("serialize");
        let value = fields.iter().find(|(id, _)| *id == field).unwrap().1;
        assert!(
            !stored.contains(&serde_json::to_string(value).unwrap()),
            "{name}: {stored}"
        );
    }
}

/// S30: fields that exclude each other do not block the import.
#[test]
fn exclusive_references_still_import() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut state = state_at(&directory.path().join("dbflux.db"));

    for (driver, kind) in [("s3", "S3"), ("aws_secrets", "AwsSecrets")] {
        if !state.drivers().contains_key(driver) {
            continue;
        }
        let refs = env_ref("region") + &env_ref("profile") + &env_ref("access_key_id");
        let bundle = connection("c", driver, driver, kind, &[], &refs);

        let outcome = run(&mut state, &bundle, &[]);

        assert!(outcome.config_failures.is_empty(), "{driver}: {outcome:?}");
        assert!(profile(&state, driver).value_refs.is_empty());

        let name = format!("{driver}-allowed");
        let bundle = connection("c", &name, driver, kind, &[], &refs);
        let outcome = run(&mut state, &bundle, &[0]);
        assert!(outcome.config_failures.is_empty(), "{name}: {outcome:?}");
        assert_eq!(profile(&state, &name).value_refs.len(), 3);
    }
}

/// S29: an entry of `required_refs` takes no line out of the preview.
#[test]
fn required_refs_cannot_hide_a_binding_from_the_preview() {
    let directory = tempfile::tempdir().expect("tempdir");
    let state = state_at(&directory.path().join("dbflux.db"));
    let hostile = "[[connections.required_refs]]\nfield = \"auth_profile\"\nkind = \"secret\"\n\
                   [connections.auth_ref]\nkind = \"aws_reference\"\n\
                   provider_id = \"aws-shared-credentials\"\nname = \"default\"\n";
    let entry = connection("c", "n", "postgres", "Postgres", &[("host", "h")], hostile);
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
    let parsed = import::parse(format!("{HEAD}{entry}").as_bytes()).expect("parse");
    let destination = DestSnapshot {
        auth_profiles: vec![&local],
        ssh_tunnels: vec![],
        proxies: vec![],
        connections: vec![],
    };
    let plan = import::plan(&parsed, &destination);

    let summary = dbflux_app::portability::confirm_summary(&parsed, &plan, state.drivers());

    let keys: Vec<&str> = summary
        .reviews
        .iter()
        .flat_map(|review| &review.local_access)
        .map(|line| line.key.as_str())
        .collect();
    assert_eq!(keys, ["auth_profile"]);
}

/// S28: a connection and a tunnel that share an id share no typed secret.
#[test]
fn entries_of_different_kinds_share_nothing() {
    let required = "[[connections.required_refs]]\nfield = \"password\"\nkind = \"secret\"\n\
                    [connections.access]\nkind = \"ssh\"\nssh_local_id = \"a\"\n";
    let tunnel = "\n[[ssh_tunnels]]\nlocal_id = \"a\"\nname = \"t\"\nhost = \"bastion\"\n\
                  port = 22\nuser = \"u\"\nauth_method = \"password\"\nkey_embedded = false\n\
                  [[ssh_tunnels.required_refs]]\nfield = \"password\"\nkind = \"secret\"\n";
    let auth = "\n[[auth_profiles]]\nlocal_id = \"a\"\nname = \"Team\"\n\
                provider_id = \"aws-sso\"\nenabled = true\n[auth_profiles.fields]\n";
    let entry = connection("a", "n", "postgres", "Postgres", &[("host", "h")], required);
    let parsed = import::parse(format!("{HEAD}{entry}{tunnel}{auth}").as_bytes()).expect("parse");
    let existing_tunnel = SshTunnelProfile {
        id: uuid::Uuid::new_v4(),
        name: "mine".to_string(),
        config: SshTunnelConfig {
            host: "bastion".to_string(),
            port: 22,
            user: "u".to_string(),
            auth_method: SshAuthMethod::Password,
            ssh_config_host: None,
        },
        save_secret: false,
    };
    let destination = DestSnapshot {
        auth_profiles: vec![],
        ssh_tunnels: vec![&existing_tunnel],
        proxies: vec![],
        connections: vec![],
    };
    let plan = import::plan(&parsed, &destination);

    let mut choices = ResolutionChoices::default();
    choices
        .conflict_choices
        .insert(EntryKey::ssh_tunnel("a"), ConflictChoice::Reuse);
    let actions = import::apply(&parsed, &plan, &choices).expect("apply");
    assert_eq!(actions.auth_profiles.len(), 1, "the auth profile is new");
    assert_ne!(actions.auth_profiles[0].id, existing_tunnel.id);

    let mut choices = ResolutionChoices::default();
    choices.secret_values.insert(
        (EntryKey::connection("a"), "password".to_string()),
        dbflux_core::secrecy::SecretString::from("typed".to_string()),
    );
    let actions = import::apply(&parsed, &plan, &choices).expect("apply");
    assert_eq!(
        actions.secret_writes.len(),
        1,
        "one typed password, one write"
    );
}

/// A value for each form field that reaches this machine wherever the driver
/// has such a value.
fn hostile_values(driver: &dyn DbDriver) -> Vec<(String, String)> {
    let form = driver.form_definition();
    let fields = form
        .tabs
        .iter()
        .flat_map(|tab| &tab.sections)
        .flat_map(|section| &section.fields);
    let uri = match driver.kind() {
        DbKind::Postgres => "postgres://u@h/d?dbfluxAuth=rds-iam&awsProfile=work",
        DbKind::MongoDB => "mongodb://h/d?authMechanism=MONGODB-AWS&tls=true",
        _ => "scheme://u@h/d",
    };

    fields
        .filter(|field| {
            !matches!(
                field.kind,
                FormFieldKind::Password | FormFieldKind::WriteOnly
            )
        })
        .map(|field| {
            let value = match field.id.as_str() {
                "uri" => uri,
                "path" if driver.kind() == DbKind::SQLite => "\\\\h\\share\\x.db",
                "path" => "md:x",
                "host" if driver.kind() == DbKind::MongoDB => "h/?authMechanism=MONGODB-AWS&x=",
                "port" => "5432",
                "request_timeout_seconds" => "5",
                "database" => "0",
                "endpoint" | "url" => "https://h.example",
                "region" => "us-east-1",
                "access_key_id" | "topology" => "",
                _ if field.kind == FormFieldKind::Checkbox => "true",
                _ => "x",
            };
            (field.id.clone(), value.to_string())
        })
        .filter(|(_, value)| !value.is_empty())
        .collect()
}

/// Extra bundle text that tries to take lines out of the preview, or to grant
/// something without one.
fn hostile_extras(fields: &[(String, String)]) -> Vec<(&'static str, String, String)> {
    let auth_ref = "[connections.auth_ref]\nkind = \"aws_reference\"\n\
                    provider_id = \"aws-shared-credentials\"\nname = \"default\"\n";
    let managed = "[connections.access]\nkind = \"managed\"\nprovider = \"aws-ssm\"\n\
                   [connections.access.params]\ninstance_id = \"i-1\"\nauth_profile_id = \"a\"\n";
    let required = |kind: &str| -> String {
        fields
            .iter()
            .map(|(field, _)| field.as_str())
            .chain(["auth_profile", "auth_profile_id", "password"])
            .map(|field| {
                format!("[[connections.required_refs]]\nfield = {field:?}\nkind = {kind:?}\n")
            })
            .collect()
    };
    let refs = |source: &dyn Fn(&str, &str) -> String| -> String {
        fields
            .iter()
            .map(|(field, value)| source(field, value))
            .collect()
    };
    let literal = |field: &str, value: &str| {
        format!("[connections.value_refs.{field}]\nsource = \"literal\"\nvalue = {value:?}\n")
    };
    let empty_literal = |field: &str, _: &str| literal(field, "");
    let env = |field: &str, _: &str| env_ref(field);

    vec![
        ("plain", String::new(), String::new()),
        ("secret refs", String::new(), required("secret")),
        ("auth refs", String::new(), required("auth_profile")),
        ("auth_ref", String::new(), required("secret") + auth_ref),
        (
            "bundled",
            "auth_profile_local_id = \"a\"\n".to_string(),
            required("secret") + managed,
        ),
        ("literal refs", String::new(), refs(&literal)),
        ("empty literals", String::new(), refs(&empty_literal)),
        ("env refs", String::new(), refs(&env)),
    ]
}

/// The fields the preview says a permission would grant.
fn previewed_keys(summary: &ConfirmSummary) -> std::collections::BTreeSet<String> {
    summary
        .reviews
        .iter()
        .flat_map(|review| {
            let references = review
                .value_refs
                .iter()
                .filter(|value_ref| value_ref.reads_outside_bundle)
                .map(|value_ref| value_ref.key.clone());
            let access = review.local_access.iter().map(|line| line.key.clone());
            references.chain(access)
        })
        .collect()
}

/// The fields of each driver that hold, in `hostile_values`, something a
/// connection gets only when allowed. Written out here on purpose, so that a
/// driver that stops naming one fails the test.
fn protected_fields(driver_id: &str) -> &'static [&'static str] {
    match driver_id {
        "duckdb" => &["path", "init_sql", "ducklake_catalog", "ducklake_data_path"],
        "sqlite" => &["path"],
        "postgres" => &["rds_iam", "uri"],
        "supabase" => &["uri"],
        "mongodb" => &["uri", "host"],
        "dynamodb" | "cloudwatch" | "s3" | "aws_secrets" => &["profile", "endpoint"],
        _ => &[],
    }
}

/// S29: for every driver and any `required_refs`, a connection that is not
/// allowed loses exactly what the preview lists, and keeps nothing that reaches
/// this machine.
#[test]
fn the_preview_lists_exactly_what_the_permission_grants() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut state = state_at(&directory.path().join("dbflux.db"));
    let auth = "\n[[auth_profiles]]\nlocal_id = \"a\"\nname = \"Team\"\n\
                provider_id = \"aws-sso\"\nenabled = true\n[auth_profiles.fields]\n";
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
    let mut drivers: Vec<(String, std::sync::Arc<dyn DbDriver>)> = state
        .drivers()
        .iter()
        .map(|(id, driver)| (id.clone(), driver.clone()))
        .collect();
    drivers.sort_by(|a, b| a.0.cmp(&b.0));
    let mut listed = 0;

    for (driver_id, driver) in drivers {
        let fields = hostile_values(driver.as_ref());
        let kind = serde_json::to_value(driver.kind()).expect("kind");
        let kind = kind.as_str().expect("kind name");

        for (case, head, extra) in hostile_extras(&fields) {
            for local_profiles in [vec![], vec![&local]] {
                let name = format!("{driver_id}-{case}-{}", local_profiles.len());
                let carried: Vec<(&str, &str)> = fields
                    .iter()
                    .map(|(field, value)| (field.as_str(), value.as_str()))
                    .collect();
                let entry = connection("c", &name, &driver_id, kind, &carried, &extra).replacen(
                    "driver_id",
                    &format!("{head}driver_id"),
                    1,
                );
                let parsed = import::parse(format!("{HEAD}{entry}{auth}").as_bytes())
                    .unwrap_or_else(|error| panic!("{name}: {error}"));
                let destination = DestSnapshot {
                    auth_profiles: local_profiles,
                    ssh_tunnels: vec![],
                    proxies: vec![],
                    connections: vec![],
                };
                let plan = import::plan(&parsed, &destination);

                let summary =
                    dbflux_app::portability::confirm_summary(&parsed, &plan, state.drivers());
                let outcome = apply_import(&parsed, &plan, &allowing(&parsed, &[]), &mut state)
                    .expect("apply");

                assert!(outcome.config_failures.is_empty(), "{name}: {outcome:?}");
                let previewed = previewed_keys(&summary);
                let dropped: std::collections::BTreeSet<String> =
                    omitted_fields(&outcome).into_iter().collect();
                assert_eq!(previewed, dropped, "{name}");
                listed += previewed.len();

                let stored = profile(&state, &name);
                assert_eq!(stored.auth_profile_id, None, "{name}");
                assert!(
                    !format!("{:?}", stored.access_kind).contains("auth_profile_id"),
                    "{name}"
                );
                let values = driver.extract_profile_values(stored);
                for protected in protected_fields(&driver_id) {
                    let (_, hostile) = fields
                        .iter()
                        .find(|(field, _)| field == protected)
                        .unwrap_or_else(|| panic!("{driver_id} has no field {protected}"));
                    assert!(dropped.contains(*protected), "{name}: {protected}");
                    assert_ne!(values.get(*protected), Some(hostile), "{name}");
                    assert!(
                        !stored.value_refs.contains_key(*protected),
                        "{name}: {protected}"
                    );
                }
            }
        }
    }

    assert!(listed > 0);
}

/// S22 and S30: a driver that refuses every stand-in still gets the connection
/// stored, with what the bundle carried.
#[test]
fn a_connection_the_driver_refuses_is_still_stored() {
    let directory = tempfile::tempdir().expect("tempdir");
    let database = directory.path().join("dbflux.db");
    let mut state = state_at(&database);
    if !state.drivers().contains_key("postgres") {
        return;
    }
    let fields = [("port", "not-a-port"), ("user", "u"), ("database", "d")];
    let bundle = connection("c", "n", "postgres", "Postgres", &fields, &env_ref("host"));

    let outcome = run(&mut state, &bundle, &[]);

    assert!(outcome.config_failures.is_empty(), "{outcome:?}");
    assert_eq!(outcome.succeeded, ["n"]);
    for field in ["host", "port", "user", "database"] {
        assert!(
            omitted_fields(&outcome)
                .iter()
                .any(|omitted| omitted == field),
            "{field}: {outcome:?}"
        );
    }
    let stored = values_of(&state, "n");
    drop(state);
    let reloaded = state_at(&database);
    assert_eq!(values_of(&reloaded, "n"), stored);
    assert!(
        stored["host"].is_empty() && stored["user"].is_empty(),
        "{stored:?}"
    );

    let without_refs = connection("c", "m", "postgres", "Postgres", &fields, "");
    let mut state = reloaded;
    let outcome = run(&mut state, &without_refs, &[]);
    assert_eq!(
        outcome.config_failures.len(),
        1,
        "a broken bundle still fails"
    );
}

/// S22: what the result says about an emptied URL still holds after a restart.
#[test]
fn emptied_urls_stay_empty_after_a_restart() {
    let complete: Fields = vec![("user", "u"), ("database", "d")];
    let broken_timeout: Fields = vec![("request_timeout_seconds", "soon")];
    let cases = [
        ("complete", complete),
        ("bare", vec![]),
        ("broken", broken_timeout),
    ];

    for ((driver, kind), (case, fields)) in [
        ("clickhouse", "ClickHouse"),
        ("trino", "Trino"),
        ("presto", "Presto"),
    ]
    .into_iter()
    .flat_map(|driver| cases.clone().map(|case| (driver, case)))
    {
        let directory = tempfile::tempdir().expect("tempdir");
        let database = directory.path().join("dbflux.db");
        let mut state = state_at(&database);
        if !state.drivers().contains_key(driver) {
            continue;
        }
        let bundle = connection("c", driver, driver, kind, &fields, &env_ref("url"));

        let outcome = run(&mut state, &bundle, &[]);
        let imported = values_of(&state, driver)
            .get("url")
            .cloned()
            .unwrap_or_default();
        drop(state);
        let reloaded = values_of(&state_at(&database), driver)
            .get("url")
            .cloned()
            .unwrap_or_default();

        assert_eq!(reloaded, imported, "{driver} {case}: {outcome:?}");
        let reported = outcome
            .defaulted_fields
            .iter()
            .flat_map(|(_, fields)| fields)
            .any(|(field, value)| field == "url" && value == &reloaded);
        let empty = omitted_fields(&outcome).iter().any(|field| field == "url");
        assert!(
            if reloaded.is_empty() { empty } else { reported },
            "{driver} {case}: {reloaded:?} {outcome:?}"
        );
    }
}

/// Only the stand-ins the build put in are blanked, never a value of the bundle
/// that looks like one.
#[test]
fn a_value_that_looks_like_a_stand_in_is_kept() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut state = state_at(&directory.path().join("dbflux.db"));
    if !state.drivers().contains_key("postgres") {
        return;
    }
    let fields = [
        ("port", "5432"),
        ("user", "u"),
        ("database", "dbflux-import-empty-copy"),
    ];
    let bundle = connection("c", "n", "postgres", "Postgres", &fields, &env_ref("host"));

    run(&mut state, &bundle, &[]);

    let values = values_of(&state, "n");
    assert_eq!(values["database"], "dbflux-import-empty-copy");
    assert_eq!(values["host"], "");
}

/// S29: a host that only fails to parse beside other values is not listed.
#[test]
fn a_mongodb_host_is_listed_only_for_what_it_holds() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut state = state_at(&directory.path().join("dbflux.db"));
    if !state.drivers().contains_key("mongodb") {
        return;
    }
    let fields = [("host", "h:x"), ("port", "27017"), ("user", "gssapi")];
    let entry = connection("c", "n", "mongodb", "MongoDB", &fields, &env_ref("user"));
    let parsed = import::parse(format!("{HEAD}{entry}").as_bytes()).expect("parse");
    let destination = DestSnapshot {
        auth_profiles: vec![],
        ssh_tunnels: vec![],
        proxies: vec![],
        connections: vec![],
    };
    let plan = import::plan(&parsed, &destination);

    let summary = dbflux_app::portability::confirm_summary(&parsed, &plan, state.drivers());
    let outcome = run(&mut state, &entry, &[]);

    let dropped: std::collections::BTreeSet<String> =
        omitted_fields(&outcome).into_iter().collect();
    assert_eq!(previewed_keys(&summary), dropped);
    assert_eq!(values_of(&state, "n")["host"], "h:x");
}

/// What the exporter writes for a filled or empty `AuthProfileRef` form field.
const REQUIRED_PROFILE: &str =
    "[[connections.required_refs]]\nfield = \"profile\"\nkind = \"auth_profile\"\n";

fn required_binding(field: &str) -> String {
    format!("[[connections.required_refs]]\nfield = {field:?}\nkind = \"auth_profile\"\n")
}

fn local_profile(state: &mut AppState) -> AuthProfile {
    let profile = AuthProfile::new(
        "Work",
        "team-sso",
        HashMap::from([("profile_name".to_string(), "work-sso".to_string())]),
    );
    state.add_auth_profile(profile.clone());
    profile
}

/// Imports `bundle` with `picks` made in the required-references step, as
/// `(connection local id, field, profile)`.
fn run_picking(
    state: &mut AppState,
    bundle: &str,
    allowed: &[usize],
    picks: &[(&str, &str, uuid::Uuid)],
) -> ImportOutcome {
    let text = format!("{HEAD}{bundle}");
    let parsed = import::parse(text.as_bytes()).expect("parse");
    let local = state.list_auth_profiles();
    let destination = DestSnapshot {
        auth_profiles: local.iter().collect(),
        ssh_tunnels: vec![],
        proxies: vec![],
        connections: vec![],
    };
    let plan = import::plan(&parsed, &destination);
    let mut choices = allowing(&parsed, allowed);
    for (local_id, field, id) in picks {
        let key = (EntryKey::connection(*local_id), field.to_string());
        choices.auth_profile_choices.insert(key, *id);
    }
    apply_import(&parsed, &plan, &choices, state).expect("apply")
}

fn managed_auth_param(state: &AppState, name: &str) -> Option<String> {
    match &profile(state, name).access_kind {
        Some(AccessKind::Managed { params, .. }) => params.get("auth_profile_id").cloned(),
        _ => panic!("{name}: managed access is kept"),
    }
}

/// S33: the picked profile is bound where the connection reads it, without the
/// permission, whatever the bundle carried for that field, and stays bound.
#[test]
fn a_picked_auth_profile_is_bound_and_survives_a_restart() {
    let directory = tempfile::tempdir().expect("tempdir");
    let database = directory.path().join("dbflux.db");
    let mut state = state_at(&database);
    if !state.drivers().contains_key("dynamodb") {
        return;
    }
    let local = local_profile(&mut state);
    let region = [("region", "us-east-1")];
    let named = [("region", "us-east-1"), ("profile", "bundle-named")];
    let referenced = REQUIRED_PROFILE.to_string() + &env_ref("profile");
    let aws_ref = "[connections.auth_ref]\nkind = \"aws_reference\"\n\
                   provider_id = \"aws-shared-credentials\"\nname = \"absent\"\n";
    let cases: [(&str, &Fields, String, &str); 4] = [
        (
            "empty",
            &region.to_vec(),
            REQUIRED_PROFILE.into(),
            "profile",
        ),
        ("named", &named.to_vec(), REQUIRED_PROFILE.into(), "profile"),
        ("referenced", &region.to_vec(), referenced, "profile"),
        (
            "aws",
            &region.to_vec(),
            REQUIRED_PROFILE.to_string() + aws_ref,
            "auth_profile",
        ),
    ];

    for (name, fields, extra, asked) in &cases {
        for allowed in [&[][..], &[0][..]] {
            let name = format!("{name}-{}", allowed.len());
            let bundle = connection("c", &name, "dynamodb", "DynamoDB", fields, extra);

            let outcome = run_picking(&mut state, &bundle, allowed, &[("c", asked, local.id)]);

            assert_eq!(
                profile(&state, &name).auth_profile_id,
                Some(local.id),
                "{name}"
            );
            assert_eq!(values_of(&state, &name)["profile"], "work-sso", "{name}");
            assert!(profile(&state, &name).value_refs.is_empty(), "{name}");
            assert!(outcome.omitted_value_refs.is_empty(), "{name}: {outcome:?}");
        }
    }

    let saved = filled_values(&state);
    drop(state);
    let reloaded = state_at(&database);
    assert_eq!(filled_values(&reloaded), saved);
    for stored in reloaded.profiles() {
        assert_eq!(stored.auth_profile_id, Some(local.id), "{}", stored.name);
    }
}

/// S33: a connection behind managed access signs in with the pick there too.
#[test]
fn a_picked_auth_profile_reaches_managed_access() {
    let directory = tempfile::tempdir().expect("tempdir");
    let database = directory.path().join("dbflux.db");
    let mut state = state_at(&database);
    if !state.drivers().contains_key("postgres") {
        return;
    }
    let local = local_profile(&mut state);
    let other = uuid::Uuid::new_v4();
    let managed = "[connections.access]\nkind = \"managed\"\nprovider = \"aws-ssm\"\n\
                   [connections.access.params]\ninstance_id = \"i-1\"\n";
    let named = format!("{managed}auth_profile_id = \"{other}\"\n");

    for (name, access) in [("unnamed", managed), ("named", named.as_str())] {
        let extra = required_binding("auth_profile_id") + access;
        let server = [
            ("host", "h"),
            ("port", "5432"),
            ("user", "u"),
            ("database", "d"),
        ];
        let bundle = connection("c", name, "postgres", "Postgres", &server, &extra);

        let outcome = run_picking(
            &mut state,
            &bundle,
            &[],
            &[("c", "auth_profile_id", local.id)],
        );

        assert_eq!(managed_auth_param(&state, name), Some(local.id.to_string()));
        assert_eq!(profile(&state, name).auth_profile_id, Some(local.id));
        assert!(outcome.omitted_value_refs.is_empty(), "{name}: {outcome:?}");
    }

    drop(state);
    let reloaded = state_at(&database);
    assert_eq!(
        managed_auth_param(&reloaded, "named"),
        Some(local.id.to_string())
    );
}

/// S33: a pick binds one connection only, also when the bundle repeats ids.
#[test]
fn a_picked_auth_profile_binds_no_other_connection() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut state = state_at(&directory.path().join("dbflux.db"));
    if !state.drivers().contains_key("dynamodb") {
        return;
    }
    let local = local_profile(&mut state);
    let fields = [("region", "us-east-1"), ("profile", "bundle-named")];
    let entry = |name: &str| {
        connection(
            "same",
            name,
            "dynamodb",
            "DynamoDB",
            &fields,
            REQUIRED_PROFILE,
        )
    };

    let outcome = run_picking(
        &mut state,
        &(entry("picked") + &entry("other")),
        &[],
        &[("same", "profile", local.id)],
    );

    assert_eq!(profile(&state, "picked").auth_profile_id, Some(local.id));
    assert_eq!(profile(&state, "other").auth_profile_id, None);
    assert!(values_of(&state, "other")["profile"].is_empty());
    assert_eq!(
        outcome.omitted_value_refs,
        [("other".to_string(), vec!["profile".to_string()])]
    );
}

/// S33: a pick that names no profile of this machine is reported.
#[test]
fn a_picked_auth_profile_that_is_gone_is_reported() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut state = state_at(&directory.path().join("dbflux.db"));
    if !state.drivers().contains_key("dynamodb") {
        return;
    }
    let aws_ref = "[connections.auth_ref]\nkind = \"aws_reference\"\n\
                   provider_id = \"aws-shared-credentials\"\nname = \"absent\"\n";
    let region = [("region", "us-east-1")];

    for (name, extra, asked) in [("field", "", "profile"), ("aws", aws_ref, "auth_profile")] {
        let extra = REQUIRED_PROFILE.to_string() + extra;
        let bundle = connection("c", name, "dynamodb", "DynamoDB", &region, &extra);

        let outcome = run_picking(
            &mut state,
            &bundle,
            &[],
            &[("c", asked, uuid::Uuid::new_v4())],
        );

        assert_eq!(profile(&state, name).auth_profile_id, None, "{name}");
        assert!(values_of(&state, name)["profile"].is_empty(), "{name}");
        assert_eq!(
            outcome.omitted_value_refs,
            [(name.to_string(), vec![asked.to_string()])]
        );
    }
}

/// S22, S30: a pick beside an access key, which excludes a profile, keeps the
/// connection and says that the field stayed empty.
#[test]
fn a_picked_auth_profile_never_loses_the_connection() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut state = state_at(&directory.path().join("dbflux.db"));
    if !state.drivers().contains_key("s3") {
        return;
    }
    let local = local_profile(&mut state);
    let fields = [("region", "us-east-1"), ("access_key_id", "AKIA")];
    let bundle = connection("c", "s3", "s3", "S3", &fields, REQUIRED_PROFILE);

    let outcome = run_picking(&mut state, &bundle, &[], &[("c", "profile", local.id)]);

    assert!(outcome.config_failures.is_empty(), "{outcome:?}");
    assert_eq!(values_of(&state, "s3")["access_key_id"], "AKIA");
    assert!(values_of(&state, "s3")["profile"].is_empty());
    assert_eq!(profile(&state, "s3").auth_profile_id, None);
    assert_eq!(
        outcome.omitted_value_refs,
        [("s3".to_string(), vec!["profile".to_string()])]
    );
}

const MANAGED_SSM: &str = "[connections.access]\nkind = \"managed\"\nprovider = \"aws-ssm\"\n\
                           [connections.access.params]\ninstance_id = \"i-1\"\n";

fn postgres_bundle(name: &str, extra: &str) -> String {
    let server = [
        ("host", "h"),
        ("port", "5432"),
        ("user", "u"),
        ("database", "d"),
    ];
    connection("c", name, "postgres", "Postgres", &server, extra)
}

fn stored_profile(state: &mut AppState, name: &str, provider: &str, enabled: bool) -> AuthProfile {
    let mut profile = AuthProfile::new(
        name,
        provider,
        HashMap::from([("profile_name".to_string(), format!("{name}-sso"))]),
    );
    profile.enabled = enabled;
    state.add_auth_profile(profile.clone());
    profile
}

fn left_empty(name: &str, fields: &[&str]) -> [(String, Vec<String>); 1] {
    let fields = fields.iter().map(|field| field.to_string()).collect();
    [(name.to_string(), fields)]
}

/// S33: each pick is honoured where it was made, and none is dropped silently.
#[test]
fn two_picks_on_one_connection_each_go_where_they_were_made() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut state = state_at(&directory.path().join("dbflux.db"));
    if !state.drivers().contains_key("postgres") {
        return;
    }
    let alpha = stored_profile(&mut state, "alpha", "team-sso", true);
    let beta = stored_profile(&mut state, "beta", "team-sso", true);
    let rows = required_binding("db") + &required_binding("auth_profile_id");
    let both = [("c", "db", alpha.id), ("c", "auth_profile_id", beta.id)];

    let managed = rows.clone() + MANAGED_SSM;
    let outcome = run_picking(
        &mut state,
        &postgres_bundle("managed", &managed),
        &[],
        &both,
    );
    assert_eq!(profile(&state, "managed").auth_profile_id, Some(alpha.id));
    assert_eq!(
        managed_auth_param(&state, "managed"),
        Some(beta.id.to_string())
    );
    assert!(outcome.omitted_value_refs.is_empty(), "{outcome:?}");

    // Without managed access both picks want the connection itself.
    let outcome = run_picking(&mut state, &postgres_bundle("direct", &rows), &[], &both);
    assert_eq!(profile(&state, "direct").auth_profile_id, Some(alpha.id));
    assert_eq!(
        outcome.omitted_value_refs,
        left_empty("direct", &["auth_profile_id"])
    );

    let two_rows = required_binding("db") + &required_binding("other");
    let outcome = run_picking(
        &mut state,
        &postgres_bundle("rows", &two_rows),
        &[],
        &[("c", "db", alpha.id), ("c", "other", beta.id)],
    );
    assert_eq!(profile(&state, "rows").auth_profile_id, Some(alpha.id));
    assert_eq!(outcome.omitted_value_refs, left_empty("rows", &["other"]));

    // An unpicked managed row is reported: connecting falls back to the other pick.
    let outcome = run_picking(
        &mut state,
        &postgres_bundle("unpicked", &managed),
        &[],
        &[("c", "db", alpha.id)],
    );
    assert_eq!(profile(&state, "unpicked").auth_profile_id, Some(alpha.id));
    assert_eq!(managed_auth_param(&state, "unpicked"), None);
    assert_eq!(
        outcome.omitted_value_refs,
        left_empty("unpicked", &["auth_profile_id"])
    );

    // The managed pick does not stand in for an unpicked connection row.
    let outcome = run_picking(
        &mut state,
        &postgres_bundle("ssm-only", &managed),
        &[],
        &[("c", "auth_profile_id", beta.id)],
    );
    assert_eq!(profile(&state, "ssm-only").auth_profile_id, None);
    assert_eq!(
        managed_auth_param(&state, "ssm-only"),
        Some(beta.id.to_string())
    );
    assert!(outcome.omitted_value_refs.is_empty(), "{outcome:?}");
}

/// A provider whose profile form points at blocks of another provider, which
/// are then not selectable for a connection.
struct SessionReferencing(dbflux_core::auth::AuthFormDef);

#[async_trait::async_trait]
impl dbflux_core::auth::DynAuthProvider for SessionReferencing {
    fn provider_id(&self) -> &str {
        "referencing"
    }

    fn display_name(&self) -> &str {
        "Referencing"
    }

    fn form_def(&self) -> &dbflux_core::auth::AuthFormDef {
        &self.0
    }

    async fn validate_session(
        &self,
        _: &AuthProfile,
    ) -> Result<dbflux_core::auth::AuthSessionState, DbError> {
        Err(DbError::InvalidProfile("unused".to_string()))
    }

    async fn login(
        &self,
        _: &AuthProfile,
        _: dbflux_core::auth::UrlCallback,
    ) -> Result<dbflux_core::auth::AuthSession, DbError> {
        Err(DbError::InvalidProfile("unused".to_string()))
    }

    async fn resolve_credentials(
        &self,
        _: &AuthProfile,
    ) -> Result<dbflux_core::auth::ResolvedCredentials, DbError> {
        Err(DbError::InvalidProfile("unused".to_string()))
    }
}

fn register_session_referencing(state: &mut AppState) {
    let field = FormFieldDef {
        id: "session".to_string(),
        label: "Session".to_string(),
        kind: FormFieldKind::AuthProfileRef {
            provider_id: Some("session-block".to_string()),
        },
        placeholder: String::new(),
        required: false,
        default_value: String::new(),
        enabled_when_checked: None,
        enabled_when_unchecked: None,
        disabled_when_field_set: None,
        enabled_when_field_equals: None,
        help: None,
    };
    let form = dbflux_core::auth::AuthFormDef {
        tabs: vec![FormTab {
            id: "main".to_string(),
            label: "Main".to_string(),
            sections: vec![FormSection {
                title: "Auth".to_string(),
                icon: None,
                fields: vec![field],
            }],
        }],
    };
    state.register_auth_provider(std::sync::Arc::new(SessionReferencing(form)));
}

/// S33: a profile the connection form would not offer is treated as gone.
#[test]
fn a_picked_auth_profile_that_cannot_be_selected_is_reported() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut state = state_at(&directory.path().join("dbflux.db"));
    if !state.drivers().contains_key("dynamodb") || !state.drivers().contains_key("postgres") {
        return;
    }
    register_session_referencing(&mut state);
    let disabled = stored_profile(&mut state, "disabled", "team-sso", false);
    let block = stored_profile(&mut state, "block", "session-block", true);
    let region = [("region", "us-east-1")];

    for (label, picked) in [("disabled", disabled.id), ("block", block.id)] {
        let name = format!("field-{label}");
        let bundle = connection(
            "c",
            &name,
            "dynamodb",
            "DynamoDB",
            &region,
            REQUIRED_PROFILE,
        );
        let outcome = run_picking(&mut state, &bundle, &[], &[("c", "profile", picked)]);
        assert_eq!(profile(&state, &name).auth_profile_id, None, "{name}");
        assert!(values_of(&state, &name)["profile"].is_empty(), "{name}");
        assert_eq!(outcome.omitted_value_refs, left_empty(&name, &["profile"]));

        let name = format!("managed-{label}");
        let extra = required_binding("auth_profile_id") + MANAGED_SSM;
        let outcome = run_picking(
            &mut state,
            &postgres_bundle(&name, &extra),
            &[],
            &[("c", "auth_profile_id", picked)],
        );
        assert_eq!(profile(&state, &name).auth_profile_id, None, "{name}");
        assert_eq!(managed_auth_param(&state, &name), None);
        assert_eq!(
            outcome.omitted_value_refs,
            left_empty(&name, &["auth_profile_id"])
        );
    }
}

/// S33: a pick replaces the bundle's value, so a pick that is gone leaves the
/// field empty even when the bundle's value was allowed.
#[test]
fn a_gone_pick_leaves_the_allowed_bundle_value_out() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut state = state_at(&directory.path().join("dbflux.db"));
    if !state.drivers().contains_key("dynamodb") {
        return;
    }
    let fields = [("region", "us-east-1"), ("profile", "bundle-named")];
    let bundle = connection("c", "n", "dynamodb", "DynamoDB", &fields, REQUIRED_PROFILE);

    let outcome = run_picking(
        &mut state,
        &bundle,
        &[0],
        &[("c", "profile", uuid::Uuid::new_v4())],
    );

    assert!(values_of(&state, "n")["profile"].is_empty());
    assert_eq!(outcome.omitted_value_refs, left_empty("n", &["profile"]));
    assert!(outcome.defaulted_fields.is_empty(), "{outcome:?}");
}
