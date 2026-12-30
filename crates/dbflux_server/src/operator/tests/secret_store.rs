//! The stores of an AWS Secrets Manager connection over the tunnel: what each
//! request of `SecretStoreSource` meets on the machine, through the wire
//! protocol. Requests are written as the JSON a desktop sends.

use dbflux_core::{DbConfig, EnvironmentRule};
use serde_json::{Value as Json, json};

use super::copy_secrets::{RECORDS, capture_logs};
use super::harness::{FakeDatabase, Harness, Peer, ProfileSetup};
use super::vault::{FLAT, MARKER, TREE};

fn setup() -> ProfileSetup {
    ProfileSetup {
        name: Some("prod-vault"),
        aws_stores: true,
        ..ProfileSetup::default()
    }
}

async fn open(setup: ProfileSetup) -> (Harness, Peer, String) {
    let harness = Harness::start_with(FakeDatabase::new(), setup).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    (harness, peer, session)
}

async fn send(peer: &mut Peer, session: &str, request: Json) -> Json {
    let body = json!({"SecretStore": request});
    peer.call(json!({"op": "driver_request", "session_id": session, "body": body}))
        .await
}

/// One request, what it is rated at, what reaches the store and the action of
/// its audit row.
struct Case {
    request: Json,
    class: &'static str,
    call: &'static str,
    action: &'static str,
    object: (&'static str, &'static str),
}

fn case(
    request: Json,
    (class, action): (&'static str, &'static str),
    call: &'static str,
    object: (&'static str, &'static str),
) -> Case {
    Case {
        request,
        class,
        call,
        action,
        object,
    }
}

fn on(store: &str, name: &str) -> Json {
    json!({"store_id": store, "name": name})
}

fn reads() -> Vec<Case> {
    let generic = ("Read", "operator_driver_request");
    vec![
        case(
            json!({"List": {"store_id": FLAT, "request": {"recursive": false}}}),
            generic,
            "list",
            (FLAT, ""),
        ),
        case(
            json!({"Describe": on(FLAT, "app/db")}),
            generic,
            "describe:app/db",
            (FLAT, "app/db"),
        ),
        case(
            json!({"Versions": on(FLAT, "app/db")}),
            generic,
            "list_versions:app/db",
            (FLAT, "app/db"),
        ),
        case(
            json!({"GetValue": {"store_id": FLAT, "name": "app/db", "version": null}}),
            ("Read", "secret_value_retrieved"),
            "get_value:app/db",
            (FLAT, "app/db"),
        ),
    ]
}

fn value_writes() -> Vec<Case> {
    vec![
        case(
            json!({"PutValue": {
                "store_id": FLAT, "name": "app/db", "payload": {"Text": MARKER}, "stage": null,
            }}),
            ("Write", "secret_value_written"),
            "put_value:app/db:true",
            (FLAT, "app/db"),
        ),
        case(
            json!({"Create": {"store_id": TREE, "request": {
                "name": "/app/new", "payload": {"Text": MARKER}, "description": null,
                "value_type": null, "tier": null, "encryption_key": null, "tags": [],
            }}}),
            ("Write", "secret_created"),
            "create_secret:/app/new:true",
            (TREE, "/app/new"),
        ),
    ]
}

fn metadata_writes() -> Vec<Case> {
    vec![
        case(
            json!({"RollBack": {"store_id": FLAT, "request": {"name": "app/db", "version_id": "v1"}}}),
            ("Write", "secret_rolled_back"),
            "roll_back:app/db",
            (FLAT, "app/db"),
        ),
        case(
            json!({"Restore": on(FLAT, "app/db")}),
            ("Write", "secret_restored"),
            "restore_secret:app/db",
            (FLAT, "app/db"),
        ),
        case(
            json!({"RotateNow": on(FLAT, "app/db")}),
            ("Write", "secret_rotation_started"),
            "rotate_now:app/db",
            (FLAT, "app/db"),
        ),
        case(
            json!({"UpdateRotation": {"store_id": FLAT, "update": {
                "name": "app/db", "enabled": true, "schedule": "rate(30 days)",
                "window": null, "function": null,
            }}}),
            ("Write", "secret_rotation_updated"),
            "update_rotation:app/db",
            (FLAT, "app/db"),
        ),
        case(
            json!({"UpdateTags": {"store_id": FLAT, "update": {
                "name": "app/db", "set": [{"key": "team", "value": "data"}], "remove": [],
            }}}),
            ("Write", "secret_tags_updated"),
            "update_tags:app/db",
            (FLAT, "app/db"),
        ),
        case(
            json!({"UpdateDescription": {"store_id": FLAT, "update": {
                "name": "app/db", "description": "the database",
            }}}),
            ("Write", "secret_description_updated"),
            "update_description:app/db",
            (FLAT, "app/db"),
        ),
    ]
}

fn removals() -> Vec<Case> {
    vec![
        case(
            json!({"Delete": {"store_id": FLAT, "request": {
                "Scheduled": {"name": "app/db", "recovery_window_days": 7},
            }}}),
            ("Destructive", "secret_delete_scheduled"),
            "delete_secret:app/db",
            (FLAT, "app/db"),
        ),
        case(
            json!({"Delete": {"store_id": TREE, "request": {
                "Irreversible": {"name": "/app/old", "confirmation": "/app/old"},
            }}}),
            ("AdminDestructive", "secret_deleted"),
            "delete_secret:/app/old",
            (TREE, "/app/old"),
        ),
    ]
}

fn writes() -> Vec<Case> {
    let mut cases = value_writes();
    cases.extend(metadata_writes());
    cases.extend(removals());
    cases
}

async fn last_row(harness: &Harness) -> dbflux_audit::AuditEventDto {
    harness
        .audit_rows()
        .await
        .into_iter()
        .max_by_key(|row| row.id)
        .expect("an audit row")
}

#[tokio::test]
async fn every_request_runs_at_its_rating_and_is_audited_as_on_the_desktop() {
    let (harness, mut peer, session) = open(setup()).await;

    for case in reads().into_iter().chain(writes()) {
        let answer = send(&mut peer, &session, case.request.clone()).await;
        assert_eq!(answer["type"], "driver_response", "{answer}");
        assert_eq!(answer["classification"], case.class, "{answer}");
        assert!(
            answer["body"]["SecretStore"]["Failed"].is_null(),
            "{answer}"
        );
        assert!(
            harness
                .database
                .vault
                .calls()
                .contains(&case.call.to_string()),
            "{}: {:?}",
            case.call,
            harness.database.vault.calls()
        );

        let row = last_row(&harness).await;
        assert_eq!(row.action.as_deref(), Some(case.action), "{row:?}");
        assert_eq!(row.actor_id, "operator-uid-4242", "{row:?}");
        let details: Json =
            serde_json::from_str(row.details_json.as_deref().expect("details")).expect("json");
        assert_eq!(details["classification"], case.class, "{row:?}");
        assert_eq!(
            details["target"]["name"].as_str().unwrap_or(""),
            case.object.1
        );
        if case.action.starts_with("secret_") {
            assert_eq!(row.category.as_deref(), Some("secret_store"), "{row:?}");
            assert_eq!(row.object_type.as_deref(), Some(case.object.0), "{row:?}");
            assert_eq!(row.object_id.as_deref(), Some(case.object.1), "{row:?}");
        }
        assert!(!format!("{row:?}").contains(MARKER), "{row:?}");
    }
}

#[tokio::test]
async fn the_row_of_a_value_read_names_the_version() {
    let (harness, mut peer, session) = open(setup()).await;

    let request = json!({"GetValue": {"store_id": FLAT, "name": "app/db", "version": null}});
    let answer = send(&mut peer, &session, request).await;

    let value = &answer["body"]["SecretStore"]["Value"];
    assert_eq!(value["payload"]["Text"], MARKER, "{answer}");
    assert_eq!(value["version"], "v2", "{answer}");
    let row = last_row(&harness).await;
    let details: Json =
        serde_json::from_str(row.details_json.as_deref().expect("details")).expect("json");
    assert_eq!(details["version"], "v2", "{row:?}");

    let request = json!({"GetValue": {"store_id": FLAT, "name": "denied", "version": "v9"}});
    let answer = send(&mut peer, &session, request).await;

    let failure = &answer["body"]["SecretStore"]["Failed"]["failure"];
    assert_eq!(failure["kind"], "PermissionDenied", "{answer}");
    let row = last_row(&harness).await;
    assert_eq!(
        row.action.as_deref(),
        Some("secret_value_retrieve_failed"),
        "{row:?}"
    );
    assert_eq!(row.outcome.as_deref(), Some("failure"), "{row:?}");
    assert!(row.details_json.expect("details").contains("\"v9\""));
}

#[tokio::test]
async fn a_read_only_connection_reads_values_and_changes_nothing() {
    let (harness, mut peer, session) = open(ProfileSetup {
        read_only: true,
        ..setup()
    })
    .await;

    for case in reads() {
        let answer = send(&mut peer, &session, case.request).await;
        assert_eq!(answer["type"], "driver_response", "{answer}");
    }
    let after_reads = harness.database.vault.calls();

    for case in writes() {
        let answer = send(&mut peer, &session, case.request).await;
        assert_eq!(answer["code"], "read_only", "{answer}");
        assert!(!answer.to_string().contains(MARKER), "{answer}");
    }
    assert_eq!(harness.database.vault.calls(), after_reads);
    let row = last_row(&harness).await;
    assert_eq!(
        row.action.as_deref(),
        Some("secret_delete_refused"),
        "{row:?}"
    );
}

#[tokio::test]
async fn an_environment_that_blocks_destructive_changes_refuses_the_deletions_alone() {
    let (harness, mut peer, session) = open(ProfileSetup {
        environment_rule: Some(EnvironmentRule::BlockDestructive),
        ..setup()
    })
    .await;

    for case in value_writes().into_iter().chain(metadata_writes()) {
        let answer = send(&mut peer, &session, case.request).await;
        assert_eq!(answer["type"], "driver_response", "{answer}");
    }
    for case in removals() {
        let answer = send(&mut peer, &session, case.request).await;
        assert_eq!(answer["code"], "environment_refused", "{answer}");
        assert!(
            !harness
                .database
                .vault
                .calls()
                .contains(&case.call.to_string())
        );
    }
}

#[tokio::test]
async fn a_typed_confirmation_is_bound_to_the_exact_name_and_holds_no_value() {
    let (harness, mut peer, session) = open(ProfileSetup {
        environment_rule: Some(EnvironmentRule::TypedConfirmation),
        ..setup()
    })
    .await;
    let put = |name: &str| {
        json!({"SecretStore": {"PutValue": {
            "store_id": FLAT, "name": name, "payload": {"Text": MARKER}, "stage": null,
        }}})
    };
    let request = |body: Json| json!({"op": "driver_request", "session_id": session, "body": body});
    let confirmed = |body: Json, challenge: &Json| {
        json!({"op": "driver_request", "session_id": session, "body": body, "confirmation": {
            "token": challenge["confirmation"]["token"], "phrase": "prod-vault",
        }})
    };

    let challenged = peer.call(request(put("app/db"))).await;
    assert_eq!(challenged["code"], "confirmation_required", "{challenged}");
    assert!(!challenged.to_string().contains(MARKER), "{challenged}");

    let other = peer.call(confirmed(put("app/db2"), &challenged)).await;
    assert_eq!(other["code"], "confirmation_refused", "{other}");
    assert!(harness.database.vault.calls().is_empty());

    let again = peer.call(request(put("app/db"))).await;
    let done = peer.call(confirmed(put("app/db"), &again)).await;
    assert_eq!(done["type"], "driver_response", "{done}");
    assert_eq!(harness.database.vault.calls(), ["put_value:app/db:true"]);
}

#[tokio::test]
async fn the_rules_the_desktop_holds_a_write_to_reach_no_store() {
    let (harness, mut peer, session) = open(setup()).await;
    let delete =
        |store: &str, request: Json| json!({"Delete": {"store_id": store, "request": request}});
    let refused = [
        // A store with a recovery window never deletes without one.
        delete(
            FLAT,
            json!({"Irreversible": {"name": "app/db", "confirmation": "app/db"}}),
        ),
        delete(
            TREE,
            json!({"Irreversible": {"name": "/app/old", "confirmation": "/app/ol"}}),
        ),
        delete(
            FLAT,
            json!({"Scheduled": {"name": "app/db", "recovery_window_days": 1}}),
        ),
        delete(
            TREE,
            json!({"Scheduled": {"name": "/app/old", "recovery_window_days": 7}}),
        ),
        json!({"RotateNow": on(TREE, "/app/old")}),
        json!({"Restore": on(FLAT, "  ")}),
        json!({"Describe": on("no-such-store", "app/db")}),
    ];

    for request in refused {
        let answer = send(&mut peer, &session, request.clone()).await;
        assert!(
            answer["body"]["SecretStore"]["Failed"].is_object(),
            "{request}: {answer}"
        );
        let row = last_row(&harness).await;
        assert_eq!(row.outcome.as_deref(), Some("failure"), "{row:?}");
    }
    assert!(harness.database.vault.calls().is_empty());
}

#[tokio::test]
async fn a_listing_longer_than_a_reply_carries_fails() {
    let (_harness, mut peer, session) = open(setup()).await;

    let request = json!({"List": {"store_id": FLAT, "request": {
        "recursive": false, "name_filter": "busy",
    }}});
    let answer = send(&mut peer, &session, request).await;

    let failure = &answer["body"]["SecretStore"]["Failed"]["failure"];
    assert!(
        failure["message"]
            .as_str()
            .is_some_and(|message| message.contains("10000")),
        "{answer}"
    );
}

#[tokio::test]
async fn the_stores_and_regions_are_reported_without_an_audit_row() {
    let (harness, mut peer, session) = open(setup()).await;
    let before = harness.audit_rows().await.len();

    let stores = send(&mut peer, &session, json!("Stores")).await;
    let regions = send(&mut peer, &session, json!("Regions")).await;

    let stores = &stores["body"]["SecretStore"]["Stores"];
    assert_eq!(stores["stores"][0]["id"], FLAT, "{stores}");
    assert_eq!(stores["stores"][1]["id"], TREE, "{stores}");
    assert_eq!(stores["region"], "us-east-1", "{stores}");
    assert_eq!(
        regions["body"]["SecretStore"]["Regions"]["regions"],
        json!(["eu-west-1", "us-east-1"]),
        "{regions}"
    );
    assert_eq!(harness.audit_rows().await.len(), before);
}

/// Every file under `directory`, read whole.
fn files_under(directory: &std::path::Path) -> Vec<(std::path::PathBuf, Vec<u8>)> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(directory).expect("read the scratch directory") {
        let path = entry.expect("an entry").path();
        if path.is_dir() {
            files.extend(files_under(&path));
        } else if let Ok(bytes) = std::fs::read(&path) {
            files.push((path, bytes));
        }
    }
    files
}

#[tokio::test]
async fn a_value_is_in_the_answer_that_asked_for_it_and_nowhere_else() {
    capture_logs();
    let (harness, mut peer, session) = open(setup()).await;
    let echo = json!({"PutValue": {
        "store_id": FLAT, "name": "echo", "payload": {"Text": MARKER}, "stage": null,
    }});
    // Not base64: the decoder's refusal must not quote it.
    let garbled = json!({"PutValue": {
        "store_id": FLAT, "name": "app/db", "payload": {"Binary": MARKER}, "stage": null,
    }});

    let mut replies = Vec::new();
    for case in reads().into_iter().chain(writes()) {
        let asked = case.request.get("GetValue").is_some();
        let answer = send(&mut peer, &session, case.request).await;
        if asked {
            assert!(answer.to_string().contains(MARKER), "{answer}");
        } else {
            replies.push(answer);
        }
    }
    for request in [json!("Stores"), echo] {
        replies.push(send(&mut peer, &session, request).await);
    }
    // A frame the daemon cannot read is last: it may close the connection.
    let body = json!({"SecretStore": garbled});
    peer.send(json!({"op": "driver_request", "session_id": session, "body": body}))
        .await;
    replies.extend(peer.read_line().await);

    for reply in replies {
        assert!(!reply.to_string().contains(MARKER), "{reply}");
    }
    for record in RECORDS.lock().expect("records").iter() {
        assert!(!record.contains(MARKER), "{record}");
    }
    for row in harness.audit_rows().await {
        assert!(!format!("{row:?}").contains(MARKER), "{row:?}");
    }
    for (path, bytes) in files_under(harness.scratch_path()) {
        assert!(
            !bytes
                .windows(MARKER.len())
                .any(|found| found == MARKER.as_bytes()),
            "{}",
            path.display()
        );
    }
}

fn open_in(region: &str) -> Json {
    json!({"OpenInRegion": {"region": region}})
}

fn connected_configs(harness: &Harness) -> Vec<DbConfig> {
    harness
        .database
        .own_logins
        .lock()
        .expect("logins")
        .iter()
        .map(|(config, _)| config.clone())
        .collect()
}

fn config_in(region: &str) -> DbConfig {
    DbConfig::AwsSecrets {
        region: region.to_string(),
        profile: None,
        access_key_id: None,
        endpoint: Some("https://127.0.0.1:9".to_string()),
    }
}

#[tokio::test]
async fn a_session_opens_in_another_region_and_changes_nothing_else() {
    let (harness, mut peer, session) = open(setup()).await;

    // Anything beyond the region is not part of the request.
    let request = json!({"OpenInRegion": {
        "region": "eu-west-1", "endpoint": "https://elsewhere.invalid", "profile": "admin",
    }});
    let answer = send(&mut peer, &session, request).await;
    assert!(answer["body"]["SessionOpened"].is_object(), "{answer}");
    let request = json!({"GetValue": {"store_id": FLAT, "name": "app/db", "version": null}});
    send(&mut peer, &session, request).await;

    assert_eq!(connected_configs(&harness), [config_in("eu-west-1")]);
    let row = last_row(&harness).await;
    let details: Json =
        serde_json::from_str(row.details_json.as_deref().expect("details")).expect("json");
    assert_eq!(details["target"]["region"], "eu-west-1", "{row:?}");

    let saved = peer.open_session(&harness.profile_id).await;
    send(&mut peer, &saved, json!("Stores")).await;
    assert_eq!(connected_configs(&harness)[1], config_in("us-east-1"));
}

#[tokio::test]
async fn a_region_is_nothing_but_a_region_name() {
    let (harness, mut peer, session) = open(setup()).await;
    let long = "a".repeat(33);

    for region in [
        "",
        "eu-west-1.attacker.invalid",
        "eu-west-1/..",
        "eu-west-1@attacker",
        "eu west",
        "EU-WEST-1",
        "-eu",
        long.as_str(),
    ] {
        let answer = send(&mut peer, &session, open_in(region)).await;
        assert_eq!(answer["code"], "invalid_request", "{region}: {answer}");
    }
    assert!(connected_configs(&harness).is_empty());
}

#[tokio::test]
async fn a_session_that_is_already_connected_does_not_move() {
    let (harness, mut peer, session) = open(setup()).await;
    send(&mut peer, &session, json!("Stores")).await;

    let answer = send(&mut peer, &session, open_in("eu-west-1")).await;

    assert_eq!(answer["code"], "invalid_request", "{answer}");
    assert_eq!(connected_configs(&harness), [config_in("us-east-1")]);
}

#[tokio::test]
async fn a_driver_without_regions_opens_none() {
    let (harness, mut peer, session) = open(ProfileSetup::default()).await;

    let answer = send(&mut peer, &session, open_in("eu-west-1")).await;

    assert_eq!(answer["code"], "invalid_request", "{answer}");
    assert!(connected_configs(&harness).is_empty());
}

/// A hop that is alive until `dead` says otherwise.
struct DyingHop(std::sync::Arc<std::sync::atomic::AtomicBool>);

impl dbflux_core::StreamDialer for DyingHop {
    fn dial(
        &self,
        _host: &str,
        _port: u16,
    ) -> Result<dbflux_core::ProvidedStream, dbflux_core::DbError> {
        Err(dbflux_core::DbError::connection_failed("the hop is gone"))
    }

    fn route(&self) -> dbflux_core::TransportRoute {
        dbflux_core::TransportRoute {
            kind: dbflux_core::TransportKind::Proxy,
            via: "proxy test".to_string(),
        }
    }

    fn failure(&self) -> Option<String> {
        self.0
            .load(std::sync::atomic::Ordering::SeqCst)
            .then(|| "the hop died".to_string())
    }
}

/// Makes the session's hop report dead once the store call toggles it.
struct LateDyingHop(std::sync::atomic::AtomicUsize);

impl dbflux_core::StreamDialer for LateDyingHop {
    fn dial(
        &self,
        _host: &str,
        _port: u16,
    ) -> Result<dbflux_core::ProvidedStream, dbflux_core::DbError> {
        Err(dbflux_core::DbError::connection_failed("the hop is gone"))
    }

    fn route(&self) -> dbflux_core::TransportRoute {
        dbflux_core::TransportRoute {
            kind: dbflux_core::TransportKind::Proxy,
            via: "proxy test".to_string(),
        }
    }

    fn failure(&self) -> Option<String> {
        let seen = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        (seen > 0).then(|| "the hop died".to_string())
    }
}

/// Installs a hop that looks healthy while the request's connection is
/// checked, then reports dead when dispatch checks the outcome.
fn arm_late_dying_hop(harness: &Harness, session: &str) {
    let operator = harness
        .server
        .sessions
        .lock()
        .expect("sessions")
        .get(session)
        .cloned()
        .expect("the session exists");
    *operator
        .lease
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(std::sync::Arc::new(
        LateDyingHop(std::sync::atomic::AtomicUsize::new(0)),
    ));
}

fn arm_dying_hop(harness: &Harness, session: &str) {
    let dead = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    harness
        .database
        .vault
        .dying_hop(std::sync::Arc::clone(&dead));
    let operator = harness
        .server
        .sessions
        .lock()
        .expect("sessions")
        .get(session)
        .cloned()
        .expect("the session exists");
    *operator
        .lease
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) =
        Some(std::sync::Arc::new(DyingHop(dead)));
}

#[tokio::test]
async fn a_change_whose_hop_died_or_store_panicked_is_audited_as_failed() {
    for (request, call, failed_action, object) in [
        (
            json!({"PutValue": {
                "store_id": FLAT, "name": "hop", "payload": {"Text": "v"}, "stage": null,
            }}),
            "put_value",
            "secret_value_write_failed",
            "hop",
        ),
        (
            json!({"Delete": {"store_id": FLAT, "request": {
                "Scheduled": {"name": "hop", "recovery_window_days": 7},
            }}}),
            "delete_secret",
            "secret_delete_failed",
            "hop",
        ),
    ] {
        let (harness, mut peer, session) = open(setup()).await;
        send(&mut peer, &session, json!("Stores")).await;
        arm_dying_hop(&harness, &session);
        let before = harness.audit_rows().await.len();

        let answer = send(&mut peer, &session, request).await;

        assert_eq!(answer["code"], "connect_failed", "{answer}");
        let rows = harness.audit_rows().await;
        assert_eq!(rows.len(), before + 1, "{rows:?}");
        let row = last_row(&harness).await;
        assert_eq!(row.action.as_deref(), Some(failed_action), "{row:?}");
        assert_eq!(row.outcome.as_deref(), Some("failure"), "{row:?}");
        let message = row.error_message.as_deref().unwrap_or_default();
        assert!(
            message.contains("may have been made"),
            "{message} ({call} {object})"
        );
    }

    for (request, action) in [
        (
            json!({"PutValue": {
                "store_id": FLAT, "name": "panic", "payload": {"Text": "v"}, "stage": null,
            }}),
            "secret_value_write_failed",
        ),
        (
            json!({"Delete": {"store_id": FLAT, "request": {
                "Scheduled": {"name": "panic", "recovery_window_days": 7},
            }}}),
            "secret_delete_failed",
        ),
    ] {
        let (harness, mut peer, session) = open(setup()).await;
        let answer = send(&mut peer, &session, request).await;
        assert_eq!(answer["type"], "driver_response", "{answer}");
        let failure = &answer["body"]["SecretStore"]["Failed"];
        assert_eq!(failure["refused"], false, "{answer}");
        assert_eq!(failure["failure"]["kind"], "ConnectionFailed", "{answer}");
        let text = failure["failure"]["message"].as_str().expect("the text");
        assert!(text.contains("may have been made"), "{text}");

        let row = last_row(&harness).await;
        assert_eq!(row.action.as_deref(), Some(action), "{row:?}");
        assert_eq!(row.error_message.as_deref(), Some(text), "{row:?}");
    }
}

#[tokio::test]
async fn a_refusal_is_never_an_unknown_outcome() {
    let (_harness, mut peer, session) = open(ProfileSetup {
        read_only: true,
        ..setup()
    })
    .await;
    let request = json!({"PutValue": {
        "store_id": FLAT, "name": "app/db", "payload": {"Text": "v"}, "stage": null,
    }});
    let answer = send(&mut peer, &session, request).await;
    assert_eq!(answer["code"], "read_only", "{answer}");

    let (harness, mut peer, session) = open(setup()).await;
    let request = json!({"Delete": {"store_id": FLAT, "request": {
        "Irreversible": {"name": "app/db", "confirmation": "app/db"},
    }}});
    let answer = send(&mut peer, &session, request).await;
    assert_eq!(answer["type"], "driver_response", "{answer}");
    let failure = &answer["body"]["SecretStore"]["Failed"];
    assert_eq!(failure["refused"], true, "{answer}");
    assert_eq!(failure["failure"]["kind"], "NotSupported", "{answer}");
    assert!(harness.database.vault.calls().is_empty());
}

#[tokio::test]
async fn a_blank_name_still_leaves_its_audit_row() {
    let (harness, mut peer, session) = open(setup()).await;
    let before = harness.audit_rows().await.len();

    let request = json!({"PutValue": {
        "store_id": FLAT, "name": "  ", "payload": {"Text": "v"}, "stage": null,
    }});
    let answer = send(&mut peer, &session, request).await;
    assert_eq!(
        answer["body"]["SecretStore"]["Failed"]["refused"], true,
        "{answer}"
    );

    let rows = harness.audit_rows().await;
    assert_eq!(rows.len(), before + 1, "{rows:?}");
    let row = last_row(&harness).await;
    assert_eq!(
        row.action.as_deref(),
        Some("secret_value_write_refused"),
        "{row:?}"
    );
    assert_eq!(row.object_id.as_deref(), Some("(blank name)"), "{row:?}");
    assert_eq!(row.object_type.as_deref(), Some(FLAT), "{row:?}");
}

#[tokio::test]
async fn a_failed_roll_back_names_the_version_it_asked_for() {
    let (harness, mut peer, session) = open(setup()).await;

    let request = json!({"RollBack": {"store_id": FLAT, "request": {
        "name": "app/db", "version_id": "missing",
    }}});
    send(&mut peer, &session, request).await;

    let row = last_row(&harness).await;
    assert_eq!(
        row.action.as_deref(),
        Some("secret_rollback_failed"),
        "{row:?}"
    );
    let details: Json =
        serde_json::from_str(row.details_json.as_deref().expect("details")).expect("json");
    assert_eq!(details["version"], "missing", "{row:?}");

    let refused = json!({"RollBack": {"store_id": FLAT, "request": {
        "name": "app/db", "version_id": "",
    }}});
    send(&mut peer, &session, refused).await;
    let row = last_row(&harness).await;
    assert_eq!(
        row.action.as_deref(),
        Some("secret_rollback_refused"),
        "{row:?}"
    );
    assert!(row.details_json.is_some(), "{row:?}");
}

#[tokio::test]
async fn a_region_of_another_partition_is_refused() {
    let (harness, mut peer, session) = open(setup()).await;

    for region in [
        "cn-north-1",
        "us-gov-west-1",
        "us-iso-east-1",
        "us-isob-east-1",
        "us-isof-south-1",
    ] {
        let answer = send(&mut peer, &session, open_in(region)).await;
        assert_eq!(answer["code"], "invalid_request", "{region}: {answer}");
    }
    assert!(connected_configs(&harness).is_empty());

    let answer = send(&mut peer, &session, open_in("eu-west-1")).await;
    assert!(answer["body"]["SessionOpened"].is_object(), "{answer}");
}

/// A failed read keeps the store's own fields in its reply; its row and the
/// log keep none of them. A panic in a read answers only fixed text.
#[tokio::test]
async fn a_failed_read_keeps_the_store_fields_in_its_reply_alone() {
    capture_logs();
    const GENERIC: &str =
        "the statement failed; the driver's message was sent to the operator, not the audit trail";

    let (harness, mut peer, session) = open(setup()).await;
    let value = send(
        &mut peer,
        &session,
        json!({"GetValue": {"store_id": FLAT, "name": "app/db", "version": null}}),
    )
    .await;
    assert_eq!(
        value["body"]["SecretStore"]["Value"]["payload"]["Text"],
        MARKER
    );

    let leaky = send(
        &mut peer,
        &session,
        json!({"GetValue": {"store_id": FLAT, "name": "leaky", "version": null}}),
    )
    .await;
    let failure = &leaky["body"]["SecretStore"]["Failed"]["failure"];
    assert_eq!(failure["kind"], "PermissionDenied", "{leaky}");
    assert_eq!(failure["detail"], "app key detail", "{leaky}");
    assert_eq!(failure["hint"], "ask the key owner", "{leaky}");
    assert_eq!(failure["code"], "AccessDeniedException", "{leaky}");
    assert_eq!(failure["retriable"], true, "{leaky}");
    let message = failure["message"].as_str().expect("message");
    assert!(message.contains(MARKER), "{message}");
    let row = last_row(&harness).await;
    assert_eq!(row.error_message.as_deref(), Some(GENERIC), "{row:?}");
    for word in [
        MARKER,
        "app key detail",
        "ask the key owner",
        "AccessDeniedException",
    ] {
        assert!(!format!("{row:?}").contains(word), "{row:?}");
    }

    let panic_read = send(
        &mut peer,
        &session,
        json!({"GetValue": {"store_id": FLAT, "name": "panic", "version": null}}),
    )
    .await;
    let failure = &panic_read["body"]["SecretStore"]["Failed"]["failure"];
    assert_eq!(failure["kind"], "QueryFailed", "{panic_read}");
    assert_eq!(
        failure["message"], "the store request failed after it reached the store",
        "{panic_read}"
    );
    assert!(!panic_read.to_string().contains(MARKER), "{panic_read}");

    for record in RECORDS.lock().expect("records").iter() {
        for word in [
            MARKER,
            "app key detail",
            "ask the key owner",
            "AccessDeniedException",
        ] {
            assert!(!record.contains(word), "{record}");
        }
    }
    for row in harness.audit_rows().await {
        for word in [
            MARKER,
            "app key detail",
            "ask the key owner",
            "AccessDeniedException",
        ] {
            assert!(!format!("{row:?}").contains(word), "{row:?}");
        }
    }
}

/// No row of a store request holds words of a store, its driver or a panic:
/// only the fixed texts. A value submitted by a write never appears in a
/// reply, a captured log record or an audit row. The default Rust panic hook
/// writes a panic's payload to stderr, which this test does not capture.
#[tokio::test]
async fn a_store_error_or_panic_never_puts_its_words_in_a_row_or_a_reply() {
    capture_logs();
    const GENERIC: &str =
        "the statement failed; the driver's message was sent to the operator, not the audit trail";
    const UNKNOWN_TEXT: &str =
        "the request failed after it reached the store; the change may have been made";
    let (harness, mut peer, session) = open(setup()).await;

    // Store errors quoting a submitted value, for PutValue and Create.
    for request in [
        json!({"PutValue": {
            "store_id": FLAT, "name": "echo", "payload": {"Text": MARKER}, "stage": null,
        }}),
        json!({"Create": {"store_id": FLAT, "request": {
            "name": "echo", "payload": {"Text": MARKER}, "description": null,
            "value_type": null, "tier": null, "encryption_key": null, "tags": [],
        }}}),
    ] {
        let answer = send(&mut peer, &session, request).await;
        assert_eq!(answer["type"], "driver_response", "{answer}");
        assert!(
            answer["body"]["SecretStore"]["Failed"]["failure"].is_object(),
            "{answer}"
        );
        assert!(!answer.to_string().contains(MARKER), "{answer}");
        let row = last_row(&harness).await;
        assert_eq!(row.error_message.as_deref(), Some(GENERIC), "{row:?}");
        assert!(!format!("{row:?}").contains(MARKER), "{row:?}");
    }

    // A panic whose message holds the submitted value, for PutValue and Create.
    for request in [
        json!({"PutValue": {
            "store_id": FLAT, "name": "panic", "payload": {"Text": MARKER}, "stage": null,
        }}),
        json!({"Create": {"store_id": FLAT, "request": {
            "name": "panic", "payload": {"Text": MARKER}, "description": null,
            "value_type": null, "tier": null, "encryption_key": null, "tags": [],
        }}}),
    ] {
        let answer = send(&mut peer, &session, request).await;
        let failure = &answer["body"]["SecretStore"]["Failed"]["failure"];
        assert_eq!(failure["kind"], "ConnectionFailed", "{answer}");
        assert_eq!(failure["message"], UNKNOWN_TEXT, "{answer}");
        assert!(!answer.to_string().contains(MARKER), "{answer}");
        let row = last_row(&harness).await;
        assert_eq!(row.error_message.as_deref(), Some(UNKNOWN_TEXT), "{row:?}");
        assert!(!format!("{row:?}").contains(MARKER), "{row:?}");
    }

    for record in RECORDS.lock().expect("records").iter() {
        for word in [
            MARKER,
            "app key detail",
            "ask the key owner",
            "AccessDeniedException",
        ] {
            assert!(!record.contains(word), "{record}");
        }
    }
    for row in harness.audit_rows().await {
        assert!(!format!("{row:?}").contains(MARKER), "{row:?}");
    }
}

/// A store refusal is not replaced by a dead hop: the store did not change
/// anything, so the reply and the row stay a refusal.
#[tokio::test]
async fn a_refused_store_reply_survives_a_dead_hop() {
    let (harness, mut peer, session) = open(setup()).await;
    send(&mut peer, &session, json!("Stores")).await;
    arm_late_dying_hop(&harness, &session);

    let request = json!({"Delete": {"store_id": FLAT, "request": {
        "Irreversible": {"name": "app/db", "confirmation": "app/db"},
    }}});
    let answer = send(&mut peer, &session, request).await;

    assert_eq!(answer["type"], "driver_response", "{answer}");
    assert_eq!(
        answer["body"]["SecretStore"]["Failed"]["refused"], true,
        "{answer}"
    );
    let row = last_row(&harness).await;
    assert_eq!(
        row.action.as_deref(),
        Some("secret_delete_refused"),
        "{row:?}"
    );
}

/// A hop that died during a read or a change keeps the tunnel's own error,
/// code and words.
#[tokio::test]
async fn a_dead_hop_keeps_its_error_for_a_read_and_a_change() {
    for request in [
        json!({"GetValue": {"store_id": FLAT, "name": "hop", "version": null}}),
        json!({"PutValue": {
            "store_id": FLAT, "name": "hop", "payload": {"Text": "v"}, "stage": null,
        }}),
    ] {
        let (harness, mut peer, session) = open(setup()).await;
        send(&mut peer, &session, json!("Stores")).await;
        arm_dying_hop(&harness, &session);
        let before = harness.audit_rows().await.len();

        let answer = send(&mut peer, &session, request).await;

        assert_eq!(answer["code"], "connect_failed", "{answer}");
        assert!(
            answer["message"]
                .as_str()
                .is_some_and(|message| message.contains("the hop died")),
            "{answer}"
        );
        assert_eq!(harness.audit_rows().await.len(), before + 1);
    }
}

/// A panic in any read of the store works answers and records the fixed text
/// of a read, never the panic's words or a value.
#[tokio::test]
async fn a_panic_in_a_store_read_answers_and_records_the_fixed_text() {
    capture_logs();
    const STORE_AFTER: &str = "the store request failed after it reached the store";
    let (harness, mut peer, session) = open(setup()).await;
    send(&mut peer, &session, json!("Stores")).await;

    let cases = [
        json!({"Describe": {"store_id": FLAT, "name": "panic"}}),
        json!({"List": {"store_id": FLAT, "request": {
            "recursive": false, "name_filter": "panic",
        }}}),
        json!({"Versions": {"store_id": FLAT, "name": "panic"}}),
    ];
    for request in cases {
        let before = harness.audit_rows().await.len();
        let answer = send(&mut peer, &session, request.clone()).await;
        let failure = &answer["body"]["SecretStore"]["Failed"]["failure"];
        assert_eq!(failure["kind"], "QueryFailed", "{request}: {answer}");
        assert_eq!(failure["message"], STORE_AFTER, "{request}: {answer}");
        assert!(!answer.to_string().contains(MARKER), "{answer}");
        assert_eq!(harness.audit_rows().await.len(), before + 1, "{request}");
        let row = last_row(&harness).await;
        assert_eq!(row.error_message.as_deref(), Some(STORE_AFTER), "{row:?}");
        assert!(!format!("{row:?}").contains(MARKER), "{row:?}");
    }

    let (harness, mut peer, session) = open(setup()).await;
    send(&mut peer, &session, json!("Stores")).await;
    harness.database.vault.panic_stores();
    harness.database.vault.panic_regions();
    for request in [json!("Stores"), json!("Regions")] {
        let answer = send(&mut peer, &session, request.clone()).await;
        let failure = &answer["body"]["SecretStore"]["Failed"]["failure"];
        assert_eq!(failure["kind"], "QueryFailed", "{request}: {answer}");
        assert_eq!(failure["message"], STORE_AFTER, "{request}: {answer}");
        assert!(!answer.to_string().contains(MARKER), "{answer}");
    }

    let records = RECORDS.lock().expect("records");
    for record in records.iter() {
        assert!(!record.contains(MARKER), "{record}");
    }
}

/// The region asked for wins over a `region` value reference of the saved
/// profile; every other reference still resolves.
#[tokio::test]
async fn the_asked_region_wins_over_a_region_value_reference() {
    let (harness, mut peer, session) = open(ProfileSetup {
        value_refs: vec![("region", "us-west-2"), ("password", "fake-ref-password")],
        ..setup()
    })
    .await;

    let answer = send(&mut peer, &session, open_in("eu-west-1")).await;
    assert!(answer["body"]["SessionOpened"].is_object(), "{answer}");
    send(&mut peer, &session, json!("Stores")).await;

    let logins = harness.database.own_logins.lock().expect("logins");
    let (config, password) = logins.first().expect("the driver connected");
    assert_eq!(
        config.region(),
        Some("eu-west-1"),
        "the region asked for reaches the driver: {config:?}"
    );
    assert_eq!(password.as_deref(), Some("fake-ref-password"));
}

/// A panic in a statement's driver call answers and records only fixed text,
/// never a value or a query the panic quotes.
#[tokio::test]
async fn a_panic_in_a_statement_never_carries_its_words() {
    capture_logs();
    let database = FakeDatabase::new().with_executor(|_| panic!("the driver panicked on {MARKER}"));
    let harness = Harness::start_with(database, setup()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT 1").await;

    assert!(!answer.to_string().contains(MARKER), "{answer}");
    assert_eq!(answer["message"], "the driver call failed", "{answer}");
    let row = last_row(&harness).await;
    assert!(!format!("{row:?}").contains(MARKER), "{row:?}");
    assert_eq!(
        row.error_message.as_deref(),
        Some("the driver call failed"),
        "{row:?}"
    );
    for record in RECORDS.lock().expect("records").iter() {
        assert!(!record.contains(MARKER), "{record}");
    }
}

/// A region value reference of the saved profile cannot let a region of
/// another partition pass the guard; other references still resolve.
#[tokio::test]
async fn a_region_reference_cannot_move_the_guard_to_another_partition() {
    let (harness, mut peer, session) = open(ProfileSetup {
        value_refs: vec![("region", "cn-north-1"), ("password", "fake-ref-password")],
        ..setup()
    })
    .await;

    let answer = send(&mut peer, &session, open_in("eu-west-1")).await;

    assert_eq!(answer["code"], "invalid_request", "{answer}");
    assert!(
        harness
            .database
            .own_logins
            .lock()
            .expect("logins")
            .is_empty()
    );
}
