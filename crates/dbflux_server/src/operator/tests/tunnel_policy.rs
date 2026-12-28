//! What a tunnelled request that can change data meets: the same rules a
//! statement meets, request kind by request kind, through the wire protocol.

use dbflux_core::{
    DocumentDelete, DocumentFilter, DocumentInsert, DocumentUpdate, EnvironmentRule,
    HashSetRequest, KeyDeleteRequest, KeyExpireRequest, KeySetRequest, RowDelete, RowIdentity,
    RowInsert, RowPatch, SetCondition, Value, ValueRepr,
};
use dbflux_ipc::driver_protocol::{
    DocumentDeleteDto, DocumentInsertDto, DocumentUpdateDto, DriverRequestBody,
};
use serde_json::{Value as Json, json};

use super::harness::{FAKE_SECTION, FakeDatabase, Harness, Peer, ProfileSetup, tunnel_op};
use super::tunnel::{request, response_kind, tunnel, tunnel_audit};

fn identity(id: i64) -> RowIdentity {
    RowIdentity::composite(vec!["id".to_string()], vec![Value::Int(id)])
}

fn root_action(action: &str) -> DriverRequestBody {
    DriverRequestBody::ExecuteRootSectionAction {
        section_id: FAKE_SECTION.to_string(),
        item_id: "bucket-1".to_string(),
        action_id: action.to_string(),
    }
}

/// One request of every kind that changes data, with the call it makes on the
/// connection once it runs. Every kind of the driver protocol that writes is
/// here, so a kind the classifier forgot to rate as a write is a failing case
/// of every test below.
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
pub(super) fn mutations() -> Vec<(&'static str, DriverRequestBody, &'static str)> {
    vec![
        (
            "update_row",
            DriverRequestBody::UpdateRow {
                patch: RowPatch::new(
                    identity(1),
                    "orders".to_string(),
                    None,
                    vec![("status".to_string(), Value::Text("shipped".to_string()))],
                ),
            },
            "update_row",
        ),
        (
            "insert_row",
            DriverRequestBody::InsertRow {
                insert: RowInsert::new(
                    "orders".to_string(),
                    None,
                    vec!["id".to_string()],
                    vec![Value::Int(9)],
                ),
            },
            "insert_row",
        ),
        (
            "delete_row",
            DriverRequestBody::DeleteRow {
                delete: RowDelete::new(identity(1), "orders".to_string(), None),
            },
            "delete_row",
        ),
        (
            "update_document",
            DriverRequestBody::UpdateDocument {
                update: DocumentUpdateDto::from(DocumentUpdate::new(
                    "orders".to_string(),
                    DocumentFilter::new(json!({"_id": 1})),
                    json!({"$set": {"status": "shipped"}}),
                )),
            },
            "update_document",
        ),
        (
            "insert_document",
            DriverRequestBody::InsertDocument {
                insert: DocumentInsertDto::from(DocumentInsert {
                    collection: "orders".to_string(),
                    database: None,
                    documents: vec![json!({"status": "new"})],
                }),
            },
            "insert_document",
        ),
        (
            "delete_document",
            DriverRequestBody::DeleteDocument {
                delete: DocumentDeleteDto::from(DocumentDelete::new(
                    "orders".to_string(),
                    DocumentFilter::new(json!({"_id": 1})),
                )),
            },
            "delete_document",
        ),
        (
            "kv_set_key",
            DriverRequestBody::KvSetKey {
                request: KeySetRequest {
                    key: "session".to_string(),
                    value: b"v".to_vec(),
                    repr: ValueRepr::Text,
                    keyspace: None,
                    ttl_seconds: None,
                    condition: SetCondition::Always,
                    keep_ttl: false,
                },
            },
            "kv_set_key",
        ),
        (
            "kv_delete_key",
            DriverRequestBody::KvDeleteKey {
                request: KeyDeleteRequest::new("session"),
            },
            "kv_delete_key",
        ),
        (
            "kv_expire_key",
            DriverRequestBody::KvExpireKey {
                request: KeyExpireRequest::new("session", 60),
            },
            "kv_expire_key",
        ),
        (
            "kv_hash_set",
            DriverRequestBody::KvHashSet {
                request: HashSetRequest {
                    key: "profile".to_string(),
                    fields: vec![("name".to_string(), "x".to_string())],
                    keyspace: None,
                },
            },
            "kv_hash_set",
        ),
        (
            "root_action_delete",
            root_action("delete"),
            "root_action:buckets/bucket-1/delete",
        ),
        (
            "root_action_rename",
            root_action("rename"),
            "root_action:buckets/bucket-1/rename",
        ),
        (
            "execute",
            DriverRequestBody::Execute {
                request: request("UPDATE orders SET status = 'shipped' WHERE id = 1"),
            },
            "",
        ),
        (
            "explain_of_a_write",
            DriverRequestBody::Explain {
                request: dbflux_core::ExplainRequest::new(dbflux_core::TableRef::new("orders"))
                    .with_query("DELETE FROM orders WHERE id = 1"),
            },
            "explain:DELETE FROM orders WHERE id = 1",
        ),
    ]
}

fn read_only() -> ProfileSetup {
    ProfileSetup {
        read_only: true,
        ..ProfileSetup::default()
    }
}

pub(super) fn environment(rule: EnvironmentRule) -> ProfileSetup {
    ProfileSetup {
        environment_rule: Some(rule),
        ..ProfileSetup::default()
    }
}

/// Whether the call a request makes reached the fake driver.
fn reached(harness: &Harness, name: &str, call: &str) -> bool {
    if name == "execute" {
        !harness.database.executed().is_empty()
    } else {
        harness.database.calls().iter().any(|made| made == call)
    }
}

fn token(answer: &Json) -> String {
    answer["confirmation"]["token"]
        .as_str()
        .unwrap_or_else(|| panic!("a challenge: {answer}"))
        .to_string()
}

fn confirmed(session: &str, body: &DriverRequestBody, token: &str, phrase: &str) -> Json {
    let mut op = tunnel_op(session, body);
    op["confirmation"] = json!({"token": token, "phrase": phrase});
    op
}

async fn open(harness: &Harness) -> (Peer, String) {
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    (peer, session)
}

#[tokio::test]
async fn every_request_that_changes_data_is_refused_on_a_read_only_profile() {
    let harness = Harness::start_with(FakeDatabase::new(), read_only()).await;
    let (mut peer, session) = open(&harness).await;

    for (name, body, call) in mutations() {
        let answer = tunnel(&mut peer, &session, body).await;

        assert_eq!(answer["type"], "error", "{name}: {answer}");
        assert_eq!(answer["code"], "read_only", "{name}: {answer}");
        assert!(
            !reached(&harness, name, call),
            "{name} never reached the driver"
        );
    }
}

#[tokio::test]
async fn a_refused_mutation_is_audited_with_its_kind_and_code() {
    let harness = Harness::start_with(FakeDatabase::new(), read_only()).await;
    let (mut peer, session) = open(&harness).await;
    let (_, body, _) = mutations().remove(6);

    tunnel(&mut peer, &session, body).await;

    let rows = tunnel_audit(&harness).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["request_kind"], "kv_set_key", "{rows:?}");
    assert_eq!(rows[0]["classification"], "Write", "{rows:?}");
    let failed = harness
        .audit_rows()
        .await
        .into_iter()
        .filter(|row| row.action.as_deref() == Some("operator_driver_request"))
        .collect::<Vec<_>>();
    assert_eq!(failed[0].error_code.as_deref(), Some("read_only"));
}

#[tokio::test]
async fn reads_and_read_classed_actions_still_run_on_a_read_only_profile() {
    let harness = Harness::start_with(FakeDatabase::new(), read_only()).await;
    let (mut peer, session) = open(&harness).await;

    let peek = tunnel(&mut peer, &session, root_action("peek")).await;
    let refresh = tunnel(&mut peer, &session, root_action("refresh")).await;
    let count = tunnel(
        &mut peer,
        &session,
        DriverRequestBody::KvKeyCount { keyspace: None },
    )
    .await;

    assert_eq!(response_kind(&peek), "RootSectionActionDone", "{peek}");
    assert_eq!(
        response_kind(&refresh),
        "RootSectionActionDone",
        "{refresh}"
    );
    assert_eq!(response_kind(&count), "KvKeyCountResult", "{count}");
}

#[tokio::test]
async fn an_environment_that_refuses_mutations_refuses_every_request_that_changes_data() {
    let harness =
        Harness::start_with(FakeDatabase::new(), environment(EnvironmentRule::ReadOnly)).await;
    let (mut peer, session) = open(&harness).await;

    for (name, body, call) in mutations() {
        let answer = tunnel(&mut peer, &session, body).await;

        assert_eq!(answer["code"], "environment_refused", "{name}: {answer}");
        assert!(!reached(&harness, name, call), "{name}");
    }
}

#[tokio::test]
async fn an_environment_that_requires_approval_is_refused_with_no_challenge_and_no_confirmation_helps()
 {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        environment(EnvironmentRule::RequireApproval),
    )
    .await;
    let (mut peer, session) = open(&harness).await;

    for (name, body, call) in mutations() {
        let answer = tunnel(&mut peer, &session, body.clone()).await;
        assert_eq!(answer["code"], "confirmation_required", "{name}: {answer}");
        assert!(
            answer["confirmation"].is_null(),
            "{name}: no challenge: {answer}"
        );

        let attached = peer
            .call(confirmed(&session, &body, &"ab".repeat(16), "prod-orders"))
            .await;
        assert_eq!(
            attached["code"], "confirmation_required",
            "{name}: {attached}"
        );
        assert!(!reached(&harness, name, call), "{name}");
    }
}

#[tokio::test]
async fn every_request_that_changes_data_is_challenged_and_runs_only_with_its_own_token() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        environment(EnvironmentRule::TypedConfirmation),
    )
    .await;
    let (mut peer, session) = open(&harness).await;

    for (name, body, call) in mutations() {
        let challenged = tunnel(&mut peer, &session, body.clone()).await;
        assert_eq!(
            challenged["code"], "confirmation_required",
            "{name}: {challenged}"
        );
        assert_eq!(
            challenged["confirmation"]["phrase"], "prod-orders",
            "{name}"
        );
        assert_eq!(
            challenged["confirmation"]["reasons"],
            json!(["environment_confirm_typed"]),
            "{name}"
        );
        assert!(
            !reached(&harness, name, call),
            "{name} waited for its confirmation"
        );

        let ran = peer
            .call(confirmed(
                &session,
                &body,
                &token(&challenged),
                "prod-orders",
            ))
            .await;

        assert_eq!(ran["type"], "driver_response", "{name}: {ran}");
        assert!(reached(&harness, name, call), "{name} ran once confirmed");
    }
}

#[tokio::test]
async fn a_token_is_bound_to_the_exact_request_and_is_spent_by_any_use() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        environment(EnvironmentRule::TypedConfirmation),
    )
    .await;
    let (mut peer, session) = open(&harness).await;
    let delete_key = |key: &str| DriverRequestBody::KvDeleteKey {
        request: KeyDeleteRequest::new(key),
    };
    let challenged = tunnel(&mut peer, &session, delete_key("session")).await;

    let other_key = peer
        .call(confirmed(
            &session,
            &delete_key("another"),
            &token(&challenged),
            "prod-orders",
        ))
        .await;

    assert_eq!(other_key["code"], "confirmation_refused", "{other_key}");
    assert!(harness.database.calls().is_empty(), "nothing ran");
    let spent = peer
        .call(confirmed(
            &session,
            &delete_key("session"),
            &token(&challenged),
            "prod-orders",
        ))
        .await;
    assert_eq!(
        spent["code"], "confirmation_refused",
        "the refused use spent it: {spent}"
    );

    let again = tunnel(&mut peer, &session, delete_key("session")).await;
    let wrong_phrase = peer
        .call(confirmed(
            &session,
            &delete_key("session"),
            &token(&again),
            "prod",
        ))
        .await;
    assert_eq!(
        wrong_phrase["code"], "confirmation_refused",
        "{wrong_phrase}"
    );
    let once = tunnel(&mut peer, &session, delete_key("session")).await;
    peer.call(confirmed(
        &session,
        &delete_key("session"),
        &token(&once),
        "prod-orders",
    ))
    .await;
    let replay = peer
        .call(confirmed(
            &session,
            &delete_key("session"),
            &token(&once),
            "prod-orders",
        ))
        .await;
    assert_eq!(
        replay["code"], "confirmation_refused",
        "a token runs once: {replay}"
    );
    assert_eq!(
        harness
            .database
            .calls()
            .iter()
            .filter(|call| *call == "kv_delete_key")
            .count(),
        1
    );
}

#[tokio::test]
async fn a_tunnelled_statement_and_an_execute_statement_share_the_identity_of_the_statement() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        environment(EnvironmentRule::TypedConfirmation),
    )
    .await;
    let (mut peer, session) = open(&harness).await;
    let sql = "UPDATE orders SET status = 'shipped' WHERE id = 1";
    let body = DriverRequestBody::Execute {
        request: request(sql),
    };
    let challenged = tunnel(&mut peer, &session, body).await;

    let ran = peer
        .call(
            super::harness::execute_op(&session, sql)
                .as_object()
                .map(|op| {
                    let mut op = Json::Object(op.clone());
                    op["confirmation"] =
                        json!({"token": token(&challenged), "phrase": "prod-orders"});
                    op
                })
                .expect("an operation"),
        )
        .await;

    assert_eq!(ran["type"], "statement_executed", "{ran}");
}

#[tokio::test]
async fn a_client_that_cannot_confirm_gets_the_refusal_and_never_a_challenge() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        environment(EnvironmentRule::TypedConfirmation),
    )
    .await;
    let mut peer = harness.peer(&["sessions", "driver_tunnel"]).await;
    let session = peer.open_session(&harness.profile_id).await;
    let (_, body, _) = mutations().remove(7);

    let refused = tunnel(&mut peer, &session, body.clone()).await;
    let attached = peer
        .call(confirmed(&session, &body, &"cd".repeat(16), "prod-orders"))
        .await;

    assert_eq!(refused["code"], "confirmation_required", "{refused}");
    assert!(refused["confirmation"].is_null(), "{refused}");
    assert_eq!(attached["code"], "confirmation_refused", "{attached}");
    assert!(harness.database.calls().is_empty());
}

#[tokio::test]
async fn requests_whose_structure_is_dangerous_need_a_confirmation_on_a_profile_with_no_rule() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let (mut peer, session) = open(&harness).await;
    let cases: Vec<(&str, DriverRequestBody, &str, &str)> = vec![
        (
            "an update that names no row",
            DriverRequestBody::UpdateRow {
                patch: RowPatch::new(
                    RowIdentity::composite(Vec::new(), Vec::new()),
                    "orders".to_string(),
                    None,
                    vec![("status".to_string(), Value::Text("x".to_string()))],
                ),
            },
            "dangerous:update_no_where",
            "update_row",
        ),
        (
            "a delete that names no row",
            DriverRequestBody::DeleteRow {
                delete: RowDelete::new(
                    RowIdentity::composite(Vec::new(), Vec::new()),
                    "orders".to_string(),
                    None,
                ),
            },
            "dangerous:delete_no_where",
            "delete_row",
        ),
        (
            "a deleteMany with an empty filter",
            DriverRequestBody::DeleteDocument {
                delete: DocumentDeleteDto::from(DocumentDelete {
                    collection: "orders".to_string(),
                    database: None,
                    filter: DocumentFilter::new(json!({})),
                    many: true,
                }),
            },
            "dangerous:mongo_delete_many",
            "delete_document",
        ),
        (
            "an updateMany with an empty filter",
            DriverRequestBody::UpdateDocument {
                update: DocumentUpdateDto::from(DocumentUpdate {
                    collection: "orders".to_string(),
                    database: None,
                    filter: DocumentFilter::new(json!(null)),
                    update: json!({"$set": {"a": 1}}),
                    many: true,
                    upsert: false,
                }),
            },
            "dangerous:mongo_update_many",
            "update_document",
        ),
    ];

    for (what, body, reason, call) in cases {
        let challenged = tunnel(&mut peer, &session, body.clone()).await;

        assert_eq!(
            challenged["code"], "confirmation_required",
            "{what}: {challenged}"
        );
        assert_eq!(
            challenged["confirmation"]["reasons"],
            json!([reason]),
            "{what}"
        );
        assert!(
            !harness.database.calls().contains(&call.to_string()),
            "{what}"
        );
        let ran = peer
            .call(confirmed(
                &session,
                &body,
                &token(&challenged),
                "prod-orders",
            ))
            .await;
        assert_eq!(ran["type"], "driver_response", "{what}: {ran}");
        assert!(
            harness.database.calls().contains(&call.to_string()),
            "{what}"
        );
    }
}

#[tokio::test]
async fn a_request_the_daemon_cannot_classify_is_refused_and_audited() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let (mut peer, session) = open(&harness).await;
    let unknown_action = root_action("vaporize");
    let unknown_section = DriverRequestBody::ExecuteRootSectionAction {
        section_id: "nowhere".to_string(),
        item_id: "x".to_string(),
        action_id: "delete".to_string(),
    };
    let unpaired_identity = DriverRequestBody::UpdateRow {
        patch: RowPatch::new(
            RowIdentity::Composite {
                columns: vec!["id".to_string(), "tenant".to_string()],
                values: vec![Value::Int(1)],
            },
            "orders".to_string(),
            None,
            vec![("status".to_string(), Value::Text("x".to_string()))],
        ),
    };

    for body in [unknown_action, unknown_section, unpaired_identity] {
        let answer = tunnel(&mut peer, &session, body.clone()).await;

        assert_eq!(answer["type"], "error", "{body:?}: {answer}");
        assert_eq!(
            answer["code"], "unclassifiable_request",
            "{body:?}: {answer}"
        );
    }

    assert!(
        harness
            .database
            .calls()
            .iter()
            .all(|call| call == "root_sections"),
        "nothing but the declaration was read: {:?}",
        harness.database.calls()
    );
    assert_eq!(
        tunnel_audit(&harness).await.len(),
        3,
        "each refusal is a row"
    );
}

#[tokio::test]
async fn a_confirmed_mutation_is_audited_with_what_the_confirmation_did_and_never_the_token() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        environment(EnvironmentRule::TypedConfirmation),
    )
    .await;
    let (mut peer, session) = open(&harness).await;
    let (_, body, _) = mutations().remove(7);
    let challenged = tunnel(&mut peer, &session, body.clone()).await;
    let secret_token = token(&challenged);

    peer.call(confirmed(&session, &body, &secret_token, "prod-orders"))
        .await;

    let rows = tunnel_audit(&harness).await;
    let labels: Vec<_> = rows.iter().map(|row| row["confirmation"].clone()).collect();
    assert!(labels.contains(&json!("challenge_issued")), "{rows:?}");
    assert!(labels.contains(&json!("confirmed")), "{rows:?}");
    assert!(
        rows.iter()
            .all(|row| row["request_kind"] == "kv_delete_key"),
        "{rows:?}"
    );
    let everything = serde_json::to_string(
        &harness
            .audit_rows()
            .await
            .into_iter()
            .map(|row| (row.summary, row.details_json))
            .collect::<Vec<_>>(),
    )
    .expect("rows");
    assert!(
        !everything.contains(&secret_token),
        "the token is never audited"
    );
    assert!(
        !everything.contains("session"),
        "the key is never audited: {everything}"
    );
}

#[tokio::test]
async fn mutations_draw_on_the_request_rate_limit_like_every_other_request() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let (mut peer, session) = open(&harness).await;
    let (_, body, _) = mutations().remove(7);

    // Pipelined, so the bucket cannot refill between requests.
    let mut ids = Vec::new();
    for _ in 0..(crate::operator::REQUEST_BURST + 50) {
        ids.push(peer.send(tunnel_op(&session, &body)).await);
    }
    let mut limited = false;
    for id in ids {
        limited |= peer.answer(id).await["code"] == "rate_limited";
    }

    assert!(
        limited,
        "a uid cannot send mutations faster than the channel's rate"
    );
}
