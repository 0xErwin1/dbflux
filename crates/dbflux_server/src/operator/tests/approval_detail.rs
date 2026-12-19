//! The detail of a pending execution over the operator protocol: frame in,
//! frame out, and what reached the database in between.

use std::time::Duration;

use dbflux_approval::ExecutionPlan;
use dbflux_core::{
    ColumnKind, ColumnMeta, EnvironmentRule, ExecutionClassification, QueryResult,
    ReadOnlyEnforcement, Value,
};
use serde_json::{Value as Json, json};

use super::harness::{FakeDatabase, Harness, ProfileSetup};

const PLANTED_SECRET: &str = "hunter2-planted-secret";

fn column(name: &str) -> ColumnMeta {
    ColumnMeta {
        name: name.to_string(),
        type_name: "text".to_string(),
        kind: ColumnKind::Text,
        nullable: true,
        is_primary_key: false,
    }
}

/// A database whose table has three rows of an id, a status and a password.
fn database_with_orders(rows: usize) -> FakeDatabase {
    FakeDatabase::new().with_executor(move |_| {
        Ok(QueryResult::table(
            vec![column("id"), column("status"), column("password")],
            (0..rows)
                .map(|index| {
                    vec![
                        Value::Int(i64::try_from(index).expect("small")),
                        Value::Text("cancelled".to_string()),
                        Value::Text(PLANTED_SECRET.to_string()),
                    ]
                })
                .collect(),
            None,
            Duration::ZERO,
        ))
    })
}

fn delete_plan(connection_id: &str, payload: Json) -> ExecutionPlan {
    ExecutionPlan {
        connection_id: connection_id.to_string(),
        actor_id: "agent-a".to_string(),
        tool_id: "delete_records".to_string(),
        classification: ExecutionClassification::Destructive,
        payload,
    }
}

async fn queue(harness: &Harness, plan: &ExecutionPlan) -> String {
    let runtime = harness.server.state.runtime.read().await;
    runtime
        .approval_service()
        .store()
        .create_pending(plan, None)
        .expect("queue the execution")
        .id
        .to_string()
}

fn orders_payload() -> Json {
    json!({"table": "orders", "where": {"status": "cancelled"}})
}

async fn detail_of(harness: &Harness, plan: &ExecutionPlan) -> Json {
    let pending_id = queue(harness, plan).await;
    let mut peer = harness.full_peer().await;
    peer.call(json!({"op": "get_pending_approval", "pending_id": pending_id}))
        .await
}

#[tokio::test]
async fn the_detail_reports_who_asked_where_and_how_the_call_runs() {
    let harness = Harness::start(database_with_orders(2)).await;
    {
        let mut runtime = harness.server.state.runtime.write().await;
        runtime
            .upsert_trusted_client_mut(dbflux_mcp::TrustedClientDto {
                id: "agent-a".to_string(),
                name: "Claude on the build box".to_string(),
                issuer: None,
                active: true,
            })
            .expect("client");
        runtime
            .upsert_policy_mut(dbflux_mcp::ToolPolicyDto {
                id: "ask-before-delete".to_string(),
                allowed_tools: vec!["delete_records".to_string()],
                allowed_classes: Vec::new(),
                approval_classes: vec!["destructive".to_string()],
            })
            .expect("policy");
        runtime
            .save_connection_policy_assignment_mut(
                serde_json::from_value(json!({
                    "connection_id": harness.profile_id,
                    "assignments": [{
                        "actor_id": "agent-a",
                        "scope": {"connection_id": harness.profile_id},
                        "role_ids": [],
                        "policy_ids": ["ask-before-delete"],
                    }],
                }))
                .expect("an assignment"),
            )
            .expect("assignment");
    }
    let plan = delete_plan(&harness.profile_id, orders_payload());

    let answer = detail_of(&harness, &plan).await;

    assert_eq!(answer["type"], "pending_approval_detail", "{answer}");
    let detail = &answer["detail"];
    assert_eq!(
        detail["client"],
        json!({"id": "agent-a", "label": "Claude on the build box"})
    );
    assert_eq!(detail["connection"]["id"], harness.profile_id.as_str());
    assert_eq!(detail["connection"]["profile_name"], "prod-orders");
    assert_eq!(detail["connection"]["driver"], "postgres");
    assert_eq!(detail["rule"]["kind"], "policy", "{detail}");
    assert_eq!(detail["rule"]["policy_ids"], json!(["ask-before-delete"]));
    assert_eq!(
        detail["runs_as"], "postgres",
        "the profile's database user: {detail}"
    );
    assert_eq!(detail["transaction_mode"], "single_statement");
    assert_eq!(detail["approval"]["tool_id"], "delete_records");
    assert_eq!(detail["approval"]["classification"], "Destructive");
}

#[tokio::test]
async fn the_detail_names_the_environment_rule_when_no_policy_asks() {
    let harness = Harness::start_with(
        database_with_orders(1),
        ProfileSetup {
            environment_rule: Some(EnvironmentRule::RequireApproval),
            ..ProfileSetup::default()
        },
    )
    .await;
    let plan = delete_plan(&harness.profile_id, orders_payload());

    let answer = detail_of(&harness, &plan).await;

    assert_eq!(answer["detail"]["rule"]["kind"], "environment", "{answer}");
    assert_eq!(answer["detail"]["rule"]["policy_ids"], json!([]));

    let plain = Harness::start(database_with_orders(1)).await;
    let plan = delete_plan(&plain.profile_id, orders_payload());
    let answer = detail_of(&plain, &plan).await;
    assert_eq!(answer["detail"]["rule"]["kind"], "unknown", "{answer}");
}

#[tokio::test]
async fn the_estimate_and_the_sample_are_read_only_reads_and_the_statement_never_runs() {
    let harness = Harness::start(database_with_orders(3)).await;
    let plan = delete_plan(&harness.profile_id, orders_payload());

    let answer = detail_of(&harness, &plan).await;

    let detail = &answer["detail"];
    assert_eq!(
        detail["estimate"],
        json!({"status": "available", "rows": 42, "exact": true, "method": "count"}),
        "{detail}"
    );
    assert_eq!(detail["sample"]["status"], "available", "{detail}");
    assert_eq!(
        detail["sample"]["columns"],
        json!(["id", "status", "password"])
    );
    assert_eq!(detail["sample"]["rows"].as_array().expect("rows").len(), 3);
    assert_eq!(detail["sample"]["truncated"], false);
    assert_eq!(detail["sample"]["redacted_columns"], json!(["password"]));

    assert_eq!(
        harness.database.enforcements_of("count_table"),
        [ReadOnlyEnforcement::Required],
        "the count runs where the database refuses writes"
    );
    assert_eq!(
        harness.database.enforcements_of("browse_table"),
        [ReadOnlyEnforcement::Required],
        "so does the sample"
    );
    assert!(
        harness.database.executed().is_empty(),
        "the pending statement is never executed: {:?}",
        harness.database.executed()
    );
    let calls = harness.database.calls();
    assert!(
        calls.iter().all(|call| matches!(
            call.as_str(),
            "plan_semantic_request" | "count_table" | "browse_table"
        )),
        "only planning and the two reads reach the connection: {calls:?}"
    );
}

#[tokio::test]
async fn a_secret_never_reaches_the_plan_the_sample_or_the_audit_row() {
    let harness = Harness::start(database_with_orders(2)).await;
    let mut plan = delete_plan(
        &harness.profile_id,
        json!({
            "table": "users",
            "where": {"id": 7},
            "set": {"name": "x", "password": PLANTED_SECRET},
            "api_key": PLANTED_SECRET,
        }),
    );
    plan.tool_id = "update_records".to_string();
    plan.classification = ExecutionClassification::Write;

    let answer = detail_of(&harness, &plan).await;

    let raw = answer.to_string();
    assert!(!raw.contains(PLANTED_SECRET), "{raw}");
    let detail = &answer["detail"];
    assert_eq!(detail["plan"]["arguments"]["api_key"], "[REDACTED]");
    assert_eq!(detail["plan"]["arguments"]["set"]["password"], "[REDACTED]");
    assert!(
        detail["plan"]["redactions"].as_u64().expect("a count") >= 2,
        "{detail}"
    );
    let text = detail["plan"]["text"].as_str().expect("the planned text");
    assert!(text.starts_with("UPDATE"), "{text}");
    assert!(text.contains("[REDACTED]"), "{text}");
    assert_eq!(detail["plan"]["language"], "sql");

    let rows = harness.audit_rows().await;
    let audited = serde_json::to_string(
        &rows
            .iter()
            .map(|row| (&row.summary, &row.details_json))
            .collect::<Vec<_>>(),
    )
    .expect("rows");
    assert!(!audited.contains(PLANTED_SECRET), "{audited}");
}

#[tokio::test]
async fn a_delete_is_planned_as_the_statement_and_a_truncate_as_its_own() {
    let harness = Harness::start(database_with_orders(1)).await;

    let delete = detail_of(
        &harness,
        &delete_plan(&harness.profile_id, orders_payload()),
    )
    .await;
    let text = delete["detail"]["plan"]["text"].as_str().expect("text");
    assert!(text.starts_with("DELETE FROM"), "{text}");
    assert!(text.contains("status"), "{text}");

    let mut truncate = delete_plan(&harness.profile_id, json!({"table": "orders"}));
    truncate.tool_id = "truncate_table".to_string();
    let answer = detail_of(&harness, &truncate).await;
    let text = answer["detail"]["plan"]["text"].as_str().expect("text");
    assert!(text.starts_with("TRUNCATE TABLE"), "{text}");
    assert_eq!(
        answer["detail"]["plan"]["language"], "sql",
        "a plan with text always names its language: {answer}"
    );
    assert_eq!(
        answer["detail"]["estimate"]["status"], "available",
        "{answer}"
    );
}

#[tokio::test]
async fn a_sample_is_bounded_and_says_it_was_cut() {
    let harness = Harness::start(database_with_orders(40)).await;

    let answer = detail_of(
        &harness,
        &delete_plan(&harness.profile_id, orders_payload()),
    )
    .await;

    let sample = &answer["detail"]["sample"];
    assert_eq!(
        sample["rows"].as_array().expect("rows").len(),
        5,
        "{sample}"
    );
    assert_eq!(sample["truncated"], true, "{sample}");
}

#[tokio::test]
async fn a_tool_with_no_preview_says_so_instead_of_guessing_and_touches_nothing() {
    let harness = Harness::start(database_with_orders(1)).await;
    let mut plan = delete_plan(
        &harness.profile_id,
        json!({"name": "events", "api_key": PLANTED_SECRET}),
    );
    plan.tool_id = "create_table".to_string();
    plan.classification = ExecutionClassification::AdminSafe;

    let answer = detail_of(&harness, &plan).await;

    let detail = &answer["detail"];
    assert_eq!(detail["estimate"]["status"], "unavailable", "{detail}");
    assert!(
        detail["estimate"]["reason"]
            .as_str()
            .expect("a reason")
            .contains("create_table"),
        "{detail}"
    );
    assert_eq!(detail["sample"]["status"], "unavailable", "{detail}");
    assert!(detail["plan"]["text"].is_null());
    assert_eq!(
        detail["plan"]["arguments"]["name"], "events",
        "the arguments still show, redacted"
    );
    assert_eq!(detail["plan"]["arguments"]["api_key"], "[REDACTED]");
    assert!(
        harness.database.calls().is_empty(),
        "no connection was made"
    );
}

#[tokio::test]
async fn a_driver_that_cannot_enforce_read_only_is_never_asked_to_read() {
    let mut database = database_with_orders(1);
    database.cannot_enforce_read_only = true;
    let harness = Harness::start(database).await;

    let answer = detail_of(
        &harness,
        &delete_plan(&harness.profile_id, orders_payload()),
    )
    .await;

    let detail = &answer["detail"];
    assert_eq!(detail["estimate"]["status"], "unavailable", "{detail}");
    assert!(
        detail["sample"]["reason"]
            .as_str()
            .expect("a reason")
            .contains("cannot enforce read-only"),
        "{detail}"
    );
    assert!(
        harness.database.calls().is_empty(),
        "{:?}",
        harness.database.calls()
    );
}

#[tokio::test]
async fn a_connection_that_is_not_a_profile_here_and_a_locked_store_are_reported_not_hidden() {
    let harness = Harness::start(database_with_orders(1)).await;
    let elsewhere = delete_plan("22222222-2222-2222-2222-222222222222", orders_payload());
    let answer = detail_of(&harness, &elsewhere).await;
    assert_eq!(answer["detail"]["connection"]["profile_name"], Json::Null);
    assert!(
        answer["detail"]["sample"]["reason"]
            .as_str()
            .expect("a reason")
            .contains("not a profile"),
        "{answer}"
    );
    assert_eq!(answer["detail"]["runs_as"], Json::Null);

    let stored = Harness::start_with(
        database_with_orders(1),
        ProfileSetup {
            via_store: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    stored.initialize_store();
    let answer = detail_of(&stored, &delete_plan(&stored.profile_id, orders_payload())).await;
    let reason = answer["detail"]["estimate"]["reason"]
        .as_str()
        .expect("a reason");
    assert!(reason.contains("secrets_locked"), "{reason}");
}

#[tokio::test]
async fn a_proxied_profile_is_not_previewed() {
    let harness = Harness::start_with(
        database_with_orders(1),
        ProfileSetup {
            via_proxy: true,
            ..ProfileSetup::default()
        },
    )
    .await;

    let answer = detail_of(
        &harness,
        &delete_plan(&harness.profile_id, orders_payload()),
    )
    .await;

    let reason = answer["detail"]["sample"]["reason"]
        .as_str()
        .expect("a reason");
    assert!(reason.contains("egress_unverifiable"), "{reason}");
    assert!(harness.database.calls().is_empty());
}

#[tokio::test]
async fn an_unknown_or_malformed_pending_id_is_not_found() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let mut peer = harness.full_peer().await;

    for id in ["00000000-0000-0000-0000-000000000000", "not-an-id"] {
        let answer = peer
            .call(json!({"op": "get_pending_approval", "pending_id": id}))
            .await;
        assert_eq!(answer["type"], "error", "{answer}");
        assert_eq!(answer["code"], "pending_not_found", "{answer}");
    }
}

#[tokio::test]
async fn a_client_that_did_not_declare_the_capability_is_refused() {
    let harness = Harness::start(database_with_orders(1)).await;
    let pending_id = queue(
        &harness,
        &delete_plan(&harness.profile_id, orders_payload()),
    )
    .await;
    let mut peer = harness
        .peer(&["sessions", "copy_profile", "approvals", "audit", "unlock"])
        .await;

    let answer = peer
        .call(json!({"op": "get_pending_approval", "pending_id": pending_id}))
        .await;

    assert_eq!(answer["code"], "not_supported", "{answer}");
    assert!(harness.database.calls().is_empty());
}

#[tokio::test]
async fn the_read_is_audited_with_what_came_back_and_no_value() {
    let harness = Harness::start(database_with_orders(2)).await;
    let plan = delete_plan(&harness.profile_id, orders_payload());

    let answer = detail_of(&harness, &plan).await;
    assert_eq!(answer["type"], "pending_approval_detail", "{answer}");

    let rows = harness.audit_rows().await;
    let row = rows
        .iter()
        .find(|row| row.action.as_deref() == Some("operator_approval_detail_read"))
        .expect("the read left a row");
    let details = row.details_json.as_deref().expect("details");
    assert!(details.contains("\"sample_rows\":2"), "{details}");
    assert!(details.contains("delete_records"), "{details}");
    assert!(
        !details.contains("cancelled"),
        "no cell value in the row: {details}"
    );
}

#[tokio::test]
async fn a_read_whose_audit_row_cannot_be_written_returns_no_detail() {
    let harness = Harness::start(database_with_orders(2)).await;
    // Make the first audit write fail, as a full or broken table would.
    let pending_id = queue(
        &harness,
        &delete_plan(&harness.profile_id, orders_payload()),
    )
    .await;
    dbflux_storage::test_support::execute_batch_at(
        &harness.audit_path(),
        "CREATE TRIGGER block_detail BEFORE INSERT ON aud_audit_events \
         WHEN NEW.action = 'operator_approval_detail_read' \
         BEGIN SELECT RAISE(ABORT, 'the audit table refuses this row'); END;",
    )
    .expect("block the audit rows");
    let mut peer = harness.full_peer().await;

    let answer = peer
        .call(json!({"op": "get_pending_approval", "pending_id": pending_id}))
        .await;

    assert_eq!(answer["type"], "error", "{answer}");
    assert_eq!(answer["code"], "audit_unavailable", "{answer}");
    assert!(answer.get("detail").is_none(), "{answer}");
    assert!(!answer.to_string().contains("cancelled"), "{answer}");
}

#[tokio::test]
async fn a_decided_execution_has_no_detail_and_no_read_reaches_the_database() {
    for decision in [
        json!({"op": "approve_execution"}),
        json!({"op": "reject_execution", "reason": "no"}),
    ] {
        let harness = Harness::start(database_with_orders(3)).await;
        let plan = delete_plan(&harness.profile_id, orders_payload());
        let pending_id = queue(&harness, &plan).await;
        let mut peer = harness.full_peer().await;

        let mut op = decision.clone();
        op["pending_id"] = json!(pending_id);
        let decided = peer.call(op).await;
        assert_ne!(decided["type"], "error", "{decided}");

        let answer = peer
            .call(json!({"op": "get_pending_approval", "pending_id": pending_id}))
            .await;
        assert_eq!(answer["type"], "error", "{answer}");
        assert_eq!(answer["code"], "pending_not_found", "{answer}");
        assert!(
            harness.database.calls().is_empty(),
            "a decided execution is not previewed: {:?}",
            harness.database.calls()
        );
        assert!(!answer.to_string().contains(PLANTED_SECRET), "{answer}");
    }
}

#[tokio::test]
async fn the_detail_names_the_environment_by_its_profile_id() {
    for (environment, id) in [
        (
            dbflux_core::ConnectionEnvironment::Development,
            "development",
        ),
        (dbflux_core::ConnectionEnvironment::Staging, "staging"),
        (dbflux_core::ConnectionEnvironment::Production, "production"),
    ] {
        let harness = Harness::start_with(
            database_with_orders(1),
            ProfileSetup {
                environment: Some(environment),
                ..ProfileSetup::default()
            },
        )
        .await;
        let plan = delete_plan(&harness.profile_id, orders_payload());

        let answer = detail_of(&harness, &plan).await;

        assert_eq!(
            answer["detail"]["connection"]["environment"], id,
            "{answer}"
        );
    }

    let plain = Harness::start(database_with_orders(1)).await;
    let plan = delete_plan(&plain.profile_id, orders_payload());
    let answer = detail_of(&plain, &plan).await;
    assert!(answer["detail"]["connection"]["environment"].is_null());
}
