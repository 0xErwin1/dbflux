//! T9c verifier probes: hidden values in approval-detail arguments and a
//! repeated hello on a push-events connection.

use std::time::Duration;

use dbflux_approval::ExecutionPlan;
use dbflux_core::ExecutionClassification;
use serde_json::{Value as Json, json};

use super::harness::{FakeDatabase, Harness, ProfileSetup};

const PLANTED: &str = "probe-planted-value-9f3";

async fn queue(harness: &Harness, plan: &ExecutionPlan) -> String {
    let runtime = harness.server.state.runtime.read().await;
    runtime
        .approval_service()
        .store()
        .create_pending(plan, None)
        .expect("queue")
        .id
        .to_string()
}

fn plan(connection_id: &str, tool: &str, payload: Json) -> ExecutionPlan {
    ExecutionPlan {
        connection_id: connection_id.to_string(),
        actor_id: "agent-a".to_string(),
        tool_id: tool.to_string(),
        classification: ExecutionClassification::Write,
        payload,
    }
}

async fn detail(harness: &Harness, plan: &ExecutionPlan) -> Json {
    let pending_id = queue(harness, plan).await;
    let mut peer = harness.full_peer().await;
    peer.call(json!({"op": "get_pending_approval", "pending_id": pending_id}))
        .await
}

#[tokio::test]
async fn a_password_under_a_compound_column_name_is_not_shown() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let plan = plan(
        &harness.profile_id,
        "update_records",
        json!({"table": "users", "where": {"id": 7}, "set": {"db_password": PLANTED}}),
    );
    let answer = detail(&harness, &plan).await;
    assert_eq!(answer["type"], "pending_approval_detail", "{answer}");
    assert!(!answer.to_string().contains(PLANTED), "{answer}");
}

#[tokio::test]
async fn a_token_in_a_where_value_is_not_shown() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let plan = plan(
        &harness.profile_id,
        "delete_records",
        json!({"table": "sessions", "where": {"api_token": PLANTED}}),
    );
    let answer = detail(&harness, &plan).await;
    assert_eq!(answer["type"], "pending_approval_detail", "{answer}");
    assert!(!answer.to_string().contains(PLANTED), "{answer}");
}

#[tokio::test]
async fn a_password_in_raw_sql_arguments_is_not_shown() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let plan = plan(
        &harness.profile_id,
        "execute_query",
        json!({"query": format!("ALTER USER app WITH PASSWORD '{PLANTED}'")}),
    );
    let answer = detail(&harness, &plan).await;
    assert_eq!(answer["type"], "pending_approval_detail", "{answer}");
    assert!(!answer.to_string().contains(PLANTED), "{answer}");
    assert!(harness.database.executed().is_empty());
}

#[tokio::test]
async fn a_second_hello_cannot_change_the_declared_capabilities() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            event_poll: Some(Duration::from_millis(15)),
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let again = peer
        .call(json!({
            "op": "hello",
            "protocol_version": 2,
            "client_name": "operator-test",
            "capabilities": ["approvals"],
        }))
        .await;
    assert_eq!(again["code"], "protocol_violation", "{again}");
}
