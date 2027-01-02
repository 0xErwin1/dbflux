//! Environment safety rules through the production governance path: the rule
//! is read live from the store for the profile's environment and override, and
//! applies before the policy engine.

use super::*;
use dbflux_mcp::server::authorization::{
    ENVIRONMENT_REQUIRES_TYPED_CONFIRMATION_CODE, ENVIRONMENT_RULE_REFUSED_CODE,
};
use dbflux_storage::repositories::environments::EnvironmentDto;

const ALLOW_POLICY: &str = "allow-writes";
const TOOL: &str = "insert_record";

struct Fixture {
    state: ServerState,
    connection_id: String,
    db_path: std::path::PathBuf,
    environment_id: uuid::Uuid,
    _store_dir: tempfile::TempDir,
}

fn store_rule(db_path: &std::path::Path, environment_id: uuid::Uuid, rule: &str) {
    let storage = dbflux_storage::StorageRuntime::for_path(db_path.to_path_buf())
        .expect("storage should initialize");
    storage
        .environments()
        .upsert(&EnvironmentDto {
            id: environment_id.to_string(),
            name: Some("Pre-prod".to_string()),
            tone: "warning".to_string(),
            rule: rule.to_string(),
            built_in: false,
        })
        .expect("environment should be stored");
}

/// A state whose profile belongs to a custom environment with `rule` and
/// carries `rule_override`, both stored. With `policy_allows_writes` the test
/// client's policy allows writes and destructive calls outright; otherwise it
/// has the admin role, which sends them to approval.
async fn fixture(rule: &str, rule_override: Option<&str>, policy_allows_writes: bool) -> Fixture {
    let (mut state, connection_id) = state_with_profile(false).await;

    let store_dir = tempfile::tempdir().expect("temp dir should be created");
    let db_path = store_dir.path().join("dbflux.db");
    let environment_id = uuid::Uuid::new_v4();
    store_rule(&db_path, environment_id, rule);

    let storage = dbflux_storage::StorageRuntime::for_path(db_path.clone())
        .expect("storage should initialize");
    let profile_uuid: uuid::Uuid = connection_id.parse().expect("profile id is a uuid");
    let mut stored = dbflux_storage::repositories::connection_profiles::ConnectionProfileDto::new(
        profile_uuid,
        "environment-test".to_string(),
    );
    stored.custom_environment_id = Some(environment_id.to_string());
    stored.environment_rule_override = rule_override.map(str::to_string);
    storage
        .connection_profiles()
        .insert(&stored)
        .expect("profile should be stored");

    state.profile_store_path = Some(db_path.clone());

    if policy_allows_writes {
        let mut runtime = state.runtime.write().await;
        runtime
            .upsert_policy_mut(dbflux_mcp::ToolPolicyDto {
                id: ALLOW_POLICY.to_string(),
                allowed_tools: vec![TOOL.to_string()],
                allowed_classes: vec![
                    "read".to_string(),
                    "write".to_string(),
                    "destructive".to_string(),
                ],
                approval_classes: Vec::new(),
            })
            .expect("policy should save");
        runtime
            .save_connection_policy_assignment_mut(dbflux_mcp::ConnectionPolicyAssignmentDto {
                connection_id: connection_id.clone(),
                assignments: vec![dbflux_policy::ConnectionPolicyAssignment {
                    actor_id: "test-client".to_string(),
                    scope: dbflux_policy::PolicyBindingScope {
                        connection_id: connection_id.clone(),
                    },
                    role_ids: Vec::new(),
                    policy_ids: vec![ALLOW_POLICY.to_string()],
                }],
            })
            .expect("assignment should save");
    }

    Fixture {
        state,
        connection_id,
        db_path,
        environment_id,
        _store_dir: store_dir,
    }
}

async fn call(
    fixture: &Fixture,
    classification: ExecutionClassification,
) -> (Result<CallToolResult, McpError>, bool) {
    authorize_on(
        fixture.state.clone(),
        &fixture.connection_id,
        TOOL,
        classification,
    )
    .await
}

fn denied_with(result: Result<CallToolResult, McpError>, code: &str) {
    let error = result.expect_err("the call must be denied");
    assert_eq!(
        error.data,
        Some(serde_json::json!({ "code": code })),
        "{}",
        error.message
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rule_less_environment_leaves_the_policy_decision_unchanged() {
    let allowing = fixture("none", None, true).await;
    let (result, handler_ran) = call(&allowing, ExecutionClassification::Write).await;
    assert!(result.is_ok(), "{result:?}");
    assert!(handler_ran);

    let asking = fixture("none", None, false).await;
    let (result, handler_ran) = call(&asking, ExecutionClassification::Write).await;
    queued_pending_id(&result.expect("the admin role queues a write"));
    assert!(!handler_ran);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_only_environment_refuses_a_write_the_policy_allows() {
    let fixture = fixture("read_only", None, true).await;

    let (result, handler_ran) = call(&fixture, ExecutionClassification::Write).await;

    denied_with(result, ENVIRONMENT_RULE_REFUSED_CODE);
    assert!(!handler_ran, "the handler must not run");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_only_environment_still_allows_a_read() {
    let fixture = fixture("read_only", None, true).await;

    let (result, handler_ran) = call(&fixture, ExecutionClassification::Read).await;

    assert!(result.is_ok(), "{result:?}");
    assert!(handler_ran);
}

#[tokio::test(flavor = "multi_thread")]
async fn block_destructive_refuses_a_destructive_call_and_lets_a_write_through() {
    let fixture = fixture("block_destructive", None, true).await;

    let (result, handler_ran) = call(&fixture, ExecutionClassification::Destructive).await;
    denied_with(result, ENVIRONMENT_RULE_REFUSED_CODE);
    assert!(!handler_ran);

    let (result, handler_ran) = call(&fixture, ExecutionClassification::Write).await;
    assert!(result.is_ok(), "{result:?}");
    assert!(handler_ran);
}

#[tokio::test(flavor = "multi_thread")]
async fn typed_confirmation_denies_a_write_the_policy_allows() {
    let fixture = fixture("typed_confirmation", None, true).await;

    let (result, handler_ran) = call(&fixture, ExecutionClassification::Write).await;

    denied_with(result, ENVIRONMENT_REQUIRES_TYPED_CONFIRMATION_CODE);
    assert!(!handler_ran);
}

#[tokio::test(flavor = "multi_thread")]
async fn require_approval_queues_a_write_the_policy_allows_until_a_person_approves() {
    let fixture = fixture("require_approval", None, true).await;

    let (result, handler_ran) = call(&fixture, ExecutionClassification::Write).await;
    let pending_id = queued_pending_id(&result.expect("the call is queued, not failed"));
    assert!(!handler_ran, "the call must wait for approval");

    approve_pending(&fixture.state, &pending_id).await;

    let (result, handler_ran) = call(&fixture, ExecutionClassification::Write).await;
    assert!(result.is_ok(), "{result:?}");
    assert!(handler_ran, "the approved call runs");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_approved_call_is_still_refused_after_the_environment_turns_read_only() {
    let fixture = fixture("none", None, false).await;

    let (result, _) = call(&fixture, ExecutionClassification::Write).await;
    let pending_id = queued_pending_id(&result.expect("the admin role queues a write"));
    approve_pending(&fixture.state, &pending_id).await;

    store_rule(&fixture.db_path, fixture.environment_id, "read_only");

    let (result, handler_ran) = call(&fixture, ExecutionClassification::Write).await;
    denied_with(result, ENVIRONMENT_RULE_REFUSED_CODE);
    assert!(!handler_ran, "an approval must not override a refusal");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_approved_call_is_still_denied_after_the_environment_requires_typed_confirmation() {
    let fixture = fixture("none", None, false).await;

    let (result, _) = call(&fixture, ExecutionClassification::Write).await;
    let pending_id = queued_pending_id(&result.expect("the admin role queues a write"));
    approve_pending(&fixture.state, &pending_id).await;

    store_rule(
        &fixture.db_path,
        fixture.environment_id,
        "typed_confirmation",
    );

    let (result, handler_ran) = call(&fixture, ExecutionClassification::Write).await;
    denied_with(result, ENVIRONMENT_REQUIRES_TYPED_CONFIRMATION_CODE);
    assert!(!handler_ran);
}

#[tokio::test(flavor = "multi_thread")]
async fn warn_runs_the_call_and_records_the_warning_in_the_audit() {
    let fixture = fixture("warn_only", None, true).await;

    let (result, handler_ran) = call(&fixture, ExecutionClassification::Write).await;
    assert!(result.is_ok(), "{result:?}");
    assert!(handler_ran);

    let runtime = fixture.state.runtime.read().await;
    let events = runtime
        .audit_service()
        .query_extended(&dbflux_audit::query::AuditQueryFilter {
            action: Some(actions::MCP_AUTHORIZE.as_str().to_string()),
            ..Default::default()
        })
        .expect("audit query should succeed");
    assert!(
        events.iter().any(|event| event
            .details_json
            .as_deref()
            .unwrap_or_default()
            .contains("\"environment_decision\":\"warn\"")),
        "the authorization event records the warning: {events:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_profile_override_can_only_tighten_the_environment_rule() {
    let tightened = fixture("none", Some("read_only"), true).await;
    let (result, handler_ran) = call(&tightened, ExecutionClassification::Write).await;
    denied_with(result, ENVIRONMENT_RULE_REFUSED_CODE);
    assert!(!handler_ran);

    let loosened = fixture("read_only", Some("none"), true).await;
    let (result, handler_ran) = call(&loosened, ExecutionClassification::Write).await;
    denied_with(result, ENVIRONMENT_RULE_REFUSED_CODE);
    assert!(!handler_ran);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rule_stored_after_the_server_started_applies_to_the_next_call() {
    let fixture = fixture("none", None, true).await;

    let (result, _) = call(&fixture, ExecutionClassification::Write).await;
    assert!(result.is_ok(), "{result:?}");

    store_rule(&fixture.db_path, fixture.environment_id, "read_only");

    let (result, handler_ran) = call(&fixture, ExecutionClassification::Write).await;
    denied_with(result, ENVIRONMENT_RULE_REFUSED_CODE);
    assert!(!handler_ran);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_environment_rule_never_turns_a_policy_deny_into_an_allow() {
    for rule in ["warn_only", "require_approval"] {
        let fixture = fixture(rule, None, false).await;
        {
            let mut runtime = fixture.state.runtime.write().await;
            runtime
                .upsert_policy_mut(dbflux_mcp::ToolPolicyDto {
                    id: "reads-only".to_string(),
                    allowed_tools: vec![TOOL.to_string()],
                    allowed_classes: vec!["read".to_string()],
                    approval_classes: Vec::new(),
                })
                .expect("policy should save");
            runtime
                .save_connection_policy_assignment_mut(dbflux_mcp::ConnectionPolicyAssignmentDto {
                    connection_id: fixture.connection_id.clone(),
                    assignments: vec![dbflux_policy::ConnectionPolicyAssignment {
                        actor_id: "test-client".to_string(),
                        scope: dbflux_policy::PolicyBindingScope {
                            connection_id: fixture.connection_id.clone(),
                        },
                        role_ids: Vec::new(),
                        policy_ids: vec!["reads-only".to_string()],
                    }],
                })
                .expect("assignment should save");
        }

        let (result, handler_ran) = call(&fixture, ExecutionClassification::Write).await;

        denied_with(result, "policy_denied");
        assert!(!handler_ran, "{rule}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_store_refuses_a_write_the_policy_allows() {
    let mut fixture = fixture("none", None, true).await;
    let store_dir = tempfile::tempdir().expect("temp dir should be created");
    fixture.state.profile_store_path = Some(store_dir.path().join("missing").join("dbflux.db"));

    let decision = fixture
        .state
        .environment_decision(&fixture.connection_id, ExecutionClassification::Write)
        .await;
    assert_eq!(
        decision,
        dbflux_core::EnvironmentDecision::Refuse(dbflux_core::EnvironmentRefusal::ReadOnly)
    );

    let decision = fixture
        .state
        .environment_decision(&fixture.connection_id, ExecutionClassification::Read)
        .await;
    assert_eq!(decision, dbflux_core::EnvironmentDecision::Allow);
}

async fn approve_pending(state: &ServerState, pending_id: &str) {
    state
        .runtime
        .write()
        .await
        .approve_pending_execution_with_origin_mut(pending_id, "local", EventOrigin::local())
        .expect("a person should be able to approve the pending execution");
}

async fn authorization_details(fixture: &Fixture) -> Vec<serde_json::Value> {
    let runtime = fixture.state.runtime.read().await;
    runtime
        .audit_service()
        .query_extended(&dbflux_audit::query::AuditQueryFilter {
            action: Some(actions::MCP_AUTHORIZE.as_str().to_string()),
            ..Default::default()
        })
        .expect("audit query should succeed")
        .into_iter()
        .map(|event| {
            serde_json::from_str(event.details_json.as_deref().expect("details"))
                .expect("details are json")
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_call_records_the_custom_environment_the_rule_and_the_refusal() {
    let fixture = fixture("read_only", None, true).await;

    let (result, _) = call(&fixture, ExecutionClassification::Write).await;
    denied_with(result, ENVIRONMENT_RULE_REFUSED_CODE);

    let details = authorization_details(&fixture).await;
    assert_eq!(details.len(), 1);
    assert_eq!(
        details[0]["environment"],
        format!("custom:{}", fixture.environment_id)
    );
    assert_eq!(details[0]["environment_name"], "Pre-prod");
    assert_eq!(details[0]["environment_rule"], "read_only");
    assert_eq!(details[0]["environment_decision"], "refuse");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_warned_call_records_the_environment_and_the_rule() {
    let fixture = fixture("warn_only", None, true).await;

    let (result, _) = call(&fixture, ExecutionClassification::Write).await;
    assert!(result.is_ok(), "{result:?}");

    let details = authorization_details(&fixture).await;
    assert_eq!(details[0]["environment_name"], "Pre-prod");
    assert_eq!(details[0]["environment_rule"], "warn_only");
    assert_eq!(details[0]["environment_decision"], "warn");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_queued_for_approval_records_the_environment_and_the_rule() {
    let fixture = fixture("require_approval", None, true).await;

    let (result, _) = call(&fixture, ExecutionClassification::Write).await;
    queued_pending_id(&result.expect("the environment queues the write"));

    let details = authorization_details(&fixture).await;
    assert_eq!(details[0]["environment_name"], "Pre-prod");
    assert_eq!(details[0]["environment_rule"], "require_approval");
    assert_eq!(details[0]["environment_decision"], "require_approval");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_on_a_rule_less_environment_records_only_the_environment() {
    let fixture = fixture("none", None, true).await;

    let (result, _) = call(&fixture, ExecutionClassification::Read).await;
    assert!(result.is_ok(), "{result:?}");

    let details = authorization_details(&fixture).await;
    assert_eq!(
        details[0]["environment"],
        format!("custom:{}", fixture.environment_id)
    );
    assert!(details[0].get("environment_rule").is_none());
    assert!(details[0].get("environment_decision").is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_profile_without_an_environment_records_no_environment_keys() {
    let (state, connection_id) = state_with_profile(false).await;

    let (result, _) = authorize_on(
        state.clone(),
        &connection_id,
        TOOL,
        ExecutionClassification::Read,
    )
    .await;
    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = result;

    let runtime = state.runtime.read().await;
    for event in runtime
        .audit_service()
        .query_extended(&dbflux_audit::query::AuditQueryFilter {
            action: Some(actions::MCP_AUTHORIZE.as_str().to_string()),
            ..Default::default()
        })
        .expect("audit query should succeed")
    {
        let details = event.details_json.unwrap_or_default();
        assert!(!details.contains("environment"), "{details}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_execution_event_records_the_environment_and_the_warning() {
    let fixture = fixture("warn_only", None, true).await;

    let (result, handler_ran) = call(&fixture, ExecutionClassification::Write).await;
    assert!(result.is_ok(), "{result:?}");
    assert!(handler_ran);

    let runtime = fixture.state.runtime.read().await;
    let events = runtime
        .audit_service()
        .query_extended(&dbflux_audit::query::AuditQueryFilter {
            action: Some(actions::MCP_TOOL_EXECUTE.as_str().to_string()),
            ..Default::default()
        })
        .expect("audit query should succeed");
    assert_eq!(events.len(), 1);
    let details: serde_json::Value =
        serde_json::from_str(events[0].details_json.as_deref().expect("details")).expect("json");
    assert_eq!(
        details["environment"],
        format!("custom:{}", fixture.environment_id)
    );
    assert_eq!(details["environment_rule"], "warn_only");
    assert_eq!(details["environment_decision"], "warn");
}

/// The gate that runs before a connection opens records its refusal with the
/// same environment facts as the full authorization.
#[tokio::test(flavor = "multi_thread")]
async fn the_gate_records_the_environment_the_rule_and_the_refusal() {
    let fixture = fixture("read_only", None, true).await;

    let error = GovernanceMiddleware::new(fixture.state.clone())
        .refuse_before_connect(
            TOOL,
            &fixture.connection_id,
            &[ExecutionClassification::Write],
        )
        .await
        .expect_err("the gate refuses the write");
    assert_eq!(
        error.data,
        Some(serde_json::json!({ "code": ENVIRONMENT_RULE_REFUSED_CODE }))
    );

    let details = authorization_details(&fixture).await;
    assert_eq!(details.len(), 1);
    assert_eq!(details[0]["environment_name"], "Pre-prod");
    assert_eq!(details[0]["environment_rule"], "read_only");
    assert_eq!(details[0]["environment_decision"], "refuse");
}
