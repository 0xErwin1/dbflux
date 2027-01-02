//! The environment safety rule of a connection is enforced before the policy
//! engine: it can refuse a call, force approval, or warn, but it never turns a
//! policy deny into an allow and an approval never overrides a refusal.

use dbflux_approval::InMemoryPendingExecutionStore;
use dbflux_audit::AuditService;
use dbflux_core::observability::actions::MCP_AUTHORIZE;
use dbflux_core::observability::{EventCategory, EventOrigin};
use dbflux_core::{EnvironmentDecision, EnvironmentRefusal};
use dbflux_mcp::McpRuntime;
use dbflux_mcp::server::authorization::{
    APPROVAL_REQUIRED_CODE, AuthorizationOutcome, AuthorizationRequest,
    ENVIRONMENT_REQUIRES_TYPED_CONFIRMATION_CODE, ENVIRONMENT_RULE_REFUSED_CODE, authorize_request,
};
use dbflux_mcp::server::request_context::RequestIdentity;
use dbflux_policy::{
    ConnectionPolicyAssignment, ExecutionClassification, PolicyBindingScope, PolicyEngine,
    ToolPolicy, TrustedClient, TrustedClientRegistry,
};
use std::sync::Arc;

const ACTOR: &str = "agent-a";
const CONNECTION: &str = "conn-a";
const TOOL: &str = "update_records";

fn runtime_for_test(file_name: &str) -> McpRuntime {
    let path = dbflux_audit::temp_sqlite_path(file_name);
    if let Err(error) = std::fs::remove_file(&path) {
        assert_eq!(
            error.kind(),
            std::io::ErrorKind::NotFound,
            "stale audit database could not be removed: {error}"
        );
    }

    #[expect(
        clippy::expect_used,
        reason = "test helper: failing to initialize the audit service must abort the test loudly"
    )]
    let audit = AuditService::new_sqlite(&path).expect("audit service should initialize");

    McpRuntime::new(audit, Arc::new(InMemoryPendingExecutionStore::default()))
}

fn trusted_registry() -> TrustedClientRegistry {
    TrustedClientRegistry::new(vec![TrustedClient {
        id: ACTOR.to_string(),
        name: "Agent A".to_string(),
        issuer: None,
        active: true,
    }])
}

fn engine_with(
    allowed_classes: Vec<ExecutionClassification>,
    approval_classes: Vec<ExecutionClassification>,
) -> PolicyEngine {
    PolicyEngine::new(
        vec![ConnectionPolicyAssignment {
            actor_id: ACTOR.to_string(),
            scope: PolicyBindingScope {
                connection_id: CONNECTION.to_string(),
            },
            role_ids: Vec::new(),
            policy_ids: vec!["policy".to_string()],
        }],
        Vec::new(),
        vec![ToolPolicy {
            id: "policy".to_string(),
            allowed_tools: vec![TOOL.to_string()],
            allowed_classes,
            approval_classes,
        }],
    )
}

/// The policy allows writes and destructive calls outright.
fn allowing_engine() -> PolicyEngine {
    engine_with(
        vec![
            ExecutionClassification::Write,
            ExecutionClassification::Destructive,
        ],
        Vec::new(),
    )
}

/// The policy sends writes and destructive calls to approval.
fn asking_engine() -> PolicyEngine {
    engine_with(
        Vec::new(),
        vec![
            ExecutionClassification::Write,
            ExecutionClassification::Destructive,
        ],
    )
}

/// The policy allows reads only: a write is denied.
fn denying_engine() -> PolicyEngine {
    engine_with(vec![ExecutionClassification::Read], Vec::new())
}

fn request(
    classification: ExecutionClassification,
    environment_decision: EnvironmentDecision,
) -> AuthorizationRequest {
    AuthorizationRequest {
        identity: RequestIdentity {
            client_id: ACTOR.to_string(),
            issuer: None,
        },
        connection_id: CONNECTION.to_string(),
        tool_id: TOOL.to_string(),
        classification,
        mcp_enabled_for_connection: true,
        read_only_connection: false,
        environment_decision,
        environment: None,
        correlation_id: None,
        machine: None,
    }
}

fn payload() -> serde_json::Value {
    serde_json::json!({"table": "users", "set": {"active": false}})
}

fn authorize(
    runtime: &mut McpRuntime,
    engine: &PolicyEngine,
    classification: ExecutionClassification,
    environment_decision: EnvironmentDecision,
) -> AuthorizationOutcome {
    #[expect(
        clippy::expect_used,
        reason = "test helper: an unexpected authorization error must abort the test"
    )]
    runtime
        .authorize_with_approval_mut(
            &trusted_registry(),
            engine,
            &request(classification, environment_decision),
            payload(),
            1,
        )
        .expect("authorization should succeed")
}

fn authorize_events(
    runtime: &McpRuntime,
) -> Vec<dbflux_storage::repositories::audit::AuditEventDto> {
    #[expect(
        clippy::expect_used,
        reason = "test helper: failing to query the audit log must abort the test loudly"
    )]
    let mut entries = runtime
        .audit_service()
        .query_extended(&dbflux_audit::query::AuditQueryFilter {
            action: Some(MCP_AUTHORIZE.as_str().to_string()),
            category: Some(EventCategory::Mcp.as_str().to_string()),
            ..Default::default()
        })
        .expect("audit query should succeed");
    entries.sort_by_key(|entry| entry.id);
    entries
}

fn approve(runtime: &mut McpRuntime, pending_id: &str) {
    #[expect(clippy::expect_used, reason = "test helper: approval must succeed")]
    runtime
        .approve_pending_execution_with_origin_mut(pending_id, "local", EventOrigin::local())
        .expect("approval should succeed");
}

const REFUSALS: [EnvironmentRefusal; 2] = [
    EnvironmentRefusal::ReadOnly,
    EnvironmentRefusal::DestructiveBlocked,
];

#[test]
fn no_environment_rule_leaves_an_allowed_call_unchanged() {
    let mut runtime = runtime_for_test("dbflux-mcp-env-none.sqlite");

    let outcome = authorize(
        &mut runtime,
        &allowing_engine(),
        ExecutionClassification::Write,
        EnvironmentDecision::Allow,
    );

    assert!(outcome.allowed);
    assert!(outcome.deny_code.is_none());
    assert!(outcome.pending_execution_id.is_none());

    let events = authorize_events(&runtime);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].outcome.as_deref(), Some("success"));
    assert!(
        !events[0]
            .details_json
            .as_deref()
            .unwrap_or_default()
            .contains("environment_decision"),
        "a call without an environment rule records no environment decision"
    );
}

#[test]
fn no_environment_rule_leaves_a_queued_call_to_the_policy() {
    let mut runtime = runtime_for_test("dbflux-mcp-env-none-ask.sqlite");

    let outcome = authorize(
        &mut runtime,
        &asking_engine(),
        ExecutionClassification::Write,
        EnvironmentDecision::Allow,
    );

    assert_eq!(outcome.deny_code, Some(APPROVAL_REQUIRED_CODE));
    assert!(outcome.pending_execution_id.is_some());
}

#[test]
fn refuse_denies_a_call_the_policy_allows_and_audits_it() {
    for refusal in REFUSALS {
        let mut runtime = runtime_for_test("dbflux-mcp-env-refuse.sqlite");

        let outcome = authorize(
            &mut runtime,
            &allowing_engine(),
            ExecutionClassification::Write,
            EnvironmentDecision::Refuse(refusal),
        );

        assert!(!outcome.allowed, "{refusal:?}");
        assert_eq!(outcome.deny_code, Some(ENVIRONMENT_RULE_REFUSED_CODE));
        assert!(outcome.pending_execution_id.is_none());
        assert!(
            outcome
                .deny_reason
                .as_deref()
                .is_some_and(|reason| reason.contains("environment")),
            "the reason names the environment rule: {:?}",
            outcome.deny_reason
        );

        let events = authorize_events(&runtime);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].outcome.as_deref(), Some("failure"));
        assert_eq!(
            events[0].error_code.as_deref(),
            Some(ENVIRONMENT_RULE_REFUSED_CODE)
        );
    }
}

#[test]
fn refuse_does_not_queue_a_call_the_policy_sends_to_approval() {
    let mut runtime = runtime_for_test("dbflux-mcp-env-refuse-ask.sqlite");

    let outcome = authorize(
        &mut runtime,
        &asking_engine(),
        ExecutionClassification::Write,
        EnvironmentDecision::Refuse(EnvironmentRefusal::ReadOnly),
    );

    assert_eq!(outcome.deny_code, Some(ENVIRONMENT_RULE_REFUSED_CODE));
    assert!(outcome.pending_execution_id.is_none());
}

#[test]
fn refuse_denies_the_replay_of_an_approved_call() {
    let mut runtime = runtime_for_test("dbflux-mcp-env-refuse-replay.sqlite");
    let engine = asking_engine();

    let queued = authorize(
        &mut runtime,
        &engine,
        ExecutionClassification::Write,
        EnvironmentDecision::Allow,
    );
    let pending_id = queued
        .pending_execution_id
        .expect("the first call should be queued");
    approve(&mut runtime, &pending_id);

    let replay = authorize(
        &mut runtime,
        &engine,
        ExecutionClassification::Write,
        EnvironmentDecision::Refuse(EnvironmentRefusal::DestructiveBlocked),
    );

    assert!(!replay.allowed, "an approval must not override a refusal");
    assert_eq!(replay.deny_code, Some(ENVIRONMENT_RULE_REFUSED_CODE));
    assert!(replay.approved_execution_id.is_none());
}

#[test]
fn typed_confirmation_denies_a_call_the_policy_allows_and_audits_it() {
    let mut runtime = runtime_for_test("dbflux-mcp-env-typed.sqlite");

    let outcome = authorize(
        &mut runtime,
        &allowing_engine(),
        ExecutionClassification::Write,
        EnvironmentDecision::ConfirmTyped,
    );

    assert!(!outcome.allowed);
    assert_eq!(
        outcome.deny_code,
        Some(ENVIRONMENT_REQUIRES_TYPED_CONFIRMATION_CODE)
    );
    assert!(outcome.pending_execution_id.is_none());

    let events = authorize_events(&runtime);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].outcome.as_deref(), Some("failure"));
    assert_eq!(
        events[0].error_code.as_deref(),
        Some(ENVIRONMENT_REQUIRES_TYPED_CONFIRMATION_CODE)
    );
}

#[test]
fn typed_confirmation_denies_the_replay_of_an_approved_call() {
    let mut runtime = runtime_for_test("dbflux-mcp-env-typed-replay.sqlite");
    let engine = asking_engine();

    let queued = authorize(
        &mut runtime,
        &engine,
        ExecutionClassification::Write,
        EnvironmentDecision::Allow,
    );
    let pending_id = queued
        .pending_execution_id
        .expect("the first call should be queued");
    approve(&mut runtime, &pending_id);

    let replay = authorize(
        &mut runtime,
        &engine,
        ExecutionClassification::Write,
        EnvironmentDecision::ConfirmTyped,
    );

    assert!(!replay.allowed, "an approval cannot stand in for typing");
    assert_eq!(
        replay.deny_code,
        Some(ENVIRONMENT_REQUIRES_TYPED_CONFIRMATION_CODE)
    );
    assert!(replay.approved_execution_id.is_none());
}

#[test]
fn require_approval_queues_a_call_the_policy_allows() {
    let mut runtime = runtime_for_test("dbflux-mcp-env-approval.sqlite");

    let outcome = authorize(
        &mut runtime,
        &allowing_engine(),
        ExecutionClassification::Write,
        EnvironmentDecision::RequireApproval,
    );

    assert!(!outcome.allowed, "the call must wait for a person");
    assert_eq!(outcome.deny_code, Some(APPROVAL_REQUIRED_CODE));
    assert!(outcome.pending_execution_id.is_some());

    let events = authorize_events(&runtime);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].outcome.as_deref(), Some("pending"));
    assert!(
        events[0]
            .details_json
            .as_deref()
            .unwrap_or_default()
            .contains("\"environment_decision\":\"require_approval\""),
        "{:?}",
        events[0].details_json
    );
}

#[test]
fn require_approval_runs_the_approved_call_once() {
    let mut runtime = runtime_for_test("dbflux-mcp-env-approval-run.sqlite");
    let engine = allowing_engine();

    let queued = authorize(
        &mut runtime,
        &engine,
        ExecutionClassification::Write,
        EnvironmentDecision::RequireApproval,
    );
    let pending_id = queued
        .pending_execution_id
        .expect("the call should be queued");
    approve(&mut runtime, &pending_id);

    let replay = authorize(
        &mut runtime,
        &engine,
        ExecutionClassification::Write,
        EnvironmentDecision::RequireApproval,
    );
    assert!(replay.allowed);
    assert_eq!(
        replay.approved_execution_id.as_deref(),
        Some(pending_id.as_str())
    );

    let again = authorize(
        &mut runtime,
        &engine,
        ExecutionClassification::Write,
        EnvironmentDecision::RequireApproval,
    );
    assert!(!again.allowed, "an approval is consumed by one run");
    assert_eq!(again.deny_code, Some(APPROVAL_REQUIRED_CODE));
}

#[test]
fn require_approval_without_a_queue_is_reported_as_approval_required() {
    let runtime = runtime_for_test("dbflux-mcp-env-approval-noqueue.sqlite");

    let outcome = authorize_request(
        &trusted_registry(),
        &allowing_engine(),
        runtime.audit_service(),
        &request(
            ExecutionClassification::Write,
            EnvironmentDecision::RequireApproval,
        ),
        1,
    )
    .expect("authorization should succeed");

    assert!(!outcome.allowed);
    assert_eq!(outcome.deny_code, Some(APPROVAL_REQUIRED_CODE));
    assert!(outcome.pending_execution_id.is_none());
}

#[test]
fn warn_allows_a_call_the_policy_allows_and_records_the_warning() {
    let mut runtime = runtime_for_test("dbflux-mcp-env-warn.sqlite");

    let outcome = authorize(
        &mut runtime,
        &allowing_engine(),
        ExecutionClassification::Write,
        EnvironmentDecision::Warn,
    );

    assert!(outcome.allowed);
    assert!(outcome.deny_code.is_none());
    assert!(outcome.pending_execution_id.is_none());

    let events = authorize_events(&runtime);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].outcome.as_deref(), Some("success"));
    assert!(
        events[0]
            .details_json
            .as_deref()
            .unwrap_or_default()
            .contains("\"environment_decision\":\"warn\""),
        "{:?}",
        events[0].details_json
    );
}

#[test]
fn warn_leaves_a_call_the_policy_queues_in_the_queue() {
    let mut runtime = runtime_for_test("dbflux-mcp-env-warn-ask.sqlite");

    let outcome = authorize(
        &mut runtime,
        &asking_engine(),
        ExecutionClassification::Write,
        EnvironmentDecision::Warn,
    );

    assert_eq!(outcome.deny_code, Some(APPROVAL_REQUIRED_CODE));
    assert!(outcome.pending_execution_id.is_some());
}

#[test]
fn an_environment_decision_never_turns_a_policy_deny_into_an_allow() {
    let decisions = [
        EnvironmentDecision::Allow,
        EnvironmentDecision::Warn,
        EnvironmentDecision::RequireApproval,
    ];

    for decision in decisions {
        let mut runtime = runtime_for_test("dbflux-mcp-env-policy-deny.sqlite");

        let outcome = authorize(
            &mut runtime,
            &denying_engine(),
            ExecutionClassification::Write,
            decision,
        );

        assert!(!outcome.allowed, "{decision:?}");
        assert_eq!(outcome.deny_code, Some("policy_denied"), "{decision:?}");
        assert!(
            outcome.pending_execution_id.is_none(),
            "{decision:?} must not queue a call the policy denies"
        );
    }
}

#[test]
fn a_read_is_unaffected_when_the_decision_is_allow() {
    let mut runtime = runtime_for_test("dbflux-mcp-env-read.sqlite");

    let outcome = authorize(
        &mut runtime,
        &denying_engine(),
        ExecutionClassification::Read,
        EnvironmentDecision::Allow,
    );

    assert!(outcome.allowed);
}
