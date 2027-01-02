//! Every MCP authorization event of a connection that belongs to an
//! environment records it, and the rule and decision when one applied.

use dbflux_approval::InMemoryPendingExecutionStore;
use dbflux_audit::AuditService;
use dbflux_core::observability::EventCategory;
use dbflux_core::observability::actions::MCP_AUTHORIZE;
use dbflux_core::{
    ConnectionEnvironment, EnvironmentAudit, EnvironmentCatalog, EnvironmentRef, EnvironmentRule,
    EnvironmentTone,
};
use dbflux_mcp::McpRuntime;
use dbflux_mcp::server::authorization::AuthorizationRequest;
use dbflux_mcp::server::request_context::RequestIdentity;
use dbflux_policy::{
    ConnectionPolicyAssignment, ExecutionClassification, PolicyBindingScope, PolicyEngine,
    ToolPolicy, TrustedClient, TrustedClientRegistry,
};
use std::sync::Arc;
use uuid::Uuid;

const ACTOR: &str = "agent-a";
const CONNECTION: &str = "conn-a";
const TOOL: &str = "update_records";

fn runtime_for_test(file_name: &str) -> McpRuntime {
    let path = dbflux_audit::temp_sqlite_path(file_name);
    if let Err(error) = std::fs::remove_file(&path) {
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    }

    #[expect(clippy::expect_used, reason = "test helper")]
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

fn engine(
    allowed: Vec<ExecutionClassification>,
    approval: Vec<ExecutionClassification>,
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
            allowed_classes: allowed,
            approval_classes: approval,
        }],
    )
}

/// Authorizes one write on a connection in `reference` whose rule is `rule`
/// and returns the details of the single authorization event.
fn authorize_write(
    file_name: &str,
    engine: &PolicyEngine,
    reference: Option<EnvironmentRef>,
    catalog: &EnvironmentCatalog,
    rule_override: Option<EnvironmentRule>,
) -> serde_json::Value {
    let mut runtime = runtime_for_test(file_name);
    let classification = ExecutionClassification::Write;
    let environment: Option<EnvironmentAudit> =
        catalog.audit(reference, rule_override, Some(classification));
    let request = AuthorizationRequest {
        identity: RequestIdentity {
            client_id: ACTOR.to_string(),
            issuer: None,
        },
        connection_id: CONNECTION.to_string(),
        tool_id: TOOL.to_string(),
        classification,
        mcp_enabled_for_connection: true,
        read_only_connection: false,
        environment_decision: catalog.decide(reference, rule_override, classification),
        environment,
        correlation_id: None,
        machine: None,
    };

    #[expect(clippy::expect_used, reason = "test helper")]
    runtime
        .authorize_with_approval_mut(
            &trusted_registry(),
            engine,
            &request,
            serde_json::json!({"table": "users"}),
            1,
        )
        .expect("authorization should succeed");

    #[expect(clippy::expect_used, reason = "test helper")]
    let events = runtime
        .audit_service()
        .query_extended(&dbflux_audit::query::AuditQueryFilter {
            action: Some(MCP_AUTHORIZE.as_str().to_string()),
            category: Some(EventCategory::Mcp.as_str().to_string()),
            ..Default::default()
        })
        .expect("audit query");
    assert_eq!(events.len(), 1);

    #[expect(clippy::expect_used, reason = "test helper")]
    let event = events.first().expect("one authorization event");

    #[expect(clippy::expect_used, reason = "test helper")]
    serde_json::from_str(event.details_json.as_deref().expect("details")).expect("json")
}

fn production() -> Option<EnvironmentRef> {
    Some(EnvironmentRef::BuiltIn(ConnectionEnvironment::Production))
}

fn production_with(rule: EnvironmentRule) -> EnvironmentCatalog {
    let mut catalog = EnvironmentCatalog::default();
    catalog.set_rule(
        EnvironmentRef::BuiltIn(ConnectionEnvironment::Production),
        rule,
    );
    catalog
}

fn allow_writes() -> PolicyEngine {
    engine(vec![ExecutionClassification::Write], Vec::new())
}

#[test]
fn a_refusal_records_the_environment_the_rule_and_the_refusal() {
    let details = authorize_write(
        "dbflux-mcp-env-audit-refuse.sqlite",
        &allow_writes(),
        production(),
        &production_with(EnvironmentRule::ReadOnly),
        None,
    );

    assert_eq!(details["environment"], "production");
    assert_eq!(details["environment_name"], "Production");
    assert_eq!(details["environment_rule"], "read_only");
    assert_eq!(details["environment_decision"], "refuse");
}

#[test]
fn a_warning_on_a_custom_environment_records_its_name_and_the_warning() {
    let custom = Uuid::new_v4();
    let mut catalog = EnvironmentCatalog::default();
    catalog.upsert_custom(
        custom,
        "QA".to_string(),
        EnvironmentTone::Neutral,
        EnvironmentRule::WarnOnly,
    );

    let details = authorize_write(
        "dbflux-mcp-env-audit-warn.sqlite",
        &allow_writes(),
        Some(EnvironmentRef::Custom(custom)),
        &catalog,
        None,
    );

    assert_eq!(details["environment"], format!("custom:{custom}"));
    assert_eq!(details["environment_name"], "QA");
    assert_eq!(details["environment_rule"], "warn_only");
    assert_eq!(details["environment_decision"], "warn");
}

#[test]
fn a_queued_approval_records_the_rule_and_the_decision() {
    let details = authorize_write(
        "dbflux-mcp-env-audit-queued.sqlite",
        &allow_writes(),
        production(),
        &production_with(EnvironmentRule::RequireApproval),
        None,
    );

    assert_eq!(details["environment"], "production");
    assert_eq!(details["environment_rule"], "require_approval");
    assert_eq!(details["environment_decision"], "require_approval");
    assert_eq!(details["decision"], "approval_required");
}

#[test]
fn a_policy_deny_still_records_the_environment() {
    let denying = engine(vec![ExecutionClassification::Read], Vec::new());

    let details = authorize_write(
        "dbflux-mcp-env-audit-policy-deny.sqlite",
        &denying,
        production(),
        &EnvironmentCatalog::default(),
        None,
    );

    assert_eq!(details["environment"], "production");
    assert!(details.get("environment_rule").is_none());
}

#[test]
fn a_connection_without_an_environment_records_no_environment_keys() {
    let details = authorize_write(
        "dbflux-mcp-env-audit-none.sqlite",
        &allow_writes(),
        None,
        &EnvironmentCatalog::default(),
        None,
    );

    assert_eq!(details, serde_json::json!({"classification": "Write"}));
}
