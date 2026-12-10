use super::super::*;
use dbflux_core::{
    ConnectionEnvironment, DbConfig, EnvironmentCatalog, EnvironmentRef, EnvironmentRule,
};
use dbflux_policy::ExecutionClassification;
use dbflux_storage::repositories::audit::AuditQueryFilter;

fn state_with_environment(rule: EnvironmentRule) -> (AppState, Uuid) {
    let runtime =
        dbflux_storage::bootstrap::StorageRuntime::in_memory().expect("in-memory storage runtime");
    let mut state = AppState::new_with_storage_runtime(runtime).expect("build app state");
    state.audit_service().set_enabled(true);

    let mut profile = ConnectionProfile::new("prod", DbConfig::default_postgres());
    profile.environment = Some(ConnectionEnvironment::Production);
    let id = profile.id;
    state.add_profile_in_folder(profile, None);

    let mut catalog = EnvironmentCatalog::default();
    catalog.set_rule(
        EnvironmentRef::BuiltIn(ConnectionEnvironment::Production),
        rule,
    );
    state.set_environment_catalog(catalog);

    (state, id)
}

fn authorize_events(state: &AppState) -> Vec<serde_json::Value> {
    state
        .storage_runtime()
        .audit()
        .expect("audit repository")
        .query(&AuditQueryFilter::default())
        .expect("query audit")
        .into_iter()
        .filter(|event| event.action.as_deref() == Some("mcp_authorize"))
        .map(|event| {
            serde_json::from_str(event.details_json.as_deref().expect("details")).expect("json")
        })
        .collect()
}

#[test]
fn a_queued_environment_approval_is_audited_with_the_environment_and_the_rule() {
    let (mut state, id) = state_with_environment(EnvironmentRule::RequireApproval);

    state
        .queue_environment_approval(
            id.to_string(),
            "query.run".to_string(),
            ExecutionClassification::Write,
            serde_json::json!({ "query": "UPDATE t SET a = 1" }),
        )
        .expect("the approval is queued");

    let events = authorize_events(&state);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["environment"], "production");
    assert_eq!(events[0]["environment_name"], "Production");
    assert_eq!(events[0]["environment_rule"], "require_approval");
    assert_eq!(events[0]["environment_decision"], "require_approval");
    assert_eq!(events[0]["decision"], "approval_required");
}

#[test]
fn a_profile_without_an_environment_has_no_environment_audit() {
    let runtime =
        dbflux_storage::bootstrap::StorageRuntime::in_memory().expect("in-memory storage runtime");
    let mut state = AppState::new_with_storage_runtime(runtime).expect("build app state");
    let profile = ConnectionProfile::new("plain", DbConfig::default_postgres());
    let id = profile.id;
    state.add_profile_in_folder(profile, None);

    assert_eq!(
        state.environment_audit(id, Some(ExecutionClassification::Destructive)),
        None
    );
}
