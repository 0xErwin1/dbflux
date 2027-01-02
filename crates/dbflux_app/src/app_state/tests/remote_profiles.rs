//! Linked machines' profiles inside the app state.

use dbflux_core::{
    ConnectionEnvironment, EnvironmentCatalog, EnvironmentDecision, EnvironmentRef,
    EnvironmentRule, ExecutionClassification, PrepareConnectError,
};
use dbflux_ipc::daemon_socket::ProfileSummary;

use super::super::AppState;

fn state() -> AppState {
    let runtime =
        dbflux_storage::bootstrap::StorageRuntime::in_memory().expect("in-memory storage runtime");
    AppState::new_with_storage_runtime(runtime).expect("build app state")
}

fn summary(id: &str, driver: &str) -> ProfileSummary {
    ProfileSummary {
        id: id.to_string(),
        name: "shop-eu".to_string(),
        driver: driver.to_string(),
        environment: Some("production".to_string()),
        read_only: false,
        secret_source: "store".to_string(),
        driver_metadata: None,
    }
}

#[test]
fn a_listed_profile_is_remote_and_a_forgotten_one_is_not() {
    let mut state = state();
    state.replace_remote_profiles("m1", "vps-agents", vec![summary("p1", "postgres")]);
    let id = state.remote_profiles().for_machine("m1")[0].local_id;

    assert!(state.is_remote_profile(id));
    state.clear_remote_profiles("m1");
    assert!(!state.is_remote_profile(id));
}

#[test]
fn a_profile_whose_driver_nobody_describes_says_which_and_who_did_not() {
    let mut state = state();
    state.replace_remote_profiles("m1", "vps-agents", vec![summary("p1", "no-such-driver")]);
    let id = state.remote_profiles().for_machine("m1")[0].local_id;

    let failure = state
        .prepare_connect_remote_profile(id, Default::default())
        .err()
        .unwrap();

    assert_eq!(
        failure,
        PrepareConnectError::RemoteDriverUnknown {
            driver_id: "no-such-driver".to_string(),
            machine_name: "vps-agents".to_string(),
        }
    );
    let message = failure.to_string();
    assert!(message.contains("vps-agents did not describe the driver 'no-such-driver'"));
    assert!(message.contains("this build does not have it"));
}

#[cfg(feature = "mcp")]
#[test]
fn ai_permissions_are_saved_for_the_listed_connection_of_its_machine() {
    let mut state = state();
    for id in ["m1", "m2"] {
        state
            .storage_runtime
            .linked_machines()
            .upsert(
                &dbflux_storage::repositories::linked_machines::LinkedMachineDto {
                    id: id.to_string(),
                    display_name: id.to_string(),
                    host: "vps.example.com".to_string(),
                    port: 22,
                    user: "operator".to_string(),
                    identity_file: None,
                    remote_socket_path: "/run/dbflux/operator.sock".to_string(),
                    pinned_fingerprint: None,
                    enrollment: "unenrolled".to_string(),
                },
            )
            .expect("link a machine");
        state.replace_remote_profiles(id, id, vec![summary("p1", "postgres")]);
    }
    let first = state.remote_profiles().for_machine("m1")[0].local_id;
    let second = state.remote_profiles().for_machine("m2")[0].local_id;
    let governance = dbflux_core::ConnectionMcpGovernance {
        enabled: true,
        policy_bindings: vec![dbflux_core::ConnectionMcpPolicyBinding {
            actor_id: "claude".to_string(),
            role_ids: vec!["reader".to_string()],
            policy_ids: Vec::new(),
        }],
    };

    state
        .set_remote_mcp_governance(first, Some(&governance))
        .expect("save the permissions");

    assert_eq!(
        state
            .storage_runtime
            .machine_mcp()
            .get("m1", "p1")
            .expect("read the stored row"),
        Some(governance.clone()),
        "stored under the connection's id on its machine"
    );
    assert_eq!(state.remote_mcp_governance(first), Ok(Some(governance)));
    assert_eq!(state.remote_mcp_governance(second), Ok(None));
}

#[cfg(feature = "mcp")]
#[test]
fn ai_permissions_need_a_connection_a_machine_lists() {
    let state = state();
    let unknown = uuid::Uuid::from_u128(7);
    let refusal = format!("no linked machine lists the connection {unknown}");

    assert_eq!(state.remote_mcp_governance(unknown), Err(refusal.clone()));
    assert_eq!(state.set_remote_mcp_governance(unknown, None), Err(refusal));
}

fn described(id: &str, display_name: &str) -> dbflux_core::DriverMetadata {
    dbflux_core::DriverMetadataBuilder::new(
        id,
        display_name,
        dbflux_core::DatabaseCategory::Document,
        dbflux_core::QueryLanguage::MongoQuery,
    )
    .build()
}

#[test]
fn what_the_machine_reports_about_a_driver_wins_over_the_local_registry() {
    let mut state = state();
    let mut reported = summary("p1", "postgres");
    reported.driver_metadata = Some(described("postgres", "Reported by the machine"));
    state.replace_remote_profiles("m1", "vps-agents", vec![reported]);
    let entry = state.remote_profiles().for_machine("m1")[0].clone();

    let metadata = state.remote_driver_metadata(&entry).expect("described");

    assert_eq!(metadata.display_name, "Reported by the machine");
    assert_eq!(metadata.category, dbflux_core::DatabaseCategory::Document);
}

#[test]
fn a_machine_that_reports_nothing_falls_back_to_the_local_driver_of_that_id() {
    let mut state = state();
    state.replace_remote_profiles("m1", "vps-agents", vec![summary("p1", "postgres")]);
    let entry = state.remote_profiles().for_machine("m1")[0].clone();

    let metadata = state.remote_driver_metadata(&entry);

    match state.drivers().get("postgres") {
        Some(local) => assert_eq!(metadata.expect("local").id, local.metadata().id),
        None => assert!(metadata.is_none()),
    }
}

#[test]
fn a_profile_is_drawn_with_the_builtin_kind_of_its_reported_driver_id() {
    let mut state = state();
    let mut reported = summary("p1", "mongodb");
    reported.driver_metadata = Some(described("mongodb", "MongoDB"));
    state.replace_remote_profiles("m1", "vps-agents", vec![reported]);
    let entry = state.remote_profiles().for_machine("m1")[0].clone();

    assert_eq!(
        state.remote_driver_kind(&entry),
        Some(dbflux_core::DbKind::MongoDB)
    );
    assert_eq!(state.remote_display_profiles().len(), 1);
}

#[test]
fn the_questions_of_the_machines_have_one_place_to_be_taken_from() {
    let state = state();

    assert!(state.remote_confirmations().take_questions().is_some());
    assert!(state.remote_confirmations().take_questions().is_none());
}

#[test]
fn the_audit_notices_of_the_machines_have_one_place_to_be_taken_from() {
    let state = state();

    assert!(state.remote_audit_notices().take().is_some());
    assert!(state.remote_audit_notices().take().is_none());
    assert!(
        state.remote_confirmations().take_questions().is_some(),
        "the questions are a separate channel"
    );
}

#[test]
fn an_unknown_profile_is_not_found() {
    let state = state();

    let failure = state
        .prepare_connect_remote_profile(uuid::Uuid::new_v4(), Default::default())
        .err()
        .unwrap();

    assert_eq!(failure, PrepareConnectError::ProfileNotFound);
}

#[test]
fn the_desktop_does_not_apply_its_environment_rule_to_a_remote_profile() {
    let mut state = state();
    let mut catalog = EnvironmentCatalog::default();
    catalog.set_rule(
        EnvironmentRef::BuiltIn(ConnectionEnvironment::Production),
        EnvironmentRule::ReadOnly,
    );
    state.set_environment_catalog(catalog);
    state.replace_remote_profiles("m1", "vps-agents", vec![summary("p1", "postgres")]);
    let entry = state.remote_profiles().for_machine("m1")[0].clone();
    let connected = dbflux_core::ConnectProfileResult {
        profile: entry.profile(dbflux_core::DbKind::Postgres),
        connection: std::sync::Arc::new(NoConnection),
        schema: None,
        proxy_tunnel: None,
        probe: dbflux_core::WritePrivilege::Unknown,
    };
    state.facade.connections.apply_connect_profile(
        connected.profile,
        connected.connection,
        None,
        None,
        false,
        connected.probe,
    );

    let decision = state.environment_decision(entry.local_id, ExecutionClassification::Destructive);

    assert_eq!(decision, EnvironmentDecision::Allow);
}

struct NoConnection;

impl dbflux_core::Connection for NoConnection {
    fn metadata(&self) -> &dbflux_core::DriverMetadata {
        unreachable!("not used")
    }
    fn ping(&self) -> Result<(), dbflux_core::DbError> {
        Ok(())
    }
    fn close(&mut self) -> Result<(), dbflux_core::DbError> {
        Ok(())
    }
    fn execute(
        &self,
        _: &dbflux_core::QueryRequest,
    ) -> Result<dbflux_core::QueryResult, dbflux_core::DbError> {
        unreachable!("not used")
    }
    fn cancel(&self, _: &dbflux_core::QueryHandle) -> Result<(), dbflux_core::DbError> {
        Ok(())
    }
    fn schema(&self) -> Result<dbflux_core::SchemaSnapshot, dbflux_core::DbError> {
        unreachable!("not used")
    }
    fn kind(&self) -> dbflux_core::DbKind {
        dbflux_core::DbKind::Postgres
    }
    fn schema_loading_strategy(&self) -> dbflux_core::SchemaLoadingStrategy {
        dbflux_core::SchemaLoadingStrategy::LazyPerDatabase
    }
    fn dialect(&self) -> &dyn dbflux_core::SqlDialect {
        &dbflux_core::DefaultSqlDialect
    }
}

#[test]
fn forgetting_a_machine_closes_the_connections_it_had_open() {
    let mut state = state();
    state.replace_remote_profiles("m1", "vps-agents", vec![summary("p1", "postgres")]);
    let entry = state.remote_profiles().for_machine("m1")[0].clone();
    state.facade.connections.apply_connect_profile(
        entry.profile(dbflux_core::DbKind::Postgres),
        std::sync::Arc::new(NoConnection),
        None,
        None,
        false,
        dbflux_core::WritePrivilege::Unknown,
    );
    assert!(state.connections().contains_key(&entry.local_id));

    state.clear_remote_profiles("m1");

    assert!(!state.connections().contains_key(&entry.local_id));
    assert!(!state.is_remote_profile(entry.local_id));
}
