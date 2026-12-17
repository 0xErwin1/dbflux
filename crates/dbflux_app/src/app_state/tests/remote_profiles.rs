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
fn a_profile_whose_driver_this_desktop_lacks_says_which() {
    let mut state = state();
    state.replace_remote_profiles("m1", "vps-agents", vec![summary("p1", "no-such-driver")]);
    let id = state.remote_profiles().for_machine("m1")[0].local_id;

    let failure = state.prepare_connect_remote_profile(id).err().unwrap();

    assert_eq!(
        failure,
        PrepareConnectError::DriverNotRegistered {
            driver_id: "no-such-driver".to_string()
        }
    );
}

#[test]
fn an_unknown_profile_is_not_found() {
    let state = state();

    let failure = state
        .prepare_connect_remote_profile(uuid::Uuid::new_v4())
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
