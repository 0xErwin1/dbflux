//! A daemon connects no profile whose auth profile it cannot use, so nothing
//! falls back to the default AWS chain.

use super::*;

/// A transport that must not be asked: the refusal comes before any hop.
struct NeverPlans;

impl dbflux_core::EgressTransport for NeverPlans {
    fn plan(
        &self,
        _profile: &ConnectionProfile,
        _requester: &str,
    ) -> Result<dbflux_core::EgressPlan, dbflux_core::EgressFailure> {
        panic!("a hop was planned for a refused connection");
    }
}

fn daemon() -> dbflux_core::EgressMode {
    dbflux_core::EgressMode::Daemon(Some(Arc::new(NeverPlans)))
}

async fn connect(
    egress: dbflux_core::EgressMode,
    mut profile: ConnectionProfile,
    auth_profile: Option<dbflux_core::AuthProfile>,
) -> (RecordingDriver, Result<(), String>) {
    let driver = RecordingDriver::new(FakeDriver::new(DbKind::Postgres));
    profile.auth_profile_id = Some(
        auth_profile
            .as_ref()
            .map_or_else(uuid::Uuid::new_v4, |auth| auth.id),
    );
    let connection_id = profile.id.to_string();
    let mut state = test_state_with_driver(
        "postgres",
        Arc::new(driver.clone()) as Arc<dyn DbDriver>,
        profile,
    );
    state.auth_profile_manager.write().await.items = auth_profile.into_iter().collect();
    state.egress = egress;
    let outcome = McpConnectionFactory::new(state)
        .connect(&connection_id, None)
        .await
        .map(drop);
    (driver, outcome)
}

fn connected(driver: &RecordingDriver) -> usize {
    driver.direct.lock().expect("direct").len() + driver.invocations().len()
}

fn disabled() -> dbflux_core::AuthProfile {
    let mut auth = dbflux_core::AuthProfile::new("dev", "aws-sso", HashMap::new());
    auth.enabled = false;
    auth
}

#[tokio::test]
async fn a_daemon_refuses_an_auth_profile_that_is_unknown_or_disabled() {
    for auth in [None, Some(disabled())] {
        let (driver, outcome) = connect(daemon(), proxied_profile(), auth).await;

        let error = outcome.expect_err("refused");
        assert!(error.contains("not an enabled auth profile"), "{error}");
        assert_eq!(connected(&driver), 0);
    }
}

#[tokio::test]
async fn a_desktop_still_connects_without_the_missing_auth_profile() {
    let profile = ConnectionProfile::new("local", DbConfig::default_postgres());

    for auth in [None, Some(disabled())] {
        let (driver, outcome) =
            connect(dbflux_core::EgressMode::Local, profile.clone(), auth).await;

        outcome.expect("connected");
        assert_eq!(connected(&driver), 1);
    }
}
