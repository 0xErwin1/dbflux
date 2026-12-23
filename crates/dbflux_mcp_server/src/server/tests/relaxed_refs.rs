//! Value refs are resolved before a daemon plans the hop, so what the hop was
//! planned and audited for is what the driver dials.

use super::*;

const FORWARDED_PORT: u16 = 41_000;

/// A relaxed hop behind a local port: records the target it was planned for,
/// as the audit row does, and points the profile at its port.
#[derive(Default)]
struct PointsAtItsPort {
    planned: Mutex<Vec<(String, u16)>>,
    /// A ref the plan leaves on the forwarded profile, which would replace
    /// the forwarded address if anything resolved it.
    leftover_ref: Option<(&'static str, &'static str)>,
}

impl dbflux_core::EgressTransport for PointsAtItsPort {
    #[expect(
        clippy::unwrap_in_result,
        reason = "test stub: a poisoned mutex makes the recorded targets untrustworthy"
    )]
    fn plan(
        &self,
        profile: &ConnectionProfile,
        _requester: &str,
    ) -> Result<dbflux_core::EgressPlan, dbflux_core::EgressFailure> {
        let (host, port) = profile.config.host_port().expect("a target");
        self.planned
            .lock()
            .expect("planned")
            .push((host.to_string(), port));

        let mut forwarded = profile.clone();
        forwarded.proxy_profile_id = None;
        forwarded.access_kind = None;
        if let DbConfig::Postgres { host, port, .. } = &mut forwarded.config {
            *host = "127.0.0.1".to_string();
            *port = FORWARDED_PORT;
        }
        if let Some((field, value)) = self.leftover_ref {
            forwarded
                .value_refs
                .insert(field.to_string(), ValueRef::literal(value));
        }
        Ok(dbflux_core::EgressPlan {
            profile: forwarded,
            dialer: Some(Arc::new(ForwardedHop(Arc::new(())))),
        })
    }
}

fn profile_with_refs(refs: &[(&str, &str)]) -> ConnectionProfile {
    let mut profile = proxied_profile();
    profile.save_password = false;
    for (field, value) in refs {
        profile
            .value_refs
            .insert((*field).to_string(), ValueRef::literal(*value));
    }
    profile
}

async fn connect(
    profile: ConnectionProfile,
    transport: Arc<PointsAtItsPort>,
) -> (RecordingDriver, Result<(), String>) {
    let driver = RecordingDriver::new(FakeDriver::new(DbKind::Postgres));
    let driver_handle = Arc::new(driver.clone()) as Arc<dyn DbDriver>;
    let connection_id = profile.id.to_string();
    let mut state = test_state_with_driver("postgres", driver_handle, profile);
    state.egress = dbflux_core::EgressMode::Daemon(Some(transport));
    let outcome = McpConnectionFactory::new(state)
        .connect(&connection_id, None)
        .await
        .map(drop);
    (driver, outcome)
}

/// Every profile the driver was asked to connect, on either connect path.
fn dialled(driver: &RecordingDriver) -> Vec<(String, u16)> {
    let direct = driver.direct.lock().expect("direct").clone();
    driver
        .invocations()
        .into_iter()
        .map(|invocation| invocation.profile)
        .chain(direct)
        .collect::<Vec<_>>()
        .iter()
        .filter_map(|profile| profile.config.host_port())
        .map(|(host, port)| (host.to_string(), port))
        .collect()
}

#[tokio::test]
async fn a_host_ref_is_resolved_before_the_hop_and_never_replaces_the_forwarded_address() {
    let transport = Arc::new(PointsAtItsPort::default());

    let (driver, outcome) = connect(
        profile_with_refs(&[("host", "ref.internal")]),
        transport.clone(),
    )
    .await;

    outcome.expect("connected");
    assert_eq!(
        dialled(&driver),
        [("127.0.0.1".to_string(), FORWARDED_PORT)]
    );
    assert_eq!(
        *transport.planned.lock().expect("planned"),
        [("ref.internal".to_string(), 5432)],
        "the audited target is the resolved one"
    );
}

#[tokio::test]
async fn host_and_port_refs_are_resolved_before_the_hop_and_the_password_still_arrives() {
    let transport = Arc::new(PointsAtItsPort::default());

    let (driver, outcome) = connect(
        profile_with_refs(&[
            ("host", "ref.internal"),
            ("port", "6543"),
            ("password", "from-a-ref"),
        ]),
        transport.clone(),
    )
    .await;

    outcome.expect("connected");
    assert_eq!(
        dialled(&driver),
        [("127.0.0.1".to_string(), FORWARDED_PORT)]
    );
    assert_eq!(
        *transport.planned.lock().expect("planned"),
        [("ref.internal".to_string(), 6543)]
    );
    assert_eq!(
        driver.invocations()[0].password.as_deref(),
        Some("from-a-ref")
    );
}

#[tokio::test]
async fn anything_that_would_override_the_forwarded_address_refuses_the_connection() {
    for leftover in [("host", "elsewhere.internal"), ("port", "1")] {
        let transport = Arc::new(PointsAtItsPort {
            leftover_ref: Some(leftover),
            ..PointsAtItsPort::default()
        });

        let (driver, outcome) = connect(profile_with_refs(&[]), transport).await;

        let error = outcome.expect_err("refused, not bypassed");
        assert!(error.contains("hop"), "{error}");
        assert!(dialled(&driver).is_empty(), "{leftover:?}");
    }
}
