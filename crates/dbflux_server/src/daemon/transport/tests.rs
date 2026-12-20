//! The planner's own decisions, below the protocol: what it refuses before it
//! dials, what it leaves alone, and what its audit row carries.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::sync::Arc;

use dbflux_core::{
    AccessKind, ConnectionProfile, DbConfig, DbDriver, EgressFailure, EgressTransport, FormValues,
};
use dbflux_mcp::McpRuntime;

use super::{DaemonTransports, HOST_KEY_PIN_SETTING, hop_event, pinned_fingerprint};
use crate::store::SecretStoreHandle;

fn transports(profile_store: Option<std::path::PathBuf>) -> (DaemonTransports, tempfile::TempDir) {
    let scratch = tempfile::tempdir().expect("scratch directory");
    let audit = dbflux_audit::AuditService::new_sqlite(scratch.path().join("audit.sqlite"))
        .expect("audit service");
    let runtime = McpRuntime::new(
        audit,
        Arc::new(dbflux_approval::InMemoryPendingExecutionStore::default()),
    );
    let mut drivers: HashMap<String, Arc<dyn DbDriver>> = HashMap::new();
    drivers.insert(
        "postgres".to_string(),
        Arc::new(dbflux_driver_postgres::PostgresDriver::new()),
    );
    (
        DaemonTransports {
            store: SecretStoreHandle::open(scratch.path().join("store.bin")),
            profile_store_path: profile_store,
            drivers: Arc::new(drivers),
            runtime: Arc::new(tokio::sync::RwLock::new(runtime)),
            known_hosts: Some(scratch.path().join("known_hosts")),
            proxy_ca_pem: None,
            audit_sink: None,
        },
        scratch,
    )
}

fn postgres() -> ConnectionProfile {
    ConnectionProfile::new("orders", DbConfig::default_postgres())
}

fn refusal(result: Result<dbflux_core::EgressPlan, EgressFailure>) -> EgressFailure {
    match result {
        Ok(plan) => panic!(
            "expected a refusal, got a plan with dialer {:?}",
            plan.dialer
        ),
        Err(failure) => failure,
    }
}

#[test]
fn a_profile_with_no_hop_is_returned_unchanged_without_a_dialer() {
    let (planner, _scratch) = transports(None);
    let profile = postgres();

    let plan = planner.plan(&profile, "operator-uid-1").expect("no hop");

    assert!(plan.dialer.is_none());
    assert_eq!(plan.profile.id, profile.id);
    assert_eq!(plan.profile.config, profile.config);
}

#[test]
fn a_proxied_profile_needs_the_daemons_profile_database() {
    let (planner, _scratch) = transports(None);
    let mut profile = postgres();
    profile.proxy_profile_id = Some(uuid::Uuid::new_v4());

    let failure = refusal(planner.plan(&profile, "operator-uid-1"));

    assert!(
        matches!(&failure, EgressFailure::Unverifiable(reason) if reason.contains("no profile database")),
        "{failure}"
    );
}

#[test]
fn a_saved_tunnel_reference_is_refused_because_the_daemon_keeps_tunnels_inline() {
    let (planner, _scratch) = transports(None);
    let mut profile = postgres();
    profile.access_kind = Some(AccessKind::Ssh {
        ssh_tunnel_profile_id: uuid::Uuid::new_v4(),
    });

    let failure = refusal(planner.plan(&profile, "operator-uid-1"));

    assert!(
        matches!(&failure, EgressFailure::Unverifiable(reason) if reason.contains("saved SSH tunnel profile")),
        "{failure}"
    );
}

#[test]
fn a_driver_the_daemon_does_not_have_is_refused_before_any_hop_is_opened() {
    let (planner, _scratch) = transports(None);
    let mut profile = ConnectionProfile::new("cache", DbConfig::default_redis());
    profile.proxy_profile_id = Some(uuid::Uuid::new_v4());

    let failure = refusal(planner.plan(&profile, "operator-uid-1"));

    assert!(
        matches!(&failure, EgressFailure::Unverifiable(reason) if reason.contains("provided stream")),
        "{failure}"
    );
}

#[test]
fn a_malformed_bastion_pin_is_refused_and_names_the_setting() {
    let mut profile = postgres();
    profile.connection_settings = Some(FormValues::from([(
        HOST_KEY_PIN_SETTING.to_string(),
        "not-a-fingerprint".to_string(),
    )]));

    let failure = pinned_fingerprint(&profile).expect_err("a malformed pin refuses");

    assert!(
        matches!(&failure, EgressFailure::Failed(reason) if reason.contains(HOST_KEY_PIN_SETTING)),
        "{failure}"
    );
}

#[test]
fn a_profile_without_a_pin_has_none() {
    assert_eq!(pinned_fingerprint(&postgres()).expect("no pin"), None);
}

#[test]
fn the_audit_row_of_a_hop_names_who_what_and_how_and_carries_no_credential() {
    let profile = postgres();

    let event = hop_event(
        "operator-uid-4242",
        &profile,
        "db.internal",
        "SOCKS5 proxy proxy.internal:1080",
        "",
    );

    assert_eq!(event.action, "egress_hop");
    assert_eq!(event.actor_id.as_deref(), Some("operator-uid-4242"));
    assert_eq!(
        event.connection_id.as_deref(),
        Some(profile.id.to_string().as_str())
    );
    assert!(event.summary.contains("db.internal"), "{}", event.summary);
    assert!(
        event.summary.contains("SOCKS5 proxy proxy.internal:1080"),
        "{}",
        event.summary
    );
    let details = event.details_json.clone().expect("details");
    assert!(details.contains("proxy.internal:1080"), "{details}");
}

struct FailingSink;

impl dbflux_core::observability::EventSink for FailingSink {
    fn record(
        &self,
        _event: dbflux_core::observability::types::EventRecord,
    ) -> Result<
        dbflux_core::observability::types::EventRecord,
        dbflux_core::observability::EventSinkError,
    > {
        Err(dbflux_core::observability::EventSinkError::Storage(
            "the audit database is read-only".to_string(),
        ))
    }
}

#[test]
fn a_hop_whose_audit_row_cannot_be_written_is_refused() {
    let scratch = tempfile::tempdir().expect("scratch directory");
    let database = scratch.path().join("dbflux.db");
    dbflux_storage::StorageRuntime::for_path(database.clone()).expect("profile database");
    let mut proxy = dbflux_core::ProxyProfile::new("corp-proxy", dbflux_core::ProxyKind::Socks5);
    proxy.host = "127.0.0.1".to_string();
    proxy.port = 1;
    proxy.no_proxy = Some("db.internal".to_string());
    dbflux_app::config_loader::save_proxy_profile_at(&database, &proxy).expect("proxy row");
    let (mut planner, _scratch) = transports(Some(database));
    let mut profile = postgres();
    if let DbConfig::Postgres { host, .. } = &mut profile.config {
        *host = "db.internal".to_string();
    }
    profile.proxy_profile_id = Some(proxy.id);

    // With a working sink the planned hop is accepted.
    planner
        .plan(&profile, "operator-uid-1")
        .expect("recorded hop");

    planner.audit_sink = Some(Arc::new(FailingSink));
    let failure = refusal(planner.plan(&profile, "operator-uid-1"));

    assert!(
        matches!(&failure, EgressFailure::Failed(reason)
            if reason.contains("audit trail") && reason.contains("refused")
                && reason.contains("read-only")),
        "{failure}"
    );
}
