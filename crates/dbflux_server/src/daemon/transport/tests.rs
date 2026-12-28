//! The planner's own decisions, below the protocol: what it refuses before it
//! dials, what it leaves alone, and what its audit row carries.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;

use dbflux_core::{
    AccessKind, ConnectionProfile, DbConfig, DbDriver, EgressFailure, EgressTransport, FormValues,
};
use dbflux_mcp::McpRuntime;

use super::CarriedRoot;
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
    #[cfg(feature = "redis")]
    drivers.insert(
        "redis".to_string(),
        Arc::new(dbflux_driver_redis::RedisDriver::new()),
    );
    (
        DaemonTransports {
            store: SecretStoreHandle::open(scratch.path().join("store.bin")),
            profile_store_path: profile_store,
            drivers: Arc::new(drivers),
            runtime: Arc::new(tokio::sync::RwLock::new(runtime)),
            known_hosts: Some(scratch.path().join("known_hosts")),
            proxy_ca_pem: None,
            carried_root: {
                let directory = scratch.path().join("carried");
                std::fs::create_dir(&directory).expect("carried directory");
                std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700))
                    .expect("make it private");
                CarriedRoot::at(directory)
            },
            directories: Default::default(),
            audit_sink: None,
            #[cfg(feature = "aws")]
            auth_profiles: Default::default(),
            #[cfg(feature = "aws")]
            ssm_tunnels: Default::default(),
            #[cfg(feature = "aws")]
            ssm_ready_limit: std::time::Duration::from_secs(30),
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
    let mut profile = ConnectionProfile::new("docs", DbConfig::default_mongodb());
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

// --- the files a copy carried (C5) --------------------------------------------

mod carried {
    use std::io::{Read, Write};

    use dbflux_core::{CarriedFileKind, SshAuthMethod, SshTunnelConfig, ValueRef};
    use secrecy::SecretString;

    use super::super::sshd_support::{Sshd, echo_target, hold_the_socket_lock};
    use super::*;
    use crate::store::{Argon2Params, Passphrase, Store};

    const CERTIFICATE: &str =
        "-----BEGIN CERTIFICATE-----\nMIIBplanted\n-----END CERTIFICATE-----\n";

    fn passphrase() -> Passphrase {
        Passphrase::new(b"a passphrase for the planner tests".to_vec())
    }

    fn referencing(profile: &mut ConnectionProfile, kind: CarriedFileKind) {
        profile.value_refs.insert(
            kind.secret_name().to_string(),
            ValueRef::Secret {
                provider: crate::store::STORE_PROVIDER_ID.to_string(),
                locator: format!("{}/{}", profile.id, kind.secret_name()),
                json_key: None,
            },
        );
    }

    fn with_unlocked_store(planner: &mut DaemonTransports, scratch: &std::path::Path) {
        let path = scratch.join("carried-store.bin");
        Store::init(&path, &passphrase(), &Argon2Params::new(8, 1, 1)).expect("init");
        planner.store = SecretStoreHandle::open(path);
        planner.store.unlock(&passphrase()).expect("unlock");
    }

    #[test]
    fn a_profile_whose_ca_lives_in_the_store_gets_its_file_for_exactly_the_life_of_the_connection()
    {
        let (mut planner, scratch) = transports(None);
        with_unlocked_store(&mut planner, scratch.path());
        let mut profile = postgres();
        referencing(&mut profile, CarriedFileKind::TlsRootCa);
        planner
            .store
            .set(
                &profile.id.to_string(),
                "tls_root_ca",
                &SecretString::from(CERTIFICATE.to_string()),
            )
            .expect("store the CA");

        let plan = planner.plan(&profile, "operator-uid-1").expect("a plan");

        let path = plan
            .profile
            .config
            .carried_file_path(CarriedFileKind::TlsRootCa)
            .expect("the driver is handed a path");
        assert_eq!(std::fs::read_to_string(&path).expect("read"), CERTIFICATE);
        let dialer = plan.dialer.expect("the dialer is what keeps the file");
        assert_eq!(dialer.route().via, "direct");
        drop(plan.profile);
        assert!(std::path::Path::new(&path).exists(), "the connection lives");

        drop(dialer);
        assert!(
            !std::path::Path::new(&path).exists(),
            "the file went with the connection"
        );
    }

    #[test]
    fn a_connection_that_needs_carried_files_is_refused_when_their_directory_is_unusable() {
        let (mut planner, scratch) = transports(None);
        with_unlocked_store(&mut planner, scratch.path());
        let missing = scratch.path().join("no-such-carried-directory");
        planner.carried_root = CarriedRoot::at(missing.clone());
        let mut profile = postgres();
        referencing(&mut profile, CarriedFileKind::TlsClientKey);
        planner
            .store
            .set(
                &profile.id.to_string(),
                "tls_client_key",
                &SecretString::from(CERTIFICATE.to_string()),
            )
            .expect("store the key");

        let failure = refusal(planner.plan(&profile, "operator-uid-1"));

        let EgressFailure::Failed(reason) = failure else {
            panic!("expected a refusal with a reason, got {failure}");
        };
        assert!(reason.contains("does not exist"), "{reason}");
        assert!(!missing.exists(), "nothing was created or written instead");
    }

    #[test]
    fn a_failed_plan_leaves_no_file_behind() {
        let (mut planner, scratch) = transports(None);
        with_unlocked_store(&mut planner, scratch.path());
        let mut profile = postgres();
        referencing(&mut profile, CarriedFileKind::TlsRootCa);
        planner
            .store
            .set(
                &profile.id.to_string(),
                "tls_root_ca",
                &SecretString::from(CERTIFICATE.to_string()),
            )
            .expect("store the CA");
        profile.access_kind = Some(AccessKind::Ssh {
            ssh_tunnel_profile_id: uuid::Uuid::new_v4(),
        });

        let failure = refusal(planner.plan(&profile, "operator-uid-1"));

        assert!(
            matches!(failure, EgressFailure::Unverifiable(_)),
            "{failure}"
        );
        let leftovers = std::fs::read_dir(planner.carried_root().directory())
            .map(|entries| entries.count())
            .unwrap_or(0);
        assert_eq!(leftovers, 0, "a refused plan removes what it wrote");
    }

    #[test]
    fn a_locked_store_refuses_a_profile_that_references_a_carried_file() {
        let (planner, _scratch) = transports(None);
        let mut profile = postgres();
        referencing(&mut profile, CarriedFileKind::TlsClientKey);

        let failure = refusal(planner.plan(&profile, "operator-uid-1"));

        assert!(
            matches!(failure, EgressFailure::SecretsLocked(_)),
            "{failure}"
        );
    }

    #[test]
    #[ignore = "needs sshd and ssh-keygen on the machine"]
    fn a_tunnel_with_a_private_key_in_the_store_connects_through_the_provided_stream_dialer() {
        let _socket_lock = hold_the_socket_lock();
        let sshd = Sshd::start();
        let (target_port, _target) = echo_target();
        let (mut planner, scratch) = transports(None);
        with_unlocked_store(&mut planner, scratch.path());
        let mut profile = postgres();
        if let DbConfig::Postgres { host, .. } = &mut profile.config {
            *host = "127.0.0.1".to_string();
        }
        profile.config.assign_ssh_tunnel(
            Some(SshTunnelConfig {
                host: "127.0.0.1".to_string(),
                port: sshd.port,
                user: Sshd::user(),
                auth_method: SshAuthMethod::PrivateKey { key_path: None },
                ssh_config_host: None,
            }),
            None,
        );
        profile.connection_settings = Some(FormValues::from([(
            HOST_KEY_PIN_SETTING.to_string(),
            sshd.fingerprint.clone(),
        )]));
        referencing(&mut profile, CarriedFileKind::SshPrivateKey);
        planner
            .store
            .set(
                &profile.id.to_string(),
                "ssh_private_key",
                &SecretString::from(sshd.user_key_content()),
            )
            .expect("store the key");

        let plan = planner.plan(&profile, "operator-uid-1").expect("a plan");

        assert!(plan.profile.config.ssh_tunnel().is_none(), "the hop is out");
        let dialer = plan.dialer.expect("a dialer");
        let mut stream = dialer.dial("127.0.0.1", target_port).expect("a channel");
        stream.write_all(b"ok").expect("write");
        let mut answer = [0_u8; 2];
        stream.read_exact(&mut answer).expect("read");
        assert_eq!(&answer, b"ok");
    }
}

#[cfg(feature = "redis")]
mod redis_hops {
    use super::*;

    /// A host-mode Redis profile through an SSH tunnel to a bastion nothing
    /// listens on, so a plan that gets as far as the hop fails there.
    fn tunnelled_redis(topology: Option<&str>) -> ConnectionProfile {
        let mut profile = ConnectionProfile::new("cache", DbConfig::default_redis());
        if let DbConfig::Redis {
            host,
            topology: slot,
            sentinel_master_name,
            ..
        } = &mut profile.config
        {
            *host = "cache.internal".to_string();
            *slot = topology.map(str::to_string);
            *sentinel_master_name = topology.map(|_| "mymaster".to_string());
        }
        profile.config.assign_ssh_tunnel(
            Some(dbflux_core::SshTunnelConfig {
                host: "127.0.0.1".to_string(),
                port: 1,
                user: "ops".to_string(),
                auth_method: dbflux_core::SshAuthMethod::Password,
                ssh_config_host: None,
            }),
            None,
        );
        profile
    }

    #[test]
    fn a_standalone_redis_profile_gets_as_far_as_opening_the_hop() {
        let (planner, _scratch) = transports(None);

        let failure = refusal(planner.plan(&tunnelled_redis(None), "operator-uid-1"));

        assert!(
            !matches!(&failure, EgressFailure::Unverifiable(reason) if reason.contains("several hosts")),
            "the one host is the hop's target: {failure}"
        );
    }

    #[test]
    fn a_cluster_or_sentinel_redis_profile_is_refused_before_the_hop_is_opened() {
        let (planner, _scratch) = transports(None);

        for topology in ["cluster", "sentinel"] {
            let failure = refusal(planner.plan(&tunnelled_redis(Some(topology)), "operator-uid-1"));

            assert!(
                matches!(&failure, EgressFailure::Unverifiable(reason) if reason.contains("several hosts")),
                "{topology}: {failure}"
            );
        }
    }
}
