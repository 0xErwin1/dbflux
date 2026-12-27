//! What the relaxed transport hands a driver for each kind of hop.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

use dbflux_core::observability::{EventRecord, EventSink, EventSinkError};
use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, EgressFailure, EgressTransport, ProxyKind, ProxyProfile,
    own_listening_tcp_sockets,
};
use dbflux_mcp::McpRuntime;

use super::super::sshd_support::hold_the_socket_lock;
use super::super::{CarriedRoot, DaemonTransports};
use super::RelaxedTransports;
use crate::store::SecretStoreHandle;

#[derive(Default)]
pub(in crate::daemon::transport) struct RecordedRows(
    pub(in crate::daemon::transport) Mutex<Vec<EventRecord>>,
);

impl EventSink for RecordedRows {
    #[expect(
        clippy::unwrap_in_result,
        reason = "test sink: a poisoned mutex makes the recorded rows untrustworthy"
    )]
    fn record(&self, event: EventRecord) -> Result<EventRecord, EventSinkError> {
        self.0.lock().expect("rows").push(event.clone());
        Ok(event)
    }
}

/// An HTTP CONNECT proxy that answers every tunnel by echoing what it reads.
fn echo_proxy() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("address").port();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            std::thread::spawn(move || echo(stream));
        }
    });
    port
}

fn echo(stream: TcpStream) -> Option<()> {
    let mut reader = BufReader::new(stream.try_clone().ok()?);
    let mut writer = stream;
    let mut line = String::new();
    while line != "\r\n" {
        line.clear();
        if reader.read_line(&mut line).ok()? == 0 {
            return None;
        }
    }
    writer
        .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
        .ok()?;
    let mut buffer = [0_u8; 1024];
    loop {
        let read = reader.read(&mut buffer).ok()?;
        if read == 0 {
            return Some(());
        }
        writer.write_all(buffer.get(..read)?).ok()?;
    }
}

pub(in crate::daemon::transport) struct Fixture {
    pub(in crate::daemon::transport) transports: DaemonTransports,
    pub(in crate::daemon::transport) rows: Arc<RecordedRows>,
    proxy_id: uuid::Uuid,
    _scratch: tempfile::TempDir,
}

pub(in crate::daemon::transport) fn fixture() -> Fixture {
    let scratch = tempfile::tempdir().expect("scratch directory");
    let database = scratch.path().join("dbflux.db");
    dbflux_storage::StorageRuntime::for_path(database.clone()).expect("profile database");
    let mut proxy = ProxyProfile::new("corp-proxy", ProxyKind::Http);
    proxy.host = "127.0.0.1".to_string();
    proxy.port = echo_proxy();
    dbflux_app::config_loader::save_proxy_profile_at(&database, &proxy).expect("save the proxy");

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
    drivers.insert(
        "mongodb".to_string(),
        Arc::new(dbflux_driver_mongodb::MongoDriver::new()),
    );
    #[cfg(feature = "redis")]
    drivers.insert(
        "redis".to_string(),
        Arc::new(dbflux_driver_redis::RedisDriver::new()),
    );
    #[cfg(feature = "clickhouse")]
    drivers.insert(
        "clickhouse".to_string(),
        Arc::new(dbflux_driver_clickhouse::ClickHouseDriver::new()),
    );
    #[cfg(feature = "dynamodb")]
    drivers.insert(
        "dynamodb".to_string(),
        Arc::new(dbflux_driver_dynamodb::DynamoDriver::new()),
    );
    #[cfg(feature = "trino")]
    drivers.insert(
        "trino".to_string(),
        Arc::new(dbflux_driver_trino::TrinoDriver::new()),
    );
    let rows = Arc::new(RecordedRows::default());
    let sink: Arc<dyn EventSink> = rows.clone();
    Fixture {
        transports: DaemonTransports {
            store: SecretStoreHandle::open(scratch.path().join("store.bin")),
            profile_store_path: Some(database),
            drivers: Arc::new(drivers),
            runtime: Arc::new(tokio::sync::RwLock::new(runtime)),
            known_hosts: Some(scratch.path().join("known_hosts")),
            proxy_ca_pem: None,
            carried_root: CarriedRoot::at(scratch.path().join("carried")),
            directories: Default::default(),
            audit_sink: Some(sink),
            #[cfg(feature = "aws")]
            auth_profiles: Default::default(),
            #[cfg(feature = "aws")]
            ssm_tunnels: Default::default(),
            #[cfg(feature = "aws")]
            ssm_ready_limit: std::time::Duration::from_secs(30),
        },
        rows,
        proxy_id: proxy.id,
        _scratch: scratch,
    }
}

fn proxied(config: DbConfig, proxy_id: uuid::Uuid) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new("proxied", config);
    profile.proxy_profile_id = Some(proxy_id);
    profile
}

fn mongodb() -> DbConfig {
    let mut config = DbConfig::default_mongodb();
    if let DbConfig::MongoDB { host, .. } = &mut config {
        *host = "db.internal".to_string();
    }
    config
}

fn round_trip(port: u16) {
    let mut client = TcpStream::connect(("127.0.0.1", port)).expect("the forwarding port");
    client
        .set_read_timeout(Some(std::time::Duration::from_secs(10)))
        .expect("timeout");
    client.write_all(b"ping").expect("write");
    let mut answer = [0_u8; 4];
    client.read_exact(&mut answer).expect("read");
    assert_eq!(&answer, b"ping");
}

#[test]
fn a_driver_without_streams_gets_an_audited_forwarding_port_for_the_life_of_the_hop() {
    let _sockets = hold_the_socket_lock();
    let fixture = fixture();
    let profile = proxied(mongodb(), fixture.proxy_id);

    let strict = fixture.transports.plan(&profile, "operator-uid-1");
    assert!(
        matches!(&strict, Err(EgressFailure::Unverifiable(reason)) if reason.contains("provided stream")),
        "strict opens no port"
    );

    let relaxed = RelaxedTransports::new(fixture.transports);
    let before = own_listening_tcp_sockets();
    let plan = relaxed.plan(&profile, "operator-uid-1").expect("a plan");

    assert_eq!(plan.profile.proxy_profile_id, None);
    let (host, port) = plan.profile.config.host_port().expect("a target");
    assert_eq!(host, "127.0.0.1");
    let lease = plan.dialer.expect("the hop is held");
    assert!(lease.driver_uses_own_sockets());
    #[cfg(target_os = "linux")]
    assert_eq!(listening_addresses(port), ["0100007F"], "loopback only");
    round_trip(port);
    let rows = fixture.rows.0.lock().expect("rows");
    assert_eq!(rows.len(), 1, "one row for the hop");
    assert!(
        rows[0].summary.contains("db.internal"),
        "{}",
        rows[0].summary
    );
    drop(rows);

    drop(lease);
    assert_eq!(own_listening_tcp_sockets(), before, "the port went with it");
}

#[test]
fn a_driver_that_takes_a_stream_keeps_it_and_opens_no_port() {
    let _sockets = hold_the_socket_lock();
    let fixture = fixture();
    let profile = proxied(DbConfig::default_postgres(), fixture.proxy_id);

    let strict = fixture
        .transports
        .plan(&profile, "operator-uid-1")
        .expect("strict plan");
    assert!(strict.dialer.expect("a stream").requires_verified_tls());

    let relaxed = RelaxedTransports::new(fixture.transports);
    let before = own_listening_tcp_sockets();
    let plan = relaxed.plan(&profile, "operator-uid-1").expect("a plan");

    let dialer = plan.dialer.expect("a stream");
    assert!(!dialer.requires_verified_tls());
    assert!(!dialer.driver_uses_own_sockets());
    assert_eq!(plan.profile.config, profile.config);
    assert_eq!(own_listening_tcp_sockets(), before);
}

#[test]
fn a_direct_profile_has_no_dialer_in_relaxed() {
    let relaxed = RelaxedTransports::new(fixture().transports);
    let profile = ConnectionProfile::new("direct", mongodb());

    let plan = relaxed.plan(&profile, "operator-uid-1").expect("a plan");

    assert!(plan.dialer.is_none());
    assert_eq!(plan.profile.config, profile.config);
}

#[cfg(feature = "redis")]
#[test]
fn a_redis_shape_one_stream_cannot_carry_is_forwarded() {
    let _sockets = hold_the_socket_lock();
    let fixture = fixture();
    let proxy_id = fixture.proxy_id;
    let relaxed = RelaxedTransports::new(fixture.transports);

    for (topology, ssl_mode) in [
        (Some("cluster"), None),
        (Some("sentinel"), None),
        (None, Some("on")),
    ] {
        let mut config = DbConfig::default_redis();
        if let DbConfig::Redis {
            topology: declared,
            ssl_mode: mode,
            ..
        } = &mut config
        {
            *declared = topology.map(str::to_string);
            *mode = ssl_mode.map(str::to_string);
        }

        let plan = relaxed
            .plan(&proxied(config, proxy_id), "operator-uid-1")
            .expect("a plan");

        let lease = plan.dialer.expect("the hop is held");
        assert!(lease.driver_uses_own_sockets(), "{topology:?} {ssl_mode:?}");
        round_trip(plan.profile.config.host_port().expect("a target").1);
    }
}

#[test]
#[ignore = "needs sshd and ssh-keygen on the machine"]
fn a_relaxed_tunnel_still_refuses_a_bastion_key_nothing_recorded() {
    use super::super::sshd_support::Sshd;

    let _sockets = hold_the_socket_lock();
    let sshd = Sshd::start();
    let relaxed = RelaxedTransports::new(fixture().transports);
    let mut profile = ConnectionProfile::new("tunnelled", mongodb());
    profile.config.assign_ssh_tunnel(
        Some(dbflux_core::SshTunnelConfig {
            host: "127.0.0.1".to_string(),
            port: sshd.port,
            user: Sshd::user(),
            auth_method: dbflux_core::SshAuthMethod::PrivateKey { key_path: None },
            ssh_config_host: None,
        }),
        None,
    );
    let before = own_listening_tcp_sockets();

    let refusal = relaxed.plan(&profile, "operator-uid-1");

    assert!(
        matches!(&refusal, Err(EgressFailure::Failed(reason)) if reason.contains("host key")),
        "never trusted on first use"
    );
    assert_eq!(own_listening_tcp_sockets(), before);
}

#[test]
fn a_mongodb_host_that_would_end_the_uri_host_is_refused_at_connect_in_both_modes() {
    let fixture = fixture();
    let mut config = DbConfig::default_mongodb();
    if let DbConfig::MongoDB { host, .. } = &mut config {
        *host = "db.internal/?tlsCAFile=x".to_string();
    }
    let profile = ConnectionProfile::new("docs", config);

    let strict = fixture.transports.plan(&profile, "operator-uid-1");
    let relaxed = RelaxedTransports::new(fixture.transports).plan(&profile, "operator-uid-1");

    for refused in [strict, relaxed] {
        assert!(
            matches!(&refused, Err(EgressFailure::Unverifiable(reason)) if reason.contains("'host'")),
            "{:?}",
            refused.map(|_| ())
        );
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Hop {
    Direct,
    Proxy,
    SavedTunnel,
}

/// What a desktop asks before copying must be what the daemon then does with
/// the hop. A database profile naming a saved SSH tunnel is left out: the copy
/// inlines the tunnel, so the daemon never receives that shape.
#[cfg(all(feature = "redis", feature = "clickhouse", feature = "dynamodb"))]
#[test]
fn the_preflight_and_the_plan_agree_on_every_driver_hop_and_mode() {
    use dbflux_core::DaemonEgressMode;

    let _sockets = hold_the_socket_lock();
    let fixture = fixture();
    let drivers = Arc::clone(&fixture.transports.drivers);
    let proxy_id = fixture.proxy_id;

    let mut postgres = DbConfig::default_postgres();
    if let DbConfig::Postgres { ssl_mode, .. } = &mut postgres {
        *ssl_mode = Some("verify-full".to_string());
    }
    let mut mongodb_uri = DbConfig::default_mongodb();
    if let DbConfig::MongoDB { use_uri, uri, .. } = &mut mongodb_uri {
        *use_uri = true;
        *uri = Some("mongodb://db.internal/".to_string());
    }
    let mut redis = DbConfig::default_redis();
    if let DbConfig::Redis { ssl_mode, .. } = &mut redis {
        *ssl_mode = Some("verify".to_string());
    }
    let clickhouse = DbConfig::ClickHouse {
        url: "https://db.example.com:8443".to_string(),
        user: "u".to_string(),
        database: "d".to_string(),
        request_timeout_seconds: None,
    };
    let dynamodb = DbConfig::DynamoDB {
        region: "us-east-1".to_string(),
        profile: None,
        endpoint: None,
        table: None,
    };
    let cases = [
        ("postgres", postgres),
        ("mongodb", mongodb()),
        ("mongodb uri", mongodb_uri),
        ("redis", redis),
        ("clickhouse", clickhouse),
        ("dynamodb", dynamodb),
    ];
    let relaxed = RelaxedTransports::new(fixture.transports);
    let mut disagreements = Vec::new();

    for (name, config) in cases {
        for hop in [Hop::Direct, Hop::Proxy, Hop::SavedTunnel] {
            if hop == Hop::SavedTunnel && !matches!(name, "clickhouse" | "dynamodb") {
                continue;
            }
            for mode in [DaemonEgressMode::Strict, DaemonEgressMode::Relaxed] {
                let mut profile = ConnectionProfile::new(name, config.clone());
                match hop {
                    Hop::Direct => {}
                    Hop::Proxy => profile.proxy_profile_id = Some(proxy_id),
                    Hop::SavedTunnel => {
                        profile.access_kind = Some(dbflux_core::AccessKind::Ssh {
                            ssh_tunnel_profile_id: uuid::Uuid::new_v4(),
                        });
                    }
                }
                let driver = drivers.get(&profile.driver_id()).expect("a driver");
                let refusal = driver.daemon_egress_refusal(&profile, mode);
                // Strict refuses an ungated driver before any plan.
                if mode == DaemonEgressMode::Strict && name.starts_with("mongodb") {
                    continue;
                }
                let plan = match mode {
                    DaemonEgressMode::Strict => relaxed.0.plan(&profile, "operator-uid-1"),
                    DaemonEgressMode::Relaxed => relaxed.plan(&profile, "operator-uid-1"),
                };
                // A saved tunnel has nowhere to live in a URL or service
                // configuration, and a MongoDB URI names no one host.
                let served =
                    hop != Hop::SavedTunnel && !(name == "mongodb uri" && hop == Hop::Proxy);
                if refusal.is_none() != served || plan.is_ok() != served {
                    disagreements.push(format!(
                        "{name} {hop:?} {mode:?}: expected served = {served}, preflight {refusal:?}, plan {:?}",
                        plan.map(|_| ()).map_err(|failure| failure.to_string())
                    ));
                }
            }
        }
    }
    assert!(disagreements.is_empty(), "{}", disagreements.join("\n"));
}

/// The local addresses, as the kernel writes them, that listen on `port`.
#[cfg(target_os = "linux")]
fn listening_addresses(port: u16) -> Vec<String> {
    let suffix = format!(":{port:04X}");
    ["/proc/net/tcp", "/proc/net/tcp6"]
        .iter()
        .flat_map(|table| {
            std::fs::read_to_string(table)
                .expect("the socket table")
                .lines()
                .skip(1)
                .filter_map(|line| {
                    let fields: Vec<&str> = line.split_whitespace().collect();
                    let address = fields.get(1)?.strip_suffix(&suffix)?;
                    (fields.get(3) == Some(&"0A")).then(|| address.to_string())
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

#[test]
fn a_target_on_the_no_proxy_list_has_no_hop_and_no_port_in_relaxed() {
    let _sockets = hold_the_socket_lock();
    let fixture = fixture();
    let database = fixture
        .transports
        .profile_store_path
        .clone()
        .expect("a profile database");
    let mut bypassing = ProxyProfile::new("bypassing", ProxyKind::Http);
    bypassing.host = "127.0.0.1".to_string();
    bypassing.port = 1;
    bypassing.no_proxy = Some("db.internal".to_string());
    dbflux_app::config_loader::save_proxy_profile_at(&database, &bypassing).expect("save");
    let relaxed = RelaxedTransports::new(fixture.transports);
    let profile = proxied(mongodb(), bypassing.id);
    let before = own_listening_tcp_sockets();

    let plan = relaxed.plan(&profile, "operator-uid-1").expect("a plan");

    assert!(plan.dialer.is_none());
    assert_eq!(plan.profile.proxy_profile_id, None);
    assert_eq!(plan.profile.config, profile.config);
    assert_eq!(own_listening_tcp_sockets(), before);
}

#[cfg(feature = "redis")]
#[test]
fn carried_files_without_a_hop_live_with_the_connection_and_open_no_port() {
    let _sockets = hold_the_socket_lock();
    let fixture = fixture();
    let scratch = tempfile::tempdir().expect("scratch directory");
    let store_path = scratch.path().join("store.bin");
    let passphrase = crate::store::Passphrase::new(b"a passphrase for the test".to_vec());
    crate::store::Store::init(
        &store_path,
        &passphrase,
        &crate::store::Argon2Params::new(8, 1, 1),
    )
    .expect("initialize the store");
    let store = SecretStoreHandle::open(&store_path);
    store.unlock(&passphrase).expect("unlock");

    let mut config = DbConfig::default_redis();
    if let DbConfig::Redis { topology, .. } = &mut config {
        *topology = Some("cluster".to_string());
    }
    let mut profile = ConnectionProfile::new("files", config);
    let name = dbflux_core::CarriedFileKind::TlsRootCa.secret_name();
    store
        .set(
            &profile.id.to_string(),
            name,
            &secrecy::SecretString::from("certificate".to_string()),
        )
        .expect("keep the file");
    profile.value_refs.insert(
        name.to_string(),
        dbflux_core::ValueRef::Secret {
            provider: crate::store::STORE_PROVIDER_ID.to_string(),
            locator: format!("{}/{name}", profile.id),
            json_key: None,
        },
    );
    let carried = scratch.path().join("carried");
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::create_dir(&carried).expect("carried directory");
        std::fs::set_permissions(&carried, std::fs::Permissions::from_mode(0o700))
            .expect("make it private");
    }
    let mut transports = fixture.transports;
    transports.store = store;
    transports.carried_root = CarriedRoot::at(carried);
    let before = own_listening_tcp_sockets();

    let plan = RelaxedTransports::new(transports)
        .plan(&profile, "operator-uid-1")
        .expect("a plan");

    let lease = plan.dialer.expect("the files are held");
    assert!(lease.driver_uses_own_sockets());
    let DbConfig::Redis {
        ssl_root_cert_path: Some(path),
        ..
    } = &plan.profile.config
    else {
        panic!("the profile names the materialized file");
    };
    assert!(std::path::Path::new(path).is_file());
    assert_eq!(plan.profile.config.host_port(), profile.config.host_port());
    assert_eq!(own_listening_tcp_sockets(), before);
    let path = path.clone();
    drop(lease);
    assert!(!std::path::Path::new(&path).exists());
}
