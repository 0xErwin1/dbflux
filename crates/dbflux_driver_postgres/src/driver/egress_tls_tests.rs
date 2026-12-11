//! Egress TLS tests (C1'): the strict `verify-full`-only policy, the
//! bastion-loopback exception, and the tunnel seam that keeps verifying the
//! profile's database hostname while TCP dials the tunnel's loopback listener.

use super::{NoticeBuffer, PostgresConnectParams, connect_postgres};
use crate::PostgresDriver;
use crate::tls::PgTlsFiles;
use crate::tls::egress::{STRICT_EGRESS_TLS_SETTING, TUNNEL_LOOPBACK_EXCEPTION_SETTING};
use crate::tls::test_identity::TUNNEL_TEST_CERT_PEM;
use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, FormValues, SshAuthMethod, SshTunnelConfig,
};

/// A temp directory removed on drop, so a failing assertion still cleans up.
struct Scratch(std::path::PathBuf);

impl Scratch {
    fn new(label: &str) -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);

        let path = std::env::temp_dir().join(format!(
            "dbflux_pg_egress_{label}_{}_{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).expect("create scratch dir");
        Self(path)
    }

    fn write(&self, name: &str, contents: &str) -> String {
        let path = self.0.join(name);
        std::fs::write(&path, contents).expect("write scratch file");
        path.to_string_lossy().into_owned()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            eprintln!("failed to remove {}: {error}", self.0.display());
        }
    }
}

fn closed_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind an ephemeral port");
    listener.local_addr().expect("bound address").port()
}

fn strict_form_profile(ssl_mode: &str, host: &str, port: u16) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "egress",
        DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: host.to_string(),
            port,
            user: "testuser".to_string(),
            database: "testdb".to_string(),
            ssl_mode: Some(ssl_mode.to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    );
    profile.connection_settings = Some(FormValues::from([(
        STRICT_EGRESS_TLS_SETTING.to_string(),
        "true".to_string(),
    )]));
    profile
}

fn strict_uri_profile(uri: &str) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "egress-uri",
        DbConfig::Postgres {
            use_uri: true,
            uri: Some(uri.to_string()),
            host: String::new(),
            port: 5432,
            user: String::new(),
            database: String::new(),
            ssl_mode: None,
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    );
    profile.connection_settings = Some(FormValues::from([(
        STRICT_EGRESS_TLS_SETTING.to_string(),
        "true".to_string(),
    )]));
    profile
}

fn strict_tunnel_profile(
    ssl_mode: &str,
    database_host: &str,
    exception: bool,
) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "egress-tunnel",
        DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: database_host.to_string(),
            port: 5432,
            user: "testuser".to_string(),
            database: "testdb".to_string(),
            ssl_mode: Some(ssl_mode.to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: Some(SshTunnelConfig {
                host: "127.0.0.1".to_string(),
                port: closed_port(),
                user: "tunnel".to_string(),
                auth_method: SshAuthMethod::Password,
                ssh_config_host: None,
            }),
            ssh_tunnel_profile_id: None,
        },
    );
    let mut settings = vec![(STRICT_EGRESS_TLS_SETTING.to_string(), "true".to_string())];
    if exception {
        settings.push((
            TUNNEL_LOOPBACK_EXCEPTION_SETTING.to_string(),
            "true".to_string(),
        ));
    }
    profile.connection_settings = Some(settings.into_iter().collect());
    profile
}

fn connect_error(profile: &ConnectionProfile) -> DbError {
    match PostgresDriver::new().connect(profile) {
        Ok(_) => panic!("nothing accepts this profile, connect must fail"),
        Err(error) => error,
    }
}

// ---------------------------------------------------------------------------
// Strict egress: only verify-full connects
// ---------------------------------------------------------------------------

#[test]
fn strict_egress_refuses_every_non_verify_full_mode_naming_the_mode_and_the_host() {
    let host = "db.internal.example";
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("bind");
    listener.set_nonblocking(true).expect("nonblocking");
    let port = listener.local_addr().expect("addr").port();

    for mode in ["disable", "allow", "prefer", "require", "verify-ca"] {
        let error = connect_error(&strict_form_profile(mode, host, port));
        let message = error.to_string();
        assert!(
            message.contains("sslmode=verify-full"),
            "{mode} must be refused by the strict policy: {message}"
        );
        assert!(
            message.contains(host),
            "the refusal must name the host: {message}"
        );
        assert!(
            message.contains(&format!("'{mode}'")),
            "the refusal must name the mode: {message}"
        );
    }

    assert!(
        listener.accept().is_err(),
        "a policy refusal must happen before any TCP connection attempt"
    );
}

#[test]
fn strict_egress_accepts_verify_full_and_proceeds_to_the_network() {
    let error = connect_error(&strict_form_profile(
        "verify-full",
        "127.0.0.1",
        closed_port(),
    ));
    let message = error.to_string();
    assert!(
        !message.contains("strict egress"),
        "verify-full must pass the policy gate: {message}"
    );
    assert!(
        message.contains("Connection refused"),
        "verify-full must proceed to the socket: {message}"
    );
}

#[test]
fn strict_egress_uri_refuses_non_verify_full_modes_naming_the_mode() {
    let port = closed_port();
    for mode in ["require", "prefer", "disable", "verify-ca"] {
        let uri = format!("postgresql://user@127.0.0.1:{port}/db?sslmode={mode}");
        let message = connect_error(&strict_uri_profile(&uri)).to_string();
        assert!(
            message.contains("sslmode=verify-full") && message.contains(&format!("'{mode}'")),
            "{mode} must be refused by the strict policy with the mode named: {message}"
        );
    }
}

#[test]
fn strict_egress_uri_names_the_effective_default_when_no_sslmode_is_declared() {
    let uri = format!("postgresql://user@127.0.0.1:{}/db", closed_port());
    let message = connect_error(&strict_uri_profile(&uri)).to_string();
    assert!(
        message.contains("'prefer'"),
        "a URI without sslmode must name the effective default: {message}"
    );
}

#[test]
fn a_uri_with_an_encoded_second_sslmode_is_refused_before_any_connection() {
    // `%73slmode` is `sslmode` after the percent-decode the connection
    // stack performs, so this URI declares the parameter twice: refusing
    // it is what keeps the trailing `disable` from overriding the gate's
    // `verify-full` and connecting in plaintext.
    let duplicate = format!(
        "postgresql://user@127.0.0.1:{}/db?sslmode=verify-full&%73slmode=disable",
        closed_port()
    );
    for profile in [strict_uri_profile(&duplicate), {
        let mut profile = strict_uri_profile(&duplicate);
        profile.connection_settings = None;
        profile
    }] {
        let message = connect_error(&profile).to_string();
        assert!(
            message.contains("sslmode") && message.contains("more than once"),
            "the encoded duplicate must refuse with the parameter named: {message}"
        );
    }
}

#[test]
fn a_single_encoded_sslmode_stays_valid_and_reaches_the_network() {
    // One sslmode, spelled encoded, plus a harmless encoded parameter:
    // both must keep working — the gate reads the decoded verify-full, the
    // rewrite maps it for the parser, and the connection proceeds to the
    // socket instead of failing on the encoded spelling.
    let uri = format!(
        "postgresql://user@127.0.0.1:{}/db?%73slmode=verify-full&%61pplication_name=dbflux",
        closed_port()
    );
    let message = connect_error(&strict_uri_profile(&uri)).to_string();
    assert!(
        message.contains("Connection refused") && !message.contains("strict egress"),
        "a single encoded sslmode must pass the gate and reach the socket: {message}"
    );
}

#[test]
fn a_uri_that_declares_sslmode_twice_is_refused_before_any_connection() {
    // A duplicated sslmode is ambiguous: without this refusal the gate
    // would read one occurrence and connection setup the other, letting a
    // weaker mode ride along a stronger one. The refusal must happen
    // before any dial, for strict and non-strict profiles alike.
    let duplicate = format!(
        "postgresql://user@127.0.0.1:{}/db?sslmode=require&sslmode=verify-full",
        closed_port()
    );
    for profile in [strict_uri_profile(&duplicate), {
        let mut profile = strict_uri_profile(&duplicate);
        profile.connection_settings = None;
        profile
    }] {
        let message = connect_error(&profile).to_string();
        assert!(
            message.contains("sslmode") && message.contains("more than once"),
            "the duplicated sslmode must refuse with the parameter named: {message}"
        );
    }
}

#[test]
fn strict_egress_uri_accepts_verify_full_and_proceeds_to_the_network() {
    let uri = format!(
        "postgresql://user@127.0.0.1:{}/db?sslmode=verify-full",
        closed_port()
    );
    let message = connect_error(&strict_uri_profile(&uri)).to_string();
    assert!(
        message.contains("Connection refused") && !message.contains("strict egress"),
        "verify-full must pass the policy gate and reach the socket: {message}"
    );
}

// ---------------------------------------------------------------------------
// The bastion-loopback exception: only when explicitly requested
// ---------------------------------------------------------------------------

#[test]
fn the_loopback_exception_is_only_taken_when_explicitly_requested() {
    // Not requested: a loopback tunnel target still requires verify-full,
    // and the refusal happens before the SSH tunnel is opened.
    let error = connect_error(&strict_tunnel_profile("disable", "127.0.0.1", false));
    let message = error.to_string();
    assert!(
        message.contains("sslmode=verify-full") && message.contains("'disable'"),
        "a loopback target alone must not take the exception: {message}"
    );
    assert!(
        !message.contains("Failed to connect to SSH server"),
        "the policy refusal must happen before the SSH dial: {message}"
    );

    // Requested, tunnel present, loopback target: the profile's mode is
    // honored and the connection proceeds to the SSH dial.
    let message = connect_error(&strict_tunnel_profile("disable", "127.0.0.1", true)).to_string();
    assert!(
        message.contains("Failed to connect to SSH server"),
        "the explicit exception must let the connection proceed to the SSH dial: {message}"
    );
    assert!(
        !message.contains("strict egress"),
        "no policy refusal may remain: {message}"
    );

    // Requested but the tunnel target is not the bastion's own loopback.
    let message = connect_error(&strict_tunnel_profile("prefer", "db.internal", true)).to_string();
    assert!(
        message.contains("sslmode=verify-full")
            && message.contains("db.internal is not the bastion's own loopback"),
        "a non-loopback target must keep the verify-full requirement: {message}"
    );

    // Not requested and a non-loopback target: plain refusal.
    let message = connect_error(&strict_tunnel_profile("prefer", "db.internal", false)).to_string();
    assert!(
        message.contains("sslmode=verify-full") && message.contains("'prefer'"),
        "a non-loopback target without the exception must refuse: {message}"
    );
}

#[test]
fn strict_egress_through_a_tunnel_requires_verify_full_and_proceeds_when_set() {
    // verify-full through a tunnel passes the gate and proceeds to the SSH
    // dial (which fails here because the tunnel port is closed).
    let message =
        connect_error(&strict_tunnel_profile("verify-full", "db.internal", false)).to_string();
    assert!(
        message.contains("Failed to connect to SSH server"),
        "verify-full must pass the policy gate and reach the SSH dial: {message}"
    );
    assert!(
        !message.contains("strict egress"),
        "no policy refusal may remain: {message}"
    );
}

// ---------------------------------------------------------------------------
// The tunnel seam: dial the loopback listener, verify the profile's host
// ---------------------------------------------------------------------------

#[test]
fn tunnel_connection_string_dials_loopback_while_the_host_names_the_database() {
    let connection_string = super::build_keyword_conn_string(
        "db.internal.example",
        5432,
        "app",
        None,
        "app",
        Some(49152),
    );

    assert!(
        connection_string.contains("host=db.internal.example"),
        "the TLS server name must be the profile's host: {connection_string}"
    );
    assert!(
        connection_string.contains("hostaddr=127.0.0.1"),
        "the socket address must be the tunnel's loopback listener: {connection_string}"
    );
    assert!(
        connection_string.contains("port=49152"),
        "the dial port must be the tunnel's local port: {connection_string}"
    );

    let config: postgres::Config = connection_string
        .parse()
        .expect("the tunneled conn string must parse");
    assert_eq!(
        config.get_hostaddrs(),
        &[std::net::IpAddr::from(std::net::Ipv4Addr::LOCALHOST)],
        "hostaddr must carry the loopback dial address"
    );
    assert_eq!(config.get_ports(), &[49152]);
}

/// The hostname the server on 127.0.0.1 presents a certificate for: the
/// `.test` TLD is reserved and never resolves, so a client that dials the
/// host name instead of the loopback listener fails deterministically.
const TUNNEL_TEST_HOST: &str = "db.tunnel.test";

/// Serves one full PostgreSQL session over TLS, with a certificate valid for
/// `TUNNEL_TEST_HOST` only. Mirrors the cancel-connector harness.
fn spawn_tls_server() -> u16 {
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
    use std::io::{Read, Write};
    use std::sync::Arc;
    use std::time::Duration;

    let server = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("bind tls server");
    let port = server.local_addr().expect("addr").port();
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .expect("versions")
    .with_no_client_auth()
    .with_single_cert(
        vec![CertificateDer::from_pem_slice(TUNNEL_TEST_CERT_PEM.as_bytes()).expect("cert")],
        PrivateKeyDer::from_pem_slice(crate::tls::test_identity::TUNNEL_TEST_KEY_PEM.as_bytes())
            .expect("key"),
    )
    .expect("server cert");
    let config = Arc::new(config);

    std::thread::spawn(move || {
        let (mut stream, _) = server.accept().expect("accept");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("timeout");
        let mut request = [0; 8];
        stream.read_exact(&mut request).expect("ssl request");
        assert_eq!(&request[4..], &80_877_103u32.to_be_bytes());
        stream.write_all(b"S").expect("accept tls");

        let mut session = rustls::StreamOwned::new(
            rustls::ServerConnection::new(config).expect("server connection"),
            stream,
        );
        let mut size = [0; 4];
        session.read_exact(&mut size).expect("startup");
        let length = u32::from_be_bytes(size);
        assert!((8..=10_000).contains(&length));
        let mut startup = vec![0; length as usize - 4];
        session.read_exact(&mut startup).expect("startup body");
        // AuthenticationOk, BackendKeyData (PID 1, key 2), ReadyForQuery.
        session
            .write_all(b"R\0\0\0\x08\0\0\0\0K\0\0\0\x0c\0\0\0\x01\0\0\0\x02Z\0\0\0\x05I")
            .expect("auth ok");
        session.flush().expect("flush");
        // Hold the session open until the client finishes the exchange.
        // Every outcome of this one-byte read only tells the harness the
        // client is gone: a byte it sent after the exchange, the clean EOF
        // of a closing client, or the abrupt close a dropped client
        // produces — none of them is a failure of the harness.
        let mut sink = [0; 1];
        match session.read_exact(&mut sink) {
            Ok(()) => {}
            Err(_client_went_away) => {}
        }
    });

    port
}

#[test]
fn verify_full_through_a_tunnel_verifies_the_profile_hostname() {
    let scratch = Scratch::new("tunnel_verify");
    let root = scratch.write("tunnel-ca.pem", TUNNEL_TEST_CERT_PEM);
    let port = spawn_tls_server();

    // The connection dials 127.0.0.1:<tunnel port> (what an SSH tunnel
    // exposes) while TLS must verify `db.tunnel.test` — the profile's host.
    let parameters = PostgresConnectParams {
        host: TUNNEL_TEST_HOST,
        port: 5432,
        user: "app",
        password: None,
        database: "app",
        ssl_mode: "verify-full",
        tls_files: &PgTlsFiles::new(Some(root.as_str()), None, None),
        tunnel_local_port: Some(port),
    };

    let connected = connect_postgres(&parameters, &NoticeBuffer::default());
    assert!(
        connected.is_ok(),
        "verify-full through a tunnel must verify the profile's hostname: {:?}",
        connected.err()
    );
}

#[test]
fn verify_full_without_the_tunnel_seam_still_refuses_a_mismatched_hostname() {
    let scratch = Scratch::new("tunnel_control");
    let root = scratch.write("tunnel-ca.pem", TUNNEL_TEST_CERT_PEM);
    let port = spawn_tls_server();

    // Control: dialing the same server with the loopback name — no tunnel
    // seam — must fail the hostname check, proving the test above verifies
    // the profile's host and not whatever the socket dialed.
    let parameters = PostgresConnectParams {
        host: "127.0.0.1",
        port,
        user: "app",
        password: None,
        database: "app",
        ssl_mode: "verify-full",
        tls_files: &PgTlsFiles::new(Some(root.as_str()), None, None),
        tunnel_local_port: None,
    };

    let failure = match connect_postgres(&parameters, &NoticeBuffer::default()) {
        Ok(_) => panic!("the certificate is not valid for 127.0.0.1, the control must fail"),
        Err(error) => error.to_string(),
    };
    assert!(
        failure.contains("db.tunnel.test") || failure.contains("certificate"),
        "the control must fail on hostname verification: {failure}"
    );
}

// ---------------------------------------------------------------------------
// Preserved behavior: the desktop default
// ---------------------------------------------------------------------------

#[test]
fn a_desktop_profile_without_the_strict_setting_keeps_libpq_semantics() {
    let mut profile = strict_form_profile("prefer", "127.0.0.1", closed_port());
    profile.connection_settings = None;

    let message = connect_error(&profile).to_string();
    assert!(
        !message.contains("strict egress"),
        "a desktop profile must never hit the strict policy: {message}"
    );
    assert!(
        message.contains("Connection refused"),
        "prefer keeps its libpq behavior: {message}"
    );
}

#[test]
fn a_direct_connection_string_without_a_tunnel_dials_the_host_and_port_as_before() {
    let connection_string =
        super::build_keyword_conn_string("127.0.0.1", 5432, "testuser", None, "testdb", None);

    assert_eq!(
        connection_string,
        "host=127.0.0.1 port=5432 user=testuser dbname=testdb connect_timeout=30"
    );
}
