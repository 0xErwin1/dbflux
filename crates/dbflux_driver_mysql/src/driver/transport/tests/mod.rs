//! MySQL and MariaDB over a provided stream (C1', C6): the certificate is
//! verified against the real host through the stream, a `KILL QUERY` travels
//! the same hop, strict egress decides before anything is dialled, and no
//! listening socket appears.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod identity;
mod time_limits;

#[cfg(unix)]
use std::net::TcpStream;
#[cfg(unix)]
use std::sync::{Arc, Mutex};

use dbflux_core::{
    DbConfig, DbDriver, DbError, DbKind, DriverCapabilities, SshAuthMethod, SshTunnelConfig,
    TransportKind,
};
#[cfg(unix)]
use dbflux_core::{ProvidedStream, StreamDialer, TransportRoute};

use super::super::egress_tls::{STRICT_EGRESS_TLS_SETTING, TUNNEL_LOOPBACK_EXCEPTION_SETTING};
use crate::MysqlDriver;
use identity::{TUNNEL_TEST_CERT_PEM, TUNNEL_TEST_KEY_PEM, TUNNEL_TEST_LEAF_PEM};

#[path = "../../../../tests/support/transport_fakes.rs"]
mod fakes;
use fakes::{FakeMysql, LoopbackDialer, REAL_HOST, RootFile, Seen, connect, form_profile};

/// Hands the driver one end of a socket pair, the way the SSH channel bridge
/// does, with the other end relayed to the fake server.
#[cfg(unix)]
struct SocketPairDialer {
    port: u16,
    kind: TransportKind,
    asked: Mutex<Vec<(String, u16)>>,
}

#[cfg(unix)]
impl SocketPairDialer {
    fn new(port: u16, kind: TransportKind) -> Arc<Self> {
        Arc::new(Self {
            port,
            kind,
            asked: Mutex::new(Vec::new()),
        })
    }
}

#[cfg(unix)]
impl StreamDialer for SocketPairDialer {
    #[expect(
        clippy::unwrap_in_result,
        reason = "test dialer: mutex poisoning makes the fixture's recorded state untrustworthy, \
            so aborting the test is intentional"
    )]
    fn dial(&self, host: &str, port: u16) -> Result<ProvidedStream, DbError> {
        self.asked.lock().unwrap().push((host.to_string(), port));
        let upstream = TcpStream::connect(("127.0.0.1", self.port))
            .map_err(|error| DbError::connection_failed(error.to_string()))?;
        let (ours, theirs) = std::os::unix::net::UnixStream::pair()
            .map_err(|error| DbError::connection_failed(error.to_string()))?;
        let (mut ours_in, mut ours_out) = (ours.try_clone().unwrap(), ours);
        let (mut upstream_in, mut upstream_out) = (upstream.try_clone().unwrap(), upstream);
        std::thread::spawn(move || {
            std::io::copy(&mut ours_in, &mut upstream_out).ok();
            upstream_out.shutdown(std::net::Shutdown::Write).ok();
        });
        std::thread::spawn(move || {
            std::io::copy(&mut upstream_in, &mut ours_out).ok();
            ours_out.shutdown(std::net::Shutdown::Write).ok();
        });
        Ok(ProvidedStream::Unix(theirs))
    }

    fn route(&self) -> TransportRoute {
        TransportRoute {
            kind: self.kind,
            via: "test socket pair".to_string(),
        }
    }
}

fn refusal(result: Result<Box<dyn dbflux_core::Connection>, DbError>) -> String {
    match result {
        Ok(_) => panic!("the connection was expected to be refused"),
        Err(error) => error.to_string(),
    }
}

fn expect_sessions(server: &FakeMysql, count: usize) {
    for _ in 0..count {
        assert!(matches!(server.next(), Seen::Session { .. }));
    }
}

#[test]
fn both_drivers_advertise_the_provided_stream_capability() {
    for kind in [DbKind::MySQL, DbKind::MariaDB] {
        assert!(
            MysqlDriver::new(kind)
                .metadata()
                .capabilities
                .contains(DriverCapabilities::PROVIDED_STREAM),
            "{kind:?}"
        );
    }
}

#[test]
fn verify_identity_through_a_provided_stream_verifies_the_real_host_and_sends_its_sni() {
    let server = FakeMysql::start(true);
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let profile = form_profile(REAL_HOST, "VERIFY_IDENTITY", Some(root.path()), true);

    connect(&profile, &dialer).expect("VERIFY_IDENTITY against the real host name connects");

    assert_eq!(
        dialer.asked(),
        vec![(REAL_HOST.to_string(), 3306), (REAL_HOST.to_string(), 3306)],
        "the catalog and the query session each dial the real target"
    );
    for _ in 0..2 {
        assert_eq!(
            server.next(),
            Seen::Session {
                sni: Some(REAL_HOST.to_string()),
                tls: true
            },
            "the TLS ClientHello names the database host, not the hop"
        );
    }
}

#[test]
fn a_certificate_that_is_not_valid_for_the_real_host_is_refused() {
    let server = FakeMysql::start(true);
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let profile = form_profile("other.example", "VERIFY_IDENTITY", Some(root.path()), true);

    let message = refusal(connect(&profile, &dialer));

    assert!(
        message.to_lowercase().contains("certificate")
            || message.contains("other.example")
            || message.contains("NotValidForName"),
        "{message}"
    );
    assert_eq!(dialer.asked().len(), 1, "no second session after a refusal");
}

#[test]
fn a_certificate_the_roots_do_not_vouch_for_is_refused() {
    let server = FakeMysql::start(true);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let profile = form_profile(REAL_HOST, "VERIFY_IDENTITY", None, true);

    let message = refusal(connect(&profile, &dialer));

    assert!(
        message.to_lowercase().contains("certificate") || message.contains("UnknownIssuer"),
        "{message}"
    );
}

#[test]
fn strict_egress_refuses_an_unverified_mode_before_anything_is_dialled() {
    let server = FakeMysql::start(true);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);

    let message = refusal(connect(
        &form_profile(REAL_HOST, "REQUIRED", None, true),
        &dialer,
    ));

    assert!(message.contains("VERIFY_IDENTITY"), "{message}");
    assert!(dialer.asked().is_empty(), "no stream was requested");
}

#[test]
fn a_proxy_never_gets_the_bastion_loopback_exception() {
    let server = FakeMysql::start(false);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let mut profile = form_profile("127.0.0.1", "DISABLED", None, true);
    profile.connection_settings.as_mut().unwrap().insert(
        TUNNEL_LOOPBACK_EXCEPTION_SETTING.to_string(),
        "true".to_string(),
    );

    refusal(connect(&profile, &dialer));

    assert!(dialer.asked().is_empty());
}

#[test]
fn an_ssh_tunnel_to_the_bastions_own_loopback_may_run_without_tls() {
    let server = FakeMysql::start(false);
    let dialer = LoopbackDialer::new(server.port, TransportKind::SshTunnel);
    let mut profile = form_profile("127.0.0.1", "DISABLED", None, true);
    profile.connection_settings.as_mut().unwrap().insert(
        TUNNEL_LOOPBACK_EXCEPTION_SETTING.to_string(),
        "true".to_string(),
    );

    connect(&profile, &dialer).expect("the C1' exception applies through an SSH tunnel");

    expect_sessions(&server, 2);
}

#[test]
fn a_non_strict_plaintext_session_runs_over_the_stream() {
    let server = FakeMysql::start(false);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);

    connect(&form_profile(REAL_HOST, "DISABLED", None, false), &dialer).expect("connects");

    assert_eq!(
        server.next(),
        Seen::Session {
            sni: None,
            tls: false
        }
    );
}

#[test]
fn a_uri_profile_cannot_go_through_a_provided_stream() {
    let server = FakeMysql::start(true);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let mut profile = form_profile("", "PREFERRED", None, false);
    profile.config = DbConfig::MySQL {
        use_uri: true,
        uri: Some("mysql://app@db.tunnel.test:3306/app".to_string()),
        host: String::new(),
        port: 3306,
        user: String::new(),
        database: None,
        ssl_mode: None,
        ssl_root_cert_path: None,
        ssl_client_cert_path: None,
        ssl_client_key_path: None,
        ssh_tunnel: None,
        ssh_tunnel_profile_id: None,
    };

    let message = refusal(connect(&profile, &dialer));

    assert!(message.contains("URI"), "{message}");
    assert!(dialer.asked().is_empty());
}

#[test]
fn a_profile_that_still_names_a_tunnel_is_refused() {
    let server = FakeMysql::start(true);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let mut profile = form_profile(REAL_HOST, "VERIFY_IDENTITY", None, true);
    if let DbConfig::MySQL { ssh_tunnel, .. } = &mut profile.config {
        *ssh_tunnel = Some(SshTunnelConfig {
            host: "bastion".to_string(),
            port: 22,
            user: "ops".to_string(),
            auth_method: SshAuthMethod::Password,
            ssh_config_host: None,
        });
    }

    let message = refusal(connect(&profile, &dialer));

    assert!(message.contains("SSH tunnel"), "{message}");
    assert!(dialer.asked().is_empty());
}

#[test]
fn a_kill_query_travels_the_same_hop_over_a_session_of_its_own() {
    let server = FakeMysql::start(true);
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let profile = form_profile(REAL_HOST, "VERIFY_IDENTITY", Some(root.path()), true);
    let connection = connect(&profile, &dialer).expect("connects");
    expect_sessions(&server, 2);
    let handle = connection.cancel_handle();

    std::thread::scope(|scope| {
        let running =
            scope.spawn(|| connection.execute(&dbflux_core::QueryRequest::new("SELECT SLEEP(30)")));
        assert_eq!(
            server.next(),
            Seen::Held,
            "the statement is running on the server"
        );

        handle.cancel().expect("the kill is sent");

        assert!(
            matches!(server.next(), Seen::Session { .. }),
            "a session of its own"
        );
        assert_eq!(
            server.next(),
            Seen::Kill {
                statement: "KILL QUERY 7".to_string(),
                sni: Some(REAL_HOST.to_string())
            },
            "the kill is a verified TLS session with the real host"
        );
        let outcome = running.join().expect("the statement thread");
        assert!(outcome.is_err(), "the statement ends interrupted");
    });
    assert_eq!(
        dialer.asked().len(),
        3,
        "catalog, query and kill sessions each asked the dialer"
    );
}

#[cfg(unix)]
#[test]
fn verify_identity_over_a_socket_pair_is_secured_and_verified_against_the_real_host() {
    let server = FakeMysql::start(true);
    let root = RootFile::new();
    let dialer = SocketPairDialer::new(server.port, TransportKind::SshTunnel);
    let profile = form_profile(REAL_HOST, "VERIFY_IDENTITY", Some(root.path()), true);

    let connection = MysqlDriver::new(DbKind::MySQL)
        .connect_with_transport(&profile, None, None, dialer.clone())
        .expect("VERIFY_IDENTITY over a socket pair connects");

    // A local server socket is trusted and left in clear; a socket pair is a
    // hop, so TLS must have been applied.
    for _ in 0..2 {
        assert_eq!(
            server.next(),
            Seen::Session {
                sni: Some(REAL_HOST.to_string()),
                tls: true
            }
        );
    }
    drop(connection);
}

#[cfg(unix)]
#[test]
fn a_certificate_for_another_host_is_refused_over_a_socket_pair_too() {
    let server = FakeMysql::start(true);
    let root = RootFile::new();
    let dialer = SocketPairDialer::new(server.port, TransportKind::SshTunnel);
    let profile = form_profile("other.example", "VERIFY_IDENTITY", Some(root.path()), true);

    let result =
        MysqlDriver::new(DbKind::MySQL).connect_with_transport(&profile, None, None, dialer);

    assert!(
        result.is_err(),
        "a socket pair is never trusted without verification"
    );
}
