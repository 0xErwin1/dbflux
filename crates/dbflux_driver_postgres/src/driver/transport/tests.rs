//! PostgreSQL over a provided stream (C1', C6): TLS is verified against the
//! real host through the stream, a cancel travels the same hop, strict egress
//! decides before anything is dialled, and no listening socket appears.

#![allow(clippy::unwrap_used, clippy::expect_used)]

#[cfg(unix)]
use std::net::TcpStream;
#[cfg(unix)]
use std::sync::{Arc, Mutex};

use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, DriverCapabilities, SshAuthMethod,
    SshTunnelConfig, TransportKind,
};
#[cfg(unix)]
use dbflux_core::{ProvidedStream, StreamDialer, TransportRoute};

use crate::PostgresDriver;
use crate::tls::egress::{STRICT_EGRESS_TLS_SETTING, TUNNEL_LOOPBACK_EXCEPTION_SETTING};
use crate::tls::test_identity::{TUNNEL_TEST_CERT_PEM, TUNNEL_TEST_KEY_PEM};

#[path = "../../../tests/support/transport_fakes.rs"]
mod fakes;
use fakes::{FakePostgres, LoopbackDialer, REAL_HOST, RootFile, Seen, connect, form_profile};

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

fn uri_profile(uri: &str, strict: bool) -> ConnectionProfile {
    let mut profile = form_profile("", "prefer", None, strict);
    profile.config = DbConfig::Postgres {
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
    };
    profile
}

fn refusal(result: Result<Box<dyn dbflux_core::Connection>, DbError>) -> String {
    match result {
        Ok(_) => panic!("the connection was expected to be refused"),
        Err(error) => error.to_string(),
    }
}

#[test]
fn the_driver_advertises_the_provided_stream_capability() {
    assert!(
        PostgresDriver::new()
            .metadata()
            .capabilities
            .contains(DriverCapabilities::PROVIDED_STREAM)
    );
}

#[test]
fn verify_full_through_a_provided_stream_verifies_the_real_host_and_sends_its_sni() {
    let server = FakePostgres::start(true);
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let profile = form_profile(REAL_HOST, "verify-full", Some(root.path()), true);

    connect(&profile, &dialer).expect("verify-full against the real host name connects");

    assert_eq!(dialer.asked(), vec![(REAL_HOST.to_string(), 5432)]);
    assert_eq!(
        server.next(),
        Seen::Session {
            sni: Some(REAL_HOST.to_string()),
            tls: true
        },
        "the TLS ClientHello names the database host, not the hop"
    );
}

#[test]
fn a_certificate_that_is_not_valid_for_the_real_host_is_refused() {
    let server = FakePostgres::start(true);
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    // The stream leads to the server whose certificate is for db.tunnel.test.
    let profile = form_profile("other.example", "verify-full", Some(root.path()), true);

    let message = refusal(connect(&profile, &dialer));

    assert!(
        message.contains("certificate") || message.contains("other.example"),
        "{message}"
    );
}

#[test]
fn a_certificate_the_roots_do_not_vouch_for_is_refused() {
    let server = FakePostgres::start(true);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let profile = form_profile(REAL_HOST, "verify-full", None, true);

    let message = refusal(connect(&profile, &dialer));

    assert!(message.to_lowercase().contains("certificate"), "{message}");
}

#[test]
fn strict_egress_refuses_an_unverified_mode_before_anything_is_dialled() {
    let server = FakePostgres::start(true);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);

    let message = refusal(connect(
        &form_profile(REAL_HOST, "require", None, true),
        &dialer,
    ));

    assert!(message.contains("verify-full"), "{message}");
    assert!(dialer.asked().is_empty(), "no stream was requested");
}

#[test]
fn a_proxy_never_gets_the_bastion_loopback_exception() {
    let server = FakePostgres::start(false);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let mut profile = form_profile("127.0.0.1", "disable", None, true);
    profile.connection_settings.as_mut().unwrap().insert(
        TUNNEL_LOOPBACK_EXCEPTION_SETTING.to_string(),
        "true".to_string(),
    );

    refusal(connect(&profile, &dialer));

    assert!(dialer.asked().is_empty());
}

#[test]
fn an_ssh_tunnel_to_the_bastions_own_loopback_may_run_without_tls() {
    let server = FakePostgres::start(false);
    let dialer = LoopbackDialer::new(server.port, TransportKind::SshTunnel);
    let mut profile = form_profile("127.0.0.1", "disable", None, true);
    profile.connection_settings.as_mut().unwrap().insert(
        TUNNEL_LOOPBACK_EXCEPTION_SETTING.to_string(),
        "true".to_string(),
    );

    connect(&profile, &dialer).expect("the C1' exception applies through an SSH tunnel");

    assert_eq!(
        server.next(),
        Seen::Session {
            sni: None,
            tls: false
        }
    );
}

#[test]
fn a_non_strict_plaintext_session_runs_over_the_stream() {
    let server = FakePostgres::start(false);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);

    connect(&form_profile(REAL_HOST, "disable", None, false), &dialer).expect("connects");

    assert_eq!(
        server.next(),
        Seen::Session {
            sni: None,
            tls: false
        }
    );
}

/// The audit log and the status bar read the open connection, not the driver.
#[test]
fn an_open_connection_carries_the_identity_of_the_driver_that_made_it() {
    let drivers: [(&dyn DbDriver, &str); 2] = [
        (&PostgresDriver::new(), "postgres"),
        (&crate::driver::SupabaseDriver::new(), "supabase"),
    ];

    for (driver, id) in drivers {
        let server = FakePostgres::start(false);
        let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
        let connection = driver
            .connect_with_transport(
                &form_profile(REAL_HOST, "disable", None, false),
                None,
                None,
                dialer,
            )
            .expect("connects");

        assert_eq!(connection.metadata().id, id);
    }
}

#[test]
fn a_uri_profile_dials_the_one_host_it_names() {
    let server = FakePostgres::start(true);
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let uri = format!(
        "postgres://app@{REAL_HOST}:6543/app?sslmode=verify-full&sslrootcert={}",
        root.path()
    );

    connect(&uri_profile(&uri, true), &dialer).expect("the URI form connects");

    assert_eq!(dialer.asked(), vec![(REAL_HOST.to_string(), 6543)]);
    assert_eq!(
        server.next(),
        Seen::Session {
            sni: Some(REAL_HOST.to_string()),
            tls: true
        }
    );
}

/// The stack decodes parameter names, so an encoded `sslmode` decides the mode
/// of a provided stream as it does on a direct connection.
#[test]
fn an_encoded_sslmode_name_is_read_like_the_plain_one() {
    for (query, expected) in [
        ("sslmode=verify-full", "verify-full"),
        ("%73slmode=verify-full", "verify-full"),
        ("%73%73lmode=verify-ca", "verify-ca"),
        ("application_name=sslmode", "prefer"),
    ] {
        let uri = format!("postgresql://user@db.example.internal/postgres?{query}");
        assert_eq!(
            super::ssl_mode_name(super::parse_uri_ssl_mode(&uri)),
            expected,
            "{query}"
        );
    }
}

#[test]
fn a_uri_that_names_several_hosts_cannot_go_through_one_stream() {
    let server = FakePostgres::start(true);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);

    let message = refusal(connect(
        &uri_profile(
            "postgres://app@a.example:5432,b.example:5432/app?sslmode=verify-full",
            true,
        ),
        &dialer,
    ));

    assert!(message.contains("several hosts"), "{message}");
    assert!(dialer.asked().is_empty());
}

#[test]
fn a_profile_that_still_names_a_tunnel_is_refused() {
    let server = FakePostgres::start(true);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let mut profile = form_profile(REAL_HOST, "verify-full", None, true);
    if let DbConfig::Postgres { ssh_tunnel, .. } = &mut profile.config {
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
fn a_cancel_travels_the_same_hop_over_a_stream_of_its_own() {
    let server = FakePostgres::start(true);
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let profile = form_profile(REAL_HOST, "verify-full", Some(root.path()), true);
    let connection = connect(&profile, &dialer).expect("connects");
    assert!(matches!(server.next(), Seen::Session { .. }));
    let handle = connection.cancel_handle();

    std::thread::scope(|scope| {
        let running = scope
            .spawn(|| connection.execute(&dbflux_core::QueryRequest::new("SELECT pg_sleep(30)")));
        assert_eq!(
            server.next(),
            Seen::Held,
            "the statement is running on the server"
        );

        handle.cancel().expect("the cancel is sent");

        assert_eq!(
            server.next(),
            Seen::Cancel {
                process: 1,
                key: 2,
                sni: Some(REAL_HOST.to_string())
            },
            "the cancel is a verified TLS connection to the real host, over a new stream"
        );
        let outcome = running.join().expect("the statement thread");
        assert!(outcome.is_err(), "the statement ends cancelled");
    });
    assert_eq!(
        dialer.asked(),
        vec![(REAL_HOST.to_string(), 5432), (REAL_HOST.to_string(), 5432)],
        "the session and the cancel each asked the dialer"
    );
}

#[cfg(unix)]
#[test]
fn verify_full_over_a_socket_pair_verifies_the_real_host_and_cancels_over_one_too() {
    let server = FakePostgres::start(true);
    let root = RootFile::new();
    let dialer = SocketPairDialer::new(server.port, TransportKind::SshTunnel);
    let profile = form_profile(REAL_HOST, "verify-full", Some(root.path()), true);
    let connection = PostgresDriver::new()
        .connect_with_transport(&profile, None, None, dialer.clone())
        .expect("verify-full over a socket pair connects");

    assert_eq!(
        server.next(),
        Seen::Session {
            sni: Some(REAL_HOST.to_string()),
            tls: true
        },
        "the ClientHello names the database host over an SSH-style stream too"
    );
    let handle = connection.cancel_handle();
    std::thread::scope(|scope| {
        let running = scope
            .spawn(|| connection.execute(&dbflux_core::QueryRequest::new("SELECT pg_sleep(30)")));
        assert_eq!(server.next(), Seen::Held);
        handle.cancel().expect("the cancel is sent");
        assert!(matches!(server.next(), Seen::Cancel { sni: Some(_), .. }));
        assert!(running.join().expect("the statement thread").is_err());
    });
    assert_eq!(dialer.asked.lock().unwrap().len(), 2);
}
