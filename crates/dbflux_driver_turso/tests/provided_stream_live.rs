//! Turso over a provided stream against a real `sqld`: the whole session
//! travels through an HTTP CONNECT proxy, TLS is verified against the host name
//! in the URL, and the process binds no port for the hop (C1', C6).
//!
//! The `sqld` container speaks plain http, so the test's proxy terminates TLS
//! for the host the client asked for (a certificate for `turso.example.com`
//! signed by a throwaway authority) and forwards the decrypted bytes to the
//! container. The driver trusts that authority the way a daemon trusts its
//! `egress_ca_file`: through `install_process_authorities`.
//!
//! Run with `cargo test -p dbflux_driver_turso --test provided_stream_live -- --ignored --test-threads=1`;
//! it needs a Docker or Podman daemon.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::result_large_err
)]

use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, ProxyKind, ProxyProfile, QueryRequest, Value,
    own_listening_tcp_sockets,
};
use dbflux_driver_turso::TursoDriver;
use dbflux_egress_http::install_process_authorities;
use dbflux_egress_http::testing::TlsTerminatingProxy;
use dbflux_proxy::dial::ProxyDialer;
use dbflux_test_support::containers;

const SERVICE_HOST: &str = "turso.example.com";

/// The tests of this file share one process, and each starts a proxy that
/// listens; the one that asserts the hop binds no port must not overlap the
/// other's proxy.
static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> MutexGuard<'static, ()> {
    SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn port_of(endpoint: &str) -> u16 {
    endpoint
        .rsplit(':')
        .next()
        .and_then(|port| port.parse().ok())
        .expect("a port in the endpoint")
}

fn dialer_for(proxy_port: u16) -> Arc<ProxyDialer> {
    let mut proxy = ProxyProfile::new("live", ProxyKind::Http);
    proxy.host = "127.0.0.1".to_string();
    proxy.port = proxy_port;
    Arc::new(ProxyDialer::from_profile(&proxy, None).expect("proxy dialer"))
}

fn profile() -> ConnectionProfile {
    ConnectionProfile::new(
        "live-turso-stream",
        DbConfig::Turso {
            url: format!("libsql://{SERVICE_HOST}"),
        },
    )
}

#[test]
#[ignore = "requires Docker daemon"]
fn turso_runs_a_session_through_a_proxy_over_verified_tls() -> Result<(), DbError> {
    let _serial = serial();
    containers::with_libsql_server(|endpoint: String| {
        let proxy = TlsTerminatingProxy::start(port_of(&endpoint));
        install_process_authorities(proxy.ca_pem().as_bytes()).expect("authority");
        let profile = profile();

        let before = own_listening_tcp_sockets();
        let connection = containers::retry_db_operation(Duration::from_secs(60), || {
            TursoDriver::new().connect_with_transport(
                &profile,
                None,
                None,
                dialer_for(proxy.port()),
            )
        })?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE IF NOT EXISTS hop_check (id INTEGER PRIMARY KEY, label TEXT, payload BLOB)",
        ))?;
        connection.execute(&QueryRequest::new(
            "INSERT OR REPLACE INTO hop_check VALUES (9007199254740993, 'through the hop', x'0102')",
        ))?;
        let rows = connection.execute(&QueryRequest::new(
            "SELECT id, label, payload FROM hop_check",
        ))?;
        let unchanged = own_listening_tcp_sockets() == before;

        assert_eq!(
            rows.rows[0],
            vec![
                Value::Int(9_007_199_254_740_993),
                Value::Text("through the hop".into()),
                Value::Bytes(vec![1, 2]),
            ]
        );
        assert!(!proxy.targets().is_empty());
        assert!(
            proxy
                .targets()
                .iter()
                .all(|target| *target == format!("{SERVICE_HOST}:443")),
            "{:?}",
            proxy.targets()
        );
        assert!(unchanged, "the hop binds no port in this process");
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn turso_refuses_a_certificate_it_cannot_verify_through_the_hop() -> Result<(), DbError> {
    let _serial = serial();
    containers::with_libsql_server(|endpoint: String| {
        // Nobody trusts this proxy's authority: not installed, not added.
        let proxy = TlsTerminatingProxy::start_untrusted(port_of(&endpoint));

        let error = TursoDriver::new()
            .connect_with_transport(&profile(), None, None, dialer_for(proxy.port()))
            .err()
            .expect("the proxy's throwaway authority is not a root the driver trusts");

        assert!(
            error.to_string().to_lowercase().contains("certificate"),
            "{error}"
        );
        assert_eq!(
            proxy.targets().first(),
            Some(&format!("{SERVICE_HOST}:443"))
        );
        Ok(())
    })
}
