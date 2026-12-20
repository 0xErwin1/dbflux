//! Presto over a provided stream against a real server: the whole session
//! travels through an HTTP CONNECT proxy, TLS is verified against the host name
//! in the URL, and the process binds no port for the hop (C1', C6).
//!
//! The Presto container speaks plain http, so the test's proxy terminates TLS
//! for the host the client asked for (a certificate for `presto.example.com` signed by a
//! throwaway authority) and forwards the decrypted bytes to the container. The
//! driver trusts that authority the way a daemon trusts its `egress_ca_file`:
//! through `install_process_authorities`.
//!
//! Run with `cargo test -p dbflux_driver_presto --test provided_stream_live -- --ignored --test-threads=1`;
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
use dbflux_driver_presto::PrestoDriver;
use dbflux_egress_http::install_process_authorities;
use dbflux_egress_http::testing::TlsTerminatingProxy;
use dbflux_proxy::dial::ProxyDialer;
use dbflux_test_support::containers;
use dbflux_test_support::containers::PrestoConfig;

const SERVICE_HOST: &str = "presto.example.com";
const SERVICE_PORT: u16 = 8443;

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

fn service_url() -> String {
    format!("https://{SERVICE_HOST}:{SERVICE_PORT}")
}

fn profile(user: &str) -> ConnectionProfile {
    ConnectionProfile::new(
        "live-presto-stream",
        DbConfig::Presto {
            url: service_url(),
            user: user.to_string(),
            catalog: None,
            schema: None,
            request_timeout_seconds: Some(60),
        },
    )
}

#[test]
#[ignore = "requires Docker daemon"]
fn presto_runs_a_session_through_a_proxy_over_verified_tls() -> Result<(), DbError> {
    let _serial = serial();
    containers::with_presto(|config: PrestoConfig| {
        let proxy = TlsTerminatingProxy::start(port_of(&config.endpoint));
        install_process_authorities(proxy.ca_pem().as_bytes()).expect("authority");
        let profile = profile(&config.user);

        let before = own_listening_tcp_sockets();
        let connection = containers::retry_db_operation(Duration::from_secs(60), || {
            let connection = PrestoDriver::new().connect_with_transport(
                &profile,
                None,
                None,
                dialer_for(proxy.port()),
            )?;
            connection.ping()?;
            Ok::<_, DbError>(connection)
        })?;
        let catalogs = connection.execute(&QueryRequest::new("SHOW CATALOGS"))?;
        let rows = connection.execute(&QueryRequest::new("SELECT 1"))?;
        let after = own_listening_tcp_sockets();

        let names: Vec<&Value> = catalogs.rows.iter().filter_map(|row| row.first()).collect();
        assert!(
            names.contains(&&Value::Text("tpch".to_string())),
            "{names:?}"
        );
        assert_eq!(rows.rows.len(), 1);
        let targets = proxy.targets();
        assert!(!targets.is_empty());
        assert!(
            targets
                .iter()
                .all(|target| *target == format!("{SERVICE_HOST}:{SERVICE_PORT}")),
            "every stream asked the hop for the URL's own host and port: {targets:?}"
        );
        assert_eq!(before, after, "the hop binds no port in this process");
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn presto_cancel_travels_the_hop() -> Result<(), DbError> {
    let _serial = serial();
    containers::with_presto(|config: PrestoConfig| {
        let proxy = TlsTerminatingProxy::start(port_of(&config.endpoint));
        install_process_authorities(proxy.ca_pem().as_bytes()).expect("authority");
        let profile = profile(&config.user);
        let connection = containers::retry_db_operation(Duration::from_secs(60), || {
            let connection = PrestoDriver::new().connect_with_transport(
                &profile,
                None,
                None,
                dialer_for(proxy.port()),
            )?;
            connection.ping()?;
            Ok::<_, DbError>(connection)
        })?;
        let handle = connection.cancel_handle();
        let canceller = std::thread::spawn({
            let handle = handle.clone();
            move || {
                std::thread::sleep(Duration::from_secs(3));
                handle.cancel()
            }
        });

        let outcome = connection.execute(&QueryRequest::new(
            "SELECT count(*) FROM tpch.sf100.lineitem",
        ));

        canceller.join().expect("cancel thread panicked")?;
        assert!(
            matches!(outcome, Err(DbError::Cancelled)),
            "expected Cancelled, got {outcome:?}"
        );
        assert!(
            proxy.targets().len() >= 2,
            "the cancel opened its own stream through the hop: {:?}",
            proxy.targets()
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn presto_refuses_a_certificate_it_cannot_verify_through_the_hop() -> Result<(), DbError> {
    let _serial = serial();
    containers::with_presto(|config: PrestoConfig| {
        // Nobody trusts this proxy's authority: not installed, not added.
        let proxy = TlsTerminatingProxy::start_untrusted(port_of(&config.endpoint));
        let profile = profile(&config.user);

        let error = PrestoDriver::new()
            .connect_with_transport(&profile, None, None, dialer_for(proxy.port()))
            .err()
            .expect("the proxy's throwaway authority is not a root the driver trusts");

        assert!(
            error.to_string().to_lowercase().contains("certificate"),
            "{error}"
        );
        assert_eq!(
            proxy.targets().first(),
            Some(&format!("{SERVICE_HOST}:{SERVICE_PORT}")),
            "the driver asked the hop for the URL's own host"
        );
        Ok(())
    })
}
