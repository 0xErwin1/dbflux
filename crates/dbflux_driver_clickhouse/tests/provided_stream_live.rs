//! ClickHouse over a provided stream against a real server: the whole session
//! travels through an HTTP CONNECT proxy, TLS is verified against the host name
//! in the URL, and the process binds no port for the hop (C1', C6).
//!
//! The ClickHouse container speaks plain http, so the test's proxy terminates TLS
//! for the host the client asked for (a certificate for `clickhouse.example.com` signed by a
//! throwaway authority) and forwards the decrypted bytes to the container. The
//! driver trusts that authority the way a daemon trusts its `egress_ca_file`:
//! through `install_process_authorities`.
//!
//! Run with `cargo test -p dbflux_driver_clickhouse --test provided_stream_live -- --ignored --test-threads=1`;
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

use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, ProxyKind, ProxyProfile, QueryRequest,
    own_listening_tcp_sockets,
};
use dbflux_driver_clickhouse::ClickHouseDriver;
use dbflux_egress_http::install_process_authorities;
use dbflux_egress_http::testing::TlsTerminatingProxy;
use dbflux_proxy::dial::ProxyDialer;
use dbflux_test_support::containers;
use dbflux_test_support::containers::ClickHouseConfig;

const SERVICE_HOST: &str = "clickhouse.example.com";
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

fn profile(config: &ClickHouseConfig) -> ConnectionProfile {
    ConnectionProfile::new(
        "live-clickhouse-stream",
        DbConfig::ClickHouse {
            url: service_url(),
            user: config.user.clone(),
            database: config.database.clone(),
            request_timeout_seconds: Some(30),
        },
    )
}

#[test]
#[ignore = "requires Docker daemon"]
fn clickhouse_runs_a_session_through_a_proxy_over_verified_tls() -> Result<(), DbError> {
    let _serial = serial();
    containers::with_clickhouse(|config: ClickHouseConfig| {
        let proxy = TlsTerminatingProxy::start(port_of(&config.endpoint));
        install_process_authorities(proxy.ca_pem().as_bytes()).expect("authority");
        let profile = profile(&config);
        let password = SecretString::from(config.password.clone());

        let before = own_listening_tcp_sockets();
        let connection = containers::retry_db_operation(Duration::from_secs(60), || {
            let connection = ClickHouseDriver::new().connect_with_transport(
                &profile,
                Some(&password),
                None,
                dialer_for(proxy.port()),
            )?;
            connection.ping()?;
            Ok::<_, DbError>(connection)
        })?;
        let rows = connection.execute(&QueryRequest::new("SELECT 1 + 1 AS two"))?;
        let after = os_listening_check(before);

        assert_eq!(rows.rows.len(), 1);
        assert!(!proxy.targets().is_empty());
        assert!(
            proxy
                .targets()
                .iter()
                .all(|target| *target == format!("{SERVICE_HOST}:{SERVICE_PORT}")),
            "{:?}",
            proxy.targets()
        );
        assert!(after, "the hop binds no port in this process");
        Ok(())
    })
}

fn os_listening_check(before: std::collections::BTreeSet<(u16, u64)>) -> bool {
    own_listening_tcp_sockets() == before
}

#[test]
#[ignore = "requires Docker daemon"]
fn clickhouse_refuses_a_certificate_it_cannot_verify_through_the_hop() -> Result<(), DbError> {
    let _serial = serial();
    containers::with_clickhouse(|config: ClickHouseConfig| {
        // Nobody trusts this proxy's authority: not installed, not added.
        let proxy = TlsTerminatingProxy::start_untrusted(port_of(&config.endpoint));
        let profile = profile(&config);
        let password = SecretString::from(config.password.clone());

        let error = ClickHouseDriver::new()
            .connect_with_transport(&profile, Some(&password), None, dialer_for(proxy.port()))
            .err()
            .expect("the proxy's throwaway authority is not a root the driver trusts");

        assert!(
            error.to_string().to_lowercase().contains("certificate"),
            "{error}"
        );
        assert_eq!(
            proxy.targets().first(),
            Some(&format!("{SERVICE_HOST}:{SERVICE_PORT}"))
        );
        Ok(())
    })
}
