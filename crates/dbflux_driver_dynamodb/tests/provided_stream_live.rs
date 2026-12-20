//! DynamoDB over a provided stream against a real server: the calls travel
//! through an HTTP CONNECT proxy, TLS is verified against the real AWS host
//! name, and the process binds no port for the hop (C1', C6).
//!
//! DynamoDB Local speaks plain http, so the test's proxy terminates TLS for the
//! host the client asked for (a certificate for `dynamodb.us-east-1.amazonaws.com`
//! signed by a throwaway authority) and forwards the decrypted bytes to the
//! container.
//!
//! Run with `cargo test -p dbflux_driver_dynamodb --test provided_stream_live -- --ignored`;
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

use aws_sdk_dynamodb::config::{Builder as ConfigBuilder, Credentials};
use dbflux_aws::egress::AwsEgress;
use dbflux_core::{DbError, ProxyKind, ProxyProfile, own_listening_tcp_sockets};
use dbflux_egress_http::testing::TlsTerminatingProxy;
use dbflux_proxy::dial::ProxyDialer;
use dbflux_test_support::containers;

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

#[test]
#[ignore = "requires Docker daemon"]
fn dynamodb_calls_run_through_a_proxy_over_verified_tls() -> Result<(), DbError> {
    let _serial = serial();
    containers::with_dynamodb_endpoint(|endpoint| {
        let proxy = TlsTerminatingProxy::start(port_of(&endpoint));
        let egress = AwsEgress::through(dialer_for(proxy.port()))
            .with_authority_pem(proxy.ca_pem().as_bytes());
        let runtime = tokio::runtime::Runtime::new().expect("runtime");

        let before = own_listening_tcp_sockets();
        // The container prints its readiness line before its port answers, so
        // the first calls may be reset; the other live suites retry the same way.
        let tables = containers::retry_db_operation(Duration::from_secs(30), || {
            runtime.block_on(async {
                let sdk = egress.load_sdk_config("us-east-1", None).await?;
                let config = ConfigBuilder::from(&sdk)
                    .credentials_provider(Credentials::new("test", "test", None, None, "live"))
                    .build();
                aws_sdk_dynamodb::Client::from_conf(config)
                    .list_tables()
                    .send()
                    .await
                    .map_err(|error| DbError::connection_failed(format!("{error:?}")))
            })
        })?;
        let after = own_listening_tcp_sockets();

        assert!(tables.table_names().is_empty());
        // A retry after the container's first reset opens another connection.
        let targets = proxy.targets();
        assert!(
            !targets.is_empty()
                && targets
                    .iter()
                    .all(|target| target == "dynamodb.us-east-1.amazonaws.com:443"),
            "the proxy is asked for the real service host, not for the container's endpoint: {targets:?}"
        );
        assert_eq!(before, after, "the hop binds no port in this process");
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn a_certificate_the_client_does_not_trust_is_refused_through_the_hop() -> Result<(), DbError> {
    let _serial = serial();
    containers::with_dynamodb_endpoint(|endpoint| {
        let proxy = TlsTerminatingProxy::start(port_of(&endpoint));
        // No authority is added: the proxy's throwaway one must not verify.
        let egress = AwsEgress::through(dialer_for(proxy.port()));
        let runtime = tokio::runtime::Runtime::new().expect("runtime");

        let outcome = runtime.block_on(async {
            let sdk = egress.load_sdk_config("us-east-1", None).await?;
            let config = ConfigBuilder::from(&sdk)
                .credentials_provider(Credentials::new("test", "test", None, None, "live"))
                .build();
            Ok::<_, DbError>(
                aws_sdk_dynamodb::Client::from_conf(config)
                    .list_tables()
                    .send()
                    .await,
            )
        })?;

        let error = outcome.expect_err("an unverifiable server must not answer");
        assert!(
            format!("{error:?}").to_lowercase().contains("certificate"),
            "{error:?}"
        );
        Ok(())
    })
}
