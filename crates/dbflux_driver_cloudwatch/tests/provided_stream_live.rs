//! CloudWatch Logs over a provided stream against a real server (LocalStack):
//! the calls travel through an HTTP CONNECT proxy, TLS is verified against the
//! host name in the endpoint, and the process binds no port for the hop
//! (C1', C6).
//!
//! LocalStack here speaks plain http, so the test's proxy terminates TLS for
//! the host the client asked for (a certificate for `logs.us-east-1.amazonaws.com`
//! signed by a throwaway authority) and forwards the decrypted bytes to the
//! container.
//!
//! Run with `cargo test -p dbflux_driver_cloudwatch --test provided_stream_live -- --ignored`;
//! it needs a Docker or Podman daemon.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::result_large_err
)]

use std::sync::{Arc, Mutex, MutexGuard};

use aws_sdk_cloudwatchlogs::config::{Builder as ConfigBuilder, Credentials};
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
fn logs_calls_run_through_a_proxy_over_verified_tls() -> Result<(), DbError> {
    let _serial = serial();
    containers::with_localstack_cloudwatch_endpoint(|endpoint| {
        let proxy = TlsTerminatingProxy::start(port_of(&endpoint));
        let egress = AwsEgress::through(dialer_for(proxy.port()))
            .with_authority_pem(proxy.ca_pem().as_bytes());
        let runtime = tokio::runtime::Runtime::new().expect("runtime");

        let before = own_listening_tcp_sockets();
        let groups = runtime.block_on(async {
            let sdk = egress.load_sdk_config("us-east-1", None).await?;
            let config = ConfigBuilder::from(&sdk)
                .credentials_provider(Credentials::new("test", "test", None, None, "live"))
                .build();
            aws_sdk_cloudwatchlogs::Client::from_conf(config)
                .describe_log_groups()
                .send()
                .await
                .map_err(|error| DbError::connection_failed(format!("{error:?}")))
        })?;
        let after = own_listening_tcp_sockets();

        assert!(groups.log_groups().is_empty());
        assert_eq!(
            proxy.targets(),
            vec!["logs.us-east-1.amazonaws.com:443".to_string()],
            "the proxy is asked for the real service host"
        );
        assert_eq!(before, after, "the hop binds no port in this process");
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn a_certificate_the_client_does_not_trust_is_refused_through_the_hop() -> Result<(), DbError> {
    let _serial = serial();
    containers::with_localstack_cloudwatch_endpoint(|endpoint| {
        let proxy = TlsTerminatingProxy::start(port_of(&endpoint));
        let egress = AwsEgress::through(dialer_for(proxy.port()));
        let runtime = tokio::runtime::Runtime::new().expect("runtime");

        let outcome = runtime.block_on(async {
            let sdk = egress.load_sdk_config("us-east-1", None).await?;
            let config = ConfigBuilder::from(&sdk)
                .credentials_provider(Credentials::new("test", "test", None, None, "live"))
                .build();
            Ok::<_, DbError>(
                aws_sdk_cloudwatchlogs::Client::from_conf(config)
                    .describe_log_groups()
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
