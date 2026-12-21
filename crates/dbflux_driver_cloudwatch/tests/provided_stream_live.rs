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
use std::time::Duration;

use aws_sdk_cloudwatchlogs::config::{Builder as ConfigBuilder, Credentials};
use dbflux_aws::egress::AwsEgress;
use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, ProxyKind, ProxyProfile,
    own_listening_tcp_sockets,
};
use dbflux_driver_cloudwatch::CloudWatchDriver;
use dbflux_egress_http::install_process_authorities;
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

/// The driver resolves credentials through the SDK's default chain, as a
/// daemon does, so the process needs some; the container accepts any.
#[expect(
    unsafe_code,
    reason = "the suite runs with --test-threads=1 and sets the variable before it starts any \
              thread of its own, which is what makes set_var sound"
)]
fn ensure_credentials() {
    if std::env::var_os("AWS_ACCESS_KEY_ID").is_none() {
        // SAFETY: see the reason above.
        unsafe {
            std::env::set_var("AWS_ACCESS_KEY_ID", "test");
            std::env::set_var("AWS_SECRET_ACCESS_KEY", "test");
        }
    }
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
        // The proxy's authority is nobody's: not installed, not added.
        let proxy = TlsTerminatingProxy::start_untrusted(port_of(&endpoint));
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

#[test]
#[ignore = "requires Docker daemon"]
fn the_driver_discovers_log_groups_through_the_hop_verified_against_the_configured_authority()
-> Result<(), DbError> {
    let _serial = serial();
    ensure_credentials();
    containers::with_localstack_cloudwatch_endpoint(|endpoint| {
        let group = "/dbflux/provided-stream";
        let runtime = tokio::runtime::Runtime::new().expect("runtime");

        // Seed a log group straight into the container, not through the hop.
        let sdk = runtime.block_on(
            aws_config::defaults(aws_config::BehaviorVersion::latest())
                .region(aws_config::Region::new("us-east-1"))
                .load(),
        );
        let seeder = aws_sdk_cloudwatchlogs::Client::from_conf(
            ConfigBuilder::from(&sdk)
                .endpoint_url(endpoint.clone())
                .credentials_provider(Credentials::new("test", "test", None, None, "live"))
                .build(),
        );
        containers::retry_db_operation(Duration::from_secs(60), || {
            runtime
                .block_on(seeder.create_log_group().log_group_name(group).send())
                .map(|_| ())
                .map_err(|error| DbError::query_failed(format!("{error:?}")))
        })?;

        let proxy = TlsTerminatingProxy::start(port_of(&endpoint));
        install_process_authorities(proxy.ca_pem().as_bytes()).expect("the authority installs");
        // The profile's endpoint is the service's own DNS name, which the
        // proxy answers; the SDK needs no endpoint override for that.
        let profile = ConnectionProfile::new(
            "live-logs-stream",
            DbConfig::CloudWatchLogs {
                region: "us-east-1".to_string(),
                profile: None,
                endpoint: None,
            },
        );

        let before = own_listening_tcp_sockets();
        let connection = CloudWatchDriver::new().connect_with_transport(
            &profile,
            None,
            None,
            dialer_for(proxy.port()),
        )?;
        let schema = connection.schema()?;
        let after = own_listening_tcp_sockets();

        let document = schema.as_document().expect("a document snapshot");
        assert!(
            document
                .collections
                .iter()
                .any(|collection| collection.name == group),
            "the log group seeded in the container is discovered through the hop: {:?}",
            document.collections
        );
        let targets = proxy.targets();
        assert!(
            !targets.is_empty()
                && targets
                    .iter()
                    .all(|target| target == "logs.us-east-1.amazonaws.com:443"),
            "{targets:?}"
        );
        assert_eq!(before, after, "the hop binds no port in this process");
        Ok(())
    })
}
