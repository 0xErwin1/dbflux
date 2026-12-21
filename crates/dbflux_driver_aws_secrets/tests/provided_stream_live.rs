//! AWS Secrets Manager over a provided stream against a real server
//! (LocalStack): the calls travel through an HTTP CONNECT proxy, TLS is
//! verified against the host name in the endpoint, and the process binds no
//! port for the hop (C1', C6).
//!
//! LocalStack here speaks plain http, so the test's proxy terminates TLS for
//! the host the client asked for (a certificate for `vault.example.com`
//! signed by a throwaway authority) and forwards the decrypted bytes to the
//! container.
//!
//! Run with `cargo test -p dbflux_driver_aws_secrets --test provided_stream_live -- --ignored`;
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

use aws_sdk_secretsmanager::config::{Builder as ConfigBuilder, Credentials};
use dbflux_aws::egress::AwsEgress;
use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, ProxyKind, ProxyProfile,
    own_listening_tcp_sockets,
};
use dbflux_driver_aws_secrets::{AwsSecretsDriver, SECRETS_MANAGER_ID};
use dbflux_egress_http::install_process_authorities;
use dbflux_egress_http::testing::TlsTerminatingProxy;
use dbflux_proxy::dial::ProxyDialer;
use dbflux_test_support::containers;

const SERVICE_HOST: &str = "vault.example.com";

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
fn the_service_calls_run_through_a_proxy_over_verified_tls() -> Result<(), DbError> {
    let _serial = serial();
    containers::with_localstack_secrets_endpoint(|endpoint| {
        let proxy = TlsTerminatingProxy::start(port_of(&endpoint));
        let egress = AwsEgress::through(dialer_for(proxy.port()))
            .with_authority_pem(proxy.ca_pem().as_bytes());
        let runtime = tokio::runtime::Runtime::new().expect("runtime");

        let before = own_listening_tcp_sockets();
        let listed = runtime.block_on(async {
            let sdk = egress.load_sdk_config("us-east-1", None).await?;
            let config = ConfigBuilder::from(&sdk)
                .credentials_provider(Credentials::new("test", "test", None, None, "live"))
                .endpoint_url(format!("https://{SERVICE_HOST}"))
                .build();
            aws_sdk_secretsmanager::Client::from_conf(config)
                .list_secrets()
                .send()
                .await
                .map_err(|error| DbError::connection_failed(format!("{error:?}")))
        })?;
        let after = own_listening_tcp_sockets();

        assert!(listed.secret_list().is_empty());
        assert_eq!(proxy.targets(), vec![format!("{SERVICE_HOST}:443")]);
        assert_eq!(before, after, "the hop binds no port in this process");
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn the_driver_refuses_a_certificate_it_cannot_verify_through_the_hop() -> Result<(), DbError> {
    let _serial = serial();
    containers::with_localstack_secrets_endpoint(|endpoint| {
        // Nobody trusts this proxy's authority: not installed, not added.
        let proxy = TlsTerminatingProxy::start_untrusted(port_of(&endpoint));
        let profile = ConnectionProfile::new(
            "live-vault-stream",
            DbConfig::AwsSecrets {
                region: "us-east-1".to_string(),
                profile: None,
                access_key_id: Some("test".to_string()),
                endpoint: Some(format!("https://{SERVICE_HOST}")),
            },
        );
        let key = SecretString::from("test".to_string());

        let error = AwsSecretsDriver::new()
            .connect_with_transport(&profile, Some(&key), None, dialer_for(proxy.port()))
            .err()
            .expect("the proxy's throwaway authority is not a root the driver trusts");

        assert!(
            error.to_string().to_lowercase().contains("certificate"),
            "{error}"
        );
        assert_eq!(
            proxy.targets().first(),
            Some(&format!("{SERVICE_HOST}:443")),
            "the driver asked the hop for the endpoint's own host"
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn the_driver_lists_secrets_through_the_hop_verified_against_the_configured_authority()
-> Result<(), DbError> {
    let _serial = serial();
    containers::with_localstack_secrets_endpoint(|endpoint| {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");

        // Seed a value straight into the container, not through the hop.
        let sdk = runtime.block_on(
            aws_config::defaults(aws_config::BehaviorVersion::latest())
                .region(aws_config::Region::new("us-east-1"))
                .load(),
        );
        let seeder = aws_sdk_secretsmanager::Client::from_conf(
            ConfigBuilder::from(&sdk)
                .endpoint_url(endpoint.clone())
                .credentials_provider(Credentials::new("test", "test", None, None, "live"))
                .build(),
        );
        containers::retry_db_operation(Duration::from_secs(60), || {
            runtime
                .block_on(
                    seeder
                        .create_secret()
                        .name("provided-stream/entry")
                        .secret_string("kept")
                        .send(),
                )
                .map(|_| ())
                .map_err(|error| DbError::query_failed(format!("{error:?}")))
        })?;

        let proxy = TlsTerminatingProxy::start(port_of(&endpoint));
        install_process_authorities(proxy.ca_pem().as_bytes()).expect("the authority installs");
        let profile = ConnectionProfile::new(
            "live-vault-stream",
            DbConfig::AwsSecrets {
                region: "us-east-1".to_string(),
                profile: None,
                access_key_id: Some("test".to_string()),
                endpoint: Some(format!("https://{SERVICE_HOST}")),
            },
        );
        let key = SecretString::from("test".to_string());

        let before = own_listening_tcp_sockets();
        let connection = AwsSecretsDriver::new().connect_with_transport(
            &profile,
            Some(&key),
            None,
            dialer_for(proxy.port()),
        )?;
        let page = connection
            .secret_store(SECRETS_MANAGER_ID)
            .expect("the Secrets Manager store")
            .list(&dbflux_core::SecretListRequest::default())?;
        let after = own_listening_tcp_sockets();

        assert!(
            page.entries
                .iter()
                .any(|entry| entry.name == "provided-stream/entry"),
            "the entry seeded in the container is listed through the hop"
        );
        assert!(
            proxy
                .targets()
                .iter()
                .all(|target| target == &format!("{SERVICE_HOST}:443")),
            "{:?}",
            proxy.targets()
        );
        assert_eq!(before, after, "the hop binds no port in this process");
        Ok(())
    })
}
