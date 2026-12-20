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

use aws_sdk_secretsmanager::config::{Builder as ConfigBuilder, Credentials};
use dbflux_aws::egress::AwsEgress;
use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, ProxyKind, ProxyProfile,
    own_listening_tcp_sockets,
};
use dbflux_driver_aws_secrets::AwsSecretsDriver;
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
fn the_driver_connects_through_the_hop_and_refuses_a_certificate_it_cannot_verify()
-> Result<(), DbError> {
    let _serial = serial();
    containers::with_localstack_secrets_endpoint(|endpoint| {
        let proxy = TlsTerminatingProxy::start(port_of(&endpoint));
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
