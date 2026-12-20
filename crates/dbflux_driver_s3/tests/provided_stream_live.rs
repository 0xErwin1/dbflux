//! S3 over a provided stream against a real server (MinIO): the calls travel
//! through an HTTP CONNECT proxy, TLS is verified against the host name in the
//! endpoint, and the process binds no port for the hop (C1', C6).
//!
//! MinIO here speaks plain http, so the test's proxy terminates TLS for the
//! host the client asked for (a certificate for `minio.example.com` signed by a
//! throwaway authority) and forwards the decrypted bytes to the container. The
//! driver trusts that authority the way a daemon trusts its `egress_ca_file`:
//! through `install_process_authorities`.
//!
//! Run with `cargo test -p dbflux_driver_s3 --test provided_stream_live -- --ignored --test-threads=1`;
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

use aws_sdk_s3::config::{Builder as ConfigBuilder, Credentials};
use dbflux_aws::egress::AwsEgress;
use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, ProxyKind, ProxyProfile,
    own_listening_tcp_sockets,
};
use dbflux_driver_s3::S3Driver;
use dbflux_egress_http::install_process_authorities;
use dbflux_egress_http::testing::TlsTerminatingProxy;
use dbflux_proxy::dial::ProxyDialer;
use dbflux_test_support::containers::{self, MinioConfig};

const SERVICE_HOST: &str = "minio.example.com";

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

fn credentials(minio: &MinioConfig) -> Credentials {
    Credentials::new(
        &minio.access_key_id,
        &minio.secret_access_key,
        None,
        None,
        "live",
    )
}

#[test]
#[ignore = "requires Docker daemon"]
fn s3_calls_run_through_a_proxy_over_verified_tls() -> Result<(), DbError> {
    let _serial = serial();
    containers::with_minio_endpoint(|minio| {
        let proxy = TlsTerminatingProxy::start(port_of(&minio.endpoint));
        let egress = AwsEgress::through(dialer_for(proxy.port()))
            .with_authority_pem(proxy.ca_pem().as_bytes());
        let runtime = tokio::runtime::Runtime::new().expect("runtime");

        let before = own_listening_tcp_sockets();
        let buckets = runtime.block_on(async {
            let sdk = egress.load_sdk_config(&minio.region, None).await?;
            let config = ConfigBuilder::from(&sdk)
                .credentials_provider(credentials(&minio))
                .endpoint_url(format!("https://{SERVICE_HOST}:9000"))
                .force_path_style(true)
                .build();
            aws_sdk_s3::Client::from_conf(config)
                .list_buckets()
                .send()
                .await
                .map_err(|error| DbError::connection_failed(format!("{error:?}")))
        })?;
        let after = own_listening_tcp_sockets();

        assert!(buckets.buckets().is_empty());
        assert_eq!(proxy.targets(), vec![format!("{SERVICE_HOST}:9000")]);
        assert_eq!(before, after, "the hop binds no port in this process");
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn the_driver_refuses_a_certificate_it_cannot_verify_through_the_hop() -> Result<(), DbError> {
    let _serial = serial();
    containers::with_minio_endpoint(|minio| {
        // Nobody trusts this proxy's authority: not installed, not added.
        let proxy = TlsTerminatingProxy::start_untrusted(port_of(&minio.endpoint));
        let profile = ConnectionProfile::new(
            "live-s3-stream",
            DbConfig::S3 {
                region: minio.region.clone(),
                profile: None,
                access_key_id: Some(minio.access_key_id.clone()),
                endpoint: Some(format!("https://{SERVICE_HOST}:9000")),
                path_style: true,
            },
        );
        let secret = SecretString::from(minio.secret_access_key.clone());

        let error = S3Driver::new()
            .connect_with_transport(&profile, Some(&secret), None, dialer_for(proxy.port()))
            .err()
            .expect("the proxy's throwaway authority is not a root the driver trusts");

        assert!(
            error.to_string().to_lowercase().contains("certificate"),
            "{error}"
        );
        assert_eq!(
            proxy.targets().first(),
            Some(&format!("{SERVICE_HOST}:9000")),
            "the driver asked the hop for the endpoint's own host"
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn the_driver_lists_buckets_through_the_hop_verified_against_the_configured_authority()
-> Result<(), DbError> {
    let _serial = serial();
    containers::with_minio_endpoint(|minio| {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");

        // Seed a bucket straight into the container, not through the hop.
        let sdk = runtime.block_on(
            aws_config::defaults(aws_config::BehaviorVersion::latest())
                .region(aws_config::Region::new(minio.region.clone()))
                .load(),
        );
        let seeder = aws_sdk_s3::Client::from_conf(
            ConfigBuilder::from(&sdk)
                .endpoint_url(minio.endpoint.clone())
                .force_path_style(true)
                .credentials_provider(credentials(&minio))
                .build(),
        );
        containers::retry_db_operation(Duration::from_secs(30), || {
            runtime
                .block_on(
                    seeder
                        .create_bucket()
                        .bucket("provided-stream-bucket")
                        .send(),
                )
                .map(|_| ())
                .map_err(|error| DbError::query_failed(format!("{error:?}")))
        })?;

        let proxy = TlsTerminatingProxy::start(port_of(&minio.endpoint));
        install_process_authorities(proxy.ca_pem().as_bytes()).expect("the authority installs");
        let profile = ConnectionProfile::new(
            "live-s3-stream",
            DbConfig::S3 {
                region: minio.region.clone(),
                profile: None,
                access_key_id: Some(minio.access_key_id.clone()),
                endpoint: Some(format!("https://{SERVICE_HOST}:9000")),
                path_style: true,
            },
        );
        let secret = SecretString::from(minio.secret_access_key.clone());

        let before = own_listening_tcp_sockets();
        let connection = S3Driver::new().connect_with_transport(
            &profile,
            Some(&secret),
            None,
            dialer_for(proxy.port()),
        )?;
        let buckets = connection
            .object_store_api()
            .expect("an object store")
            .list_buckets()?;
        let after = own_listening_tcp_sockets();

        assert!(
            buckets
                .iter()
                .any(|bucket| bucket.name == "provided-stream-bucket"),
            "the bucket seeded in the container is listed through the hop"
        );
        assert!(
            proxy
                .targets()
                .iter()
                .all(|target| target == &format!("{SERVICE_HOST}:9000")),
            "{:?}",
            proxy.targets()
        );
        assert_eq!(before, after, "the hop binds no port in this process");
        Ok(())
    })
}
