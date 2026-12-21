//! DynamoDB over a provided stream against a real server: the calls travel
//! through an HTTP CONNECT proxy, TLS is verified against the real AWS host
//! name, and the process binds no port for the hop (C1', C6).
//!
//! DynamoDB Local speaks plain http, so the test's proxy terminates TLS for the
//! host the client asked for (a certificate for `dynamodb.us-east-1.amazonaws.com`
//! signed by a throwaway authority) and forwards the decrypted bytes to the
//! container. The driver trusts that authority the way a daemon trusts its
//! `egress_ca_file`: through `install_process_authorities`.
//!
//! Run with
//! `cargo test -p dbflux_driver_dynamodb --test provided_stream_live -- --ignored --test-threads=1`;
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
use aws_sdk_dynamodb::types::{
    AttributeDefinition, BillingMode, KeySchemaElement, KeyType, ScalarAttributeType,
};
use dbflux_aws::egress::AwsEgress;
use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, ProxyKind, ProxyProfile,
    own_listening_tcp_sockets,
};
use dbflux_driver_dynamodb::DynamoDriver;
use dbflux_egress_http::install_process_authorities;
use dbflux_egress_http::testing::TlsTerminatingProxy;
use dbflux_proxy::dial::ProxyDialer;
use dbflux_test_support::containers;

const SERVICE_HOST: &str = "dynamodb.us-east-1.amazonaws.com:443";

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

fn test_credentials() -> Credentials {
    Credentials::new("test", "test", None, None, "live")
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
                    .credentials_provider(test_credentials())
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
            !targets.is_empty() && targets.iter().all(|target| target == SERVICE_HOST),
            "the proxy is asked for the real service host, not for the container's endpoint: {targets:?}"
        );
        assert_eq!(before, after, "the hop binds no port in this process");
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn the_driver_lists_tables_through_the_hop_verified_against_the_configured_authority()
-> Result<(), DbError> {
    let _serial = serial();
    ensure_credentials();
    containers::with_dynamodb_endpoint(|endpoint| {
        let table = "dbflux_provided_stream_table";
        let runtime = tokio::runtime::Runtime::new().expect("runtime");

        // Seed the table straight into the container, not through the hop.
        let seeder = {
            let sdk = runtime.block_on(
                aws_config::defaults(aws_config::BehaviorVersion::latest())
                    .region(aws_config::Region::new("us-east-1"))
                    .load(),
            );
            aws_sdk_dynamodb::Client::from_conf(
                ConfigBuilder::from(&sdk)
                    .endpoint_url(endpoint.clone())
                    .credentials_provider(test_credentials())
                    .build(),
            )
        };
        containers::retry_db_operation(Duration::from_secs(30), || {
            runtime
                .block_on(
                    seeder
                        .create_table()
                        .table_name(table)
                        .attribute_definitions(
                            AttributeDefinition::builder()
                                .attribute_name("pk")
                                .attribute_type(ScalarAttributeType::S)
                                .build()
                                .map_err(|error| DbError::query_failed(error.to_string()))?,
                        )
                        .key_schema(
                            KeySchemaElement::builder()
                                .attribute_name("pk")
                                .key_type(KeyType::Hash)
                                .build()
                                .map_err(|error| DbError::query_failed(error.to_string()))?,
                        )
                        .billing_mode(BillingMode::PayPerRequest)
                        .send(),
                )
                .map(|_| ())
                .map_err(|error| DbError::query_failed(format!("{error:?}")))
        })?;

        let proxy = TlsTerminatingProxy::start(port_of(&endpoint));
        install_process_authorities(proxy.ca_pem().as_bytes()).expect("the authority installs");
        let profile = ConnectionProfile::new(
            "live-dynamodb-stream",
            DbConfig::DynamoDB {
                region: "us-east-1".to_string(),
                profile: None,
                endpoint: None,
                table: None,
            },
        );

        let before = own_listening_tcp_sockets();
        let connection = DynamoDriver::new().connect_with_transport(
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
                .any(|collection| collection.name == table),
            "the table seeded in the container is listed through the hop: {:?}",
            document.collections
        );
        assert!(
            proxy.targets().iter().all(|target| target == SERVICE_HOST),
            "{:?}",
            proxy.targets()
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
        // The proxy's authority is nobody's: not installed, not added.
        let proxy = TlsTerminatingProxy::start_untrusted(port_of(&endpoint));
        let egress = AwsEgress::through(dialer_for(proxy.port()));
        let runtime = tokio::runtime::Runtime::new().expect("runtime");

        let outcome = runtime.block_on(async {
            let sdk = egress.load_sdk_config("us-east-1", None).await?;
            let config = ConfigBuilder::from(&sdk)
                .credentials_provider(test_credentials())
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
