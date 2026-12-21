//! PostgreSQL through a real TLS forward proxy (squid with `https_port`),
//! with verified TLS to the proxy and verified TLS to the database inside the
//! tunnel, and a cancel that opens its own TLS session to the proxy.
//!
//! Both containers use certificates generated here at run time. The proxy runs
//! on the host network so it reaches the database's published port; the target
//! name `db.internal` resolves only inside the proxy container, so the client
//! can only reach the database by asking the proxy for that name.
//!
//! Run with `cargo test -p dbflux_proxy --test https_proxy_live -- --ignored`;
//! it needs a Docker or Podman daemon and the `ubuntu/squid` image.

#![cfg(unix)]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::result_large_err,
    clippy::unwrap_in_result
)]

use std::net::{IpAddr, Ipv4Addr, TcpListener};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, ProxyKind, ProxyProfile, QueryRequest, Value,
};
use dbflux_driver_postgres::PostgresDriver;
use dbflux_proxy::dial::ProxyDialer;
use dbflux_test_support::containers;
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use testcontainers::core::{ContainerPort, Host, WaitFor};
use testcontainers::runners::SyncRunner;
use testcontainers::{GenericImage, ImageExt};

const SQUID_IMAGE: (&str, &str) = ("docker.io/ubuntu/squid", "latest");

struct Pki {
    ca_pem: String,
    leaf_pem: String,
    leaf_private_pem: String,
}

/// A throwaway CA and one leaf certificate for `host`.
fn pki(host: &str) -> Pki {
    let mut ca_params = CertificateParams::new(Vec::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    ca_params
        .distinguished_name
        .push(DnType::CommonName, format!("{host} test CA"));
    let ca_key = KeyPair::generate().unwrap();
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);
    let leaf_key = KeyPair::generate().unwrap();
    let leaf = CertificateParams::new(vec![host.to_string()])
        .unwrap()
        .signed_by(&leaf_key, &issuer)
        .unwrap();
    Pki {
        ca_pem: ca.pem(),
        leaf_pem: leaf.pem(),
        leaf_private_pem: leaf_key.serialize_pem(),
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn postgres_profile(port: u16, root_certificate: &std::path::Path) -> ConnectionProfile {
    ConnectionProfile::new(
        "live-postgres-https-proxy",
        DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: "db.internal".to_string(),
            port,
            user: "postgres".to_string(),
            database: "postgres".to_string(),
            ssl_mode: Some("verify-full".to_string()),
            ssl_root_cert_path: Some(root_certificate.display().to_string()),
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    )
}

fn proxy_profile(port: u16) -> ProxyProfile {
    let mut proxy = ProxyProfile::new("squid", ProxyKind::Https);
    proxy.host = "localhost".to_string();
    proxy.port = port;
    proxy
}

#[test]
#[ignore = "requires Docker daemon"]
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn postgres_runs_and_cancels_through_a_verified_https_proxy() -> Result<(), DbError> {
    let database_pki = pki("db.internal");
    let proxy_pki = pki("localhost");
    let scratch = tempfile::tempdir().unwrap();
    let database_ca = scratch.path().join("database-ca.pem");
    std::fs::write(&database_ca, &database_pki.ca_pem).unwrap();
    let stranger_ca = scratch.path().join("stranger-ca.pem");
    std::fs::write(&stranger_ca, pki("db.internal").ca_pem).unwrap();

    // The identity files are written inside the container from environment
    // variables, so nothing is mounted from the host.
    let database_start = "d=/var/lib/postgresql; \
        printf '%s\\n' \"$SERVER_CERT\" > $d/server.crt; \
        printf '%s\\n' \"$SERVER_PRIVATE\" > $d/server.material; \
        chown postgres:postgres $d/server.crt $d/server.material; \
        chmod 600 $d/server.material; \
        exec docker-entrypoint.sh postgres -c ssl=on \
        -c ssl_cert_file=$d/server.crt -c ssl_key_file=$d/server.material";
    let database = GenericImage::new("mirror.gcr.io/library/postgres", "16")
        .with_exposed_port(ContainerPort::Tcp(5432))
        .with_wait_for(WaitFor::message_on_stdout(
            "database system is ready to accept connections",
        ))
        .with_entrypoint("sh")
        .with_cmd(["-c", database_start])
        .with_env_var("POSTGRES_USER", "postgres")
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .with_env_var("POSTGRES_DB", "postgres")
        .with_env_var("SERVER_CERT", &database_pki.leaf_pem)
        .with_env_var("SERVER_PRIVATE", &database_pki.leaf_private_pem)
        .start()
        .expect("start the TLS PostgreSQL container");
    let database_port = database
        .get_host_port_ipv4(5432)
        .expect("the database's host port");

    let proxy_port = free_port();
    let squid_conf = format!(
        "https_port 127.0.0.1:{proxy_port} tls-cert=/etc/squid/proxy-tls.bundle \
         tls-key=/etc/squid/proxy-tls.bundle\n\
         http_access allow all\n\
         access_log none\n\
         cache deny all\n\
         pid_filename /tmp/squid.pid\n"
    );
    let squid_start = "printf '%s\\n%s\\n' \"$PROXY_CERT\" \"$PROXY_PRIVATE\" \
        > /etc/squid/proxy-tls.bundle; \
        printf '%s\\n' \"$SQUID_CONF\" > /etc/squid/test.conf; \
        chmod 644 /etc/squid/proxy-tls.bundle /etc/squid/test.conf; \
        exec squid -N -f /etc/squid/test.conf";
    let _proxy = GenericImage::new(SQUID_IMAGE.0, SQUID_IMAGE.1)
        .with_entrypoint("sh")
        .with_cmd(["-c", squid_start])
        .with_host_config_modifier(|host_config| {
            host_config.network_mode = Some("host".to_string());
        })
        .with_host("db.internal", Host::Addr(IpAddr::V4(Ipv4Addr::LOCALHOST)))
        .with_env_var("PROXY_CERT", &proxy_pki.leaf_pem)
        .with_env_var("PROXY_PRIVATE", &proxy_pki.leaf_private_pem)
        .with_env_var("SQUID_CONF", &squid_conf)
        .start()
        .expect("start the squid container");

    let profile = postgres_profile(database_port, &database_ca);
    let password = SecretString::from("postgres".to_string());
    let driver = PostgresDriver::new();

    // A proxy certificate the public roots do not vouch for is refused, and
    // nothing reaches the database.
    let untrusting = Arc::new(ProxyDialer::from_profile(&proxy_profile(proxy_port), None)?);
    let refused = containers::retry_db_operation(Duration::from_secs(30), || {
        match driver.connect_with_transport(&profile, Some(&password), None, untrusting.clone()) {
            Err(error) if error.to_string().contains("certificate") => Ok(error),
            Err(error) => Err(error),
            Ok(_) => panic!("an unverified proxy certificate was accepted"),
        }
    })?;
    assert!(refused.to_string().contains("certificate"), "{refused}");

    let dialer = Arc::new(
        ProxyDialer::from_profile(&proxy_profile(proxy_port), None)?
            .with_extra_root_certificates_pem(proxy_pki.ca_pem.as_bytes())?,
    );

    // The database's own TLS is verified inside the tunnel: another CA's
    // root refuses the session.
    let stranger_profile = postgres_profile(database_port, &stranger_ca);
    let wrong_root = containers::retry_db_operation(Duration::from_secs(30), || {
        match driver.connect_with_transport(
            &stranger_profile,
            Some(&password),
            None,
            dialer.clone(),
        ) {
            Err(error) if error.to_string().contains("certificate") => Ok(error),
            Err(error) => Err(error),
            Ok(_) => panic!("a database certificate from another authority was accepted"),
        }
    })?;
    assert!(
        wrong_root.to_string().contains("certificate"),
        "{wrong_root}"
    );

    let connection =
        containers::retry_db_operation(Duration::from_secs(30), || -> Result<_, DbError> {
            let connection =
                driver.connect_with_transport(&profile, Some(&password), None, dialer.clone())?;
            connection.ping()?;
            Ok(connection)
        })?;

    let result = connection.execute(&QueryRequest::new(
        "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()",
    ))?;
    assert_eq!(
        result.rows.first().and_then(|row| row.first()),
        Some(&Value::Bool(true)),
        "the session to the database is TLS inside the tunnel: {:?}",
        result.rows
    );

    let handle = connection.cancel_handle();
    let started = Instant::now();
    thread::scope(|scope| {
        let running = scope.spawn(|| connection.execute(&QueryRequest::new("SELECT pg_sleep(30)")));
        thread::sleep(Duration::from_secs(1));
        handle
            .cancel()
            .expect("the cancel goes through its own TLS session to the proxy");
        assert!(
            running.join().unwrap().is_err(),
            "the statement is cancelled"
        );
    });
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "the sleep was cancelled, not waited out"
    );
    Ok(())
}
