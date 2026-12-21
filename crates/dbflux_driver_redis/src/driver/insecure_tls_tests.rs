//! The desktop's `ssl_mode = on` and `rediss://…#insecure`: TLS that trusts
//! any certificate. The redis crate builds it only with its
//! `tls-rustls-insecure` feature, so these run against a server whose
//! certificate no root vouches for and for a name the client does not use.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use dbflux_core::{ConnectionProfile, DbConfig, DbDriver, QueryRequest};

use crate::RedisDriver;
use crate::test_support::{FakeRedis, Options, install_default_provider};

fn profile(port: u16, ssl_mode: Option<&str>, uri: Option<String>) -> ConnectionProfile {
    ConnectionProfile::new(
        "desktop",
        DbConfig::Redis {
            use_uri: uri.is_some(),
            uri,
            host: "127.0.0.1".to_string(),
            port,
            user: None,
            database: None,
            tls: false,
            ssl_mode: ssl_mode.map(str::to_string),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
            topology: None,
            sentinel_master_name: None,
            additional_nodes: None,
        },
    )
}

#[test]
fn ssl_mode_on_connects_to_a_server_with_an_untrusted_certificate() {
    install_default_provider();
    let server = FakeRedis::start(Options::tls());

    let connection = RedisDriver::new()
        .connect_with_secrets(&profile(server.port, Some("on"), None), None, None)
        .expect("ssl_mode on trusts any certificate");

    connection.ping().expect("the session answers over TLS");
    connection
        .execute(&QueryRequest::new("SET desktop ok"))
        .expect("a command over the insecure session");
    assert!(server.next_session().tls);
}

#[test]
fn the_legacy_tls_flag_connects_the_same_way() {
    install_default_provider();
    let server = FakeRedis::start(Options::tls());
    let mut legacy = profile(server.port, None, None);
    if let DbConfig::Redis { tls, .. } = &mut legacy.config {
        *tls = true;
    }

    RedisDriver::new()
        .connect_with_secrets(&legacy, None, None)
        .expect("the legacy flag means TLS without verification")
        .ping()
        .expect("ping");
}

#[test]
fn an_insecure_rediss_uri_connects_to_a_server_with_an_untrusted_certificate() {
    install_default_provider();
    let server = FakeRedis::start(Options::tls());
    let uri = format!("rediss://127.0.0.1:{}/0#insecure", server.port);

    RedisDriver::new()
        .connect_with_secrets(&profile(server.port, None, Some(uri)), None, None)
        .expect("#insecure trusts any certificate")
        .ping()
        .expect("ping");
}

#[test]
fn verify_mode_still_refuses_the_untrusted_certificate() {
    install_default_provider();
    let server = FakeRedis::start(Options::tls());

    let error = RedisDriver::new()
        .connect_with_secrets(&profile(server.port, Some("verify"), None), None, None)
        .err()
        .expect("verify does not trust an unknown certificate")
        .to_string();

    assert!(!error.is_empty());
    assert!(
        server.names().is_empty(),
        "no command went over the session"
    );
}
