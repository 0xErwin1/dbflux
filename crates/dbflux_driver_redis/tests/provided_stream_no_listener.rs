//! Redis through a hop must never bind a local port (C6). The set of
//! listening sockets is process-wide, so this test lives alone in its binary.
#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

#[allow(dead_code)]
#[path = "../src/test_support/mod.rs"]
mod test_support;

use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, FormValues, TransportKind, own_listening_tcp_sockets,
};
use dbflux_driver_redis::RedisDriver;
use dbflux_driver_redis::driver::STRICT_EGRESS_TLS_SETTING;
use test_support::{FakeRedis, LoopbackDialer, Options, REAL_HOST, RootFile};

fn verified_profile(root: &RootFile) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "transport",
        DbConfig::Redis {
            use_uri: false,
            uri: None,
            host: REAL_HOST.to_string(),
            port: 6379,
            user: None,
            database: None,
            tls: false,
            ssl_mode: Some("verify".to_string()),
            ssl_root_cert_path: Some(root.path().to_string()),
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
            topology: None,
            sentinel_master_name: None,
            additional_nodes: None,
        },
    );
    profile.connection_settings = Some(FormValues::from([(
        STRICT_EGRESS_TLS_SETTING.to_string(),
        "true".to_string(),
    )]));
    profile
}

#[test]
fn connecting_through_a_stream_binds_no_listening_socket() {
    let server = FakeRedis::start(Options::tls());
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let profile = verified_profile(&root);
    let before = own_listening_tcp_sockets();

    let connection = RedisDriver::new()
        .connect_with_transport(&profile, None, None, dialer.clone())
        .expect("connects");

    assert_eq!(
        own_listening_tcp_sockets(),
        before,
        "the daemon path opens no local listener"
    );
    drop(connection);
}
