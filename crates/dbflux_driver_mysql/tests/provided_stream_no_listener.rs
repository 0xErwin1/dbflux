//! MySQL through a hop must never bind a local port (C6). The set of
//! listening sockets is process-wide, so this test lives alone in its binary.
#![cfg(target_os = "linux")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::result_large_err
)]

#[path = "../src/driver/transport/tests/identity.rs"]
mod identity;

#[allow(dead_code)]
#[path = "support/transport_fakes.rs"]
mod fakes;

use dbflux_core::{TransportKind, own_listening_tcp_sockets};
use dbflux_driver_mysql::MysqlDriver;
use identity::{TUNNEL_TEST_CERT_PEM, TUNNEL_TEST_KEY_PEM, TUNNEL_TEST_LEAF_PEM};

use fakes::*;

/// The driver does not export its setting key.
const STRICT_EGRESS_TLS_SETTING: &str = "egress_tls";

#[test]
fn connecting_through_a_stream_binds_no_listening_socket() {
    let server = FakeMysql::start(true);
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::SshTunnel);
    let profile = form_profile(REAL_HOST, "VERIFY_IDENTITY", Some(root.path()), true);
    let before = own_listening_tcp_sockets();

    let connection = connect(&profile, &dialer).expect("connects");

    assert_eq!(
        own_listening_tcp_sockets(),
        before,
        "the daemon path opens no local listener"
    );
    drop(connection);
}
