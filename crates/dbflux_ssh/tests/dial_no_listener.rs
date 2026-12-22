//! A channel through a bastion must never bind a local port (C6). The set of
//! listening sockets is process-wide, so this test lives alone in its binary.
#![cfg(target_os = "linux")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

#[allow(dead_code)]
#[path = "support/sshd.rs"]
mod sshd;

use std::io::{Read, Write};

use dbflux_core::{StreamDialer, TransportKind, own_listening_tcp_sockets};
use dbflux_ssh::dial::SshStreamDialer;
use sshd::{Sshd, echo_target};

#[test]
#[ignore = "needs sshd and ssh-keygen on the machine"]
fn a_channel_to_the_target_carries_bytes_and_opens_no_listening_socket() {
    let sshd = Sshd::start();
    let (target_port, _target) = echo_target();
    let before = own_listening_tcp_sockets();

    let dialer = SshStreamDialer::connect_with_known_hosts(
        &sshd.config(),
        None,
        Some(&sshd.fingerprint),
        &sshd.known_hosts(),
    )
    .unwrap();
    let mut stream = dialer.dial("127.0.0.1", target_port).unwrap();
    stream.write_all(b"through the bastion").unwrap();
    let mut echoed = [0_u8; 19];
    stream.read_exact(&mut echoed).unwrap();

    assert_eq!(&echoed, b"through the bastion");
    assert!(
        !before.is_empty(),
        "the echo target listens in this process, so the check can see sockets"
    );
    assert_eq!(
        own_listening_tcp_sockets(),
        before,
        "the daemon path must not bind a listening socket"
    );
    assert_eq!(dialer.route().kind, TransportKind::SshTunnel);
    assert!(
        dialer
            .route()
            .via
            .contains(&format!("127.0.0.1:{}", sshd.port))
    );
}
