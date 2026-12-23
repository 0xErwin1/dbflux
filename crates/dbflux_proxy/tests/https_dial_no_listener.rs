//! Dialling an HTTPS proxy must never bind a local port (C6). The set of
//! listening sockets is process-wide, so this test lives alone in its binary.
#![cfg(target_os = "linux")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::unwrap_in_result
)]

#[allow(dead_code)]
#[path = "support/https_fakes.rs"]
mod fakes;

use std::collections::HashSet;

use dbflux_core::{ProxyAuth, ProxyKind, ProxyProfile, StreamDialer};
use dbflux_proxy::dial::ProxyDialer;
use fakes::*;
use uuid::Uuid;

fn https_profile(port: u16) -> ProxyProfile {
    ProxyProfile {
        id: Uuid::new_v4(),
        name: "corp".to_string(),
        kind: ProxyKind::Https,
        host: "localhost".to_string(),
        port,
        auth: ProxyAuth::None,
        no_proxy: None,
        enabled: true,
        save_secret: false,
        ca_certificate_path: None,
    }
}

/// The ports this process listens on, from the kernel's socket tables and
/// this process's own descriptors.
fn listening_inodes() -> HashSet<u64> {
    let mut owned = HashSet::new();
    for entry in std::fs::read_dir("/proc/self/fd").unwrap().flatten() {
        if let Ok(target) = std::fs::read_link(entry.path())
            && let Some(inode) = target
                .to_string_lossy()
                .strip_prefix("socket:[")
                .and_then(|rest| rest.strip_suffix(']'))
                .and_then(|inode| inode.parse::<u64>().ok())
        {
            owned.insert(inode);
        }
    }
    let mut listening = HashSet::new();
    for table in ["/proc/net/tcp", "/proc/net/tcp6", "/proc/net/unix"] {
        let Ok(text) = std::fs::read_to_string(table) else {
            continue;
        };
        for line in text.lines().skip(1) {
            let fields: Vec<&str> = line.split_whitespace().collect();
            let (state, inode) = if table.ends_with("unix") {
                // Num RefCount Protocol Flags Type St Inode Path
                (fields.get(5).copied(), fields.get(6).copied())
            } else {
                (fields.get(3).copied(), fields.get(9).copied())
            };
            let listens = if table.ends_with("unix") {
                // A listening unix socket carries the accept flag 0x10000.
                fields
                    .get(3)
                    .is_some_and(|flags| flags.trim_start_matches('0').starts_with("10000"))
                    && state.is_some()
            } else {
                state == Some("0A")
            };
            if let (true, Some(Ok(inode))) = (listens, inode.map(str::parse::<u64>))
                && owned.contains(&inode)
            {
                listening.insert(inode);
            }
        }
    }
    listening
}

#[test]
fn dialling_an_https_proxy_opens_no_listening_socket() {
    let proxy_authority = authority("proxy test CA");
    let target_authority = authority("database test CA");
    let target = FakeTarget::spawn(server_config(identity(&target_authority, "db.internal")));
    let proxy = FakeHttpsProxy::spawn(identity(&proxy_authority, "localhost"), target.port, 1);
    let dialer = ProxyDialer::from_profile(&https_profile(proxy.port), None)
        .unwrap()
        .with_extra_root_certificates_pem(proxy_authority.certificate_pem.as_bytes())
        .unwrap();
    let before = listening_inodes();

    let stream = dialer.dial("db.internal", 5432).unwrap();
    let during = listening_inodes();
    run_database_session(
        stream,
        database_client_config(&target_authority),
        "db.internal",
    )
    .unwrap();

    assert_eq!(
        before, during,
        "the dial opened a listening socket: before {before:?}, during {during:?}"
    );
    proxy.finish();
    target.finish();
}
