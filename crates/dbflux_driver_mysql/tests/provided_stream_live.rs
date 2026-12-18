//! MySQL over a provided stream against a real server: the sessions, a
//! statement and a `KILL QUERY` all travel through an HTTP CONNECT proxy, and
//! the proxy is the only way to the server (C1', C6).
//!
//! Run with `cargo nextest run -p dbflux_driver_mysql --run-ignored all`; it needs a Docker
//! or Podman daemon.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::result_large_err
)]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, DbKind, ProxyKind, ProxyProfile, QueryRequest,
};
use dbflux_driver_mysql::MysqlDriver;
use dbflux_proxy::dial::ProxyDialer;
use dbflux_test_support::containers;

/// An HTTP CONNECT proxy that relays every tunnel to one fixed target and
/// records the targets it was asked for.
struct ConnectRelay {
    port: u16,
    targets: Arc<Mutex<Vec<String>>>,
}

impl ConnectRelay {
    fn start(target_port: u16) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind the relay");
        let port = listener.local_addr().expect("address").port();
        let targets = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&targets);
        thread::spawn(move || {
            for client in listener.incoming() {
                let Ok(mut client) = client else { return };
                let seen = Arc::clone(&seen);
                thread::spawn(move || {
                    let mut head = Vec::new();
                    let mut byte = [0_u8; 1];
                    while !head.ends_with(b"\r\n\r\n") {
                        if client.read_exact(&mut byte).is_err() {
                            return;
                        }
                        head.push(byte[0]);
                    }
                    let head = String::from_utf8_lossy(&head).into_owned();
                    let target = head
                        .split_whitespace()
                        .nth(1)
                        .unwrap_or_default()
                        .to_string();
                    seen.lock().expect("targets").push(target);
                    let Ok(upstream) = TcpStream::connect(("127.0.0.1", target_port)) else {
                        client.write_all(b"HTTP/1.1 502 Bad Gateway\r\n\r\n").ok();
                        return;
                    };
                    client
                        .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                        .ok();
                    let (mut client_in, mut upstream_out) = (
                        client.try_clone().expect("clone"),
                        upstream.try_clone().expect("clone"),
                    );
                    let forward = thread::spawn(move || {
                        std::io::copy(&mut client_in, &mut upstream_out).ok();
                        upstream_out.shutdown(std::net::Shutdown::Write).ok();
                    });
                    let (mut upstream_in, mut client_out) = (upstream, client);
                    std::io::copy(&mut upstream_in, &mut client_out).ok();
                    client_out.shutdown(std::net::Shutdown::Write).ok();
                    forward.join().ok();
                });
            }
        });
        Self { port, targets }
    }

    fn targets(&self) -> Vec<String> {
        self.targets.lock().expect("targets").clone()
    }
}

fn container_port(uri: &str) -> u16 {
    uri.rsplit(':')
        .next()
        .and_then(|tail| tail.split('/').next())
        .and_then(|port| port.parse().ok())
        .expect("a port in the container URI")
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_runs_and_cancels_over_a_provided_proxy_stream() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let relay = ConnectRelay::start(container_port(&uri));
        let mut proxy = ProxyProfile::new("relay", ProxyKind::Http);
        proxy.host = "127.0.0.1".to_string();
        proxy.port = relay.port;
        let dialer = Arc::new(ProxyDialer::from_profile(&proxy, None)?);
        let profile = ConnectionProfile::new(
            "live-mysql-stream",
            DbConfig::MySQL {
                use_uri: false,
                uri: None,
                host: "db.internal".to_string(),
                port: 3306,
                user: "root".to_string(),
                database: Some("testdb".to_string()),
                ssl_mode: Some("DISABLED".to_string()),
                ssl_root_cert_path: None,
                ssl_client_cert_path: None,
                ssl_client_key_path: None,
                ssh_tunnel: None,
                ssh_tunnel_profile_id: None,
            },
        );
        let password = SecretString::from("root".to_string());
        let driver = MysqlDriver::new(DbKind::MySQL);

        let connection =
            containers::retry_db_operation(Duration::from_secs(60), || -> Result<_, DbError> {
                let connection = driver.connect_with_transport(
                    &profile,
                    Some(&password),
                    None,
                    dialer.clone(),
                )?;
                connection.ping()?;
                Ok(connection)
            })?;

        let result = connection.execute(&QueryRequest::new("SELECT 41 + 1 AS answer"))?;
        assert_eq!(result.rows.len(), 1);

        let handle = connection.cancel_handle();
        let started = Instant::now();
        thread::scope(|scope| {
            let running =
                scope.spawn(|| connection.execute(&QueryRequest::new("SELECT SLEEP(30)")));
            thread::sleep(Duration::from_secs(1));
            handle.cancel().expect("the kill is sent through the hop");
            // SLEEP returns 1 when it is interrupted, so the statement may
            // succeed: what matters is that it did not wait out its 30 s.
            running.join().expect("the statement thread").ok();
        });
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "the sleep was interrupted, not waited out"
        );

        let targets = relay.targets();
        assert!(
            targets.len() >= 3 && targets.iter().all(|target| target == "db.internal:3306"),
            "the sessions and the kill each went through the proxy to the real host: {targets:?}"
        );
        Ok(())
    })
}
