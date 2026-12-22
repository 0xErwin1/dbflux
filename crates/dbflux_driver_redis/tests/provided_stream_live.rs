//! Redis over a provided stream, with strict egress, against a real server:
//! the session and its key operations travel through an HTTP CONNECT proxy and
//! verify the server certificate against the real host name (C1', C6).
//!
//! The server is the official Redis 7 image started with a TLS port only and a
//! certificate for `db.internal`. Run with
//! `cargo nextest run -p dbflux_driver_redis --run-ignored all -E 'binary(provided_stream_live)'`;
//! it needs a Docker or Podman daemon and the `openssl` command.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::result_large_err,
    clippy::unwrap_in_result
)]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, FormValues, KeyGetRequest, KeyScanRequest,
    ProxyKind, ProxyProfile, QueryRequest,
};
use dbflux_driver_redis::RedisDriver;
use dbflux_driver_redis::driver::STRICT_EGRESS_TLS_SETTING;
use dbflux_proxy::dial::ProxyDialer;
use testcontainers::CopyTargetOptions;
use testcontainers::core::{ContainerPort, WaitFor};
use testcontainers::runners::SyncRunner;
use testcontainers::{GenericImage, ImageExt};

/// The only name the server certificate is valid for.
const REAL_HOST: &str = "db.internal";

const PASSWORD: &str = "live-secret";

/// A scratch directory removed on drop.
struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("dbflux-redis-live-{}", uuid_like()));
        std::fs::create_dir_all(&path).expect("scratch directory");
        Self(path)
    }

    fn file(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).ok();
    }
}

fn uuid_like() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    format!("{}-{nanos}", std::process::id())
}

fn openssl(directory: &Path, arguments: &[&str]) {
    let output = Command::new("openssl")
        .args(arguments)
        .current_dir(directory)
        .output()
        .expect("the openssl command");
    assert!(
        output.status.success(),
        "openssl {arguments:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// A CA and a server certificate for [`REAL_HOST`] signed by it. The leaf is
/// not a CA, so strict verification accepts it as an end entity.
fn tls_material(scratch: &Scratch) {
    let directory = &scratch.0;
    openssl(
        directory,
        &[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            "ca.key",
            "-out",
            "ca.pem",
            "-days",
            "2",
            "-subj",
            "/CN=DBFlux live test CA",
        ],
    );
    openssl(
        directory,
        &[
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            "server.key",
            "-out",
            "server.csr",
            "-subj",
            &format!("/CN={REAL_HOST}"),
        ],
    );
    std::fs::write(
        scratch.file("server.ext"),
        format!(
            "subjectAltName=DNS:{REAL_HOST}\nbasicConstraints=CA:FALSE\n\
             extendedKeyUsage=serverAuth\n"
        ),
    )
    .expect("extensions");
    openssl(
        directory,
        &[
            "x509",
            "-req",
            "-in",
            "server.csr",
            "-CA",
            "ca.pem",
            "-CAkey",
            "ca.key",
            "-CAcreateserial",
            "-out",
            "server.pem",
            "-days",
            "2",
            "-extfile",
            "server.ext",
        ],
    );
}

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

fn profile(root: &Path, ssl_mode: &str, topology: Option<&str>) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "live-redis-stream",
        DbConfig::Redis {
            use_uri: false,
            uri: None,
            host: REAL_HOST.to_string(),
            port: 6379,
            user: None,
            database: None,
            tls: false,
            ssl_mode: Some(ssl_mode.to_string()),
            ssl_root_cert_path: Some(root.to_str().expect("utf-8 path").to_string()),
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
            topology: topology.map(str::to_string),
            sentinel_master_name: topology.map(|_| "mymaster".to_string()),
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
#[ignore = "requires Docker daemon and the openssl command"]
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn redis_runs_over_a_provided_proxy_stream_with_verified_tls() -> Result<(), DbError> {
    let scratch = Scratch::new();
    tls_material(&scratch);
    let container = GenericImage::new("mirror.gcr.io/library/redis", "7")
        .with_exposed_port(ContainerPort::Tcp(6379))
        .with_wait_for(WaitFor::message_on_stdout("Ready to accept connections"))
        .with_copy_to(
            CopyTargetOptions::new("/tls/server.pem").with_mode(0o644),
            scratch.file("server.pem"),
        )
        .with_copy_to(
            CopyTargetOptions::new("/tls/server.key").with_mode(0o644),
            scratch.file("server.key"),
        )
        .with_copy_to(
            CopyTargetOptions::new("/tls/ca.pem").with_mode(0o644),
            scratch.file("ca.pem"),
        )
        .with_cmd([
            "redis-server",
            "--port",
            "0",
            "--tls-port",
            "6379",
            "--tls-cert-file",
            "/tls/server.pem",
            "--tls-key-file",
            "/tls/server.key",
            "--tls-ca-cert-file",
            "/tls/ca.pem",
            "--tls-auth-clients",
            "no",
            "--requirepass",
            PASSWORD,
        ])
        .start()
        .expect("the Redis container with TLS only");
    let port = container
        .get_host_port_ipv4(6379)
        .expect("the container's host port");

    let relay = ConnectRelay::start(port);
    let mut proxy = ProxyProfile::new("relay", ProxyKind::Http);
    proxy.host = "127.0.0.1".to_string();
    proxy.port = relay.port;
    let dialer = Arc::new(ProxyDialer::from_profile(&proxy, None)?);
    let password = SecretString::from(PASSWORD.to_string());
    let driver = RedisDriver::new();
    let verified = profile(&scratch.file("ca.pem"), "verify", None);

    let connection = retry(Duration::from_secs(60), || -> Result<_, DbError> {
        let connection =
            driver.connect_with_transport(&verified, Some(&password), None, dialer.clone())?;
        connection.ping()?;
        Ok(connection)
    })?;

    connection.execute(&QueryRequest::new("SET live:greeting hello"))?;
    let read = connection.execute(&QueryRequest::new("GET live:greeting"))?;
    assert!(format!("{read:?}").contains("hello"), "{read:?}");
    let api = connection.key_value_api().expect("the key-value API");
    let page = api.scan_keys(&KeyScanRequest::new(100))?;
    assert!(
        page.entries
            .iter()
            .any(|entry| entry.key == "live:greeting"),
        "SCAN browses keys over the stream"
    );
    let value = api.get_key(&KeyGetRequest::new("live:greeting"))?;
    assert_eq!(value.value, b"hello".to_vec());
    assert!(api.key_count(None)? >= 1);

    let targets = relay.targets();
    assert!(
        !targets.is_empty()
            && targets
                .iter()
                .all(|target| target == &format!("{REAL_HOST}:6379")),
        "the session went through the proxy to the real host: {targets:?}"
    );

    // The certificate is for db.internal and the CA vouches for it: the same
    // server under a name the certificate does not carry is refused.
    let mut wrong_name = profile(&scratch.file("ca.pem"), "verify", None);
    if let DbConfig::Redis { host, .. } = &mut wrong_name.config {
        *host = "other.internal".to_string();
    }
    let refused = driver
        .connect_with_transport(&wrong_name, Some(&password), None, dialer.clone())
        .err()
        .expect("a certificate for another name is refused");
    assert!(
        refused.to_string().to_lowercase().contains("certificate"),
        "{refused}"
    );

    // Strict egress refuses everything weaker, and Cluster and Sentinel,
    // before any stream is requested.
    let before = relay.targets().len();
    for (refused_profile, expected) in [
        (
            profile(&scratch.file("ca.pem"), "on", None),
            "ssl_mode=verify",
        ),
        (
            profile(&scratch.file("ca.pem"), "off", None),
            "ssl_mode=verify",
        ),
        (
            profile(&scratch.file("ca.pem"), "verify", Some("cluster")),
            "Cluster",
        ),
        (
            profile(&scratch.file("ca.pem"), "verify", Some("sentinel")),
            "Sentinel",
        ),
    ] {
        let refused = driver
            .connect_with_transport(&refused_profile, Some(&password), None, dialer.clone())
            .err()
            .expect("strict egress refuses it");
        assert!(refused.to_string().contains(expected), "{refused}");
    }
    assert_eq!(relay.targets().len(), before, "nothing was dialled");
    Ok(())
}

fn retry<T>(
    timeout: Duration,
    mut operation: impl FnMut() -> Result<T, DbError>,
) -> Result<T, DbError> {
    let deadline = Instant::now() + timeout;
    loop {
        match operation() {
            Ok(value) => return Ok(value),
            Err(error) if Instant::now() >= deadline => return Err(error),
            Err(_) => thread::sleep(Duration::from_millis(500)),
        }
    }
}
