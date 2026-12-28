#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::TcpListener;
use std::sync::mpsc;
use std::time::Duration;

use dbflux_core::{ConnectionProfile, DbConfig, DbError, QueryRequest};

use super::{connect_keeping, reachable_first};
use crate::RedisDriver;
use crate::test_support::{BLPOP_DELAY, Deployment, FakeRedis, Options, install_default_provider};

/// A server that completes the TCP handshake and then never says anything.
struct SilentServer {
    listener: TcpListener,
}

impl SilentServer {
    fn start() -> Self {
        // The kernel backlog accepts the connection; nothing ever reads it.
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind");
        Self { listener }
    }

    fn port(&self) -> u16 {
        self.listener.local_addr().expect("addr").port()
    }
}

fn profile(port: u16, uri: bool, topology: Option<&str>, ssl_mode: &str) -> ConnectionProfile {
    ConnectionProfile::new(
        "desktop",
        DbConfig::Redis {
            use_uri: uri,
            uri: uri.then(|| format!("redis://127.0.0.1:{port}/")),
            host: "127.0.0.1".to_string(),
            port,
            user: None,
            database: None,
            tls: false,
            ssl_mode: Some(ssl_mode.to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
            topology: topology.map(str::to_string),
            sentinel_master_name: (topology == Some("sentinel")).then(|| "mymaster".to_string()),
            additional_nodes: None,
        },
    )
}

/// Connects on another thread so that an unbounded connect fails the test
/// instead of hanging it.
fn connect_to_silent_server(uri: bool, topology: Option<&'static str>, ssl_mode: &'static str) {
    install_default_provider();
    let server = SilentServer::start();
    let profile = profile(server.port(), uri, topology, ssl_mode);
    let (sender, receiver) = mpsc::channel();

    std::thread::spawn(move || {
        let result = RedisDriver::new()
            .connect_with_limit(&profile, None, None, Duration::from_millis(300))
            .map(drop);
        sender.send(result).ok();
    });

    let result = receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("connect did not end within the limit");
    assert!(
        matches!(result, Err(DbError::ConnectionFailed(_))),
        "unexpected result: {result:?}"
    );
}

#[test]
fn a_direct_connect_to_a_silent_server_ends() {
    connect_to_silent_server(false, None, "off");
}

#[test]
fn a_tls_connect_to_a_silent_server_ends() {
    connect_to_silent_server(false, None, "on");
}

#[test]
fn a_uri_connect_to_a_silent_server_ends() {
    connect_to_silent_server(true, None, "off");
}

#[test]
fn a_cluster_connect_to_a_silent_server_ends() {
    connect_to_silent_server(false, Some("cluster"), "off");
    connect_to_silent_server(true, Some("cluster"), "off");
}

#[test]
fn a_sentinel_connect_to_a_silent_server_ends() {
    connect_to_silent_server(false, Some("sentinel"), "off");
    connect_to_silent_server(true, Some("sentinel"), "off");
}

#[test]
fn a_command_slower_than_the_connect_limit_still_succeeds() {
    let limit = Duration::from_secs(2);
    assert!(BLPOP_DELAY > limit);

    for uri in [false, true] {
        let server = FakeRedis::start(Options::plain());
        let connection = RedisDriver::new()
            .connect_with_limit(&profile(server.port, uri, None, "off"), None, None, limit)
            .expect("connect");

        connection
            .execute(&QueryRequest::new("BLPOP queue 0"))
            .expect("a slow command is not cut");
    }
}

/// Stands for the SSH tunnel: reports when its owner drops it.
struct Held(mpsc::Sender<()>);

impl Drop for Held {
    fn drop(&mut self) {
        self.0.send(()).ok();
    }
}

#[test]
fn a_timed_out_connect_releases_what_the_caller_holds() {
    let (dropped, was_dropped) = mpsc::channel();
    let (release, blocked) = mpsc::channel::<()>();

    let result = connect_keeping(Duration::from_millis(50), Held(dropped), move || {
        blocked.recv().ok();
        Ok(())
    });

    assert!(result.is_err());
    assert!(
        was_dropped.try_recv().is_ok(),
        "the abandoned attempt still owns it"
    );
    drop(release);
}

#[test]
fn a_finished_connect_hands_back_what_the_caller_holds() {
    let (dropped, was_dropped) = mpsc::channel();

    let (_, held) =
        connect_keeping(Duration::from_secs(5), Held(dropped), || Ok(())).expect("connect");

    assert!(was_dropped.try_recv().is_err());
    drop(held);
}

#[test]
fn a_session_that_arrives_after_the_limit_is_closed() {
    let server = FakeRedis::start(Options {
        ping_delay: Duration::from_millis(800),
        ..Options::plain()
    });

    let result = RedisDriver::new().connect_with_limit(
        &profile(server.port, false, None, "off"),
        None,
        None,
        Duration::from_millis(300),
    );

    assert!(result.is_err());
    server.wait_until_closed();
}

/// Reserved for documentation (TEST-NET-1): a dial to it never completes, or
/// fails at once on a machine with no route.
const DEAD_HOST: &str = "192.0.2.1";

fn sentinel_profile(first: (&str, u16), others: &[u16], uri: bool) -> ConnectionProfile {
    let (host, port) = first;
    let mut profile = profile(port, uri, Some("sentinel"), "off");
    if let DbConfig::Redis {
        host: configured_host,
        uri: configured_uri,
        additional_nodes,
        ..
    } = &mut profile.config
    {
        *configured_host = host.to_string();
        *configured_uri = uri.then(|| format!("redis://{host}:{port}/"));
        let others: Vec<String> = others
            .iter()
            .map(|port| format!("127.0.0.1:{port}"))
            .collect();
        *additional_nodes = Some(others.join(","));
    }
    profile
}

/// A Sentinel that reports `master`, or knows no master when there is none.
fn fake_sentinel(master: Option<&FakeRedis>) -> FakeRedis {
    FakeRedis::start(Options {
        deployment: Deployment::Sentinel,
        master_port: master.map(|master| master.port),
        ..Options::plain()
    })
}

#[test]
fn the_listed_sentinel_order_is_kept_among_those_that_answer() {
    let master = FakeRedis::start(Options::plain());
    let good = fake_sentinel(Some(&master));
    let unaware = fake_sentinel(None);
    let profile = sentinel_profile(("127.0.0.1", good.port), &[unaware.port], false);

    let failures: Vec<String> = (0..40)
        .filter_map(|_| {
            RedisDriver::new()
                .connect_with_limit(&profile, None, None, Duration::from_secs(5))
                .err()
                .map(|error| error.to_string())
        })
        .collect();

    assert!(
        failures.is_empty(),
        "{} of 40: {failures:?}",
        failures.len()
    );
}

/// The order decides which Sentinel answers for the master, so a node that is
/// slower to accept than the others keeps its place.
#[test]
fn a_slow_sentinel_keeps_its_place_and_a_dead_one_goes_last() {
    let nodes = ["dead", "slow", "fast"].map(String::from).to_vec();

    let ordered = reachable_first(nodes, |node| {
        if node == "slow" {
            std::thread::sleep(Duration::from_millis(1500));
        }
        node != "dead"
    });

    assert_eq!(ordered, ["slow", "fast", "dead"]);
}

#[test]
fn a_dead_first_sentinel_does_not_keep_the_next_one_from_being_tried() {
    let master = FakeRedis::start(Options::plain());
    let good = fake_sentinel(Some(&master));

    for uri in [false, true] {
        let profile = sentinel_profile((DEAD_HOST, 26379), &[good.port], uri);

        RedisDriver::new()
            .connect_with_limit(&profile, None, None, Duration::from_secs(8))
            .expect("the second sentinel resolves the master");
    }
}

#[test]
fn a_silent_first_sentinel_still_ends_within_the_limit() {
    let silent = SilentServer::start();
    let master = FakeRedis::start(Options::plain());
    let good = fake_sentinel(Some(&master));
    let profile = sentinel_profile(("127.0.0.1", silent.port()), &[good.port], false);

    let result = RedisDriver::new()
        .connect_with_limit(&profile, None, None, Duration::from_millis(500))
        .map(drop);

    assert!(
        matches!(result, Err(DbError::ConnectionFailed(_))),
        "unexpected result: {result:?}"
    );
}
