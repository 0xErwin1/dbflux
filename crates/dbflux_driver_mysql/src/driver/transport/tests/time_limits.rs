//! A connect to a server that goes silent ends, and the limit does not stay on
//! the sessions it opened.

use std::net::TcpListener;
use std::sync::mpsc;
use std::time::Duration;

use dbflux_core::{
    Connection, ConnectionProfile, DbConfig, DbDriver, DbError, DbKind, QueryRequest, TransportKind,
};

#[cfg(unix)]
use super::SocketPairDialer;
use super::fakes::{FakeMysql, LoopbackDialer, REAL_HOST, SLOW_CATALOG, Seen, form_profile};
use crate::MysqlDriver;

const LIMIT: Duration = Duration::from_millis(400);

/// Accepts every dial and never answers. Held for the life of the test binary.
fn silent_server() -> u16 {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind");
    let port = listener.local_addr().expect("address").port();
    std::thread::spawn(move || {
        let held: Vec<_> = listener.incoming().collect();
        drop(held);
    });
    port
}

fn direct_profile(port: u16, ssl_mode: &str) -> ConnectionProfile {
    let mut profile = form_profile("127.0.0.1", ssl_mode, None, false);
    if let DbConfig::MySQL { port: target, .. } = &mut profile.config {
        *target = port;
    }
    profile
}

fn uri_profile(port: u16) -> ConnectionProfile {
    let mut profile = form_profile("", "DISABLED", None, false);
    if let DbConfig::MySQL { use_uri, uri, .. } = &mut profile.config {
        *use_uri = true;
        *uri = Some(format!(
            "mysql://app@127.0.0.1:{port}/app?prefer_socket=false"
        ));
    }
    profile
}

/// Runs a connect off the test thread, so one that never returns fails the test
/// instead of hanging it.
fn failure_of(
    connect: impl FnOnce(MysqlDriver) -> Result<Box<dyn Connection>, DbError> + Send + 'static,
) -> DbError {
    let (sender, outcome) = mpsc::channel();
    std::thread::spawn(move || {
        let driver = MysqlDriver::with_connect_limit(DbKind::MySQL, LIMIT);
        sender.send(connect(driver).map(drop)).ok();
    });
    outcome
        .recv_timeout(Duration::from_secs(10))
        .expect("the connect did not end within the limit")
        .expect_err("a silent server cannot be connected to")
}

fn assert_timed_out(error: DbError) {
    assert!(matches!(error, DbError::ConnectionFailed(_)), "{error:?}");
    assert!(error.to_string().contains("Timed out"), "{error}");
}

#[test]
#[cfg_attr(not(unix), ignore = "the read limit applies on Unix only")]
fn a_form_connect_to_a_silent_server_times_out() {
    for ssl_mode in ["DISABLED", "PREFERRED", "REQUIRED"] {
        let profile = direct_profile(silent_server(), ssl_mode);

        assert_timed_out(failure_of(move |driver| {
            driver.connect_with_secrets(&profile, None, None)
        }));
    }
}

#[test]
#[cfg_attr(not(unix), ignore = "the read limit applies on Unix only")]
fn a_uri_connect_to_a_silent_server_times_out() {
    let profile = uri_profile(silent_server());

    assert_timed_out(failure_of(move |driver| {
        driver.connect_with_secrets(&profile, None, None)
    }));
}

#[test]
#[cfg_attr(not(unix), ignore = "the read limit applies on Unix only")]
fn a_provided_stream_to_a_silent_server_times_out() {
    for ssl_mode in ["DISABLED", "PREFERRED"] {
        let dialer = LoopbackDialer::new(silent_server(), TransportKind::Proxy);
        let profile = form_profile(REAL_HOST, ssl_mode, None, false);

        assert_timed_out(failure_of(move |driver| {
            driver.connect_with_transport(&profile, None, None, dialer)
        }));
    }
}

/// Fetches schema on the catalog session and holds a statement on the query
/// session, both for longer than the limit: only the server may end them.
fn outlives_the_limit(server: &FakeMysql, connection: &dyn Connection) {
    for _ in 0..2 {
        assert!(matches!(server.next(), Seen::Session { .. }));
    }
    assert!(SLOW_CATALOG > LIMIT);
    connection
        .list_databases()
        .expect("the limit cut the schema fetch");
    let handle = connection.cancel_handle();

    std::thread::scope(|scope| {
        let running = scope.spawn(|| connection.execute(&QueryRequest::new("SELECT SLEEP(30)")));
        assert_eq!(server.next(), Seen::Held);
        std::thread::sleep(LIMIT * 3);
        assert!(!running.is_finished(), "the limit cut the statement");

        handle.cancel().expect("the kill is sent");

        let error = running
            .join()
            .expect("the statement thread")
            .expect_err("the kill ends the statement");
        assert!(matches!(error, DbError::Cancelled), "{error:?}");
    });
}

#[test]
fn a_long_query_outlives_the_limit_on_every_path() {
    let driver = MysqlDriver::with_connect_limit(DbKind::MySQL, LIMIT);

    let server = FakeMysql::start(false);
    let connection = driver
        .connect_with_secrets(&direct_profile(server.port, "DISABLED"), None, None)
        .expect("form connect");
    outlives_the_limit(&server, connection.as_ref());

    let server = FakeMysql::start(false);
    let connection = driver
        .connect_with_secrets(&uri_profile(server.port), None, None)
        .expect("URI connect");
    outlives_the_limit(&server, connection.as_ref());

    let server = FakeMysql::start(false);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let connection = driver
        .connect_with_transport(
            &form_profile(REAL_HOST, "DISABLED", None, false),
            None,
            None,
            dialer,
        )
        .expect("provided stream connect");
    outlives_the_limit(&server, connection.as_ref());

    #[cfg(unix)]
    {
        let server = FakeMysql::start(false);
        let dialer = SocketPairDialer::new(server.port, TransportKind::Proxy);
        let connection = driver
            .connect_with_transport(
                &form_profile(REAL_HOST, "DISABLED", None, false),
                None,
                None,
                dialer,
            )
            .expect("unix socket connect");
        outlives_the_limit(&server, connection.as_ref());
    }
}
