use super::super::{NoticeBuffer, PgSslMode, PostgresDriver, connect_with_tls_policy};
use super::{TEST_DEFAULT_LIMIT, apply_connect_defaults, connect_limit_with};
use crate::tls::PgTlsFiles;
use dbflux_core::{
    Connection, ConnectionProfile, DbConfig, DbDriver, DbError, ProvidedStream, StreamDialer,
    TransportKind, TransportRoute,
};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::mpsc;
use std::time::Duration;

/// Far above the injected one second limit, far below the 30 s default.
const WATCHDOG: Duration = Duration::from_secs(10);

/// AuthenticationOk, BackendKeyData (PID 1, key 2), ReadyForQuery.
const LOGIN: &[u8] = b"R\0\0\0\x08\0\0\0\0K\0\0\0\x0c\0\0\0\x01\0\0\0\x02Z\0\0\0\x05I";

/// Logs one client in after `delay`, then reads until the client closes and
/// returns what it sent.
fn login_after(mut stream: TcpStream, delay: Duration) -> std::io::Result<Vec<u8>> {
    let mut length = [0u8; 4];
    stream.read_exact(&mut length)?;
    let mut startup = vec![0u8; u32::from_be_bytes(length) as usize - 4];
    stream.read_exact(&mut startup)?;
    std::thread::sleep(delay);
    stream.write_all(LOGIN)?;
    let mut sent = Vec::new();
    loop {
        let mut header = [0u8; 5];
        if stream.read_exact(&mut header).is_err() {
            return Ok(sent);
        }
        sent.extend_from_slice(&header);
        let size = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
        let mut body = vec![0u8; size - 4];
        stream.read_exact(&mut body)?;
        sent.extend_from_slice(&body);
        // Fails the driver's setup query, which it tolerates.
        if header[0] == b'S' {
            stream.write_all(b"E\0\0\0\x1eSERROR\0VERROR\0C0A000\0Mno\0\0Z\0\0\0\x05I")?;
        }
    }
}

/// Serves logins on `address`; each closed session reports the bytes the
/// client sent after logging in.
fn serve_login(address: &str, delay: Duration) -> (u16, mpsc::Receiver<Vec<u8>>) {
    let listener = TcpListener::bind(address).expect("bind fake server");
    let port = listener.local_addr().expect("local addr").port();
    let (sender, receiver) = mpsc::channel();

    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { break };
            let sender = sender.clone();
            std::thread::spawn(move || {
                if let Ok(sent) = login_after(stream, delay) {
                    sender.send(sent).ok();
                }
            });
        }
    });

    (port, receiver)
}

/// An address whose dial never completes: a listener with a full backlog drops
/// every further SYN.
#[cfg(target_os = "linux")]
struct DeadDial {
    port: u16,
    _listener: TcpListener,
    _queued: Vec<TcpStream>,
}

#[cfg(target_os = "linux")]
fn dead_dial() -> DeadDial {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .expect("runtime");
    let _guard = runtime.enter();
    let socket = tokio::net::TcpSocket::new_v4().expect("socket");
    socket
        .bind("127.0.0.1:0".parse().expect("address"))
        .expect("bind");
    let listener = socket
        .listen(0)
        .and_then(|listener| listener.into_std())
        .expect("listen");
    let address = listener.local_addr().expect("local addr");

    let mut queued = Vec::new();
    while let Ok(stream) = TcpStream::connect_timeout(&address, Duration::from_millis(300)) {
        queued.push(stream);
        assert!(queued.len() < 16, "the backlog never filled");
    }

    DeadDial {
        port: address.port(),
        _listener: listener,
        _queued: queued,
    }
}

/// Runs `work` with a one second default limit, off the test thread so a
/// connect that never returns fails the test instead of hanging it.
fn with_short_default<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    bounded(move || {
        TEST_DEFAULT_LIMIT.set(Some(Duration::from_secs(1)));
        work()
    })
}

#[cfg(target_os = "linux")]
fn two_addresses(_host: &str, _port: u16) -> usize {
    2
}

fn hung_resolver(_host: &str, _port: u16) -> usize {
    std::thread::sleep(Duration::from_secs(60));
    2
}

#[derive(Clone, Copy)]
enum Peer {
    /// Accepts and never answers.
    Silent,
    /// Logs the client in, then never answers the setup query.
    SilentAfterLogin,
    /// Logs the client in, fails the setup query and answers later queries
    /// after the given delay.
    Slow(Duration),
}

fn serve(peer: Peer) -> u16 {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind fake server");
    let port = listener.local_addr().expect("local addr").port();

    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { break };
            std::thread::spawn(move || session(stream, peer));
        }
    });

    port
}

fn session(mut stream: TcpStream, peer: Peer) -> std::io::Result<()> {
    if matches!(peer, Peer::Silent) {
        std::io::copy(&mut stream, &mut std::io::sink())?;
        return Ok(());
    }

    let mut length = [0u8; 4];
    stream.read_exact(&mut length)?;
    let mut startup = vec![0u8; u32::from_be_bytes(length) as usize - 4];
    stream.read_exact(&mut startup)?;
    stream.write_all(LOGIN)?;

    loop {
        let mut header = [0u8; 5];
        stream.read_exact(&mut header)?;
        let size = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
        stream.read_exact(&mut vec![0u8; size - 4])?;

        match (peer, header[0]) {
            (Peer::Slow(_), b'S') => {
                stream.write_all(b"E\0\0\0\x1eSERROR\0VERROR\0C0A000\0Mno\0\0Z\0\0\0\x05I")?
            }
            (Peer::Slow(delay), b'Q') => {
                std::thread::sleep(delay);
                stream.write_all(b"I\0\0\0\x04Z\0\0\0\x05I")?;
            }
            _ => {}
        }
    }
}

/// Runs `connect` off the test thread so a connect that never returns fails
/// the test instead of hanging it.
fn bounded<T: Send + 'static>(connect: impl FnOnce() -> T + Send + 'static) -> T {
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || sender.send(connect()));
    receiver
        .recv_timeout(WATCHDOG)
        .expect("the connect did not return within its limit")
}

fn uri_profile(port: u16, query: &str) -> ConnectionProfile {
    let mut config = DbConfig::default_postgres();
    if let DbConfig::Postgres { use_uri, uri, .. } = &mut config {
        *use_uri = true;
        *uri = Some(format!(
            "postgresql://reader@127.0.0.1:{port}/app?{query}&connect_timeout=1"
        ));
    }
    ConnectionProfile::new("limit", config)
}

fn connect_uri(port: u16, query: &str) -> Result<Box<dyn Connection>, DbError> {
    let profile = uri_profile(port, query);
    bounded(move || PostgresDriver::new().connect(&profile))
}

fn assert_timed_out(result: Result<Box<dyn Connection>, DbError>) {
    match result {
        Err(DbError::ConnectionFailed(error)) => {
            assert!(error.message.contains("imed out"), "{error:?}")
        }
        Err(error) => panic!("expected a connection failure, got {error:?}"),
        Ok(_) => panic!("the peer never completes a connection"),
    }
}

#[test]
fn a_peer_silent_before_login_fails_the_uri_connect() {
    for query in ["sslmode=disable", "sslmode=require", "sslmode=prefer"] {
        assert_timed_out(connect_uri(serve(Peer::Silent), query));
    }
}

#[test]
fn a_peer_silent_during_the_setup_query_fails_the_connect() {
    assert_timed_out(connect_uri(
        serve(Peer::SilentAfterLogin),
        "sslmode=disable",
    ));
}

#[test]
fn a_keyword_connection_is_bounded_by_its_connect_timeout() {
    let port = serve(Peer::Silent);

    let result = bounded(move || {
        connect_with_tls_policy(
            &format!("host=127.0.0.1 port={port} user=reader connect_timeout=1 sslmode=disable"),
            PgSslMode::Disable,
            &PgTlsFiles::default(),
            &NoticeBuffer::default(),
            |error| DbError::connection_failed(error.to_string()),
        )
        .map(|_| ())
    });

    let message = result.expect_err("the peer never answers").to_string();
    assert!(message.contains("imed out"), "{message}");
}

struct LoopbackDialer(u16);

impl StreamDialer for LoopbackDialer {
    fn dial(&self, _host: &str, _port: u16) -> Result<ProvidedStream, DbError> {
        TcpStream::connect(("127.0.0.1", self.0))
            .map(ProvidedStream::Tcp)
            .map_err(|error| DbError::connection_failed(error.to_string()))
    }

    fn route(&self) -> TransportRoute {
        TransportRoute {
            kind: TransportKind::Proxy,
            via: "test loopback".to_string(),
        }
    }
}

#[test]
fn a_peer_silent_behind_a_provided_stream_fails_the_connect() {
    let port = serve(Peer::Silent);
    let profile = uri_profile(port, "sslmode=disable");

    assert_timed_out(bounded(move || {
        PostgresDriver::new().connect_with_transport(
            &profile,
            None,
            None,
            Arc::new(LoopbackDialer(port)),
        )
    }));
}

#[test]
fn a_query_longer_than_the_connect_limit_still_succeeds() {
    let port = serve(Peer::Slow(Duration::from_secs(2)));

    let connection = connect_uri(port, "sslmode=disable").expect("the fake server logs in");

    connection.ping().expect("the limit ends with the connect");
}

#[test]
fn keepalive_defaults_apply_when_the_user_set_none() {
    let mut config: postgres::Config = "host=db".parse().expect("parses");

    apply_connect_defaults(&mut config, "host=db");

    assert_eq!(config.get_keepalives_idle(), Duration::from_secs(60));
    assert_eq!(
        config.get_keepalives_interval(),
        Some(Duration::from_secs(15))
    );
    assert_eq!(config.get_keepalives_retries(), Some(4));
    assert_eq!(
        config.get_tcp_user_timeout(),
        Some(&Duration::from_secs(120))
    );
}

#[test]
fn user_keepalive_settings_win() {
    let text = "host=db keepalives_idle=300 keepalives_interval=30 \
                keepalives_retries=9 tcp_user_timeout=45000";
    let mut config: postgres::Config = text.parse().expect("parses");

    apply_connect_defaults(&mut config, text);

    assert_eq!(config.get_keepalives_idle(), Duration::from_secs(300));
    assert_eq!(
        config.get_keepalives_interval(),
        Some(Duration::from_secs(30))
    );
    assert_eq!(config.get_keepalives_retries(), Some(9));
    assert_eq!(
        config.get_tcp_user_timeout(),
        Some(&Duration::from_secs(45))
    );
}

#[cfg(target_os = "linux")]
#[test]
fn a_dead_first_host_still_leaves_time_for_the_second() {
    let dead = dead_dial();
    let (port, _sessions) = serve_login("127.0.0.1:0", Duration::ZERO);
    let uri = format!(
        "postgresql://reader@127.0.0.1:{},127.0.0.1:{port}/app?sslmode=disable",
        dead.port
    );

    let connected = with_short_default(move || connect_to(&uri).map(|_| ()));

    connected.expect("the second host answers");
}

#[cfg(target_os = "linux")]
#[test]
fn a_dead_first_address_still_leaves_time_for_the_second() {
    let dead = dead_dial();
    let port = dead.port;
    let (_, _sessions) = serve_login(&format!("127.0.0.2:{port}"), Duration::ZERO);

    let connected = with_short_default(move || {
        // One name with two addresses sets the budget; `hostaddr` stands in
        // for that resolution on the dialling side.
        let mut name: postgres::Config =
            format!("host=db.test port={port}").parse().expect("parses");
        apply_connect_defaults(&mut name, "");
        let limit = connect_limit_with(&name, two_addresses);

        let text = format!(
            "host=a,b hostaddr=127.0.0.1,127.0.0.2 port={port} user=reader sslmode=disable \
             connect_timeout=1"
        );
        let config: postgres::Config = text.parse().expect("parses");
        super::within(limit, move || config.connect(postgres::NoTls).map(|_| ()))
    });

    connected
        .expect("the connect stays within its limit")
        .expect("the second address answers");
}

#[test]
fn an_explicit_zero_connect_timeout_removes_the_limit() {
    let (port, _sessions) = serve_login("127.0.0.1:0", Duration::from_secs(2));
    let uri = format!("postgresql://reader@127.0.0.1:{port}/app?sslmode=disable&connect_timeout=0");

    let connected = with_short_default(move || connect_to(&uri).map(|_| ()));

    connected.expect("a zero timeout waits for the login");
}

#[test]
fn a_connection_that_arrives_after_the_limit_is_closed() {
    let (port, sessions) = serve_login("127.0.0.1:0", Duration::from_secs(2));
    let uri = format!("postgresql://reader@127.0.0.1:{port}/app?sslmode=disable");

    let connected = with_short_default(move || connect_to(&uri).map(|_| ()));
    let sent = sessions
        .recv_timeout(WATCHDOG)
        .expect("the server sees the late connection close");

    assert!(connected.is_err(), "the login is slower than the limit");
    assert_eq!(sent, b"X\0\0\0\x04", "a Terminate message, then EOF");
}

#[test]
fn a_hung_name_lookup_does_not_hold_the_caller() {
    let limit = with_short_default(|| {
        let mut config: postgres::Config = "host=a,b".parse().expect("parses");
        apply_connect_defaults(&mut config, "");
        connect_limit_with(&config, hung_resolver)
    });

    assert_eq!(limit, Some(Duration::from_secs(2)));
}

fn settings_applied(text: &str) -> postgres::Config {
    let mut config: postgres::Config = text.parse().expect("parses");
    apply_connect_defaults(&mut config, text);
    config
}

#[test]
fn explicit_zero_and_spaced_settings_belong_to_the_user() {
    for text in [
        "host=db connect_timeout=0 tcp_user_timeout=0 keepalives_interval=0",
        "host=db connect_timeout = 0 tcp_user_timeout = 0 keepalives_interval = 0",
        "postgresql://db/app?connect_timeout=0&tcp_user_timeout=0&keepalives_interval=0",
    ] {
        let config = settings_applied(text);

        assert_eq!(config.get_connect_timeout(), None, "{text}");
        assert_eq!(config.get_tcp_user_timeout(), None, "{text}");
        assert_eq!(config.get_keepalives_interval(), None, "{text}");
    }

    assert_eq!(
        settings_applied("host=db keepalives_idle = 300").get_keepalives_idle(),
        Duration::from_secs(300)
    );
}

#[test]
fn disabled_keepalives_get_no_dead_peer_defaults() {
    let config = settings_applied("host=db keepalives=0");

    assert!(!config.get_keepalives());
    assert_eq!(config.get_tcp_user_timeout(), None);
}

#[test]
fn a_setting_name_inside_a_value_is_not_a_setting() {
    for text in [
        "host=db password='x connect_timeout=0'",
        "postgresql://u:connect_timeout=0@db/app",
    ] {
        assert_eq!(
            settings_applied(text).get_connect_timeout(),
            Some(&Duration::from_secs(30)),
            "{text}"
        );
    }
}

fn connect_to(uri: &str) -> Result<Box<dyn Connection>, DbError> {
    let mut config = DbConfig::default_postgres();
    if let DbConfig::Postgres {
        use_uri,
        uri: field,
        ..
    } = &mut config
    {
        *use_uri = true;
        *field = Some(uri.to_string());
    }
    PostgresDriver::new().connect(&ConnectionProfile::new("limit", config))
}
