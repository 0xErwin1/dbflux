use super::{TEST_DEFAULT_LIMIT, apply_connect_defaults, connect_limit, connect_limit_with};
use crate::RedshiftDriver;
use crate::connection::{RedshiftSslMode, RedshiftTlsCerts, connect_with_ssl_mode};
use dbflux_core::{Connection, ConnectionProfile, DbConfig, DbDriver, DbError};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc;
use std::time::Duration;

/// Far above the injected one second limit, far below the 30 s default.
const WATCHDOG: Duration = Duration::from_secs(10);

/// Runs `connect` off the test thread so a connect that never returns fails
/// the test instead of hanging it.
fn bounded<T: Send + 'static>(connect: impl FnOnce() -> T + Send + 'static) -> T {
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || sender.send(connect()));
    receiver
        .recv_timeout(WATCHDOG)
        .expect("the connect did not return within its limit")
}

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
    stream.read_to_end(&mut sent)?;
    Ok(sent)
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

fn serve_silent() -> u16 {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind fake server");
    let port = listener.local_addr().expect("local addr").port();

    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            std::thread::spawn(move || std::io::copy(&mut stream, &mut std::io::sink()));
        }
    });

    port
}

#[test]
fn a_silent_peer_fails_the_connect_within_the_limit() {
    for (ssl_mode, name) in [
        (RedshiftSslMode::Disable, "disable"),
        (RedshiftSslMode::Require, "require"),
    ] {
        let port = serve_silent();
        let (sender, receiver) = mpsc::channel();

        std::thread::spawn(move || {
            let config: postgres::Config =
                format!("host=127.0.0.1 port={port} user=reader connect_timeout=1 sslmode={name}")
                    .parse()
                    .expect("parses");

            let result =
                connect_with_ssl_mode(&config, ssl_mode, &RedshiftTlsCerts::default(), |error| {
                    DbError::connection_failed(error.to_string())
                })
                .map(|_| ());

            sender.send(result)
        });

        let error = receiver
            .recv_timeout(WATCHDOG)
            .expect("the connect did not return within its limit")
            .expect_err("the peer never answers");

        assert!(error.to_string().contains("imed out"), "{error}");
    }
}

#[test]
fn the_limit_covers_every_host() {
    let config: postgres::Config = "host=127.0.0.1,127.0.0.2 connect_timeout=7"
        .parse()
        .expect("parses");

    assert_eq!(connect_limit(&config), Some(Duration::from_secs(14)));
}

#[test]
fn user_keepalive_settings_win() {
    let text = "host=db keepalives_idle=300 tcp_user_timeout=45000";
    let mut config: postgres::Config = text.parse().expect("parses");

    apply_connect_defaults(&mut config, text);

    assert_eq!(config.get_keepalives_idle(), Duration::from_secs(300));
    assert_eq!(
        config.get_tcp_user_timeout(),
        Some(&Duration::from_secs(45))
    );
    assert_eq!(config.get_keepalives_retries(), Some(4));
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
    let config = DbConfig::Redshift {
        use_uri: true,
        uri: Some(uri.to_string()),
        host: String::new(),
        port: 5439,
        user: String::new(),
        database: String::new(),
        ssl_mode: None,
        ssl_root_cert_path: None,
        ssl_client_cert_path: None,
        ssl_client_key_path: None,
        ssh_tunnel: None,
        ssh_tunnel_profile_id: None,
    };
    RedshiftDriver::new().connect(&ConnectionProfile::new("limit", config))
}
