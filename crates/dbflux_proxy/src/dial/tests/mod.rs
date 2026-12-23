#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::unwrap_in_result
)]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use dbflux_core::secrecy::SecretString;
use dbflux_core::{DbError, ProxyAuth, ProxyKind, ProxyProfile, StreamDialer, TransportKind};
use uuid::Uuid;

use super::{ClearLoginPolicy, ProxyDialer, https_unavailable};

#[cfg(unix)]
mod https;

/// A one-connection fake proxy: `behaviour` runs on the accepted socket and
/// returns whatever the test wants to inspect afterwards.
struct FakeProxy<T> {
    port: u16,
    handle: JoinHandle<T>,
}

impl<T: Send + 'static> FakeProxy<T> {
    fn spawn(behaviour: impl FnOnce(TcpStream) -> T + Send + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind the fake proxy");
        let port = listener.local_addr().expect("address").port();
        let handle = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept");
            behaviour(stream)
        });
        Self { port, handle }
    }

    /// A fake proxy a refused dial may never reach: it waits a moment for a
    /// connection and reports what it received, which is nothing when none came.
    fn spawn_unreached(
        behaviour: impl FnOnce(TcpStream) -> Vec<u8> + Send + 'static,
    ) -> FakeProxy<Vec<u8>> {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind the fake proxy");
        listener.set_nonblocking(true).expect("non-blocking");
        let port = listener.local_addr().expect("address").port();
        let handle = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_millis(700);
            while Instant::now() < deadline {
                if let Ok((stream, _)) = listener.accept() {
                    stream.set_nonblocking(false).expect("blocking");
                    return behaviour(stream);
                }
                thread::sleep(Duration::from_millis(10));
            }
            Vec::new()
        });
        FakeProxy { port, handle }
    }

    fn finish(self) -> T {
        self.handle.join().expect("the fake proxy panicked")
    }
}

fn profile(kind: ProxyKind, port: u16, auth: ProxyAuth) -> ProxyProfile {
    ProxyProfile {
        id: Uuid::new_v4(),
        name: "corp".to_string(),
        kind,
        host: "127.0.0.1".to_string(),
        port,
        auth,
        no_proxy: None,
        enabled: true,
        save_secret: false,
        ca_certificate_path: None,
    }
}

fn basic(username: &str) -> ProxyAuth {
    ProxyAuth::Basic {
        username: username.to_string(),
    }
}

/// A dialer that sends its login on a clear-text hop, the desktop's policy.
fn allowing_clear_login(
    profile: &ProxyProfile,
    password: Option<&SecretString>,
) -> Result<ProxyDialer, DbError> {
    ProxyDialer::from_profile_with_policy(profile, password, ClearLoginPolicy::Allow)
}

fn secret(value: &str) -> SecretString {
    SecretString::from(value.to_string())
}

/// Reads an HTTP request head up to the blank line.
fn read_request_head(stream: &mut TcpStream) -> String {
    let mut head = Vec::new();
    let mut byte = [0_u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        stream.read_exact(&mut byte).expect("request byte");
        head.push(byte[0]);
    }
    String::from_utf8(head).expect("utf-8 request")
}

fn error_text(error: DbError) -> String {
    error.to_string()
}

// --- the clear-login policy ---------------------------------------------------

#[test]
fn the_strict_policy_refuses_a_login_over_a_clear_hop_before_any_dial() {
    for kind in [ProxyKind::Http, ProxyKind::Socks5] {
        let proxy = FakeProxy::<Vec<u8>>::spawn_unreached(|_| Vec::new());
        let profile = profile(kind, proxy.port, basic("user"));

        for result in [
            ProxyDialer::from_profile(&profile, Some(&secret("hunter2-secret"))),
            ProxyDialer::from_profile_with_policy(
                &profile,
                Some(&secret("hunter2-secret")),
                ClearLoginPolicy::Refuse,
            ),
        ] {
            let message = error_text(result.unwrap_err());
            assert!(message.contains("credentials are only sent over an HTTPS proxy"));
            assert!(!message.contains("hunter2-secret"), "{message}");
        }
        assert!(proxy.handle.join().unwrap().is_empty());
    }
}

#[test]
fn the_allowing_policy_still_requires_the_password_of_a_login() {
    let error =
        allowing_clear_login(&profile(ProxyKind::Http, 3128, basic("user")), None).unwrap_err();

    assert!(error_text(error).contains("needs a password"));
}

// --- HTTP CONNECT -----------------------------------------------------------

#[test]
fn http_connect_asks_for_the_real_target_and_hands_over_a_usable_stream() {
    let proxy = FakeProxy::spawn(|mut stream| {
        let head = read_request_head(&mut stream);
        stream
            .write_all(b"HTTP/1.1 200 Connection established\r\nVia: fake\r\n\r\n")
            .unwrap();
        // The target's first bytes ride on the same packet as the answer.
        stream.write_all(b"greeting").unwrap();
        let mut echoed = [0_u8; 4];
        stream.read_exact(&mut echoed).unwrap();
        stream.write_all(&echoed).unwrap();
        head
    });
    let dialer =
        ProxyDialer::from_profile(&profile(ProxyKind::Http, proxy.port, ProxyAuth::None), None)
            .unwrap();

    let mut stream = dialer.dial("db.internal", 5432).unwrap();
    let mut greeting = [0_u8; 8];
    stream.read_exact(&mut greeting).unwrap();
    assert_eq!(
        &greeting, b"greeting",
        "bytes after the header block are not consumed"
    );
    stream.write_all(b"ping").unwrap();
    let mut echoed = [0_u8; 4];
    stream.read_exact(&mut echoed).unwrap();
    assert_eq!(&echoed, b"ping");

    let head = proxy.finish();
    assert!(
        head.starts_with("CONNECT db.internal:5432 HTTP/1.1\r\n"),
        "{head}"
    );
    assert!(head.contains("Host: db.internal:5432\r\n"), "{head}");
    assert!(!head.contains("Proxy-Authorization"), "{head}");
}

#[test]
fn http_connect_sends_basic_authorization_when_the_proxy_has_a_login() {
    let proxy = FakeProxy::spawn(|mut stream| {
        let head = read_request_head(&mut stream);
        stream.write_all(b"HTTP/1.1 200 OK\r\n\r\n").unwrap();
        head
    });
    let dialer = allowing_clear_login(
        &profile(ProxyKind::Http, proxy.port, basic("user")),
        Some(&secret("pass")),
    )
    .unwrap();

    dialer.dial("db.internal", 5432).unwrap();

    let head = proxy.finish();
    // base64("user:pass")
    assert!(
        head.contains("Proxy-Authorization: Basic dXNlcjpwYXNz\r\n"),
        "{head}"
    );
}

#[test]
fn bad_proxy_credentials_are_refused_without_echoing_them() {
    let proxy = FakeProxy::spawn(|mut stream| {
        read_request_head(&mut stream);
        stream
            .write_all(
                b"HTTP/1.1 407 Proxy Authentication Required\r\n\
                  Proxy-Authenticate: Basic realm=\"corp\"\r\n\r\n",
            )
            .unwrap();
    });
    let dialer = allowing_clear_login(
        &profile(ProxyKind::Http, proxy.port, basic("user")),
        Some(&secret("hunter2-secret")),
    )
    .unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(message.contains("407"), "{message}");
    assert!(message.to_lowercase().contains("credentials"), "{message}");
    assert!(!message.contains("hunter2-secret"), "{message}");
    assert!(!message.contains("dXNlcjpo"), "{message}");
    proxy.finish();
}

#[test]
fn an_ntlm_proxy_is_refused_explicitly() {
    let proxy = FakeProxy::spawn(|mut stream| {
        read_request_head(&mut stream);
        stream
            .write_all(
                b"HTTP/1.1 407 Proxy Authentication Required\r\n\
                  Proxy-Authenticate: NTLM\r\n\r\n",
            )
            .unwrap();
    });
    let dialer = allowing_clear_login(
        &profile(ProxyKind::Http, proxy.port, basic("user")),
        Some(&secret("pass")),
    )
    .unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(message.contains("NTLM"), "{message}");
    assert!(message.contains("not supported"), "{message}");
    proxy.finish();
}

#[test]
fn a_redirect_from_the_proxy_is_refused() {
    let proxy = FakeProxy::spawn(|mut stream| {
        read_request_head(&mut stream);
        stream
            .write_all(b"HTTP/1.1 302 Found\r\nLocation: http://elsewhere.example/\r\n\r\n")
            .unwrap();
    });
    let dialer =
        ProxyDialer::from_profile(&profile(ProxyKind::Http, proxy.port, ProxyAuth::None), None)
            .unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(message.contains("302"), "{message}");
    assert!(message.to_lowercase().contains("redirect"), "{message}");
    proxy.finish();
}

#[test]
fn a_non_success_answer_is_refused_with_its_status() {
    let proxy = FakeProxy::spawn(|mut stream| {
        read_request_head(&mut stream);
        stream.write_all(b"HTTP/1.1 403 Forbidden\r\n\r\n").unwrap();
    });
    let dialer =
        ProxyDialer::from_profile(&profile(ProxyKind::Http, proxy.port, ProxyAuth::None), None)
            .unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(message.contains("403"), "{message}");
    proxy.finish();
}

#[test]
fn an_answer_that_is_not_http_is_refused() {
    let proxy = FakeProxy::spawn(|mut stream| {
        read_request_head(&mut stream);
        stream.write_all(b"SSH-2.0-OpenSSH_9.9\r\n\r\n").unwrap();
    });
    let dialer =
        ProxyDialer::from_profile(&profile(ProxyKind::Http, proxy.port, ProxyAuth::None), None)
            .unwrap();

    assert!(dialer.dial("db.internal", 5432).is_err());
    proxy.finish();
}

#[test]
fn an_unbounded_header_block_is_refused() {
    let proxy = FakeProxy::spawn(|mut stream| {
        read_request_head(&mut stream);
        stream.write_all(b"HTTP/1.1 200 OK\r\n").unwrap();
        for _ in 0..200 {
            // Ignore a reset: the dialer is expected to hang up early.
            if stream
                .write_all(b"X-Padding: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\r\n")
                .is_err()
            {
                break;
            }
        }
    });
    let dialer =
        ProxyDialer::from_profile(&profile(ProxyKind::Http, proxy.port, ProxyAuth::None), None)
            .unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(message.to_lowercase().contains("header"), "{message}");
    proxy.finish();
}

#[test]
fn a_proxy_that_never_answers_is_abandoned_at_the_deadline() {
    let (release, hold) = mpsc::channel::<()>();
    let proxy = FakeProxy::spawn(move |mut stream| {
        read_request_head(&mut stream);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = hold.recv_timeout(Duration::from_secs(10));
    });
    let dialer =
        ProxyDialer::from_profile(&profile(ProxyKind::Http, proxy.port, ProxyAuth::None), None)
            .unwrap()
            .with_handshake_timeout(Duration::from_millis(300));

    let started = Instant::now();
    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the dial must be bounded"
    );
    assert!(message.contains("handshake"), "{message}");
    drop(release);
    proxy.finish();
}

#[test]
fn a_target_that_could_split_the_request_line_is_refused_before_anything_is_sent() {
    let proxy = FakeProxy::<Vec<u8>>::spawn_unreached(|mut stream| {
        stream
            .set_read_timeout(Some(Duration::from_millis(300)))
            .unwrap();
        let mut sink = Vec::new();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = stream.read_to_end(&mut sink);
        sink
    });
    let dialer =
        ProxyDialer::from_profile(&profile(ProxyKind::Http, proxy.port, ProxyAuth::None), None)
            .unwrap();

    let result = dialer.dial("db.internal:5432\r\nX-Injected: 1", 5432);

    assert!(result.is_err());
    assert!(proxy.finish().is_empty(), "no byte may reach the proxy");
}

// --- SOCKS5 -----------------------------------------------------------------

/// Reads the SOCKS5 greeting and answers with `method`; returns the offered
/// methods.
fn socks_greeting(stream: &mut TcpStream, method: u8) -> Vec<u8> {
    let mut header = [0_u8; 2];
    stream.read_exact(&mut header).unwrap();
    assert_eq!(header[0], 5, "SOCKS version");
    let mut methods = vec![0_u8; usize::from(header[1])];
    stream.read_exact(&mut methods).unwrap();
    stream.write_all(&[5, method]).unwrap();
    methods
}

/// Reads a SOCKS5 CONNECT request and returns (atyp, address bytes, port).
fn socks_request(stream: &mut TcpStream) -> (u8, Vec<u8>, u16) {
    let mut head = [0_u8; 4];
    stream.read_exact(&mut head).unwrap();
    assert_eq!(&head[..3], &[5, 1, 0], "CONNECT, reserved zero");
    let length = match head[3] {
        1 => 4,
        4 => 16,
        3 => {
            let mut length = [0_u8; 1];
            stream.read_exact(&mut length).unwrap();
            usize::from(length[0])
        }
        other => panic!("unexpected address type {other}"),
    };
    let mut address = vec![0_u8; length];
    stream.read_exact(&mut address).unwrap();
    let mut port = [0_u8; 2];
    stream.read_exact(&mut port).unwrap();
    (head[3], address, u16::from_be_bytes(port))
}

fn socks_success(stream: &mut TcpStream) {
    stream.write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0]).unwrap();
}

#[test]
fn socks5_sends_a_host_name_for_the_proxy_to_resolve() {
    let proxy = FakeProxy::spawn(|mut stream| {
        let methods = socks_greeting(&mut stream, 0);
        let request = socks_request(&mut stream);
        socks_success(&mut stream);
        stream.write_all(b"hello").unwrap();
        (methods, request)
    });
    let dialer = ProxyDialer::from_profile(
        &profile(ProxyKind::Socks5, proxy.port, ProxyAuth::None),
        None,
    )
    .unwrap();

    let mut stream = dialer.dial("db.internal", 5432).unwrap();
    let mut hello = [0_u8; 5];
    stream.read_exact(&mut hello).unwrap();
    assert_eq!(&hello, b"hello");

    let (methods, (atyp, address, port)) = proxy.finish();
    assert_eq!(methods, vec![0], "no login configured offers no-auth only");
    assert_eq!(atyp, 3, "a name is resolved by the proxy, never locally");
    assert_eq!(address, b"db.internal");
    assert_eq!(port, 5432);
}

#[test]
fn socks5_sends_an_ip_literal_as_an_address() {
    let proxy = FakeProxy::spawn(|mut stream| {
        socks_greeting(&mut stream, 0);
        let request = socks_request(&mut stream);
        socks_success(&mut stream);
        request
    });
    let dialer = ProxyDialer::from_profile(
        &profile(ProxyKind::Socks5, proxy.port, ProxyAuth::None),
        None,
    )
    .unwrap();

    dialer.dial("10.1.2.3", 3306).unwrap();

    let (atyp, address, port) = proxy.finish();
    assert_eq!((atyp, address, port), (1, vec![10, 1, 2, 3], 3306));
}

#[test]
fn socks5_authenticates_with_the_login() {
    let proxy = FakeProxy::spawn(|mut stream| {
        let methods = socks_greeting(&mut stream, 2);
        let mut version = [0_u8; 1];
        stream.read_exact(&mut version).unwrap();
        let mut length = [0_u8; 1];
        stream.read_exact(&mut length).unwrap();
        let mut user = vec![0_u8; usize::from(length[0])];
        stream.read_exact(&mut user).unwrap();
        stream.read_exact(&mut length).unwrap();
        let mut pass = vec![0_u8; usize::from(length[0])];
        stream.read_exact(&mut pass).unwrap();
        stream.write_all(&[1, 0]).unwrap();
        socks_request(&mut stream);
        socks_success(&mut stream);
        (methods, version[0], user, pass)
    });
    let dialer = allowing_clear_login(
        &profile(ProxyKind::Socks5, proxy.port, basic("user")),
        Some(&secret("pass")),
    )
    .unwrap();

    dialer.dial("db.internal", 5432).unwrap();

    let (methods, version, user, pass) = proxy.finish();
    assert_eq!(methods, vec![0, 2]);
    assert_eq!(version, 1);
    assert_eq!(user, b"user");
    assert_eq!(pass, b"pass");
}

#[test]
fn socks5_bad_credentials_are_refused_without_echoing_them() {
    let proxy = FakeProxy::spawn(|mut stream| {
        socks_greeting(&mut stream, 2);
        let mut buffer = [0_u8; 64];
        let _ = stream.read(&mut buffer).unwrap();
        stream.write_all(&[1, 1]).unwrap();
    });
    let dialer = allowing_clear_login(
        &profile(ProxyKind::Socks5, proxy.port, basic("user")),
        Some(&secret("hunter2-secret")),
    )
    .unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(message.to_lowercase().contains("credentials"), "{message}");
    assert!(!message.contains("hunter2-secret"), "{message}");
    proxy.finish();
}

#[test]
fn socks5_with_no_acceptable_method_is_refused() {
    let proxy = FakeProxy::spawn(|mut stream| {
        socks_greeting(&mut stream, 0xff);
    });
    let dialer = ProxyDialer::from_profile(
        &profile(ProxyKind::Socks5, proxy.port, ProxyAuth::None),
        None,
    )
    .unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(message.contains("no acceptable"), "{message}");
    proxy.finish();
}

#[test]
fn socks5_that_selects_a_method_that_was_not_offered_is_refused() {
    let proxy = FakeProxy::spawn(|mut stream| {
        socks_greeting(&mut stream, 2);
    });
    let dialer = ProxyDialer::from_profile(
        &profile(ProxyKind::Socks5, proxy.port, ProxyAuth::None),
        None,
    )
    .unwrap();

    assert!(dialer.dial("db.internal", 5432).is_err());
    proxy.finish();
}

#[test]
fn socks5_failure_replies_name_the_reason() {
    let proxy = FakeProxy::spawn(|mut stream| {
        socks_greeting(&mut stream, 0);
        socks_request(&mut stream);
        stream.write_all(&[5, 5, 0, 1, 0, 0, 0, 0, 0, 0]).unwrap();
    });
    let dialer = ProxyDialer::from_profile(
        &profile(ProxyKind::Socks5, proxy.port, ProxyAuth::None),
        None,
    )
    .unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(message.contains("connection refused"), "{message}");
    proxy.finish();
}

#[test]
fn a_socks5_password_longer_than_the_protocol_allows_is_refused_before_it_is_sent() {
    let proxy = FakeProxy::spawn(|mut stream| {
        socks_greeting(&mut stream, 2);
        stream
            .set_read_timeout(Some(Duration::from_millis(500)))
            .unwrap();
        let mut sink = Vec::new();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = stream.read_to_end(&mut sink);
        sink
    });
    let long = "p".repeat(300);
    let dialer = allowing_clear_login(
        &profile(ProxyKind::Socks5, proxy.port, basic("user")),
        Some(&secret(&long)),
    )
    .unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(message.contains("255"), "{message}");
    assert!(
        proxy.finish().is_empty(),
        "the oversized password is never sent"
    );
}

// --- the dialer itself --------------------------------------------------------

#[test]
fn a_login_without_its_password_is_refused() {
    let error =
        ProxyDialer::from_profile(&profile(ProxyKind::Https, 3128, basic("alice-login")), None)
            .unwrap_err();

    let message = error_text(error);
    assert!(message.contains("no password"), "{message}");
    assert!(message.contains("'corp'"), "the proxy is named: {message}");
    assert!(
        !message.contains("alice-login"),
        "the login name is a credential and stays out of the error: {message}"
    );
}

#[test]
fn the_route_names_the_hop_and_never_the_login() {
    let dialer = allowing_clear_login(
        &profile(ProxyKind::Socks5, 1080, basic("alice")),
        Some(&secret("hunter2-secret")),
    )
    .unwrap();

    let route = dialer.route();

    assert_eq!(route.kind, TransportKind::Proxy);
    assert_eq!(route.via, "SOCKS5 proxy 127.0.0.1:1080");
    let debug = format!("{dialer:?}");
    assert!(
        !debug.contains("hunter2-secret") && !debug.contains("alice"),
        "{debug}"
    );
}

#[test]
fn a_dead_proxy_fails_to_connect_with_the_proxy_named() {
    let port = {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let dialer =
        ProxyDialer::from_profile(&profile(ProxyKind::Http, port, ProxyAuth::None), None).unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(message.contains(&format!("127.0.0.1:{port}")), "{message}");
}

// --- logging ----------------------------------------------------------------

mod capture {
    use std::sync::{Mutex, Once};

    struct Capture(Mutex<Vec<String>>);

    impl log::Log for Capture {
        fn enabled(&self, _: &log::Metadata<'_>) -> bool {
            true
        }

        fn log(&self, record: &log::Record<'_>) {
            if let Ok(mut records) = self.0.lock() {
                records.push(format!("{} {}", record.target(), record.args()));
            }
        }

        fn flush(&self) {}
    }

    static CAPTURE: Capture = Capture(Mutex::new(Vec::new()));
    static INSTALL: Once = Once::new();

    /// Installs the process-wide capturing logger once.
    pub(super) fn install() {
        INSTALL.call_once(|| {
            log::set_logger(&CAPTURE).expect("no other logger in this test binary");
            log::set_max_level(log::LevelFilter::Trace);
        });
    }

    pub(super) fn records() -> Vec<String> {
        CAPTURE.0.lock().expect("capture lock").clone()
    }
}

#[test]
fn a_proxy_password_reaches_no_log_record_whether_the_proxy_refuses_or_accepts() {
    capture::install();
    log::info!("capture-sentinel");

    let refusing = FakeProxy::spawn(|mut stream| {
        read_request_head(&mut stream);
        stream
            .write_all(
                b"HTTP/1.1 407 Proxy Authentication Required\r\n\
                  Proxy-Authenticate: Basic realm=\"corp\"\r\n\r\n",
            )
            .unwrap();
    });
    let accepting = FakeProxy::spawn(|mut stream| {
        read_request_head(&mut stream);
        stream
            .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
            .unwrap();
    });
    for port in [refusing.port, accepting.port] {
        let dialer = allowing_clear_login(
            &profile(ProxyKind::Http, port, basic("user")),
            Some(&secret("hunter2-secret")),
        )
        .unwrap();
        // The outcome is the other tests' business; this one reads the logs.
        let _outcome = dialer.dial("db.internal", 5432);
    }
    refusing.finish();
    accepting.finish();

    let encoded = crate::base64_encode(b"user:hunter2-secret");
    let records = capture::records();
    assert!(
        records
            .iter()
            .any(|record| record.contains("capture-sentinel")),
        "the capturing logger is installed: {records:?}"
    );
    for record in &records {
        assert!(!record.contains("hunter2-secret"), "{record}");
        assert!(!record.contains("dXNlcjpo"), "{record}");
        assert!(!record.contains(&encoded), "{record}");
    }
}

// --- HTTPS proxies where there is no socket pair ------------------------------

#[test]
fn the_refusal_for_an_https_proxy_names_the_proxy_and_promises_no_clear_text() {
    let message = error_text(https_unavailable("proxy.corp", 3128));

    assert!(message.contains("proxy.corp:3128"), "{message}");
    assert!(message.contains("Unix"), "{message}");
    assert!(message.contains("Nothing was sent"), "{message}");
}

#[cfg(not(unix))]
#[test]
fn an_https_proxy_is_refused_before_the_proxy_is_contacted() {
    let proxy = FakeProxy::<Vec<u8>>::spawn_unreached(|_| Vec::new());
    let dialer = ProxyDialer::from_profile(
        &profile(ProxyKind::Https, proxy.port, ProxyAuth::None),
        None,
    )
    .unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(
        message.contains("cannot be used on this platform"),
        "{message}"
    );
    assert!(proxy.handle.join().unwrap().is_empty());
}
