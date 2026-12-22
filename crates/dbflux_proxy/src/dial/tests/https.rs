//! HTTPS proxies: verified TLS to the proxy, CONNECT inside it, and the
//! database's own TLS inside the tunnel.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::os::fd::AsRawFd;
use std::thread;
use std::time::Duration;

use dbflux_core::{ProvidedStream, ProxyAuth, ProxyKind, StreamDialer};

use super::super::{PlatformRoots, ProxyDialer};
use super::{basic, error_text, profile, secret};

#[path = "../../../tests/support/https_fakes.rs"]
mod fakes;
use fakes::*;

fn https_profile(port: u16, auth: ProxyAuth) -> dbflux_core::ProxyProfile {
    let mut proxy = profile(ProxyKind::Https, port, auth);
    proxy.host = "localhost".to_string();
    proxy
}

struct Rig {
    proxy_authority: Authority,
    target_authority: Authority,
}

fn rig() -> Rig {
    Rig {
        proxy_authority: authority("proxy test CA"),
        target_authority: authority("database test CA"),
    }
}

// --- the tunnel -------------------------------------------------------------

#[test]
fn an_https_proxy_is_verified_and_the_database_tls_runs_inside_the_tunnel() {
    let rig = rig();
    let target = FakeTarget::spawn(server_config(identity(
        &rig.target_authority,
        "db.internal",
    )));
    let proxy = FakeHttpsProxy::spawn(identity(&rig.proxy_authority, "localhost"), target.port, 1);
    let dialer = ProxyDialer::from_profile(&https_profile(proxy.port, ProxyAuth::None), None)
        .unwrap()
        .with_extra_root_certificates_pem(rig.proxy_authority.certificate_pem.as_bytes())
        .unwrap();

    let stream = dialer.dial("db.internal", 5432).unwrap();
    assert!(
        matches!(stream, ProvidedStream::Unix(_)),
        "the driver gets one end of a socket pair, not a TCP socket: {stream:?}"
    );
    let answer = run_database_session(
        stream,
        database_client_config(&rig.target_authority),
        "db.internal",
    )
    .unwrap();

    assert_eq!(answer, b"pong");
    let proxy_saw = proxy.finish();
    assert_eq!(
        proxy_saw.sni.as_deref(),
        Some("localhost"),
        "the proxy is dialled by its own host name"
    );
    assert!(
        proxy_saw
            .request_head
            .starts_with("CONNECT db.internal:5432 HTTP/1.1\r\n"),
        "{}",
        proxy_saw.request_head
    );
    let target_saw = target.finish();
    assert_eq!(
        target_saw.sni.as_deref(),
        Some("db.internal"),
        "the database sees its own ClientHello with its own name"
    );
    assert_eq!(target_saw.received, b"ping");
    assert_eq!(
        proxy_saw.relayed_from_client.first(),
        Some(&0x16),
        "what the proxy relays is the database's TLS handshake, not plaintext"
    );
    assert!(
        !proxy_saw
            .relayed_from_client
            .windows(4)
            .any(|window| window == b"ping"),
        "the database traffic stays encrypted for the proxy"
    );
}

#[test]
fn the_login_travels_inside_the_proxy_tls_and_never_on_the_wire() {
    let rig = rig();
    let target = FakeTarget::spawn(server_config(identity(
        &rig.target_authority,
        "db.internal",
    )));
    let proxy = FakeHttpsProxy::spawn(identity(&rig.proxy_authority, "localhost"), target.port, 1);
    let dialer = ProxyDialer::from_profile(
        &https_profile(proxy.port, basic("user")),
        Some(&secret("hunter2-secret")),
    )
    .unwrap()
    .with_extra_root_certificates_pem(rig.proxy_authority.certificate_pem.as_bytes())
    .unwrap();

    let stream = dialer.dial("db.internal", 5432).unwrap();
    run_database_session(
        stream,
        database_client_config(&rig.target_authority),
        "db.internal",
    )
    .unwrap();

    let encoded = crate::base64_encode(b"user:hunter2-secret");
    let proxy_saw = proxy.finish();
    assert!(
        proxy_saw
            .request_head
            .contains(&format!("Proxy-Authorization: Basic {encoded}\r\n")),
        "the proxy gets the login once the TLS is up: {}",
        proxy_saw.request_head
    );
    let wire = String::from_utf8_lossy(&proxy_saw.wire);
    assert!(
        !wire.contains(&encoded)
            && !wire.contains("hunter2-secret")
            && !wire.contains("Proxy-Authorization"),
        "the login is not on the wire in clear"
    );
    target.finish();
}

#[test]
fn a_proxy_certificate_from_another_authority_is_refused_before_anything_is_sent() {
    let rig = rig();
    let stranger = authority("not the proxy CA");
    let proxy = FakeHttpsProxy::spawn(identity(&stranger, "localhost"), 9, 1);
    let dialer = ProxyDialer::from_profile(
        &https_profile(proxy.port, basic("user")),
        Some(&secret("hunter2-secret")),
    )
    .unwrap()
    .with_extra_root_certificates_pem(rig.proxy_authority.certificate_pem.as_bytes())
    .unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(message.contains("certificate"), "{message}");
    assert!(
        message.contains("localhost"),
        "the proxy is named: {message}"
    );
    assert!(!message.contains("hunter2-secret"), "{message}");
    let proxy_saw = proxy.finish();
    assert!(
        proxy_saw.request_head.is_empty(),
        "no CONNECT, and so no login, reaches an unverified proxy"
    );
}

#[test]
fn a_certificate_for_another_host_name_is_refused() {
    let rig = rig();
    let proxy = FakeHttpsProxy::spawn(identity(&rig.proxy_authority, "other.example"), 9, 1);
    let dialer = ProxyDialer::from_profile(&https_profile(proxy.port, ProxyAuth::None), None)
        .unwrap()
        .with_extra_root_certificates_pem(rig.proxy_authority.certificate_pem.as_bytes())
        .unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(message.contains("certificate"), "{message}");
    assert!(proxy.finish().request_head.is_empty());
}

#[test]
fn a_certificate_the_public_roots_do_not_vouch_for_is_refused_without_a_custom_ca() {
    let rig = rig();
    let proxy = FakeHttpsProxy::spawn(identity(&rig.proxy_authority, "localhost"), 9, 1);
    let dialer =
        ProxyDialer::from_profile(&https_profile(proxy.port, ProxyAuth::None), None).unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(message.contains("certificate"), "{message}");
    assert!(proxy.finish().request_head.is_empty());
}

#[test]
fn an_https_proxy_is_verified_against_the_platform_roots_too() {
    let rig = rig();
    let target = FakeTarget::spawn(server_config(identity(
        &rig.target_authority,
        "db.internal",
    )));
    let proxy = FakeHttpsProxy::spawn(identity(&rig.proxy_authority, "localhost"), target.port, 1);
    let platform = PlatformRoots::from_certificates(vec![rig.proxy_authority.certificate.clone()]);
    let dialer = ProxyDialer::from_profile(&https_profile(proxy.port, ProxyAuth::None), None)
        .unwrap()
        .with_platform_roots(&platform)
        .unwrap();

    let stream = dialer.dial("db.internal", 5432).unwrap();
    let answer = run_database_session(
        stream,
        database_client_config(&rig.target_authority),
        "db.internal",
    )
    .unwrap();

    assert_eq!(answer, b"pong");
    proxy.finish();
    target.finish();
}

#[test]
fn platform_roots_do_not_vouch_for_a_certificate_they_did_not_issue() {
    let rig = rig();
    let stranger = authority("not the proxy CA");
    let proxy = FakeHttpsProxy::spawn(identity(&rig.proxy_authority, "localhost"), 9, 1);
    let platform = PlatformRoots::from_certificates(vec![stranger.certificate.clone()]);
    let dialer = ProxyDialer::from_profile(&https_profile(proxy.port, ProxyAuth::None), None)
        .unwrap()
        .with_platform_roots(&platform)
        .unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(message.contains("certificate"), "{message}");
    assert!(proxy.finish().request_head.is_empty());
}

#[test]
fn a_dialer_without_platform_roots_does_not_trust_the_platform_store() {
    // The daemon's dialer: the private authority is in no list it consults.
    let rig = rig();
    let proxy = FakeHttpsProxy::spawn(identity(&rig.proxy_authority, "localhost"), 9, 1);
    let dialer =
        ProxyDialer::from_profile(&https_profile(proxy.port, ProxyAuth::None), None).unwrap();

    assert!(dialer.dial("db.internal", 5432).is_err());
    assert!(proxy.finish().request_head.is_empty());
}

#[test]
fn a_bad_custom_ca_is_refused_when_it_is_given() {
    let error = ProxyDialer::from_profile(&https_profile(8443, ProxyAuth::None), None)
        .unwrap()
        .with_extra_root_certificates_pem(b"this is not a certificate")
        .unwrap_err();

    assert!(error_text(error).contains("certificate"));
}

#[test]
fn a_proxy_that_answers_the_tls_handshake_with_plain_http_is_refused() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut buffer = [0_u8; 512];
        let _read = socket.read(&mut buffer);
        socket
            .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
            .ok();
    });
    let dialer = ProxyDialer::from_profile(&https_profile(port, ProxyAuth::None), None).unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(message.contains("localhost"), "{message}");
    handle.join().unwrap();
}

#[test]
fn a_cancel_dials_through_the_same_https_proxy_as_its_own_stream() {
    let rig = rig();
    let target = FakeTarget::spawn(server_config(identity(
        &rig.target_authority,
        "db.internal",
    )));
    let proxy = FakeHttpsProxy::spawn(identity(&rig.proxy_authority, "localhost"), target.port, 2);
    let dialer = ProxyDialer::from_profile(&https_profile(proxy.port, ProxyAuth::None), None)
        .unwrap()
        .with_extra_root_certificates_pem(rig.proxy_authority.certificate_pem.as_bytes())
        .unwrap();

    // The session's stream stays open while the cancel dials its own.
    let session = dialer.dial("db.internal", 5432).unwrap();
    let cancel = dialer.dial("db.internal", 5432).unwrap();
    drop(cancel);
    run_database_session(
        session,
        database_client_config(&rig.target_authority),
        "db.internal",
    )
    .unwrap();

    proxy.finish();
    target.finish();
}

// --- logs ------------------------------------------------------------------

#[test]
fn an_https_proxy_login_reaches_no_log_record() {
    super::capture::install();
    log::info!("capture-sentinel-https");
    let rig = rig();
    let target = FakeTarget::spawn(server_config(identity(
        &rig.target_authority,
        "db.internal",
    )));
    let proxy = FakeHttpsProxy::spawn(identity(&rig.proxy_authority, "localhost"), target.port, 1);
    let dialer = ProxyDialer::from_profile(
        &https_profile(proxy.port, basic("user-https")),
        Some(&secret("hunter2-https-secret")),
    )
    .unwrap()
    .with_extra_root_certificates_pem(rig.proxy_authority.certificate_pem.as_bytes())
    .unwrap();

    let stream = dialer.dial("db.internal", 5432).unwrap();
    run_database_session(
        stream,
        database_client_config(&rig.target_authority),
        "db.internal",
    )
    .unwrap();
    proxy.finish();
    target.finish();

    let encoded = crate::base64_encode(b"user-https:hunter2-https-secret");
    let records = super::capture::records();
    assert!(
        records
            .iter()
            .any(|record| record.contains("capture-sentinel-https")),
        "the capturing logger is installed"
    );
    for record in &records {
        assert!(!record.contains("hunter2-https-secret"), "{record}");
        assert!(!record.contains(&encoded), "{record}");
    }
    let route = dialer.route();
    assert_eq!(
        route.via,
        format!("HTTPS CONNECT proxy localhost:{}", proxy_port(&dialer))
    );
    assert!(!route.via.contains("hunter2") && !route.via.contains("user-https"));
}

fn proxy_port(dialer: &ProxyDialer) -> u16 {
    dialer.port
}

// --- daemon-mode refusals ---------------------------------------------------

#[test]
fn a_login_over_plain_http_is_refused_with_the_reason() {
    let error = ProxyDialer::from_profile(
        &profile(ProxyKind::Http, 3128, basic("alice-login")),
        Some(&secret("hunter2-secret")),
    )
    .unwrap_err();

    let message = error_text(error);
    assert!(message.contains("'corp'"), "{message}");
    assert!(message.contains("clear"), "{message}");
    assert!(message.contains("HTTPS"), "{message}");
    assert!(
        !message.contains("alice-login") && !message.contains("hunter2"),
        "{message}"
    );
}

#[test]
fn a_login_over_socks5_is_refused_with_the_reason() {
    let error = ProxyDialer::from_profile(
        &profile(ProxyKind::Socks5, 1080, basic("alice-login")),
        Some(&secret("hunter2-secret")),
    )
    .unwrap_err();

    let message = error_text(error);
    assert!(message.contains("'corp'"), "{message}");
    assert!(message.contains("SOCKS5"), "{message}");
    assert!(message.contains("clear"), "{message}");
    assert!(
        !message.contains("alice-login") && !message.contains("hunter2"),
        "{message}"
    );
}

#[test]
fn a_refused_login_never_opens_a_connection_to_the_proxy() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();

    let outcome = ProxyDialer::from_profile(
        &profile(ProxyKind::Http, port, basic("user")),
        Some(&secret("pw")),
    );

    assert!(outcome.is_err());
    thread::sleep(Duration::from_millis(100));
    assert!(listener.accept().is_err(), "nothing connected to the proxy");
    let _unused = listener.as_raw_fd();
}
