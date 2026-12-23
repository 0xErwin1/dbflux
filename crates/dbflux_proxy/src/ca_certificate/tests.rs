#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;

use dbflux_core::{DbError, ProxyKind, ProxyProfile};
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ServerConfig, ServerConnection, StreamOwned};
use tempfile::TempDir;

use super::{ProxyCaError, load_proxy_ca_certificates};
use crate::{ProxyProtocol, ProxyTunnel, ProxyTunnelConfig};

struct Authority {
    /// Only the unix tests write the authority's certificate to a file.
    #[cfg(unix)]
    certificate_text: String,
    issuer: Issuer<'static, KeyPair>,
}

fn authority(name: &str) -> Authority {
    let mut params = CertificateParams::new(Vec::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    params.distinguished_name.push(DnType::CommonName, name);
    let signing = KeyPair::generate().unwrap();
    #[cfg(unix)]
    let certificate = params.self_signed(&signing).unwrap();
    Authority {
        #[cfg(unix)]
        certificate_text: certificate.pem(),
        issuer: Issuer::new(params, signing),
    }
}

/// An HTTPS proxy on localhost whose certificate `authority` signed. It
/// accepts every CONNECT.
fn https_proxy(authority: &Authority) -> u16 {
    let params = CertificateParams::new(vec!["127.0.0.1".to_string()]).unwrap();
    let signing = KeyPair::generate().unwrap();
    let certificate = params.signed_by(&signing, &authority.issuer).unwrap();
    let chain: Vec<CertificateDer<'static>> = vec![certificate.der().clone()];
    let server_identity = PrivateKeyDer::try_from(signing.serialize_der()).unwrap();
    let config = Arc::new(
        ServerConfig::builder_with_provider(
            Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        )
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(chain, server_identity)
        .unwrap(),
    );

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        for socket in listener.incoming().flatten() {
            let session = ServerConnection::new(config.clone()).unwrap();
            accept_connect(StreamOwned::new(session, socket));
        }
    });
    port
}

/// Answers one CONNECT with 200. A client that rejects the certificate ends
/// the read, which is what the refusal tests expect.
fn accept_connect(mut stream: impl Read + Write) {
    let mut request = Vec::new();
    let mut byte = [0_u8; 1];
    while !request.ends_with(b"\r\n\r\n") {
        match stream.read(&mut byte) {
            Ok(1) => request.push(byte[0]),
            _ => return,
        }
    }
    let reply = b"HTTP/1.1 200 Connection established\r\n\r\n";
    if stream.write_all(reply).is_ok() {
        stream.flush().ok();
    }
}

fn write_file(directory: &TempDir, name: &str, content: &str) -> PathBuf {
    let path = directory.path().join(name);
    std::fs::write(&path, content).unwrap();
    path
}

fn profile(kind: ProxyKind, port: u16, ca: Option<&Path>) -> ProxyProfile {
    let mut profile = ProxyProfile::new("corp", kind);
    profile.host = "127.0.0.1".to_string();
    profile.port = port;
    profile.ca_certificate_path = ca.map(|path| path.display().to_string());
    profile
}

fn start(profile: &ProxyProfile) -> Result<ProxyTunnel, DbError> {
    let config = ProxyTunnelConfig::from_profile(profile, None);
    ProxyTunnel::start(config, "db.internal".to_string(), 5432)
}

fn start_error(profile: &ProxyProfile) -> String {
    match start(profile) {
        Ok(_) => panic!("the tunnel must not start"),
        Err(error) => error.to_string(),
    }
}

#[cfg(target_os = "linux")]
#[test]
fn https_proxy_with_a_private_ca_connects_with_its_file() {
    let directory = TempDir::new().unwrap();
    let authority = authority("corp root");
    let port = https_proxy(&authority);
    let ca = write_file(&directory, "ca.crt", &authority.certificate_text);

    start(&profile(ProxyKind::Https, port, Some(&ca))).expect("the private CA is trusted");
}

#[cfg(target_os = "linux")]
#[test]
fn every_certificate_of_a_bundle_is_trusted() {
    let directory = TempDir::new().unwrap();
    let other = authority("other root");
    let authority = authority("corp root");
    let port = https_proxy(&authority);
    let bundle = format!("{}{}", other.certificate_text, authority.certificate_text);
    let ca = write_file(&directory, "bundle.crt", &bundle);

    assert_eq!(
        load_proxy_ca_certificates(&ca.display().to_string()).map(|found| found.len()),
        Ok(2)
    );
    start(&profile(ProxyKind::Https, port, Some(&ca))).expect("the second CA is trusted");
}

#[test]
fn https_proxy_with_a_private_ca_is_refused_without_its_file() {
    let authority = authority("corp root");
    let port = https_proxy(&authority);

    let message = start_error(&profile(ProxyKind::Https, port, None));

    assert!(message.contains("TLS handshake"), "{message}");
}

#[test]
fn an_unusable_ca_file_fails_the_connection_and_names_the_proxy_and_path() {
    let directory = TempDir::new().unwrap();
    let authority = authority("corp root");
    let port = https_proxy(&authority);
    let missing = directory.path().join("missing.crt");
    let notes = write_file(&directory, "notes.txt", "not a certificate\n");

    for path in [&missing, &notes] {
        let message = start_error(&profile(ProxyKind::Https, port, Some(path)));

        assert!(message.contains("'corp'"), "{message}");
        assert!(message.contains(&path.display().to_string()), "{message}");
        assert!(message.contains("Settings > Proxies"), "{message}");
    }
}

#[test]
fn http_and_socks5_proxies_ignore_the_ca_path() {
    let directory = TempDir::new().unwrap();
    let missing = directory.path().join("missing.crt");

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        for socket in listener.incoming().flatten() {
            accept_connect(socket);
        }
    });
    start(&profile(ProxyKind::Http, port, Some(&missing))).expect("HTTP ignores the field");

    let socks =
        ProxyTunnelConfig::from_profile(&profile(ProxyKind::Socks5, port, Some(&missing)), None);
    assert!(matches!(socks.protocol, ProxyProtocol::Socks5));
}

#[test]
fn a_file_without_a_certificate_is_rejected() {
    let directory = TempDir::new().unwrap();
    let other_block = "-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----\n";

    for (name, content) in [("empty.crt", ""), ("other.txt", other_block)] {
        let path = write_file(&directory, name, content);

        assert_eq!(
            load_proxy_ca_certificates(&path.display().to_string()),
            Err(ProxyCaError::NoCertificate),
            "{name}"
        );
    }
}

#[test]
fn an_unreadable_or_broken_file_is_rejected_with_its_reason() {
    let directory = TempDir::new().unwrap();
    let broken = write_file(
        &directory,
        "broken.crt",
        "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
    );

    for path in [
        directory.path().join("missing.crt"),
        directory.path().to_path_buf(),
        broken,
    ] {
        let error = load_proxy_ca_certificates(&path.display().to_string());

        assert!(
            matches!(&error, Err(ProxyCaError::Unreadable(reason)) if !reason.is_empty()),
            "{path:?}: {error:?}"
        );
    }
}

#[cfg(unix)]
#[test]
fn the_dialer_trusts_the_proxys_ca_file_and_reports_an_unusable_one() {
    use dbflux_core::StreamDialer;

    use crate::dial::ProxyDialer;

    let directory = TempDir::new().unwrap();
    let authority = authority("corp root");
    let port = https_proxy(&authority);
    let ca = write_file(&directory, "ca.crt", &authority.certificate_text);

    let dialer = |path| ProxyDialer::from_profile(&profile(ProxyKind::Https, port, path), None);

    let trusting = dialer(Some(ca.as_path())).expect("the file is usable");
    assert!(trusting.dial("db.internal", 5432).is_ok());

    let untrusting = dialer(None).expect("no file is needed to build the dialer");
    assert!(untrusting.dial("db.internal", 5432).is_err());

    let missing = directory.path().join("missing.crt");
    let message = match dialer(Some(missing.as_path())) {
        Ok(_) => panic!("an unusable file must be refused"),
        Err(error) => error.to_string(),
    };
    assert!(message.contains("'corp'"), "{message}");
    assert!(
        message.contains(&missing.display().to_string()),
        "{message}"
    );
    assert!(message.contains("Settings > Proxies"), "{message}");
}
