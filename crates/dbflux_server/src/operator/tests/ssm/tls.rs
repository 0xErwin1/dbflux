//! TLS over the tunnel's stream, through the real PostgreSQL driver.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::mpsc;

use dbflux_core::{DaemonEgressMode, DbConfig, DbDriver, EgressPlan};

use super::super::harness::{Harness, ProfileSetup};
use super::fake_cli::{BOUND, Cli, SIGNED_IN, assert_gone, isolated};
use super::{HOST, daemon};

/// What the fake database saw of one client.
#[derive(Debug, PartialEq, Eq)]
enum Seen {
    /// The client's startup message, over TLS or not.
    Startup {
        tls: bool,
    },
    HandshakeFailed,
}

/// Answers a PostgreSQL startup with an error that names this server, after a
/// TLS handshake when the client asks for one. `first` is what was read of it.
fn answer(first: &[u8], stream: &mut (impl Read + Write)) -> bool {
    let mut input = first.chain(&mut *stream);
    let mut length = [0_u8; 4];
    if input.read_exact(&mut length).is_err() {
        return false;
    }
    let mut rest = vec![0_u8; (u32::from_be_bytes(length) as usize).saturating_sub(4)];
    if input.read_exact(&mut rest).is_err() {
        return false;
    }
    let fields = b"SFATAL\0VFATAL\0C28000\0Mthe fake database was reached\0\0";
    let mut reply = vec![b'E'];
    reply.extend((fields.len() as u32 + 4).to_be_bytes());
    reply.extend(fields);
    stream
        .write_all(&reply)
        .and_then(|()| stream.flush())
        .is_ok()
}

/// A CA file and a database whose certificate names `certificate_name`.
fn fake_database(home: &Path, certificate_name: &str) -> (PathBuf, mpsc::Receiver<Seen>) {
    let mut ca_params = rcgen::CertificateParams::new(Vec::new()).expect("CA params");
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "DBFlux test CA");
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![
        rcgen::KeyUsagePurpose::KeyCertSign,
        rcgen::KeyUsagePurpose::CrlSign,
    ];
    let ca_key = rcgen::KeyPair::generate().expect("CA key");
    let ca = ca_params.self_signed(&ca_key).expect("the CA");
    let issuer = rcgen::Issuer::new(ca_params, ca_key);
    let key = rcgen::KeyPair::generate().expect("a key");
    let certificate = rcgen::CertificateParams::new(vec![certificate_name.to_string()])
        .expect("certificate params")
        .signed_by(&key, &issuer)
        .expect("the certificate");
    let config = Arc::new(
        rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_no_client_auth()
        .with_single_cert(
            vec![certificate.der().clone()],
            rustls::pki_types::PrivateKeyDer::Pkcs8(key.serialize_der().into()),
        )
        .expect("a server config"),
    );
    let ca_file = home.join("ca.pem");
    std::fs::write(&ca_file, ca.pem()).expect("the CA file");
    std::fs::set_permissions(&ca_file, std::fs::Permissions::from_mode(0o600)).expect("private");

    let listener = TcpListener::bind("127.0.0.1:0").expect("the database's port");
    let address = listener.local_addr().expect("an address");
    std::fs::write(home.join("state/target"), address.to_string()).expect("the target");
    let (seen, clients) = mpsc::channel();
    std::thread::spawn(move || {
        const SSL_REQUEST: [u8; 8] = [0, 0, 0, 8, 4, 210, 22, 47];
        for mut client in listener.incoming().flatten() {
            client.set_read_timeout(Some(BOUND)).expect("a timeout");
            let mut first = [0_u8; 8];
            if client.read_exact(&mut first).is_err() {
                continue;
            }
            let outcome = if first == SSL_REQUEST {
                let ready = client.write_all(b"S").is_ok();
                let mut tls = rustls::ServerConnection::new(Arc::clone(&config)).expect("TLS");
                let mut stream = rustls::Stream::new(&mut tls, &mut client);
                if ready && answer(&[], &mut stream) {
                    Seen::Startup { tls: true }
                } else {
                    Seen::HandshakeFailed
                }
            } else if answer(&first, &mut client) {
                Seen::Startup { tls: false }
            } else {
                continue;
            };
            if seen.send(outcome).is_err() {
                break;
            }
        }
    });
    (ca_file, clients)
}

/// Plans the profile as every connect path does and connects it with the real
/// driver; returns the driver's error, which the fake database always causes.
async fn connect_with_postgres(harness: &Harness, ssl_mode: &str, ca_file: &Path) -> String {
    let mut profile = harness.server.state.profile_manager.read().await.profiles[0].clone();
    if let DbConfig::Postgres {
        ssl_mode: mode,
        ssl_root_cert_path,
        ..
    } = &mut profile.config
    {
        *mode = Some(ssl_mode.to_string());
        *ssl_root_cert_path = Some(ca_file.display().to_string());
    }
    if ssl_mode == "disable" {
        crate::daemon::egress::admit_profile(
            &harness.server.state.driver_registry,
            &mut profile,
            DaemonEgressMode::Relaxed,
        )
        .expect("relaxed serves it");
    } else {
        crate::daemon::egress::harden_profile(&mut profile).expect("strict serves it");
    }
    let transport = harness
        .server
        .state
        .egress
        .transport_for(&profile)
        .expect("a transport")
        .expect("a daemon");
    let connected = tokio::task::spawn_blocking(move || {
        let EgressPlan { profile, dialer } = transport.plan(&profile, "ssm-test").expect("planned");
        let dialer = dialer.expect("a stream for the hop");
        let password = secrecy::SecretString::from("database-password");
        dbflux_driver_postgres::PostgresDriver::new()
            .connect_with_transport(&profile, Some(&password), None, dialer)
            .map(drop)
            .map_err(|error| format!("{error} {error:?}"))
    });
    tokio::time::timeout(BOUND * 2, connected)
        .await
        .expect("the connect ends")
        .expect("join")
        .expect_err("the fake database refuses every client")
}

async fn tls_case(
    mode: DaemonEgressMode,
    certificate_name: &str,
    ssl_mode: &str,
) -> Option<(String, Seen)> {
    let home = isolated(SIGNED_IN)?;
    let (ca_file, clients) = fake_database(&home, certificate_name);
    let harness = daemon(ProfileSetup {
        egress_mode: mode,
        ..ProfileSetup::default()
    })
    .await;

    let error = connect_with_postgres(&harness, ssl_mode, &ca_file).await;

    let seen = clients
        .recv_timeout(BOUND)
        .unwrap_or_else(|_| panic!("the database saw no client: {error}"));
    assert_gone(&Cli::new(&home).groups()).await;
    Some((error, seen))
}

#[tokio::test]
async fn strict_mode_verifies_the_certificate_against_the_databases_name() {
    let Some((error, seen)) = tls_case(DaemonEgressMode::Strict, HOST, "verify-full").await else {
        return;
    };

    assert_eq!(seen, Seen::Startup { tls: true }, "{error}");
    assert!(error.contains("the fake database was reached"), "{error}");
}

#[tokio::test]
async fn strict_mode_refuses_a_certificate_for_another_name() {
    for_wrong_name("other.internal").await;
}

#[tokio::test]
async fn strict_mode_refuses_a_certificate_for_the_loopback_address() {
    for_wrong_name("127.0.0.1").await;
}

async fn for_wrong_name(certificate_name: &str) {
    let Some((error, seen)) =
        tls_case(DaemonEgressMode::Strict, certificate_name, "verify-full").await
    else {
        return;
    };

    assert_eq!(seen, Seen::HandshakeFailed, "{error}");
    assert!(!error.contains("the fake database was reached"), "{error}");
}

#[tokio::test]
async fn relaxed_mode_connects_as_the_profile_names() {
    let Some((error, seen)) = tls_case(DaemonEgressMode::Relaxed, HOST, "disable").await else {
        return;
    };

    assert_eq!(seen, Seen::Startup { tls: false }, "{error}");
}
