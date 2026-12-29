//! A profile that goes through a proxy or an SSH tunnel is connected over a
//! stream the daemon provides, never through a local listener (C1', C6): the
//! proxy row and its password come from the daemon's own storage, `no_proxy`
//! is honoured, and what the daemon cannot verify is refused with its reason.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::mpsc::{self, Receiver};
use std::time::Duration;

use dbflux_core::{ProxyKind, own_listening_tcp_sockets};
use serde_json::json;

use super::harness::{FakeDatabase, Harness, ProfileSetup, ProxyRow};

/// A proxy that records the head of each request it receives and answers it
/// with `answer`. The TLS flavour is an HTTPS proxy with a certificate for
/// `127.0.0.1` from a CA of its own, which the daemon is configured to trust.
pub(super) struct FakeProxy {
    pub(super) port: u16,
    requests: Receiver<String>,
    ca_pem: Option<String>,
}

/// One connection of the fake: reads the request head, reports it, answers.
fn serve_connection<S: Read + Write>(
    mut stream: S,
    sender: &mpsc::Sender<String>,
    answer: &'static str,
) {
    let mut head = Vec::new();
    let mut byte = [0_u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if stream.read_exact(&mut byte).is_err() {
            return;
        }
        head.push(byte[0]);
    }
    sender
        .send(String::from_utf8_lossy(&head).into_owned())
        .ok();
    stream.write_all(answer.as_bytes()).ok();
    stream.flush().ok();
    // Holds the stream the way a relay would, until the daemon's driver lets
    // go of it.
    let mut sink = [0_u8; 64];
    while stream.read(&mut sink).is_ok_and(|count| count > 0) {}
}

fn tls_server_config() -> (std::sync::Arc<rustls::ServerConfig>, String) {
    let mut ca_params = rcgen::CertificateParams::new(Vec::new()).expect("CA params");
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![
        rcgen::KeyUsagePurpose::KeyCertSign,
        rcgen::KeyUsagePurpose::CrlSign,
    ];
    let ca_key = rcgen::KeyPair::generate().expect("CA key");
    let ca = ca_params.self_signed(&ca_key).expect("CA certificate");
    let issuer = rcgen::Issuer::new(ca_params, ca_key);
    let key = rcgen::KeyPair::generate().expect("proxy key");
    let certificate = rcgen::CertificateParams::new(vec!["127.0.0.1".to_string()])
        .expect("proxy params")
        .signed_by(&key, &issuer)
        .expect("proxy certificate");
    let config = rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .expect("protocol versions")
    .with_no_client_auth()
    .with_single_cert(
        vec![certificate.der().clone()],
        rustls::pki_types::PrivateKeyDer::try_from(key.serialize_der()).expect("key"),
    )
    .expect("server config");
    (std::sync::Arc::new(config), ca.pem())
}

impl FakeProxy {
    fn answering_tls(answer: &'static str) -> Self {
        let (config, ca_pem) = tls_server_config();
        Self::start(answer, Some((config, ca_pem)))
    }

    pub(super) fn start(
        answer: &'static str,
        tls: Option<(std::sync::Arc<rustls::ServerConfig>, String)>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind the fake proxy");
        let port = listener.local_addr().expect("address").port();
        let (sender, requests) = mpsc::channel();
        let (config, ca_pem) = match tls {
            Some((config, ca_pem)) => (Some(config), Some(ca_pem)),
            None => (None, None),
        };
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let sender = sender.clone();
                let config = config.clone();
                std::thread::spawn(move || match config {
                    Some(config) => {
                        let Ok(connection) = rustls::ServerConnection::new(config) else {
                            return;
                        };
                        serve_connection(
                            rustls::StreamOwned::new(connection, stream),
                            &sender,
                            answer,
                        );
                    }
                    None => serve_connection(stream, &sender, answer),
                });
            }
        });
        Self {
            port,
            requests,
            ca_pem,
        }
    }

    pub(super) fn established() -> Self {
        Self::answering_tls("HTTP/1.1 200 Connection established\r\n\r\n")
    }

    pub(super) fn request(&self) -> String {
        self.requests
            .recv_timeout(Duration::from_secs(5))
            .expect("the proxy received a request")
    }

    fn saw_nothing(&self) -> bool {
        self.requests
            .recv_timeout(Duration::from_millis(300))
            .is_err()
    }
}

pub(super) async fn through(row: ProxyRow, setup: ProfileSetup) -> Harness {
    Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            proxy_row: Some(row),
            ..setup
        },
    )
    .await
}

pub(super) fn basic_row(proxy: &FakeProxy) -> ProxyRow {
    ProxyRow {
        kind: ProxyKind::Https,
        ca_pem: proxy.ca_pem.clone(),
        port: proxy.port,
        username: Some("alice"),
        password: Some("s3cret-proxy-password"),
        ..ProxyRow::default()
    }
}

#[tokio::test]
async fn a_proxied_profile_connects_through_the_proxy_with_its_stored_password() {
    let proxy = FakeProxy::established();
    let harness = through(basic_row(&proxy), ProfileSetup::default()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let listening_before = own_listening_tcp_sockets();

    let answer = peer.execute(&session, "SELECT 1").await;

    assert_ne!(answer["type"], "error", "{answer}");
    assert_eq!(harness.database.executed().len(), 1);
    let request = proxy.request();
    assert!(
        request.starts_with("CONNECT localhost:5432 HTTP/1.1"),
        "{request}"
    );
    // base64("alice:s3cret-proxy-password")
    assert!(
        request.contains("Proxy-Authorization: Basic YWxpY2U6czNjcmV0LXByb3h5LXBhc3N3b3Jk"),
        "{request}"
    );
    let transported = harness.database.transported.lock().expect("transported");
    assert_eq!(transported.len(), 1, "the driver was given the stream");
    assert_eq!(
        transported[0].dialled,
        Ok(()),
        "the proxy opened the tunnel"
    );
    assert_eq!(
        transported[0].password, None,
        "the proxy's password goes to the proxy, never to the database driver"
    );
    assert_eq!(transported[0].profile.proxy_profile_id, None);
    assert_eq!(transported[0].profile.access_kind, None);
    assert!(
        transported[0]
            .route
            .starts_with("HTTPS CONNECT proxy 127.0.0.1:")
    );
    assert_eq!(
        harness
            .database
            .own_connects
            .load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the driver opened no connection of its own"
    );
    assert_eq!(
        own_listening_tcp_sockets(),
        listening_before,
        "the daemon bound no listening socket for the hop"
    );
}

#[tokio::test]
async fn the_hop_is_audited_without_its_credentials() {
    let proxy = FakeProxy::established();
    let harness = through(basic_row(&proxy), ProfileSetup::default()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    peer.execute(&session, "SELECT 1").await;

    let rows = harness.audit_rows().await;
    let hop = rows
        .iter()
        .find(|row| row.action.as_deref() == Some("egress_hop"))
        .expect("the hop was audited");

    let summary = hop.summary.clone().expect("a summary");
    assert!(summary.contains("operator-uid-4242"), "{summary}");
    assert!(summary.contains("localhost"), "{summary}");
    assert!(
        summary.contains(&format!("HTTPS CONNECT proxy 127.0.0.1:{}", proxy.port)),
        "{summary}"
    );
    let everything = format!("{hop:?}");
    for secret in ["s3cret-proxy-password", "alice", "YWxpY2U6"] {
        assert!(
            !everything.contains(secret),
            "{secret} leaked into {everything}"
        );
    }
}

#[tokio::test]
async fn bad_proxy_credentials_are_refused_and_the_password_is_never_echoed() {
    let proxy = FakeProxy::answering_tls(
        "HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"corp\"\r\n\r\n",
    );
    let harness = through(basic_row(&proxy), ProfileSetup::default()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT 1").await;

    assert_eq!(answer["type"], "error", "{answer}");
    assert_eq!(answer["code"], "connect_failed", "{answer}");
    let message = answer["message"].as_str().expect("a message");
    assert!(message.contains("credentials"), "{message}");
    assert!(!message.contains("s3cret-proxy-password"), "{message}");
    assert!(harness.database.executed().is_empty());
}

#[tokio::test]
async fn a_locked_store_refuses_with_the_unlock_guidance_before_the_proxy_is_dialled() {
    let proxy = FakeProxy::established();
    let harness = through(
        ProxyRow {
            store_locked: true,
            ..basic_row(&proxy)
        },
        ProfileSetup::default(),
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT 1").await;

    assert_eq!(answer["code"], "secrets_locked", "{answer}");
    assert!(proxy.saw_nothing(), "the proxy was never dialled");
    assert!(harness.database.executed().is_empty());
}

#[tokio::test]
async fn a_target_the_no_proxy_list_matches_connects_directly() {
    let proxy = FakeProxy::established();
    let harness = through(
        ProxyRow {
            no_proxy: Some("localhost, .internal"),
            ..basic_row(&proxy)
        },
        ProfileSetup::default(),
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT 1").await;

    assert_ne!(answer["type"], "error", "{answer}");
    assert!(
        proxy.saw_nothing(),
        "no_proxy keeps the proxy out of the way"
    );
    assert!(
        harness
            .database
            .transported
            .lock()
            .expect("transported")
            .is_empty()
    );
    assert_eq!(
        harness
            .database
            .own_connects
            .load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the connection is direct, with the proxy taken out of the profile"
    );
}

#[tokio::test]
async fn a_disabled_proxy_is_refused_instead_of_connecting_directly() {
    let proxy = FakeProxy::established();
    let harness = through(
        ProxyRow {
            enabled: false,
            ..basic_row(&proxy)
        },
        ProfileSetup::default(),
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT 1").await;

    assert_eq!(answer["code"], "egress_unverifiable", "{answer}");
    assert!(
        answer["message"]
            .as_str()
            .is_some_and(|m| m.contains("disabled")),
        "{answer}"
    );
    assert!(proxy.saw_nothing());
}

#[tokio::test]
async fn a_login_over_plain_http_is_refused_with_its_reason_before_the_proxy_is_dialled() {
    let proxy = FakeProxy::established();
    let harness = through(
        ProxyRow {
            kind: ProxyKind::Http,
            ca_pem: None,
            ..basic_row(&proxy)
        },
        ProfileSetup::default(),
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT 1").await;

    assert_eq!(answer["code"], "egress_unverifiable", "{answer}");
    let message = answer["message"].as_str().expect("a message");
    assert!(
        message.contains("clear") && message.contains("HTTPS"),
        "{message}"
    );
    assert!(!message.contains("s3cret-proxy-password"), "{message}");
    assert!(proxy.saw_nothing());
}

#[tokio::test]
async fn a_login_over_plain_http_is_refused_before_a_locked_store_is_read() {
    for kind in [ProxyKind::Http, ProxyKind::Socks5] {
        let proxy = FakeProxy::established();
        let harness = through(
            ProxyRow {
                kind,
                ca_pem: None,
                store_locked: true,
                ..basic_row(&proxy)
            },
            ProfileSetup::default(),
        )
        .await;
        let mut peer = harness.full_peer().await;
        let session = peer.open_session(&harness.profile_id).await;

        let answer = peer.execute(&session, "SELECT 1").await;

        assert_eq!(
            answer["code"], "egress_unverifiable",
            "a login in clear is refused whatever the store's state: {answer}"
        );
        let message = answer["message"].as_str().expect("a message");
        assert!(
            message.contains("clear") && message.contains("HTTPS"),
            "{message}"
        );
        assert!(proxy.saw_nothing());
    }
}

#[tokio::test]
async fn a_login_over_socks5_is_refused_with_its_reason_before_the_proxy_is_dialled() {
    let proxy = FakeProxy::established();
    let harness = through(
        ProxyRow {
            kind: ProxyKind::Socks5,
            ca_pem: None,
            ..basic_row(&proxy)
        },
        ProfileSetup::default(),
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT 1").await;

    assert_eq!(answer["code"], "egress_unverifiable", "{answer}");
    let message = answer["message"].as_str().expect("a message");
    assert!(
        message.contains("SOCKS5") && message.contains("clear"),
        "{message}"
    );
    assert!(proxy.saw_nothing());
}

#[tokio::test]
async fn an_https_proxy_the_daemon_does_not_trust_is_refused_before_any_login_is_sent() {
    let proxy = FakeProxy::established();
    let harness = through(
        ProxyRow {
            ca_pem: None,
            ..basic_row(&proxy)
        },
        ProfileSetup::default(),
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT 1").await;

    assert_eq!(answer["code"], "connect_failed", "{answer}");
    let message = answer["message"].as_str().expect("a message");
    assert!(message.contains("certificate"), "{message}");
    assert!(!message.contains("s3cret-proxy-password"), "{message}");
    assert!(proxy.saw_nothing(), "no CONNECT reached the proxy");
}

/// Runs one statement through `row` and returns the daemon's answer.
async fn answer_through(row: ProxyRow) -> serde_json::Value {
    let harness = through(row, ProfileSetup::default()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    peer.execute(&session, "SELECT 1").await
}

fn server_ca_file(pem: &str, mode: u32) -> (tempfile::TempDir, String) {
    use std::os::unix::fs::PermissionsExt;

    let directory = tempfile::tempdir().expect("scratch");
    let path = directory.path().join("corp-ca.pem");
    std::fs::write(&path, pem).expect("write the CA");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).expect("mode");
    let path = path.to_str().expect("utf-8").to_string();
    (directory, path)
}

fn unrelated_ca() -> String {
    tls_server_config().1
}

#[tokio::test]
async fn the_ca_a_copy_stored_is_trusted_for_the_proxy_hop() {
    let proxy = FakeProxy::established();

    let answer = answer_through(ProxyRow {
        ca_pem: None,
        stored_ca: proxy.ca_pem.clone(),
        ..basic_row(&proxy)
    })
    .await;

    assert_ne!(answer["type"], "error", "{answer}");
    assert!(proxy.request().starts_with("CONNECT localhost:5432"));
}

#[tokio::test]
async fn a_ca_file_on_the_server_is_trusted_for_the_proxy_hop() {
    let proxy = FakeProxy::established();
    let (_directory, path) = server_ca_file(proxy.ca_pem.as_deref().expect("CA"), 0o644);

    let answer = answer_through(ProxyRow {
        ca_pem: None,
        ca_path: Some(path),
        ..basic_row(&proxy)
    })
    .await;

    assert_ne!(answer["type"], "error", "{answer}");
    assert!(proxy.request().starts_with("CONNECT localhost:5432"));
}

#[tokio::test]
async fn the_operators_proxy_ca_file_still_applies_beside_the_carried_one() {
    for operator_is_right in [true, false] {
        let proxy = FakeProxy::established();
        let (right, wrong) = (proxy.ca_pem.clone(), Some(unrelated_ca()));
        let (ca_pem, stored_ca) = if operator_is_right {
            (right, wrong)
        } else {
            (wrong, right)
        };

        let answer = answer_through(ProxyRow {
            ca_pem,
            stored_ca,
            ..basic_row(&proxy)
        })
        .await;

        assert_ne!(answer["type"], "error", "{operator_is_right}: {answer}");
    }
}

#[tokio::test]
async fn a_stored_proxy_ca_needs_the_store_unlocked() {
    let proxy = FakeProxy::established();

    let answer = answer_through(ProxyRow {
        ca_pem: None,
        stored_ca: proxy.ca_pem.clone(),
        store_locked: true,
        username: None,
        password: None,
        ..basic_row(&proxy)
    })
    .await;

    assert_eq!(answer["code"], "secrets_locked", "{answer}");
    assert!(proxy.saw_nothing());
}

#[tokio::test]
async fn a_server_ca_file_that_is_not_trusted_is_refused_at_connect() {
    let proxy = FakeProxy::established();
    let (_directory, path) = server_ca_file(proxy.ca_pem.as_deref().expect("CA"), 0o666);

    let answer = answer_through(ProxyRow {
        ca_path: Some(path),
        ..basic_row(&proxy)
    })
    .await;

    let message = answer["message"].as_str().expect("a message");
    assert!(message.contains("proxy_ca"), "{answer}");
    assert!(message.contains("writable"), "{answer}");
    assert!(proxy.saw_nothing(), "nothing was dialled");
}

#[tokio::test]
async fn a_server_ca_file_without_a_certificate_is_refused_naming_it() {
    let proxy = FakeProxy::established();
    let (_directory, path) = server_ca_file("nothing here", 0o644);

    let answer = answer_through(ProxyRow {
        ca_path: Some(path),
        ..basic_row(&proxy)
    })
    .await;

    let message = answer["message"].as_str().expect("a message");
    assert!(message.contains("proxy_ca"), "{answer}");
    assert!(proxy.saw_nothing(), "nothing was dialled");
}

#[tokio::test]
async fn a_server_ca_file_larger_than_a_carried_file_is_refused_at_connect() {
    let proxy = FakeProxy::established();
    let content = format!(
        "{}{}",
        proxy.ca_pem.as_deref().expect("CA"),
        "x".repeat(64 * 1024)
    );
    let (_directory, path) = server_ca_file(&content, 0o644);

    let answer = answer_through(ProxyRow {
        ca_path: Some(path),
        ..basic_row(&proxy)
    })
    .await;

    let message = answer["message"].as_str().expect("a message");
    assert!(message.contains("proxy_ca"), "{answer}");
    assert!(message.contains("65536"), "{answer}");
    assert!(proxy.saw_nothing(), "nothing was dialled");
}

#[tokio::test]
async fn a_malformed_server_ca_file_is_not_quoted_at_connect() {
    let proxy = FakeProxy::established();
    let (_directory, path) = server_ca_file("-----BEGIN planted\n-----END planted-----\n", 0o644);

    let answer = answer_through(ProxyRow {
        ca_path: Some(path),
        ..basic_row(&proxy)
    })
    .await;

    let message = answer["message"].as_str().expect("a message");
    assert!(message.contains("proxy_ca"), "{answer}");
    assert!(!message.contains("112, 108, 97"), "{answer}");
    assert!(proxy.saw_nothing(), "nothing was dialled");
}

#[tokio::test]
async fn a_proxy_the_daemon_has_no_row_for_is_refused() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            via_proxy: true,
            with_profile_store: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT 1").await;

    assert_eq!(answer["code"], "egress_unverifiable", "{answer}");
    assert!(
        answer["message"]
            .as_str()
            .is_some_and(|m| m.contains("not on this daemon")),
        "{answer}"
    );
    assert!(harness.database.executed().is_empty());
}

#[tokio::test]
async fn a_profile_that_names_a_proxy_and_a_tunnel_is_refused_as_ambiguous() {
    let proxy = FakeProxy::established();
    let harness = through(
        basic_row(&proxy),
        ProfileSetup {
            with_tunnel: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT 1").await;

    assert_eq!(answer["code"], "egress_unverifiable", "{answer}");
    assert!(
        answer["message"]
            .as_str()
            .is_some_and(|m| m.contains("ambiguous")),
        "{answer}"
    );
    assert!(proxy.saw_nothing());
}

#[tokio::test]
async fn a_driver_that_cannot_take_a_stream_is_refused_for_a_proxy_and_for_a_tunnel() {
    for setup in [
        ProfileSetup {
            driver_without_streams: true,
            ..ProfileSetup::default()
        },
        ProfileSetup {
            driver_without_streams: true,
            with_tunnel: true,
            ..ProfileSetup::default()
        },
    ] {
        let proxy = FakeProxy::established();
        let named_tunnel = setup.with_tunnel;
        let harness = if named_tunnel {
            Harness::start_with(FakeDatabase::new(), setup).await
        } else {
            through(basic_row(&proxy), setup).await
        };
        let mut peer = harness.full_peer().await;
        let session = peer.open_session(&harness.profile_id).await;

        let answer = peer.execute(&session, "SELECT 1").await;

        assert_eq!(answer["code"], "egress_unverifiable", "{answer}");
        let message = answer["message"].as_str().expect("a message");
        assert!(message.contains("provided stream"), "{message}");
        assert!(message.contains("local port"), "{message}");
        assert!(proxy.saw_nothing(), "nothing was dialled");
        assert!(harness.database.executed().is_empty());
    }
}

#[tokio::test]
async fn the_schema_calls_refuse_a_proxied_profile_the_same_way() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            via_proxy: true,
            driver_without_streams: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer
        .call(json!({"op": "list_databases", "session_id": session}))
        .await;

    assert_eq!(answer["code"], "egress_unverifiable", "{answer}");
    assert_eq!(harness.database.catalog_calls(), 0);
}

#[tokio::test]
async fn a_tunnel_the_bastion_refuses_fails_the_connect_and_opens_no_listener() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            with_tunnel: true,
            unlocked_store: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let listening_before = own_listening_tcp_sockets();

    let answer = peer.execute(&session, "SELECT 1").await;

    assert_eq!(answer["code"], "connect_failed", "{answer}");
    assert!(
        answer["message"]
            .as_str()
            .is_some_and(|m| m.contains("127.0.0.1:1")),
        "the refusal names the bastion: {answer}"
    );
    assert_eq!(own_listening_tcp_sockets(), listening_before);
    assert!(harness.database.executed().is_empty());
}

#[tokio::test]
async fn a_tunnel_that_needs_its_stored_password_refuses_while_the_store_is_locked() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            with_tunnel: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT 1").await;

    assert_eq!(answer["code"], "secrets_locked", "{answer}");
}

#[tokio::test]
async fn startup_hardening_records_why_an_ambiguous_profile_does_not_connect() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            via_proxy: true,
            with_tunnel: true,
            ..ProfileSetup::default()
        },
    )
    .await;

    crate::daemon::egress::harden_loaded_profiles(&harness.server.state).await;

    let manager = harness.server.state.profile_manager.read().await;
    let id = harness.profile_id.parse().expect("a profile id");
    assert!(
        manager
            .profile_load_error(id)
            .is_some_and(|error| error.contains("ambiguous")),
        "the agent path reads this error and refuses the profile"
    );
    assert_eq!(manager.profiles.len(), 1, "the profile is kept");
    assert!(
        matches!(
            harness.server.state.egress,
            dbflux_core::EgressMode::Daemon(Some(_))
        ),
        "the transport lives on the state, so rebuilding the profiles cannot drop it"
    );
}

#[tokio::test]
async fn a_daemon_without_an_egress_transport_never_connects_a_profile_that_names_a_hop() {
    let proxy = FakeProxy::established();
    let harness = through(
        basic_row(&proxy),
        ProfileSetup {
            without_egress_transport: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT 1").await;

    assert_eq!(answer["code"], "egress_unverifiable", "{answer}");
    assert!(proxy.saw_nothing());
    assert_eq!(
        harness
            .database
            .own_connects
            .load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the driver was not left to open the hop itself"
    );
}
