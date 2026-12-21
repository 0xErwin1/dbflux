//! Redis over a provided stream (C1', C6): TLS is verified against the real
//! host through the stream, strict egress decides before anything is dialled,
//! every key operation the driver offers runs over the stream, and no
//! listening socket appears.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;
#[cfg(unix)]
use std::time::{Duration, Instant};

use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    Connection, ConnectionProfile, DbConfig, DbDriver, DbError, DriverCapabilities, FormValues,
    KeyGetRequest, KeyScanRequest, QueryRequest, SshAuthMethod, SshTunnelConfig, TransportKind,
    own_listening_tcp_sockets,
};

#[cfg(unix)]
use super::connect_within;
use crate::RedisDriver;
use crate::egress::STRICT_EGRESS_TLS_SETTING;
use crate::test_support::{
    Deployment, FakeRedis, LoopbackDialer, Options, REAL_HOST, RootFile, SessionSeen,
};

fn form_profile(
    host: &str,
    ssl_mode: Option<&str>,
    root: Option<&str>,
    strict: bool,
) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "transport",
        DbConfig::Redis {
            use_uri: false,
            uri: None,
            host: host.to_string(),
            port: 6379,
            user: None,
            database: None,
            tls: false,
            ssl_mode: ssl_mode.map(str::to_string),
            ssl_root_cert_path: root.map(str::to_string),
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
            topology: None,
            sentinel_master_name: None,
            additional_nodes: None,
        },
    );
    if strict {
        profile.connection_settings = Some(FormValues::from([(
            STRICT_EGRESS_TLS_SETTING.to_string(),
            "true".to_string(),
        )]));
    }
    profile
}

fn with_config(
    mut profile: ConnectionProfile,
    change: impl FnOnce(&mut DbConfig),
) -> ConnectionProfile {
    change(&mut profile.config);
    profile
}

fn uri_profile(uri: &str, root: Option<&str>, strict: bool) -> ConnectionProfile {
    with_config(form_profile("", Some("verify"), root, strict), |config| {
        if let DbConfig::Redis {
            use_uri, uri: slot, ..
        } = config
        {
            *use_uri = true;
            *slot = Some(uri.to_string());
        }
    })
}

fn connect(
    profile: &ConnectionProfile,
    dialer: &Arc<LoopbackDialer>,
) -> Result<Box<dyn Connection>, DbError> {
    RedisDriver::new().connect_with_transport(profile, None, None, dialer.clone())
}

fn refusal(result: Result<Box<dyn Connection>, DbError>) -> String {
    match result {
        Ok(_) => panic!("the connection was expected to be refused"),
        Err(error) => error.to_string(),
    }
}

fn verified(server: &FakeRedis, root: &RootFile) -> (ConnectionProfile, Arc<LoopbackDialer>) {
    (
        form_profile(REAL_HOST, Some("verify"), Some(root.path()), true),
        LoopbackDialer::new(server.port, TransportKind::Proxy),
    )
}

#[test]
fn the_driver_advertises_the_provided_stream_capability() {
    assert!(
        RedisDriver::new()
            .metadata()
            .capabilities
            .contains(DriverCapabilities::PROVIDED_STREAM)
    );
}

#[test]
fn verify_through_a_provided_stream_verifies_the_real_host_and_sends_its_sni() {
    let server = FakeRedis::start(Options::tls());
    let root = RootFile::new();
    let (profile, dialer) = verified(&server, &root);

    let connection = connect(&profile, &dialer).expect("verify against the real host connects");

    assert_eq!(dialer.asked(), vec![(REAL_HOST.to_string(), 6379)]);
    assert_eq!(
        server.next_session(),
        SessionSeen {
            sni: Some(REAL_HOST.to_string()),
            tls: true
        },
        "the TLS ClientHello names the database host, not the hop"
    );
    connection.ping().expect("the session answers over TLS");
}

#[test]
fn a_certificate_that_is_not_valid_for_the_real_host_is_refused() {
    let server = FakeRedis::start(Options::tls());
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    // The stream leads to the server whose certificate is for db.tunnel.test.
    let profile = form_profile("other.example", Some("verify"), Some(root.path()), true);

    let message = refusal(connect(&profile, &dialer));

    assert!(message.to_lowercase().contains("certificate"), "{message}");
    assert!(
        server.names().is_empty(),
        "no command was sent after the failed handshake"
    );
}

#[test]
fn a_certificate_the_roots_do_not_vouch_for_is_refused() {
    let server = FakeRedis::start(Options::tls());
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    // No custom root: the system roots decide, and none vouches for the test CA.
    let profile = form_profile(REAL_HOST, Some("verify"), None, true);

    let message = refusal(connect(&profile, &dialer));

    assert!(message.to_lowercase().contains("certificate"), "{message}");
}

#[test]
fn strict_egress_refuses_every_insecure_setting_before_anything_is_dialled() {
    let server = FakeRedis::start(Options::tls());
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);

    let mut cases: Vec<(ConnectionProfile, &str)> = vec![
        (
            form_profile(REAL_HOST, Some("off"), None, true),
            "ssl_mode 'off'",
        ),
        (
            form_profile(REAL_HOST, Some("on"), None, true),
            "ssl_mode 'on'",
        ),
        (form_profile(REAL_HOST, None, None, true), "legacy tls flag"),
        (
            uri_profile("redis://db.tunnel.test:6379/0", None, true),
            "redis:// URI",
        ),
        (
            uri_profile("rediss://db.tunnel.test:6379/0#insecure", None, true),
            "#insecure",
        ),
    ];
    for topology in ["cluster", "sentinel"] {
        cases.push((
            with_config(
                form_profile(REAL_HOST, Some("verify"), None, true),
                |config| {
                    if let DbConfig::Redis {
                        topology: slot,
                        sentinel_master_name,
                        ..
                    } = config
                    {
                        *slot = Some(topology.to_string());
                        *sentinel_master_name = Some("mymaster".to_string());
                    }
                },
            ),
            "standalone Redis only",
        ));
    }

    for (profile, expected) in cases {
        let message = refusal(connect(&profile, &dialer));
        assert!(message.contains("strict egress"), "{message}");
        assert!(message.contains(expected), "{expected}: {message}");
    }
    assert!(dialer.asked().is_empty(), "no stream was requested");
}

#[test]
fn a_server_that_turns_out_to_be_a_cluster_or_a_sentinel_is_refused_under_strict_egress() {
    for (deployment, name) in [
        (Deployment::Cluster, "Cluster"),
        (Deployment::Sentinel, "Sentinel"),
    ] {
        let server = FakeRedis::start(Options {
            deployment,
            ..Options::tls()
        });
        let root = RootFile::new();
        let (profile, dialer) = verified(&server, &root);

        let message = refusal(connect(&profile, &dialer));

        assert!(message.contains("strict egress"), "{message}");
        assert!(message.contains(name), "{message}");
    }
}

#[test]
fn a_non_strict_plaintext_session_runs_over_the_stream() {
    let server = FakeRedis::start(Options::plain());
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);

    let connection =
        connect(&form_profile(REAL_HOST, Some("off"), None, false), &dialer).expect("connects");

    assert_eq!(
        server.next_session(),
        SessionSeen {
            sni: None,
            tls: false
        }
    );
    connection.ping().expect("ping over the stream");
}

#[test]
fn a_provided_stream_never_carries_tls_that_trusts_any_certificate() {
    let server = FakeRedis::start(Options::tls());
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);

    let message = refusal(connect(
        &form_profile(REAL_HOST, Some("on"), None, false),
        &dialer,
    ));

    assert!(message.contains("verif"), "{message}");
    assert!(dialer.asked().is_empty());
}

#[test]
fn a_non_strict_cluster_profile_is_not_served_over_a_stream() {
    let server = FakeRedis::start(Options::plain());
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let profile = with_config(
        form_profile(REAL_HOST, Some("off"), None, false),
        |config| {
            if let DbConfig::Redis { topology, .. } = config {
                *topology = Some("cluster".to_string());
            }
        },
    );

    let error = connect(&profile, &dialer).err().expect("refused");

    assert!(matches!(error, DbError::NotSupported(_)), "{error}");
    assert!(dialer.asked().is_empty());
}

#[test]
fn a_uri_profile_dials_the_one_host_it_names_and_selects_its_database() {
    let server = FakeRedis::start(Options::tls());
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let uri = format!("rediss://{REAL_HOST}:6380/2");

    connect(&uri_profile(&uri, Some(root.path()), true), &dialer).expect("the URI form connects");

    assert_eq!(dialer.asked(), vec![(REAL_HOST.to_string(), 6380)]);
    assert_eq!(
        server.next_session(),
        SessionSeen {
            sni: Some(REAL_HOST.to_string()),
            tls: true
        }
    );
    assert!(
        server
            .commands()
            .iter()
            .any(|command| command[0].eq_ignore_ascii_case("SELECT") && command[1] == "2"),
        "the database of the URI is selected: {:?}",
        server.commands()
    );
}

#[test]
fn credentials_in_the_uri_and_in_the_profile_both_authenticate() {
    let root = RootFile::new();
    for (profile, password) in [
        (
            uri_profile(
                &format!("rediss://app:s3cret@{REAL_HOST}:6379/0"),
                Some(root.path()),
                true,
            ),
            None,
        ),
        (
            form_profile(REAL_HOST, Some("verify"), Some(root.path()), true),
            Some(SecretString::from("s3cret")),
        ),
    ] {
        let server = FakeRedis::start(Options {
            password: Some("s3cret"),
            ..Options::tls()
        });
        let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);

        let connection = RedisDriver::new()
            .connect_with_transport(&profile, password.as_ref(), None, dialer.clone())
            .expect("the credentials authenticate");

        assert_eq!(server.names()[0], "AUTH");
        connection.ping().expect("authenticated session");
    }
}

#[test]
fn a_wrong_password_is_refused_without_echoing_it() {
    let server = FakeRedis::start(Options {
        password: Some("right"),
        ..Options::tls()
    });
    let root = RootFile::new();
    let (profile, dialer) = verified(&server, &root);
    let wrong = SecretString::from("wrong-password");

    let message =
        refusal(RedisDriver::new().connect_with_transport(&profile, Some(&wrong), None, dialer));

    assert!(message.contains("WRONGPASS") || message.to_lowercase().contains("auth"));
    assert!(!message.contains("wrong-password"), "{message}");
}

#[test]
fn a_profile_that_still_names_a_tunnel_is_refused() {
    let server = FakeRedis::start(Options::tls());
    let root = RootFile::new();
    let (profile, dialer) = verified(&server, &root);
    let profile = with_config(profile, |config| {
        if let DbConfig::Redis { ssh_tunnel, .. } = config {
            *ssh_tunnel = Some(SshTunnelConfig {
                host: "bastion".to_string(),
                port: 22,
                user: "ops".to_string(),
                auth_method: SshAuthMethod::Password,
                ssh_config_host: None,
            });
        }
    });

    let message = refusal(connect(&profile, &dialer));

    assert!(message.contains("SSH tunnel"), "{message}");
    assert!(dialer.asked().is_empty());
}

#[test]
fn an_unreadable_root_certificate_is_refused_before_anything_is_dialled() {
    let server = FakeRedis::start(Options::tls());
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let profile = form_profile(
        REAL_HOST,
        Some("verify"),
        Some("/nonexistent/dbflux-ca.pem"),
        true,
    );

    let message = refusal(connect(&profile, &dialer));

    assert!(message.contains("root CA"), "{message}");
    assert!(dialer.asked().is_empty());
}

#[test]
fn the_key_operations_the_driver_offers_run_over_the_stream() {
    let server = FakeRedis::start(Options::tls());
    let root = RootFile::new();
    let (profile, dialer) = verified(&server, &root);
    let connection = connect(&profile, &dialer).expect("connects");

    let set = connection
        .execute(&QueryRequest::new("SET greeting hello"))
        .expect("SET runs over the stream");
    assert!(format!("{set:?}").contains("OK"), "{set:?}");
    let get = connection
        .execute(&QueryRequest::new("GET greeting"))
        .expect("GET runs over the stream");
    assert!(format!("{get:?}").contains("hello"), "{get:?}");

    let api = connection.key_value_api().expect("key-value API");
    let page = api
        .scan_keys(&KeyScanRequest::new(10))
        .expect("SCAN browses keys over the stream");
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].key, "greeting");

    let value = api
        .get_key(&KeyGetRequest::new("greeting"))
        .expect("key read");
    assert_eq!(value.value, b"hello".to_vec());
    assert_eq!(api.key_count(None).expect("DBSIZE"), 1);
}

#[test]
fn a_database_chosen_in_the_profile_is_selected_after_authenticating() {
    let server = FakeRedis::start(Options {
        password: Some("pw"),
        ..Options::tls()
    });
    let root = RootFile::new();
    let (profile, dialer) = verified(&server, &root);
    let profile = with_config(profile, |config| {
        if let DbConfig::Redis { database, user, .. } = config {
            *database = Some(3);
            *user = Some("app".to_string());
        }
    });
    let password = SecretString::from("pw");

    RedisDriver::new()
        .connect_with_transport(&profile, Some(&password), None, dialer)
        .expect("connects");

    let commands = server.commands();
    assert_eq!(
        commands[0],
        vec!["AUTH", "app", "pw"],
        "username and password"
    );
    assert!(
        commands
            .iter()
            .any(|command| command[0] == "SELECT" && command[1] == "3")
    );
}

#[test]
fn the_connection_keeps_its_hop_alive_while_it_lives() {
    let server = FakeRedis::start(Options::tls());
    let root = RootFile::new();
    let (profile, dialer) = verified(&server, &root);
    let before = Arc::strong_count(&dialer);

    let connection = connect(&profile, &dialer).expect("connects");
    assert!(
        Arc::strong_count(&dialer) > before,
        "the dialer is retained"
    );

    drop(connection);
    assert_eq!(
        Arc::strong_count(&dialer),
        before,
        "released with the connection"
    );
}

#[test]
fn connecting_through_a_stream_binds_no_listening_socket() {
    let server = FakeRedis::start(Options::tls());
    let root = RootFile::new();
    let (profile, dialer) = verified(&server, &root);
    let before = own_listening_tcp_sockets();

    let connection = connect(&profile, &dialer).expect("connects");

    assert_eq!(
        own_listening_tcp_sockets(),
        before,
        "the daemon path opens no local listener"
    );
    drop(connection);
}

#[test]
fn a_dialer_that_cannot_reach_the_host_fails_the_connection_with_its_reason() {
    struct Refusing;
    impl dbflux_core::StreamDialer for Refusing {
        fn dial(&self, _host: &str, _port: u16) -> Result<dbflux_core::ProvidedStream, DbError> {
            Err(DbError::connection_failed(
                "no route to the proxy".to_string(),
            ))
        }

        fn route(&self) -> dbflux_core::TransportRoute {
            dbflux_core::TransportRoute {
                kind: TransportKind::Proxy,
                via: "refusing hop".to_string(),
            }
        }
    }
    let root = RootFile::new();
    let profile = form_profile(REAL_HOST, Some("verify"), Some(root.path()), true);

    let message = refusal(RedisDriver::new().connect_with_transport(
        &profile,
        None,
        None,
        Arc::new(Refusing),
    ));

    assert!(message.contains("no route to the proxy"), "{message}");
}

#[cfg(unix)]
#[test]
fn a_peer_that_never_answers_the_handshake_times_out() {
    let root = RootFile::new();
    let profile = form_profile(REAL_HOST, Some("verify"), Some(root.path()), true);
    let started = Instant::now();

    let message = refusal(connect_within(
        &profile,
        None,
        crate::test_support::SilentDialer::new(),
        Duration::from_millis(300),
    ));

    assert!(started.elapsed() < Duration::from_secs(5), "bounded wait");
    assert!(!message.is_empty());
}

#[cfg(unix)]
#[test]
fn verify_over_a_socket_pair_verifies_the_real_host_and_runs_commands() {
    use crate::test_support::SocketPairDialer;

    let server = FakeRedis::start(Options::tls());
    let root = RootFile::new();
    let dialer = SocketPairDialer::new(server.port, TransportKind::SshTunnel);
    let profile = form_profile(REAL_HOST, Some("verify"), Some(root.path()), true);

    let connection = RedisDriver::new()
        .connect_with_transport(&profile, None, None, dialer.clone())
        .expect("verify over a socket pair connects");

    assert_eq!(
        server.next_session(),
        SessionSeen {
            sni: Some(REAL_HOST.to_string()),
            tls: true
        },
        "the ClientHello names the database host over an SSH-style stream too"
    );
    connection
        .execute(&QueryRequest::new("SET k v"))
        .expect("a command over the socket pair");
    assert_eq!(dialer.asked(), vec![(REAL_HOST.to_string(), 6379)]);
}
