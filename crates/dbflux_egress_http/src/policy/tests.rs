#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use std::collections::HashMap;
use std::sync::Arc;

use dbflux_core::DbError;

use super::{EgressPolicy, STRICT_EGRESS_TLS_SETTING};
use crate::client::Url;
use crate::testing::FailingDialer;

fn settings(value: &str) -> HashMap<String, String> {
    HashMap::from([(STRICT_EGRESS_TLS_SETTING.to_string(), value.to_string())])
}

fn url(text: &str) -> Url {
    Url::parse(text).expect("url")
}

#[test]
fn the_setting_key_is_egress_tls() {
    assert_eq!(STRICT_EGRESS_TLS_SETTING, "egress_tls");
}

#[test]
fn an_absent_or_false_setting_is_the_desktop_policy() {
    assert!(!EgressPolicy::from_settings(None).expect("none").is_strict());
    assert!(
        !EgressPolicy::from_settings(Some(&HashMap::new()))
            .expect("empty")
            .is_strict()
    );
    assert!(
        !EgressPolicy::from_settings(Some(&settings("FALSE")))
            .expect("false")
            .is_strict()
    );
}

#[test]
fn true_in_any_case_is_strict() {
    for value in ["true", "TRUE", "True"] {
        assert!(
            EgressPolicy::from_settings(Some(&settings(value)))
                .expect(value)
                .is_strict()
        );
    }
}

#[test]
fn any_other_spelling_is_refused_instead_of_staying_open() {
    let Err(DbError::InvalidProfile(message)) = EgressPolicy::from_settings(Some(&settings("yes")))
    else {
        panic!("expected an invalid profile");
    };

    assert!(
        message.contains("egress_tls") && message.contains("'yes'"),
        "{message}"
    );
}

#[test]
fn a_hop_means_strict_whatever_the_profile_said() {
    assert!(EgressPolicy::through(Arc::new(FailingDialer)).is_strict());
    assert!(EgressPolicy::strict().is_strict());
}

#[test]
fn strict_refuses_every_http_endpoint_loopback_included() {
    let strict = EgressPolicy::strict();

    for endpoint in [
        "http://trino.example.com:8080",
        "http://127.0.0.1:8123",
        "http://localhost",
    ] {
        let Err(error) = strict.check_endpoint(&url(endpoint)) else {
            panic!("{endpoint} must be refused");
        };
        assert!(error.to_string().contains("https://"), "{error}");
        assert!(DbError::from(error).to_string().contains("strict egress"));
    }
    strict
        .check_endpoint(&url("https://trino.example.com:8443"))
        .expect("https is served");
}

#[test]
fn the_desktop_accepts_both_schemes() {
    let desktop = EgressPolicy::desktop();

    desktop
        .check_endpoint(&url("http://localhost:8080"))
        .expect("http");
    desktop
        .check_endpoint(&url("https://example.com"))
        .expect("https");
}

#[test]
fn the_desktop_builder_talks_plain_http_and_the_strict_one_never_does() {
    let desktop = EgressPolicy::desktop()
        .client_builder()
        .build()
        .expect("desktop");
    let strict = EgressPolicy::strict()
        .client_builder()
        .build()
        .expect("strict");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("address").port();
    std::thread::spawn(move || {
        use std::io::{Read, Write};
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buffer = [0_u8; 1024];
            let _read = stream.read(&mut buffer).unwrap_or(0);
            let _written = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
        }
    });

    let refused = strict
        .get(format!("http://127.0.0.1:{port}/"))
        .send()
        .expect_err("strict");
    let body = desktop
        .get(format!("http://127.0.0.1:{port}/"))
        .send()
        .expect("desktop")
        .text()
        .expect("body");

    assert!(refused.to_string().contains("plain http"), "{refused}");
    assert_eq!(body, "ok");
}

/// The hop of a daemon in relaxed mode: it connects to loopback and lets the
/// profile decide about TLS.
struct RelaxedHop;

impl dbflux_core::StreamDialer for RelaxedHop {
    fn dial(
        &self,
        _host: &str,
        port: u16,
    ) -> Result<dbflux_core::ProvidedStream, dbflux_core::DbError> {
        std::net::TcpStream::connect(("127.0.0.1", port))
            .map(dbflux_core::ProvidedStream::Tcp)
            .map_err(|error| DbError::connection_failed(error.to_string()))
    }

    fn route(&self) -> dbflux_core::TransportRoute {
        dbflux_core::TransportRoute {
            kind: dbflux_core::TransportKind::Proxy,
            via: "test".to_string(),
        }
    }

    fn requires_verified_tls(&self) -> bool {
        false
    }
}

#[test]
fn a_relaxed_hop_speaks_plain_http_to_a_loopback_endpoint() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("address").port();
    std::thread::spawn(move || {
        use std::io::{Read, Write};
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buffer = [0_u8; 1024];
            let _read = stream.read(&mut buffer).unwrap_or(0);
            let _written = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
        }
    });
    let policy = EgressPolicy::through(Arc::new(RelaxedHop));

    assert!(!policy.is_strict());
    let endpoint = format!("http://localhost:{port}/");
    policy.check_endpoint(&url(&endpoint)).expect("http");
    let body = policy
        .client_builder()
        .build()
        .expect("client")
        .get(endpoint)
        .send()
        .expect("through the hop")
        .text()
        .expect("body");
    assert_eq!(body, "ok");
}

#[test]
fn a_relaxed_daemon_still_refuses_metadata_addresses() {
    let relaxed = EgressPolicy::through(Arc::new(RelaxedHop));

    for endpoint in [
        "http://169.254.169.254",
        "https://169.254.170.2/",
        "http://2852039166",
        "http://0xA9FEA9FE",
        "http://[fe80::1]:8123",
        "http://[::ffff:169.254.169.254]",
        "http://[fd00:ec2::254]",
    ] {
        relaxed.check_endpoint(&url(endpoint)).expect_err(endpoint);
        relaxed.check_url(endpoint).expect_err(endpoint);
    }
    for endpoint in [
        "http://localhost:8123",
        "http://127.0.0.1:8123",
        "https://10.0.0.5",
        "http://169.253.0.1",
    ] {
        relaxed
            .check_endpoint(&url(endpoint))
            .unwrap_or_else(|error| panic!("{endpoint}: {error}"));
    }
    EgressPolicy::desktop()
        .check_endpoint(&url("http://169.254.169.254"))
        .expect("the desktop accepts what it always did");
}
