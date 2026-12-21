//! How the client reaches the server: which URLs each policy admits, what
//! the hop is asked for, and what is verified.

use dbflux_core::DbError;
use dbflux_egress_http::EgressPolicy;
use dbflux_egress_http::testing::{FailingDialer, TlsHop};
use serde_json::json;
use std::sync::Arc;

use crate::hrana::testing::{HOST, Reply, answer, done, hop, scripted};
use crate::hrana::{Database, Error, Statement};

fn select_one() -> Vec<Statement> {
    vec![Statement::new("SELECT 1", Vec::new())]
}

#[test]
fn libsql_and_turso_urls_dial_the_https_port_of_the_host_in_the_url() {
    for scheme in ["libsql", "turso", "LIBSQL", "https"] {
        let hop = hop(vec![answer(None, &[done(0)], true)]);

        Database::new(
            &format!("{scheme}://{HOST}/"),
            None,
            &EgressPolicy::through(hop.dialer.clone()),
        )
        .unwrap()
        .connect()
        .batch(select_one())
        .unwrap_or_else(|error| panic!("{scheme}: {error}"));

        assert_eq!(hop.dialed(), vec![(HOST.to_string(), 443)], "{scheme}");
        assert_eq!(hop.server_names(), vec![Some(HOST.to_string())], "{scheme}");
    }
}

#[test]
fn an_explicit_port_is_dialed_and_the_server_name_stays_the_host() {
    let hop = hop(vec![answer(None, &[done(0)], true)]);

    Database::new(
        &format!("libsql://{HOST}:8443"),
        None,
        &EgressPolicy::through(hop.dialer.clone()),
    )
    .unwrap()
    .connect()
    .batch(select_one())
    .unwrap();

    assert_eq!(hop.dialed(), vec![(HOST.to_string(), 8443)]);
    assert_eq!(hop.server_names(), vec![Some(HOST.to_string())]);
}

#[test]
fn strict_egress_refuses_http_before_anything_is_dialed() {
    let hop = hop(Vec::new());
    for policy in [
        EgressPolicy::strict(),
        EgressPolicy::through(hop.dialer.clone()),
    ] {
        let refusal = Database::new("http://127.0.0.1:8080", None, &policy)
            .err()
            .expect("http is refused");

        assert!(
            matches!(refusal, DbError::ConnectionFailed(_)),
            "{refusal:?}"
        );
        let text = refusal.to_string();
        assert!(
            text.contains("https://") && text.contains("127.0.0.1"),
            "{text}"
        );
    }
    assert!(hop.dialed().is_empty());
}

#[test]
fn the_desktop_policy_admits_http_and_https() {
    for url in [
        "http://127.0.0.1:8080",
        "https://db.example.test",
        "libsql://db.example.test",
    ] {
        Database::new(url, None, &EgressPolicy::desktop())
            .unwrap_or_else(|error| panic!("{url}: {error}"));
    }
}

#[test]
fn a_url_that_is_not_an_endpoint_is_an_invalid_profile() {
    for url in [
        "db.example.test",
        "ftp://db.example.test",
        "libsql://",
        "libsql://user:pw@db.example.test",
        "libsql://db.example.test?authToken=x",
        "libsql://db.example.test#f",
    ] {
        let error = Database::new(url, None, &EgressPolicy::desktop())
            .err()
            .unwrap_or_else(|| panic!("{url} must be refused"));
        assert!(
            matches!(error, DbError::InvalidProfile(_)),
            "{url}: {error:?}"
        );
    }
}

#[test]
fn a_base_url_that_leaves_https_is_refused_under_strict_egress() {
    let redirect = Reply::json(&json!({
        "baton": "b",
        "base_url": "http://node2.example.test",
        "results": [
            {"type": "ok", "response": {"type": "batch", "result": {
                "step_results": [done(0)["ok"].clone()], "step_errors": [null]}}},
            {"type": "ok", "response": {"type": "get_autocommit", "is_autocommit": true}},
        ],
    }));
    let hop = hop(vec![redirect, answer(None, &[done(0)], true)]);
    let stream = Database::new(
        &format!("libsql://{HOST}"),
        None,
        &EgressPolicy::through(hop.dialer.clone()),
    )
    .unwrap()
    .connect();

    let error = stream.batch(select_one()).unwrap_err();

    assert!(
        matches!(&error, Error::Http(text) if text.contains("https://") && text.contains("node2.example.test")),
        "{error:?}"
    );
    assert_eq!(hop.dialed().len(), 1, "the redirect target is never dialed");
}

#[test]
fn a_base_url_with_credentials_or_another_scheme_is_refused() {
    for base_url in [
        "https://user:pw@node2.example.test",
        "ftp://node2.example.test",
        "node2",
    ] {
        let redirect = Reply::json(&json!({"baton": "b", "base_url": base_url, "results": [
            {"type": "ok", "response": {"type": "batch", "result": {
                "step_results": [done(0)["ok"].clone()], "step_errors": [null]}}},
            {"type": "ok", "response": {"type": "get_autocommit", "is_autocommit": true}},
        ]}));
        let hop = hop(vec![redirect]);
        let error = Database::new(
            &format!("libsql://{HOST}"),
            None,
            &EgressPolicy::through(hop.dialer.clone()),
        )
        .unwrap()
        .connect()
        .batch(select_one())
        .unwrap_err();

        assert!(
            matches!(&error, Error::Http(text) if text.contains("base_url")),
            "{base_url}: {error:?}"
        );
    }
}

#[test]
fn a_certificate_nobody_trusts_is_refused_and_nothing_is_sent() {
    let hop = TlsHop::untrusted(&[HOST], scripted(vec![answer(None, &[done(0)], true)]));

    let error = Database::new(
        &format!("libsql://{HOST}"),
        Some("secret-token".to_string().into()),
        &EgressPolicy::through(hop.dialer.clone()),
    )
    .unwrap()
    .connect()
    .batch(select_one())
    .unwrap_err();

    assert!(
        matches!(&error, Error::Http(text) if text.to_lowercase().contains("certificate")),
        "{error:?}"
    );
    assert!(
        hop.requests().is_empty(),
        "no request, and no token, reached the server"
    );
    assert!(!error.to_string().contains("secret-token"));
}

#[test]
fn a_certificate_for_another_host_is_refused() {
    let hop = TlsHop::trusted(
        &["other.example.test"],
        scripted(vec![answer(None, &[done(0)], true)]),
    );

    let error = Database::new(
        &format!("libsql://{HOST}"),
        None,
        &EgressPolicy::through(hop.dialer.clone()),
    )
    .unwrap()
    .connect()
    .batch(select_one())
    .unwrap_err();

    assert!(
        matches!(&error, Error::Http(text) if text.to_lowercase().contains("certificate")),
        "{error:?}"
    );
    assert_eq!(hop.server_names(), vec![Some(HOST.to_string())]);
    assert!(hop.requests().is_empty());
}

#[test]
fn a_hop_that_cannot_open_a_channel_is_a_connection_error_with_its_reason() {
    let error = Database::new(
        &format!("libsql://{HOST}"),
        None,
        &EgressPolicy::through(Arc::new(FailingDialer)),
    )
    .unwrap()
    .connect()
    .batch(select_one())
    .unwrap_err();

    assert!(
        matches!(&error, Error::Http(text) if text.contains("the bastion refused the channel")),
        "{error:?}"
    );
}
