//! The statement protocol over verified TLS through a hop, the daemon's
//! strict egress: every request, the polling of `nextUri` and the cancel
//! `DELETE` included, travels the stream the hop provides.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use dbflux_core::QueryHandle;
use dbflux_core::secrecy::SecretString;
use dbflux_egress_http::EgressPolicy;
use dbflux_egress_http::testing::{TlsHop, reply};
use serde_json::json;

use super::super::{
    ProtocolClient, ProtocolError, ProtocolFlavor, ProtocolSettings, StatementOptions,
};

const HOST: &str = "trino.example.test";
const BASE: &str = "https://trino.example.test:8443";

fn client(egress: EgressPolicy, endpoint: &str, password: Option<&str>) -> ProtocolClient {
    ProtocolClient::new(ProtocolSettings {
        flavor: ProtocolFlavor::TRINO,
        endpoint: endpoint.to_string(),
        user: "alice".to_string(),
        password: password.map(|value| SecretString::from(value.to_string())),
        catalog: Some("hive".to_string()),
        schema: None,
        timeout: Duration::from_secs(10),
        egress,
    })
    .unwrap()
}

fn json_reply(body: serde_json::Value) -> dbflux_egress_http::testing::Handler {
    Arc::new(move |_| {
        reply(
            200,
            &[("Content-Type", "application/json")],
            body.to_string().as_bytes(),
        )
    })
}

#[test]
fn a_statement_runs_over_the_hop_with_the_real_host_as_the_server_name() {
    let hop = TlsHop::trusted(
        &[HOST],
        json_reply(json!({
            "columns": [{ "name": "x", "type": "integer" }],
            "data": [[1], [2]]
        })),
    );
    let client = client(
        EgressPolicy::through(hop.dialer.clone()),
        BASE,
        Some("hunter2"),
    );

    let result = client
        .execute("SELECT x FROM t", &StatementOptions::default())
        .unwrap();

    assert_eq!(result.rows.len(), 2);
    assert_eq!(hop.dialed(), vec![(HOST.to_string(), 8443)]);
    assert_eq!(hop.server_names(), vec![Some(HOST.to_string())]);
    let request = &hop.requests()[0];
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/v1/statement");
    assert!(
        request
            .headers
            .iter()
            .any(|(name, value)| name == "authorization" && value.starts_with("Basic ")),
        "the password travels only inside the verified TLS session"
    );
    assert!(
        request
            .headers
            .iter()
            .any(|(name, value)| name == "x-trino-user" && value == "alice")
    );
}

#[test]
fn polling_follows_next_uri_over_the_same_connection() {
    let polls = Arc::new(Mutex::new(0_usize));
    let counter = Arc::clone(&polls);
    let hop = TlsHop::trusted(
        &[HOST],
        Arc::new(move |request| {
            if request.method == "POST" {
                let body = json!({ "nextUri": format!("{BASE}/v1/statement/q1/1") });
                return reply(200, &[], body.to_string().as_bytes());
            }
            *counter.lock().unwrap() += 1;
            let body = json!({
                "columns": [{ "name": "x", "type": "integer" }],
                "data": [[1]]
            });
            reply(200, &[], body.to_string().as_bytes())
        }),
    );
    let client = client(EgressPolicy::through(hop.dialer.clone()), BASE, None);

    let result = client
        .execute("SELECT 1", &StatementOptions::default())
        .unwrap();

    assert_eq!(result.rows.len(), 1);
    assert_eq!(*polls.lock().unwrap(), 1);
    assert_eq!(
        hop.dialed().len(),
        1,
        "keep-alive: one stream for both requests"
    );
}

#[test]
fn a_certificate_nobody_trusts_is_refused_before_any_request() {
    let hop = TlsHop::untrusted(&[HOST], json_reply(json!({})));
    let client = client(EgressPolicy::through(hop.dialer.clone()), BASE, None);

    let error = client
        .execute("SELECT 1", &StatementOptions::default())
        .unwrap_err();

    let ProtocolError::Transport(message) = error else {
        panic!("expected a transport error, got {error:?}");
    };
    assert!(message.to_lowercase().contains("certificate"), "{message}");
    assert!(hop.requests().is_empty());
}

#[test]
fn a_certificate_for_another_host_is_refused() {
    let hop = TlsHop::trusted(&["other.example.test"], json_reply(json!({})));
    let client = client(EgressPolicy::through(hop.dialer.clone()), BASE, None);

    let error = client
        .execute("SELECT 1", &StatementOptions::default())
        .unwrap_err();

    assert!(matches!(error, ProtocolError::Transport(_)), "{error:?}");
    assert!(hop.requests().is_empty());
}

#[test]
fn strict_egress_never_sends_a_plain_http_request() {
    let hop = TlsHop::trusted(&[HOST], json_reply(json!({})));
    let client = client(
        EgressPolicy::through(hop.dialer.clone()),
        "http://trino.example.test:8080",
        None,
    );

    let error = client
        .execute("SELECT 1", &StatementOptions::default())
        .unwrap_err();

    assert!(error.to_string().contains("plain http"), "{error}");
    assert!(hop.dialed().is_empty(), "nothing was dialed");
}

#[test]
fn the_cancel_delete_travels_the_hop_too() {
    let delete_seen = Arc::new(AtomicBool::new(false));
    let polling = Arc::new(AtomicBool::new(false));
    let (seen, started) = (Arc::clone(&delete_seen), Arc::clone(&polling));
    let hop = TlsHop::trusted(
        &[HOST],
        Arc::new(move |request| match request.method.as_str() {
            "POST" => {
                let body = json!({ "nextUri": format!("{BASE}/v1/statement/q1/1") });
                reply(200, &[], body.to_string().as_bytes())
            }
            "GET" => {
                started.store(true, Ordering::SeqCst);
                let deadline = Instant::now() + Duration::from_secs(10);
                while !seen.load(Ordering::SeqCst) && Instant::now() < deadline {
                    thread::sleep(Duration::from_millis(20));
                }
                let body = json!({ "error": { "message": "Query was canceled" } });
                reply(200, &[], body.to_string().as_bytes())
            }
            _ => {
                seen.store(true, Ordering::SeqCst);
                reply(204, &[], b"")
            }
        }),
    );
    let client = Arc::new(client(
        EgressPolicy::through(hop.dialer.clone()),
        BASE,
        None,
    ));
    let handle = client.cancel_handle();

    let runner = {
        let client = Arc::clone(&client);
        thread::spawn(move || {
            client.execute_tracked(
                "SELECT slow",
                &StatementOptions::default(),
                &QueryHandle::new(),
            )
        })
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while !polling.load(Ordering::SeqCst) {
        assert!(
            Instant::now() < deadline,
            "the statement never started polling"
        );
        thread::sleep(Duration::from_millis(20));
    }
    handle.cancel().unwrap();

    let outcome = runner.join().unwrap();
    assert!(
        matches!(outcome, Err(ProtocolError::Cancelled)),
        "{outcome:?}"
    );
    assert!(
        hop.requests()
            .iter()
            .any(|request| request.method == "DELETE")
    );
    assert!(
        hop.dialed()
            .iter()
            .all(|target| *target == (HOST.to_string(), 8443)),
        "every connection, the cancel's included, came from the hop: {:?}",
        hop.dialed()
    );
}

#[test]
fn a_next_uri_that_lost_its_tls_scheme_is_read_as_the_same_https_origin() {
    let hop = TlsHop::trusted(
        &[HOST],
        Arc::new(|request| {
            if request.method == "POST" {
                // A coordinator behind a TLS terminator that does not forward
                // the scheme names itself with http.
                let body = json!({ "nextUri": "http://trino.example.test:8443/v1/statement/q1/1" });
                return reply(200, &[], body.to_string().as_bytes());
            }
            let body = json!({ "columns": [{ "name": "x", "type": "integer" }], "data": [[1]] });
            reply(200, &[], body.to_string().as_bytes())
        }),
    );
    let client = client(EgressPolicy::through(hop.dialer.clone()), BASE, Some("pw"));

    let result = client
        .execute("SELECT 1", &StatementOptions::default())
        .unwrap();

    assert_eq!(result.rows.len(), 1);
    let poll = &hop.requests()[1];
    assert_eq!(poll.path, "/v1/statement/q1/1");
    assert!(
        poll.headers.iter().any(|(name, _)| name == "authorization"),
        "it is the configured origin, so the credentials follow"
    );
}

#[test]
fn a_next_uri_for_another_host_or_port_is_not_upgraded_and_strict_egress_refuses_it() {
    for next in [
        "http://elsewhere.example.test:8443/v1/statement/q1/1",
        "http://trino.example.test/v1/statement/q1/1",
        "http://trino.example.test:8080/v1/statement/q1/1",
    ] {
        let hop = TlsHop::trusted(
            &[HOST],
            Arc::new(move |_| {
                let body = json!({ "nextUri": next });
                reply(200, &[], body.to_string().as_bytes())
            }),
        );
        let client = client(EgressPolicy::through(hop.dialer.clone()), BASE, Some("pw"));

        let error = client
            .execute("SELECT 1", &StatementOptions::default())
            .unwrap_err();

        assert!(error.to_string().contains("plain http"), "{next}: {error}");
        assert_eq!(
            hop.requests().len(),
            1,
            "{next}: only the submission was sent"
        );
    }
}
