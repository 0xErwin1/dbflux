use std::sync::Arc;
use std::time::Duration;

use crate::client::{Client, ClientBuilder, ErrorKind};
use crate::testing::{Authority, FailingDialer, FakeServer, PairDialer};
use crate::{Route, TlsSettings};

struct Fixture {
    // Keeps the server side of the socket pairs alive.
    _runtime: tokio::runtime::Runtime,
    server: Arc<FakeServer>,
    dialer: Arc<PairDialer>,
    authority: Authority,
}

fn fixture(certificate_for: &str) -> Fixture {
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let authority = Authority::new();
    let server = Arc::new(FakeServer::new(authority.issue(&[certificate_for])));
    let dialer = {
        let _guard = runtime.enter();
        PairDialer::new(Arc::clone(&server))
    };
    Fixture {
        _runtime: runtime,
        server,
        dialer,
        authority,
    }
}

fn client(fixture: &Fixture) -> ClientBuilder {
    Client::builder()
        .route(Route::Through(fixture.dialer.clone()))
        .tls(
            TlsSettings::new()
                .with_ca_pem(fixture.authority.pem.as_bytes())
                .expect("authority"),
        )
        .timeout(Duration::from_secs(10))
}

#[test]
fn a_request_over_a_hop_dials_the_real_host_and_verifies_it() {
    let fixture = fixture("db.example.test");
    let client = client(&fixture).build().expect("client");

    let body = client
        .get("https://db.example.test:8443/items")
        .send()
        .expect("send")
        .text()
        .expect("body");

    assert_eq!(body, "ok");
    assert_eq!(
        *fixture.dialer.dialed.lock().expect("dialed"),
        vec![("db.example.test".to_string(), 8443)]
    );
    assert_eq!(
        fixture
            .server
            .observed
            .lock()
            .expect("observed")
            .server_names,
        vec![Some("db.example.test".to_string())],
        "the server name is the real host, not the hop"
    );
}

#[test]
fn a_certificate_for_another_host_is_refused() {
    let fixture = fixture("other.example.test");
    let client = client(&fixture).build().expect("client");

    let error = client
        .get("https://db.example.test:8443/")
        .send()
        .expect_err("refused");

    assert_eq!(error.kind(), ErrorKind::Connect);
    assert!(
        error.to_string().to_lowercase().contains("certificate"),
        "{error}"
    );
    assert!(
        fixture
            .server
            .observed
            .lock()
            .expect("observed")
            .requests
            .is_empty()
    );
}

#[test]
fn a_certificate_from_an_authority_nobody_trusts_is_refused() {
    let fixture = fixture("db.example.test");
    let client = Client::builder()
        .route(Route::Through(fixture.dialer.clone()))
        .build()
        .expect("client");

    let error = client
        .get("https://db.example.test:8443/")
        .send()
        .expect_err("refused");

    assert!(error.is_connect(), "{error}");
}

#[test]
fn a_hop_that_refuses_is_reported_with_its_reason() {
    let client = Client::builder()
        .route(Route::Through(Arc::new(FailingDialer)))
        .build()
        .expect("client");

    let error = client
        .get("https://db.example.test/")
        .send()
        .expect_err("refused");

    assert!(error.is_connect(), "{error}");
    assert!(
        error
            .to_string()
            .contains("the bastion refused the channel"),
        "{error}"
    );
}

#[test]
fn plain_http_is_refused_over_a_hop_before_it_dials() {
    let fixture = fixture("db.example.test");
    let client = client(&fixture).build().expect("client");

    let error = client
        .get("http://db.example.test:8080/")
        .send()
        .expect_err("refused");

    assert!(error.to_string().contains("plain http"), "{error}");
    assert!(fixture.dialer.dialed.lock().expect("dialed").is_empty());
}

#[test]
fn requests_over_a_hop_share_one_connection() {
    let fixture = fixture("db.example.test");
    let client = client(&fixture).build().expect("client");

    for _ in 0..3 {
        client
            .get("https://db.example.test:8443/")
            .send()
            .expect("send")
            .text()
            .expect("body");
    }

    assert_eq!(fixture.dialer.dialed.lock().expect("dialed").len(), 1);
}

#[test]
fn the_environment_proxy_cannot_be_combined_with_a_hop() {
    let fixture = fixture("db.example.test");

    let error = client(&fixture)
        .environment_proxy_from(crate::EnvironmentProxy::from_lookup(|name| {
            (name == "https_proxy").then(|| "http://127.0.0.1:3128".to_string())
        }))
        .build()
        .expect_err("a hop is never the environment's");

    assert_eq!(error.kind(), ErrorKind::Builder);
}
