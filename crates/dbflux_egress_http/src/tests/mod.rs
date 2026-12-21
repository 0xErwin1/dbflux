use std::sync::Arc;

use bytes::Bytes;
use dbflux_core::own_listening_tcp_sockets;
use http_body_util::{BodyExt, Empty};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;

use crate::testing::{Authority, FailingDialer, FakeServer, PairDialer, listen};
use crate::{EgressHttpError, ProvidedStreamConnector, Route, TlsSettings};

/// Tests that bind a listener or assert that none was bound take this lock: the
/// listening sockets of the process are one set, shared by every test.
static LISTENERS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn listeners() -> tokio::sync::MutexGuard<'static, ()> {
    LISTENERS.lock().await
}

type TestClient = Client<ProvidedStreamConnector, Empty<Bytes>>;

fn client(route: Route, authority: &Authority) -> TestClient {
    let tls = TlsSettings::new()
        .with_ca_pem(authority.pem.as_bytes())
        .expect("the test authority is valid");
    let connector = ProvidedStreamConnector::new(route, tls).expect("connector");
    Client::builder(TokioExecutor::new())
        .pool_max_idle_per_host(0)
        .build(connector)
}

async fn get(client: &TestClient, uri: &str) -> Result<String, String> {
    let response = client
        .get(uri.parse().expect("uri"))
        .await
        .map_err(|error| error_chain(&error))?;
    let body = response
        .into_body()
        .collect()
        .await
        .map_err(|error| error_chain(&error))?
        .to_bytes();
    Ok(String::from_utf8_lossy(&body).into_owned())
}

fn error_chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(next) = source {
        text.push_str(": ");
        text.push_str(&next.to_string());
        source = next.source();
    }
    text
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_runs_over_the_dialed_stream_with_the_real_host_as_sni() {
    let authority = Authority::new();
    let server = Arc::new(FakeServer::new(authority.issue(&["db.example.test"])));
    let dialer = PairDialer::new(Arc::clone(&server));
    let client = client(Route::Through(dialer.clone()), &authority);

    let body = get(&client, "https://db.example.test:8443/items")
        .await
        .expect("a verified request succeeds");

    assert_eq!(body, "ok");
    assert_eq!(
        *dialer.dialed.lock().expect("dialed"),
        vec![("db.example.test".to_string(), 8443)],
        "the dialer is asked for the real host and port"
    );
    let observed = server.observed.lock().expect("observed");
    assert_eq!(
        observed.server_names,
        vec![Some("db.example.test".to_string())],
        "the TLS server name is the real host, not the hop"
    );
    assert_eq!(observed.requests.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_default_port_is_443() {
    let authority = Authority::new();
    let server = Arc::new(FakeServer::new(authority.issue(&["db.example.test"])));
    let dialer = PairDialer::new(Arc::clone(&server));
    let client = client(Route::Through(dialer.clone()), &authority);

    get(&client, "https://db.example.test/")
        .await
        .expect("request");

    assert_eq!(
        *dialer.dialed.lock().expect("dialed"),
        vec![("db.example.test".to_string(), 443)]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_certificate_for_another_host_is_refused_before_any_request() {
    let authority = Authority::new();
    let server = Arc::new(FakeServer::new(authority.issue(&["other.example.test"])));
    let dialer = PairDialer::new(Arc::clone(&server));
    let client = client(Route::Through(dialer), &authority);

    let error = get(&client, "https://db.example.test:8443/")
        .await
        .expect_err("a certificate for another host must be refused");

    assert!(
        error.to_lowercase().contains("certificate"),
        "the refusal names the certificate: {error}"
    );
    assert!(
        server
            .observed
            .lock()
            .expect("observed")
            .requests
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_certificate_from_an_authority_the_client_does_not_trust_is_refused() {
    let trusted = Authority::new();
    let rogue = Authority::new();
    let server = Arc::new(FakeServer::new(rogue.issue(&["db.example.test"])));
    let dialer = PairDialer::new(Arc::clone(&server));
    let client = client(Route::Through(dialer), &trusted);

    let error = get(&client, "https://db.example.test:8443/")
        .await
        .expect_err("an untrusted authority must be refused");

    assert!(
        error.to_lowercase().contains("certificate"),
        "the refusal names the certificate: {error}"
    );
    assert!(
        server
            .observed
            .lock()
            .expect("observed")
            .requests
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_built_in_roots_do_not_trust_a_private_authority() {
    let rogue = Authority::new();
    let server = Arc::new(FakeServer::new(rogue.issue(&["db.example.test"])));
    let dialer = PairDialer::new(Arc::clone(&server));
    let connector = ProvidedStreamConnector::new(Route::Through(dialer), TlsSettings::new())
        .expect("connector");
    let client: TestClient = Client::builder(TokioExecutor::new()).build(connector);

    let error = get(&client, "https://db.example.test:8443/")
        .await
        .expect_err("no custom authority is configured");

    assert!(error.to_lowercase().contains("certificate"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plain_http_request_is_refused_without_dialing() {
    let authority = Authority::new();
    let server = Arc::new(FakeServer::new(authority.issue(&["db.example.test"])));
    let dialer = PairDialer::new(server);
    let client = client(Route::Through(dialer.clone()), &authority);

    let error = get(&client, "http://db.example.test:8080/")
        .await
        .expect_err("plain http has no TLS to verify");

    assert!(error.contains("plain http"), "{error}");
    assert!(
        dialer.dialed.lock().expect("dialed").is_empty(),
        "the hop is not used for a request that is refused"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dial_failure_reaches_the_caller_with_its_text() {
    let authority = Authority::new();
    let client = client(Route::Through(Arc::new(FailingDialer)), &authority);

    let error = get(&client, "https://db.example.test/")
        .await
        .expect_err("the hop refused");

    assert!(error.contains("the bastion refused the channel"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bracketed_ipv6_host_is_dialed_without_brackets() {
    let authority = Authority::new();
    let server = Arc::new(FakeServer::new(authority.issue(&["db.example.test"])));
    let dialer = PairDialer::new(server);
    let client = client(Route::Through(dialer.clone()), &authority);

    let _outcome = get(&client, "https://[::1]:8443/").await;

    assert_eq!(
        *dialer.dialed.lock().expect("dialed"),
        vec![("::1".to_string(), 8443)]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_through_a_hop_opens_no_listening_socket() {
    let _exclusive = listeners().await;
    let authority = Authority::new();
    let server = Arc::new(FakeServer::new(authority.issue(&["db.example.test"])));
    let dialer = PairDialer::new(server);
    let client = client(Route::Through(dialer), &authority);

    let before = own_listening_tcp_sockets();
    get(&client, "https://db.example.test:8443/")
        .await
        .expect("request");
    let after = own_listening_tcp_sockets();

    assert_eq!(before, after, "the connector must never bind a port");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_direct_route_verifies_the_host_too() {
    let _exclusive = listeners().await;
    let authority = Authority::new();
    let server = Arc::new(FakeServer::new(authority.issue(&["localhost"])));
    let (address, accepting) = listen(Arc::clone(&server)).await;
    let client = client(Route::Direct, &authority);

    let body = get(&client, &format!("https://localhost:{}/", address.port()))
        .await
        .expect("a verified direct request succeeds");

    assert_eq!(body, "ok");
    assert_eq!(
        server.observed.lock().expect("observed").server_names,
        vec![Some("localhost".to_string())]
    );

    let wrong = Arc::new(FakeServer::new(
        authority.issue(&["elsewhere.example.test"]),
    ));
    let (wrong_address, wrong_accepting) = listen(Arc::clone(&wrong)).await;
    let error = get(
        &client,
        &format!("https://localhost:{}/", wrong_address.port()),
    )
    .await
    .expect_err("the certificate is for another host");
    assert!(error.to_lowercase().contains("certificate"), "{error}");

    for task in [accepting, wrong_accepting] {
        task.abort();
        let _closed = task.await;
    }
}

#[test]
fn a_custom_authority_that_is_not_a_certificate_is_rejected() {
    let error = TlsSettings::new()
        .with_ca_pem(b"not a certificate")
        .expect_err("garbage is not an authority");
    assert!(
        matches!(error, EgressHttpError::InvalidAuthority(_)),
        "{error}"
    );
}
