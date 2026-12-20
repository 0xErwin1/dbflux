//! The process-wide authority a daemon installs from its configuration. It
//! lives in its own test binary because it is process-wide state: installing it
//! in the library's tests would change what every other test trusts.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::result_large_err)]

use std::sync::Arc;

use bytes::Bytes;
use dbflux_egress_http::testing::{Authority, FakeServer, PairDialer};
use dbflux_egress_http::{
    EgressHttpError, ProvidedStreamConnector, Route, TlsSettings, install_process_authorities,
};
use http_body_util::Empty;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;

#[test]
fn an_installed_authority_is_trusted_by_every_connector_and_a_different_one_is_refused() {
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let authority = Authority::new();
    let other = Authority::new();

    install_process_authorities(authority.pem.as_bytes()).expect("a valid authority installs");
    install_process_authorities(authority.pem.as_bytes()).expect("the same one again is fine");
    let refusal = install_process_authorities(other.pem.as_bytes())
        .expect_err("a connector built earlier would not see another authority");
    assert!(
        matches!(refusal, EgressHttpError::InvalidAuthority(_)),
        "{refusal}"
    );

    runtime.block_on(async {
        let server = Arc::new(FakeServer::new(authority.issue(&["s3.corp.example"])));
        let dialer = PairDialer::new(Arc::clone(&server));
        // No `with_ca_pem`: the trust comes from the process.
        let connector =
            ProvidedStreamConnector::new(Route::Through(dialer), TlsSettings::new()).unwrap();
        let client: Client<_, Empty<Bytes>> =
            Client::builder(TokioExecutor::new()).build(connector);

        let response = client
            .get("https://s3.corp.example/".parse().unwrap())
            .await
            .expect("verified against the installed authority");
        assert!(response.status().is_success());

        let rogue = Authority::new();
        let server = Arc::new(FakeServer::new(rogue.issue(&["s3.corp.example"])));
        let connector = ProvidedStreamConnector::new(
            Route::Through(PairDialer::new(server)),
            TlsSettings::new(),
        )
        .unwrap();
        let client: Client<_, Empty<Bytes>> =
            Client::builder(TokioExecutor::new()).build(connector);
        client
            .get("https://s3.corp.example/".parse().unwrap())
            .await
            .expect_err("an authority nobody installed is still refused");
    });
}

#[test]
fn an_empty_or_malformed_authority_is_refused() {
    for pem in [
        &b""[..],
        b"not a certificate",
        b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
    ] {
        install_process_authorities(pem).expect_err("not an authority");
    }
}
