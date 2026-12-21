//! A request through a hop must never bind a local port (C6): the facade's
//! runtime and the connections it opens hold no listening socket. The set of
//! listening sockets is process-wide, so this test lives alone in its binary.
#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use dbflux_core::own_listening_tcp_sockets;
use dbflux_egress_http::client::Client;
use dbflux_egress_http::testing::{Authority, FakeServer, PairDialer};
use dbflux_egress_http::{Route, TlsSettings};

#[test]
fn a_request_through_a_hop_binds_no_listener() {
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let authority = Authority::new();
    let server = Arc::new(FakeServer::new(authority.issue(&["db.example.test"])));
    let dialer = {
        let _guard = runtime.enter();
        PairDialer::new(Arc::clone(&server))
    };
    let before = own_listening_tcp_sockets();

    let client = Client::builder()
        .route(Route::Through(dialer.clone()))
        .tls(
            TlsSettings::new()
                .with_ca_pem(authority.pem.as_bytes())
                .expect("authority"),
        )
        .build()
        .expect("client");
    for _ in 0..2 {
        let body = client
            .get("https://db.example.test:8443/")
            .send()
            .expect("send")
            .text()
            .expect("body");
        assert_eq!(body, "ok");
    }

    assert_eq!(dialer.dialed.lock().expect("dialed").len(), 1);
    assert_eq!(own_listening_tcp_sockets(), before, "no listener was bound");
}
