//! A session over a hop must never bind a local port (C6): the client, its
//! runtime and the connections it opens hold no listening socket. The set of
//! listening sockets is process-wide, so this test lives alone in its binary.
#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::result_large_err)]

use std::sync::Arc;

use dbflux_core::{ConnectionProfile, DbConfig, DbDriver, QueryRequest, own_listening_tcp_sockets};
use dbflux_driver_turso::TursoDriver;
use dbflux_egress_http::install_process_authorities;
use dbflux_egress_http::testing::{Authority, FakeServer, PairDialer, reply};

const PIPELINE_ANSWER: &str = r#"{"baton":null,"results":[
    {"type":"ok","response":{"type":"batch","result":{
        "step_results":[{"cols":[{"name":"1","decltype":null}],
            "rows":[[{"type":"integer","value":"1"}]],"affected_row_count":0}],
        "step_errors":[null]}}},
    {"type":"ok","response":{"type":"get_autocommit","is_autocommit":true}}]}"#;

#[test]
fn a_session_through_a_hop_binds_no_listener() {
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let authority = Authority::new();
    install_process_authorities(authority.pem.as_bytes()).expect("authority");
    let server = Arc::new(FakeServer::with_handler(
        authority.issue(&["db.example.test"]),
        Arc::new(|_| {
            reply(
                200,
                &[("content-type", "application/json")],
                PIPELINE_ANSWER.as_bytes(),
            )
        }),
    ));
    let dialer = {
        let _guard = runtime.enter();
        PairDialer::new(Arc::clone(&server))
    };
    let profile = ConnectionProfile::new(
        "turso",
        DbConfig::Turso {
            url: "libsql://db.example.test".to_string(),
        },
    );
    let before = own_listening_tcp_sockets();

    let connection = TursoDriver::new()
        .connect_with_transport(&profile, None, None, dialer.clone())
        .expect("connects");
    let result = connection
        .execute(&QueryRequest::new("SELECT 1"))
        .expect("runs");

    assert_eq!(result.rows.len(), 1);
    assert_eq!(
        dialer.dialed.lock().expect("dialed").clone(),
        vec![("db.example.test".to_string(), 443)]
    );
    assert_eq!(own_listening_tcp_sockets(), before, "no listener was bound");
}
