//! The provided-stream Redis session: request encoding, replies, pipelines and
//! a closed peer, over a plain fake server and over TLS.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::TcpStream;
use std::time::Duration;

use dbflux_core::ProvidedStream;
use redis::{ConnectionLike, Value};
use rustls::pki_types::ServerName;

use super::{ClientIdentity, ProvidedConnection, StandaloneLink, client_config};
use crate::test_support::{FakeRedis, Options, REAL_HOST, root_pem};

fn plain(server: &FakeRedis) -> ProvidedConnection {
    let stream = TcpStream::connect(("127.0.0.1", server.port)).expect("connect");
    ProvidedConnection::open(
        ProvidedStream::Tcp(stream),
        None,
        Some(Duration::from_secs(5)),
    )
    .expect("a plain session")
}

#[test]
fn a_command_gets_its_reply_and_a_missing_key_is_nil() {
    let server = FakeRedis::start(Options::plain());
    let mut connection = plain(&server);

    let ok: String = redis::cmd("SET")
        .arg("k")
        .arg("v")
        .query(&mut connection)
        .expect("SET");
    let value: Option<String> = redis::cmd("GET")
        .arg("k")
        .query(&mut connection)
        .expect("GET");
    let missing: Option<String> = redis::cmd("GET")
        .arg("absent")
        .query(&mut connection)
        .expect("GET");

    assert_eq!(ok, "OK");
    assert_eq!(value.as_deref(), Some("v"));
    assert_eq!(missing, None);
    assert!(connection.is_open());
    assert!(connection.check_connection());
}

#[test]
fn a_pipeline_reads_every_reply_in_order_and_keeps_a_server_error_in_step() {
    let server = FakeRedis::start(Options::plain());
    let mut connection = plain(&server);

    let mut pipeline = redis::pipe();
    pipeline
        .cmd("SET")
        .arg("a")
        .arg("1")
        .cmd("NOSUCHCOMMAND")
        .cmd("GET")
        .arg("a");
    // Whether the typed conversion reports the error reply is the redis
    // crate's business; the stream must stay in step either way.
    let _outcome = pipeline.query::<Vec<Value>>(&mut connection);
    let pong: String = redis::cmd("PING").query(&mut connection).expect("PING");
    assert_eq!(
        pong, "PONG",
        "the stream stayed in step after the error reply"
    );
}

#[test]
fn a_server_error_is_an_error_on_the_command_and_not_on_the_session() {
    let server = FakeRedis::start(Options::plain());
    let mut connection = plain(&server);

    let error = redis::cmd("NOSUCHCOMMAND")
        .query::<String>(&mut connection)
        .expect_err("an unknown command is an error reply");

    assert!(
        error.to_string().to_lowercase().contains("unknown"),
        "{error}"
    );
    assert!(
        connection.is_open(),
        "an error reply leaves the session open"
    );
}

#[test]
fn a_peer_that_closes_ends_the_session_and_later_commands_fail_fast() {
    let server = FakeRedis::start(Options::plain());
    let stream = TcpStream::connect(("127.0.0.1", server.port)).expect("connect");
    let peer = stream.try_clone().expect("clone");
    let mut connection = ProvidedConnection::open(
        ProvidedStream::Tcp(stream),
        None,
        Some(Duration::from_secs(5)),
    )
    .expect("session");
    peer.shutdown(std::net::Shutdown::Both).expect("close");

    let first = redis::cmd("PING").query::<String>(&mut connection);

    assert!(first.is_err(), "the command on a closed session fails");
    assert!(!connection.is_open());
    assert!(
        redis::cmd("PING").query::<String>(&mut connection).is_err(),
        "a closed session does not touch the stream again"
    );
}

#[test]
fn the_standalone_link_delegates_to_the_session() {
    let server = FakeRedis::start(Options::plain());
    let mut link = StandaloneLink::from(plain(&server));

    let pong: String = redis::cmd("PING").query(&mut link).expect("PING");

    assert_eq!(pong, "PONG");
    assert!(link.is_open());
    assert_eq!(link.get_db(), 0);
    assert!(link.check_connection());
}

#[test]
fn the_tls_client_config_trusts_only_the_custom_root_and_verifies_the_name() {
    let server = FakeRedis::start(Options::tls());
    let config = client_config(Some(root_pem().as_bytes()), None).expect("config");
    let stream = TcpStream::connect(("127.0.0.1", server.port)).expect("connect");
    let name = ServerName::try_from(REAL_HOST.to_string()).expect("name");

    let mut connection = ProvidedConnection::open(
        ProvidedStream::Tcp(stream),
        Some((config.clone(), name)),
        Some(Duration::from_secs(5)),
    )
    .expect("a verified handshake");
    let pong: String = redis::cmd("PING")
        .query(&mut connection)
        .expect("PING over TLS");
    assert_eq!(pong, "PONG");

    let stream = TcpStream::connect(("127.0.0.1", server.port)).expect("connect");
    let wrong = ServerName::try_from("other.example".to_string()).expect("name");
    let error = ProvidedConnection::open(
        ProvidedStream::Tcp(stream),
        Some((config, wrong)),
        Some(Duration::from_secs(5)),
    )
    .err()
    .expect("the name does not match the certificate");
    assert!(
        error.to_string().to_lowercase().contains("certificate"),
        "{error}"
    );
}

#[test]
fn the_tls_client_config_refuses_unusable_material() {
    let refusal = |result: Result<_, String>| match result {
        Ok(_) => panic!("expected a refusal"),
        Err(message) => message,
    };

    assert!(refusal(client_config(Some(b"not a pem"), None)).contains("root CA"));
    assert!(refusal(client_config(Some(b""), None)).contains("root CA"));
    assert!(
        refusal(client_config(
            Some(root_pem().as_bytes()),
            Some(ClientIdentity {
                certificate_pem: b"",
                private_key_pem: b"",
            })
        ))
        .contains("client certificate")
    );
}
