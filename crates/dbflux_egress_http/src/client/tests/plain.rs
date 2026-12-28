use std::io::{Read, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use flate2::Compression;
use flate2::write::GzEncoder;

use super::fixture::{Next, Server, respond};
use crate::client::{Client, ClientBuilder, ErrorKind};

fn desktop() -> ClientBuilder {
    Client::builder()
        .allow_plain_http()
        .user_agent("dbflux-test")
}

fn gzip(data: &[u8]) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(data).expect("compress");
    encoder.finish().expect("finish")
}

#[test]
fn a_response_carries_its_status_headers_and_body() {
    let server = Server::start(|_, stream| {
        respond(stream, 201, &[("X-Answer", "42")], b"created");
        Next::KeepAlive
    });
    let client = desktop().build().expect("client");

    let response = client.get(server.url("/items")).send().expect("send");

    assert_eq!(response.status().as_u16(), 201);
    assert_eq!(response.headers().get("x-answer").expect("header"), "42");
    assert_eq!(response.text().expect("body"), "created");
}

#[test]
fn an_error_status_is_a_response_and_not_an_error() {
    let server = Server::start(|_, stream| {
        respond(stream, 503, &[("Retry-After", "7")], b"busy");
        Next::KeepAlive
    });
    let client = desktop().build().expect("client");

    let response = client
        .get(server.url("/"))
        .send()
        .expect("a 503 is a response");

    assert_eq!(response.status().as_u16(), 503);
    assert_eq!(response.headers().get("retry-after").expect("header"), "7");
}

#[test]
fn the_strict_default_refuses_plain_http_without_connecting() {
    let server = Server::ok();
    let client = Client::builder().build().expect("client");

    let error = client
        .get(server.url("/"))
        .send()
        .expect_err("plain http is refused");

    assert_eq!(error.kind(), ErrorKind::Connect);
    assert!(error.to_string().contains("plain http"), "{error}");
    assert_eq!(server.connections(), 0, "nothing was dialed");
}

#[test]
fn a_request_carries_method_query_headers_auth_agent_and_body() {
    let server = Server::ok();
    let client = desktop().build().expect("client");

    client
        .post(server.url("/v1/statement"))
        .query(&[("database", "my db"), ("q", "a&b=c")])
        .query(&[("limit", 5_u32)])
        .header("X-Trino-Session", "a=1")
        .header("X-Trino-Session", "b=2")
        .basic_auth("alice", Some("s3cret"))
        .body("select 1")
        .send()
        .expect("send");

    let seen = server.seen().pop().expect("a request");
    assert_eq!(
        seen.request_line,
        "POST /v1/statement?database=my+db&q=a%26b%3Dc&limit=5 HTTP/1.1"
    );
    assert_eq!(seen.headers_named("x-trino-session"), vec!["a=1", "b=2"]);
    // base64("alice:s3cret")
    assert_eq!(seen.header("authorization"), Some("Basic YWxpY2U6czNjcmV0"));
    assert_eq!(seen.header("user-agent"), Some("dbflux-test"));
    assert_eq!(seen.header("content-length"), Some("8"));
    assert_eq!(seen.body, b"select 1");
    assert!(
        seen.header("host")
            .is_some_and(|host| host.starts_with("127.0.0.1:"))
    );
}

#[test]
fn basic_auth_without_a_password_sends_an_empty_one_and_bearer_is_supported() {
    let server = Server::ok();
    let client = desktop().build().expect("client");

    client
        .get(server.url("/a"))
        .basic_auth("default", None::<&str>)
        .send()
        .expect("send");
    client
        .get(server.url("/b"))
        .bearer_auth("tok")
        .send()
        .expect("send");

    let seen = server.seen();
    // base64("default:")
    assert_eq!(seen[0].header("authorization"), Some("Basic ZGVmYXVsdDo="));
    assert_eq!(seen[1].header("authorization"), Some("Bearer tok"));
}

#[test]
fn a_request_accepts_anything_unless_it_says_otherwise() {
    let server = Server::ok();
    let client = desktop().build().expect("client");

    client.get(server.url("/a")).send().expect("send");
    client
        .get(server.url("/b"))
        .header("Accept", "application/csv")
        .send()
        .expect("send");

    let seen = server.seen();
    assert_eq!(seen[0].header("accept"), Some("*/*"));
    assert_eq!(seen[1].header("accept"), Some("application/csv"));
}

#[test]
fn a_json_body_sets_its_content_type() {
    let server = Server::ok();
    let client = desktop().build().expect("client");

    client
        .post(server.url("/q"))
        .header("Accept", "application/csv")
        .json(&serde_json::json!({"query": "x", "type": "flux"}))
        .send()
        .expect("send");

    let seen = server.seen().pop().expect("a request");
    assert_eq!(seen.header("content-type"), Some("application/json"));
    assert_eq!(seen.header("accept"), Some("application/csv"));
    let body: serde_json::Value = serde_json::from_slice(&seen.body).expect("json");
    assert_eq!(body["type"], "flux");
}

#[test]
fn a_malformed_header_or_url_is_reported_when_the_request_is_sent() {
    let client = desktop().build().expect("client");

    let bad_header = client
        .get("http://127.0.0.1:1/")
        .header("bad name", "x")
        .send()
        .expect_err("header");
    let bad_url = client.get("not a url").send().expect_err("url");

    assert_eq!(bad_header.kind(), ErrorKind::Builder);
    assert_eq!(bad_url.kind(), ErrorKind::Builder);
}

#[test]
fn a_chunked_response_is_read_whole() {
    let server = Server::start(|_, stream| {
        stream
            .write_all(
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n7\r\n, world\r\n0\r\n\r\n",
            )
            .expect("write");
        Next::KeepAlive
    });
    let client = desktop().build().expect("client");

    let response = client.get(server.url("/")).send().expect("send");

    assert_eq!(response.text().expect("body"), "hello, world");
}

#[test]
fn a_body_that_ends_with_the_connection_is_read_whole() {
    let server = Server::start(|_, stream| {
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nuntil the end")
            .expect("write");
        Next::Close
    });
    let client = desktop().build().expect("client");

    let response = client.get(server.url("/")).send().expect("send");

    assert_eq!(response.text().expect("body"), "until the end");
}

#[test]
fn a_large_body_is_read_in_full() {
    let payload = vec![b'x'; 6 * 1024 * 1024];
    let sent = payload.clone();
    let server = Server::start(move |_, stream| {
        respond(stream, 200, &[], &sent);
        Next::KeepAlive
    });
    let client = desktop().build().expect("client");

    let body = client
        .get(server.url("/"))
        .send()
        .expect("send")
        .bytes()
        .expect("body");

    assert_eq!(body.len(), payload.len());
}

#[test]
fn gzip_is_requested_decoded_and_its_headers_dropped() {
    let compressed = gzip(b"{\"rows\":[1,2,3]}");
    let server = Server::start(move |_, stream| {
        respond(stream, 200, &[("Content-Encoding", "gzip")], &compressed);
        Next::KeepAlive
    });
    let client = desktop().gzip(true).build().expect("client");

    let response = client.get(server.url("/")).send().expect("send");

    assert!(response.headers().get("content-encoding").is_none());
    assert!(response.content_length().is_none());
    assert_eq!(response.text().expect("body"), "{\"rows\":[1,2,3]}");
    let seen = server.seen().pop().expect("a request");
    assert_eq!(seen.header("accept-encoding"), Some("gzip"));
}

#[test]
fn gzip_is_neither_requested_nor_decoded_when_it_is_off() {
    let compressed = gzip(b"plain");
    let expected = compressed.clone();
    let server = Server::start(move |_, stream| {
        respond(stream, 200, &[("Content-Encoding", "gzip")], &compressed);
        Next::KeepAlive
    });
    let client = desktop().gzip(false).build().expect("client");

    let response = client.get(server.url("/")).send().expect("send");

    assert!(response.headers().get("content-encoding").is_some());
    assert_eq!(response.bytes().expect("body"), expected);
    assert!(server.seen()[0].header("accept-encoding").is_none());
}

#[test]
fn a_connection_is_reused_while_the_server_keeps_it_alive() {
    let server = Server::ok();
    let client = desktop().build().expect("client");

    // The pool takes a connection back on a runtime task, so the next request can
    // start first and dial another one. Ask until two requests have found one
    // waiting; without reuse every request dials and this never happens.
    let mut requests = 0;
    while requests < server.connections() + 2 {
        assert!(
            requests < 100,
            "{requests} requests used {} connections",
            server.connections()
        );
        let body = client
            .get(server.url("/"))
            .send()
            .expect("send")
            .text()
            .expect("body");
        assert_eq!(body, "ok");
        requests += 1;
    }
}

#[test]
fn a_clone_shares_the_pool_and_a_closing_server_gets_a_new_connection() {
    let server = Server::start(|_, stream| {
        respond(stream, 200, &[("Connection", "close")], b"ok");
        Next::Close
    });
    let client = desktop().build().expect("client");
    let clone = client.clone();

    client
        .get(server.url("/"))
        .send()
        .expect("first")
        .text()
        .expect("body");
    clone
        .get(server.url("/"))
        .send()
        .expect("second")
        .text()
        .expect("body");

    assert_eq!(server.connections(), 2);
}

#[test]
fn the_body_streams_as_it_arrives() {
    let second_sent = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&second_sent);
    let server = Server::start(move |_, stream| {
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nfirst")
            .expect("head");
        stream.flush().expect("flush");
        thread::sleep(Duration::from_millis(700));
        flag.store(true, Ordering::SeqCst);
        stream.write_all(b"later").expect("rest");
        Next::KeepAlive
    });
    let client = desktop().build().expect("client");

    let mut response = client.get(server.url("/")).send().expect("send");
    let mut first = [0_u8; 5];
    response.read_exact(&mut first).expect("the first chunk");

    assert_eq!(&first, b"first");
    assert!(
        !second_sent.load(Ordering::SeqCst),
        "the first bytes were read before the server sent the rest"
    );
    let mut rest = String::new();
    response.read_to_string(&mut rest).expect("the rest");
    assert_eq!(rest, "later");
}

#[test]
fn dropping_a_response_before_its_end_closes_the_connection() {
    let client_left = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&client_left);
    let server = Server::start(move |_, stream| {
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000000000\r\n\r\n")
            .expect("head");
        let block = vec![b'x'; 64 * 1024];
        loop {
            if stream.write_all(&block).is_err() {
                flag.store(true, Ordering::SeqCst);
                return Next::Close;
            }
            thread::sleep(Duration::from_millis(5));
        }
    });
    let client = desktop().build().expect("client");

    let mut response = client.get(server.url("/")).send().expect("send");
    let mut head = [0_u8; 16];
    response.read_exact(&mut head).expect("some bytes");
    drop(response);

    let deadline = Instant::now() + Duration::from_secs(10);
    while !client_left.load(Ordering::SeqCst) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    assert!(
        client_left.load(Ordering::SeqCst),
        "the server saw the client leave"
    );
}

#[test]
fn the_timeout_covers_the_wait_for_the_response_head() {
    let server = Server::start(|_, stream| {
        thread::sleep(Duration::from_secs(3));
        let _ignored = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
        Next::Close
    });
    let client = desktop()
        .timeout(Duration::from_millis(300))
        .build()
        .expect("client");

    let started = Instant::now();
    let error = client.get(server.url("/")).send().expect_err("timed out");

    assert!(error.is_timeout(), "{error}");
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[test]
fn the_timeout_covers_the_body() {
    let server = Server::start(|_, stream| {
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc")
            .expect("head");
        stream.flush().expect("flush");
        thread::sleep(Duration::from_secs(3));
        Next::Close
    });
    let client = desktop()
        .timeout(Duration::from_millis(300))
        .build()
        .expect("client");

    let started = Instant::now();
    let response = client
        .get(server.url("/"))
        .send()
        .expect("the head arrives in time");
    let error = response.bytes().expect_err("the body does not");

    assert!(error.to_string().contains("timed out"), "{error}");
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[test]
fn a_request_timeout_replaces_the_client_default() {
    let server = Server::start(|_, stream| {
        thread::sleep(Duration::from_millis(600));
        respond(stream, 200, &[], b"late");
        Next::Close
    });
    let client = desktop()
        .timeout(Duration::from_millis(200))
        .build()
        .expect("client");

    let body = client
        .get(server.url("/"))
        .timeout(Duration::from_secs(5))
        .send()
        .expect("a longer timeout lets it finish")
        .text()
        .expect("body");

    assert_eq!(body, "late");
}

#[test]
fn a_redirect_is_returned_and_never_followed() {
    let server = Server::start(|_, stream| {
        respond(
            stream,
            302,
            &[("Location", "http://127.0.0.1:1/elsewhere")],
            b"",
        );
        Next::KeepAlive
    });
    let client = desktop().build().expect("client");

    let response = client
        .get(server.url("/start"))
        .bearer_auth("secret")
        .send()
        .expect("send");

    assert_eq!(response.status().as_u16(), 302);
    assert_eq!(
        response.headers().get("location").expect("location"),
        "http://127.0.0.1:1/elsewhere"
    );
    assert_eq!(server.seen().len(), 1);
}

#[test]
fn a_refused_connection_is_a_connect_error() {
    let port = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        listener.local_addr().expect("address").port()
    };
    let client = desktop().build().expect("client");

    let error = client
        .get(format!("http://127.0.0.1:{port}/"))
        .send()
        .expect_err("nobody listens");

    assert!(error.is_connect(), "{error}");
}

#[test]
fn a_url_with_credentials_is_refused() {
    let server = Server::ok();
    let client = desktop().build().expect("client");

    let error = client
        .get(format!("http://user:pw@127.0.0.1:{}/", server.port))
        .send()
        .expect_err("credentials belong in basic_auth");

    assert_eq!(error.kind(), ErrorKind::Builder);
    assert_eq!(server.connections(), 0);
}
