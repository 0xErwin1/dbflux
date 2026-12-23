//! The SDK client against a fake HTTPS service reached through a fake hop.

use std::sync::Arc;

use aws_credential_types::Credentials;
use aws_sdk_sts::config::Region;
use bytes::Bytes;
use dbflux_core::own_listening_tcp_sockets;
use dbflux_egress_http::testing::{Authority, FakeServer, Handler, PairDialer};
use http_body_util::Full;
use hyper::Response;

use crate::egress::AwsEgress;

pub(super) const CALLER_IDENTITY: &str = r#"<GetCallerIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><GetCallerIdentityResult><Arn>arn:aws:iam::123456789012:user/test</Arn><UserId>AIDATEST</UserId><Account>123456789012</Account></GetCallerIdentityResult><ResponseMetadata><RequestId>request-1</RequestId></ResponseMetadata></GetCallerIdentityResponse>"#;

pub(super) fn xml(body: &'static str) -> Handler {
    Arc::new(move |_| {
        Response::builder()
            .header("content-type", "text/xml")
            .body(Full::new(Bytes::from(body)))
            .expect("response")
    })
}

fn sts_client(egress: &AwsEgress, endpoint: Option<&str>) -> aws_sdk_sts::Client {
    let mut config = aws_sdk_sts::Config::builder()
        .behavior_version_latest()
        .region(Region::new("us-east-1"))
        .credentials_provider(Credentials::new("AKIATEST", "secret", None, None, "test"))
        .http_client(
            egress
                .http_client()
                .expect("client")
                .expect("strict client"),
        );
    if let Some(endpoint) = endpoint {
        config = config.endpoint_url(endpoint);
    }
    aws_sdk_sts::Client::from_conf(config.build())
}

#[tokio::test(flavor = "multi_thread")]
async fn an_sdk_call_runs_through_the_hop_with_the_service_host_as_sni() {
    let _sockets = crate::SOCKET_TESTS.lock().await;
    let authority = Authority::new();
    let server = Arc::new(FakeServer::with_handler(
        authority.issue(&["sts.us-east-1.amazonaws.com"]),
        xml(CALLER_IDENTITY),
    ));
    let dialer = PairDialer::new(Arc::clone(&server));
    let egress = AwsEgress::through(dialer.clone()).with_authority_pem(authority.pem.as_bytes());
    let sts = sts_client(&egress, None);

    let before = own_listening_tcp_sockets();
    let identity = sts
        .get_caller_identity()
        .send()
        .await
        .expect("the call goes through the hop");
    let after = own_listening_tcp_sockets();

    assert_eq!(identity.account(), Some("123456789012"));
    assert_eq!(
        *dialer.dialed.lock().expect("dialed"),
        vec![("sts.us-east-1.amazonaws.com".to_string(), 443)],
        "the hop is asked for the service, not for itself"
    );
    let observed = server.observed.lock().expect("observed");
    assert_eq!(
        observed.server_names,
        vec![Some("sts.us-east-1.amazonaws.com".to_string())]
    );
    assert_eq!(observed.requests.len(), 1);
    let request = &observed.requests[0];
    assert_eq!(request.method, "POST");
    assert!(
        request
            .headers
            .iter()
            .any(|(name, value)| name == "authorization" && value.starts_with("AWS4-HMAC-SHA256")),
        "the request is signed: {:?}",
        request.headers
    );
    assert_eq!(before, after, "no port is bound for the hop");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_certificate_for_another_host_fails_the_call_without_sending_it() {
    let authority = Authority::new();
    let server = Arc::new(FakeServer::with_handler(
        authority.issue(&["somewhere-else.example.com"]),
        xml(CALLER_IDENTITY),
    ));
    let dialer = PairDialer::new(Arc::clone(&server));
    let egress = AwsEgress::through(dialer).with_authority_pem(authority.pem.as_bytes());
    let sts = sts_client(&egress, None);

    let error = sts
        .get_caller_identity()
        .send()
        .await
        .expect_err("the certificate does not verify for the service host");

    let text = format!("{error:?}");
    assert!(text.to_lowercase().contains("certificate"), "{text}");
    let failure = crate::egress::egress_failure(&error).expect("an egress failure");
    assert!(
        failure.message.to_lowercase().contains("certificate"),
        "{failure}"
    );
    assert!(
        !failure.retriable,
        "a certificate that does not verify is not transient"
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
async fn a_private_authority_is_not_trusted_unless_the_egress_adds_it() {
    let authority = Authority::new();
    let server = Arc::new(FakeServer::with_handler(
        authority.issue(&["sts.us-east-1.amazonaws.com"]),
        xml(CALLER_IDENTITY),
    ));
    let dialer = PairDialer::new(Arc::clone(&server));
    let sts = sts_client(&AwsEgress::through(dialer), None);

    let error = sts
        .get_caller_identity()
        .send()
        .await
        .expect_err("the built-in roots do not know the authority");

    assert!(format!("{error:?}").to_lowercase().contains("certificate"));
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
async fn a_plain_http_endpoint_is_refused_without_dialing() {
    let authority = Authority::new();
    let server = Arc::new(FakeServer::new(authority.issue(&["sts.example.com"])));
    let dialer = PairDialer::new(server);
    let egress = AwsEgress::through(dialer.clone()).with_authority_pem(authority.pem.as_bytes());
    let sts = sts_client(&egress, Some("http://sts.example.com"));

    let error = sts
        .get_caller_identity()
        .send()
        .await
        .expect_err("plain http is never spoken");

    assert!(
        format!("{error:?}").contains("PlainHttpRefused"),
        "{error:?}"
    );
    let failure = crate::egress::egress_failure(&error).expect("an egress failure");
    assert!(failure.message.contains("plain http"), "{failure}");
    assert!(!failure.retriable);
    assert!(
        dialer.dialed.lock().expect("dialed").is_empty(),
        "the hop is not used for a request the client refuses"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_dial_is_an_error_the_caller_sees() {
    let egress = AwsEgress::through(Arc::new(RefusingDialer));
    let sts = sts_client(&egress, None);

    let error = sts
        .get_caller_identity()
        .send()
        .await
        .expect_err("the hop refuses");

    assert!(format!("{error:?}").contains("hop refused"), "{error:?}");
    let failure = crate::egress::egress_failure(&error).expect("an egress failure");
    assert!(
        failure.retriable,
        "a hop that did not open is worth another try"
    );
}

struct RefusingDialer;

impl dbflux_core::StreamDialer for RefusingDialer {
    fn dial(
        &self,
        _host: &str,
        _port: u16,
    ) -> Result<dbflux_core::ProvidedStream, dbflux_core::DbError> {
        Err(dbflux_core::DbError::connection_failed("the hop refused"))
    }

    fn route(&self) -> dbflux_core::TransportRoute {
        dbflux_core::TransportRoute {
            kind: dbflux_core::TransportKind::Proxy,
            via: "test".to_string(),
        }
    }
}

/// The hop of a daemon in relaxed mode: it connects to loopback and lets the
/// profile decide about TLS.
pub(super) struct RelaxedHop;

impl dbflux_core::StreamDialer for RelaxedHop {
    fn dial(
        &self,
        _host: &str,
        port: u16,
    ) -> Result<dbflux_core::ProvidedStream, dbflux_core::DbError> {
        std::net::TcpStream::connect(("127.0.0.1", port))
            .map(dbflux_core::ProvidedStream::Tcp)
            .map_err(|error| dbflux_core::DbError::connection_failed(error.to_string()))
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

#[tokio::test(flavor = "multi_thread")]
async fn a_relaxed_hop_takes_a_plain_http_loopback_endpoint() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("address").port();
    std::thread::spawn(move || {
        use std::io::{Read, Write};
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buffer = [0_u8; 4096];
            let _read = stream.read(&mut buffer).unwrap_or(0);
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: text/xml\r\ncontent-length: {}\r\n\r\n{CALLER_IDENTITY}",
                CALLER_IDENTITY.len()
            );
            let _written = stream.write_all(response.as_bytes());
        }
    });
    let endpoint = format!("http://localhost:{port}");
    let egress = AwsEgress::through(Arc::new(RelaxedHop));
    egress
        .check_endpoint(Some(&endpoint))
        .expect("an http loopback endpoint is allowed");

    let identity = sts_client(&egress, Some(&endpoint))
        .get_caller_identity()
        .send()
        .await
        .expect("through the hop, in plain http");

    assert_eq!(identity.account(), Some("123456789012"));
}
