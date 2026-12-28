use std::time::Duration;

use dbflux_ipc::daemon_socket::{ALL_CAPABILITIES, OperatorCapability, OperatorOp, OperatorReply};

use super::*;
use crate::fake_server::{Script, spawn};

async fn connect(
    script: Script,
) -> (
    Result<(OperatorClient, ServerHello), ClientError>,
    Arc<crate::fake_server::ServerLog>,
) {
    let (stream, log) = spawn(script);
    let (reader, writer) = tokio::io::split(stream);
    let result = OperatorClient::connect(reader, writer, &ClientConfig::default()).await;
    (result, log)
}

fn connected(
    result: Result<(OperatorClient, ServerHello), ClientError>,
) -> (OperatorClient, ServerHello) {
    match result {
        Ok(pair) => pair,
        Err(error) => panic!("the handshake should succeed: {error}"),
    }
}

#[tokio::test]
async fn the_hello_names_the_version_and_carries_no_sequence_or_nonce() {
    let (result, log) = connect(Script::Normal).await;
    let (_client, hello) = connected(result);

    assert_eq!(hello.server_version, "9.9.9-test");
    assert_eq!(hello.capabilities, ALL_CAPABILITIES.to_vec());
    assert_eq!(
        hello.server_id,
        uuid::Uuid::parse_str(crate::fake_server::FAKE_SERVER_ID).ok()
    );
    let requests = log.requests();
    let first = requests.first().expect("the hello was sent");
    assert_eq!(first.sequence, None);
    assert_eq!(first.session_nonce, None);
    match &first.op {
        OperatorOp::Hello {
            protocol_version,
            client_name,
            capabilities,
        } => {
            assert_eq!(*protocol_version, OPERATOR_PROTOCOL_VERSION);
            assert!(client_name.starts_with("dbflux-desktop/"));
            assert_eq!(capabilities, &ALL_CAPABILITIES.to_vec());
        }
        other => panic!("the first frame is not a hello: {other:?}"),
    }
}

#[tokio::test]
async fn requests_carry_the_session_nonce_and_a_monotonic_sequence() {
    let (result, log) = connect(Script::Normal).await;
    let (client, _) = connected(result);

    for _ in 0..3 {
        let reply = client
            .request(OperatorOp::ListProfiles)
            .await
            .expect("reply");
        assert!(matches!(reply, OperatorReply::Profiles { .. }));
    }

    let requests = log.requests();
    let sequences: Vec<Option<u64>> = requests.iter().skip(1).map(|r| r.sequence).collect();
    assert_eq!(sequences, [Some(1), Some(2), Some(3)]);
    assert!(
        requests
            .iter()
            .skip(1)
            .all(|request| request.session_nonce.as_deref() == Some("fake-nonce-1"))
    );
    assert_eq!(
        log.violations(),
        Vec::new(),
        "the daemon's handshake accepted every frame"
    );
}

#[tokio::test]
async fn concurrent_requests_get_their_own_replies_even_out_of_order() {
    let (result, log) = connect(Script::ReverseTwo).await;
    let (client, _) = connected(result);

    let (profiles, approvals) = tokio::join!(
        client.request(OperatorOp::ListProfiles),
        client.request(OperatorOp::ListPendingApprovals),
    );

    assert!(
        matches!(profiles, Ok(OperatorReply::Profiles { .. })),
        "{profiles:?}"
    );
    assert!(
        matches!(approvals, Ok(OperatorReply::PendingApprovals { .. })),
        "{approvals:?}"
    );
    assert_eq!(log.violations(), Vec::new());
}

#[tokio::test]
async fn another_protocol_version_is_refused_not_negotiated() {
    for version in [1, 3] {
        let (result, _log) = connect(Script::WrongVersion(version)).await;

        let error = result.err().expect("refused");

        assert_eq!(error, ClientError::VersionMismatch { server: version });
    }
}

#[tokio::test]
async fn an_error_reply_to_the_hello_is_a_refusal() {
    let (result, _log) = connect(Script::RefuseHello).await;

    let error = result.err().expect("refused");

    assert_eq!(
        error,
        ClientError::Refused {
            code: "version_mismatch".to_string(),
            message: "no".to_string()
        }
    );
}

#[tokio::test]
async fn a_nonce_that_is_not_a_printable_token_is_refused() {
    let (result, _log) = connect(Script::BadNonce).await;

    let error = result.err().expect("refused");

    assert!(matches!(error, ClientError::Protocol(_)), "{error:?}");
}

#[tokio::test(start_paused = true)]
async fn a_server_that_never_answers_the_hello_times_out() {
    let (stream, _log) = spawn(Script::Silent);
    let (reader, writer) = tokio::io::split(stream);
    let config = ClientConfig {
        hello_timeout: Duration::from_secs(5),
        ..ClientConfig::default()
    };

    let error = OperatorClient::connect(reader, writer, &config)
        .await
        .err()
        .expect("times out");

    assert_eq!(error, ClientError::HelloTimeout);
}

#[tokio::test]
async fn a_server_that_hangs_up_ends_the_connection_and_fails_requests() {
    let (result, _log) = connect(Script::DropAfterHello).await;
    let (client, _) = connected(result);

    let reason = client.closed().await;

    assert_eq!(reason, "the server closed the connection");
    assert!(client.is_closed());
    let error = client
        .request(OperatorOp::ListProfiles)
        .await
        .expect_err("closed");
    assert_eq!(error, ClientError::Closed(reason));
}

#[tokio::test]
async fn a_frame_that_is_not_json_closes_the_connection() {
    let (result, _log) = connect(Script::GarbageAfterHello).await;
    let (client, _) = connected(result);

    let reason = client.closed().await;

    assert_eq!(reason, "the server sent a frame that is not a valid reply");
}

#[tokio::test]
async fn a_profile_listing_a_real_server_wrote_is_read_by_the_client() {
    let (result, _log) = connect(Script::CapturedProfiles).await;
    let (client, _) = connected(result);

    let reply = client.request(OperatorOp::ListProfiles).await;

    let Ok(OperatorReply::Profiles { profiles }) = reply else {
        panic!("the captured listing was not read: {reply:?}");
    };
    assert_eq!(profiles.len(), 2);
    assert!(
        profiles
            .iter()
            .all(|profile| profile.driver_metadata.is_some())
    );
}

#[tokio::test]
async fn a_result_holding_nan_and_infinity_does_not_close_the_link() {
    let (result, _log) = connect(Script::NonFiniteRows).await;
    let (client, _) = connected(result);

    let reply = client.request(execute(None)).await;

    let Ok(OperatorReply::StatementExecuted { results, .. }) = reply else {
        panic!("the result was not read: {reply:?}");
    };
    let row = &results.primary.result.rows[0];
    assert!(matches!(row[0], dbflux_core::Value::Float(f) if f.is_nan()));
    assert!(matches!(row[1], dbflux_core::Value::Float(f) if f == f64::INFINITY));
    assert!(matches!(row[2], dbflux_core::Value::Float(f) if f == f64::NEG_INFINITY));

    let next = client.request(OperatorOp::ListProfiles).await;
    assert!(
        matches!(next, Ok(OperatorReply::Profiles { .. })),
        "the link stayed open: {next:?}"
    );
}

#[tokio::test]
async fn a_reply_nobody_asked_for_closes_the_connection() {
    let (result, _log) = connect(Script::UnknownReply).await;
    let (client, _) = connected(result);

    let reason = client.closed().await;

    assert_eq!(reason, "the server sent a reply nobody asked for");
}

#[test]
fn text_from_the_server_is_reduced_to_printable_ascii() {
    assert_eq!(printable("ok\u{1b}[31m\nred\u{202e}", 64), "ok?[31m?red?");
    assert_eq!(printable(&"x".repeat(500), 10), "xxxxxxxxxx");
}

#[test]
fn an_outgoing_frame_is_built_in_one_exact_allocation_so_no_secret_bytes_are_left_behind() {
    let request = OperatorRequest {
        id: 2,
        sequence: Some(1),
        session_nonce: Some("fake-nonce-1".to_string()),
        op: OperatorOp::OpenSession {
            profile_id: "p".repeat(3000),
        },
    };

    let frame = encode_frame(&request).expect("encodes");

    assert_eq!(frame.last(), Some(&b'\n'));
    assert_eq!(
        frame.capacity(),
        frame.len(),
        "growing the buffer would copy the bytes and leave the old copy unzeroized"
    );
    let parsed: OperatorRequest =
        serde_json::from_slice(&frame[..frame.len() - 1]).expect("valid json");
    assert_eq!(parsed.id, 2);
}

#[test]
fn a_request_over_the_frame_cap_is_refused_before_it_is_sent() {
    let request = OperatorRequest {
        id: 2,
        sequence: Some(1),
        session_nonce: Some("fake-nonce-1".to_string()),
        op: OperatorOp::OpenSession {
            profile_id: "p".repeat(MAX_FRAME_BYTES),
        },
    };

    let error = encode_frame(&request).expect_err("too large");

    assert!(matches!(error, ClientError::Protocol(_)), "{error:?}");
}

async fn connect_with_request_timeout(script: Script, request_timeout: Duration) -> OperatorClient {
    let (stream, _log) = spawn(script);
    let (reader, writer) = tokio::io::split(stream);
    let config = ClientConfig {
        request_timeout,
        ..ClientConfig::default()
    };
    let (client, _hello) = OperatorClient::connect(reader, writer, &config)
        .await
        .expect("handshake");
    client
}

#[tokio::test(start_paused = true)]
async fn a_request_the_server_never_answers_times_out_and_leaves_the_connection_open() {
    let client = connect_with_request_timeout(Script::DeafAfterHello, Duration::from_secs(5)).await;

    let error = client
        .request(OperatorOp::ListProfiles)
        .await
        .expect_err("times out");

    assert_eq!(
        error,
        ClientError::RequestTimeout {
            after: Duration::from_secs(5)
        }
    );
    assert!(!client.is_closed());
}

#[tokio::test(start_paused = true)]
async fn a_reply_that_arrives_after_its_timeout_is_dropped_without_closing_the_connection() {
    let client = connect_with_request_timeout(
        Script::SlowFirstReply(Duration::from_secs(30)),
        Duration::from_secs(5),
    )
    .await;
    let error = client
        .request(OperatorOp::ListProfiles)
        .await
        .expect_err("times out");
    assert!(
        matches!(error, ClientError::RequestTimeout { .. }),
        "{error:?}"
    );

    tokio::time::sleep(Duration::from_secs(40)).await;

    assert!(
        !client.is_closed(),
        "a late reply is not a protocol violation"
    );
    let reply = client
        .request(OperatorOp::ListProfiles)
        .await
        .expect("the connection still works");
    assert!(matches!(reply, OperatorReply::Profiles { .. }));
}

#[test]
fn the_default_request_timeout_is_bounded() {
    assert_eq!(
        ClientConfig::default().request_timeout,
        Duration::from_secs(300)
    );
}

#[tokio::test(start_paused = true)]
async fn a_server_that_stops_answering_is_given_up_after_a_bounded_number_of_requests() {
    let client = connect_with_request_timeout(Script::DeafAfterHello, Duration::from_secs(1)).await;

    for _ in 0..MAX_ABANDONED_REQUESTS {
        let error = client
            .request(OperatorOp::ListProfiles)
            .await
            .expect_err("times out");
        assert!(
            matches!(error, ClientError::RequestTimeout { .. }),
            "{error:?}"
        );
        assert!(!client.is_closed(), "still within the bound");
    }
    let error = client
        .request(OperatorOp::ListProfiles)
        .await
        .expect_err("times out");

    assert!(
        matches!(error, ClientError::RequestTimeout { .. }),
        "{error:?}"
    );
    assert!(
        client.is_closed(),
        "the connection is given up past the bound"
    );
    assert!(
        client.shared.pending().is_empty(),
        "nothing is left in the table"
    );
}

#[tokio::test(start_paused = true)]
async fn a_request_whose_caller_goes_away_counts_as_abandoned() {
    let client =
        connect_with_request_timeout(Script::DeafAfterHello, Duration::from_secs(300)).await;

    for _ in 0..=MAX_ABANDONED_REQUESTS {
        let dropped = tokio::time::timeout(
            Duration::from_secs(1),
            client.request(OperatorOp::ListProfiles),
        )
        .await;
        assert!(dropped.is_err(), "the caller stopped waiting");
    }

    assert!(client.is_closed(), "dropped requests are bounded too");
}

#[tokio::test]
async fn an_oversized_request_does_not_consume_a_sequence_number() {
    let (client, _hello) = connected(connect(Script::Normal).await.0);
    let oversized = client
        .request(OperatorOp::OpenSession {
            profile_id: "p".repeat(MAX_FRAME_BYTES),
        })
        .await;
    assert!(matches!(oversized, Err(ClientError::Protocol(_))));

    let reply = client.request(OperatorOp::ListProfiles).await;

    assert!(reply.is_ok(), "{reply:?}");
    assert!(!client.is_closed());
}

/// Accepts the first write whole (the hello), then takes three bytes of the
/// next one and never accepts more.
struct StallingWriter<W> {
    inner: W,
    writes: usize,
}

impl<W: AsyncWrite + Unpin> AsyncWrite for StallingWriter<W> {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        bytes: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        self.writes += 1;
        match self.writes {
            1 => std::pin::Pin::new(&mut self.inner).poll_write(context, bytes),
            2 => {
                let prefix = &bytes[..3.min(bytes.len())];
                std::pin::Pin::new(&mut self.inner).poll_write(context, prefix)
            }
            _ => std::task::Poll::Pending,
        }
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(context)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(context)
    }
}

#[tokio::test(start_paused = true)]
async fn a_request_dropped_mid_write_closes_the_connection_instead_of_corrupting_the_next_frame() {
    let (stream, _log) = spawn(Script::Normal);
    let (reader, writer) = tokio::io::split(stream);
    let writer = StallingWriter {
        inner: writer,
        writes: 0,
    };
    let (client, _hello) = OperatorClient::connect(reader, writer, &ClientConfig::default())
        .await
        .expect("handshake");

    let dropped = tokio::time::timeout(
        Duration::from_secs(1),
        client.request(OperatorOp::ListProfiles),
    )
    .await;
    assert!(dropped.is_err(), "the write stalls and the caller gives up");

    assert!(
        client.is_closed(),
        "a half-written frame poisons the stream"
    );
    let next = client.request(OperatorOp::ListProfiles).await;
    assert!(matches!(next, Err(ClientError::Closed(_))), "{next:?}");
}

fn list_databases() -> OperatorOp {
    OperatorOp::ListDatabases {
        session_id: "session".to_string(),
    }
}

#[tokio::test]
async fn a_granular_schema_call_is_sent_when_the_server_advertised_it() {
    let (result, log) = connect(Script::Normal).await;
    let (client, _) = connected(result);

    assert!(client.supports(OperatorCapability::SchemaGranular));
    let reply = client.request(list_databases()).await.expect("reply");

    assert!(
        matches!(reply, OperatorReply::Databases { .. }),
        "{reply:?}"
    );
    assert!(
        log.requests()
            .iter()
            .any(|request| matches!(request.op, OperatorOp::ListDatabases { .. }))
    );
}

#[tokio::test]
async fn a_granular_schema_call_is_refused_locally_when_the_server_did_not_advertise_it() {
    let (result, log) = connect(Script::Capabilities(vec![OperatorCapability::Sessions])).await;
    let (client, hello) = connected(result);
    assert_eq!(hello.capabilities, vec![OperatorCapability::Sessions]);

    let error = client
        .request(list_databases())
        .await
        .expect_err("the capability is missing");

    assert_eq!(
        error,
        ClientError::CapabilityUnavailable {
            capability: OperatorCapability::SchemaGranular
        }
    );
    assert!(
        !log.requests()
            .iter()
            .any(|request| matches!(request.op, OperatorOp::ListDatabases { .. })),
        "nothing was written for the refused operation"
    );
    let reply = client
        .request(OperatorOp::ListProfiles)
        .await
        .expect("an old operation still works");
    assert!(matches!(reply, OperatorReply::Profiles { .. }));
    assert_eq!(
        log.violations(),
        Vec::new(),
        "the refused request used no sequence number"
    );
}

#[tokio::test]
async fn fetching_a_page_is_refused_locally_when_the_server_did_not_advertise_paging() {
    let (result, log) = connect(Script::Capabilities(vec![OperatorCapability::Sessions])).await;
    let (client, _) = connected(result);

    let error = client
        .request(OperatorOp::FetchPage {
            session_id: "session".to_string(),
            cursor: "cursor".to_string(),
        })
        .await
        .expect_err("the capability is missing");

    assert_eq!(
        error,
        ClientError::CapabilityUnavailable {
            capability: OperatorCapability::ResultPaging
        }
    );
    assert!(
        !log.requests()
            .iter()
            .any(|request| matches!(request.op, OperatorOp::FetchPage { .. })),
        "nothing was written for the refused operation"
    );
}

#[tokio::test]
async fn the_hello_declares_every_capability_the_client_understands() {
    let (result, log) = connect(Script::Normal).await;
    let _ = connected(result);

    let requests = log.requests();
    match &requests.first().expect("the hello").op {
        OperatorOp::Hello { capabilities, .. } => {
            assert!(capabilities.contains(&OperatorCapability::ResultPaging));
            assert!(capabilities.contains(&OperatorCapability::SchemaGranular));
        }
        other => panic!("not a hello: {other:?}"),
    }
}

fn execute(confirmation: Option<dbflux_ipc::daemon_socket::StatementConfirmation>) -> OperatorOp {
    OperatorOp::ExecuteStatement {
        session_id: "session".to_string(),
        request: Box::new(dbflux_ipc::driver_protocol::QueryRequestDto {
            sql: "DELETE FROM t".to_string(),
            params: Vec::new(),
            limit: None,
            offset: None,
            statement_timeout_ms: None,
            database: None,
            execution_context: None,
        }),
        confirmation,
    }
}

#[tokio::test]
async fn a_confirmation_is_refused_locally_when_the_server_did_not_advertise_typed_confirmation() {
    let (result, log) = connect(Script::Capabilities(vec![OperatorCapability::Sessions])).await;
    let (client, _) = connected(result);

    let error = client
        .request(execute(Some(
            dbflux_ipc::daemon_socket::StatementConfirmation {
                token: "t".to_string(),
                phrase: "prod".to_string(),
            },
        )))
        .await
        .expect_err("the capability is missing");

    assert_eq!(
        error,
        ClientError::CapabilityUnavailable {
            capability: OperatorCapability::TypedConfirmation
        }
    );
    assert!(
        !log.requests()
            .iter()
            .any(|request| matches!(request.op, OperatorOp::ExecuteStatement { .. })),
        "a confirmation never reaches a daemon that does not know it"
    );
}

#[tokio::test]
async fn a_statement_without_a_confirmation_is_sent_to_a_server_without_the_capability() {
    let (result, log) = connect(Script::Capabilities(vec![OperatorCapability::Sessions])).await;
    let (client, _) = connected(result);

    // The fake answers an unknown operation with an error reply; what matters
    // is that the request went out: statements work against every daemon.
    let reply = client.request(execute(None)).await.expect("a reply");

    assert!(matches!(reply, OperatorReply::Error { .. }), "{reply:?}");
    assert!(
        log.requests()
            .iter()
            .any(|request| matches!(request.op, OperatorOp::ExecuteStatement { .. }))
    );
}

#[tokio::test]
async fn a_driver_request_is_sent_through_the_tunnel_when_the_server_advertised_it() {
    use dbflux_ipc::driver_protocol::{DriverRequestBody, DriverResponseBody};

    let (result, log) = connect(Script::Normal).await;
    let (client, _) = connected(result);

    assert!(client.supports(OperatorCapability::DriverTunnel));
    let reply = client
        .driver_request("session", DriverRequestBody::Ping, None)
        .await
        .expect("a reply");

    match reply {
        OperatorReply::DriverResponse { body, .. } => {
            assert!(matches!(*body, DriverResponseBody::Pong), "{body:?}");
        }
        other => panic!("not a driver response: {other:?}"),
    }
    assert!(log.requests().iter().any(|request| matches!(
        &request.op,
        OperatorOp::DriverRequest { session_id, .. } if session_id == "session"
    )));
}

#[tokio::test]
async fn a_driver_request_is_refused_locally_when_the_server_did_not_advertise_the_tunnel() {
    use dbflux_ipc::driver_protocol::DriverRequestBody;

    let (result, log) = connect(Script::Capabilities(vec![OperatorCapability::Sessions])).await;
    let (client, _) = connected(result);

    let error = client
        .driver_request("session", DriverRequestBody::Ping, None)
        .await
        .expect_err("the capability is missing");

    assert_eq!(
        error,
        ClientError::CapabilityUnavailable {
            capability: OperatorCapability::DriverTunnel
        }
    );
    assert!(
        !log.requests()
            .iter()
            .any(|request| matches!(request.op, OperatorOp::DriverRequest { .. })),
        "nothing was written for the refused request"
    );
    client
        .request(OperatorOp::ListProfiles)
        .await
        .expect("an old operation still works");
    assert_eq!(
        log.violations(),
        Vec::new(),
        "the refused request used no sequence number"
    );
}

#[tokio::test]
async fn the_hello_declares_the_driver_tunnel() {
    let (result, log) = connect(Script::Normal).await;
    let _ = connected(result);

    match &log.requests().first().expect("the hello").op {
        OperatorOp::Hello { capabilities, .. } => {
            assert!(capabilities.contains(&OperatorCapability::DriverTunnel));
        }
        other => panic!("not a hello: {other:?}"),
    }
}

#[tokio::test]
async fn events_arrive_on_their_own_stream_and_never_disturb_a_reply() {
    use dbflux_ipc::daemon_socket::OperatorEvent;

    let (result, log) = connect(Script::EventsAroundReplies).await;
    let (client, _) = connected(result);
    let mut events = client.events();

    let reply = client
        .request(OperatorOp::ListProfiles)
        .await
        .expect("the reply is matched to its request");
    assert!(matches!(reply, OperatorReply::Profiles { .. }), "{reply:?}");

    let first = events.recv().await.expect("the first event");
    assert_eq!(first.sequence, 1);
    assert!(
        matches!(first.event, OperatorEvent::ApprovalPending { .. }),
        "{first:?}"
    );
    // The event this build does not know is not delivered; the sequence goes on.
    let next = events.recv().await.expect("the next event");
    assert_eq!(next.sequence, 3, "{next:?}");
    assert!(
        matches!(next.event, OperatorEvent::ApprovalExpired { .. }),
        "{next:?}"
    );
    assert!(!client.is_closed());
    assert_eq!(log.violations(), Vec::new());
}

#[tokio::test]
async fn an_unaudited_sign_in_keeps_its_result_and_a_notice_safe_to_show() {
    use dbflux_ipc::daemon_socket::{OperatorEvent, SsoLoginOutcome};

    let notice = "not audited\u{1b}[31m\u{202e}".to_string();
    let (result, _log) = connect(Script::UnauditedSignIn(notice)).await;
    let (client, _) = connected(result);
    let mut events = client.events();

    client
        .request(OperatorOp::ListProfiles)
        .await
        .expect("a reply");

    let event = events.recv().await.expect("the result");
    let OperatorEvent::SsoLoginFinished {
        outcome,
        audit_unavailable,
        ..
    } = event.event
    else {
        panic!("a sign-in result: {event:?}");
    };
    assert_eq!(outcome, SsoLoginOutcome::SignedIn);
    assert_eq!(audit_unavailable.as_deref(), Some("not audited?[31m?"));
}

#[tokio::test]
async fn an_event_whose_sequence_does_not_advance_closes_the_connection() {
    let (result, _log) = connect(Script::EventsOutOfOrder).await;
    let (client, _) = connected(result);
    let mut events = client.events();

    let outcome = client.request(OperatorOp::ListProfiles).await;

    assert!(outcome.is_err(), "{outcome:?}");
    let reason = client.closed().await;
    assert!(reason.contains("sequence"), "{reason}");
    // The event that was in order was still delivered before the violation.
    assert_eq!(events.recv().await.expect("the first").sequence, 5);
}

#[tokio::test]
async fn the_client_declares_push_events_in_its_hello() {
    let (result, log) = connect(Script::Normal).await;
    let _ = connected(result);

    let requests = log.requests();
    match &requests.first().expect("the hello").op {
        OperatorOp::Hello { capabilities, .. } => {
            assert!(capabilities.contains(&OperatorCapability::PushEvents));
        }
        other => panic!("not a hello: {other:?}"),
    }
}

#[test]
fn a_server_id_that_is_not_a_random_uuid_reads_as_none() {
    use super::parse_server_id;

    assert!(parse_server_id("3f2b8c1e-5a4d-4e6f-9b7a-1c2d3e4f5a6b").is_some());
    for bad in [
        "",
        "not-a-uuid",
        "00000000-0000-0000-0000-000000000000",
        "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
    ] {
        assert_eq!(parse_server_id(bad), None, "{bad}");
    }
}

#[test]
fn a_hello_reply_with_or_without_a_server_id_parses() {
    use super::parse_hello_reply;

    let without = br#"{"id":1,"type":"hello","protocol_version":2,"server_version":"9","session_nonce":"n","capabilities":[]}"#;
    let (_, hello) = parse_hello_reply(without).expect("an older server's hello");
    assert_eq!(hello.server_id, None);

    let with = br#"{"id":1,"type":"hello","protocol_version":2,"server_version":"9","session_nonce":"n","capabilities":[],"server_id":"3f2b8c1e-5a4d-4e6f-9b7a-1c2d3e4f5a6b"}"#;
    let (_, hello) = parse_hello_reply(with).expect("a newer server's hello");
    assert_eq!(
        hello.server_id,
        uuid::Uuid::parse_str("3f2b8c1e-5a4d-4e6f-9b7a-1c2d3e4f5a6b").ok()
    );

    let forged = br#"{"id":1,"type":"hello","protocol_version":2,"server_version":"9","session_nonce":"n","capabilities":[],"server_id":"\u001b[31m"}"#;
    let (_, hello) = parse_hello_reply(forged).expect("a hello with a junk id still parses");
    assert_eq!(hello.server_id, None);
}

#[tokio::test]
async fn a_reply_that_carries_the_audit_notice_hands_it_to_the_caller_that_asks() {
    let (result, log) = connect(Script::AuditUnavailable(
        "the audit row was not written".to_string(),
    ))
    .await;
    let (client, _) = connected(result);

    let (reply, notice) = client
        .request_noticed(OperatorOp::ListProfiles)
        .await
        .expect("a reply");

    assert!(matches!(reply, OperatorReply::Profiles { .. }), "{reply:?}");
    assert_eq!(notice.as_deref(), Some("the audit row was not written"));
    assert_eq!(log.violations(), Vec::new());
}

#[tokio::test]
async fn the_plain_request_still_answers_with_the_reply_alone_when_the_notice_is_there() {
    let (result, _log) = connect(Script::AuditUnavailable("not written".to_string())).await;
    let (client, _) = connected(result);

    let reply = client
        .request(OperatorOp::ListProfiles)
        .await
        .expect("a reply");

    assert!(matches!(reply, OperatorReply::Profiles { .. }), "{reply:?}");
}

#[tokio::test]
async fn a_reply_without_the_notice_has_none() {
    let (result, _log) = connect(Script::Normal).await;
    let (client, _) = connected(result);

    let (reply, notice) = client
        .request_noticed(OperatorOp::ListProfiles)
        .await
        .expect("a reply");

    assert!(matches!(reply, OperatorReply::Profiles { .. }), "{reply:?}");
    assert_eq!(notice, None);
}

#[tokio::test]
async fn a_notice_the_server_wrote_is_cut_to_printable_text() {
    let (result, _log) = connect(Script::AuditUnavailable("gone\u{1b}[31m red".to_string())).await;
    let (client, _) = connected(result);

    let (_, notice) = client
        .request_noticed(OperatorOp::ListProfiles)
        .await
        .expect("a reply");

    assert_eq!(notice.as_deref(), Some("gone?[31m red"));
}

#[tokio::test]
async fn a_driver_request_noticed_reaches_the_tunnel_with_its_notice() {
    use dbflux_ipc::driver_protocol::{DriverRequestBody, DriverResponseBody};

    let (result, _log) = connect(Script::AuditUnavailable("not written".to_string())).await;
    let (client, _) = connected(result);

    let (reply, notice) = client
        .request_noticed(OperatorOp::DriverRequest {
            session_id: "session".to_string(),
            body: Box::new(DriverRequestBody::Ping),
            confirmation: None,
        })
        .await
        .expect("a reply");

    match reply {
        OperatorReply::DriverResponse { body, .. } => {
            assert!(matches!(*body, DriverResponseBody::Pong), "{body:?}");
        }
        other => panic!("not a driver response: {other:?}"),
    }
    assert_eq!(notice.as_deref(), Some("not written"));
}

#[test]
fn a_hello_reply_names_the_egress_mode_and_an_unknown_one_reads_as_none() {
    use super::parse_hello_reply;
    use dbflux_core::DaemonEgressMode;

    let reply = |mode: &str| {
        format!(
            r#"{{"id":1,"type":"hello","protocol_version":2,"server_version":"9","session_nonce":"n","capabilities":[]{mode}}}"#
        )
    };
    let parsed = |mode: &str| {
        let (_, hello) = parse_hello_reply(reply(mode).as_bytes()).expect("parses");
        hello.egress_mode
    };

    assert_eq!(parsed(""), None);
    assert_eq!(
        parsed(r#","egress_mode":"strict""#),
        Some(DaemonEgressMode::Strict)
    );
    assert_eq!(
        parsed(r#","egress_mode":"relaxed""#),
        Some(DaemonEgressMode::Relaxed)
    );
    assert_eq!(parsed(r#","egress_mode":"open""#), None);
}

#[tokio::test]
async fn a_request_on_a_closed_connection_is_never_written() {
    let (result, _log) = connect(Script::DropAfterHello).await;
    let (client, _) = connected(result);
    let reason = client.closed().await;

    let error = client.send_request(OperatorOp::ListProfiles).await.err();

    assert_eq!(error, Some(ClientError::Closed(reason)));
}
