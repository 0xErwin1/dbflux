use super::*;
use dbflux_ipc::envelope::ProtocolVersion;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub(super) const TOKEN: &str = "private-fixture-auth";

/// Asserts that the GUI side of `peer` observes no request at all: the read
/// either times out or ends at the closed stream, and only a message fails.
async fn assert_no_request_written(peer: &mut tokio::io::DuplexStream) {
    let read = tokio::time::timeout(
        Duration::from_millis(1),
        recv_app_control_msg::<_, AppControlRequest>(peer),
    )
    .await;
    assert!(
        !matches!(read, Ok(Ok(_))),
        "no request may be written once the deadline is spent"
    );
}

/// The absolute instant a request starting now must finish by.
fn deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + TRANSACTION_TIMEOUT
}

fn ping() -> IpcMessage {
    IpcMessage::Ping
}

#[tokio::test(start_paused = true)]
async fn a_reply_carries_the_request_id_and_an_app_control_version() {
    let (stream, mut peer) = tokio::io::duplex(4096);
    let client = AppControlClient::fixture(vec![stream]);
    let server = async {
        let request: AppControlRequest = recv_app_control_msg(&mut peer).await.unwrap();
        assert_eq!(request.auth_token.as_deref(), Some(TOKEN));
        assert_eq!(request.protocol_version, APP_CONTROL_VERSION);
        send_app_control_msg(
            &mut peer,
            &AppControlResponse::ok(
                request.request_id,
                IpcResponse::Pong {
                    version: "fixture".into(),
                },
            ),
        )
        .await
        .unwrap();
    };
    let (reply, ()) = tokio::join!(client.request(ping(), 1), server);
    assert!(matches!(reply, Some(IpcResponse::Pong { .. })));
}

#[tokio::test(start_paused = true)]
async fn a_gui_that_speaks_an_older_minor_is_not_visible() {
    for (minor, visible) in [(0, false), (1, false), (2, true)] {
        let (stream, mut peer) = tokio::io::duplex(4096);
        let client = AppControlClient::fixture(vec![stream]);
        let server = async move {
            let request: AppControlRequest = recv_app_control_msg(&mut peer).await.unwrap();
            let mut response = AppControlResponse::ok(
                request.request_id,
                IpcResponse::McpExecutionRegistered { accepted: true },
            );
            response.protocol_version = ProtocolVersion::new(1, minor);
            send_app_control_msg(&mut peer, &response).await.unwrap();
        };
        let (reply, ()) = tokio::join!(client.request(ping(), 2), server);
        assert_eq!(
            reply.is_some(),
            visible,
            "an app-control minor {minor} reply"
        );
    }
}

#[tokio::test]
async fn a_reply_from_another_major_or_request_is_not_visible() {
    for case in 0..2 {
        let (stream, mut peer) = tokio::io::duplex(4096);
        let client = AppControlClient::fixture(vec![stream]);
        let server = async move {
            let request: AppControlRequest = recv_app_control_msg(&mut peer).await.unwrap();
            let mut response = AppControlResponse::ok(request.request_id, IpcResponse::Ok);
            match case {
                0 => response.protocol_version.major = 2,
                _ => response.request_id = request.request_id.wrapping_add(1),
            }
            send_app_control_msg(&mut peer, &response).await.unwrap();
        };
        let (reply, ()) = tokio::join!(client.request(ping(), 1), server);
        assert!(reply.is_none(), "case {case}");
    }
}

#[tokio::test]
async fn an_exhausted_fixture_replies_without_any_io() {
    let client = AppControlClient::unavailable();
    assert!(client.request(ping(), 1).await.is_none());
    assert_eq!(client.remaining_fixture_streams(), 0);
}

#[tokio::test]
async fn malformed_oversized_short_and_closed_replies_skip() {
    for bytes in [
        vec![1, 0, 0, 0, 255],
        vec![1, 0, 0, 0],
        vec![1, 16, 0, 0],
        vec![],
    ] {
        let (stream, mut peer) = tokio::io::duplex(4096);
        let client = AppControlClient::fixture(vec![stream]);
        let server = async {
            let _: AppControlRequest = recv_app_control_msg(&mut peer).await.unwrap();
            peer.write_all(&bytes).await.unwrap();
            drop(peer);
        };
        let (result, ()) = tokio::join!(client.request(ping(), 1), server);
        assert!(result.is_none());
    }
}

#[tokio::test]
async fn missing_token_does_not_poll_connection_and_missing_owner_skips() {
    let connection = std::future::poll_fn(
        |_| -> std::task::Poll<io::Result<tokio::io::DuplexStream>> {
            panic!("missing auth must not connect");
        },
    );
    assert!(
        transaction(connection, None, ping(), deadline(), 1)
            .await
            .is_none()
    );
    let missing =
        async { Err::<tokio::io::DuplexStream, _>(io::Error::from(io::ErrorKind::NotFound)) };
    assert!(
        transaction(missing, Some(TOKEN.into()), ping(), deadline(), 1)
            .await
            .is_none()
    );
}

/// A deadline that is already spent must not even connect: the transport starts
/// no step it has no time left for, even when the connection is ready at once.
#[tokio::test(start_paused = true)]
async fn a_spent_deadline_never_connects() {
    let connection = std::future::poll_fn(
        |_| -> std::task::Poll<io::Result<tokio::io::DuplexStream>> {
            panic!("a spent deadline must not connect");
        },
    );
    assert!(
        transaction(
            connection,
            Some(TOKEN.into()),
            ping(),
            tokio::time::Instant::now(),
            1,
        )
        .await
        .is_none()
    );
}

/// A connection that only opens once the budget is spent must not send: the
/// request has already failed its deadline, and the reply it would get is not
/// one in time.
#[tokio::test(start_paused = true)]
async fn a_connection_that_opens_after_the_deadline_never_sends() {
    let (stream, mut peer) = tokio::io::duplex(4096);
    let result = transaction(
        async move {
            tokio::time::sleep(TRANSACTION_TIMEOUT).await;
            Ok(stream)
        },
        Some(TOKEN.into()),
        ping(),
        deadline(),
        1,
    )
    .await;

    assert!(
        result.is_none(),
        "a connection that opens after the deadline answers nothing"
    );
    assert_no_request_written(&mut peer).await;
}

#[tokio::test(start_paused = true)]
async fn single_deadline_includes_connect_and_read_and_closes_resource() {
    let (stream, mut peer) = tokio::io::duplex(4096);
    let connection = async {
        tokio::time::sleep(Duration::from_millis(150)).await;
        Ok(stream)
    };
    let server = async {
        let _: AppControlRequest = recv_app_control_msg(&mut peer).await.unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        let mut byte = [0];
        assert_eq!(peer.read(&mut byte).await.unwrap(), 0);
    };
    let operation = async {
        let started = tokio::time::Instant::now();
        let result = transaction(connection, Some(TOKEN.into()), ping(), deadline(), 1).await;
        assert!(result.is_none());
        assert_eq!(started.elapsed(), TRANSACTION_TIMEOUT);
    };
    tokio::join!(operation, server);
}

#[tokio::test(start_paused = true)]
async fn single_deadline_includes_backpressured_write_and_reply_read() {
    let (stream, mut peer) = tokio::io::duplex(1);
    let server = async {
        tokio::time::sleep(Duration::from_millis(150)).await;
        let _: AppControlRequest = recv_app_control_msg(&mut peer).await.unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        let mut byte = [0];
        assert_eq!(peer.read(&mut byte).await.unwrap(), 0);
    };
    let operation = async {
        let started = tokio::time::Instant::now();
        assert!(
            transaction(
                async { Ok(stream) },
                Some(TOKEN.into()),
                ping(),
                deadline(),
                1,
            )
            .await
            .is_none()
        );
        assert_eq!(started.elapsed(), TRANSACTION_TIMEOUT);
    };
    tokio::join!(operation, server);
}

#[tokio::test(start_paused = true)]
async fn blocked_write_uses_same_deadline_and_drops_stream() {
    let (stream, mut peer) = tokio::io::duplex(1);
    let started = tokio::time::Instant::now();
    assert!(
        transaction(
            async { Ok(stream) },
            Some(TOKEN.into()),
            ping(),
            deadline(),
            1,
        )
        .await
        .is_none()
    );
    assert_eq!(started.elapsed(), TRANSACTION_TIMEOUT);
    let mut remaining = Vec::new();
    peer.read_to_end(&mut remaining).await.unwrap();
    assert_eq!(remaining.len(), 1);
}

#[tokio::test]
async fn cancel_read_drops_stream_without_cleanup_task() {
    let (stream, mut peer) = tokio::io::duplex(4096);
    let mut operation = Box::pin(transaction(
        async { Ok(stream) },
        Some(TOKEN.into()),
        ping(),
        deadline(),
        1,
    ));
    tokio::select! {
        result = &mut operation => panic!("unexpected completion: {}", result.is_some()),
        request = recv_app_control_msg::<_, AppControlRequest>(&mut peer) => { request.unwrap(); }
    }
    drop(operation);
    let mut byte = [0];
    assert_eq!(peer.read(&mut byte).await.unwrap(), 0);
}

/// A token read that spends the whole budget must not open a request.
///
/// The deadline is absolute, so authentication that takes all of it leaves the
/// transport no time at all: a connection that could be used at once must not
/// be used, and no request may be written after the deadline.
#[tokio::test(start_paused = true)]
async fn a_token_read_that_spends_the_budget_never_starts_the_transport() {
    let (stream, mut peer) = tokio::io::duplex(4096);
    let connected = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));

    let result = request_within(
        async {
            tokio::time::sleep(TRANSACTION_TIMEOUT).await;
            Ok(TOKEN.to_string())
        },
        {
            let connected = connected.clone();
            async move {
                connected.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(stream)
            }
        },
        ping(),
        1,
    )
    .await;

    assert!(
        result.is_none(),
        "a deadline spent on authentication leaves no request to make"
    );
    assert!(
        !connected.load(std::sync::atomic::Ordering::SeqCst),
        "the transport must not start once the deadline is spent"
    );
    assert_no_request_written(&mut peer).await;
}

/// The token read and the transport share one absolute deadline, so a slow
/// authentication stage does not buy the request a second budget.
#[tokio::test(start_paused = true)]
async fn authentication_and_transport_share_one_deadline() {
    let (stream, _slow_gui) = tokio::io::duplex(4096);
    let started = tokio::time::Instant::now();

    let result = request_within(
        async {
            // Reading the token file took most of the request's budget.
            tokio::time::sleep(TRANSACTION_TIMEOUT - Duration::from_millis(50)).await;
            Ok(TOKEN.to_string())
        },
        async { Ok(stream) },
        ping(),
        1,
    )
    .await;

    assert!(result.is_none(), "a GUI that never answers is not visible");
    assert_eq!(
        started.elapsed(),
        TRANSACTION_TIMEOUT,
        "authentication and transport spend one budget instead of one each"
    );
}

#[tokio::test(start_paused = true)]
async fn a_reply_read_once_the_deadline_is_spent_is_not_visible() {
    let (stream, mut peer) = tokio::io::duplex(4096);
    let server = async move {
        let request: AppControlRequest = recv_app_control_msg(&mut peer)
            .await
            .expect("the fixture should read the request");
        tokio::time::sleep(TRANSACTION_TIMEOUT).await;
        send_app_control_msg(
            &mut peer,
            &AppControlResponse::ok(
                request.request_id,
                IpcResponse::Pong {
                    version: "late".into(),
                },
            ),
        )
        .await
        .expect("the fixture should write the late reply");
    };

    let (reply, ()) = tokio::join!(
        transaction(
            async { Ok(stream) },
            Some(TOKEN.into()),
            ping(),
            deadline(),
            1
        ),
        server
    );

    assert!(
        reply.is_none(),
        "a reply read at the deadline is not in time"
    );
}

fn daemon_state() -> crate::state::ServerState {
    let mut state = crate::governance::tests::create_test_state();
    state.egress = dbflux_core::EgressMode::Daemon(None);
    state
}

#[tokio::test]
async fn a_daemon_state_has_no_app_control_client_to_reach_a_gui() {
    let daemon = daemon_state();
    let client = AppControlClient::for_state(&daemon);
    assert!(
        !client.can_reach_gui(),
        "a daemon has no GUI, so its client has no transport (C6)"
    );
    // The token file and the socket are never consulted: even where a GUI
    // answers on the abstract socket and the token file exists, the request
    // returns before either is touched.
    assert!(client.request(ping(), 1).await.is_none());

    let reporter = crate::execution::report::McpExecutionReporter::with_client(
        std::sync::Arc::new(AppControlClient::for_state(&daemon)),
    );
    assert!(!reporter.can_reach_gui());

    #[cfg(feature = "telemetry")]
    {
        let usage = crate::telemetry_usage::McpToolUsageClient::new(&daemon);
        assert!(!usage.can_reach_gui());
        assert!(usage.begin().await.is_none());
    }
}

#[test]
fn a_desktop_state_keeps_its_app_control_client() {
    let state = crate::governance::tests::create_test_state();
    assert!(AppControlClient::for_state(&state).can_reach_gui());
}

/// Sends one request to a real socket whose server must belong to `owner`,
/// answering it when it arrives. Returns the reply and the request's token.
#[cfg(unix)]
async fn request_to_socket(
    label: &str,
    owner: dbflux_ipc::ServerOwner,
) -> (Option<IpcResponse>, Vec<u8>) {
    use interprocess::local_socket::tokio::prelude::*;
    use interprocess::local_socket::{GenericNamespaced, ListenerOptions, ToNsName};

    let name = format!("dbflux-mcp-owner-{label}-{}.sock", std::process::id())
        .to_ns_name::<GenericNamespaced>()
        .expect("socket name");
    let listener = ListenerOptions::new()
        .name(name.clone())
        .create_tokio()
        .expect("bind test listener");

    let server = async {
        let mut stream = listener.accept().await.expect("accept");
        let mut received = vec![0u8; 4];
        if stream.read_exact(&mut received).await.is_err() {
            return Vec::new();
        }
        let length = u32::from_le_bytes(received[..4].try_into().expect("length prefix"));
        received.resize(4 + length as usize, 0);
        stream.read_exact(&mut received[4..]).await.expect("frame");

        let request: AppControlRequest = recv_app_control_msg(&mut received.as_slice())
            .await
            .expect("decode request");
        let reply = AppControlResponse::ok(
            request.request_id,
            IpcResponse::Pong {
                version: "fixture".into(),
            },
        );
        send_app_control_msg(&mut stream, &reply)
            .await
            .expect("write reply");
        received
    };
    // A loaded machine can take longer than `TRANSACTION_TIMEOUT` over a real
    // socket, and these tests are about the owner, not about the deadline.
    let client = transaction(
        connect_to(name, owner),
        Some(TOKEN.into()),
        ping(),
        tokio::time::Instant::now() + Duration::from_secs(60),
        1,
    );

    let (reply, received) = tokio::join!(client, server);
    (reply, received)
}

#[cfg(unix)]
#[tokio::test]
async fn a_gui_owned_by_this_user_is_answered() {
    let (reply, received) = request_to_socket("same", dbflux_ipc::ServerOwner::CURRENT_USER).await;
    assert!(matches!(reply, Some(IpcResponse::Pong { .. })));
    assert!(!received.is_empty());
}

#[cfg(unix)]
#[tokio::test]
async fn a_gui_owned_by_another_user_receives_nothing() {
    let another_user =
        dbflux_ipc::ServerOwner::uid(dbflux_ipc::daemon_socket::current_uid().wrapping_add(1));
    let (reply, received) = request_to_socket("other", another_user).await;
    assert!(reply.is_none());
    assert!(received.is_empty(), "{} bytes written", received.len());
}
