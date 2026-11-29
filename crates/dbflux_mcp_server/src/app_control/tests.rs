use super::*;
use dbflux_ipc::envelope::ProtocolVersion;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub(super) const TOKEN: &str = "private-fixture-auth";

fn ping() -> IpcMessage {
    IpcMessage::Ping
}

#[tokio::test]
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

#[tokio::test]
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
        transaction(connection, None, ping(), TRANSACTION_TIMEOUT, 1)
            .await
            .is_none()
    );
    let missing =
        async { Err::<tokio::io::DuplexStream, _>(io::Error::from(io::ErrorKind::NotFound)) };
    assert!(
        transaction(missing, Some(TOKEN.into()), ping(), TRANSACTION_TIMEOUT, 1)
            .await
            .is_none()
    );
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
        let result = transaction(
            connection,
            Some(TOKEN.into()),
            ping(),
            TRANSACTION_TIMEOUT,
            1,
        )
        .await;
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
                TRANSACTION_TIMEOUT,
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
            TRANSACTION_TIMEOUT,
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
        TRANSACTION_TIMEOUT,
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
