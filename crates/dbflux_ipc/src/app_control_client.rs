use crate::APP_CONTROL_VERSION;
use crate::framing;
use crate::peer_owner::{ServerOwner, connect_verified};
use crate::protocol::{AppControlRequest, AppControlResponse, IpcMessage, IpcResponse};
use crate::{read_app_control_token, socket_name};
use interprocess::local_socket::Name;
use std::io;
use std::io::{Read, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::Duration;

static NEXT_REQUEST_ID: AtomicU64 = AtomicU64::new(1);

/// Longest time a single app-control request may take, from connecting to the
/// last byte of the reply.
pub const APP_CONTROL_TIMEOUT: Duration = Duration::from_secs(5);

/// Longest time to wait for an instance this process has just started. It binds
/// its socket before it starts answering, so a connection can sit unread while
/// the instance loads its storage and opens its window.
pub const APP_CONTROL_STARTUP_TIMEOUT: Duration = Duration::from_secs(60);

/// Sends `msg` to the running instance and waits for its reply.
///
/// Fails if no instance is listening, the auth token is unreadable, the
/// protocol version is incompatible, or the instance answers with an error.
/// An instance that accepts the connection but does not answer within
/// [`APP_CONTROL_TIMEOUT`] fails with [`io::ErrorKind::TimedOut`], which tells
/// a stalled instance apart from a missing one.
pub fn send_app_control_request(msg: IpcMessage) -> io::Result<()> {
    send_app_control_request_within(msg, APP_CONTROL_TIMEOUT)
}

/// Like [`send_app_control_request`], with an explicit deadline.
pub fn send_app_control_request_within(msg: IpcMessage, timeout: Duration) -> io::Result<()> {
    request_with(
        socket_name()?,
        ServerOwner::CURRENT_USER,
        read_app_control_token,
        msg,
        timeout,
    )
}

fn request_with(
    name: Name<'static>,
    owner: ServerOwner,
    auth_token: impl FnOnce() -> io::Result<String> + Send + 'static,
    msg: IpcMessage,
    timeout: Duration,
) -> io::Result<()> {
    let request_id = NEXT_REQUEST_ID.fetch_add(1, Ordering::Relaxed);

    with_deadline(timeout, move || {
        let mut stream = connect_verified(name, owner)?;
        exchange(&mut stream, request_id, auth_token()?, msg)
    })
}

/// Runs `work` on its own thread and gives up after `timeout`.
///
/// Socket timeouts cannot provide this bound: Windows named pipes reject
/// them, and on Unix they apply per read, so a peer that trickles a frame
/// could stretch one request indefinitely. A worker that outlives the deadline
/// stays blocked on the stalled peer until it answers or the process exits.
fn with_deadline<T: Send + 'static>(
    timeout: Duration,
    work: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    let (sender, receiver) = mpsc::sync_channel(1);

    thread::Builder::new()
        .name("app-control-request".into())
        .spawn(move || {
            if sender.send(work()).is_err() {
                log::debug!("app-control reply arrived after the request timed out");
            }
        })?;

    match receiver.recv_timeout(timeout) {
        Ok(result) => result,
        Err(RecvTimeoutError::Timeout) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            format!("no app-control reply within {} ms", timeout.as_millis()),
        )),
        Err(RecvTimeoutError::Disconnected) => Err(io::Error::other(
            "app-control request worker stopped without a reply",
        )),
    }
}

/// Asks the running instance to bring its window to the front.
pub fn send_focus_request() -> io::Result<()> {
    send_app_control_request(IpcMessage::Focus)
}

fn exchange<S: Read + Write>(
    stream: &mut S,
    request_id: u64,
    auth_token: String,
    msg: IpcMessage,
) -> io::Result<()> {
    let request = AppControlRequest::new(request_id, Some(auth_token), msg);

    framing::send_msg(&mut *stream, &request)?;
    let response: AppControlResponse = framing::recv_msg(&mut *stream)?;

    if !response
        .protocol_version
        .is_compatible_with(APP_CONTROL_VERSION)
    {
        return Err(io::Error::other(
            "incompatible app-control protocol version",
        ));
    }

    if response.request_id != request_id {
        return Err(io::Error::other("mismatched app-control response id"));
    }

    match response.body {
        IpcResponse::Error { message } => Err(io::Error::other(message)),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::envelope::ProtocolVersion;
    use interprocess::local_socket::{GenericNamespaced, ListenerOptions, ToNsName, prelude::*};
    use std::io::Cursor;
    use std::time::Instant;

    /// In-memory peer: replays a canned reply and records what was written.
    struct FakeStream {
        reply: Cursor<Vec<u8>>,
        written: Vec<u8>,
    }

    impl Read for FakeStream {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.reply.read(buf)
        }
    }

    impl Write for FakeStream {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.written.extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn run(response: AppControlResponse, request_id: u64) -> (io::Result<()>, FakeStream) {
        let mut reply = Vec::new();
        framing::send_msg(&mut reply, &response).expect("encode reply");
        let mut stream = FakeStream {
            reply: Cursor::new(reply),
            written: Vec::new(),
        };
        let result = exchange(&mut stream, request_id, "token".into(), IpcMessage::Focus);
        (result, stream)
    }

    #[test]
    fn sends_request_with_token_and_accepts_ok_reply() {
        let (result, stream) = run(AppControlResponse::ok(7, IpcResponse::Ok), 7);
        result.expect("ok reply succeeds");

        let request: AppControlRequest =
            framing::recv_msg(stream.written.as_slice()).expect("decode request");
        assert_eq!(request.request_id, 7);
        assert_eq!(request.auth_token.as_deref(), Some("token"));
        assert!(matches!(request.body, IpcMessage::Focus));
    }

    #[test]
    fn error_reply_surfaces_message() {
        let reply = AppControlResponse::ok(
            1,
            IpcResponse::Error {
                message: "denied".into(),
            },
        );
        let (result, _) = run(reply, 1);
        assert_eq!(result.expect_err("error reply").to_string(), "denied");
    }

    #[test]
    fn mismatched_request_id_is_rejected() {
        let (result, _) = run(AppControlResponse::ok(2, IpcResponse::Ok), 1);
        assert!(result.is_err());
    }

    #[test]
    fn deadline_returns_the_result_of_work_that_finishes_in_time() {
        let value = with_deadline(Duration::from_secs(5), || Ok(42)).expect("in time");
        assert_eq!(value, 42);
    }

    #[test]
    fn deadline_passes_through_the_error_of_work_that_fails_in_time() {
        let error = with_deadline::<()>(Duration::from_secs(5), || {
            Err(io::Error::new(io::ErrorKind::ConnectionRefused, "refused"))
        })
        .expect_err("work failed");
        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
    }

    #[test]
    fn deadline_times_out_work_that_never_finishes() {
        let started = Instant::now();
        let error = with_deadline::<()>(Duration::from_millis(100), || {
            std::thread::sleep(Duration::from_secs(60));
            Ok(())
        })
        .expect_err("stalled work");
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    fn test_socket_name(label: &str) -> Name<'static> {
        format!(
            "dbflux-app-control-test-{}-{label}-{}.sock",
            std::process::id(),
            NEXT_REQUEST_ID.fetch_add(1, Ordering::Relaxed)
        )
        .to_ns_name::<GenericNamespaced>()
        .expect("test socket name")
    }

    #[test]
    fn instance_that_accepts_but_never_answers_times_out() {
        let name = test_socket_name("stalled");
        let listener = ListenerOptions::new()
            .name(name.clone())
            .create_sync()
            .expect("bind test listener");
        let held = std::thread::spawn(move || {
            let connection = listener.accept().expect("accept");
            std::thread::sleep(Duration::from_secs(10));
            drop(connection);
        });

        let started = Instant::now();
        let error = request_with(
            name,
            ServerOwner::CURRENT_USER,
            || Ok("test-token".into()),
            IpcMessage::Focus,
            Duration::from_millis(300),
        )
        .expect_err("stalled instance");

        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(started.elapsed() < Duration::from_secs(5));
        drop(held);
    }

    #[test]
    fn instance_that_accepts_late_is_answered_within_a_longer_deadline() {
        let name = test_socket_name("late");
        let listener = ListenerOptions::new()
            .name(name.clone())
            .create_sync()
            .expect("bind test listener");
        let server = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(400));
            let mut connection = listener.accept().expect("accept");
            let request: AppControlRequest =
                framing::recv_msg(&mut connection).expect("read request");
            let reply = AppControlResponse::ok(request.request_id, IpcResponse::Ok);
            framing::send_msg(&mut connection, &reply).expect("write reply");
        });

        request_with(
            name,
            ServerOwner::CURRENT_USER,
            || Ok("test-token".into()),
            IpcMessage::Focus,
            Duration::from_secs(5),
        )
        .expect("late instance answers");
        server.join().expect("server thread");
    }

    #[cfg(unix)]
    #[test]
    fn another_users_instance_receives_nothing() {
        use crate::peer_owner::tests::{another_user, received, recording_listener};

        let name = test_socket_name("foreign");
        let listener = recording_listener(name.clone());

        let error = request_with(
            name,
            another_user(),
            || Ok("test-token".into()),
            IpcMessage::Focus,
            Duration::from_secs(5),
        )
        .expect_err("another user's instance");

        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(received(&listener, 1), [0]);
    }

    #[test]
    fn missing_instance_fails_without_timing_out() {
        let error = request_with(
            test_socket_name("missing"),
            ServerOwner::CURRENT_USER,
            || Ok("test-token".into()),
            IpcMessage::Focus,
            Duration::from_secs(5),
        )
        .expect_err("no listener");
        assert_ne!(error.kind(), io::ErrorKind::TimedOut);
    }

    #[test]
    fn incompatible_protocol_version_is_rejected() {
        let mut reply = AppControlResponse::ok(1, IpcResponse::Ok);
        reply.protocol_version = ProtocolVersion::new(APP_CONTROL_VERSION.major + 1, 0);
        let (result, _) = run(reply, 1);
        assert!(result.is_err());
    }
}
