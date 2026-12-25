//! Best-effort client of the running GUI's app-control socket.
//!
//! Two callers share it: the telemetry usage counter (`telemetry` feature) and
//! the reporter that shows a running MCP tool execution in the GUI. Neither may
//! change the tool it describes: a missing GUI, an old GUI or a dropped reply
//! returns `None`, and the caller carries on as if there were no GUI at all.
//!
//! A request holds one absolute deadline: the authentication token read, the
//! connect, the write and the reply all share it, so a slow token read leaves a
//! GUI no fresh budget and the whole request still fits in
//! [`TRANSACTION_TIMEOUT`]. The transport is handed that same instant and skips
//! any step it can no longer start, so an expired budget cannot still write.

use dbflux_ipc::{
    APP_CONTROL_VERSION,
    framing::{recv_app_control_msg, send_app_control_msg},
    protocol::{AppControlRequest, AppControlResponse, IpcMessage, IpcResponse},
};
use std::{future::Future, io, time::Duration};
use tokio::io::{AsyncRead, AsyncWrite};
use uuid::Uuid;

/// Upper bound for one request, from the token read to the reply.
pub(crate) const TRANSACTION_TIMEOUT: Duration = Duration::from_millis(250);

/// Whether a client can reach a GUI at all.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Link {
    /// The GUI's app-control socket.
    Gui,
    /// No GUI exists for this process: the client has no transport and no
    /// code path that reads the token or opens a socket.
    Absent,
}

/// A client of the GUI's app-control socket.
///
/// There is no `Default`: a client is built for a state with
/// [`Self::for_state`], which gives a daemon state a client that cannot connect
/// (C6). The daemon has no GUI, and the socket is in the abstract namespace of
/// the host, so a daemon that could reach it would trust whatever listens there
/// with a token that lives on its own disk.
pub(crate) struct AppControlClient {
    link: Link,
    #[cfg(test)]
    fixture: Option<std::sync::Mutex<std::collections::VecDeque<tokio::io::DuplexStream>>>,
}

impl AppControlClient {
    /// The client a process serving `state` may have: a daemon state gets one
    /// that never reads the token and never opens a socket.
    pub(crate) fn for_state(state: &crate::state::ServerState) -> Self {
        let link = if state.egress.is_daemon() {
            Link::Absent
        } else {
            Link::Gui
        };
        Self {
            link,
            #[cfg(test)]
            fixture: None,
        }
    }

    /// Whether this client has any way to reach a GUI.
    #[cfg(test)]
    pub(crate) fn can_reach_gui(&self) -> bool {
        self.link == Link::Gui
    }

    #[cfg(test)]
    pub(crate) fn fixture(streams: Vec<tokio::io::DuplexStream>) -> Self {
        Self {
            link: Link::Gui,
            fixture: Some(std::sync::Mutex::new(streams.into())),
        }
    }

    /// A client whose fixture is already exhausted: every request returns
    /// `None` without any I/O, like a process with no GUI running.
    #[cfg(test)]
    pub(crate) fn unavailable() -> Self {
        Self::fixture(Vec::new())
    }

    #[cfg(test)]
    pub(crate) fn remaining_fixture_streams(&self) -> usize {
        self.fixture
            .as_ref()
            .and_then(|fixture| fixture.lock().ok().map(|streams| streams.len()))
            .unwrap_or_default()
    }

    /// Sends `body` and returns the reply, accepting only a GUI that speaks at
    /// least app-control minor `minimum_minor`. `None` means no GUI answered.
    pub(crate) async fn request(
        &self,
        body: IpcMessage,
        minimum_minor: u16,
    ) -> Option<IpcResponse> {
        if self.link == Link::Absent {
            return None;
        }
        #[cfg(test)]
        if let Some(fixture) = &self.fixture {
            let stream = fixture.lock().ok()?.pop_front()?;
            return request_within(
                async { Ok(tests::TOKEN.into()) },
                async { Ok(stream) },
                body,
                minimum_minor,
            )
            .await;
        }
        // Resolve authentication only at use, never during construction. Missing
        // GUI/permission is an ordinary skip, not a tool failure or log payload.
        // The token file may sit on a slow filesystem, so its read runs on a
        // blocking thread that the same deadline bounds.
        request_within(
            async {
                tokio::task::spawn_blocking(dbflux_ipc::read_app_control_token)
                    .await
                    .map_err(|error| io::Error::other(format!("token read task failed: {error}")))?
            },
            connect(),
            body,
            minimum_minor,
        )
        .await
    }
}

/// One request: the authentication the request needs and the transport share a
/// single absolute deadline, so the time spent reading the token is time the
/// GUI never gets.
async fn request_within<T, S, F>(
    authentication: T,
    connection: F,
    body: IpcMessage,
    minimum_minor: u16,
) -> Option<IpcResponse>
where
    T: Future<Output = io::Result<String>>,
    S: AsyncRead + AsyncWrite + Unpin,
    F: Future<Output = io::Result<S>>,
{
    let deadline = tokio::time::Instant::now() + TRANSACTION_TIMEOUT;
    let token = tokio::time::timeout_at(deadline, authentication)
        .await
        .ok()?
        .ok()?;
    transaction(connection, Some(token), body, deadline, minimum_minor).await
}

/// Whether the request's one deadline is spent, so there is no time left to
/// start a step of it.
fn spent(deadline: tokio::time::Instant) -> bool {
    tokio::time::Instant::now() >= deadline
}

/// One request on the transport, bound by the same absolute `deadline`: a step
/// that only starts once the deadline is spent is not started at all, because
/// the timer would otherwise poll a ready future first and let it through.
async fn transaction<S, F>(
    connection: F,
    token: Option<String>,
    body: IpcMessage,
    deadline: tokio::time::Instant,
    minimum_minor: u16,
) -> Option<IpcResponse>
where
    S: AsyncRead + AsyncWrite + Unpin,
    F: Future<Output = io::Result<S>>,
{
    let token = token?;
    if spent(deadline) {
        return None;
    }

    let stream = tokio::time::timeout_at(deadline, connection)
        .await
        .ok()?
        .ok()?;
    if spent(deadline) {
        return None;
    }

    let request = AppControlRequest::new(Uuid::new_v4().as_u128() as u64, Some(token), body);
    exchange(stream, &request, minimum_minor, deadline).await
}

async fn exchange<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    request: &AppControlRequest,
    minimum_minor: u16,
    deadline: tokio::time::Instant,
) -> Option<IpcResponse> {
    tokio::time::timeout_at(deadline, send_app_control_msg(&mut stream, request))
        .await
        .ok()?
        .ok()?;
    let response: AppControlResponse =
        tokio::time::timeout_at(deadline, recv_app_control_msg(&mut stream))
            .await
            .ok()?
            .ok()?;
    // A reply only read once the budget was spent is not a reply in time.
    if spent(deadline) {
        return None;
    }
    if !response
        .protocol_version
        .is_compatible_with(APP_CONTROL_VERSION)
        || response.protocol_version.minor < minimum_minor
        || response.request_id != request.request_id
    {
        return None;
    }
    Some(response.body)
}

#[cfg(unix)]
async fn connect() -> io::Result<interprocess::local_socket::tokio::Stream> {
    connect_to(
        dbflux_ipc::socket_name()?,
        dbflux_ipc::ServerOwner::CURRENT_USER,
    )
    .await
}

#[cfg(unix)]
async fn connect_to(
    name: interprocess::local_socket::Name<'static>,
    owner: dbflux_ipc::ServerOwner,
) -> io::Result<interprocess::local_socket::tokio::Stream> {
    use interprocess::local_socket::tokio::{Stream, prelude::*};
    let stream = Stream::connect(name).await?;
    dbflux_ipc::verify_server_owner(&stream, owner)?;
    Ok(stream)
}

#[cfg(windows)]
async fn connect() -> io::Result<tokio::net::windows::named_pipe::NamedPipeClient> {
    use tokio::net::windows::named_pipe::ClientOptions;
    // Win32 ERROR_PIPE_BUSY. Only this condition merits cooperative waiting;
    // the encompassing transaction deadline includes every retry and all I/O.
    // This bounds waiting/async I/O, not the duration of the native open syscall.
    const ERROR_PIPE_BUSY: i32 = 231;
    let path = dbflux_ipc::socket::app_control_named_pipe_path();
    loop {
        match ClientOptions::new().open(&path) {
            Ok(stream) => return Ok(stream),
            Err(error) if error.raw_os_error() == Some(ERROR_PIPE_BUSY) => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(error) => return Err(error),
        }
    }
}

#[cfg(test)]
mod tests;
