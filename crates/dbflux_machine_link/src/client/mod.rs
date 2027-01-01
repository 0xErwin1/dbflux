//! The desktop end of the operator protocol, over any byte stream.
//!
//! The wire types are the daemon's own: [`OperatorRequest`], [`OperatorReply`]
//! and the rest come from `dbflux_ipc::daemon_socket`, so the two ends cannot
//! drift. This module adds only what a client owns:
//!
//! - **Handshake.** One `hello` naming [`OPERATOR_PROTOCOL_VERSION`]; the
//!   reply must be a hello for the same version. A different version is
//!   refused, never negotiated down (M11).
//! - **Replay protection.** After the hello, every request carries the
//!   session nonce the hello reply issued and the next number of a monotonic
//!   sequence from 1 (C11). Both are assigned under the same lock that writes
//!   the frame, so the order on the wire is the order of the numbers.
//! - **Untrusted peer.** The server may be compromised (M11): frames are
//!   capped at [`MAX_FRAME_BYTES`], parsed strictly, and a reply that does not
//!   answer a pending request closes the connection.
//! - **Many requests at once.** Replies are matched by id, so a slow statement
//!   does not hold up a fast read.
//! - **Events.** A daemon that was told the client wants them (the client
//!   always declares `push_events`) sends unsolicited event frames, which have
//!   no id and so can never be taken for a reply. They are delivered on their
//!   own stream, [`OperatorClient::events`], in the order they were queued; a
//!   frame whose sequence does not advance breaks the protocol and closes the
//!   connection, and a consumer too slow for the stream is told how many it
//!   missed (the stream is bounded) and reads the state again.

mod agent;
mod frame;

use dbflux_core::DaemonEgressMode;
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use dbflux_ipc::daemon_socket::{
    ALL_CAPABILITIES, MAX_FRAME_BYTES, OPERATOR_PROTOCOL_VERSION, OperatorCapability,
    OperatorEvent, OperatorEventFrame, OperatorOp, OperatorReply, OperatorRequest,
    OperatorResponse, ServerFrame, StatementConfirmation,
};
use dbflux_ipc::driver_protocol::DriverRequestBody;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _};
use tokio::sync::{broadcast, oneshot, watch};
use tokio::task::JoinHandle;
use zeroize::Zeroizing;

pub(crate) use self::agent::start_agent_session;
use self::frame::{FrameError, FrameReader};

/// The id of the hello request; the reply must echo it.
const HELLO_ID: u64 = 1;
const MAX_SERVER_VERSION_CHARS: usize = 64;
const MAX_NONCE_CHARS: usize = 128;

/// Why a request or the handshake failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientError {
    Io(String),
    /// The server broke the protocol: bad JSON, a reply nobody asked for, a
    /// frame over the cap, a hello that is not a hello.
    Protocol(String),
    /// The server speaks another protocol version.
    VersionMismatch {
        server: u32,
    },
    /// The server answered the hello with an error.
    Refused {
        code: String,
        message: String,
    },
    /// The server did not answer the hello in time.
    HelloTimeout,
    /// The server did not answer a request within
    /// [`ClientConfig::request_timeout`]. The connection stays open; a reply
    /// that arrives later is discarded.
    RequestTimeout {
        after: Duration,
    },
    /// The server did not advertise the capability the operation needs, so the
    /// operation was not sent: a server that does not know it would answer by
    /// closing the connection.
    CapabilityUnavailable {
        capability: OperatorCapability,
    },
    /// The connection is closed, and why.
    Closed(String),
}

impl fmt::Display for ClientError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(reason) => write!(formatter, "operator connection I/O error: {reason}"),
            Self::Protocol(reason) => write!(formatter, "operator protocol violation: {reason}"),
            Self::VersionMismatch { server } => write!(
                formatter,
                "the server speaks operator protocol version {server}, this desktop speaks {OPERATOR_PROTOCOL_VERSION}; update the older side"
            ),
            Self::Refused { code, message } => {
                write!(
                    formatter,
                    "the server refused the hello ({code}): {message}"
                )
            }
            Self::HelloTimeout => write!(formatter, "the server did not answer the hello in time"),
            Self::RequestTimeout { after } => write!(
                formatter,
                "the server did not answer within {} seconds",
                after.as_secs()
            ),
            Self::CapabilityUnavailable { capability } => write!(
                formatter,
                "the server does not advertise the {capability:?} capability; update the server \
                 to use this feature"
            ),
            Self::Closed(reason) => {
                write!(formatter, "the operator connection is closed: {reason}")
            }
        }
    }
}

impl std::error::Error for ClientError {}

/// What the daemon said about itself in the handshake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerHello {
    pub server_version: String,
    pub capabilities: Vec<OperatorCapability>,
    /// The server's own id, when it sent a valid random UUID. A server that
    /// sends none, or something that is not one, reads as `None`.
    pub server_id: Option<uuid::Uuid>,
    /// The server's egress mode. `None` for a server that sends none, or a
    /// mode this build does not know.
    pub egress_mode: Option<DaemonEgressMode>,
}

/// How the client introduces itself.
#[derive(Debug, Clone)]
pub struct ClientConfig {
    pub client_name: String,
    pub hello_timeout: Duration,
    /// How long one request waits for its reply before failing with
    /// [`ClientError::RequestTimeout`]. Bounded so a server that accepts a
    /// request and never answers cannot hold a caller forever. A statement
    /// that legitimately runs longer fails on the client while the server may
    /// still be running it: cancel it with `CancelStatement`, or raise this.
    pub request_timeout: Duration,
}

/// Five minutes: longer than an interactive query is expected to take, short
/// enough that a stuck server is noticed.
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(300);

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            client_name: format!("dbflux-desktop/{}", env!("CARGO_PKG_VERSION")),
            hello_timeout: Duration::from_secs(15),
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
        }
    }
}

/// Requests still waiting. A `None` slot is a request that timed out: its
/// late reply is expected and dropped, where a reply for an id not in the
/// table at all is a protocol violation.
type Pending = HashMap<u64, Option<oneshot::Sender<Noticed>>>;

/// A reply and the daemon's `audit_unavailable` notice that came with it, cut
/// to printable text: the action the reply reports ran, and its audit row
/// could not be written.
pub type Noticed = (OperatorReply, Option<String>);

/// The longest notice kept, as printable characters.
const MAX_NOTICE_CHARS: usize = 300;

struct Writer {
    sink: Box<dyn AsyncWrite + Send + Unpin>,
    next_id: u64,
    next_sequence: u64,
}

struct Shared {
    writer: tokio::sync::Mutex<Writer>,
    pending: Mutex<Pending>,
    closed: watch::Sender<Option<String>>,
    nonce: String,
    request_timeout: Duration,
    /// What the server advertised in its hello reply.
    capabilities: Vec<OperatorCapability>,
    /// The events the server pushed, for whoever subscribed.
    events: broadcast::Sender<OperatorEventFrame>,
}

/// How many events a subscriber may be behind before it is told it missed
/// some. Events are small summaries and the daemon bounds its own queue, so
/// this is generous.
const EVENT_BUFFER: usize = 128;

impl Shared {
    fn pending(&self) -> MutexGuard<'_, Pending> {
        self.pending.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Records why the connection ended (the first reason wins) and fails
    /// every request still waiting.
    fn close(&self, reason: String) {
        self.closed.send_if_modified(|current| {
            if current.is_none() {
                *current = Some(reason);
                true
            } else {
                false
            }
        });
        self.pending().clear();
    }

    fn closed_reason(&self) -> Option<String> {
        self.closed.borrow().clone()
    }

    /// Marks a request nobody waits for any more, so its late reply is
    /// dropped, and closes the connection once too many such requests pile
    /// up: a server that stopped answering would otherwise grow the table
    /// without bound. The supervisor reconnects with backoff.
    fn abandon(&self, id: u64) {
        let abandoned = {
            let mut pending = self.pending();
            match pending.get_mut(&id) {
                Some(slot) => *slot = None,
                None => return,
            }
            pending.values().filter(|slot| slot.is_none()).count()
        };
        if abandoned > MAX_ABANDONED_REQUESTS {
            self.close(format!("the server left {abandoned} requests unanswered"));
        }
    }
}

/// Requests that timed out or whose caller went away, kept so their late
/// replies are recognised, before the connection is given up.
pub(crate) const MAX_ABANDONED_REQUESTS: usize = 16;

/// Abandons a request when its caller stops waiting for any reason: a
/// timeout, or the future being dropped (the supervisor's keepalive drops
/// its probe when the probe's own deadline passes).
struct AbandonOnDrop<'a> {
    shared: &'a Shared,
    id: Option<u64>,
}

impl Drop for AbandonOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            self.shared.abandon(id);
        }
    }
}

/// A request that was written and whose reply nobody has read yet.
pub(crate) struct Sent {
    id: u64,
    receiver: oneshot::Receiver<Noticed>,
}

/// Closes the connection when a frame write is cancelled before it finished.
struct CloseOnDrop<'a> {
    shared: &'a Shared,
    armed: bool,
}

impl Drop for CloseOnDrop<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.shared
                .close("a request was cancelled while it was being written".to_string());
        }
    }
}

/// One handshaken operator connection.
pub struct OperatorClient {
    shared: Arc<Shared>,
    reader_task: JoinHandle<()>,
}

impl Drop for OperatorClient {
    fn drop(&mut self) {
        self.reader_task.abort();
    }
}

impl OperatorClient {
    /// Performs the handshake over `reader` and `writer` and starts reading
    /// replies.
    pub async fn connect<R, W>(
        reader: R,
        writer: W,
        config: &ClientConfig,
    ) -> Result<(Self, ServerHello), ClientError>
    where
        R: AsyncRead + Send + Unpin + 'static,
        W: AsyncWrite + Send + Unpin + 'static,
    {
        let (client, hello, _) = Self::connect_subscribed(reader, writer, config).await?;
        Ok((client, hello))
    }

    /// Like [`Self::connect`], with a subscription to the pushed events that
    /// is older than the reader, so it misses none.
    pub(crate) async fn connect_subscribed<R, W>(
        reader: R,
        writer: W,
        config: &ClientConfig,
    ) -> Result<(Self, ServerHello, broadcast::Receiver<OperatorEventFrame>), ClientError>
    where
        R: AsyncRead + Send + Unpin + 'static,
        W: AsyncWrite + Send + Unpin + 'static,
    {
        let mut sink: Box<dyn AsyncWrite + Send + Unpin> = Box::new(writer);
        let mut frames = FrameReader::new(reader, MAX_FRAME_BYTES);

        send_hello(&mut sink, config, &ALL_CAPABILITIES).await?;
        let reply = tokio::time::timeout(config.hello_timeout, frames.next_frame())
            .await
            .map_err(|_| ClientError::HelloTimeout)?;
        let hello_frame = match reply {
            Ok(Some(frame)) => frame,
            Ok(None) => {
                return Err(ClientError::Io(
                    "the server closed the connection before answering the hello".to_string(),
                ));
            }
            Err(error) => return Err(frame_error(error)),
        };
        let (nonce, hello) = parse_hello_reply(&hello_frame)?;

        let (closed, _) = watch::channel(None);
        let (events, subscription) = broadcast::channel(EVENT_BUFFER);
        let shared = Arc::new(Shared {
            writer: tokio::sync::Mutex::new(Writer {
                sink,
                next_id: HELLO_ID + 1,
                next_sequence: 1,
            }),
            pending: Mutex::new(HashMap::new()),
            closed,
            nonce,
            request_timeout: config.request_timeout,
            capabilities: hello.capabilities.clone(),
            events,
        });
        let reader_task = tokio::spawn(read_replies(frames, shared.clone()));
        Ok((
            Self {
                shared,
                reader_task,
            },
            hello,
            subscription,
        ))
    }

    /// What the server advertised in its hello reply.
    pub fn capabilities(&self) -> &[OperatorCapability] {
        &self.shared.capabilities
    }

    /// The events the server pushes, from the moment of this call: subscribe
    /// first and read the approvals and the store's status after, so nothing
    /// that happens in between is missed (an event for something the read
    /// already shows is the consumer's to ignore). A receiver that falls
    /// behind gets `Lagged(n)` for the `n` events it missed and should read
    /// the state again, as it should when `lost` grows on a frame.
    pub fn events(&self) -> broadcast::Receiver<OperatorEventFrame> {
        self.shared.events.subscribe()
    }

    /// Whether the server advertised `capability`.
    pub fn supports(&self, capability: OperatorCapability) -> bool {
        self.shared.capabilities.contains(&capability)
    }

    /// Sends one request and waits for its reply. An error reply from the
    /// server is a reply like any other: the caller reads its code.
    ///
    /// An operation that needs a capability the server did not advertise is
    /// refused here, before anything is written.
    pub async fn request(&self, op: OperatorOp) -> Result<OperatorReply, ClientError> {
        self.request_noticed(op).await.map(|(reply, _)| reply)
    }

    /// Like [`Self::request`], and also the daemon's `audit_unavailable`
    /// notice when the reply carried one: the action ran and its audit row
    /// could not be written, so the caller must tell the operator.
    pub async fn request_noticed(&self, op: OperatorOp) -> Result<Noticed, ClientError> {
        let sent = self.send_request(op).await?;
        self.reply_to(sent).await
    }

    /// Writes one request. A [`ClientError::Closed`] from here means nothing
    /// was written; the same error from [`Self::reply_to`] means the request
    /// left and no reply came back.
    pub(crate) async fn send_request(&self, op: OperatorOp) -> Result<Sent, ClientError> {
        if let Some(reason) = self.shared.closed_reason() {
            return Err(ClientError::Closed(reason));
        }
        if let Some(capability) = op.required_capability()
            && !self.supports(capability)
        {
            return Err(ClientError::CapabilityUnavailable { capability });
        }

        let (sender, receiver) = oneshot::channel();
        let id = self.send(op, sender).await?;
        Ok(Sent { id, receiver })
    }

    pub(crate) async fn reply_to(&self, sent: Sent) -> Result<Noticed, ClientError> {
        let Sent { id, receiver } = sent;
        let mut abandoned = AbandonOnDrop {
            shared: &self.shared,
            id: Some(id),
        };
        match tokio::time::timeout(self.shared.request_timeout, receiver).await {
            Ok(Ok(reply)) => {
                abandoned.id = None;
                Ok(reply)
            }
            Err(_) => Err(ClientError::RequestTimeout {
                after: self.shared.request_timeout,
            }),
            Ok(Err(_)) => {
                abandoned.id = None;
                self.shared.pending().remove(&id);
                Err(ClientError::Closed(
                    self.shared
                        .closed_reason()
                        .unwrap_or_else(|| "the connection ended".to_string()),
                ))
            }
        }
    }

    /// Sends one request of the driver protocol through the session's tunnel.
    ///
    /// The reply is [`OperatorReply::DriverResponse`] with the driver
    /// protocol's own response (a failure of the driver is a
    /// `DriverResponseBody::Error` inside it), or an error reply carrying the
    /// code of the daemon's refusal; a `confirmation_required` error carries
    /// the challenge to answer by sending the same `body` again with
    /// `confirmation`. A daemon that did not advertise
    /// [`OperatorCapability::DriverTunnel`] is never sent the request:
    /// [`ClientError::CapabilityUnavailable`] comes back before anything is
    /// written.
    pub async fn driver_request(
        &self,
        session_id: &str,
        body: DriverRequestBody,
        confirmation: Option<StatementConfirmation>,
    ) -> Result<OperatorReply, ClientError> {
        self.request(OperatorOp::DriverRequest {
            session_id: session_id.to_string(),
            body: Box::new(body),
            confirmation,
        })
        .await
    }

    async fn send(
        &self,
        op: OperatorOp,
        sender: oneshot::Sender<Noticed>,
    ) -> Result<u64, ClientError> {
        let mut writer = self.shared.writer.lock().await;
        let id = writer.next_id;
        let request = OperatorRequest {
            id,
            sequence: Some(writer.next_sequence),
            session_nonce: Some(self.shared.nonce.clone()),
            op,
        };
        // The counters advance only once the frame exists: the daemon refuses
        // a sequence that skips a number, so a request that was never sent
        // must not use one up.
        let frame = encode_frame(&request)?;
        writer.next_id = writer.next_id.saturating_add(1);
        writer.next_sequence = writer.next_sequence.saturating_add(1);

        // Registering under the pending lock after checking `closed` leaves no
        // window in which `close` has already drained the table: a request that
        // loses that race fails now instead of waiting for its timeout.
        {
            let mut pending = self.shared.pending();
            if let Some(reason) = self.shared.closed_reason() {
                return Err(ClientError::Closed(reason));
            }
            pending.insert(id, Some(sender));
        }

        // Dropping this future part-way through the write would leave a frame
        // prefix on the stream that the next request appends to.
        let mut unfinished = CloseOnDrop {
            shared: &self.shared,
            armed: true,
        };
        let written = async {
            writer.sink.write_all(&frame).await?;
            writer.sink.flush().await
        }
        .await;
        unfinished.armed = false;
        if let Err(error) = written {
            self.shared.pending().remove(&id);
            let reason = format!("writing a request failed: {error}");
            self.shared.close(reason.clone());
            return Err(ClientError::Io(reason));
        }
        Ok(id)
    }

    /// Resolves with the reason once the connection has ended.
    pub async fn closed(&self) -> String {
        let mut receiver = self.shared.closed.subscribe();
        match receiver.wait_for(Option::is_some).await {
            Ok(reason) => reason.clone().unwrap_or_default(),
            Err(_) => "the connection ended".to_string(),
        }
    }

    /// Whether a caller is still waiting for a reply. Requests that timed out
    /// or were dropped do not count.
    pub fn has_waiting_requests(&self) -> bool {
        self.waiting_requests() > 0
    }

    /// How many callers are still waiting for a reply.
    pub fn waiting_requests(&self) -> usize {
        self.shared
            .pending()
            .values()
            .filter(|waiter| waiter.is_some())
            .count()
    }

    /// Whether the connection has ended.
    pub fn is_closed(&self) -> bool {
        self.shared.closed_reason().is_some()
    }
}

/// Counts the bytes it is given and keeps none.
struct ByteCounter(usize);

impl std::io::Write for ByteCounter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(bytes.len());
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Requests can carry the store passphrase or copied secrets, so the frame is
/// built in one buffer sized to fit and zeroized when dropped. Growing a
/// buffer copies it and leaves the old allocation, secrets included, to be
/// freed unzeroized; the size is measured first so the buffer never grows.
fn encode_frame(request: &OperatorRequest) -> Result<Zeroizing<Vec<u8>>, ClientError> {
    let protocol_error = |error: serde_json::Error| ClientError::Protocol(error.to_string());

    let mut counter = ByteCounter(0);
    serde_json::to_writer(&mut counter, request).map_err(protocol_error)?;
    if counter.0 > MAX_FRAME_BYTES {
        return Err(ClientError::Protocol(
            "the request is larger than the frame cap".to_string(),
        ));
    }

    let mut bytes = Zeroizing::new(Vec::with_capacity(counter.0.saturating_add(1)));
    serde_json::to_writer(&mut *bytes, request).map_err(protocol_error)?;
    bytes.push(b'\n');
    Ok(bytes)
}

async fn send_hello(
    sink: &mut Box<dyn AsyncWrite + Send + Unpin>,
    config: &ClientConfig,
    capabilities: &[OperatorCapability],
) -> Result<(), ClientError> {
    let hello = OperatorRequest {
        id: HELLO_ID,
        sequence: None,
        session_nonce: None,
        op: OperatorOp::Hello {
            protocol_version: OPERATOR_PROTOCOL_VERSION,
            client_name: config.client_name.clone(),
            capabilities: capabilities.to_vec(),
        },
    };
    let frame = encode_frame(&hello)?;
    sink.write_all(&frame)
        .await
        .map_err(|error| ClientError::Io(error.to_string()))?;
    sink.flush()
        .await
        .map_err(|error| ClientError::Io(error.to_string()))
}

fn frame_error(error: FrameError) -> ClientError {
    match error {
        FrameError::TooLong => ClientError::Protocol("a frame exceeded the byte cap".to_string()),
        FrameError::Truncated => ClientError::Io("the stream ended inside a frame".to_string()),
        FrameError::Io(error) => ClientError::Io(error.to_string()),
    }
}

fn parse_hello_reply(frame: &[u8]) -> Result<(String, ServerHello), ClientError> {
    let response: OperatorResponse = serde_json::from_slice(frame)
        .map_err(|_| ClientError::Protocol("the hello reply is not valid".to_string()))?;
    if response.id != HELLO_ID {
        return Err(ClientError::Protocol(
            "the hello reply answers another request".to_string(),
        ));
    }
    match response.reply {
        OperatorReply::Hello {
            protocol_version,
            server_version,
            session_nonce,
            capabilities,
            server_id,
            egress_mode,
        } => {
            if protocol_version != OPERATOR_PROTOCOL_VERSION {
                return Err(ClientError::VersionMismatch {
                    server: protocol_version,
                });
            }
            if session_nonce.is_empty()
                || session_nonce.chars().count() > MAX_NONCE_CHARS
                || !session_nonce
                    .chars()
                    .all(|character| character.is_ascii_graphic())
            {
                return Err(ClientError::Protocol(
                    "the session nonce is not a short printable token".to_string(),
                ));
            }
            Ok((
                session_nonce,
                ServerHello {
                    server_version: printable(&server_version, MAX_SERVER_VERSION_CHARS),
                    capabilities,
                    server_id: server_id.as_deref().and_then(parse_server_id),
                    egress_mode: egress_mode.as_deref().and_then(DaemonEgressMode::parse),
                },
            ))
        }
        OperatorReply::Error { code, message, .. } => Err(ClientError::Refused {
            code: printable(&code, 64),
            message: printable(&message, 200),
        }),
        _ => Err(ClientError::Protocol(
            "the first reply is not a hello".to_string(),
        )),
    }
}

fn parse_server_id(raw: &str) -> Option<uuid::Uuid> {
    uuid::Uuid::parse_str(raw)
        .ok()
        .filter(|id| id.get_version() == Some(uuid::Version::Random))
}

/// Text from the server, safe to put in a state the UI shows: printable ASCII
/// only, so a server cannot smuggle terminal escapes or bidi controls.
pub(crate) fn printable(text: &str, max_chars: usize) -> String {
    text.chars()
        .map(|character| {
            if character.is_ascii_graphic() || character == ' ' {
                character
            } else {
                '?'
            }
        })
        .take(max_chars)
        .collect()
}

/// The daemon's `audit_unavailable` notice in a reply frame, as text safe to
/// show. A frame that does not carry one, or carries something else than text,
/// has none.
fn audit_notice(frame: &[u8]) -> Option<String> {
    #[derive(serde::Deserialize)]
    struct Marked {
        audit_unavailable: Option<String>,
    }

    let marked: Marked = serde_json::from_slice(frame).ok()?;
    marked
        .audit_unavailable
        .map(|notice| printable(&notice, MAX_NOTICE_CHARS))
}

async fn read_replies<R: AsyncRead + Unpin>(mut frames: FrameReader<R>, shared: Arc<Shared>) {
    let mut last_event_sequence = 0u64;
    let reason = loop {
        let frame = match frames.next_frame().await {
            Ok(Some(frame)) => frame,
            Ok(None) => break "the server closed the connection".to_string(),
            Err(error) => break frame_error(error).to_string(),
        };
        let response: OperatorResponse = match ServerFrame::from_slice(&frame) {
            Ok(ServerFrame::Response(response)) => response,
            Ok(ServerFrame::Event(mut event)) => {
                if event.sequence <= last_event_sequence {
                    break format!(
                        "the server sent an event with sequence {} after {last_event_sequence}",
                        event.sequence
                    );
                }
                last_event_sequence = event.sequence;
                if let OperatorEvent::SsoLoginFinished {
                    audit_unavailable: Some(notice),
                    ..
                } = &mut event.event
                {
                    *notice = printable(notice, MAX_NOTICE_CHARS);
                }
                if matches!(event.event, OperatorEvent::Unknown) {
                    log::debug!("dropped an event this build does not know");
                } else if shared.events.send(event).is_err() {
                    log::trace!("an event arrived and nobody listens for events");
                }
                continue;
            }
            Err(error) => {
                // A reply never carries a secret, so the parser's own account
                // of where and why it stopped is safe to keep for the log.
                log::debug!(
                    "the server sent a frame that is not a valid reply ({} bytes): {:?} error at line {} column {}: {}",
                    frame.len(),
                    error.classify(),
                    error.line(),
                    error.column(),
                    printable(&error.to_string(), 300),
                );
                break "the server sent a frame that is not a valid reply".to_string();
            }
        };
        let notice = audit_notice(&frame);
        let waiting = shared.pending().remove(&response.id);
        match waiting {
            Some(Some(sender)) => {
                if sender.send((response.reply, notice)).is_err() {
                    log::debug!("a reply arrived for a request nobody waits for any more");
                }
            }
            Some(None) => log::debug!("dropped the late reply to a request that timed out"),
            None => break "the server sent a reply nobody asked for".to_string(),
        }
    };
    shared.close(reason);
}

#[cfg(test)]
mod tests;
