//! The daemon's agent socket: MCP served to peers the kernel identified (C2', C3, C11).
//!
//! Daemon mode is one long-lived process that owns its `dbflux.db` and serves
//! agents over a filesystem socket; an agent's SSH key runs `dbflux-agent` as its
//! forced command, which forwards to that socket. Two things therefore live here
//! instead of in the stdio entry point:
//!
//! - Identity. The client id of a connection is `UidIdentityMap`'s answer for the
//!   peer uid the kernel reported, and nothing else. A client that names itself
//!   in the MCP handshake changes no governance decision, because the server
//!   state it talks to already carries the derived id ([`ServerState::for_client`]).
//! - Limits. Concurrency is capped per uid and an idle connection is closed
//!   (C11), so one agent user cannot hold every slot or an abandoned connection
//!   forever.
//!
//! Governance, approvals and audit are the existing ones: every connection shares
//! the daemon's single [`ServerState`], so the policy engine, the pending
//! execution store and the audit trail are the daemon's own `dbflux.db` (C3).

mod accept_policy;
mod audit;
mod audit_actions;
mod audit_queue;
mod connections;
mod first_byte;
mod frame;
mod idle;
mod limits;
mod lines;
mod linked;
mod refusals;
mod request_rate;
mod shutdown;

#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex as StdMutex, Once};
use std::time::Duration;

use rmcp::ServiceExt;

use dbflux_ipc::daemon_socket::{
    AcceptOutcome, DaemonListener, DaemonSocketError, PeerPolicy, UidIdentityMap,
};
use tokio::net::UnixStream;
use tokio::task::JoinHandle;

use crate::server::DbFluxServer;
use crate::state::ServerState;

pub use idle::{IdleDeadline, IdleTimeout};
pub use limits::{ConnectionBudget, ConnectionSlot};
use linked::{LinkedClient, LinkedTeardown};

use accept_policy::{AcceptFailureMonitor, AcceptStep, TransientAccept, accept_step};
use audit_queue::{AUDIT_DRAIN_BOUND, AuditQueue, CloseOnDrop};
use connections::ConnectionTasks;
use first_byte::{FIRST_BYTE_WAIT, FirstByte, MAX_PENDING_PER_UID, Replay, await_first_bytes};
use frame::FrameLimit;
use refusals::{RefusalAudit, RefusalRecord};
use request_rate::{
    ConnectionBridge, DEFAULT_REQUEST_BURST, DEFAULT_REQUEST_REFILL_PER_SECOND, PeerScope,
    RequestRates, forward_inbound, forward_outbound, refusal_channel,
};

#[cfg(test)]
use accept_policy::{
    ACCEPT_BACKOFF, ACCEPT_ESCALATION_THRESHOLD, ACCEPT_MAX_BACKOFF, accept_escalation_summary,
    backoff_after, errno_text,
};
#[cfg(test)]
use audit::suppressed_refusal_summary;

/// The caps and timeouts the daemon applies to agent connections (C11).
///
/// # The idle timeout is per connection, not per call
///
/// One deadline covers both directions of a connection and moves on every byte
/// read or written. A tool call that takes longer than `idle_timeout` to answer
/// leaves the connection silent, so the daemon ends that session when the
/// timeout passes. The agent's database sessions are still there, but the call in
/// flight is lost, and `dbflux-agent` (the forced command) does not reconnect once
/// it has started forwarding: the MCP client starts a new agent connection. Set it above the slowest call an agent is expected to wait for.
///
/// # The request rate is per uid, across connections
///
/// Every frame a peer sends takes one token from its uid's bucket: a burst of 100
/// frames (`DEFAULT_REQUEST_BURST`) that refills at 50 frames per second
/// (`DEFAULT_REQUEST_REFILL_PER_SECOND`). The bucket outlives connections, so
/// reconnecting does not refill it. A request over the rate is answered with a
/// JSON-RPC error (`-32600`, `error.data.code` = `rate_limited`) and never reaches
/// the MCP server; the connection stays open. Each refusal is audited as
/// `request_rate_limited` under the refusal audit's per-uid row allowance.
/// [`DaemonLimits::with_request_rate`] changes both numbers.
///
/// # The connection cap counts speaking peers
///
/// A per-uid slot is taken when the peer sends its first byte, within
/// five seconds (`FIRST_BYTE_WAIT`); a peer that closes or stays silent never takes
/// one. Until then the connection is pending, and a uid may have at most 8 of them
/// (`MAX_PENDING_PER_UID`): a ninth is closed at accept, so silent connections
/// cannot exhaust descriptors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonLimits {
    max_connections_per_uid: usize,
    idle_timeout: Duration,
    request_burst: u32,
    request_refill_per_second: u32,
    max_agent_streams_per_uid: usize,
}

/// The default cap of agent streams one operator uid may hold at once.
pub const DEFAULT_MAX_AGENT_STREAMS_PER_UID: usize = 2;

/// A `tracing` subscriber that keeps the MCP transport's own frame, argument
/// and result events out of the `log` fallback while forwarding every other
/// crate's `tracing` diagnostics to the installed `log` logger unchanged.
struct McpQuietTracing;

fn is_mcp_tracing_target(target: &str) -> bool {
    target == "rmcp" || target.starts_with("rmcp::")
}

#[derive(Default)]
struct ForwardedFields {
    message: Option<String>,
    fields: Vec<String>,
}

impl tracing::field::Visit for ForwardedFields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = Some(format!("{value:?}"));
        } else {
            self.fields.push(format!("{}={value:?}", field.name()));
        }
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        } else {
            self.fields.push(format!("{}={value}", field.name()));
        }
    }
}

impl ForwardedFields {
    fn text(self) -> String {
        match self.message {
            Some(message) if self.fields.is_empty() => message,
            Some(message) => format!("{message} {}", self.fields.join(" ")),
            None => self.fields.join(" "),
        }
    }
}

impl tracing::Subscriber for McpQuietTracing {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        !is_mcp_tracing_target(metadata.target())
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let metadata = event.metadata();
        if is_mcp_tracing_target(metadata.target()) {
            return;
        }
        let level = match *metadata.level() {
            tracing::Level::ERROR => log::Level::Error,
            tracing::Level::WARN => log::Level::Warn,
            tracing::Level::INFO => log::Level::Info,
            tracing::Level::DEBUG => log::Level::Debug,
            tracing::Level::TRACE => log::Level::Trace,
        };
        let logger = log::logger();
        let log_metadata = log::Metadata::builder()
            .level(level)
            .target(metadata.target())
            .build();
        if !logger.enabled(&log_metadata) {
            return;
        }
        let mut fields = ForwardedFields::default();
        event.record(&mut fields);
        let text = fields.text();
        logger.log(
            &log::Record::builder()
                .level(level)
                .target(metadata.target())
                .args(format_args!("{text}"))
                .build(),
        );
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

fn quiet_mcp_tracing() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        // Suppress only the MCP transport's own frame events, which quote
        // arguments and results; other `tracing` events keep reaching `log`.
        if let Err(error) = tracing::subscriber::set_global_default(McpQuietTracing) {
            log::debug!("a tracing subscriber was already installed: {error}");
        }
    });
}

impl DaemonLimits {
    /// `max_connections_per_uid` is a small cap: one agent user opens the
    /// connections its client needs, not an unbounded fan-out.
    pub fn new(max_connections_per_uid: usize, idle_timeout: Duration) -> Self {
        Self {
            max_connections_per_uid,
            idle_timeout,
            request_burst: DEFAULT_REQUEST_BURST,
            request_refill_per_second: DEFAULT_REQUEST_REFILL_PER_SECOND,
            max_agent_streams_per_uid: DEFAULT_MAX_AGENT_STREAMS_PER_UID,
        }
    }

    /// Replaces the cap of agent streams one operator uid may hold over the
    /// operator channel.
    pub fn with_agent_streams_per_uid(mut self, max_agent_streams_per_uid: usize) -> Self {
        self.max_agent_streams_per_uid = max_agent_streams_per_uid;
        self
    }

    pub fn max_agent_streams_per_uid(&self) -> usize {
        self.max_agent_streams_per_uid
    }

    /// Replaces the request-rate bucket every peer uid gets (see the struct docs).
    pub fn with_request_rate(mut self, burst: u32, refill_per_second: u32) -> Self {
        self.request_burst = burst;
        self.request_refill_per_second = refill_per_second;
        self
    }

    pub fn request_burst(&self) -> u32 {
        self.request_burst
    }

    pub fn request_refill_per_second(&self) -> u32 {
        self.request_refill_per_second
    }

    pub fn max_connections_per_uid(&self) -> usize {
        self.max_connections_per_uid
    }

    pub fn idle_timeout(&self) -> Duration {
        self.idle_timeout
    }
}

/// The safe kind of a first-frame MCP error, never its payload.
fn initialize_error_kind(error: &rmcp::service::ServerInitializeError) -> &'static str {
    use rmcp::service::ServerInitializeError;
    match error {
        ServerInitializeError::ExpectedInitializeRequest(_) => "expected initialize request",
        ServerInitializeError::ConnectionClosed(_) => "connection closed",
        ServerInitializeError::UnexpectedInitializeResponse(_) => "unexpected initialize response",
        ServerInitializeError::InitializeFailed(_) => "initialize failed",
        ServerInitializeError::TransportError { .. } => "transport error",
        ServerInitializeError::Cancelled => "cancelled",
        _ => "server initialize error",
    }
}

/// The transport one agent connection is served over.
///
/// One deadline is shared by both halves of the connection: a peer that keeps
/// reading while the server has nothing to say is still working, so its next
/// write is not cut for the write half's sake. Any read or write on either half
/// moves the deadline forward. The reading half is frame-capped
/// ([`frame::MAX_FRAME_BYTES`]): rmcp's transport buffers the line it is reading
/// without a bound of its own, so the cap is what stops a peer that streams
/// bytes without ever finishing one.
fn agent_transport<R, W>(
    read: R,
    write: W,
    idle_timeout: Duration,
) -> (IdleTimeout<FrameLimit<R>>, IdleTimeout<W>)
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    let deadline = IdleDeadline::new(idle_timeout);
    (
        IdleTimeout::shared(FrameLimit::new(read), deadline.clone()),
        IdleTimeout::shared(write, deadline),
    )
}

/// Closes `connection_id` for each of `states` that holds a session on it.
pub(crate) async fn close_sessions_on(
    states: Vec<(String, ServerState)>,
    connection_id: &str,
) -> (usize, Vec<String>) {
    let mut closed = 0;
    let mut failures = Vec::new();
    for (client_id, state) in states {
        let held = state
            .connection_cache
            .read()
            .await
            .get(connection_id)
            .is_some();
        if !held {
            continue;
        }
        closed += 1;
        if let Err(error) = DbFluxServer::disconnect_impl(state, connection_id).await {
            failures.push(format!("{client_id}: {error}"));
        }
    }
    (closed, failures)
}

/// Serves the MCP server to authorized peers over the agent socket.
///
/// The `state` is the daemon's shared state: it opened `dbflux.db` once and every
/// connection is a view of it with a different client id, so governance and the
/// audit trail are the daemon's own. What a client id owns — its database
/// sessions — lives in that client's own view, kept here so a reconnecting agent
/// returns to the sessions it opened and nobody else's.
#[derive(Clone)]
pub struct DaemonServer {
    state: ServerState,
    limits: DaemonLimits,
    budget: ConnectionBudget,
    /// One state per client id, created on first use. The identity map bounds how
    /// many there can be.
    clients: Arc<StdMutex<HashMap<String, ServerState>>>,
    /// The per-uid allowance for refusal audit rows, so a reconnect loop cannot
    /// grow the audit log without bound (C11).
    refusals: Arc<StdMutex<RefusalAudit>>,
    /// Consecutive transient accept failures, so a resource exhaustion is reported
    /// once instead of spinning invisibly.
    accept_failures: Arc<StdMutex<AcceptFailureMonitor>>,
    /// The tasks serving accepted connections, so a shutdown can stop them before
    /// it tears down what they are still using.
    connections: Arc<ConnectionTasks>,
    /// Refusal, cap and escalation rows, written by one task so the accept loop
    /// never waits on the database (F18).
    audit_queue: Arc<AuditQueue>,
    /// Per-uid request buckets, kept across connections.
    request_rates: Arc<RequestRates>,
    /// Connections accepted but not yet spoken, per uid.
    pending: ConnectionBudget,
    /// The log throttle of first-byte timeouts. Kept apart from `refusals` so a
    /// timeout, which is only logged, never becomes a row of the refusal flush.
    silent_peers: Arc<StdMutex<RefusalAudit>>,
    /// The audit writer task, kept so [`Self::shutdown`] can wait for it.
    audit_writer: Arc<StdMutex<Option<JoinHandle<()>>>>,
    /// The socket the accept loop serves, for the final refusal flush.
    audit_socket: Arc<StdMutex<Option<PathBuf>>>,
    /// Client states served over operator links, keyed by a unique link id so
    /// two links of the same client never share sessions.
    linked: Arc<StdMutex<HashMap<u64, LinkedClient>>>,
    /// The next unique operator-link id.
    next_link_id: Arc<AtomicU64>,
    /// Teardowns spawned when an operator-link task was stopped or panicked, so
    /// shutdown waits for them before the process exits.
    linked_teardowns: Arc<StdMutex<Vec<LinkedTeardown>>>,
}

impl DaemonServer {
    pub fn new(state: ServerState, limits: DaemonLimits) -> Self {
        quiet_mcp_tracing();
        let budget = ConnectionBudget::new(limits.max_connections_per_uid());
        let request_rates = Arc::new(RequestRates::new(
            limits.request_burst(),
            limits.request_refill_per_second(),
        ));
        Self {
            state,
            limits,
            budget,
            clients: Arc::new(StdMutex::new(HashMap::new())),
            refusals: Arc::new(StdMutex::new(RefusalAudit::production())),
            accept_failures: Arc::new(StdMutex::new(AcceptFailureMonitor::default())),
            connections: Arc::new(ConnectionTasks::default()),
            audit_queue: Arc::new(AuditQueue::default()),
            request_rates,
            pending: ConnectionBudget::new(MAX_PENDING_PER_UID),
            silent_peers: Arc::new(StdMutex::new(RefusalAudit::production())),
            audit_writer: Arc::new(StdMutex::new(None)),
            audit_socket: Arc::new(StdMutex::new(None)),
            linked: Arc::new(StdMutex::new(HashMap::new())),
            next_link_id: Arc::new(AtomicU64::new(1)),
            linked_teardowns: Arc::new(StdMutex::new(Vec::new())),
        }
    }

    /// The state a connection of `client_id` talks to.
    ///
    /// The same value is returned for every connection of one client id, which is
    /// what keeps that agent's sessions and its `disconnect` its own.
    fn state_for(&self, client_id: &str) -> ServerState {
        let mut clients = match self.clients.lock() {
            Ok(clients) => clients,
            Err(poisoned) => poisoned.into_inner(),
        };
        clients
            .entry(client_id.to_string())
            .or_insert_with(|| self.state.for_client(client_id))
            .clone()
    }

    /// Serves one authorized peer over `stream`.
    ///
    /// `uid` is the kernel-attested uid of the peer and `client_id` the id it was
    /// mapped to; the caller has no other source for either. Its frames are
    /// charged against the uid's request bucket. The connection ends when the peer
    /// closes it, when it stays idle for [`DaemonLimits::idle_timeout`], or when the
    /// MCP session fails.
    pub async fn serve_peer(
        &self,
        stream: UnixStream,
        uid: u32,
        client_id: &str,
    ) -> Result<(), String> {
        let socket_path = stream
            .local_addr()
            .ok()
            .and_then(|address| address.as_pathname().map(Path::to_path_buf))
            .unwrap_or_default();
        self.serve_peer_replaying(
            stream,
            client_id,
            Vec::new(),
            PeerScope::agent_socket(uid, socket_path),
        )
        .await
    }

    /// [`Self::serve_peer`] for a stream whose first `already_read` bytes were
    /// taken off it to learn the peer was speaking; they are replayed ahead of
    /// what the stream still carries. The peer's frames are charged against its
    /// uid's request bucket.
    async fn serve_peer_replaying(
        &self,
        stream: UnixStream,
        client_id: &str,
        already_read: Vec<u8>,
        scope: PeerScope,
    ) -> Result<(), String> {
        let state = self.state_for(client_id);
        let server = DbFluxServer::new(state);

        let (read, write) = tokio::io::split(stream);
        let (peer_read, peer_write) = agent_transport(
            Replay::new(already_read, read),
            write,
            self.limits.idle_timeout(),
        );

        // The MCP server talks to an in-memory pipe; the two tasks between the pipe
        // and the peer charge each inbound frame and merge refusals into the output.
        let (server_side, bridge_side) = tokio::io::duplex(64 * 1024);
        let (bridge_read, bridge_write) = tokio::io::split(bridge_side);
        let (refusal_sender, refusal_receiver) = refusal_channel();
        let mut bridge = ConnectionBridge::new(
            tokio::spawn(forward_inbound(
                peer_read,
                bridge_write,
                self.clone(),
                scope,
                refusal_sender,
            )),
            tokio::spawn(async move {
                if let Err(error) =
                    forward_outbound(bridge_read, peer_write, refusal_receiver).await
                {
                    log::info!("agent connection write ended: {error}");
                }
            }),
        );

        let service = server
            .serve(tokio::io::split(server_side))
            .await
            .map_err(|error| {
                format!(
                    "cannot start the MCP session for '{client_id}': {}",
                    initialize_error_kind(&error)
                )
            })?;
        service
            .waiting()
            .await
            .map_err(|_| format!("the MCP session for '{client_id}' did not finish cleanly"))?;
        // The session ended cleanly: the writer may still owe the peer a refusal
        // that was queued before the input closed.
        bridge.drain_output().await;

        // What the agent opened stays in its own sessions, which outlive this
        // connection: a reconnecting agent returns to them, and nobody else's
        // `disconnect` reaches them.
        Ok(())
    }

    /// Stops everything the daemon's clients own, in a stable order.
    ///
    /// Per-client sessions outlive a connection on purpose: a reconnecting agent
    /// returns to the sessions it opened. Nothing else ends them, so when the
    /// daemon itself stops it must tear them down itself: each client's running
    /// hooks are cancelled, its sessions disconnected and its hook processes
    /// awaited, all bounded by `timeout` so one wedged client cannot keep the
    /// daemon alive (C3, C11).
    pub async fn shutdown_clients(&self, timeout: Duration) -> Vec<String> {
        let deadline = std::time::Instant::now() + timeout;
        let pending = {
            let mut teardowns = match self.linked_teardowns.lock() {
                Ok(teardowns) => teardowns,
                Err(poisoned) => poisoned.into_inner(),
            };
            std::mem::take(&mut *teardowns)
        };
        let mut errors = Vec::new();
        for (index, handle) in pending.into_iter().enumerate() {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            match tokio::time::timeout(remaining, handle).await {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(error))) => errors.push(format!("operator link {index}: {error}")),
                Ok(Err(error)) => {
                    errors.push(format!("operator link {index} teardown failed: {error}"));
                }
                Err(_) => errors.push(format!(
                    "operator link {index} teardown did not finish within {}ms",
                    timeout.as_millis()
                )),
            }
        }
        let remaining = deadline
            .saturating_duration_since(std::time::Instant::now())
            .max(Duration::from_millis(1));
        errors.extend(
            shutdown::tear_down_clients(
                self.client_states(),
                remaining,
                shutdown::CLIENT_TEARDOWN_TIMEOUT,
                |state| Box::pin(DbFluxServer::shutdown_client(state)),
                |state| Box::pin(DbFluxServer::force_shutdown_client(state)),
            )
            .await,
        );

        for error in &errors {
            log::error!("a client was not torn down cleanly: {error}");
            self.record_teardown_failure(error).await;
        }

        errors
    }

    /// Closes the sessions every agent holds on `connection_id`, so the next
    /// call of each reconnects and reads what the connection resolves to now: a
    /// replaced credential, or none because the connection was removed.
    ///
    /// Returns how many agents held a session, and the failures of the ones that
    /// did not close cleanly. An agent without a session is untouched.
    pub async fn close_sessions_of(&self, connection_id: &str) -> (usize, Vec<String>) {
        close_sessions_on(self.client_states(), connection_id).await
    }

    /// Stops every connection the daemon is serving, and waits for them, bounded.
    ///
    /// A client that is still connected is still a client that can call a tool or
    /// open a session, which is exactly what a teardown must not race with.
    pub async fn stop_connections(&self, timeout: Duration) -> Vec<String> {
        self.connections.stop_all(timeout).await
    }

    /// One state per client that ever connected, in a stable order so a shutdown
    /// reports the same way twice.
    fn client_states(&self) -> Vec<(String, ServerState)> {
        let mut states: Vec<(String, ServerState)> = {
            let clients = match self.clients.lock() {
                Ok(clients) => clients,
                Err(poisoned) => poisoned.into_inner(),
            };
            clients
                .iter()
                .map(|(client_id, state)| (client_id.clone(), state.clone()))
                .collect()
        };
        let linked = match self.linked.lock() {
            Ok(linked) => linked,
            Err(poisoned) => poisoned.into_inner(),
        };
        states.extend(
            linked
                .iter()
                .map(|(id, entry)| (format!("{}#link-{id}", entry.label), entry.state.clone())),
        );
        drop(linked);
        states.sort_by(|left, right| left.0.cmp(&right.0));
        states
    }

    /// Accepts peers until the listener itself fails.
    ///
    /// A refused peer is logged, audited and dropped before a frame is read, and
    /// accepting continues (C2'). An accept I/O failure is returned so the caller
    /// can stop the daemon with an error instead of spinning.
    pub async fn accept_peers(
        &self,
        listener: &DaemonListener,
        policy: &PeerPolicy,
        identities: &UidIdentityMap,
    ) -> Result<(), DaemonSocketError> {
        self.start_audit_writer(listener.socket_path());
        // Closes the queue however this future ends, including when the caller
        // drops it on a signal; waiting for the writer is then `shutdown`'s job.
        let _closer = CloseOnDrop(&self.audit_queue);

        let result = self
            .accept_until_failure(listener, policy, identities)
            .await;
        self.shutdown(AUDIT_DRAIN_BOUND).await;
        result
    }

    async fn accept_until_failure(
        &self,
        listener: &DaemonListener,
        policy: &PeerPolicy,
        identities: &UidIdentityMap,
    ) -> Result<(), DaemonSocketError> {
        loop {
            let outcome = match listener.accept_authorized(policy).await {
                Ok(outcome) => {
                    self.accept_succeeded();
                    outcome
                }
                Err(error) => match accept_step(&error) {
                    AcceptStep::Retry => {
                        let step = self.transient_accept_failure();
                        log::warn!(
                            "transient accept failure on the agent socket, retrying in {:?}: {error}",
                            step.backoff
                        );
                        if step.report {
                            self.record_accept_escalation(&error).await;
                        }
                        tokio::time::sleep(step.backoff).await;
                        continue;
                    }
                    AcceptStep::Stop => return Err(error),
                },
            };

            match outcome {
                AcceptOutcome::Refused(refusal) => {
                    log::warn!("refused an agent connection: {refusal}");
                    self.record_refusal(&refusal).await;
                }
                AcceptOutcome::Authorized(peer) => {
                    let uid = peer.uid();
                    let client_id = match identities.client_id_for(uid) {
                        Ok(client_id) => client_id.to_string(),
                        // The policy is built from the same map, so this cannot
                        // happen; treat it as a refusal rather than guessing.
                        Err(error) => {
                            log::error!(
                                "an authorized peer has no client id; refusing it: {error}"
                            );
                            continue;
                        }
                    };

                    let Some(pending_slot) = self.pending.acquire(uid) else {
                        log::warn!(
                            "a uid has {MAX_PENDING_PER_UID} connections that have not spoken yet; \
                             refusing another"
                        );
                        self.record_pending_capped(uid, listener.socket_path())
                            .await;
                        // `peer` is dropped here: the stream is closed unwritten.
                        continue;
                    };
                    let connection = self.clone();
                    let socket_path = listener.socket_path().to_path_buf();
                    // The loop must not wait for one long-lived agent, nor for a
                    // peer that has not spoken yet, so each connection runs in its
                    // own task. The slot is taken inside it, after the first byte.
                    let task = tokio::spawn(async move {
                        connection
                            .serve_once_speaking(
                                peer.into_stream(),
                                uid,
                                &client_id,
                                &socket_path,
                                pending_slot,
                            )
                            .await;
                    });
                    self.connections.remember(task);
                }
            }
        }
    }

    /// Serves one authorized connection once its peer has spoken.
    ///
    /// The per-uid slot is taken only after the first bytes arrive, so a peer that
    /// closes or stays silent for [`FIRST_BYTE_WAIT`] never held one (F12). The
    /// slot is kept until the session ends.
    async fn serve_once_speaking(
        &self,
        stream: UnixStream,
        uid: u32,
        client_id: &str,
        socket_path: &Path,
        pending_slot: limits::ConnectionSlot,
    ) {
        let first_bytes = match await_first_bytes(&stream, FIRST_BYTE_WAIT).await {
            FirstByte::Received(bytes) => bytes,
            FirstByte::Closed => return,
            FirstByte::Silent => {
                self.note_silent_peer(uid, socket_path);
                return;
            }
            FirstByte::Failed(kind) => {
                log::info!(
                    "an agent connection on {} failed before it spoke: {kind}",
                    socket_path.display()
                );
                return;
            }
        };

        // The peer has spoken: it no longer counts as pending.
        drop(pending_slot);

        let Some(_slot) = self.budget.acquire(uid) else {
            let connection_cap = self.limits.max_connections_per_uid();
            log::warn!("a peer is at the per-user cap of {connection_cap} connections; refusing");
            self.record_capped(uid, socket_path).await;
            // `stream` is dropped here: closed with nothing written.
            return;
        };

        if let Err(error) = self
            .serve_peer_replaying(
                stream,
                client_id,
                first_bytes,
                PeerScope::agent_socket(uid, socket_path.to_path_buf()),
            )
            .await
        {
            log::info!(
                "agent connection '{client_id}' on {} ended: {error}",
                socket_path.display()
            );
        }
    }

    /// Logs a peer that stayed silent past the first-byte deadline, once per
    /// refusal window like the refusal rows, so a loop of silent connects is one
    /// line and an aggregate, not a line each.
    fn note_silent_peer(&self, peer_user_number: u32, socket_path: &Path) {
        if let Some(line) =
            self.silent_peer_line(peer_user_number, socket_path, std::time::Instant::now())
        {
            log::warn!("{line}");
        }
    }

    fn silent_peer_line(
        &self,
        peer_user_number: u32,
        socket_path: &Path,
        now: std::time::Instant,
    ) -> Option<String> {
        let decision = {
            let mut silent_peers = match self.silent_peers.lock() {
                Ok(silent_peers) => silent_peers,
                Err(poisoned) => poisoned.into_inner(),
            };
            silent_peers.decide(peer_user_number, "first_byte_timeout", now)
        };
        let earlier = match decision {
            RefusalRecord::Suppressed => return None,
            RefusalRecord::Row => String::new(),
            RefusalRecord::RowAndSuppressed(closed) => format!(
                " ({} more such connections were closed since the last line)",
                closed.suppressed
            ),
        };
        let silent_seconds = FIRST_BYTE_WAIT.as_secs();
        Some(format!(
            "a connection from user number {peer_user_number} on {} sent nothing for \
             {silent_seconds}s and was closed{earlier}",
            socket_path.display(),
        ))
    }

    pub(crate) fn request_rates(&self) -> &RequestRates {
        &self.request_rates
    }

    /// Records one transient accept failure and returns what the loop should do.
    fn transient_accept_failure(&self) -> TransientAccept {
        let mut failures = match self.accept_failures.lock() {
            Ok(failures) => failures,
            Err(poisoned) => poisoned.into_inner(),
        };
        failures.after_transient()
    }

    /// The listener accepted a peer, so the run of transient failures is over and
    /// the next failure starts from the base delay again.
    fn accept_succeeded(&self) {
        let mut failures = match self.accept_failures.lock() {
            Ok(failures) => failures,
            Err(poisoned) => poisoned.into_inner(),
        };
        failures.after_accept();
    }
}
