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

mod audit_actions;
mod audit_queue;
mod first_byte;
mod frame;
mod idle;
mod limits;
mod refusals;
mod request_rate;
mod shutdown;

#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use dbflux_core::observability::EventOrigin;
use dbflux_core::observability::EventSink;
use dbflux_core::observability::actions;
use dbflux_core::observability::types::{EventCategory, EventOutcome, EventRecord, EventSeverity};
use rmcp::ServiceExt;

use dbflux_ipc::daemon_socket::{
    AcceptOutcome, DaemonListener, DaemonSocketError, PeerPolicy, PeerRefusal, UidIdentityMap,
};
use tokio::net::UnixStream;
use tokio::task::JoinHandle;

use crate::server::DbFluxServer;
use crate::state::ServerState;

pub use idle::{IdleDeadline, IdleTimeout};
pub use limits::ConnectionBudget;

use refusals::{RefusalAudit, RefusalRecord, RefusalWindowClosed, SuppressedRefusals};

use audit_actions::{SYSTEM_ACCEPT_ESCALATED, SYSTEM_CLIENT_TEARDOWN_FAILED};
use audit_queue::{AUDIT_DRAIN_BOUND, AuditJob, AuditQueue, CloseOnDrop, Enqueued};
use first_byte::{FIRST_BYTE_WAIT, FirstByte, Replay, await_first_bytes};
use frame::FrameLimit;
use request_rate::{
    AbortOnDrop, DEFAULT_REQUEST_BURST, DEFAULT_REQUEST_REFILL_PER_SECOND, PeerScope, RATE_LIMITED,
    REFUSAL_QUEUE, RequestRates, forward_inbound, forward_outbound,
};

/// How long the accept loop waits after the first transient accept failure before
/// trying again. Short enough that a connection arriving in the meantime is not
/// lost for long, long enough that a persistent `EMFILE` does not spin.
pub(crate) const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

/// The longest the accept loop waits between retries. A resource exhaustion that
/// lasts must not turn into a tight loop.
pub(crate) const ACCEPT_MAX_BACKOFF: Duration = Duration::from_secs(5);

/// How many consecutive transient accept failures the loop tolerates before it
/// writes one audit row: fifty retries at the base delay is about five seconds of a
/// daemon that accepts nothing, which an operator must be able to see.
pub(crate) const ACCEPT_ESCALATION_THRESHOLD: usize = 50;

/// How long the daemon waits for one audit row to be written.
///
/// The storage layer's own busy timeout is five seconds, so a row that can be
/// written resolves within this bound; a database wedged longer than that must
/// not hold the accept loop, the signal select or the shutdown with it.
pub(crate) const AUDIT_WRITE_BOUND: Duration = Duration::from_secs(6);

/// The tasks serving accepted connections (C3, C11).
///
/// A daemon's connections live until their peer leaves, so nothing ends them when
/// the daemon decides to stop: they are aborted here, before the client state they
/// may still be using is torn down. A task that already ended is forgotten when the
/// next one is remembered, so the registry stays the size of the live connections.
#[derive(Default)]
struct ConnectionTasks {
    handles: StdMutex<Vec<JoinHandle<()>>>,
}

impl ConnectionTasks {
    /// Keeps a connection's task, dropping the handles of connections that ended.
    fn remember(&self, handle: JoinHandle<()>) {
        let mut handles = match self.handles.lock() {
            Ok(handles) => handles,
            Err(poisoned) => poisoned.into_inner(),
        };
        handles.retain(|existing| !existing.is_finished());
        handles.push(handle);
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        let handles = match self.handles.lock() {
            Ok(handles) => handles,
            Err(poisoned) => poisoned.into_inner(),
        };
        handles.len()
    }

    /// Aborts every connection, then waits for each one, bounded.
    async fn stop_all(&self, timeout: Duration) -> Vec<String> {
        let handles: Vec<JoinHandle<()>> = {
            let mut handles = match self.handles.lock() {
                Ok(handles) => handles,
                Err(poisoned) => poisoned.into_inner(),
            };
            std::mem::take(&mut *handles)
        };

        for handle in &handles {
            handle.abort();
        }

        let deadline = Instant::now() + timeout;
        let mut errors = Vec::new();
        for (index, handle) in handles.into_iter().enumerate() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match tokio::time::timeout(remaining, handle).await {
                Ok(Ok(())) => {}
                // Aborting is how a connection is stopped, so a task that ends as
                // cancelled is the expected outcome.
                Ok(Err(join_error)) if join_error.is_cancelled() => {}
                Ok(Err(join_error)) => errors.push(format!(
                    "connection {index} failed while it was being stopped: {join_error}"
                )),
                Err(_) => errors.push(format!(
                    "connection {index} did not stop within {}ms",
                    timeout.as_millis()
                )),
            }
        }
        errors
    }
}

/// What one transient accept failure asks of the loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TransientAccept {
    /// How long to wait before accepting again.
    pub backoff: Duration,
    /// Whether this failure is the one to report.
    pub report: bool,
}

/// Counts consecutive transient accept failures, so the loop backs off further the
/// longer it fails and reports the exhaustion once.
#[derive(Debug, Default)]
pub(crate) struct AcceptFailureMonitor {
    consecutive: usize,
    reported: bool,
}

impl AcceptFailureMonitor {
    /// Records one transient failure: the backoff to wait and whether it is the one
    /// this run must report.
    pub(crate) fn after_transient(&mut self) -> TransientAccept {
        self.consecutive = self.consecutive.saturating_add(1);
        let report = self.consecutive == ACCEPT_ESCALATION_THRESHOLD && !self.reported;
        if report {
            self.reported = true;
        }
        TransientAccept {
            backoff: backoff_after(self.consecutive),
            report,
        }
    }

    /// A peer arrived: the listener works, so the next failure starts over.
    pub(crate) fn after_accept(&mut self) {
        self.consecutive = 0;
        self.reported = false;
    }
}

/// The backoff after `consecutive` transient failures: the base delay, doubled per
/// failure, capped.
fn backoff_after(consecutive: usize) -> Duration {
    let doublings = u32::try_from(consecutive.saturating_sub(1))
        .unwrap_or(u32::MAX)
        .min(6);
    let millis = ACCEPT_BACKOFF
        .as_millis()
        .saturating_mul(1u128 << doublings)
        .min(ACCEPT_MAX_BACKOFF.as_millis());
    Duration::from_millis(u64::try_from(millis).unwrap_or(u64::MAX))
}

/// What the escalation row says: how long the socket has failed and how far the
/// loop backs off, which is what an operator needs to act on it.
fn accept_escalation_summary(errno: Option<i32>) -> String {
    format!(
        "The agent socket has failed to accept for {ACCEPT_ESCALATION_THRESHOLD} consecutive \
         attempts ({}); the daemon is still running and backing off to {ACCEPT_MAX_BACKOFF:?}",
        errno_text(errno)
    )
}

/// The errno of a failed accept, said the way an operator reads it: `errno 24`,
/// not `Some(24)`.
fn errno_text(errno: Option<i32>) -> String {
    match errno {
        Some(code) => format!("errno {code}"),
        None => "no errno".to_string(),
    }
}

/// The summary of the aggregated refusal row: the count and the window it covers.
pub(crate) fn suppressed_refusal_summary(
    peer_uid: u32,
    socket_path: &Path,
    closed: &RefusalWindowClosed,
) -> String {
    format!(
        "Suppressed {} further agent connection refusals from uid {peer_uid} on {} between {} and \
         {}",
        closed.suppressed,
        socket_path.display(),
        window_timestamp(closed.opened_at),
        window_timestamp(closed.closed_at)
    )
}

fn window_timestamp(at: std::time::SystemTime) -> String {
    chrono::DateTime::<chrono::Utc>::from(at).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// What the accept loop does after `accept` failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AcceptStep {
    /// The failure is transient: back off and accept again. How long to wait is
    /// the loop's own business: [`AcceptFailureMonitor`] grows the delay while the
    /// listener keeps failing.
    Retry,
    /// The failure says the listener is unusable: stop with the error.
    Stop,
}

/// Decides whether a failed accept is retried or ends the accept loop (C11).
///
/// The kernel reports a connection aborted between the handshake and the accept,
/// an interrupted call, and exhausted descriptors, buffers or memory as transient
/// `accept` failures: they say nothing about the listener itself, so ending the
/// daemon over one would be a self-inflicted outage. Everything else — a closed
/// listener, a descriptor that is not a socket, a permission the kernel denies —
/// is permanent and stops the loop with the error.
pub(crate) fn accept_step(error: &DaemonSocketError) -> AcceptStep {
    if error.is_transient_accept() {
        AcceptStep::Retry
    } else {
        AcceptStep::Stop
    }
}

/// The caps and timeouts the daemon applies to agent connections (C11).
///
/// # The idle timeout is per connection, not per call
///
/// One deadline covers both directions of a connection and moves on every byte
/// read or written. A tool call that takes longer than `idle_timeout` to answer
/// leaves the connection silent, so the daemon ends that session when the
/// timeout passes; the agent reconnects through `dbflux-agent` (its forced
/// command) and its database sessions are still there, but the call in flight is
/// lost. Set it above the slowest call an agent is expected to wait for.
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
/// five seconds; a peer that closes or stays silent never takes one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonLimits {
    max_connections_per_uid: usize,
    idle_timeout: Duration,
    request_burst: u32,
    request_refill_per_second: u32,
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
        }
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
}

impl DaemonServer {
    pub fn new(state: ServerState, limits: DaemonLimits) -> Self {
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
    /// `client_id` is the id its kernel-attested uid was mapped to; the caller
    /// has no other source for it. The connection ends when the peer closes it,
    /// when it stays idle for [`DaemonLimits::idle_timeout`], or when the MCP
    /// session fails.
    pub async fn serve_peer(&self, stream: UnixStream, client_id: &str) -> Result<(), String> {
        self.serve_peer_replaying(stream, client_id, Vec::new(), None)
            .await
    }

    /// [`Self::serve_peer`] for a stream whose first `already_read` bytes were
    /// taken off it to learn the peer was speaking; they are replayed ahead of
    /// what the stream still carries. With a `scope` the peer's frames are charged
    /// against its uid's request bucket; without one (a caller that has no
    /// kernel-attested uid) they are not limited.
    async fn serve_peer_replaying(
        &self,
        stream: UnixStream,
        client_id: &str,
        already_read: Vec<u8>,
        scope: Option<PeerScope>,
    ) -> Result<(), String> {
        let state = self.state_for(client_id);
        let server = DbFluxServer::new(state);

        let (read, write) = tokio::io::split(stream);
        let (peer_read, peer_write) = agent_transport(
            Replay::new(already_read, read),
            write,
            self.limits.idle_timeout(),
        );

        let Some(scope) = scope else {
            let service = server
                .serve((peer_read, peer_write))
                .await
                .map_err(|error| {
                    format!("cannot start the MCP session for '{client_id}': {error}")
                })?;
            service
                .waiting()
                .await
                .map_err(|error| format!("the MCP session for '{client_id}' failed: {error}"))?;
            return Ok(());
        };

        // The MCP server talks to an in-memory pipe; the two tasks between the pipe
        // and the peer charge each inbound frame and merge refusals into the output.
        let (server_side, bridge_side) = tokio::io::duplex(64 * 1024);
        let (bridge_read, bridge_write) = tokio::io::split(bridge_side);
        let (refusal_sender, refusal_receiver) = tokio::sync::mpsc::channel(REFUSAL_QUEUE);
        let _bridge = AbortOnDrop(vec![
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
        ]);

        let service = server
            .serve(tokio::io::split(server_side))
            .await
            .map_err(|error| format!("cannot start the MCP session for '{client_id}': {error}"))?;
        service
            .waiting()
            .await
            .map_err(|error| format!("the MCP session for '{client_id}' failed: {error}"))?;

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
        let errors = shutdown::tear_down_clients(
            self.client_states(),
            timeout,
            shutdown::CLIENT_TEARDOWN_TIMEOUT,
            |state| Box::pin(DbFluxServer::shutdown_client(state)),
            |state| Box::pin(DbFluxServer::force_shutdown_client(state)),
        )
        .await;

        for error in &errors {
            log::error!("a client was not torn down cleanly: {error}");
            self.record_teardown_failure(error).await;
        }

        errors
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
        let clients = match self.clients.lock() {
            Ok(clients) => clients,
            Err(poisoned) => poisoned.into_inner(),
        };
        let mut states: Vec<(String, ServerState)> = clients
            .iter()
            .map(|(client_id, state)| (client_id.clone(), state.clone()))
            .collect();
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
        let receiver = self.audit_queue.open();
        let closer = CloseOnDrop(&self.audit_queue);
        let writer = tokio::spawn({
            let daemon = self.clone();
            async move { daemon.drain_audit_rows(receiver).await }
        });

        let result = self
            .accept_until_failure(listener, policy, identities)
            .await;
        // Whatever stopped the loop, the refusals it counted and never reported are
        // queued now: nobody else will tell an operator about them.
        self.flush_refusals(listener.socket_path()).await;
        drop(closer);

        // The queue is closed, so the writer ends when it has written what is left.
        match tokio::time::timeout(AUDIT_DRAIN_BOUND, writer).await {
            Ok(Ok(())) => {}
            Ok(Err(join_error)) => {
                log::warn!("the audit writer did not finish cleanly: {join_error}")
            }
            Err(_) => log::warn!(
                "the audit writer did not drain within {}ms; queued rows may be lost",
                AUDIT_DRAIN_BOUND.as_millis()
            ),
        }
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

                    let connection = self.clone();
                    let socket_path = listener.socket_path().to_path_buf();
                    // The loop must not wait for one long-lived agent, nor for a
                    // peer that has not spoken yet, so each connection runs in its
                    // own task. The slot is taken inside it, after the first byte.
                    let task = tokio::spawn(async move {
                        connection
                            .serve_once_speaking(peer.into_stream(), uid, &client_id, &socket_path)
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
    ) {
        let first_bytes = match await_first_bytes(&stream, FIRST_BYTE_WAIT).await {
            FirstByte::Received(bytes) => bytes,
            FirstByte::Closed | FirstByte::Silent => return,
            FirstByte::Failed(kind) => {
                log::info!(
                    "an agent connection on {} failed before it spoke: {kind}",
                    socket_path.display()
                );
                return;
            }
        };

        let Some(_slot) = self.budget.acquire(uid) else {
            log::warn!(
                "a peer is at the per-uid cap of {} connections; refusing",
                self.limits.max_connections_per_uid()
            );
            self.record_capped(uid, socket_path).await;
            // `stream` is dropped here: closed with nothing written.
            return;
        };

        if let Err(error) = self
            .serve_peer_replaying(
                stream,
                client_id,
                first_bytes,
                Some(PeerScope {
                    uid,
                    socket_path: socket_path.to_path_buf(),
                }),
            )
            .await
        {
            log::info!(
                "agent connection '{client_id}' on {} ended: {error}",
                socket_path.display()
            );
        }
    }

    /// Records a refused peer, which is exactly what a uid allowlist rejects.
    async fn record_refusal(&self, refusal: &PeerRefusal) {
        let peer_uid = refusal.peer_uid();
        let socket_path = refusal.socket_path();
        match self.refusal_record(peer_uid, "peer_not_authorized") {
            RefusalRecord::Suppressed => {}
            RefusalRecord::Row => {
                self.record_peer_event(
                    peer_uid,
                    socket_path,
                    "peer_not_authorized",
                    format!(
                        "Refused an agent connection from uid {peer_uid} on {}",
                        socket_path.display()
                    ),
                    "daemon_peer_not_authorized",
                )
                .await;
            }
            RefusalRecord::RowAndSuppressed(closed) => {
                self.record_suppressed(peer_uid, socket_path, &closed, "peer_not_authorized")
                    .await;
                self.record_peer_event(
                    peer_uid,
                    socket_path,
                    "peer_not_authorized",
                    format!(
                        "Refused an agent connection from uid {peer_uid} on {}",
                        socket_path.display()
                    ),
                    "daemon_peer_not_authorized",
                )
                .await;
            }
        }
    }

    pub(crate) fn request_rates(&self) -> &RequestRates {
        &self.request_rates
    }

    /// Records a request refused for exceeding the uid's rate (C11, F10), under
    /// the same per-uid row allowance as the other refusals, so a flood writes a
    /// bounded number of rows and an aggregate.
    async fn record_rate_refusal(&self, scope: &PeerScope) {
        let (uid, path) = (scope.uid, scope.socket_path.as_path());
        match self.refusal_record(uid, RATE_LIMITED) {
            RefusalRecord::Suppressed => {}
            RefusalRecord::Row => self.record_rate_row(uid, path).await,
            RefusalRecord::RowAndSuppressed(closed) => {
                self.record_suppressed(uid, path, &closed, RATE_LIMITED)
                    .await;
                self.record_rate_row(uid, path).await;
            }
        }
    }

    async fn record_rate_row(&self, uid: u32, socket_path: &Path) {
        self.record_peer_event(
            uid,
            socket_path,
            RATE_LIMITED,
            format!(
                "Refused a request from uid {uid} on {}: it is over the rate of {} requests per \
                 second (burst {})",
                socket_path.display(),
                self.request_rates.refill_per_second(),
                self.request_rates.burst()
            ),
            RATE_LIMITED,
        )
        .await;
    }

    /// Records a peer that was allowed but arrived above its per-uid cap (C11).
    async fn record_capped(&self, peer_uid: u32, socket_path: &Path) {
        match self.refusal_record(peer_uid, "per_uid_connection_cap") {
            RefusalRecord::Suppressed => {}
            RefusalRecord::Row => {
                self.record_capped_row(peer_uid, socket_path).await;
            }
            RefusalRecord::RowAndSuppressed(closed) => {
                self.record_suppressed(peer_uid, socket_path, &closed, "per_uid_connection_cap")
                    .await;
                self.record_capped_row(peer_uid, socket_path).await;
            }
        }
    }

    async fn record_capped_row(&self, peer_uid: u32, socket_path: &Path) {
        self.record_peer_event(
            peer_uid,
            socket_path,
            "per_uid_connection_cap",
            format!(
                "Refused an agent connection from uid {peer_uid} on {}: the per-uid cap of {} \
                 connections is in use",
                socket_path.display(),
                self.limits.max_connections_per_uid()
            ),
            "daemon_connection_cap_reached",
        )
        .await;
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

    /// Writes the suppressed refusal counts the allowlist is still holding.
    ///
    /// Called when the accept loop stops; without it the refusals a window counted
    /// after its allowance was spent would be lost.
    pub async fn flush_refusals(&self, socket_path: &Path) {
        let pending: Vec<SuppressedRefusals> = {
            let mut refusals = match self.refusals.lock() {
                Ok(refusals) => refusals,
                Err(poisoned) => poisoned.into_inner(),
            };
            refusals.flush()
        };
        for suppressed in pending {
            self.record_suppressed(
                suppressed.uid,
                socket_path,
                &suppressed.closed,
                suppressed.reason,
            )
            .await;
        }
    }

    /// What the refusal allowance says about writing one more row for `uid`.
    fn refusal_record(&self, peer_uid: u32, reason: &'static str) -> RefusalRecord {
        let mut refusals = match self.refusals.lock() {
            Ok(refusals) => refusals,
            Err(poisoned) => poisoned.into_inner(),
        };
        refusals.decide(peer_uid, reason, std::time::Instant::now())
    }

    /// Records one row for the refusals an earlier window suppressed.
    async fn record_suppressed(
        &self,
        peer_uid: u32,
        socket_path: &Path,
        closed: &RefusalWindowClosed,
        reason: &'static str,
    ) {
        self.record_peer_event(
            peer_uid,
            socket_path,
            reason,
            suppressed_refusal_summary(peer_uid, socket_path, closed),
            reason,
        )
        .await;
    }

    /// Hands one row to the audit writer so the caller never waits for the
    /// database. With no writer running (outside the accept loop) the row is
    /// written here instead, still bounded.
    async fn emit_audit_row(&self, event: EventRecord, failure: &'static str) {
        match self.audit_queue.enqueue(AuditJob { event, failure }) {
            Enqueued::Queued | Enqueued::Dropped => {}
            Enqueued::NoWriter(job) => self.write_audit_row(job.event, job.failure).await,
        }
    }

    /// Writes every queued row, in order, until the queue is closed and empty.
    async fn drain_audit_rows(&self, mut receiver: tokio::sync::mpsc::Receiver<AuditJob>) {
        while let Some(job) = receiver.recv().await {
            self.write_audit_row(job.event, job.failure).await;
        }
    }

    /// Writes one audit row off the async task, bounded.
    ///
    /// `record` reaches a blocking mutex and a SQLite `INSERT`, which under
    /// contention waits out the storage layer's five-second busy timeout. Run
    /// inline it would block the executor thread the accept loop and its signal
    /// select share, and during teardown it would delay the second-signal
    /// handler; on the blocking pool it only delays the row. `failure` names the
    /// row in the warning a failed write logs.
    async fn write_audit_row(&self, event: EventRecord, failure: &'static str) {
        // The row only needs `record`, so this path depends on the sink the
        // governance services emit through, not on the audit implementation.
        let sink: Arc<dyn EventSink> = {
            let runtime = self.state.runtime.read().await;
            // `AuditService` is `Clone` over shared state, so this is a handle.
            Arc::new(runtime.audit_service().clone())
        };
        let written = tokio::time::timeout(
            AUDIT_WRITE_BOUND,
            tokio::task::spawn_blocking(move || sink.record(event)),
        )
        .await;
        match written {
            Ok(Ok(Ok(_record))) => {}
            Ok(Ok(Err(error))) => log::warn!("{failure}: {error}"),
            Ok(Err(join_error)) => {
                log::warn!("{failure}: the write did not finish cleanly ({join_error})")
            }
            Err(_) => log::warn!(
                "{failure}: the write did not finish within {}ms",
                AUDIT_WRITE_BOUND.as_millis()
            ),
        }
    }

    /// Records that a client could not be torn down cleanly when the daemon stopped.
    ///
    /// The daemon is exiting, but a panicking or wedged teardown is something the
    /// operator must be able to see afterwards: it means a session or a hook may
    /// have been left behind.
    async fn record_teardown_failure(&self, message: &str) {
        let event = EventRecord::new(
            chrono::Utc::now().timestamp_millis(),
            EventSeverity::Error,
            EventCategory::System,
            EventOutcome::Failure,
        )
        .with_action(SYSTEM_CLIENT_TEARDOWN_FAILED)
        .with_origin(EventOrigin::mcp())
        .with_actor_id("system")
        .with_object_ref("daemon", "client_teardown")
        .with_summary(format!(
            "A client was not torn down cleanly while the daemon stopped: {message}"
        ))
        .with_details_json(serde_json::json!({ "message": message }).to_string())
        .with_error(
            "client_teardown_failed",
            "the client's sessions or hooks may be left behind",
        );

        self.write_audit_row(event, "unable to record the failed client teardown")
            .await;
    }

    /// Records that the listener has been failing long enough that an operator must
    /// see it: the daemon keeps accepting, but it is not accepting anything.
    async fn record_accept_escalation(&self, error: &DaemonSocketError) {
        let errno = match error {
            DaemonSocketError::AcceptFailed { source, .. } => source.raw_os_error(),
            _ => None,
        };

        let event = EventRecord::new(
            chrono::Utc::now().timestamp_millis(),
            EventSeverity::Error,
            EventCategory::System,
            EventOutcome::Failure,
        )
        .with_action(SYSTEM_ACCEPT_ESCALATED)
        .with_origin(EventOrigin::mcp())
        .with_actor_id("system")
        .with_object_ref("agent_socket", "accept")
        .with_summary(accept_escalation_summary(errno))
        .with_details_json(
            serde_json::json!({
                "consecutive_failures": ACCEPT_ESCALATION_THRESHOLD,
                "errno": errno,
                "backoff_millis": u64::try_from(ACCEPT_MAX_BACKOFF.as_millis()).unwrap_or(u64::MAX),
            })
            .to_string(),
        )
        .with_error("accept_escalated", "the agent socket is not accepting");

        self.emit_audit_row(event, "unable to record the accept escalation")
            .await;
    }

    /// Records one refusal in the daemon's audit trail.
    ///
    /// The actor is the kernel-attested uid, never a name the peer chose: a
    /// refused peer has no client id, and inventing one would let a caller write
    /// audit rows as someone else.
    async fn record_peer_event(
        &self,
        peer_uid: u32,
        socket_path: &Path,
        error_code: &'static str,
        summary: String,
        details_reason: &'static str,
    ) {
        let event = EventRecord::new(
            chrono::Utc::now().timestamp_millis(),
            EventSeverity::Warn,
            EventCategory::Mcp,
            EventOutcome::Failure,
        )
        .with_typed_action(actions::MCP_AUTHORIZE)
        .with_origin(EventOrigin::mcp())
        .with_actor_id(format!("agent-uid-{peer_uid}"))
        .with_object_ref("agent_socket", socket_path.display().to_string())
        .with_summary(summary)
        .with_details_json(
            serde_json::json!({
                "reason": details_reason,
                "peer_uid": peer_uid,
                "socket_path": socket_path.display().to_string(),
            })
            .to_string(),
        )
        .with_error(
            error_code,
            if error_code == RATE_LIMITED {
                "the request was refused; the connection stays open"
            } else {
                "the agent connection was refused"
            },
        );

        self.emit_audit_row(event, "unable to record the refused agent connection")
            .await;
    }
}
