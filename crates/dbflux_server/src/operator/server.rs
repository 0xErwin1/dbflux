//! The operator server: its shared registries, the accept loop and the
//! per-connection task (C2', C11).

use crate::daemon::carried::local_path::DaemonDirectories;
use dbflux_core::DaemonEgressMode;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use dbflux_ipc::daemon_socket::error_code;
use dbflux_ipc::daemon_socket::{
    AcceptOutcome, DaemonListener, DaemonSocketError, Handshake, OperatorResponse, PeerPolicy,
};
use dbflux_mcp_server::daemon::{
    ConnectionBudget, ConnectionSlot, DaemonLimits, IdleDeadline, IdleTimeout,
};
use dbflux_mcp_server::state::ServerState;
use tokio::net::UnixStream;

use super::audit::RefusalAudit;
use super::confirmation::DEFAULT_CONFIRMATION_TTL;
use super::events::EventHub;
use super::limits::UidRates;
use super::paging::{DEFAULT_CURSOR_TTL, RETAINED_BYTES_BUDGET, RetainedBudget};
use super::profile_admin::RemovalChallenges;
use super::sessions::OperatorSession;
use super::sso_login::{SSO_LOGIN_LIFETIME, SsoLogins};
use super::tasks::{ConnectionTasks, StatementTasks};
use super::transport::FrameReader;
use super::unlock::UnlockThrottle;
use super::{
    ACCEPT_BACKOFF, ConnectionIdentity, SharedWriter, fresh_connection_id, send, session_nonce,
};
use crate::store::SecretStoreHandle;

/// Serves the operator socket next to the agent socket.
pub struct OperatorServer {
    pub(super) state: ServerState,
    /// Where the daemon keeps its own files, which a copy may not name.
    pub(super) directories: DaemonDirectories,
    pub(super) store: SecretStoreHandle,
    pub(super) limits: DaemonLimits,
    pub(super) budget: ConnectionBudget,
    /// The cap of agent streams served over the operator channel, per operator
    /// uid, separate from the operator's own connections.
    pub(super) agent_streams: ConnectionBudget,
    pub(super) refusals: Arc<StdMutex<RefusalAudit>>,
    /// The allowance for protocol violations, per uid and rule: a peer that
    /// reconnects in a loop to break the protocol writes a bounded number of
    /// rows per window (C11).
    pub(super) violations: Arc<StdMutex<RefusalAudit>>,
    /// The tasks serving accepted connections, so a shutdown can stop them
    /// before it tears down what they are still using.
    pub(super) connections: Arc<ConnectionTasks>,
    /// Every live session, so a connection's end closes its sessions and a
    /// daemon shutdown closes the rest.
    pub(super) sessions: Arc<StdMutex<HashMap<String, Arc<OperatorSession>>>>,
    /// Consecutive refused unlocks per operator uid (C9'): the count lands in
    /// the audit row and the refusal response, and past the free attempts it
    /// is the backoff the next attempt waits out.
    pub(super) unlock_throttle: Arc<StdMutex<UnlockThrottle>>,
    /// One unlock at a time, across connections: the status check, the unlock
    /// and the failure accounting are one transition, so a concurrent attempt
    /// waits for it and then sees the completed state instead of recording
    /// its result against a stale one.
    pub(super) unlock_gate: Arc<tokio::sync::Mutex<()>>,
    /// One token bucket per operator uid, shared by all of its connections:
    /// the request rate is the uid's, not a connection's (C11).
    pub(super) request_rates: Arc<StdMutex<UidRates>>,
    /// How long a driver has to connect over a proxy or a tunnel.
    pub(super) driver_connect_limit: Duration,
    /// How long a result cursor stays good after it is issued.
    pub(super) cursor_ttl: Duration,
    /// The bytes every session's retained results may take together.
    pub(super) retained_budget: Arc<RetainedBudget>,
    /// How long a confirmation challenge stays good after it is issued.
    pub(super) confirmation_ttl: Duration,
    /// The object content being read or written for every session, with its
    /// temporary files.
    pub(super) transfers: Arc<dbflux_ipc::ObjectTransfers>,
    /// When the daemon started, in milliseconds since the Unix epoch.
    pub(super) started_at_epoch_ms: i64,
    /// The connections that want push events and the task that reads them.
    pub(super) events: Arc<EventHub>,
    /// The challenges issued for removing a production connection and not yet
    /// spent.
    pub(super) removal_challenges: Arc<StdMutex<RemovalChallenges>>,
    /// The agent socket's sessions, closed with the operator's when a
    /// connection's credential changes or the connection is removed.
    pub(super) agent_sessions: Option<Arc<dyn super::AgentSessions>>,
    /// This daemon's own id, handed out in every hello. `None` when the
    /// database could not give one: the hello then omits it.
    pub(super) server_id: Option<uuid::Uuid>,
    /// The daemon's egress mode: what copies and sessions are held to, and
    /// what the hello reports.
    pub(super) egress_mode: DaemonEgressMode,
    /// The AWS SSO logins that are running, one per SSO session.
    pub(super) sso_logins: Arc<SsoLogins>,
    /// How long a login waits for its code to be approved.
    pub(super) sso_login_lifetime: Duration,
}

impl OperatorServer {
    /// The server for a daemon that has opened its state and its store.
    pub fn new(state: ServerState, store: SecretStoreHandle, limits: DaemonLimits) -> Self {
        let max_connections = limits.max_connections_per_uid();
        let budget = ConnectionBudget::new(max_connections);
        let agent_streams = ConnectionBudget::new(limits.max_agent_streams_per_uid());
        let server_id = super::server_identity::load(state.profile_store_path.as_deref());
        let transfers = dbflux_ipc::ObjectTransfers::new(
            transfer_directory(state.profile_store_path.as_deref()),
            dbflux_ipc::TransferLimits::default(),
        );
        Self {
            state,
            transfers,
            directories: DaemonDirectories::default(),
            store,
            limits,
            budget,
            agent_streams,
            refusals: Arc::new(StdMutex::new(RefusalAudit::production())),
            violations: Arc::new(StdMutex::new(RefusalAudit::production())),
            connections: Arc::new(ConnectionTasks::default()),
            sessions: Arc::new(StdMutex::new(HashMap::new())),
            unlock_throttle: Arc::new(StdMutex::new(UnlockThrottle::default())),
            unlock_gate: Arc::new(tokio::sync::Mutex::new(())),
            request_rates: Arc::new(StdMutex::new(UidRates::production())),
            driver_connect_limit: dbflux_mcp_server::server::DRIVER_CONNECT_BUDGET,
            cursor_ttl: DEFAULT_CURSOR_TTL,
            retained_budget: RetainedBudget::new(RETAINED_BYTES_BUDGET, max_connections),
            confirmation_ttl: DEFAULT_CONFIRMATION_TTL,
            started_at_epoch_ms: now_epoch_ms(),
            events: Arc::new(EventHub::new()),
            removal_challenges: Arc::new(StdMutex::new(RemovalChallenges::default())),
            agent_sessions: None,
            server_id,
            egress_mode: DaemonEgressMode::Strict,
            sso_logins: Arc::new(SsoLogins::default()),
            sso_login_lifetime: SSO_LOGIN_LIFETIME,
        }
    }

    #[cfg(test)]
    pub(super) fn with_transfers(
        mut self,
        directory: std::path::PathBuf,
        limits: dbflux_ipc::TransferLimits,
    ) -> Self {
        self.transfers = dbflux_ipc::ObjectTransfers::new(directory, limits);
        self
    }

    /// The same server, refusing copies that name a file in `directories`.
    pub(crate) fn with_daemon_directories(mut self, directories: DaemonDirectories) -> Self {
        self.directories = directories;
        self
    }

    /// The same server under `egress_mode`.
    pub(crate) fn with_egress_mode(mut self, egress_mode: DaemonEgressMode) -> Self {
        self.egress_mode = egress_mode;
        self
    }

    /// The id this daemon hands out in its hello.
    pub fn server_id(&self) -> Option<uuid::Uuid> {
        self.server_id
    }

    /// The same server with another event poll interval, so the tests that
    /// wait for an event do not wait a second for it.
    #[cfg(test)]
    pub(super) fn with_event_poll_interval(mut self, interval: Duration) -> Self {
        self.events = Arc::new(EventHub::new().with_poll_interval(interval));
        self
    }

    /// The same server with another total for retained results, for the tests
    /// that exhaust it.
    #[cfg(test)]
    pub(super) fn with_retained_budget(mut self, bytes: usize) -> Self {
        self.retained_budget = RetainedBudget::new(bytes, self.limits.max_connections_per_uid());
        self
    }

    /// The same server with another challenge lifetime, for the tests that
    /// wait one out.
    #[cfg(test)]
    pub(super) fn with_confirmation_ttl(mut self, confirmation_ttl: Duration) -> Self {
        self.confirmation_ttl = confirmation_ttl;
        self
    }

    /// The same server with another driver limit, for the test that waits it
    /// out.
    #[cfg(test)]
    pub(super) fn with_driver_connect_limit(mut self, limit: Duration) -> Self {
        self.driver_connect_limit = limit;
        self
    }

    /// The same server with another cursor lifetime, for the tests that wait
    /// one out.
    #[cfg(test)]
    pub(super) fn with_cursor_ttl(mut self, cursor_ttl: Duration) -> Self {
        self.cursor_ttl = cursor_ttl;
        self
    }

    /// A clone that shares every registry: the cheap per-connection copy.
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            state: self.state.clone(),
            directories: self.directories.clone(),
            store: self.store.clone(),
            limits: self.limits.clone(),
            budget: self.budget.clone(),
            agent_streams: self.agent_streams.clone(),
            refusals: Arc::clone(&self.refusals),
            violations: Arc::clone(&self.violations),
            connections: Arc::clone(&self.connections),
            sessions: Arc::clone(&self.sessions),
            unlock_throttle: Arc::clone(&self.unlock_throttle),
            unlock_gate: Arc::clone(&self.unlock_gate),
            request_rates: Arc::clone(&self.request_rates),
            driver_connect_limit: self.driver_connect_limit,
            cursor_ttl: self.cursor_ttl,
            retained_budget: Arc::clone(&self.retained_budget),
            confirmation_ttl: self.confirmation_ttl,
            transfers: Arc::clone(&self.transfers),
            started_at_epoch_ms: self.started_at_epoch_ms,
            events: Arc::clone(&self.events),
            removal_challenges: Arc::clone(&self.removal_challenges),
            agent_sessions: self.agent_sessions.clone(),
            server_id: self.server_id,
            egress_mode: self.egress_mode,
            sso_logins: Arc::clone(&self.sso_logins),
            sso_login_lifetime: self.sso_login_lifetime,
        }
    }

    /// The same server with another login lifetime, for the test that waits
    /// one out.
    #[cfg(test)]
    pub(super) fn with_sso_login_lifetime(mut self, lifetime: Duration) -> Self {
        self.sso_login_lifetime = lifetime;
        self
    }

    /// Accepts peers until the listener itself fails.
    ///
    /// A refused peer is logged, audited within the refusal allowance and
    /// dropped before a frame is read (C2'); a peer above its per-uid cap is
    /// treated the same way (C11). A transient accept failure backs off and
    /// retries; everything else stops the loop with the error.
    pub async fn accept_peers(
        &self,
        listener: &DaemonListener,
        policy: &PeerPolicy,
    ) -> Result<(), DaemonSocketError> {
        loop {
            let outcome = match listener.accept_authorized(policy).await {
                Ok(outcome) => outcome,
                Err(error) if error.is_transient_accept() => {
                    log::warn!(
                        "transient accept failure on the operator socket, retrying in \
                         {ACCEPT_BACKOFF:?}: {error}"
                    );
                    tokio::time::sleep(ACCEPT_BACKOFF).await;
                    continue;
                }
                Err(error) => return Err(error),
            };

            match outcome {
                AcceptOutcome::Refused(refusal) => {
                    log::warn!("refused an operator connection: {refusal}");
                    self.record_refusal(
                        refusal.peer_uid(),
                        "operator_peer_not_authorized",
                        listener,
                    )
                    .await;
                }
                AcceptOutcome::Authorized(peer) => {
                    self.serve_authorized_peer(peer, listener).await;
                }
            }
        }
    }

    /// Starts the task that serves one authorized peer, or refuses it at the
    /// per-uid cap.
    async fn serve_authorized_peer(
        &self,
        peer: dbflux_ipc::daemon_socket::PeerConnection,
        listener: &DaemonListener,
    ) {
        let uid = peer.uid();
        let Some(slot) = self.budget.acquire(uid) else {
            log::warn!(
                "an operator peer is at the per-uid cap of {} connections; refusing",
                self.limits.max_connections_per_uid()
            );
            self.record_refusal(uid, "operator_connection_cap_reached", listener)
                .await;
            return;
        };

        let connection_id = fresh_connection_id();
        let server = Arc::new(self.clone_shallow());
        let task = tokio::spawn(async move {
            server
                .serve_connection(peer.into_stream(), uid, connection_id, slot)
                .await;
        });
        self.connections.remember(task);
    }

    /// Serves one operator connection until its peer leaves, it stays idle
    /// past the deadline, or it breaks the protocol.
    pub(super) async fn serve_connection(
        self: Arc<Self>,
        stream: UnixStream,
        uid: u32,
        connection_id: u64,
        operator_slot: ConnectionSlot,
    ) {
        let (read_half, write_half) = tokio::io::split(stream);
        let deadline = IdleDeadline::new(self.limits.idle_timeout());
        let mut reader = FrameReader::new(IdleTimeout::shared(read_half, deadline.clone()));
        let writer: SharedWriter = Arc::new(tokio::sync::Mutex::new(IdleTimeout::shared(
            write_half, deadline,
        )));

        let Some(nonce) = session_nonce() else {
            // Best effort: a peer that cannot take the refusal is gone.
            send(
                &writer,
                OperatorResponse::error(
                    0,
                    error_code::INTERNAL,
                    "cannot draw a session nonce; the connection is refused",
                ),
            )
            .await;
            return;
        };
        let statements = StatementTasks::default();
        // Set when a reply could not be written: the peer is gone, and
        // dispatching further requests — the state-changing ones included —
        // would run work whose replies nobody can match.
        let dispatch_ended = Arc::new(AtomicBool::new(false));

        let ending = self
            .dispatch_loop(
                &mut reader,
                &writer,
                Handshake::new(nonce),
                &statements,
                &dispatch_ended,
                ConnectionIdentity { uid, connection_id },
            )
            .await;

        self.end_connection(&statements, connection_id).await;

        match ending {
            super::ConnectionEnding::Closed => {}
            super::ConnectionEnding::Switched { client, slot } => {
                drop(operator_slot);
                self.serve_agent_stream(
                    reader,
                    writer,
                    ConnectionIdentity { uid, connection_id },
                    &client,
                    slot,
                )
                .await;
            }
        }
    }

    /// Hands the connection's halves and already-buffered bytes to the agent
    /// engine and holds the agent stream slot for as long as it serves.
    async fn serve_agent_stream<R: tokio::io::AsyncRead + Unpin + Send + 'static>(
        &self,
        reader: FrameReader<IdleTimeout<R>>,
        writer: SharedWriter,
        identity: ConnectionIdentity,
        client: &str,
        slot: ConnectionSlot,
    ) {
        let _slot = slot;
        let Some(agent_engine) = self.agent_sessions.clone() else {
            return;
        };
        let (read_half, unread) = reader.into_parts();
        let already_read = unread.to_vec();
        let Ok(write_mutex) = Arc::try_unwrap(writer) else {
            log::warn!("an operator connection still held its writer on agent_session");
            return;
        };
        let read_box: Box<dyn tokio::io::AsyncRead + Unpin + Send> =
            Box::new(read_half.into_inner());
        let write_box: Box<dyn tokio::io::AsyncWrite + Unpin + Send> =
            Box::new(write_mutex.into_inner().into_inner());
        if let Err(error) = agent_engine
            .serve_agent_stream(read_box, write_box, client, identity.uid, already_read)
            .await
        {
            log::info!(
                "operator connection {}: agent session for client '{client}' ended: {error}",
                identity.connection_id
            );
        }
    }

    /// The connection ended: whatever it was still running is asked to stop —
    /// the driver's own cancel first, because aborting a task cannot stop a
    /// blocking driver call — then the tasks end and its sessions close with
    /// them.
    async fn end_connection(&self, statements: &StatementTasks, connection_id: u64) {
        self.events.close_subscription(connection_id);
        // Before the waits below, which a driver's cancel does not bound.
        self.sso_logins.leave(connection_id);
        self.end_tests(connection_id);
        let stuck = self.cancel_in_flight_statements(Some(connection_id)).await;
        for report in stuck {
            log::warn!("connection {connection_id}: {report}");
        }
        statements.stop_all().await;
        self.close_owned_sessions(connection_id).await;
    }
}

/// Where object content waits, in the daemon's own data directory.
fn transfer_directory(profile_store: Option<&std::path::Path>) -> std::path::PathBuf {
    profile_store.and_then(std::path::Path::parent).map_or_else(
        || std::env::temp_dir().join(format!("dbflux-transfers-{}", uuid::Uuid::new_v4())),
        |directory| directory.join("object-transfers"),
    )
}

/// The wall clock as milliseconds since the Unix epoch; zero for a clock set
/// before it.
fn now_epoch_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
        })
}
