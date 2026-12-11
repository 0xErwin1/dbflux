//! The operator channel: the daemon's second socket, serving the desktop
//! (T6, S3, S5, C11).
//!
//! The agent socket serves MCP tools to peers the identity map knows. This
//! socket serves the operator: the desktop GUI's link to a machine, over SSH,
//! through the stdio bridge T7 builds. The two share the daemon's one
//! `dbflux.db` and its governance stack, and differ in who they trust and
//! what rules apply:
//!
//! - Identity is still only the kernel-attested uid (C2'). The socket admits
//!   exactly the configured operator uid, and every audit row the channel
//!   writes names it.
//! - Statements follow the *profile's* rules — its read-only flag and its
//!   environment rules — and never the MCP approval queue (S5): approvals are
//!   for agents, and the operator decides them here instead.
//! - The caps the agent socket has apply here too (C11): a per-uid connection
//!   cap, an idle deadline, a frame byte cap, and a bounded refusal audit.
//!
//! The protocol itself is one JSON object per line, versioned by the hello,
//! replay-protected by a session nonce and a monotonic sequence
//! ([`dbflux_ipc::daemon_socket::operator_protocol`]). A session opens lazily:
//! it is a cursor for statements against one remote profile, and the database
//! connection opens on first use, so an unreachable database is reported by
//! the statement that reached for it, never by the call that created the
//! cursor.

mod audit;
mod copy;
mod transport;

#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use dbflux_audit::query::AuditQueryFilter;
use dbflux_core::observability::EventOrigin;
use dbflux_core::observability::types::EventOutcome;
use dbflux_core::{
    CompositeValueResolver, Connection, ConnectionProfile, EnvironmentDecision, EnvironmentRefusal,
    ExecutionClassification, QueryRequest, ReadOnlyEnforcement, ResolveContext, ValueCache,
    ValueRef, classify_query_for_language, resolve_profile_values,
};
use dbflux_ipc::daemon_socket::error_code;
use dbflux_ipc::daemon_socket::{
    ALL_CAPABILITIES, AcceptOutcome, AuditEventSummary, DaemonListener, DaemonSocketError,
    Handshake, MAX_AUDIT_EVENTS, OPERATOR_PROTOCOL_VERSION, OperatorOp, OperatorReply,
    OperatorRequest, OperatorResponse, OperatorSecret, PeerPolicy, PendingApprovalSummary,
    ProfileSummary, SecretValue,
};
use dbflux_mcp_server::daemon::{ConnectionBudget, DaemonLimits, IdleDeadline, IdleTimeout};
use dbflux_mcp_server::state::ServerState;
use secrecy::SecretString;
use tokio::io::WriteHalf;
use tokio::net::UnixStream;
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::store::STORE_PROVIDER_ID;
use crate::store::{Passphrase, SecretStoreHandle, StoreError, StoreStatus};

use audit::{RefusalAudit, RefusalRecord, operator_actor};
use copy::{SSH_SECRET_ENTRY, normalize_copied_profile};
use transport::FrameReader;

/// How many rows one statement may return; a larger request is clamped.
const MAX_RETURNED_ROWS: u32 = 500;

/// How many statements one connection may have in flight before the next is
/// refused with a busy reply: a slow database must not turn one connection
/// into an unbounded pile of tasks, each of them scanning the registry on
/// arrival (C11).
const MAX_OUTSTANDING_STATEMENTS: usize = 32;

/// How long one transient accept failure waits before trying again; a
/// resource exhaustion that lasts must not spin the accept loop.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

/// The writer half every response goes through, shared by the inline handlers
/// and the statement tasks.
type SharedWriter = Arc<tokio::sync::Mutex<IdleTimeout<WriteHalf<UnixStream>>>>;

/// One open operator session: the profile it runs against and, from its first
/// use, the database connection.
struct OperatorSession {
    profile_id: String,
    /// The protocol connection that opened it; sessions are that connection's
    /// own and no other connection can reach them.
    owner: u64,
    connection: tokio::sync::Mutex<Option<Arc<dyn Connection>>>,
    /// How many of this session's statements are in flight: a cancel reports
    /// the statement's own state — idle, starting, dispatched — instead of
    /// inferring it from the connection slot's population.
    in_flight: std::sync::atomic::AtomicUsize,
}

impl OperatorSession {
    fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::Relaxed)
    }
}

/// What one protocol connection is: the operator it serves and its own id,
/// handed to the helpers the connection's dispatch loop runs.
struct ConnectionIdentity {
    uid: u32,
    connection_id: u64,
}

/// One in-flight statement's hold on its session's counter. Released on
/// drop — including when the statement's task is aborted — so the count
/// cannot leak past the work it names.
struct SessionInFlight {
    session: Arc<OperatorSession>,
}

impl Drop for SessionInFlight {
    fn drop(&mut self) {
        self.session.in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}

/// One refusal the channel answers with: a code and a message.
struct ChannelError {
    code: &'static str,
    message: String,
}

impl ChannelError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

/// What the operator decided about one pending execution: the decision is its
/// own fact, never something to infer from a reason being present or absent.
enum PendingDecision {
    Approve,
    Reject { reason: Option<String> },
}

/// Serves the operator socket next to the agent socket.
pub struct OperatorServer {
    state: ServerState,
    store: SecretStoreHandle,
    limits: DaemonLimits,
    budget: ConnectionBudget,
    refusals: Arc<StdMutex<RefusalAudit>>,
    /// The tasks serving accepted connections, so a shutdown can stop them
    /// before it tears down what they are still using.
    connections: Arc<ConnectionTasks>,
    /// Every live session, so a connection's end closes its sessions and a
    /// daemon shutdown closes the rest.
    sessions: Arc<StdMutex<HashMap<String, Arc<OperatorSession>>>>,
    /// Consecutive refused unlocks per operator uid (C9'): the count lands in
    /// the audit row and the refusal response.
    unlock_failures: Arc<StdMutex<HashMap<u32, u32>>>,
    /// One unlock at a time, across connections: the status check, the unlock
    /// and the failure accounting are one transition, so a concurrent attempt
    /// waits for it and then sees the completed state instead of recording
    /// its result against a stale one.
    unlock_gate: Arc<tokio::sync::Mutex<()>>,
}

impl OperatorServer {
    /// The server for a daemon that has opened its state and its store.
    pub fn new(state: ServerState, store: SecretStoreHandle, limits: DaemonLimits) -> Self {
        let budget = ConnectionBudget::new(limits.max_connections_per_uid());
        Self {
            state,
            store,
            limits,
            budget,
            refusals: Arc::new(StdMutex::new(RefusalAudit::production())),
            connections: Arc::new(ConnectionTasks::default()),
            sessions: Arc::new(StdMutex::new(HashMap::new())),
            unlock_failures: Arc::new(StdMutex::new(HashMap::new())),
            unlock_gate: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    /// A clone that shares every registry: the cheap per-connection copy.
    fn clone_shallow(&self) -> Self {
        Self {
            state: self.state.clone(),
            store: self.store.clone(),
            limits: self.limits.clone(),
            budget: self.budget.clone(),
            refusals: Arc::clone(&self.refusals),
            connections: Arc::clone(&self.connections),
            sessions: Arc::clone(&self.sessions),
            unlock_failures: Arc::clone(&self.unlock_failures),
            unlock_gate: Arc::clone(&self.unlock_gate),
        }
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
                    let uid = peer.uid();
                    let Some(slot) = self.budget.acquire(uid) else {
                        log::warn!(
                            "an operator peer is at the per-uid cap of {} connections; refusing",
                            self.limits.max_connections_per_uid()
                        );
                        self.record_refusal(uid, "operator_connection_cap_reached", listener)
                            .await;
                        continue;
                    };

                    let connection_id = fresh_connection_id();
                    let server = Arc::new(self.clone_shallow());
                    let task = tokio::spawn(async move {
                        let _slot = slot;
                        server
                            .serve_connection(peer.into_stream(), uid, connection_id)
                            .await;
                    });
                    self.connections.remember(task);
                }
            }
        }
    }

    /// Serves one operator connection until its peer leaves, it stays idle
    /// past the deadline, or it breaks the protocol.
    async fn serve_connection(self: Arc<Self>, stream: UnixStream, uid: u32, connection_id: u64) {
        let (read_half, write_half) = tokio::io::split(stream);
        let deadline = IdleDeadline::new(self.limits.idle_timeout());
        let mut reader = FrameReader::new(IdleTimeout::shared(read_half, deadline.clone()));
        let writer: SharedWriter = Arc::new(tokio::sync::Mutex::new(IdleTimeout::shared(
            write_half, deadline,
        )));

        let nonce = match session_nonce() {
            Some(nonce) => nonce,
            None => {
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
            }
        };
        let handshake = Handshake::new(nonce);
        let statements = StatementTasks::default();
        // Set when a reply could not be written: the peer is gone, and
        // dispatching further requests — the state-changing ones included —
        // would run work whose replies nobody can match.
        let dispatch_ended = Arc::new(AtomicBool::new(false));

        self.dispatch_loop(
            &mut reader,
            &writer,
            handshake,
            &statements,
            &dispatch_ended,
            ConnectionIdentity { uid, connection_id },
        )
        .await;

        // The connection ended: whatever it was still running is asked to
        // stop — the driver's own cancel first, because aborting a task
        // cannot stop a blocking driver call — then the tasks end and its
        // sessions close with them.
        let stuck = self.cancel_in_flight_statements(Some(connection_id)).await;
        for report in stuck {
            log::warn!("connection {connection_id}: {report}");
        }
        statements.stop_all().await;
        self.close_owned_sessions(connection_id).await;
    }

    /// Reads frames and answers them until the connection ends.
    async fn dispatch_loop<R: tokio::io::AsyncRead + Unpin>(
        &self,
        reader: &mut FrameReader<R>,
        writer: &SharedWriter,
        mut handshake: Handshake,
        statements: &StatementTasks,
        dispatch_ended: &Arc<AtomicBool>,
        identity: ConnectionIdentity,
    ) {
        let ConnectionIdentity { uid, connection_id } = identity;
        loop {
            let frame = match reader.read_frame().await {
                Ok(Some(frame)) => frame,
                Ok(None) => break,
                Err(error) => {
                    log::info!(
                        "operator connection {connection_id} ended on a transport error: {error}"
                    );
                    break;
                }
            };
            if dispatch_ended.load(Ordering::Relaxed) {
                break;
            }

            let request: OperatorRequest = match serde_json::from_slice(frame.as_slice()) {
                Ok(request) => request,
                Err(error) => {
                    send(
                        writer,
                        OperatorResponse::error(
                            0,
                            error_code::PROTOCOL_VIOLATION,
                            format!("the frame is not a valid operator request: {error}"),
                        ),
                    )
                    .await;
                    break;
                }
            };

            let id = request.id;
            if let Err(violation) = handshake.accept(&request) {
                send(
                    writer,
                    OperatorResponse::error(
                        id,
                        error_code::PROTOCOL_VIOLATION,
                        violation.to_string(),
                    ),
                )
                .await;
                break;
            }

            match request.op {
                OperatorOp::Hello {
                    protocol_version,
                    client_name,
                    ..
                } => {
                    if protocol_version != OPERATOR_PROTOCOL_VERSION {
                        send(
                            writer,
                            OperatorResponse::error(
                                id,
                                error_code::VERSION_MISMATCH,
                                format!(
                                    "this daemon speaks operator protocol \
                                     v{OPERATOR_PROTOCOL_VERSION}; it refuses v{protocol_version} \
                                     instead of downgrading"
                                ),
                            ),
                        )
                        .await;
                        break;
                    }
                    log::info!(
                        "operator connection {connection_id}: '{client_name}' settled on \
                         protocol v{protocol_version}"
                    );
                    let response = OperatorResponse {
                        id,
                        reply: OperatorReply::Hello {
                            protocol_version: OPERATOR_PROTOCOL_VERSION,
                            server_version: env!("CARGO_PKG_VERSION").to_string(),
                            session_nonce: handshake.nonce().to_string(),
                            capabilities: ALL_CAPABILITIES.to_vec(),
                        },
                    };
                    if !send(writer, response).await {
                        break;
                    }
                }
                OperatorOp::ExecuteStatement {
                    session_id,
                    request,
                } => {
                    // The admission limit is checked before the task is
                    // spawned, so a connection cannot pile up statements
                    // against a slow database (C11); the refusal is a reply
                    // like any other and the reader keeps going, so a cancel
                    // behind the pile is still read.
                    let Some(admission) = statements.try_admit() else {
                        send(
                            writer,
                            OperatorResponse::error(
                                id,
                                error_code::TOO_MANY_STATEMENTS,
                                format!(
                                    "this connection already has {MAX_OUTSTANDING_STATEMENTS} \
                                     statements in flight; cancel or wait for one before \
                                     sending another"
                                ),
                            ),
                        )
                        .await;
                        continue;
                    };
                    // The statement runs as its own task, so a cancel that
                    // arrives while it runs is read and acted on instead of
                    // queued behind it.
                    let server = Arc::new(self.clone_shallow());
                    let writer = Arc::clone(writer);
                    let dispatch_ended = Arc::clone(dispatch_ended);
                    let task = tokio::spawn(async move {
                        let _admission = admission;
                        let response = server
                            .execute_statement(uid, connection_id, id, &session_id, *request)
                            .await;
                        if !send(&writer, response).await {
                            // The reply could not be written; a later request
                            // must not run on a connection whose replies are
                            // already unreliable.
                            dispatch_ended.store(true, Ordering::Relaxed);
                        }
                    });
                    statements.remember(task);
                }
                op => {
                    let response = self.handle(uid, connection_id, id, op).await;
                    if !send(writer, response).await {
                        break;
                    }
                }
            }
        }
    }

    /// The inline operations; statements run as their own tasks so a cancel
    /// can reach them.
    async fn handle(
        &self,
        uid: u32,
        connection_id: u64,
        id: u64,
        op: OperatorOp,
    ) -> OperatorResponse {
        let error =
            |code: &'static str, message: String| OperatorResponse::error(id, code, message);
        match op {
            OperatorOp::Hello { .. } | OperatorOp::ExecuteStatement { .. } => error(
                error_code::INTERNAL,
                "this operation is not dispatched here".to_string(),
            ),
            OperatorOp::ListProfiles => match self.list_profiles().await {
                Ok(profiles) => OperatorResponse {
                    id,
                    reply: OperatorReply::Profiles { profiles },
                },
                Err(failure) => error(error_code::INTERNAL, failure),
            },
            OperatorOp::OpenSession { profile_id } => {
                match self.open_session(connection_id, &profile_id).await {
                    Ok(session_id) => OperatorResponse {
                        id,
                        reply: OperatorReply::SessionOpened { session_id },
                    },
                    Err(failure) => error(failure.code, failure.message),
                }
            }
            OperatorOp::BrowseSchema { session_id } => {
                match self.browse_schema(connection_id, &session_id).await {
                    Ok(schema) => OperatorResponse {
                        id,
                        reply: OperatorReply::Schema { schema },
                    },
                    Err(failure) => error(failure.code, failure.message),
                }
            }
            OperatorOp::CancelStatement { session_id } => {
                match self.cancel_statement(connection_id, &session_id).await {
                    Ok(outcome) => OperatorResponse {
                        id,
                        reply: OperatorReply::StatementCancelled {
                            session_id,
                            outcome,
                        },
                    },
                    Err(failure) => error(failure.code, failure.message),
                }
            }
            OperatorOp::CloseSession { session_id } => {
                match self.close_session(connection_id, &session_id).await {
                    Ok(()) => OperatorResponse {
                        id,
                        reply: OperatorReply::SessionClosed { session_id },
                    },
                    Err(failure) => error(failure.code, failure.message),
                }
            }
            OperatorOp::CopyProfile {
                profile,
                secrets,
                bastion_host_key,
            } => {
                match self
                    .copy_profile(uid, profile, secrets, bastion_host_key)
                    .await
                {
                    Ok(new_profile_id) => OperatorResponse {
                        id,
                        reply: OperatorReply::ProfileCopied {
                            profile_id: new_profile_id,
                        },
                    },
                    Err(failure) => error(failure.code, failure.message),
                }
            }
            OperatorOp::ListPendingApprovals => match self.list_pending_approvals().await {
                Ok(pending) => OperatorResponse {
                    id,
                    reply: OperatorReply::PendingApprovals { pending },
                },
                Err(failure) => error(failure.code, failure.message),
            },
            OperatorOp::ApproveExecution { pending_id } => {
                match self
                    .decide_execution(uid, &pending_id, PendingDecision::Approve)
                    .await
                {
                    Ok(status) => OperatorResponse {
                        id,
                        reply: OperatorReply::ExecutionDecided { pending_id, status },
                    },
                    Err(failure) => error(failure.code, failure.message),
                }
            }
            OperatorOp::RejectExecution { pending_id, reason } => {
                match self
                    .decide_execution(
                        uid,
                        &pending_id,
                        PendingDecision::Reject {
                            reason: reason.as_deref().map(str::to_string),
                        },
                    )
                    .await
                {
                    Ok(status) => OperatorResponse {
                        id,
                        reply: OperatorReply::ExecutionDecided { pending_id, status },
                    },
                    Err(failure) => error(failure.code, failure.message),
                }
            }
            OperatorOp::ReadAudit { limit } => match self.read_audit(limit).await {
                Ok(events) => OperatorResponse {
                    id,
                    reply: OperatorReply::AuditEvents { events },
                },
                Err(failure) => error(failure.code, failure.message),
            },
            OperatorOp::UnlockStore { passphrase } => {
                match self.unlock_store(uid, passphrase).await {
                    Ok(()) => OperatorResponse {
                        id,
                        reply: OperatorReply::StoreUnlocked,
                    },
                    Err(failure) => error(failure.code, failure.message),
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Profiles and sessions
    // -----------------------------------------------------------------------

    /// Every remote profile, never a secret value.
    async fn list_profiles(&self) -> Result<Vec<ProfileSummary>, String> {
        let profiles = self.state.profile_manager.read().await.profiles.clone();
        Ok(profiles
            .iter()
            .map(|profile| ProfileSummary {
                id: profile.id.to_string(),
                name: profile.name.clone(),
                driver: profile.driver_id(),
                environment: profile.environment.as_ref().map(|e| e.as_str().to_string()),
                read_only: profile.read_only_flag,
                secret_source: secret_source_of(profile),
            })
            .collect())
    }

    async fn open_session(
        &self,
        connection_id: u64,
        profile_id: &str,
    ) -> Result<String, ChannelError> {
        let uuid = Uuid::parse_str(profile_id).map_err(|_| {
            ChannelError::new(
                error_code::UNKNOWN_PROFILE,
                format!("'{profile_id}' is not a profile id"),
            )
        })?;
        let found = self
            .state
            .profile_manager
            .read()
            .await
            .find_by_id(uuid)
            .is_some();
        if !found {
            return Err(ChannelError::new(
                error_code::UNKNOWN_PROFILE,
                format!("no profile with id {profile_id}"),
            ));
        }

        let session_id = Uuid::new_v4().to_string();
        let session = Arc::new(OperatorSession {
            profile_id: profile_id.to_string(),
            owner: connection_id,
            connection: tokio::sync::Mutex::new(None),
            in_flight: std::sync::atomic::AtomicUsize::new(0),
        });
        lock_or_recover(&self.sessions).insert(session_id.clone(), session);
        Ok(session_id)
    }

    async fn browse_schema(
        &self,
        connection_id: u64,
        session_id: &str,
    ) -> Result<dbflux_core::SchemaSnapshot, ChannelError> {
        let session = self.session_of(connection_id, session_id)?;
        let profile = self.profile_of_session(&session).await?;
        let connection = self.ensure_connection(&session, &profile).await?;
        let schema = tokio::task::spawn_blocking(move || connection.schema().map_err(Box::new))
            .await
            .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?
            .map_err(|error| ChannelError::new(error_code::EXECUTION_FAILED, error.to_string()))?;
        Ok(schema)
    }

    async fn cancel_statement(
        &self,
        connection_id: u64,
        session_id: &str,
    ) -> Result<String, ChannelError> {
        let session = self.session_of(connection_id, session_id)?;
        // What a cancel names is the statement's own state — idle, starting,
        // dispatched — never the connection slot's population: a session that
        // finished its statement but kept its connection is idle.
        if session.in_flight() == 0 {
            return Ok("idle".to_string());
        }
        let Ok(slot) = session.connection.try_lock() else {
            // A statement is holding the slot while it opens the connection;
            // nothing is dispatched to cancel yet.
            return Ok("starting".to_string());
        };
        match slot.as_ref() {
            Some(connection) => {
                let connection = Arc::clone(connection);
                let cancelled = tokio::task::spawn_blocking(move || {
                    connection.cancel_active().map_err(Box::new)
                })
                .await
                .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?;
                match cancelled {
                    Ok(()) => Ok("requested".to_string()),
                    Err(error) => Ok(format!("unsupported: {error}")),
                }
            }
            // Running, but still before its first connection: starting.
            None => Ok("starting".to_string()),
        }
    }

    async fn close_session(
        &self,
        connection_id: u64,
        session_id: &str,
    ) -> Result<(), ChannelError> {
        let session = self.remove_session(connection_id, session_id)?;
        close_session_connection(session).await;
        Ok(())
    }

    fn session_of(
        &self,
        connection_id: u64,
        session_id: &str,
    ) -> Result<Arc<OperatorSession>, ChannelError> {
        let session = lock_or_recover(&self.sessions).get(session_id).cloned();
        match session {
            Some(session) if session.owner == connection_id => Ok(session),
            // A session of another connection, or none: the same refusal, so
            // a caller learns nothing about other connections' sessions.
            _ => Err(ChannelError::new(
                error_code::SESSION_NOT_FOUND,
                format!("no session '{session_id}' on this connection"),
            )),
        }
    }

    fn remove_session(
        &self,
        connection_id: u64,
        session_id: &str,
    ) -> Result<Arc<OperatorSession>, ChannelError> {
        let session = lock_or_recover(&self.sessions).get(session_id).cloned();
        match session {
            Some(session) if session.owner == connection_id => {
                lock_or_recover(&self.sessions).remove(session_id);
                Ok(session)
            }
            _ => Err(ChannelError::new(
                error_code::SESSION_NOT_FOUND,
                format!("no session '{session_id}' on this connection"),
            )),
        }
    }

    /// Closes the sessions one protocol connection owned, when it ends.
    async fn close_owned_sessions(&self, connection_id: u64) {
        let owned: Vec<(String, Arc<OperatorSession>)> = lock_or_recover(&self.sessions)
            .iter()
            .filter(|(_, session)| session.owner == connection_id)
            .map(|(id, session)| (id.clone(), Arc::clone(session)))
            .collect();
        for (session_id, session) in owned {
            lock_or_recover(&self.sessions).remove(&session_id);
            close_session_connection(session).await;
        }
    }

    /// Closes every live session, for the daemon's own shutdown: the
    /// connection tasks were aborted first, so nobody else is closing them.
    pub async fn close_sessions(&self, timeout: Duration) -> Vec<String> {
        let sessions: Vec<(String, Arc<OperatorSession>)> = lock_or_recover(&self.sessions)
            .iter()
            .map(|(id, session)| (id.clone(), Arc::clone(session)))
            .collect();
        lock_or_recover(&self.sessions).clear();

        let mut errors = Vec::new();
        let deadline = std::time::Instant::now() + timeout;
        for (session_id, session) in sessions {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            match tokio::time::timeout(remaining, close_session_connection(session)).await {
                Ok(()) => {}
                Err(_) => errors.push(format!(
                    "operator session {session_id} did not close within {}ms",
                    timeout.as_millis()
                )),
            }
        }
        errors
    }

    async fn profile_of_session(
        &self,
        session: &OperatorSession,
    ) -> Result<ConnectionProfile, ChannelError> {
        let uuid = Uuid::parse_str(&session.profile_id).map_err(|_| {
            ChannelError::new(error_code::INTERNAL, "a corrupted session profile id")
        })?;
        self.state
            .profile_manager
            .read()
            .await
            .find_by_id(uuid)
            .cloned()
            .ok_or_else(|| {
                ChannelError::new(
                    error_code::UNKNOWN_PROFILE,
                    format!(
                        "the session's profile {} is gone; close it and open another",
                        session.profile_id
                    ),
                )
            })
    }

    /// The session's database connection, opening it on first use.
    async fn ensure_connection(
        &self,
        session: &OperatorSession,
        profile: &ConnectionProfile,
    ) -> Result<Arc<dyn Connection>, ChannelError> {
        let mut slot = session.connection.lock().await;
        if let Some(connection) = slot.as_ref() {
            return Ok(Arc::clone(connection));
        }
        let connection = connect_profile(&self.state, &self.store, profile).await?;
        *slot = Some(Arc::clone(&connection));
        Ok(connection)
    }

    // -----------------------------------------------------------------------
    // Statements
    // -----------------------------------------------------------------------

    async fn execute_statement(
        &self,
        uid: u32,
        connection_id: u64,
        id: u64,
        session_id: &str,
        request: dbflux_ipc::driver_protocol::QueryRequestDto,
    ) -> OperatorResponse {
        let session = match self.session_of(connection_id, session_id) {
            Ok(session) => session,
            Err(failure) => {
                return OperatorResponse::error(id, failure.code, failure.message);
            }
        };
        let _in_flight = SessionInFlight {
            session: Arc::clone(&session),
        };
        session.in_flight.fetch_add(1, Ordering::Relaxed);
        let profile = match self.profile_of_session(&session).await {
            Ok(profile) => profile,
            Err(failure) => {
                return OperatorResponse::error(id, failure.code, failure.message);
            }
        };

        // The rules are checked before anything is sent anywhere: the
        // profile's read-only flag and its environment rules (S5), never the
        // MCP approval queue.
        let query_language = self.query_language_of(&profile);
        let classification = classify_query_for_language(&query_language, &request.sql);
        let environment = self
            .state
            .environment_decision(&profile.id.to_string(), classification)
            .await;
        let environment_text = environment_decision_text(&environment);

        if let Some(reply) = self
            .statement_refusal(uid, id, &profile, classification, &environment)
            .await
        {
            return reply;
        }

        // The connection opens here, on first use, so the refusal above never
        // touches an unreachable database.
        let connection = match self.ensure_connection(&session, &profile).await {
            Ok(connection) => connection,
            Err(failure) => {
                self.record_statement(
                    uid,
                    &profile,
                    audit::StatementOutcome {
                        classification: &format!("{classification:?}"),
                        environment: environment_text,
                        outcome: EventOutcome::Failure,
                        error_code: Some(failure.code),
                        error_message: Some(&failure.message),
                    },
                )
                .await;
                return OperatorResponse::error(id, failure.code, failure.message);
            }
        };

        // A driver-owned language service can rate a statement above the
        // shared heuristic. The rules are checked again at that rating, with
        // a fresh environment decision for it: a classifier that raises a
        // `Write` to `Destructive` must meet the destructive rules, not the
        // ones the lower rating passed.
        let raised = connection
            .language_service()
            .classify_execution(&request.sql)
            .filter(|raised| classification_rank(*raised) > classification_rank(classification));
        let (classification, environment_text) = match raised {
            Some(raised) => {
                let environment = self
                    .state
                    .environment_decision(&profile.id.to_string(), raised)
                    .await;
                let environment_text = environment_decision_text(&environment);
                if let Some(reply) = self
                    .statement_refusal(uid, id, &profile, raised, &environment)
                    .await
                {
                    return reply;
                }
                (raised, environment_text)
            }
            None => (classification, environment_text),
        };

        let is_mutation = classification_rank(classification)
            > classification_rank(ExecutionClassification::Read);
        let mut query = QueryRequest::from(request);
        query.confirmed_ceiling = Some(classification);
        query.read_only = if is_mutation {
            ReadOnlyEnforcement::None
        } else {
            // A statement the rules let run as a read runs where every write
            // is refused before it reaches storage; a driver that cannot
            // enforce that says so instead of running it unguarded.
            ReadOnlyEnforcement::Required
        };
        if query.limit.is_none_or(|limit| limit > MAX_RETURNED_ROWS) {
            query.limit = Some(MAX_RETURNED_ROWS);
        }

        let outcome = tokio::task::spawn_blocking(move || {
            connection
                .execute(&query)
                .map_err(|error| error.to_string())
        })
        .await
        .map_err(|error| error.to_string())
        .flatten();

        match outcome {
            Ok(result) => {
                let results = dbflux_ipc::driver_protocol::QueryResultSetsDto::from(&result);
                self.record_statement(
                    uid,
                    &profile,
                    audit::StatementOutcome {
                        classification: &format!("{classification:?}"),
                        environment: environment_text,
                        outcome: EventOutcome::Success,
                        error_code: None,
                        error_message: None,
                    },
                )
                .await;
                OperatorResponse {
                    id,
                    reply: OperatorReply::StatementExecuted {
                        results,
                        classification: format!("{classification:?}"),
                        environment: environment_text.to_string(),
                    },
                }
            }
            Err(message) => {
                self.record_statement(
                    uid,
                    &profile,
                    audit::StatementOutcome {
                        classification: &format!("{classification:?}"),
                        environment: environment_text,
                        outcome: EventOutcome::Failure,
                        error_code: Some(error_code::EXECUTION_FAILED),
                        // The driver's failure text can quote the statement it
                        // failed on — the token a syntax error names, the value
                        // a cast refused. The operator gets it in the reply;
                        // the audit row never does.
                        error_message: Some(
                            "the statement failed; the driver's message was sent to the \
                             operator, not the audit trail",
                        ),
                    },
                )
                .await;
                OperatorResponse::error(id, error_code::EXECUTION_FAILED, message)
            }
        }
    }

    /// The profile's rules for one classification, as a refusal reply with its
    /// audit row already written. `None` means the statement may run. Used at
    /// the initial rating and again at a driver's raised one, so both pass
    /// through the same policy and accounting (S5).
    async fn statement_refusal(
        &self,
        uid: u32,
        id: u64,
        profile: &ConnectionProfile,
        classification: ExecutionClassification,
        environment: &EnvironmentDecision,
    ) -> Option<OperatorResponse> {
        let (code, message) = self
            .check_profile_rules(profile, classification, environment)
            .await
            .err()?;
        self.record_statement(
            uid,
            profile,
            audit::StatementOutcome {
                classification: &format!("{classification:?}"),
                environment: environment_decision_text(environment),
                outcome: EventOutcome::Failure,
                error_code: Some(code),
                error_message: Some(&message),
            },
        )
        .await;
        Some(OperatorResponse::error(id, code, message))
    }

    async fn record_statement(
        &self,
        uid: u32,
        profile: &ConnectionProfile,
        outcome: audit::StatementOutcome<'_>,
    ) {
        audit::write(
            &self.state,
            audit::statement_event(uid, profile, outcome),
            "unable to record the operator statement",
        )
        .await;
    }

    /// The profile's rules for one classification: read-only and environment
    /// (S5). `Err` carries the code and a message naming the rule.
    async fn check_profile_rules(
        &self,
        profile: &ConnectionProfile,
        classification: ExecutionClassification,
        environment: &EnvironmentDecision,
    ) -> Result<(), (&'static str, String)> {
        let is_mutation = classification_rank(classification)
            > classification_rank(ExecutionClassification::Read);
        if !is_mutation {
            return Ok(());
        }

        if self
            .state
            .is_read_only_connection(&profile.id.to_string())
            .await
        {
            return Err((
                error_code::READ_ONLY,
                format!(
                    "profile '{}' is read-only; the channel refuses its mutations",
                    profile.name
                ),
            ));
        }

        match environment {
            EnvironmentDecision::Refuse(EnvironmentRefusal::ReadOnly) => Err((
                error_code::ENVIRONMENT_REFUSED,
                "the profile's environment rules refuse mutations (a read-only environment)"
                    .to_string(),
            )),
            EnvironmentDecision::Refuse(EnvironmentRefusal::DestructiveBlocked) => Err((
                error_code::ENVIRONMENT_REFUSED,
                "the profile's environment rules block destructive statements".to_string(),
            )),
            _ => Ok(()),
        }
    }

    fn query_language_of(&self, profile: &ConnectionProfile) -> dbflux_core::QueryLanguage {
        self.state
            .driver_registry
            .get(&profile.driver_id())
            .map(|driver| driver.metadata().query_language.clone())
            // A profile whose driver is missing fails to connect with the
            // available-driver list; until then its statements classify as
            // the shared SQL heuristic, which no relational driver is worse
            // than.
            .unwrap_or(dbflux_core::QueryLanguage::Sql)
    }

    // -----------------------------------------------------------------------
    // Copy, approvals, audit, unlock
    // -----------------------------------------------------------------------

    async fn copy_profile(
        &self,
        uid: u32,
        profile_json: serde_json::Value,
        secrets: Vec<OperatorSecret>,
        bastion_host_key: Option<String>,
    ) -> Result<String, ChannelError> {
        let profile: ConnectionProfile = serde_json::from_value(profile_json).map_err(|error| {
            ChannelError::new(
                error_code::INVALID_PROFILE,
                format!("the copied profile is not a connection profile: {error}"),
            )
        })?;
        let source_id = profile.id.to_string();

        let normalized =
            match normalize_copied_profile(profile, secrets, bastion_host_key.as_deref()) {
                Ok(normalized) => normalized,
                Err(reason) => {
                    audit::write(
                        &self.state,
                        audit::copy_refused_event(
                            uid,
                            &source_id,
                            error_code::FORBIDDEN_REFERENCE,
                            &reason,
                        ),
                        "unable to record the refused copy",
                    )
                    .await;
                    return Err(ChannelError::new(error_code::FORBIDDEN_REFERENCE, reason));
                }
            };

        // The whole batch is validated before anything is written: an entry
        // the store cannot take refuses the copy with nothing published
        // under an id the caller never receives, and a retry's fresh id never
        // has to clean up after this attempt.
        for entry in &normalized.store_entries {
            if entry.value.expose().len() > crate::store::MAX_SECRET_BYTES {
                let reason = format!(
                    "the copied secret '{}' is {} bytes long, more than the {} the store \
                     accepts",
                    entry.name,
                    entry.value.expose().len(),
                    crate::store::MAX_SECRET_BYTES
                );
                audit::write(
                    &self.state,
                    audit::copy_refused_event(
                        uid,
                        &source_id,
                        error_code::INVALID_PROFILE,
                        &reason,
                    ),
                    "unable to record the refused copy",
                )
                .await;
                return Err(ChannelError::new(error_code::INVALID_PROFILE, reason));
            }
        }

        // The store must be unlocked before anything is written, so a locked
        // daemon refuses the copy without touching the profile database.
        match self.store.status() {
            StoreStatus::Unlocked => {}
            StoreStatus::MissingFile => {
                return Err(ChannelError::new(
                    error_code::STORE_NOT_INITIALIZED,
                    "no secret store exists on this daemon; run dbflux-server store init first",
                ));
            }
            StoreStatus::Locked => {
                return Err(ChannelError::new(
                    error_code::SECRETS_LOCKED,
                    "secrets_locked: the encrypted secret store is locked; unlock it before \
                     copying profiles",
                ));
            }
        }

        let name = normalized.profile.name.clone();
        let new_id = normalized.profile.id;
        let rollback_id = new_id.to_string();
        let entry_count = normalized.store_entries.len();
        // The values move into `SecretString`s, which zeroize on drop; the
        // blocking task below writes them into the store.
        let entries: Vec<(String, SecretString)> = normalized
            .store_entries
            .iter()
            .map(|entry| (entry.name.clone(), SecretString::from(entry.value.expose())))
            .collect();

        let store = self.store.clone();
        let profile = normalized.profile.clone();
        let db_path = self.state.profile_store_path.clone();
        let published = tokio::task::spawn_blocking(move || {
            // One publication for the whole batch, under one lock and one
            // reload: a batch that fails partway writes nothing.
            let batch: Vec<(&str, &SecretString)> = entries
                .iter()
                .map(|(name, value)| (name.as_str(), value))
                .collect();
            store
                .set_batch(&profile.id.to_string(), &batch)
                .map_err(|error| error.to_string())?;
            let db_path = db_path
                .as_deref()
                .ok_or_else(|| "no profile store path on this daemon state".to_string())?;
            dbflux_app::config_loader::save_profile_at(db_path, &profile)
                .map_err(|error| error.to_string())
        })
        .await
        .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?;

        if let Err(message) = published {
            // The profile save failed after the batch was published: the
            // entries exist under an id no profile names. A copy is always a
            // fresh id, so removing that id's entries is the exact rollback.
            let store = self.store.clone();
            let rollback_target = rollback_id.clone();
            let rolled_back = tokio::task::spawn_blocking(move || {
                store
                    .remove_profile(&rollback_target)
                    .map_err(|error| error.to_string())
            })
            .await;
            match rolled_back {
                Ok(Ok(())) => {}
                failure => log::warn!(
                    "the refused copy for {source_id} left entries under {rollback_id} that \n                     could not be removed: {failure:?}"
                ),
            }
            return Err(ChannelError::new(error_code::INTERNAL, message));
        }

        self.state
            .profile_manager
            .write()
            .await
            .add(normalized.profile);

        audit::write(
            &self.state,
            audit::copy_event(uid, &source_id, &new_id.to_string(), &name, entry_count),
            "unable to record the operator copy",
        )
        .await;

        Ok(new_id.to_string())
    }

    async fn list_pending_approvals(&self) -> Result<Vec<PendingApprovalSummary>, ChannelError> {
        let runtime = self.state.runtime.read().await;
        let pending = runtime
            .approval_service()
            .list_pending()
            .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?;
        Ok(pending
            .iter()
            .map(|entry| PendingApprovalSummary {
                pending_id: entry.id.to_string(),
                actor_id: entry.plan.actor_id.clone(),
                connection_id: entry.plan.connection_id.clone(),
                tool_id: entry.plan.tool_id.clone(),
                classification: format!("{:?}", entry.plan.classification),
                status: format!("{:?}", entry.status).to_lowercase(),
                created_at_epoch_ms: entry.created_at,
            })
            .collect())
    }

    /// Approves or rejects one pending execution through the runtime, which
    /// writes the decision's own audit row naming the operator as the
    /// approver (C11). The decision is its own fact: a rejection without a
    /// reason is a rejection, never an approval with no comment.
    async fn decide_execution(
        &self,
        uid: u32,
        pending_id: &str,
        decision: PendingDecision,
    ) -> Result<String, ChannelError> {
        let approver = operator_actor(uid);
        let mut runtime = self.state.runtime.write().await;
        let outcome = match decision {
            PendingDecision::Approve => runtime
                .approve_pending_execution_with_origin_mut(
                    pending_id,
                    &approver,
                    EventOrigin::local(),
                )
                .map_err(|error| governance_error(pending_id, error))?,
            PendingDecision::Reject { reason } => runtime
                .reject_pending_execution_with_origin_mut(
                    pending_id,
                    &approver,
                    reason.as_deref(),
                    EventOrigin::local(),
                )
                .map_err(|error| governance_error(pending_id, error))?,
        };
        Ok(outcome.status)
    }

    async fn read_audit(&self, limit: u32) -> Result<Vec<AuditEventSummary>, ChannelError> {
        let limit = limit.clamp(1, MAX_AUDIT_EVENTS) as usize;
        let runtime = self.state.runtime.read().await;
        let filter = AuditQueryFilter {
            limit: Some(limit),
            ..AuditQueryFilter::default()
        };
        let events = runtime
            .audit_service()
            .query_extended(&filter)
            .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?;
        let mut summaries: Vec<AuditEventSummary> = events
            .iter()
            .map(|event| AuditEventSummary {
                created_at_epoch_ms: event.created_at_epoch_ms,
                level: event.level.clone(),
                category: event.category.clone(),
                action: event.action.clone(),
                actor_id: Some(event.actor_id.clone()),
                outcome: event.outcome.clone(),
                summary: event.summary.clone(),
                error_code: event.error_code.clone(),
                object_type: event.object_type.clone(),
                object_id: event.object_id.clone(),
                correlation_id: event.correlation_id.clone(),
            })
            .collect();
        summaries.sort_by_key(|event| std::cmp::Reverse(event.created_at_epoch_ms));
        summaries.truncate(limit);
        Ok(summaries)
    }

    /// Unlocks the encrypted secret store with the operator's passphrase
    /// (C9'). A wrong passphrase is refused and counted; the count is what the
    /// audit row and the response carry.
    async fn unlock_store(&self, uid: u32, passphrase: SecretValue) -> Result<(), ChannelError> {
        // One unlock at a time: the status check, the unlock and the
        // accounting below are one transition, and a concurrent attempt
        // recording against a stale `Locked` would recreate a cleared
        // failure count or refuse a store that just became usable.
        let _gate = self.unlock_gate.lock().await;
        match self.store.status() {
            StoreStatus::MissingFile => {
                return Err(ChannelError::new(
                    error_code::STORE_NOT_INITIALIZED,
                    "no secret store exists on this daemon; run dbflux-server store init first",
                ));
            }
            StoreStatus::Unlocked => return Ok(()),
            StoreStatus::Locked => {}
        }

        let store = self.store.clone();
        let bytes = passphrase.expose().as_bytes().to_vec();
        let result = tokio::task::spawn_blocking(move || store.unlock(&Passphrase::new(bytes)))
            .await
            .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?;

        match result {
            Ok(()) => {
                lock_or_recover(&self.unlock_failures).remove(&uid);
                audit::write(
                    &self.state,
                    audit::unlock_event(uid, self.store.path()),
                    "unable to record the operator unlock",
                )
                .await;
                Ok(())
            }
            Err(crate::store::StoreError::WrongPassphrase) => {
                let count = {
                    let mut failures = lock_or_recover(&self.unlock_failures);
                    let count = failures.entry(uid).or_insert(0);
                    *count += 1;
                    *count
                };
                audit::write(
                    &self.state,
                    audit::unlock_refused_event(uid, self.store.path(), count),
                    "unable to record the refused operator unlock",
                )
                .await;
                Err(ChannelError::new(
                    error_code::WRONG_PASSPHRASE,
                    format!(
                        "the passphrase is wrong (refusal {count} in a row); the store stays \
                         locked"
                    ),
                ))
            }
            Err(error) => Err(ChannelError::new(error_code::INTERNAL, error.to_string())),
        }
    }

    // -----------------------------------------------------------------------
    // Refusals
    // -----------------------------------------------------------------------

    async fn record_refusal(&self, peer_uid: u32, reason: &'static str, listener: &DaemonListener) {
        let decision =
            lock_or_recover(&self.refusals).decide(peer_uid, reason, std::time::Instant::now());
        let socket_path = listener.socket_path();
        match decision {
            RefusalRecord::Suppressed => {}
            RefusalRecord::Row => {
                self.write_peer_refusal(peer_uid, socket_path, reason).await;
            }
            RefusalRecord::RowAndSuppressed(closed) => {
                audit::write(
                    &self.state,
                    audit::suppressed_refusal_event(peer_uid, socket_path, reason, &closed),
                    "unable to record the suppressed operator refusals",
                )
                .await;
                self.write_peer_refusal(peer_uid, socket_path, reason).await;
            }
        }
    }

    async fn write_peer_refusal(
        &self,
        peer_uid: u32,
        socket_path: &std::path::Path,
        reason: &'static str,
    ) {
        audit::write(
            &self.state,
            audit::peer_refusal_event(
                peer_uid,
                socket_path,
                reason,
                format!(
                    "Refused an operator connection from uid {peer_uid} on {}",
                    socket_path.display()
                ),
            ),
            "unable to record the refused operator connection",
        )
        .await;
    }

    /// Writes the suppressed refusal counts the allowance is still holding,
    /// for the flush the daemon runs when it stops.
    pub async fn flush_refusals(&self, socket_path: &std::path::Path) {
        let pending = lock_or_recover(&self.refusals).flush();
        for suppressed in pending {
            audit::write(
                &self.state,
                audit::suppressed_refusal_event(
                    suppressed.uid,
                    socket_path,
                    suppressed.reason,
                    &suppressed.closed,
                ),
                "unable to record the suppressed operator refusals",
            )
            .await;
        }
    }

    /// Stops every operator connection task, bounded.
    ///
    /// The driver's own cancel is sent first for every live statement —
    /// aborting a task wrapper cannot stop a blocking driver call — and what
    /// could not be stopped is named in the report, because a detached driver
    /// call outliving the teardown is a fact an operator must be able to see.
    pub async fn stop_connections(&self, timeout: Duration) -> Vec<String> {
        let mut reports = self.cancel_in_flight_statements(None).await;
        reports.extend(self.connections.stop_all(timeout).await);
        reports
    }

    /// Sends every live statement's driver cancel, best effort, and names the
    /// work that could not be reached. `connection` scopes the sweep to one
    /// protocol connection's sessions; `None` is the whole daemon.
    async fn cancel_in_flight_statements(&self, connection: Option<u64>) -> Vec<String> {
        let sessions: Vec<(String, Arc<OperatorSession>)> = lock_or_recover(&self.sessions)
            .iter()
            .filter(|(_, session)| {
                connection.is_none_or(|owner| session.owner == owner) && session.in_flight() > 0
            })
            .map(|(id, session)| (id.clone(), Arc::clone(session)))
            .collect();

        let mut reports = Vec::new();
        for (session_id, session) in sessions {
            let statement_count = session.in_flight();
            let report = match session.connection.try_lock() {
                Ok(slot) => match slot.as_ref() {
                    Some(connection) => {
                        let connection = Arc::clone(connection);
                        match tokio::task::spawn_blocking(move || {
                            connection.cancel_active().map_err(Box::new)
                        })
                        .await
                        {
                            Ok(Ok(())) => None,
                            Ok(Err(error)) => Some(format!(
                                "operator session {session_id}: the driver could not cancel \
                                 its {statement_count} statement(s): {error}"
                            )),
                            Err(error) => Some(format!(
                                "operator session {session_id}: the cancel did not finish: \
                                 {error}"
                            )),
                        }
                    }
                    // A statement is between starting and connected: nothing
                    // is dispatched yet, and aborting its task leaves the
                    // blocking call detached.
                    None => Some(format!(
                        "operator session {session_id} still had {statement_count} statement(s) \
                         opening their connection; they were aborted and their driver calls \
                         detached"
                    )),
                },
                // A statement holds the slot while it opens the connection.
                Err(_) => Some(format!(
                    "operator session {session_id} still had {statement_count} statement(s) \
                     connecting; they were aborted and their driver calls detached"
                )),
            };
            if let Some(report) = report {
                reports.push(report);
            }
        }
        reports
    }
}

/// The tasks serving operator connections, mirroring the agent side's
/// registry: handles of ended connections are dropped when the next one is
/// remembered.
#[derive(Default)]
struct ConnectionTasks {
    handles: StdMutex<Vec<JoinHandle<()>>>,
}

impl ConnectionTasks {
    fn remember(&self, handle: JoinHandle<()>) {
        let mut handles = lock_or_recover(&self.handles);
        handles.retain(|existing| !existing.is_finished());
        handles.push(handle);
    }

    /// Aborts every connection task, then waits for each one, bounded.
    async fn stop_all(&self, timeout: Duration) -> Vec<String> {
        let handles: Vec<JoinHandle<()>> = {
            let mut handles = lock_or_recover(&self.handles);
            std::mem::take(&mut *handles)
        };
        for handle in &handles {
            handle.abort();
        }
        let deadline = std::time::Instant::now() + timeout;
        let mut errors = Vec::new();
        for (index, handle) in handles.into_iter().enumerate() {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            match tokio::time::timeout(remaining, handle).await {
                Ok(Ok(())) => {}
                Ok(Err(join_error)) if join_error.is_cancelled() => {}
                Ok(Err(join_error)) => errors.push(format!(
                    "operator connection {index} failed while it was being stopped: {join_error}"
                )),
                Err(_) => errors.push(format!(
                    "operator connection {index} did not stop within {}ms",
                    timeout.as_millis()
                )),
            }
        }
        errors
    }
}

/// The statement tasks of one connection, so a cancel can be read while a
/// statement runs and everything stops when the connection ends. The same
/// registry holds the connection's admission count: a connection may keep at
/// most [`MAX_OUTSTANDING_STATEMENTS`] statements in flight, and the count is
/// released when a statement ends — including when its task is aborted.
#[derive(Default)]
struct StatementTasks {
    handles: StdMutex<Vec<JoinHandle<()>>>,
    in_flight: Arc<std::sync::atomic::AtomicUsize>,
}

/// One in-flight statement's admission slot. Released on drop — including
/// when the statement's task is aborted — so a refused connection's count
/// cannot leak and starve the connection of its allowance.
struct StatementAdmission {
    in_flight: Arc<std::sync::atomic::AtomicUsize>,
}

impl Drop for StatementAdmission {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}

impl StatementTasks {
    /// One admission slot, or `None` at the cap.
    fn try_admit(&self) -> Option<StatementAdmission> {
        let mut current = self.in_flight.load(Ordering::Relaxed);
        loop {
            if current >= MAX_OUTSTANDING_STATEMENTS {
                return None;
            }
            match self.in_flight.compare_exchange_weak(
                current,
                current + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    return Some(StatementAdmission {
                        in_flight: Arc::clone(&self.in_flight),
                    });
                }
                Err(observed) => current = observed,
            }
        }
    }

    fn remember(&self, handle: JoinHandle<()>) {
        let mut handles = lock_or_recover(&self.handles);
        handles.retain(|existing| !existing.is_finished());
        handles.push(handle);
    }

    async fn stop_all(&self) {
        let handles: Vec<JoinHandle<()>> = {
            let mut handles = lock_or_recover(&self.handles);
            std::mem::take(&mut *handles)
        };
        for handle in handles {
            handle.abort();
        }
    }
}

/// Writes one response. `false` means the write failed and the connection
/// must stop dispatching: a peer that cannot take replies cannot match them
/// to its requests either, so later state-changing requests must not run.
async fn send(writer: &SharedWriter, response: OperatorResponse) -> bool {
    let mut guard = writer.lock().await;
    match transport::write_frame(&mut *guard, &response).await {
        Ok(()) => true,
        Err(error) => {
            log::info!("the operator connection no longer takes responses: {error}");
            false
        }
    }
}

async fn close_session_connection(session: Arc<OperatorSession>) {
    // A statement still holding the slot keeps the connection: its drop is
    // what closes it, and waiting on the lock here would hold the teardown
    // hostage to the same blocking driver call the statement is parked on.
    let Ok(mut slot) = session.connection.try_lock() else {
        log::info!(
            "an operator session's statement is still running; its connection closes \
             when the statement ends"
        );
        return;
    };
    if let Some(mut connection) = slot.take() {
        if let Some(connection) = Arc::get_mut(&mut connection) {
            if let Err(error) = connection.close() {
                log::warn!("an operator session's connection did not close: {error}");
            }
        } else {
            // A statement still holds a clone; its drop is what closes the
            // connection when the statement ends, and the daemon's own
            // shutdown aborts those tasks first.
            log::info!(
                "an operator session's statement is still running; its connection closes \
                 when the statement ends"
            );
        }
    }
}

/// Connects one remote profile for an operator session: the daemon's own
/// resolution path, which is the store and nothing else.
async fn connect_profile(
    state: &ServerState,
    store: &SecretStoreHandle,
    profile: &ConnectionProfile,
) -> Result<Arc<dyn Connection>, ChannelError> {
    let driver = state.driver_registry.get(&profile.driver_id()).cloned();
    let Some(driver) = driver else {
        let available: Vec<String> = state.driver_registry.keys().cloned().collect();
        return Err(ChannelError::new(
            error_code::DRIVER_UNAVAILABLE,
            format!(
                "the driver '{}' is not available on this daemon; available drivers: {}",
                profile.driver_id(),
                available.join(", ")
            ),
        ));
    };

    // The profile's value refs resolve through the same registry the MCP
    // layer uses, which on this daemon holds the encrypted store (C5).
    let (resolved, password) = if profile.value_refs.is_empty() {
        (profile.clone(), None)
    } else {
        let mut resolver =
            CompositeValueResolver::new(Arc::new(ValueCache::new(Duration::from_secs(300))));
        for provider in state.secret_provider_registry.values() {
            resolver.register_secret_provider(Arc::clone(provider));
        }
        let context = ResolveContext {
            credentials: None,
            auth_session: None,
            profile_name: &profile.name,
        };
        match resolve_profile_values(profile, &resolver, &context).await {
            Ok(resolved) => resolved,
            Err(error) => {
                // The lock's refusal is the marker the store's normalization
                // writes at the start of its message; the resolution
                // pipeline wraps that message with its own layers, which
                // [`secrets_locked_refusal`] peels — so the classification
                // follows the structured marker, not a substring anywhere
                // in the text.
                let code = if secrets_locked_refusal(&error.source) {
                    error_code::SECRETS_LOCKED
                } else {
                    error_code::INTERNAL
                };
                return Err(ChannelError::new(
                    code,
                    format!("cannot resolve the profile's values: {error}"),
                ));
            }
        }
    };

    // An inline SSH tunnel that authenticates with a password keeps that
    // password in the store, bound to this profile. For such a tunnel a
    // locked store refuses here, before the dial, with the unlock guidance;
    // a missing entry is a profile that keeps no stored credential, which
    // the driver judges for itself. Any other tunnel's stored secret is
    // optional — a key's passphrase — and its absence is not the lock's
    // business.
    let tunnel_needs_stored_password = profile
        .config
        .ssh_tunnel()
        .is_some_and(|tunnel| matches!(tunnel.auth_method, dbflux_core::SshAuthMethod::Password));
    let ssh_secret = if tunnel_needs_stored_password {
        match store.get(&profile.id.to_string(), SSH_SECRET_ENTRY) {
            Ok(secret) => Some(secret),
            Err(StoreError::NotFound { .. }) => None,
            Err(error) => {
                return Err(match crate::store::secrets_locked_message(&error) {
                    Some(refusal) => ChannelError::new(error_code::SECRETS_LOCKED, refusal),
                    None => ChannelError::new(
                        error_code::INTERNAL,
                        format!("cannot read the tunnel's stored credential: {error}"),
                    ),
                });
            }
        }
    } else {
        store.get(&profile.id.to_string(), SSH_SECRET_ENTRY).ok()
    };

    let connect = tokio::task::spawn_blocking(move || {
        driver
            .connect_with_secrets(&resolved, password.as_ref(), ssh_secret.as_ref())
            .map_err(Box::new)
    })
    .await
    .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?
    .map_err(|error| ChannelError::new(error_code::CONNECT_FAILED, error.to_string()))?;

    Ok(Arc::from(connect))
}

/// Whether a value-resolution failure is the store's lock refusal. The
/// store's normalization writes `secrets_locked:` at the start of its own
/// message; the resolution pipeline wraps that message with one layer per
/// stage, each peeled here. An entry or field named `secrets_locked` cannot
/// fake the classification: its name appears inside the wrappers' quotes,
/// never at a peeled message's start.
fn secrets_locked_refusal(error: &dbflux_core::DbError) -> bool {
    let dbflux_core::DbError::ValueResolutionFailed(inner) = error else {
        return false;
    };
    let mut message = inner.as_str();
    loop {
        if message.starts_with("secrets_locked:") {
            return true;
        }
        if let Some(rest) = message.strip_prefix("Value resolution failed: ") {
            message = rest;
            continue;
        }
        if let Some(rest) = message.strip_prefix("Failed to resolve field '")
            && let Some((_, rest)) = rest.split_once("': ")
        {
            message = rest;
            continue;
        }
        return false;
    }
}

fn secret_source_of(profile: &ConnectionProfile) -> String {
    // One label over a whole profile must not depend on which entry a
    // HashMap happens to yield first: the families are collected, and more
    // than one is `mixed`. Literals are not secret sources, so a profile of
    // literals and nothing else is `literal`, and a literal never turns a
    // store-backed profile into a mixed one.
    let mut families = [false; 4];
    let mut saw_a_ref = false;
    for value_ref in profile.value_refs.values() {
        saw_a_ref = true;
        match value_ref {
            ValueRef::Secret { provider, .. } if provider == STORE_PROVIDER_ID => {
                families[0] = true;
            }
            ValueRef::Secret { .. } => families[1] = true,
            ValueRef::File { .. } => families[2] = true,
            ValueRef::Env { .. } | ValueRef::Dotenv { .. } => families[3] = true,
            _ => {}
        }
    }
    if !saw_a_ref {
        return "none".to_string();
    }
    let named = families.iter().filter(|seen| **seen).count();
    match (named, families) {
        (0, _) => "literal".to_string(),
        (1, [true, ..]) => "store".to_string(),
        (1, [_, true, ..]) => "provider".to_string(),
        (1, [_, _, true, _]) => "credentials".to_string(),
        (1, [.., true]) => "forbidden".to_string(),
        _ => "mixed".to_string(),
    }
}

fn environment_decision_text(decision: &EnvironmentDecision) -> &'static str {
    match decision {
        EnvironmentDecision::Allow => "allow",
        EnvironmentDecision::Warn => "warn",
        EnvironmentDecision::ConfirmTyped => "confirm_typed",
        EnvironmentDecision::RequireApproval => "require_approval",
        EnvironmentDecision::Refuse(_) => "refuse",
    }
}

/// The ranking of a classification: metadata and reads are not mutations,
/// everything above is.
fn classification_rank(classification: ExecutionClassification) -> u8 {
    use ExecutionClassification::*;
    match classification {
        Metadata => 0,
        Read => 1,
        Write => 2,
        Destructive => 3,
        AdminSafe => 4,
        Admin => 5,
        AdminDestructive => 6,
    }
}

fn governance_error(pending_id: &str, error: impl std::fmt::Display) -> ChannelError {
    let message = error.to_string();
    if message.contains("not found") {
        ChannelError::new(
            error_code::PENDING_NOT_FOUND,
            format!("no pending execution {pending_id}"),
        )
    } else {
        ChannelError::new(error_code::APPROVAL_FAILED, message)
    }
}

fn session_nonce() -> Option<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).ok()?;
    Some(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

fn fresh_connection_id() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

fn lock_or_recover<T>(lock: &StdMutex<T>) -> std::sync::MutexGuard<'_, T> {
    match lock.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}
