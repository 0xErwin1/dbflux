//! The daemon's agent socket: MCP served to peers the kernel identified (C2', C3, C11).
//!
//! Daemon mode is one long-lived process that owns its `dbflux.db` and serves
//! agents over a filesystem socket. Two things therefore live here instead of in
//! the stdio entry point:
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

mod idle;
mod limits;

use std::path::Path;
use std::time::Duration;

use dbflux_core::observability::EventOrigin;
use dbflux_core::observability::actions;
use dbflux_core::observability::types::{EventCategory, EventOutcome, EventRecord, EventSeverity};
use rmcp::ServiceExt;

use dbflux_ipc::daemon_socket::{
    AcceptOutcome, DaemonListener, DaemonSocketError, PeerPolicy, PeerRefusal, UidIdentityMap,
};
use tokio::net::UnixStream;

use crate::server::DbFluxServer;
use crate::state::ServerState;

pub use idle::IdleTimeout;
pub use limits::ConnectionBudget;

/// The caps and timeouts the daemon applies to agent connections (C11).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonLimits {
    max_connections_per_uid: usize,
    idle_timeout: Duration,
}

impl DaemonLimits {
    /// `max_connections_per_uid` is a small cap: one agent user opens the
    /// connections its client needs, not an unbounded fan-out.
    pub fn new(max_connections_per_uid: usize, idle_timeout: Duration) -> Self {
        Self {
            max_connections_per_uid,
            idle_timeout,
        }
    }

    pub fn max_connections_per_uid(&self) -> usize {
        self.max_connections_per_uid
    }

    pub fn idle_timeout(&self) -> Duration {
        self.idle_timeout
    }
}

/// Serves the MCP server to authorized peers over the agent socket.
///
/// The `state` is the daemon's shared state: it opened `dbflux.db` once and every
/// connection is a view of it with a different client id, so governance and the
/// audit trail are the daemon's own.
#[derive(Clone)]
pub struct DaemonServer {
    state: ServerState,
    limits: DaemonLimits,
    budget: ConnectionBudget,
}

impl DaemonServer {
    pub fn new(state: ServerState, limits: DaemonLimits) -> Self {
        let budget = ConnectionBudget::new(limits.max_connections_per_uid());
        Self {
            state,
            limits,
            budget,
        }
    }

    /// Serves one authorized peer over `stream`.
    ///
    /// `client_id` is the id its kernel-attested uid was mapped to; the caller
    /// has no other source for it. The connection ends when the peer closes it,
    /// when it stays idle for [`DaemonLimits::idle_timeout`], or when the MCP
    /// session fails.
    pub async fn serve_peer(&self, stream: UnixStream, client_id: &str) -> Result<(), String> {
        let state = self.state.for_client(client_id);
        let server = DbFluxServer::new(state);

        let (read, write) = tokio::io::split(stream);
        let idle = self.limits.idle_timeout();
        let transport = (IdleTimeout::new(read, idle), IdleTimeout::new(write, idle));

        let service = server
            .serve(transport)
            .await
            .map_err(|error| format!("cannot start the MCP session for '{client_id}': {error}"))?;
        service
            .waiting()
            .await
            .map_err(|error| format!("the MCP session for '{client_id}' failed: {error}"))?;

        // What the agent opened stays in the daemon's shared connection cache:
        // another agent may be using the same profile, so one peer leaving must
        // not close it.
        Ok(())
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
        loop {
            match listener.accept_authorized(policy).await? {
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
                            log::error!("authorized peer uid {uid} has no client id: {error}");
                            continue;
                        }
                    };

                    let Some(slot) = self.budget.acquire(uid) else {
                        log::warn!(
                            "uid {uid} is at the per-uid cap of {} connections; refusing",
                            self.limits.max_connections_per_uid()
                        );
                        self.record_capped(peer.uid(), listener.socket_path()).await;
                        // `peer` is dropped here: the stream is closed unwritten.
                        continue;
                    };

                    let connection = self.clone();
                    let socket_path = listener.socket_path().to_path_buf();
                    // The loop must not wait for one long-lived agent, so the
                    // connection runs in its own task. The slot it holds keeps the
                    // uid at its cap until that task ends.
                    tokio::spawn(async move {
                        let _slot = slot;
                        if let Err(error) =
                            connection.serve_peer(peer.into_stream(), &client_id).await
                        {
                            log::info!(
                                "agent connection '{client_id}' on {} ended: {error}",
                                socket_path.display()
                            );
                        }
                    });
                }
            }
        }
    }

    /// Records a refused peer, which is exactly what a uid allowlist rejects.
    async fn record_refusal(&self, refusal: &PeerRefusal) {
        self.record_peer_event(
            refusal.peer_uid(),
            refusal.socket_path(),
            "peer_not_authorized",
            format!(
                "Refused an agent connection from uid {} on {}",
                refusal.peer_uid(),
                refusal.socket_path().display()
            ),
            "daemon_peer_not_authorized",
        )
        .await;
    }

    /// Records a peer that was allowed but arrived above its per-uid cap (C11).
    async fn record_capped(&self, peer_uid: u32, socket_path: &Path) {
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
        let audit_service = {
            let runtime = self.state.runtime.read().await;
            runtime.audit_service().clone()
        };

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
        .with_error(error_code, "the agent connection was refused");

        if let Err(error) = audit_service.record(event) {
            log::warn!("unable to record the refused agent connection: {error}");
        }
    }
}
