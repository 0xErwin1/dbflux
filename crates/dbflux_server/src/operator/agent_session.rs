//! `agent_session`: turning an operator connection into an MCP stream.
//!
//! The operator names a trusted client; the machine's existing agent engine
//! serves the stream as that client, under its strict rules. Everything about
//! the link is checked before the switch, and once the reply is written no
//! later frame is read as an operator request.

use dbflux_core::observability::types::EventOutcome;
use dbflux_ipc::daemon_socket::error_code;
use dbflux_ipc::daemon_socket::{ALL_CAPABILITIES, OperatorCapability, UidIdentityMap};
use dbflux_mcp::McpGovernanceService;
use dbflux_mcp_server::daemon::ConnectionSlot;

use super::tasks::StatementTasks;
use super::{ChannelError, ConnectionIdentity, OperatorServer, audit, lock_or_recover};

/// The longest `agent_session` client name accepted, in characters. Existing
/// identity-map names are not affected; this bounds only the name a peer sends
/// on the switch, so neither the log nor an audit row carries an unbounded one.
pub(super) const MAX_AGENT_CLIENT_CHARS: usize = 64;

impl OperatorServer {
    /// The capabilities this daemon advertises in its hello. `agent_session`
    /// is offered only when the agent engine is present.
    pub(super) fn advertised_capabilities(&self) -> Vec<OperatorCapability> {
        ALL_CAPABILITIES
            .into_iter()
            .filter(|capability| {
                *capability != OperatorCapability::AgentSession || self.agent_sessions.is_some()
            })
            .collect()
    }

    /// Checks `client` and admits one agent stream for `identity`.
    pub(super) async fn begin_agent_session(
        &self,
        identity: ConnectionIdentity,
        client: &str,
        statements: &StatementTasks,
    ) -> Result<ConnectionSlot, (ChannelError, bool)> {
        if self.agent_sessions.is_none() {
            self.record_agent_session_refusal(
                identity,
                client,
                error_code::NOT_SUPPORTED,
                "no_agent_engine",
            )
            .await;
            return Err((
                ChannelError::new(
                    error_code::NOT_SUPPORTED,
                    "this daemon has no agent engine to serve an agent session",
                ),
                false,
            ));
        }
        if let Err((failure, close)) = validate_client_name(client) {
            self.record_agent_session_refusal(identity, client, failure.code, "invalid_client")
                .await;
            return Err((failure, close));
        }
        if !self.is_trusted_client(client).await {
            self.record_agent_session_refusal(
                identity,
                client,
                error_code::UNTRUSTED_CLIENT,
                "untrusted_client",
            )
            .await;
            return Err((
                ChannelError::new(
                    error_code::UNTRUSTED_CLIENT,
                    format!(
                        "'{}' is not a trusted client of this machine",
                        super::dispatch::sanitize_for_log(client)
                    ),
                ),
                true,
            ));
        }
        if self.connection_has_open_work(identity.connection_id, statements) {
            self.record_agent_session_refusal(
                identity,
                client,
                error_code::INVALID_REQUEST,
                "busy",
            )
            .await;
            return Err((
                ChannelError::new(
                    error_code::INVALID_REQUEST,
                    "this connection still has an open session, test, transfer, pending login or \
                     request; close it before agent_session",
                ),
                false,
            ));
        }
        let Some(slot) = self.agent_streams.acquire(identity.uid) else {
            self.record_agent_session_refusal(
                identity,
                client,
                error_code::TOO_MANY_SESSIONS,
                "capped",
            )
            .await;
            return Err((
                ChannelError::new(
                    error_code::TOO_MANY_SESSIONS,
                    format!(
                        "uid {} already holds its cap of {} agent streams",
                        identity.uid,
                        self.limits.max_agent_streams_per_uid()
                    ),
                ),
                false,
            ));
        };
        let event = audit::agent_session_event(
            identity.uid,
            identity.connection_id,
            client,
            true,
            EventOutcome::Success,
            None,
            "started",
        );
        if let Err(failure) =
            audit::write_required(&self.state, event, "the agent session switch").await
        {
            drop(slot);
            return Err((
                ChannelError::new(error_code::AUDIT_UNAVAILABLE, failure),
                false,
            ));
        }
        Ok(slot)
    }

    async fn record_agent_session_refusal(
        &self,
        identity: ConnectionIdentity,
        client: &str,
        code: &'static str,
        reason: &'static str,
    ) {
        let event = audit::agent_session_event(
            identity.uid,
            identity.connection_id,
            client,
            client_is_usable(client),
            EventOutcome::Failure,
            Some(code),
            reason,
        );
        audit::write(
            &self.state,
            event,
            "unable to record the agent_session refusal",
        )
        .await;
    }

    /// Records a refusal for a connection that did not declare the switch
    /// capability.
    pub(super) async fn record_agent_session_capability_refusal(
        &self,
        identity: ConnectionIdentity,
        client: &str,
    ) {
        self.record_agent_session_refusal(
            identity,
            client,
            error_code::NOT_SUPPORTED,
            "capability_missing",
        )
        .await;
    }

    /// Whether anything of this connection is still open: a session or test
    /// (a test is stored as a session), an in-flight statement or request, or
    /// a pending SSO login it waits for.
    fn connection_has_open_work(&self, connection_id: u64, statements: &StatementTasks) -> bool {
        if statements.in_flight() > 0 {
            return true;
        }
        if self.sso_logins.connection_has_pending(connection_id) {
            return true;
        }
        lock_or_recover(&self.sessions)
            .values()
            .any(|session| session.owner == connection_id)
    }

    async fn is_trusted_client(&self, client: &str) -> bool {
        let runtime = self.state.runtime.read().await;
        runtime.list_trusted_clients().is_ok_and(|clients| {
            clients
                .iter()
                .any(|entry| entry.id == client && entry.active)
        })
    }
}

fn client_is_usable(client: &str) -> bool {
    client.chars().count() <= MAX_AGENT_CLIENT_CHARS
        && UidIdentityMap::new([(u32::MAX, client.to_string())]).is_ok()
}

/// Refuses a name no agent can have, without echoing an overlong one.
fn validate_client_name(client: &str) -> Result<(), (ChannelError, bool)> {
    if client.chars().count() > MAX_AGENT_CLIENT_CHARS {
        return Err((
            ChannelError::new(
                error_code::INVALID_REQUEST,
                format!(
                    "the client name is too long; at most {MAX_AGENT_CLIENT_CHARS} characters \
                     are allowed"
                ),
            ),
            true,
        ));
    }
    if UidIdentityMap::new([(u32::MAX, client.to_string())]).is_err() {
        return Err((
            ChannelError::new(
                error_code::INVALID_REQUEST,
                "the client name is not a usable client id (empty, whitespace or control \
                 characters)",
            ),
            true,
        ));
    }
    Ok(())
}
