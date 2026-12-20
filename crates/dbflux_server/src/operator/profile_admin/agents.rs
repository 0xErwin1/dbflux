//! The agents' sessions on a connection whose credential changed or that was
//! removed.
//!
//! The agent socket keeps one set of sessions per agent, in the MCP server's
//! daemon. The operator channel reaches them through this seam, so it never
//! learns how the agent socket stores them.

use std::sync::Arc;

use async_trait::async_trait;
use dbflux_mcp_server::daemon::DaemonServer;

use crate::operator::OperatorServer;

/// What the operator channel needs from the agent socket.
#[async_trait]
pub trait AgentSessions: Send + Sync {
    /// Closes every agent's sessions on `profile_id`; how many agents held one.
    async fn close_sessions_of(&self, profile_id: &str) -> u32;
}

#[async_trait]
impl AgentSessions for DaemonServer {
    async fn close_sessions_of(&self, profile_id: &str) -> u32 {
        let (closed, failures) = DaemonServer::close_sessions_of(self, profile_id).await;
        for failure in failures {
            log::warn!("an agent's session on {profile_id} did not close cleanly: {failure}");
        }
        u32::try_from(closed).unwrap_or(u32::MAX)
    }
}

impl OperatorServer {
    /// The same server, closing the agents' sessions through `sessions` too.
    pub fn with_agent_sessions(mut self, sessions: Arc<dyn AgentSessions>) -> Self {
        self.agent_sessions = Some(sessions);
        self
    }
}
