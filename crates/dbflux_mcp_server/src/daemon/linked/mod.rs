//! Agent streams served over an operator's link.
//!
//! Each link gets its own client state, registered while the stream is served
//! and removed with its sessions torn down on every exit, including a cancelled
//! task or a panic. The stream uses the ordinary agent transport and guarded
//! bridge, so its idle limit, frame cap and task cleanup match the agent socket.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use rmcp::ServiceExt;
use tokio::task::JoinHandle;

use crate::server::DbFluxServer;
use crate::state::ServerState;

use super::first_byte::Replay;
use super::request_rate::{
    ConnectionBridge, PeerScope, forward_inbound, forward_outbound, refusal_channel,
};
use super::shutdown::CLIENT_TEARDOWN_TIMEOUT;
use super::{DaemonServer, agent_transport, initialize_error_kind};

/// One operator link's spawned teardown task and the state it owns.
pub(super) struct LinkedTeardown {
    pub(super) state: ServerState,
    pub(super) handle: JoinHandle<Result<(), String>>,
    /// Set when the task finished its cleanup, including after a normal error;
    /// a panicked task leaves it false so prune does not drop its state.
    pub(super) finished_cleanly: Arc<AtomicBool>,
}

/// Keeps the inner graceful teardown task aborted if its owner is cancelled.
struct GracefulTeardown(JoinHandle<Result<(), String>>);

impl Drop for GracefulTeardown {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A per-link client state registered while its operator link is served.
#[derive(Clone)]
pub(super) struct LinkedClient {
    pub(super) label: String,
    pub(super) state: ServerState,
}

/// Runs the forced step under the same bound as the graceful one, so a
/// termination call that cannot be reaped cannot hold the teardown.
async fn force_linked_teardown(state: ServerState) -> Result<(), String> {
    match tokio::time::timeout(
        CLIENT_TEARDOWN_TIMEOUT,
        DbFluxServer::force_shutdown_client(state),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => Err(format!(
            "the forced teardown did not finish within {}ms",
            CLIENT_TEARDOWN_TIMEOUT.as_millis()
        )),
    }
}

/// Removes a link's state and tears its sessions down on every exit, including
/// a cancelled task or a panic.
struct LinkedGuard {
    daemon: DaemonServer,
    link_id: u64,
    state: ServerState,
    finished: bool,
}

impl LinkedGuard {
    async fn finish(mut self) -> Result<(), String> {
        self.daemon.remove_linked(self.link_id);
        let result = DaemonServer::teardown_linked_state(self.state.clone()).await;
        self.finished = true;
        result
    }
}

impl Drop for LinkedGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        self.daemon.remove_linked(self.link_id);
        self.daemon.spawn_linked_teardown(self.state.clone());
    }
}

impl DaemonServer {
    fn register_linked(&self, client_id: &str, operator_uid: u32, state: ServerState) -> u64 {
        let link_id = self.next_link_id.fetch_add(1, Ordering::Relaxed);
        let label =
            dbflux_mcp::server::request_context::operator_link_actor(operator_uid, client_id);
        let mut linked = match self.linked.lock() {
            Ok(linked) => linked,
            Err(poisoned) => poisoned.into_inner(),
        };
        linked.insert(link_id, LinkedClient { label, state });
        link_id
    }

    fn remove_linked(&self, link_id: u64) {
        let mut linked = match self.linked.lock() {
            Ok(linked) => linked,
            Err(poisoned) => poisoned.into_inner(),
        };
        linked.remove(&link_id);
    }

    fn spawn_linked_teardown(&self, state: ServerState) {
        let mut teardowns = match self.linked_teardowns.lock() {
            Ok(teardowns) => teardowns,
            Err(poisoned) => poisoned.into_inner(),
        };
        teardowns.retain(|entry| {
            !(entry.handle.is_finished() && entry.finished_cleanly.load(Ordering::SeqCst))
        });
        let teardown_state = state.clone();
        let finished_cleanly = Arc::new(AtomicBool::new(false));
        let finished = Arc::clone(&finished_cleanly);
        let handle = tokio::spawn(async move {
            let result = DaemonServer::teardown_linked_state(teardown_state).await;
            if let Err(error) = &result {
                log::warn!("an agent link's teardown left work behind: {error}");
            }
            finished.store(true, Ordering::SeqCst);
            result
        });
        teardowns.push(LinkedTeardown {
            state,
            handle,
            finished_cleanly,
        });
    }

    /// Runs the graceful teardown in a task of its own so a panic becomes a
    /// join error and the forced cleanup still runs. Termination of detached
    /// hooks runs on the blocking pool, so the bounds below hold even when a
    /// hook cannot be reaped promptly.
    async fn teardown_linked_state(state: ServerState) -> Result<(), String> {
        let mut graceful = GracefulTeardown(tokio::spawn({
            let state = state.clone();
            async move { DbFluxServer::shutdown_client(state).await }
        }));
        let first = match tokio::time::timeout(CLIENT_TEARDOWN_TIMEOUT, &mut graceful.0).await {
            Ok(Ok(Ok(()))) => return Ok(()),
            Ok(Ok(Err(error))) => error,
            Ok(Err(error)) => format!("the graceful teardown panicked: {error}"),
            Err(_) => {
                graceful.0.abort();
                match tokio::time::timeout(CLIENT_TEARDOWN_TIMEOUT, &mut graceful.0).await {
                    Ok(Ok(Ok(()))) | Ok(Ok(Err(_))) | Ok(Err(_)) | Err(_) => {}
                }
                format!(
                    "teardown did not finish within {}ms",
                    CLIENT_TEARDOWN_TIMEOUT.as_millis()
                )
            }
        };
        match force_linked_teardown(state).await {
            Ok(()) => Err(first),
            Err(forced) => Err(format!(
                "{first}; the forced teardown also failed: {forced}"
            )),
        }
    }

    /// Waits for the teardowns left by dropped links, each within the
    /// per-client bound. A teardown that misses its bound is aborted and the
    /// retained state is forced, so it is neither left detached nor allowed to
    /// consume the budget of the clients after it.
    pub(super) async fn stop_linked_teardowns(&self, deadline: std::time::Instant) -> Vec<String> {
        let pending = {
            let mut teardowns = match self.linked_teardowns.lock() {
                Ok(teardowns) => teardowns,
                Err(poisoned) => poisoned.into_inner(),
            };
            std::mem::take(&mut *teardowns)
        };
        let mut errors = Vec::new();
        for (
            index,
            LinkedTeardown {
                state, mut handle, ..
            },
        ) in pending.into_iter().enumerate()
        {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            let mut needs_forced = remaining.is_zero();
            let mut completed = false;
            if needs_forced {
                errors.push(format!(
                    "operator link {index}: the shutdown bound expired before its teardown finished"
                ));
            } else {
                let bound = CLIENT_TEARDOWN_TIMEOUT.min(remaining);
                match tokio::time::timeout(bound, &mut handle).await {
                    Ok(Ok(Ok(()))) => completed = true,
                    Ok(Ok(Err(error))) => {
                        completed = true;
                        errors.push(format!("operator link {index}: {error}"));
                    }
                    Ok(Err(error)) if error.is_cancelled() => {
                        completed = true;
                        needs_forced = true;
                        errors.push(format!(
                            "operator link {index} teardown was cancelled: {error}"
                        ));
                    }
                    Ok(Err(error)) => {
                        completed = true;
                        needs_forced = true;
                        errors.push(format!("operator link {index} teardown panicked: {error}"));
                    }
                    Err(_) => {
                        needs_forced = true;
                        errors.push(format!(
                            "operator link {index} teardown did not finish within {}ms",
                            bound.as_millis()
                        ));
                    }
                }
            }
            if !needs_forced {
                continue;
            }
            if !completed {
                handle.abort();
                match tokio::time::timeout(CLIENT_TEARDOWN_TIMEOUT, &mut handle).await {
                    Ok(Ok(Ok(()))) => {}
                    Ok(Ok(Err(error))) => errors.push(format!("operator link {index}: {error}")),
                    Ok(Err(error)) if !error.is_cancelled() => {
                        errors.push(format!("operator link {index} teardown panicked: {error}"))
                    }
                    Err(_) => errors.push(format!(
                        "operator link {index} teardown did not stop after abort"
                    )),
                    _ => {}
                }
            }
            match force_linked_teardown(state).await {
                Ok(()) => {}
                Err(error) => errors.push(format!(
                    "operator link {index}: the forced teardown also failed: {error}"
                )),
            }
        }
        errors
    }

    /// Serves one MCP stream that came through an operator's link: the
    /// connection is the operator's, the client is the trusted client it named,
    /// and closing the link ends the agent's sessions and running queries.
    pub async fn serve_linked<R, W>(
        &self,
        read: R,
        write: W,
        client_id: &str,
        operator_uid: u32,
        already_read: Vec<u8>,
    ) -> Result<(), String>
    where
        R: tokio::io::AsyncRead + Unpin + Send + 'static,
        W: tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let state = self.state.for_operator_link(operator_uid, client_id);
        let link_id = self.register_linked(client_id, operator_uid, state.clone());
        let guard = LinkedGuard {
            daemon: self.clone(),
            link_id,
            state: state.clone(),
            finished: false,
        };
        let result = self
            .serve_linked_stream(state, read, write, client_id, operator_uid, already_read)
            .await;
        if let Err(error) = guard.finish().await {
            log::warn!("an agent link's teardown left work behind: {error}");
        }
        result
    }

    async fn serve_linked_stream<R, W>(
        &self,
        state: ServerState,
        read: R,
        write: W,
        client_id: &str,
        operator_uid: u32,
        already_read: Vec<u8>,
    ) -> Result<(), String>
    where
        R: tokio::io::AsyncRead + Unpin + Send + 'static,
        W: tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let server = DbFluxServer::new(state);
        let (peer_read, peer_write) = agent_transport(
            Replay::new(already_read, read),
            write,
            self.limits.idle_timeout(),
        );
        let (server_side, bridge_side) = tokio::io::duplex(64 * 1024);
        let (bridge_read, bridge_write) = tokio::io::split(bridge_side);
        let (refusal_sender, refusal_receiver) = refusal_channel();
        let scope = PeerScope::operator_link(operator_uid, client_id);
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
                    log::info!("an agent link's write ended: {error}");
                }
            }),
        );
        let service = match server.serve(tokio::io::split(server_side)).await {
            Ok(service) => service,
            Err(error) => {
                drop(bridge);
                return Err(format!(
                    "cannot start the MCP session for '{client_id}': {}",
                    initialize_error_kind(&error)
                ));
            }
        };
        let result = match service.waiting().await {
            Ok(_) => Ok(()),
            Err(_) => Err(format!(
                "the MCP session for '{client_id}' did not finish cleanly"
            )),
        };
        bridge.drain_output().await;
        result
    }
}

#[cfg(test)]
mod tests;
