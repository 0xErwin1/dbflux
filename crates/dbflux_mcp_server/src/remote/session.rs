//! One MCP session per linked machine, and the calls sent through it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use rmcp::{
    ErrorData, RoleClient, ServiceError, ServiceExt,
    model::{CallToolRequest, CallToolRequestParams, CallToolResult, ClientRequest, ServerResult},
    service::{PeerRequestOptions, RunningService},
    transport::async_rw::AsyncRwTransport,
};
use serde_json::{Map, Value};
use tokio_util::sync::CancellationToken;

use super::{RemoteConnection, RemoteConnections, RemoteError, RemoteProxy};

/// A session is kept only for the link it was opened over.
struct Session {
    link: String,
    client: RunningService<RoleClient, ()>,
}

type Slot = Arc<tokio::sync::Mutex<Option<Arc<Session>>>>;

#[derive(Default)]
pub(super) struct Sessions(Mutex<HashMap<String, Slot>>);

impl Sessions {
    fn slots(&self) -> MutexGuard<'_, HashMap<String, Slot>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn slot(&self, machine_id: &str) -> Slot {
        self.slots()
            .entry(machine_id.to_string())
            .or_default()
            .clone()
    }

    pub(super) fn forget(&self, machine_id: &str) {
        self.slots().remove(machine_id);
    }

    /// Closes the sessions of machines that are gone or whose link cannot be
    /// used, which ends the transport under them.
    pub(super) fn retain_usable(&self, connections: &[RemoteConnection]) {
        self.slots().retain(|machine_id, _| {
            connections.iter().any(|connection| {
                connection.origin.machine_id == *machine_id && connection.link.is_ok()
            })
        });
    }

    async fn open(
        &self,
        connections: &dyn RemoteConnections,
        machine_id: &str,
        link: &str,
        client_id: &str,
    ) -> Result<Arc<Session>, RemoteError> {
        let slot = self.slot(machine_id);
        let mut session = slot.lock().await;

        if let Some(open) = session.as_ref()
            && open.link == link
            && !open.client.peer().is_transport_closed()
        {
            return Ok(open.clone());
        }

        let stream = connections.open_session(machine_id, client_id).await?;
        let (read, write) = tokio::io::split(stream);
        let client =
            ().serve(AsyncRwTransport::new_client(read, write))
                .await
                .map_err(|error| {
                    RemoteError::Unreachable(format!("the MCP handshake failed: {error}"))
                })?;

        let opened = Arc::new(Session {
            link: link.to_string(),
            client,
        });
        *session = Some(opened.clone());
        Ok(opened)
    }
}

/// Why a call sent to a machine has no result.
#[derive(Debug)]
pub(super) enum CallError {
    /// The machine answered with an error.
    Machine(ErrorData),
    /// No session could be used; nothing was sent.
    Link(RemoteError),
    /// The session ended after the call was sent, so it may have run.
    Lost,
    Cancelled,
}

/// The machine a call goes to and on whose behalf.
pub(super) struct Route<'a> {
    pub connection: &'a RemoteConnection,
    pub client_id: &'a str,
    pub cancel: &'a CancellationToken,
}

impl RemoteProxy {
    /// Calls `tool` on the machine. Cancelling `route.cancel` cancels the call
    /// there too. A call is never sent a second time.
    pub(super) async fn call(
        &self,
        route: &Route<'_>,
        tool: &str,
        arguments: Map<String, Value>,
    ) -> Result<CallToolResult, CallError> {
        let origin = &route.connection.origin;
        let link = route
            .connection
            .link
            .as_ref()
            .map_err(|error| CallError::Link(error.clone()))?;

        let opening = self.sessions.open(
            self.connections.as_ref(),
            &origin.machine_id,
            link,
            route.client_id,
        );
        let session = tokio::select! {
            biased;
            () = route.cancel.cancelled() => return Err(CallError::Cancelled),
            session = opening => session.map_err(CallError::Link)?,
        };

        let request = ClientRequest::CallToolRequest(CallToolRequest::new(
            CallToolRequestParams::new(tool.to_string()).with_arguments(arguments),
        ));
        let mut handle = session
            .client
            .peer()
            .send_cancellable_request(request, PeerRequestOptions::no_options())
            .await
            .map_err(|_| self.lost(&origin.machine_id))?;

        let response = tokio::select! {
            biased;
            () = route.cancel.cancelled() => None,
            response = &mut handle.rx => Some(response),
        };

        match response {
            None => {
                if let Err(error) = handle.cancel(Some("cancelled by the client".into())).await {
                    log::debug!("could not cancel the call on the machine: {error}");
                }
                Err(CallError::Cancelled)
            }
            Some(Ok(Ok(ServerResult::CallToolResult(result)))) => Ok(result),
            Some(Ok(Err(ServiceError::McpError(error)))) => Err(CallError::Machine(error)),
            Some(_) => Err(self.lost(&origin.machine_id)),
        }
    }

    fn lost(&self, machine_id: &str) -> CallError {
        self.sessions.forget(machine_id);
        CallError::Lost
    }
}
