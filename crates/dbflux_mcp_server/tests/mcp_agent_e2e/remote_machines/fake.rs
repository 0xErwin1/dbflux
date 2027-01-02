//! An in-memory linked machine: its permissions as the desktop reads them and
//! an MCP server that records every call it receives.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use dbflux_core::{ConnectionMcpGovernance, ConnectionMcpPolicyBinding, ConnectionOrigin};
use dbflux_mcp_server::remote::{RemoteConnection, RemoteConnections, RemoteError, RemoteStream};
use rmcp::{
    ErrorData, RoleServer, ServerHandler, ServiceExt,
    model::{CallToolRequestParams, CallToolResult, ContentBlock},
    service::RequestContext,
    transport::async_rw::AsyncRwTransport,
};
use serde_json::{Value, json};
use tokio::sync::mpsc;

pub(super) const MACHINE_ID: &str = "machine-1";
pub(super) const MACHINE_NAME: &str = "vps";

/// A connection the fake machine has.
#[derive(Debug, Clone)]
pub(super) struct MachineConnection {
    pub(super) machine_id: String,
    pub(super) machine_name: String,
    pub(super) profile_id: String,
}

impl MachineConnection {
    pub(super) fn new(machine_id: &str, machine_name: &str) -> Self {
        Self {
            machine_id: machine_id.to_string(),
            machine_name: machine_name.to_string(),
            profile_id: uuid::Uuid::new_v4().to_string(),
        }
    }

    pub(super) fn origin(&self) -> ConnectionOrigin {
        ConnectionOrigin {
            machine_id: self.machine_id.clone(),
            machine_name: self.machine_name.clone(),
            profile_id: self.profile_id.clone(),
        }
    }

    /// The id the desktop knows this connection by.
    pub(super) fn local_id(&self) -> String {
        self.origin().local_profile_id().to_string()
    }

    pub(super) fn allowed(&self, client_id: &str, role: &str) -> RemoteConnection {
        RemoteConnection {
            origin: self.origin(),
            link: Ok("pin-1".to_string()),
            governance: ConnectionMcpGovernance {
                enabled: true,
                policy_bindings: vec![ConnectionMcpPolicyBinding {
                    actor_id: client_id.to_string(),
                    role_ids: vec![role.to_string()],
                    policy_ids: Vec::new(),
                }],
            },
        }
    }
}

/// A request the machine queued for its own approval.
#[derive(Debug, Clone)]
pub(super) struct MachineRequest {
    pub(super) pending_id: String,
    pub(super) tool: String,
    pub(super) arguments: Value,
    pub(super) status: &'static str,
}

#[derive(Default)]
pub(super) struct FakeState {
    pub(super) connections: Vec<RemoteConnection>,
    pub(super) unreadable: bool,
    pub(super) unreachable: HashSet<String>,
    /// `(machine, client)` of every session opened.
    pub(super) opened: Vec<(String, String)>,
    /// `(tool, arguments)` of every call the machine received.
    pub(super) calls: Vec<(String, Value)>,
    /// Tools the machine's own rules send to approval.
    pub(super) requires_approval: HashSet<String>,
    pub(super) requests: Vec<MachineRequest>,
    /// Set to make every tool call wait until it is cancelled; the channel
    /// reports `started` and then `cancelled`.
    pub(super) hang: Option<mpsc::UnboundedSender<&'static str>>,
    /// Set to make `list_connections` never answer.
    pub(super) hang_listing: bool,
    /// Set to end every session while a tool call is being served.
    pub(super) die_on_call: bool,
    /// Set to queue calls without saying under which pending id.
    pub(super) empty_pending_id: bool,
    wires: Vec<tokio::task::AbortHandle>,
}

#[derive(Clone, Default)]
pub(super) struct FakeMachines(Arc<Mutex<FakeState>>);

#[expect(
    clippy::expect_used,
    reason = "test fake: a poisoned lock means another assertion already failed"
)]
impl FakeMachines {
    pub(super) fn state(&self) -> MutexGuard<'_, FakeState> {
        self.0.lock().expect("fake machine state")
    }

    pub(super) fn calls(&self) -> Vec<(String, Value)> {
        self.state().calls.clone()
    }

    pub(super) fn calls_to(&self, tool: &str) -> usize {
        self.calls().iter().filter(|(name, _)| name == tool).count()
    }

    pub(super) fn decide_on_machine(&self, pending_id: &str, status: &'static str) {
        let mut state = self.state();
        let request = state
            .requests
            .iter_mut()
            .find(|request| request.pending_id == pending_id)
            .expect("the machine queued this request");
        request.status = status;
    }

    /// Cuts the wire of every open session, as a lost `ssh` would.
    pub(super) fn drop_sessions(&self) {
        for wire in self.state().wires.drain(..) {
            wire.abort();
        }
    }

    pub(super) fn machine_pending_ids(&self) -> Vec<String> {
        self.state()
            .requests
            .iter()
            .map(|request| request.pending_id.clone())
            .collect()
    }
}

#[async_trait]
impl RemoteConnections for FakeMachines {
    async fn connections(&self) -> Result<Vec<RemoteConnection>, RemoteError> {
        let state = self.state();
        if state.unreadable {
            return Err(RemoteError::Unreadable("broken store".to_string()));
        }
        Ok(state.connections.clone())
    }

    async fn open_session(
        &self,
        machine_id: &str,
        client_id: &str,
    ) -> Result<RemoteStream, RemoteError> {
        {
            let mut state = self.state();
            if state.unreachable.contains(machine_id) {
                return Err(RemoteError::Unreachable("no route to host".to_string()));
            }
            state
                .opened
                .push((machine_id.to_string(), client_id.to_string()));
        }

        let (machine_io, mut near_machine) = tokio::io::duplex(64 * 1024);
        let (mut near_desktop, desktop_io) = tokio::io::duplex(64 * 1024);
        let wire = tokio::spawn(async move {
            if let Err(error) =
                tokio::io::copy_bidirectional(&mut near_machine, &mut near_desktop).await
            {
                eprintln!("fake machine wire failed: {error}");
            }
        });
        self.state().wires.push(wire.abort_handle());

        let server = FakeServer {
            machines: self.clone(),
            machine_id: machine_id.to_string(),
        };
        tokio::spawn(async move {
            let (read, write) = tokio::io::split(machine_io);
            match server
                .serve(AsyncRwTransport::new_server(read, write))
                .await
            {
                Ok(running) => {
                    if let Err(error) = running.waiting().await {
                        eprintln!("fake machine stopped: {error}");
                    }
                }
                Err(error) => eprintln!("fake machine handshake failed: {error}"),
            }
        });

        Ok(Box::new(desktop_io))
    }
}

struct FakeServer {
    machines: FakeMachines,
    machine_id: String,
}

impl FakeServer {
    fn own_connections(&self) -> Value {
        let connections: Vec<Value> = self
            .machines
            .state()
            .connections
            .iter()
            .filter(|connection| connection.origin.machine_id == self.machine_id)
            .map(|connection| {
                json!({
                    "id": connection.origin.profile_id,
                    "name": "orders",
                    "driver_id": "postgres",
                    "kind": "Postgres",
                })
            })
            .collect();
        json!({ "connections": connections })
    }

    fn approval_status(&self, tool: &str, arguments: &Value) -> Result<CallToolResult, ErrorData> {
        let pending_id = arguments["pending_id"].as_str().unwrap_or_default();
        let state = self.machines.state();
        let Some(request) = state
            .requests
            .iter()
            .find(|request| request.pending_id == pending_id)
        else {
            return Err(ErrorData::invalid_params(
                format!("Pending execution not found: {pending_id}"),
                None,
            ));
        };

        let connection_id = request.arguments["connection_id"].clone();
        let response = if tool == "get_pending_execution" && request.status == "pending" {
            json!({
                "id": pending_id,
                "status": "pending",
                "plan": { "connection_id": connection_id, "tool_id": request.tool },
            })
        } else {
            let status = match request.status {
                "pending" => "still_pending",
                other => other,
            };
            json!({ "pending_id": pending_id, "status": status, "connection_id": connection_id })
        };
        Ok(text_result(&response))
    }

    /// Runs a tool the machine's rules send to approval: an approved identical
    /// request is used once, anything else is queued.
    fn gated(&self, tool: &str, arguments: &Value) -> CallToolResult {
        let mut state = self.machines.state();
        let approved = state.requests.iter_mut().find(|request| {
            request.tool == tool && request.arguments == *arguments && request.status == "approved"
        });
        if let Some(request) = approved {
            request.status = "consumed";
            return text_result(&json!({ "ran": tool }));
        }

        // Like the real queue, an identical call that still waits keeps its id.
        let waiting = state
            .requests
            .iter()
            .find(|request| {
                request.tool == tool
                    && request.arguments == *arguments
                    && request.status == "pending"
            })
            .map(|request| request.pending_id.clone());
        let pending_id = match waiting {
            Some(pending_id) => pending_id,
            None => {
                let pending_id = format!("machine-pending-{}", state.requests.len() + 1);
                state.requests.push(MachineRequest {
                    pending_id: pending_id.clone(),
                    tool: tool.to_string(),
                    arguments: arguments.clone(),
                    status: "pending",
                });
                pending_id
            }
        };
        let pending_id = if state.empty_pending_id {
            String::new()
        } else {
            pending_id
        };
        CallToolResult::structured(json!({
            "code": "approval_required",
            "status": "pending",
            "message": format!("pending execution {pending_id}"),
            "pending_id": pending_id,
            "tool_id": tool,
            "classification": "Destructive",
            "watch_command": format!("dbflux mcp approvals watch --pending-id {pending_id}"),
        }))
    }
}

fn text_result(value: &Value) -> CallToolResult {
    CallToolResult::success(vec![ContentBlock::text(value.to_string())])
}

impl ServerHandler for FakeServer {
    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let tool = request.name.to_string();
        let arguments = Value::Object(request.arguments.unwrap_or_default());
        self.machines
            .state()
            .calls
            .push((tool.clone(), arguments.clone()));

        if tool == "list_connections" {
            if self.machines.state().hang_listing {
                std::future::pending::<()>().await;
            }
            return Ok(text_result(&self.own_connections()));
        }

        if self.machines.state().die_on_call {
            self.machines.drop_sessions();
            std::future::pending::<()>().await;
        }

        let hang = self.machines.state().hang.clone();
        if let Some(events) = hang {
            let started = events.send("started");
            context.ct.cancelled().await;
            let cancelled = events.send("cancelled");
            if started.is_err() || cancelled.is_err() {
                eprintln!("fake machine: the test stopped listening");
            }
            return Err(ErrorData::internal_error("cancelled", None));
        }

        if matches!(tool.as_str(), "wait_for_approval" | "get_pending_execution") {
            return self.approval_status(&tool, &arguments);
        }

        if arguments["table"] == json!("missing") {
            return Err(ErrorData::invalid_params(
                format!(
                    "Connection {} has no table missing",
                    arguments["connection_id"].as_str().unwrap_or_default()
                ),
                None,
            ));
        }

        if self.machines.state().requires_approval.contains(&tool) {
            return Ok(self.gated(&tool, &arguments));
        }

        Ok(text_result(&json!({
            "connection_id": arguments["connection_id"],
            "ran": tool,
            "rows": [{ "id": arguments["connection_id"] }],
        })))
    }
}
