//! What needs the inside of a call: the execution the app cancels.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use dbflux_core::{ConnectionMcpGovernance, ConnectionMcpPolicyBinding, ConnectionOrigin};
use rmcp::{
    ErrorData, RoleServer, ServerHandler, ServiceExt,
    model::{CallToolRequestParams, CallToolResult},
    service::RequestContext,
    transport::async_rw::AsyncRwTransport,
};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio_util::sync::CancellationToken;

use super::{RemoteConnection, RemoteConnections, RemoteError, RemoteStream};
use crate::execution::ToolExecution;
use crate::governance::TOOL_CALL_ARGUMENTS;
use crate::governance::tests::create_test_state;
use crate::server::DbFluxServer;

fn origin() -> ConnectionOrigin {
    ConnectionOrigin {
        machine_id: "machine-1".to_string(),
        machine_name: "vps".to_string(),
        profile_id: "profile-1".to_string(),
    }
}

#[derive(Clone)]
struct HangingMachine(UnboundedSender<&'static str>);

#[async_trait]
impl RemoteConnections for HangingMachine {
    async fn connections(&self) -> Result<Vec<RemoteConnection>, RemoteError> {
        Ok(vec![RemoteConnection {
            origin: origin(),
            link: Ok("pin-1".to_string()),
            governance: ConnectionMcpGovernance {
                enabled: true,
                policy_bindings: vec![ConnectionMcpPolicyBinding {
                    actor_id: "test-client".to_string(),
                    role_ids: vec!["builtin/admin".to_string()],
                    policy_ids: Vec::new(),
                }],
            },
        }])
    }

    async fn open_session(
        &self,
        _machine_id: &str,
        _client_id: &str,
    ) -> Result<RemoteStream, RemoteError> {
        let (machine_io, desktop_io) = tokio::io::duplex(64 * 1024);
        let server = self.clone();
        tokio::spawn(async move {
            let (read, write) = tokio::io::split(machine_io);
            if let Ok(running) = server
                .serve(AsyncRwTransport::new_server(read, write))
                .await
                && let Err(error) = running.waiting().await
            {
                eprintln!("fake machine stopped: {error}");
            }
        });
        Ok(Box::new(desktop_io))
    }
}

impl ServerHandler for HangingMachine {
    async fn call_tool(
        &self,
        _request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let started = self.0.send("started");
        context.ct.cancelled().await;
        if started.is_err() || self.0.send("cancelled").is_err() {
            eprintln!("fake machine: the test stopped listening");
        }
        Err(ErrorData::internal_error("cancelled", None))
    }
}

#[tokio::test]
async fn cancelling_the_execution_cancels_the_call_on_the_machine() {
    let (events, mut seen) = unbounded_channel();
    let server = DbFluxServer::new(create_test_state())
        .with_remote_connections(Arc::new(HangingMachine(events)));
    let arguments = serde_json::json!({ "connection_id": origin().local_profile_id().to_string() });
    let request = CallToolRequestParams::new("list_tables")
        .with_arguments(arguments.as_object().cloned().unwrap_or_default());

    // The request's own token stays live: the app cancels the execution only.
    let request_token = CancellationToken::new();
    let execution = ToolExecution::new(request_token.child_token());
    let call = TOOL_CALL_ARGUMENTS.scope(
        arguments,
        execution
            .clone()
            .scope(server.machine_call(&request, &request_token)),
    );
    tokio::pin!(call);

    // A deadline, not a sleep: it only ends a run in which the event never
    // comes.
    let deadline = Duration::from_secs(10);
    tokio::select! {
        result = &mut call => panic!("the call ended early: {result:?}"),
        started = tokio::time::timeout(deadline, seen.recv()) => {
            assert_eq!(started, Ok(Some("started")));
        }
    }

    execution.cancel();

    let cancelled =
        tokio::time::timeout(deadline, async { tokio::join!(&mut call, seen.recv()).1 }).await;
    assert_eq!(cancelled, Ok(Some("cancelled")));
}
