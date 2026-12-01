use crate::envelope::{APP_CONTROL_VERSION, ProtocolVersion};
use dbflux_core::{CancelOutcome, ExecutionClassification};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum IpcMessage {
    Ping,
    OpenScript {
        path: PathBuf,
    },
    Focus,
    // App-control variant positions are the wire identity: postcard writes the
    // index, so a new message is appended and no variant is ever reordered,
    // removed or compiled out. The GUI and `dbflux mcp` may come from builds with
    // different features and share one socket, so every build declares every
    // variant; a build without `telemetry` answers the telemetry messages with
    // their unavailable replies.
    BeginMcpToolUsage {
        session_nonce: uuid::Uuid,
    },
    FinishMcpToolUsage {
        session_nonce: uuid::Uuid,
        capability: uuid::Uuid,
        success: bool,
    },
    /// Registers a running MCP tool execution with the GUI, so the tasks panel
    /// can show it and offer a cancel. Registering an id the GUI already holds
    /// refreshes that execution instead of adding a second one.
    RegisterMcpExecution {
        execution_id: uuid::Uuid,
        client_id: String,
        tool: String,
        connection_id: Option<String>,
        profile_name: Option<String>,
        classification: ExecutionClassification,
    },
    /// Reports the state of a registered execution and asks whether the user
    /// requested a cancel for it.
    PollMcpExecution {
        execution_id: uuid::Uuid,
        state: McpExecutionState,
        cancel_outcome: Option<McpCancelOutcome>,
    },
    /// Reports the final status of a registered execution.
    FinishMcpExecution {
        execution_id: uuid::Uuid,
        status: McpExecutionStatus,
        cancel_outcome: Option<McpCancelOutcome>,
    },
}

/// How far a running MCP tool execution has progressed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum McpExecutionState {
    /// Still before any point of no return: a cancel can still stop the work.
    Running,
    /// The statement was sent and cannot be taken back; a cancel is refused.
    PastPointOfNoReturn,
}

/// How an MCP tool execution ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum McpExecutionStatus {
    /// The tool answered its result.
    Completed,
    /// The tool answered an error.
    Failed,
    /// A cancel stopped the call before anything was sent to the database.
    CancelledBeforeSend,
}

/// A cancel outcome as app control carries it.
///
/// `dbflux_core::CancelOutcome` is the in-process type; this copy keeps the wire
/// contract local to the app-control protocol.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum McpCancelOutcome {
    Stopped,
    Requested,
    NotSupported { reason: String },
    DeliveryFailed { reason: String },
}

impl From<CancelOutcome> for McpCancelOutcome {
    fn from(outcome: CancelOutcome) -> Self {
        match outcome {
            CancelOutcome::Stopped => Self::Stopped,
            CancelOutcome::Requested => Self::Requested,
            CancelOutcome::NotSupported { reason } => Self::NotSupported { reason },
            CancelOutcome::DeliveryFailed { reason } => Self::DeliveryFailed { reason },
        }
    }
}

impl From<McpCancelOutcome> for CancelOutcome {
    fn from(outcome: McpCancelOutcome) -> Self {
        match outcome {
            McpCancelOutcome::Stopped => Self::Stopped,
            McpCancelOutcome::Requested => Self::Requested,
            McpCancelOutcome::NotSupported { reason } => Self::NotSupported { reason },
            McpCancelOutcome::DeliveryFailed { reason } => Self::DeliveryFailed { reason },
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub enum IpcResponse {
    Pong {
        version: String,
    },
    #[default]
    Ok,
    Error {
        message: String,
    },
    McpToolUsageCapability {
        capability: Option<uuid::Uuid>,
    },
    McpToolUsageFinished {
        accepted: bool,
    },
    /// The GUI accepted the registration and will show this execution. A GUI
    /// that does not track executions answers `false`, and the MCP process
    /// keeps behaving as it did without one.
    McpExecutionRegistered {
        accepted: bool,
    },
    /// Answer to a poll: whether the user asked to cancel this execution.
    McpExecutionCancelRequested {
        cancel: bool,
    },
    /// The GUI consumed the final status of this execution.
    McpExecutionFinished {
        accepted: bool,
    },
}

/// Versioned request envelope for app-control IPC messages.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppControlRequest {
    pub protocol_version: ProtocolVersion,
    pub request_id: u64,
    #[serde(default)]
    pub auth_token: Option<String>,
    pub body: IpcMessage,
}

impl AppControlRequest {
    pub fn new(request_id: u64, auth_token: Option<String>, body: IpcMessage) -> Self {
        Self {
            protocol_version: APP_CONTROL_VERSION,
            request_id,
            auth_token,
            body,
        }
    }
}

/// Versioned response envelope for app-control IPC messages.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppControlResponse {
    pub protocol_version: ProtocolVersion,
    pub request_id: u64,
    pub body: IpcResponse,
}

impl AppControlResponse {
    pub fn ok(request_id: u64, body: IpcResponse) -> Self {
        Self {
            protocol_version: APP_CONTROL_VERSION,
            request_id,
            body,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_wire_bytes_are_frozen() {
        for (body, bytes) in [
            (IpcMessage::Ping, vec![0]),
            (
                IpcMessage::OpenScript { path: "a".into() },
                vec![1, 1, b'a'],
            ),
            (IpcMessage::Focus, vec![2]),
        ] {
            assert_eq!(postcard::to_allocvec(&body).unwrap(), bytes);
            let request = AppControlRequest {
                protocol_version: ProtocolVersion::new(1, 0),
                request_id: 7,
                auth_token: Some("t".into()),
                body,
            };
            let mut expected = vec![1, 0, 7, 1, 1, b't'];
            expected.extend(bytes);
            assert_eq!(postcard::to_allocvec(&request).unwrap(), expected);
        }
        assert_eq!(postcard::to_allocvec(&IpcResponse::Ok).unwrap(), vec![1]);
        assert_eq!(
            postcard::to_allocvec(&IpcResponse::Pong {
                version: "v".into()
            })
            .unwrap(),
            vec![0, 1, b'v']
        );
        assert_eq!(
            postcard::to_allocvec(&IpcResponse::Error {
                message: "e".into()
            })
            .unwrap(),
            vec![2, 1, b'e']
        );
    }

    #[test]
    fn telemetry_variants_append_and_roundtrip() {
        let session_nonce = uuid::Uuid::new_v4();
        let capability = uuid::Uuid::new_v4();
        for (body, index) in [
            (IpcMessage::BeginMcpToolUsage { session_nonce }, 3),
            (
                IpcMessage::FinishMcpToolUsage {
                    session_nonce,
                    capability,
                    success: true,
                },
                4,
            ),
        ] {
            let bytes = postcard::to_allocvec(&body).unwrap();
            assert_eq!(bytes[0], index);
            let decoded: IpcMessage = postcard::from_bytes(&bytes).unwrap();
            assert_eq!(postcard::to_allocvec(&decoded).unwrap(), bytes);
        }
        for (body, index) in [
            (
                IpcResponse::McpToolUsageCapability {
                    capability: Some(capability),
                },
                3,
            ),
            (IpcResponse::McpToolUsageFinished { accepted: false }, 4),
        ] {
            let bytes = postcard::to_allocvec(&body).unwrap();
            assert_eq!(bytes[0], index);
            let decoded: IpcResponse = postcard::from_bytes(&bytes).unwrap();
            assert_eq!(postcard::to_allocvec(&decoded).unwrap(), bytes);
        }
    }

    fn execution_registration() -> IpcMessage {
        IpcMessage::RegisterMcpExecution {
            execution_id: uuid::Uuid::now_v7(),
            client_id: "test-client".into(),
            tool: "select_data".into(),
            connection_id: Some("connection-1".into()),
            profile_name: Some("Local".into()),
            classification: dbflux_core::ExecutionClassification::Read,
        }
    }

    #[test]
    fn mcp_execution_messages_append_after_the_telemetry_messages_and_roundtrip() {
        // Positions 3 and 4 belong to the telemetry messages, which every build
        // declares, so the execution messages start at 5 with or without the
        // `telemetry` feature.
        let poll = IpcMessage::PollMcpExecution {
            execution_id: uuid::Uuid::now_v7(),
            state: McpExecutionState::PastPointOfNoReturn,
            cancel_outcome: Some(McpCancelOutcome::NotSupported {
                reason: "shared connection".into(),
            }),
        };
        let finish = IpcMessage::FinishMcpExecution {
            execution_id: uuid::Uuid::now_v7(),
            status: McpExecutionStatus::CancelledBeforeSend,
            cancel_outcome: None,
        };
        for (body, index) in [(execution_registration(), 5), (poll, 6), (finish, 7)] {
            let bytes = postcard::to_allocvec(&body).unwrap();
            assert_eq!(bytes[0], index);
            let decoded: IpcMessage = postcard::from_bytes(&bytes).unwrap();
            assert_eq!(postcard::to_allocvec(&decoded).unwrap(), bytes);
        }
        for (body, index) in [
            (IpcResponse::McpExecutionRegistered { accepted: true }, 5),
            (
                IpcResponse::McpExecutionCancelRequested { cancel: false },
                6,
            ),
            (IpcResponse::McpExecutionFinished { accepted: false }, 7),
        ] {
            let bytes = postcard::to_allocvec(&body).unwrap();
            assert_eq!(bytes[0], index);
            let decoded: IpcResponse = postcard::from_bytes(&bytes).unwrap();
            assert_eq!(postcard::to_allocvec(&decoded).unwrap(), bytes);
        }
    }

    #[test]
    fn a_cancel_outcome_crosses_app_control_without_losing_its_reason() {
        for outcome in [
            dbflux_core::CancelOutcome::Stopped,
            dbflux_core::CancelOutcome::Requested,
            dbflux_core::CancelOutcome::NotSupported {
                reason: "sqlite cannot cancel".into(),
            },
            dbflux_core::CancelOutcome::DeliveryFailed {
                reason: "the cancel request failed".into(),
            },
        ] {
            let wire = McpCancelOutcome::from(outcome.clone());
            let bytes = postcard::to_allocvec(&wire).unwrap();
            assert_eq!(
                bytes[0],
                match outcome {
                    dbflux_core::CancelOutcome::Stopped => 0,
                    dbflux_core::CancelOutcome::Requested => 1,
                    dbflux_core::CancelOutcome::NotSupported { .. } => 2,
                    dbflux_core::CancelOutcome::DeliveryFailed { .. } => 3,
                }
            );
            let decoded: McpCancelOutcome = postcard::from_bytes(&bytes).unwrap();
            assert_eq!(dbflux_core::CancelOutcome::from(decoded), outcome);
        }
    }

    #[test]
    fn execution_registration_carries_the_fields_the_panel_needs() {
        let bytes = postcard::to_allocvec(&execution_registration()).unwrap();
        let IpcMessage::RegisterMcpExecution {
            client_id,
            tool,
            connection_id,
            profile_name,
            classification,
            ..
        } = postcard::from_bytes(&bytes).unwrap()
        else {
            panic!("a registration round-trips as a registration");
        };
        assert_eq!(client_id, "test-client");
        assert_eq!(tool, "select_data");
        assert_eq!(connection_id.as_deref(), Some("connection-1"));
        assert_eq!(profile_name.as_deref(), Some("Local"));
        assert_eq!(classification, dbflux_core::ExecutionClassification::Read);
    }
}
