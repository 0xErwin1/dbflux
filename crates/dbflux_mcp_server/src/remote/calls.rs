//! The tool calls that belong to a linked machine: the desktop's rules, then
//! the machine.

use std::sync::Arc;

use dbflux_approval::store::ExecutionPlan;
use dbflux_core::EnvironmentDecision;
use dbflux_mcp::server::request_context::policy_actor_id;
use dbflux_policy::{ConnectionPolicyAssignment, ExecutionClassification, PolicyBindingScope};
use rmcp::{
    ErrorData,
    model::{CallToolRequestParams, CallToolResult},
};
use serde_json::{Map, Value, json};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::approvals::{MachinePending, queued_on_machine, waiting_on_machine};
use super::relay::{self, IdSwap};
use super::session::Route;
use super::{RemoteConnection, RemoteProxy, Seen, class};
use crate::governance::{
    AuditDetails, AuditNotes, CallBinding, ConnectionFacts, Refusal, RemoteRules,
};
use crate::server::DbFluxServer;
use crate::tools::approval::RequestExecutionParams;

/// Tools whose `connection_id` filters this desktop's own records.
const LOCAL_FILTERS: [&str; 2] = ["query_audit_logs", "export_audit_logs"];

const SCRIPT_REFUSAL: &str = "execute_script cannot run on a connection of a linked machine: it \
     names a script file of this computer, and the machine would read its own file of that name. \
     Nothing was sent.";

/// A call on an allowed or refused connection of a linked machine.
struct MachineCall<'a> {
    proxy: &'a RemoteProxy,
    connection: RemoteConnection,
    /// This desktop's id of the connection.
    connection_id: String,
    tool: String,
    arguments: Map<String, Value>,
    cancel: &'a CancellationToken,
}

impl DbFluxServer {
    /// Serves a call that belongs to a linked machine. `None` leaves it to the
    /// local handlers. `request_cancel` stands in when no execution is current.
    pub(crate) async fn machine_call(
        &self,
        request: &CallToolRequestParams,
        request_cancel: &CancellationToken,
    ) -> Option<Result<CallToolResult, ErrorData>> {
        let proxy = self.remote.clone()?;
        let tool = request.name.as_ref();
        let arguments = request.arguments.clone().unwrap_or_default();
        // The execution's token is cancelled by the request's and by the app.
        let cancel = crate::execution::current().map_or_else(
            || request_cancel.clone(),
            |execution| execution.cancellation(),
        );

        if matches!(tool, "wait_for_approval" | "get_pending_execution") {
            let id = arguments.get("pending_id")?.as_str()?;
            let pending = proxy.pending.get(id)?;
            return Some(
                self.machine_approval_status(&proxy, pending, tool, arguments, &cancel)
                    .await,
            );
        }

        if LOCAL_FILTERS.contains(&tool) || !self.may_name_a_connection(tool) {
            return None;
        }

        let local_id = Uuid::parse_str(arguments.get("connection_id")?.as_str()?).ok()?;
        let is_local = self
            .state
            .profile_manager
            .read()
            .await
            .find_by_id(local_id)
            .is_some();
        if is_local {
            return None;
        }

        let connection_id = local_id.to_string();
        let judged = class::classify(tool, &arguments);

        let connection = match self
            .linked_connection(&proxy, local_id, tool, judged)
            .await?
        {
            Ok(connection) => connection,
            Err(error) => return Some(Err(error)),
        };

        let call = MachineCall {
            proxy: &proxy,
            connection,
            connection_id: connection_id.clone(),
            tool: tool.to_string(),
            arguments,
            cancel: &cancel,
        };

        Some(match (tool, judged) {
            ("execute_script", _) => Err(self
                .refuse_on_machine(&call, "script_on_linked_machine", SCRIPT_REFUSAL)
                .await),
            ("request_execution", _) => self.request_on_desktop(call).await,
            (_, Some((tool_id, classification))) => {
                self.forward(call, tool_id, classification).await
            }
            (_, None) => {
                let reason = format!(
                    "'{tool}' cannot be judged for a connection of a linked machine, so it is \
                     refused"
                );
                Err(self
                    .refuse_on_machine(&call, "tool_not_judged", &reason)
                    .await)
            }
        })
    }

    /// The machine's connection `local_id` names, over a link that can be
    /// used. `None` when no machine is known to have it; an error is a refusal
    /// already recorded.
    async fn linked_connection(
        &self,
        proxy: &RemoteProxy,
        local_id: Uuid,
        tool: &str,
        judged: Option<(&str, ExecutionClassification)>,
    ) -> Option<Result<RemoteConnection, ErrorData>> {
        let (machine, code, reason) = match proxy.find(local_id).await {
            Ok(Some(connection)) => match &connection.link {
                Ok(_) => return Some(Ok(connection)),
                Err(error) => (
                    Some(connection.origin.machine_name.clone()),
                    "machine_not_linked",
                    error.to_string(),
                ),
            },
            Ok(None) => {
                let Seen::Machine(machine) = proxy.seen(local_id) else {
                    return None;
                };
                let reason = "this connection has no saved permissions here any more, or its \
                              machine is no longer linked";
                (
                    Some(machine),
                    "connection_not_mcp_enabled",
                    reason.to_string(),
                )
            }
            Err(error) => {
                let machine = match proxy.seen(local_id) {
                    Seen::Machine(machine) => Some(machine),
                    Seen::No => return None,
                    Seen::Unknown => None,
                };
                (machine, "linked_machines_unreadable", error.to_string())
            }
        };

        Some(Err(self
            .governance
            .refuse(Refusal {
                tool_id: tool,
                connection_id: &local_id.to_string(),
                machine: machine.as_deref(),
                classification: judged
                    .map_or(ExecutionClassification::AdminDestructive, |judged| judged.1),
                code,
                reason,
            })
            .await))
    }

    /// Whether `tool` may take a `connection_id`. A local tool that takes none
    /// is served here whatever else the client sends; a name no tool has is
    /// judged like the others, and refused.
    fn may_name_a_connection(&self, tool: &str) -> bool {
        self.tool_router.get(tool).is_none_or(|known| {
            known
                .input_schema
                .get("properties")
                .is_some_and(|properties| properties.get("connection_id").is_some())
        })
    }

    async fn refuse_on_machine(
        &self,
        call: &MachineCall<'_>,
        code: &'static str,
        reason: &str,
    ) -> ErrorData {
        self.governance
            .refuse(Refusal {
                tool_id: &call.tool,
                connection_id: &call.connection_id,
                machine: Some(&call.connection.origin.machine_name),
                classification: ExecutionClassification::AdminDestructive,
                code,
                reason: reason.to_string(),
            })
            .await
    }

    /// `request_execution` queues on this desktop and sends nothing.
    async fn request_on_desktop(&self, call: MachineCall<'_>) -> Result<CallToolResult, ErrorData> {
        let parsed =
            serde_json::from_value::<RequestExecutionParams>(Value::Object(call.arguments.clone()))
                .map_err(|error| error.to_string())
                .and_then(|params| {
                    let classification = Self::request_execution_classification(&params.tool_id)?;
                    Ok((params, classification))
                });

        let (params, classification) = match parsed {
            Ok((params, _)) if params.tool_id == "execute_script" => {
                return Err(self
                    .refuse_on_machine(&call, "script_on_linked_machine", SCRIPT_REFUSAL)
                    .await);
            }
            Ok(parsed) => parsed,
            Err(reason) => {
                return Err(self
                    .refuse_on_machine(&call, "invalid_request_execution", &reason)
                    .await);
            }
        };
        let state = self.state.clone();
        let plan = ExecutionPlan {
            connection_id: call.connection_id.clone(),
            actor_id: state.client_id.clone(),
            tool_id: params.tool_id,
            classification,
            payload: params.params,
        };

        let facts = self.machine_facts(&call, None, AuditNotes::default());
        self.governance
            .authorize_and_execute_with(
                "request_execution",
                Some(&call.connection_id),
                classification,
                machine_binding(&call.connection),
                facts,
                |_approved| async move {
                    let result = Self::queue_requested_execution(state, plan).await?;
                    Ok((result, AuditDetails::default()))
                },
            )
            .await
    }

    async fn forward(
        &self,
        call: MachineCall<'_>,
        tool_id: &str,
        classification: ExecutionClassification,
    ) -> Result<CallToolResult, ErrorData> {
        let kept = call.connection.link.as_ref().ok().and_then(|link| {
            call.proxy
                .pending
                .kept_for(&call.connection_id, link, &call.tool, &call.arguments)
        });
        let notes = AuditNotes::default();
        let desktop_approval = kept
            .as_ref()
            .and_then(|pending| pending.desktop_approval.clone());
        let facts = self.machine_facts(&call, desktop_approval, Arc::clone(&notes));
        let connection_id = call.connection_id.clone();
        let binding = machine_binding(&call.connection);

        self.governance
            .authorize_and_execute_with(
                tool_id,
                Some(&connection_id),
                classification,
                binding,
                facts,
                |approved| async move {
                    let result = self.send(call, kept, approved, notes).await?;
                    Ok((result, AuditDetails::default()))
                },
            )
            .await
    }

    /// The desktop's rules for one call, from what was just read.
    fn machine_facts(
        &self,
        call: &MachineCall<'_>,
        kept_approval: Option<String>,
        notes: AuditNotes,
    ) -> ConnectionFacts {
        let client_id = policy_actor_id(&self.state.client_id);
        let assignments = call
            .connection
            .governance
            .policy_bindings
            .iter()
            .map(|binding| ConnectionPolicyAssignment {
                actor_id: binding.actor_id.clone(),
                scope: PolicyBindingScope {
                    connection_id: call.connection_id.clone(),
                },
                role_ids: binding.role_ids.clone(),
                policy_ids: binding.policy_ids.clone(),
            })
            .collect();

        ConnectionFacts {
            mcp_enabled: call.connection.allows(client_id),
            // Read-only and the environment are the machine's to enforce.
            read_only: false,
            environment_decision: EnvironmentDecision::Allow,
            environment: None,
            remote: Some(RemoteRules {
                machine: call.connection.origin.machine_name.clone(),
                assignments,
                kept_approval,
                notes,
            }),
        }
    }

    /// Sends an authorized call to the machine under its own connection id.
    async fn send(
        &self,
        mut call: MachineCall<'_>,
        kept: Option<MachinePending>,
        approved: Option<String>,
        notes: AuditNotes,
    ) -> Result<CallToolResult, ErrorData> {
        let route = Route {
            connection: &call.connection,
            client_id: policy_actor_id(&self.state.client_id),
            cancel: call.cancel,
        };

        if let Some(kept) = &kept
            && let Some(waiting) = self.settle_kept_approval(call.proxy, &route, kept).await?
        {
            note_waiting(&notes);
            return Ok(waiting);
        }

        let origin = &call.connection.origin;
        let original = call.arguments.clone();
        call.arguments
            .insert("connection_id".to_string(), json!(origin.profile_id));
        let swap = IdSwap {
            theirs: &origin.profile_id,
            ours: &call.connection_id,
        };

        let result = call
            .proxy
            .call(&route, &call.tool, std::mem::take(&mut call.arguments))
            .await
            .map_err(|error| relay::error(error, std::slice::from_ref(&swap)))?;

        let link = call.connection.link.clone()?;
        let queued = queued_on_machine(&result).map_err(|_| {
            ErrorData::internal_error(
                format!(
                    "machine '{}' asked for approval in a form this version cannot read",
                    origin.machine_name
                ),
                None,
            )
        })?;
        let Some((machine_pending_id, classification)) = queued else {
            call.proxy
                .pending
                .ran(&call.connection_id, &link, &call.tool, &original);
            return Ok(relay::result(result, &swap));
        };

        let pending = call.proxy.pending.record(MachinePending {
            id: Uuid::new_v4().to_string(),
            machine_pending_id,
            machine_name: origin.machine_name.clone(),
            connection_id: call.connection_id.clone(),
            profile_id: origin.profile_id.clone(),
            link,
            tool: call.tool.clone(),
            arguments: original,
            classification,
            // A kept approval was used up by this call and is not carried on.
            desktop_approval: approved.filter(|_| kept.is_none()),
        });
        note_waiting(&notes);
        Ok(waiting_on_machine(&pending))
    }
}

/// Marks the execution event of a call the machine queued instead of running.
fn note_waiting(notes: &AuditNotes) {
    let mut notes = notes
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    notes.insert(
        "machine_status".to_string(),
        json!("waiting_for_approval_on_machine"),
    );
}

fn machine_binding(connection: &RemoteConnection) -> CallBinding {
    let mut binding = CallBinding::default();
    binding
        .target
        .insert("machine".to_string(), json!(connection.origin.machine_name));
    binding
}
