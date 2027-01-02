//! Approvals a machine asks for, known here by ids of this desktop.

use std::sync::{Mutex, MutexGuard, PoisonError};

use dbflux_mcp::server::authorization::APPROVAL_REQUIRED_CODE;
use dbflux_mcp::server::request_context::policy_actor_id;
use dbflux_policy::ExecutionClassification;
use rmcp::{
    ErrorData,
    model::{CallToolResult, ContentBlock},
};
use serde_json::{Map, Value, json};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::relay::{self, IdSwap};
use super::session::{CallError, Route};
use super::{RemoteConnection, RemoteError, RemoteProxy};
use crate::governance::{AuditDetails, CallBinding, Refusal};
use crate::server::DbFluxServer;

/// A request a machine queued for its own approval.
#[derive(Debug, Clone)]
pub(super) struct MachinePending {
    /// The id the client of this server knows it by.
    pub id: String,
    pub machine_pending_id: String,
    pub machine_name: String,
    /// This desktop's id of the connection, and the machine's.
    pub connection_id: String,
    pub profile_id: String,
    pub link: String,
    pub tool: String,
    pub arguments: Map<String, Value>,
    pub classification: String,
    /// The approval a person gave on this desktop before the call was first
    /// sent. It answers this desktop's approval step once, for this request.
    pub desktop_approval: Option<String>,
}

/// The most requests kept. Dropping one only means the person is asked again.
const MAX_MACHINE_REQUESTS: usize = 64;

/// The requests machines are waiting on, oldest first.
#[derive(Default)]
pub(super) struct MachinePendings(Mutex<Vec<MachinePending>>);

impl MachinePendings {
    fn entries(&self) -> MutexGuard<'_, Vec<MachinePending>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keeps `pending`, unless this request of the machine is already known:
    /// then that entry stays, with the desktop approval it keeps.
    pub(super) fn record(&self, pending: MachinePending) -> MachinePending {
        let mut entries = self.entries();

        let known = entries.iter_mut().find(|entry| {
            entry.is_call(
                &pending.connection_id,
                &pending.link,
                &pending.tool,
                &pending.arguments,
            ) && entry.machine_pending_id == pending.machine_pending_id
        });
        if let Some(known) = known {
            known.desktop_approval = known.desktop_approval.take().or(pending.desktop_approval);
            return known.clone();
        }

        if entries.len() >= MAX_MACHINE_REQUESTS {
            entries.remove(0);
        }
        entries.push(pending.clone());
        pending
    }

    pub(super) fn get(&self, id: &str) -> Option<MachinePending> {
        self.entries().iter().find(|entry| entry.id == id).cloned()
    }

    /// Removes the entry; `false` when another call already did.
    pub(super) fn take(&self, id: &str) -> bool {
        let mut entries = self.entries();
        let before = entries.len();
        entries.retain(|entry| entry.id != id);
        entries.len() != before
    }

    /// Forgets the requests of a call that ran.
    pub(super) fn ran(
        &self,
        connection_id: &str,
        link: &str,
        tool: &str,
        arguments: &Map<String, Value>,
    ) {
        self.entries()
            .retain(|entry| !entry.is_call(connection_id, link, tool, arguments));
    }

    /// The request that keeps a desktop approval for exactly this call.
    pub(super) fn kept_for(
        &self,
        connection_id: &str,
        link: &str,
        tool: &str,
        arguments: &Map<String, Value>,
    ) -> Option<MachinePending> {
        self.entries()
            .iter()
            .find(|entry| {
                entry.desktop_approval.is_some()
                    && entry.is_call(connection_id, link, tool, arguments)
            })
            .cloned()
    }
}

impl MachinePending {
    fn is_call(
        &self,
        connection_id: &str,
        link: &str,
        tool: &str,
        arguments: &Map<String, Value>,
    ) -> bool {
        self.connection_id == connection_id
            && self.link == link
            && self.tool == tool
            && self.arguments == *arguments
    }
}

/// Where a request on the machine stands, as its answer says.
pub(super) fn status_of(result: &CallToolResult) -> Option<String> {
    answer_of(result)?
        .get("status")?
        .as_str()
        .map(str::to_string)
}

fn answer_of(result: &CallToolResult) -> Option<Value> {
    let text = &result.content.first()?.as_text()?.text;
    serde_json::from_str(text).ok()
}

/// A machine said it queued a call and gave no id to follow it by.
#[derive(Debug)]
pub(super) struct NoPendingId;

/// The machine's pending id and class, when it queued the call instead of
/// running it.
pub(super) fn queued_on_machine(
    result: &CallToolResult,
) -> Result<Option<(String, String)>, NoPendingId> {
    let queued = result.structured_content.as_ref().filter(|content| {
        content.get("code").and_then(Value::as_str) == Some(APPROVAL_REQUIRED_CODE)
    });
    let Some(content) = queued else {
        return Ok(None);
    };

    let pending_id = content
        .get("pending_id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or(NoPendingId)?
        .to_string();
    let classification = content
        .get("classification")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    Ok(Some((pending_id, classification)))
}

/// The answer for a call waiting on a machine. It is written here, so nothing
/// of the machine's answer reads as a pending execution of this desktop.
pub(super) fn waiting_on_machine(pending: &MachinePending) -> CallToolResult {
    let MachinePending {
        id,
        machine_name,
        tool,
        classification,
        ..
    } = pending;

    let message = format!(
        "Waiting for approval on machine '{machine_name}': '{tool}' is queued there as pending \
         execution {id}; it has NOT run. Tell the user to approve it in DBFlux, in the view of \
         machine '{machine_name}'; never call approve_execution or reject_execution. Call \
         wait_for_approval with {{\"pending_id\": \"{id}\"}}, and again while the status is \
         'still_pending'. When the status is 'approved', repeat this exact call once: the same \
         tool with identical arguments. On 'rejected' or 'expired', do not retry unchanged."
    );

    CallToolResult::structured(json!({
        "code": APPROVAL_REQUIRED_CODE,
        "status": "pending",
        "message": message,
        "pending_id": id,
        "approver_machine": machine_name,
        "tool_id": tool,
        "classification": classification,
        "next_action": "call_wait_for_approval_then_repeat_identical_call_when_approved",
        "wait_tool": "wait_for_approval",
        "status_tool": "get_pending_execution",
    }))
}

impl DbFluxServer {
    /// Serves `wait_for_approval` and `get_pending_execution` for a request a
    /// machine queued.
    pub(super) async fn machine_approval_status(
        &self,
        proxy: &RemoteProxy,
        pending: MachinePending,
        tool: &str,
        arguments: Map<String, Value>,
        cancel: &CancellationToken,
    ) -> Result<CallToolResult, ErrorData> {
        let client_id = policy_actor_id(&self.state.client_id);
        let connection = self.connection_of(proxy, &pending, tool, client_id).await?;

        let mut binding = CallBinding::default();
        binding
            .target
            .insert("machine".to_string(), json!(pending.machine_name));

        self.governance
            .authorize_and_execute_bound(
                tool,
                None,
                ExecutionClassification::Read,
                binding,
                || async move {
                    let route = Route {
                        connection: &connection,
                        client_id,
                        cancel,
                    };
                    let result = ask_machine(proxy, &pending, &route, tool, arguments).await?;
                    Ok((result, AuditDetails::default()))
                },
            )
            .await
    }

    /// The connection of `pending`, if this client may still use it over the
    /// link the request was made on.
    async fn connection_of(
        &self,
        proxy: &RemoteProxy,
        pending: &MachinePending,
        tool: &str,
        client_id: &str,
    ) -> Result<RemoteConnection, ErrorData> {
        let found = match Uuid::parse_str(&pending.connection_id) {
            Ok(local_id) => proxy.find(local_id).await,
            Err(error) => Err(RemoteError::Unreadable(error.to_string())),
        };

        let (code, reason) = match found {
            Err(error) => ("linked_machines_unreadable", error.to_string()),
            Ok(Some(connection)) if connection.link.as_ref() == Ok(&pending.link) => {
                if connection.allows(client_id) {
                    return Ok(connection);
                }
                (
                    "connection_not_mcp_enabled",
                    "this client is no longer allowed to use the connection of this request"
                        .to_string(),
                )
            }
            Ok(_) => (
                "machine_not_linked",
                "the machine was unlinked or linked again since this request".to_string(),
            ),
        };

        Err(self
            .governance
            .refuse(Refusal {
                tool_id: tool,
                connection_id: &pending.connection_id,
                machine: Some(&pending.machine_name),
                classification: ExecutionClassification::Read,
                code,
                reason,
            })
            .await)
    }

    /// Whether the request a desktop approval was kept for is approved on the
    /// machine. `Ok(Some(..))` answers the call without sending it; `Ok(None)`
    /// consumed the kept approval and the call may be sent.
    pub(super) async fn settle_kept_approval(
        &self,
        proxy: &RemoteProxy,
        route: &Route<'_>,
        kept: &MachinePending,
    ) -> Result<Option<CallToolResult>, ErrorData> {
        let mut arguments = Map::new();
        arguments.insert("pending_id".to_string(), json!(kept.machine_pending_id));

        let answer = proxy.call(route, "get_pending_execution", arguments).await;
        let status = match answer {
            Ok(result) => status_of(&result),
            Err(CallError::Machine(_)) => None,
            // The approval stays kept: nothing is known about the request.
            Err(CallError::Lost) => {
                return Err(ErrorData::internal_error(
                    "the machine could not be asked about the approval; the call was not sent",
                    None,
                ));
            }
            Err(error) => return Err(relay::error(error, &[])),
        };

        match status.as_deref() {
            Some("pending") => Ok(Some(waiting_on_machine(kept))),
            Some("approved") if proxy.pending.take(&kept.id) => Ok(None),
            other => {
                proxy.pending.take(&kept.id);
                let reason = match other {
                    Some("approved") => "is no longer kept here: it was already used, or dropped",
                    Some("rejected") => "was rejected on the machine",
                    Some("expired") => "expired on the machine",
                    _ => "is no longer known to the machine",
                };
                Err(ErrorData::invalid_request(
                    format!(
                        "pending execution {} {reason}; the call was not sent. Repeating it asks \
                         for approval again",
                        kept.id
                    ),
                    None,
                ))
            }
        }
    }
}

fn unreadable_answer(pending: &MachinePending) -> ErrorData {
    ErrorData::internal_error(
        format!(
            "machine '{}' answered about the request in a form this version cannot read",
            pending.machine_name
        ),
        None,
    )
}

/// Asks the machine about `pending` and answers with this desktop's ids.
async fn ask_machine(
    proxy: &RemoteProxy,
    pending: &MachinePending,
    route: &Route<'_>,
    tool: &str,
    mut arguments: Map<String, Value>,
) -> Result<CallToolResult, ErrorData> {
    arguments.insert("pending_id".to_string(), json!(pending.machine_pending_id));
    let swaps = [
        IdSwap {
            theirs: &pending.machine_pending_id,
            ours: &pending.id,
        },
        IdSwap {
            theirs: &pending.profile_id,
            ours: &pending.connection_id,
        },
    ];

    let result = proxy
        .call(route, tool, arguments)
        .await
        .map_err(|error| relay::error(error, &swaps))?;

    let mut answer = answer_of(&result).ok_or_else(|| unreadable_answer(pending))?;
    relay::everywhere(&mut answer, &swaps);
    if let Some(fields) = answer.as_object_mut() {
        fields.insert("machine".to_string(), json!(pending.machine_name));
    }
    if matches!(
        status_of(&result).as_deref(),
        Some("rejected" | "expired" | "not_found")
    ) {
        proxy.pending.take(&pending.id);
    }

    Ok(CallToolResult::success(vec![ContentBlock::text(format!(
        "{answer:#}"
    ))]))
}
