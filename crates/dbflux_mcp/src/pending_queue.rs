//! The pending-approvals queue as a value that can leave the runtime.
//!
//! [`PendingQueue`] holds only a clone of the shared store handle, so it is
//! `Send` and a caller can run the store part of a read or a decision on a
//! background thread while the [`McpRuntime`](crate::McpRuntime) stays on its
//! owner. The bookkeeping of a decision (audit row, event) runs afterwards
//! through [`McpRuntime::record_decision`](crate::McpRuntime::record_decision).

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use dbflux_approval::{ApprovalService, PendingExecutionStore};
use dbflux_core::observability::{
    EventCategory, EventOrigin, EventOutcome, EventRecord, EventSeverity,
    actions::{MCP_APPROVE_EXECUTION, MCP_REJECT_EXECUTION},
};

use crate::governance_service::{GovernanceError, PendingExecutionDetail, PendingExecutionSummary};
use crate::handlers::approval as approval_handler;

/// A decision about one pending execution, with what its audit row needs.
#[derive(Debug, Clone)]
pub enum PendingDecision {
    Approve {
        pending_id: String,
        approver_actor_id: String,
        origin: EventOrigin,
    },
    Reject {
        pending_id: String,
        rejector_actor_id: String,
        reason: Option<String>,
        origin: EventOrigin,
    },
}

impl PendingDecision {
    pub fn pending_id(&self) -> &str {
        match self {
            Self::Approve { pending_id, .. } | Self::Reject { pending_id, .. } => pending_id,
        }
    }
}

/// A decision the store accepted, carrying the audit event to record for it.
#[derive(Debug)]
pub struct DecidedExecution {
    pub(crate) event: EventRecord,
    pub(crate) status: &'static str,
}

/// A clone of the handle to the pending-approvals store with the read and
/// decision logic the runtime uses.
#[derive(Clone)]
pub struct PendingQueue {
    store: Arc<dyn PendingExecutionStore>,
}

impl PendingQueue {
    pub fn new(store: Arc<dyn PendingExecutionStore>) -> Self {
        Self { store }
    }

    fn service(&self) -> ApprovalService {
        ApprovalService::new(Arc::clone(&self.store))
    }

    pub fn list(&self) -> Result<Vec<PendingExecutionSummary>, GovernanceError> {
        let entries = self
            .service()
            .list_pending()
            .map_err(|e| GovernanceError::Operation(e.to_string()))?
            .into_iter()
            .map(|pending| summary_of(&pending))
            .collect();

        Ok(entries)
    }

    pub fn get(&self, pending_id: &str) -> Result<PendingExecutionDetail, GovernanceError> {
        let pending_id = uuid::Uuid::parse_str(pending_id)
            .map_err(|_| GovernanceError::Validation("invalid pending id".to_string()))?;

        let pending = self
            .service()
            .list_pending()
            .map_err(|e| GovernanceError::Operation(e.to_string()))?
            .into_iter()
            .find(|pending| pending.id == pending_id)
            .ok_or_else(|| GovernanceError::NotFound {
                resource: format!("pending execution {pending_id}"),
            })?;

        Ok(PendingExecutionDetail {
            summary: summary_of(&pending),
            plan: pending.plan.payload,
        })
    }

    /// The store part of a decision: reads the entry, writes the decision and
    /// returns the audit event to record. Nothing is audited here, so a
    /// decision that loses to another one leaves no row.
    pub fn decide(&self, decision: PendingDecision) -> Result<DecidedExecution, GovernanceError> {
        match decision {
            PendingDecision::Approve {
                pending_id,
                approver_actor_id,
                origin,
            } => self.approve(&pending_id, &approver_actor_id, origin),
            PendingDecision::Reject {
                pending_id,
                rejector_actor_id,
                reason,
                origin,
            } => self.reject(&pending_id, &rejector_actor_id, reason.as_deref(), origin),
        }
    }

    fn approve(
        &self,
        pending_id: &str,
        approver_actor_id: &str,
        origin: EventOrigin,
    ) -> Result<DecidedExecution, GovernanceError> {
        let mut service = self.service();
        let pending = approval_handler::get_pending_execution(&service, pending_id)
            .map_err(|error| GovernanceError::Operation(error.to_string()))?;
        let replay_plan = &pending.plan;

        let event = EventRecord::new(
            now_epoch_ms(),
            EventSeverity::Info,
            EventCategory::Mcp,
            EventOutcome::Success,
        )
        .with_typed_action(MCP_APPROVE_EXECUTION)
        .with_origin(origin)
        .with_summary(format!(
            "MCP execution approved: tool={} requester={} approver={}",
            replay_plan.tool_id, replay_plan.actor_id, approver_actor_id
        ))
        .with_actor_id(approver_actor_id)
        .with_object_ref("pending_execution", pending_id)
        .with_connection_context(
            &replay_plan.connection_id,
            "", // database_name not available
            "", // driver_id not available
        )
        .with_details_json(
            serde_json::json!({
                "requested_by": replay_plan.actor_id,
                "approved_by": approver_actor_id,
                "tool_id": replay_plan.tool_id,
            })
            .to_string(),
        );

        approval_handler::approve_execution(&mut service, pending_id)
            .map_err(|error| GovernanceError::Operation(error.to_string()))?;

        Ok(DecidedExecution {
            event,
            status: "approved",
        })
    }

    fn reject(
        &self,
        pending_id: &str,
        rejector_actor_id: &str,
        reason: Option<&str>,
        origin: EventOrigin,
    ) -> Result<DecidedExecution, GovernanceError> {
        let mut service = self.service();
        let pending = approval_handler::get_pending_execution(&service, pending_id)
            .map_err(|error| GovernanceError::Operation(error.to_string()))?;
        let pending_plan = &pending.plan;
        let given_reason = dbflux_approval::normalize_rejection_reason(reason);
        let rejection_reason = given_reason.as_deref().unwrap_or("rejected by approver");

        let event = EventRecord::new(
            now_epoch_ms(),
            EventSeverity::Warn,
            EventCategory::Mcp,
            EventOutcome::Failure,
        )
        .with_typed_action(MCP_REJECT_EXECUTION)
        .with_origin(origin)
        .with_summary(format!(
            "MCP execution rejected: tool={} requester={} rejector={}",
            pending_plan.tool_id, pending_plan.actor_id, rejector_actor_id
        ))
        .with_actor_id(rejector_actor_id)
        .with_object_ref("pending_execution", pending_id)
        .with_connection_context(
            &pending_plan.connection_id,
            "", // database_name not available
            "", // driver_id not available
        )
        .with_error("rejected", rejection_reason)
        .with_details_json(
            serde_json::json!({
                "requested_by": pending_plan.actor_id,
                "rejected_by": rejector_actor_id,
                "tool_id": pending_plan.tool_id,
                "reason": rejection_reason,
            })
            .to_string(),
        );

        // The rejection is written first, as in the approve path: a rejection
        // that loses to another decision must not leave an audit row for a
        // change that never happened.
        approval_handler::reject_execution(&mut service, pending_id, given_reason.as_deref())
            .map_err(|error| GovernanceError::Operation(error.to_string()))?;

        Ok(DecidedExecution {
            event,
            status: "rejected",
        })
    }
}

fn summary_of(pending: &dbflux_approval::PendingExecution) -> PendingExecutionSummary {
    PendingExecutionSummary {
        id: pending.id.to_string(),
        actor_id: pending.plan.actor_id.clone(),
        connection_id: pending.plan.connection_id.clone(),
        tool_id: pending.plan.tool_id.clone(),
        classification: pending.plan.classification,
        status: format!("{:?}", pending.status).to_ascii_lowercase(),
        created_at_epoch_ms: pending.created_at,
    }
}

fn now_epoch_ms() -> i64 {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();

    duration.as_millis() as i64
}
