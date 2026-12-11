//! Approvals and the audit trail: what the operator decides about the
//! executions agents queued, and what it reads back (C11).

use dbflux_audit::query::AuditQueryFilter;
use dbflux_core::observability::EventOrigin;
use dbflux_ipc::daemon_socket::error_code;
use dbflux_ipc::daemon_socket::{AuditEventSummary, MAX_AUDIT_EVENTS, PendingApprovalSummary};

use super::audit::operator_actor;
use super::{ChannelError, OperatorServer};

/// What the operator decided about one pending execution: the decision is its
/// own fact, never something to infer from a reason being present or absent.
pub(super) enum PendingDecision {
    Approve,
    Reject { reason: Option<String> },
}

impl OperatorServer {
    pub(super) async fn list_pending_approvals(
        &self,
    ) -> Result<Vec<PendingApprovalSummary>, ChannelError> {
        let runtime = self.state.runtime.read().await;
        let pending = runtime
            .approval_service()
            .list_pending()
            .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?;
        Ok(pending
            .iter()
            .map(|entry| PendingApprovalSummary {
                pending_id: entry.id.to_string(),
                actor_id: entry.plan.actor_id.clone(),
                connection_id: entry.plan.connection_id.clone(),
                tool_id: entry.plan.tool_id.clone(),
                classification: format!("{:?}", entry.plan.classification),
                status: format!("{:?}", entry.status).to_lowercase(),
                created_at_epoch_ms: entry.created_at,
            })
            .collect())
    }

    /// Approves or rejects one pending execution through the runtime, which
    /// writes the decision's own audit row naming the operator as the
    /// approver (C11). The decision is its own fact: a rejection without a
    /// reason is a rejection, never an approval with no comment.
    pub(super) async fn decide_execution(
        &self,
        uid: u32,
        pending_id: &str,
        decision: PendingDecision,
    ) -> Result<String, ChannelError> {
        let approver = operator_actor(uid);
        let mut runtime = self.state.runtime.write().await;
        let outcome = match decision {
            PendingDecision::Approve => runtime
                .approve_pending_execution_with_origin_mut(
                    pending_id,
                    &approver,
                    EventOrigin::local(),
                )
                .map_err(|error| governance_error(pending_id, error))?,
            PendingDecision::Reject { reason } => runtime
                .reject_pending_execution_with_origin_mut(
                    pending_id,
                    &approver,
                    reason.as_deref(),
                    EventOrigin::local(),
                )
                .map_err(|error| governance_error(pending_id, error))?,
        };
        Ok(outcome.status)
    }

    pub(super) async fn read_audit(
        &self,
        limit: u32,
    ) -> Result<Vec<AuditEventSummary>, ChannelError> {
        let limit = limit.clamp(1, MAX_AUDIT_EVENTS) as usize;
        let runtime = self.state.runtime.read().await;
        let filter = AuditQueryFilter {
            limit: Some(limit),
            ..AuditQueryFilter::default()
        };
        let events = runtime
            .audit_service()
            .query_extended(&filter)
            .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?;
        let mut summaries: Vec<AuditEventSummary> = events
            .iter()
            .map(|event| AuditEventSummary {
                created_at_epoch_ms: event.created_at_epoch_ms,
                level: event.level.clone(),
                category: event.category.clone(),
                action: event.action.clone(),
                actor_id: Some(event.actor_id.clone()),
                outcome: event.outcome.clone(),
                summary: event.summary.clone(),
                error_code: event.error_code.clone(),
                object_type: event.object_type.clone(),
                object_id: event.object_id.clone(),
                correlation_id: event.correlation_id.clone(),
            })
            .collect();
        summaries.sort_by_key(|event| std::cmp::Reverse(event.created_at_epoch_ms));
        summaries.truncate(limit);
        Ok(summaries)
    }
}

fn governance_error(pending_id: &str, error: impl std::fmt::Display) -> ChannelError {
    let message = error.to_string();
    if message.contains("not found") {
        ChannelError::new(
            error_code::PENDING_NOT_FOUND,
            format!("no pending execution {pending_id}"),
        )
    } else {
        ChannelError::new(error_code::APPROVAL_FAILED, message)
    }
}
