//! Approvals and the audit trail: what the operator decides about the
//! executions agents queued, and what it reads back (C11).

use std::sync::Arc;

use dbflux_audit::query::AuditQueryFilter;
use dbflux_core::observability::EventOrigin;
use dbflux_ipc::daemon_socket::error_code;
use dbflux_ipc::daemon_socket::{AuditEventSummary, MAX_AUDIT_EVENTS, PendingApprovalSummary};

use dbflux_mcp::PendingDecision as McpDecision;

use super::audit::{self, operator_actor};
use super::{ChannelError, OperatorServer};

/// What the operator decided about one pending execution: the decision is its
/// own fact, never something to infer from a reason being present or absent.
pub(super) enum PendingDecision {
    Approve,
    Reject { reason: Option<String> },
}

/// Which half of a decision failed.
enum DecisionFailure {
    /// The approval store refused or could not take the decision.
    NotDecided(dbflux_mcp::GovernanceError),
    /// The decision was taken and its audit row was not written.
    NotAudited(String),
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
        Ok(pending.iter().map(summary_of).collect())
    }

    /// Approves or rejects one pending execution. The decision is written to
    /// the approval store first, and the audit row naming the operator as the
    /// approver is written next (C11): a row that cannot be written within its
    /// bound reports the decision as failed with `audit_unavailable`, saying
    /// that the decision itself was already applied — the store has no way to
    /// take a decision back, so the reply tells the operator the truth instead
    /// of leaving them to approve twice.
    ///
    /// The decision is its own fact: a rejection without a reason is a
    /// rejection, never an approval with no comment.
    pub(super) async fn decide_execution(
        &self,
        uid: u32,
        pending_id: &str,
        decision: PendingDecision,
    ) -> Result<String, ChannelError> {
        let approver = operator_actor(uid);
        let request = match decision {
            PendingDecision::Approve => McpDecision::Approve {
                pending_id: pending_id.to_string(),
                approver_actor_id: approver,
                origin: EventOrigin::local(),
            },
            PendingDecision::Reject { reason } => McpDecision::Reject {
                pending_id: pending_id.to_string(),
                rejector_actor_id: approver,
                reason,
                origin: EventOrigin::local(),
            },
        };

        let mut runtime = Arc::clone(&self.state.runtime).write_owned().await;
        let queue = runtime.pending_queue();
        let decided = tokio::time::timeout(
            audit::AUDIT_WRITE_BOUND,
            tokio::task::spawn_blocking(move || {
                let decided = queue.decide(request).map_err(DecisionFailure::NotDecided)?;
                runtime
                    .record_decision(decided)
                    .map(|outcome| outcome.status)
                    .map_err(|error| DecisionFailure::NotAudited(error.to_string()))
            }),
        )
        .await;

        self.events.nudge();
        match decided {
            Ok(Ok(Ok(status))) => Ok(status),
            Ok(Ok(Err(DecisionFailure::NotDecided(error)))) => {
                Err(governance_error(pending_id, error))
            }
            Ok(Ok(Err(DecisionFailure::NotAudited(reason)))) => Err(ChannelError::new(
                error_code::AUDIT_UNAVAILABLE,
                format!(
                    "the decision on {pending_id} was applied but its audit row could not be \
                     written, so it is reported as failed: {reason}"
                ),
            )),
            Ok(Err(join_error)) => Err(ChannelError::new(
                error_code::INTERNAL,
                join_error.to_string(),
            )),
            Err(_) => Err(ChannelError::new(
                error_code::AUDIT_UNAVAILABLE,
                format!(
                    "the decision on {pending_id} did not finish within {} ms; it may or may \
                     not have been applied and recorded, so it is reported as failed",
                    audit::AUDIT_WRITE_BOUND.as_millis()
                ),
            )),
        }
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

/// The summary a list and an event report one pending execution as: ids, the
/// tool, its classification and its status, and nothing of its payload.
pub(super) fn summary_of(entry: &dbflux_approval::PendingExecution) -> PendingApprovalSummary {
    PendingApprovalSummary {
        pending_id: entry.id.to_string(),
        actor_id: entry.plan.actor_id.clone(),
        connection_id: entry.plan.connection_id.clone(),
        tool_id: entry.plan.tool_id.clone(),
        classification: format!("{:?}", entry.plan.classification),
        status: format!("{:?}", entry.status).to_lowercase(),
        created_at_epoch_ms: entry.created_at,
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
