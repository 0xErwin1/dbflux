use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use thiserror::Error;
use uuid::Uuid;

use crate::store::{
    ExecutionPlan, PendingExecution, PendingExecutionStore, PendingStatus, PendingStoreError,
    approval_matches_plan,
};

/// Default approval TTL: 24 hours in milliseconds.
pub const DEFAULT_APPROVAL_TTL_MS: i64 = 86_400_000;

/// Most pending, unexpired approvals one actor may have queued at once.
pub const MAX_PENDING_PER_ACTOR: usize = 20;

/// Longest rejection reason kept, in characters. Longer reasons are truncated.
pub const MAX_REJECTION_REASON_CHARS: usize = 500;

/// Trims the reason a person typed when rejecting, drops it when blank and
/// caps it at [`MAX_REJECTION_REASON_CHARS`] characters.
pub fn normalize_rejection_reason(reason: Option<&str>) -> Option<String> {
    let trimmed = reason?.trim();

    if trimmed.is_empty() {
        return None;
    }

    Some(
        trimmed
            .chars()
            .take(MAX_REJECTION_REASON_CHARS)
            .collect::<String>()
            .trim_end()
            .to_string(),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalDecision {
    Approve,
    Reject,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApprovedExecution {
    pub pending: PendingExecution,
    pub replay_plan: ExecutionPlan,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RejectedExecution {
    pub pending: PendingExecution,
}

#[derive(Debug, Error)]
pub enum ApprovalError {
    #[error("pending execution not found: {0}")]
    PendingNotFound(Uuid),
    #[error("pending execution is not in pending state: {0}")]
    InvalidTransition(Uuid),
    #[error(
        "per-actor limit of {limit} pending approvals reached for '{actor_id}': \
         resolve or wait for expiry of existing pending approvals before requesting more"
    )]
    PendingLimitReached { actor_id: String, limit: usize },
    #[error(transparent)]
    Store(#[from] PendingStoreError),
}

pub struct ApprovalService {
    store: Arc<dyn PendingExecutionStore>,
    ttl_ms: i64,
}

impl ApprovalService {
    pub fn new(store: Arc<dyn PendingExecutionStore>) -> Self {
        Self {
            store,
            ttl_ms: DEFAULT_APPROVAL_TTL_MS,
        }
    }

    /// Creates an `ApprovalService` with a custom TTL for pending executions.
    pub fn with_ttl(store: Arc<dyn PendingExecutionStore>, ttl_ms: i64) -> Self {
        Self { store, ttl_ms }
    }

    /// Returns a clone of the handle to the queue this service works on.
    ///
    /// Another owner that holds it reads and writes the same pending
    /// executions as the service, so a request made through either side is
    /// visible to the other.
    pub fn store(&self) -> Arc<dyn PendingExecutionStore> {
        Arc::clone(&self.store)
    }

    /// Sets the TTL for newly created pending executions.
    pub fn set_ttl_ms(&mut self, ttl_ms: i64) {
        self.ttl_ms = ttl_ms;
    }

    pub fn request_execution(
        &mut self,
        plan: &ExecutionPlan,
    ) -> Result<PendingExecution, ApprovalError> {
        let pending = self.store.list_pending()?;

        if let Some(existing) = pending
            .iter()
            .find(|entry| approval_matches_plan(&entry.plan, plan))
        {
            return Ok(existing.clone());
        }

        let queued_for_actor = pending
            .iter()
            .filter(|entry| entry.plan.actor_id == plan.actor_id)
            .count();

        if queued_for_actor >= MAX_PENDING_PER_ACTOR {
            return Err(ApprovalError::PendingLimitReached {
                actor_id: plan.actor_id.clone(),
                limit: MAX_PENDING_PER_ACTOR,
            });
        }

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        let expires_at = Some(now_ms + self.ttl_ms);
        Ok(self.store.create_pending(plan, expires_at)?)
    }

    pub fn list_pending(&self) -> Result<Vec<PendingExecution>, ApprovalError> {
        Ok(self.store.list_pending()?)
    }

    /// Returns the execution with `pending_id` whatever its status, so a
    /// requester can learn that it was rejected and why.
    pub fn get_execution(
        &self,
        pending_id: Uuid,
    ) -> Result<Option<PendingExecution>, ApprovalError> {
        Ok(self.store.get_execution(pending_id)?)
    }

    /// Uses the approval granted for `plan`, if one exists, so it cannot
    /// authorize a second call.
    pub fn consume_approved(
        &mut self,
        plan: &ExecutionPlan,
    ) -> Result<Option<PendingExecution>, ApprovalError> {
        Ok(self.store.consume_approved(plan)?)
    }

    /// The approval [`Self::consume_approved`] would use for `plan`, without
    /// using it.
    pub fn find_approved(
        &self,
        plan: &ExecutionPlan,
    ) -> Result<Option<PendingExecution>, ApprovalError> {
        Ok(self.store.find_approved(plan)?)
    }

    /// Removes rejected, consumed and expired rows from the store.
    pub fn purge_terminal_and_expired(&mut self, now_ms: i64) -> Result<usize, ApprovalError> {
        Ok(self.store.purge_terminal_and_expired(now_ms)?)
    }

    pub fn approve(&mut self, pending_id: Uuid) -> Result<ApprovedExecution, ApprovalError> {
        let updated = self
            .store
            .decide_pending(pending_id, PendingStatus::Approved, None)?
            .ok_or(ApprovalError::PendingNotFound(pending_id))?;

        Ok(ApprovedExecution {
            replay_plan: updated.plan.clone(),
            pending: updated,
        })
    }

    /// Rejects a pending execution. The reason is normalized with
    /// [`normalize_rejection_reason`] and stored so the requester can read it.
    pub fn reject(
        &mut self,
        pending_id: Uuid,
        reason: Option<&str>,
    ) -> Result<RejectedExecution, ApprovalError> {
        let reason = normalize_rejection_reason(reason);
        let updated = self
            .store
            .decide_pending(pending_id, PendingStatus::Rejected, reason.as_deref())?
            .ok_or(ApprovalError::PendingNotFound(pending_id))?;

        Ok(RejectedExecution { pending: updated })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use dbflux_policy::ExecutionClassification;

    use crate::store::{ExecutionPlan, InMemoryPendingExecutionStore, PendingStatus};

    use super::ApprovalService;

    fn sample_plan() -> ExecutionPlan {
        ExecutionPlan {
            connection_id: "conn-a".to_string(),
            actor_id: "alice".to_string(),
            tool_id: "request_execution".to_string(),
            classification: ExecutionClassification::Write,
            payload: serde_json::json!({"query": "update users set active = true"}),
        }
    }

    fn service() -> ApprovalService {
        ApprovalService::new(Arc::new(InMemoryPendingExecutionStore::default()))
    }

    fn plan_for(actor_id: &str, index: usize) -> ExecutionPlan {
        ExecutionPlan {
            actor_id: actor_id.to_string(),
            payload: serde_json::json!({"query": format!("delete from t where id = {index}")}),
            ..sample_plan()
        }
    }

    #[test]
    fn identical_pending_request_returns_the_existing_entry() {
        let mut service = service();

        let first = service
            .request_execution(&sample_plan())
            .expect("first request should succeed");
        let second = service
            .request_execution(&sample_plan())
            .expect("identical request should succeed");

        assert_eq!(first.id, second.id);
        assert_eq!(service.list_pending().expect("list").len(), 1);
    }

    #[test]
    fn pending_request_is_not_deduplicated_across_actors_or_payloads() {
        let mut service = service();

        let first = service.request_execution(&sample_plan()).expect("first");
        let other_actor = service
            .request_execution(&plan_for("bob", 0))
            .expect("other actor");
        let other_payload = service
            .request_execution(&plan_for("alice", 1))
            .expect("other payload");

        assert_ne!(first.id, other_actor.id);
        assert_ne!(first.id, other_payload.id);
        assert_eq!(service.list_pending().expect("list").len(), 3);
    }

    #[test]
    fn request_beyond_the_per_actor_limit_is_rejected_without_affecting_others() {
        let mut service = service();

        for index in 0..super::MAX_PENDING_PER_ACTOR {
            service
                .request_execution(&plan_for("alice", index))
                .expect("request within the limit should succeed");
        }

        let result = service.request_execution(&plan_for("alice", super::MAX_PENDING_PER_ACTOR));
        let error = result.expect_err("the 21st distinct request must be rejected");
        assert!(matches!(
            error,
            super::ApprovalError::PendingLimitReached { limit: 20, .. }
        ));
        assert_eq!(
            error.to_string(),
            "per-actor limit of 20 pending approvals reached for 'alice': \
             resolve or wait for expiry of existing pending approvals before requesting more"
        );
        assert_eq!(service.list_pending().expect("list").len(), 20);

        service
            .request_execution(&plan_for("bob", 0))
            .expect("another actor is unaffected by alice's limit");

        service
            .request_execution(&plan_for("alice", 0))
            .expect("an identical request still returns the existing entry at the limit");
        assert_eq!(service.list_pending().expect("list").len(), 21);
    }

    #[test]
    fn expired_pending_entries_do_not_count_toward_the_limit() {
        let mut service = service();
        service.set_ttl_ms(1);

        for index in 0..super::MAX_PENDING_PER_ACTOR {
            service
                .request_execution(&plan_for("alice", index))
                .expect("request should succeed");
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
        service.set_ttl_ms(super::DEFAULT_APPROVAL_TTL_MS);

        service
            .request_execution(&plan_for("alice", 100))
            .expect("expired entries must not count");
    }

    #[test]
    fn request_takes_snapshot_for_exact_replay() {
        let mut service = service();

        let mut mutable_plan = sample_plan();
        let pending = service
            .request_execution(&mutable_plan)
            .expect("request_execution should succeed");
        mutable_plan.payload = serde_json::json!({"query": "drop table users"});

        let approved = service
            .approve(pending.id)
            .expect("approve should succeed for pending record");

        assert_eq!(approved.pending.status, PendingStatus::Approved);
        assert_eq!(
            approved.replay_plan.payload,
            serde_json::json!({"query": "update users set active = true"})
        );
    }

    #[test]
    fn reject_prevents_future_approval() {
        let mut service = service();

        let pending = service
            .request_execution(&sample_plan())
            .expect("request_execution should succeed");
        service
            .reject(pending.id, None)
            .expect("reject should succeed for pending record");

        let result = service.approve(pending.id);
        assert!(
            matches!(
                result,
                Err(super::ApprovalError::InvalidTransition(_))
                    | Err(super::ApprovalError::PendingNotFound(_))
            ),
            "expected approval to fail for a rejected record, got {:?}",
            result
        );
    }

    // W2: request_execution must set a non-null expires_at approximately 24h ahead.
    #[test]
    fn request_execution_sets_expires_at_24h_ahead() {
        use std::time::{SystemTime, UNIX_EPOCH};
        let mut service = service();

        let before_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;

        let pending = service
            .request_execution(&sample_plan())
            .expect("request_execution should succeed");

        let after_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;

        let expires = pending
            .expires_at
            .expect("expires_at must be set by request_execution");

        assert!(
            expires >= before_ms + super::DEFAULT_APPROVAL_TTL_MS,
            "expires_at must be at least 24h from before the call"
        );
        assert!(
            expires <= after_ms + super::DEFAULT_APPROVAL_TTL_MS,
            "expires_at must not be more than 24h from after the call"
        );
    }

    // S1: approving an expired pending id returns PendingNotFound.
    #[test]
    fn approve_expired_pending_returns_not_found() {
        let mut service = service();
        service.set_ttl_ms(1);

        let pending = service
            .request_execution(&sample_plan())
            .expect("request_execution should succeed");

        std::thread::sleep(std::time::Duration::from_millis(10));

        let result = service.approve(pending.id);
        assert!(
            matches!(result, Err(super::ApprovalError::PendingNotFound(_))),
            "expected PendingNotFound for expired entry, got {:?}",
            result
        );
    }

    // W2: a pending row with expires_at in the past is purged and not listed.
    #[test]
    fn purge_removes_expired_entries_from_list() {
        let store = InMemoryPendingExecutionStore::default();
        let mut service = ApprovalService::new(Arc::new(store));

        // Force TTL of 1ms so the row expires almost immediately.
        service.set_ttl_ms(1);

        let _pending = service
            .request_execution(&sample_plan())
            .expect("request_execution should succeed");

        // Sleep briefly so the entry expires.
        std::thread::sleep(std::time::Duration::from_millis(10));

        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;

        let purged = service
            .purge_terminal_and_expired(now_ms)
            .expect("purge should succeed");

        assert_eq!(purged, 1, "one expired entry should have been purged");

        let listed = service.list_pending().expect("list should succeed");
        assert!(
            listed.is_empty(),
            "expired entry must not appear after purge"
        );
    }

    #[test]
    fn approved_plan_is_consumed_once_and_rejected_plan_never() {
        let mut service = service();

        let approved = service
            .request_execution(&sample_plan())
            .expect("request_execution should succeed");
        service
            .approve(approved.id)
            .expect("approve should succeed");

        let consumed = service
            .consume_approved(&sample_plan())
            .expect("consume should succeed")
            .expect("approved plan should be consumable");
        assert_eq!(consumed.id, approved.id);
        assert_eq!(consumed.status, PendingStatus::Consumed);
        assert!(
            service
                .consume_approved(&sample_plan())
                .expect("consume should succeed")
                .is_none()
        );

        let rejected = service
            .request_execution(&sample_plan())
            .expect("request_execution should succeed");
        service
            .reject(rejected.id, None)
            .expect("reject should succeed");
        assert!(
            service
                .consume_approved(&sample_plan())
                .expect("consume should succeed")
                .is_none(),
            "a rejected plan must never authorize a call"
        );
    }

    #[test]
    fn reject_stores_the_reason_and_keeps_the_entry_readable() {
        let mut service = service();

        let pending = service
            .request_execution(&sample_plan())
            .expect("request_execution should succeed");
        let rejected = service
            .reject(pending.id, Some("  touches production rows  "))
            .expect("reject should succeed");

        assert_eq!(rejected.pending.status, PendingStatus::Rejected);
        assert_eq!(
            rejected.pending.rejection_reason.as_deref(),
            Some("touches production rows")
        );

        let stored = service
            .get_execution(pending.id)
            .expect("get_execution should succeed")
            .expect("a rejected entry stays readable until it is purged");
        assert_eq!(stored.status, PendingStatus::Rejected);
        assert_eq!(
            stored.rejection_reason.as_deref(),
            Some("touches production rows")
        );
    }

    #[test]
    fn rejection_reason_is_dropped_when_blank_and_capped_when_long() {
        assert_eq!(super::normalize_rejection_reason(None), None);
        assert_eq!(super::normalize_rejection_reason(Some("   ")), None);

        let long_reason = "é".repeat(super::MAX_REJECTION_REASON_CHARS + 50);
        let normalized = super::normalize_rejection_reason(Some(&long_reason))
            .expect("a long reason is kept, truncated");
        assert_eq!(
            normalized.chars().count(),
            super::MAX_REJECTION_REASON_CHARS
        );
    }

    #[test]
    fn store_handle_shares_the_queue_with_the_service() {
        let mut service = service();
        let handle = service.store();

        let pending = service
            .request_execution(&sample_plan())
            .expect("request_execution should succeed");

        let listed = handle.list_pending().expect("list should succeed");
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, pending.id);

        handle
            .update_status(pending.id, PendingStatus::Approved)
            .expect("update should succeed")
            .expect("the entry must be found through the handle");

        let consumed = service
            .consume_approved(&sample_plan())
            .expect("consume should succeed")
            .expect("an approval recorded through the handle must be consumed by the service");
        assert_eq!(consumed.id, pending.id);
    }

    #[test]
    fn approve_after_another_owner_rejected_fails_and_keeps_the_rejection() {
        let mut service = service();
        let handle = service.store();
        let pending = service
            .request_execution(&sample_plan())
            .expect("request_execution should succeed");

        handle
            .decide_pending(pending.id, PendingStatus::Rejected, Some("too risky"))
            .expect("decide should succeed")
            .expect("the other owner wins the decision");

        let result = service.approve(pending.id);
        assert!(
            matches!(result, Err(super::ApprovalError::PendingNotFound(id)) if id == pending.id),
            "expected the not-pending error, got {result:?}"
        );
        let stored = handle
            .get_execution(pending.id)
            .expect("get should succeed")
            .expect("entry must still exist");
        assert_eq!(stored.status, PendingStatus::Rejected);
        assert_eq!(stored.rejection_reason.as_deref(), Some("too risky"));
    }

    #[test]
    fn reject_after_another_owner_approved_fails_and_keeps_the_approval() {
        let mut service = service();
        let handle = service.store();
        let pending = service
            .request_execution(&sample_plan())
            .expect("request_execution should succeed");

        handle
            .decide_pending(pending.id, PendingStatus::Approved, None)
            .expect("decide should succeed")
            .expect("the other owner wins the decision");

        let result = service.reject(pending.id, Some("changed my mind"));
        assert!(
            matches!(result, Err(super::ApprovalError::PendingNotFound(id)) if id == pending.id),
            "expected the not-pending error, got {result:?}"
        );
        let stored = handle
            .get_execution(pending.id)
            .expect("get should succeed")
            .expect("entry must still exist");
        assert_eq!(stored.status, PendingStatus::Approved);
        assert!(stored.rejection_reason.is_none());
    }
}
