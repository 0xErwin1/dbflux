use std::sync::{Mutex, MutexGuard};

use dbflux_policy::ExecutionClassification;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionPlan {
    pub connection_id: String,
    pub actor_id: String,
    pub tool_id: String,
    pub classification: ExecutionClassification,
    pub payload: serde_json::Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PendingStatus {
    Pending,
    /// Approved and not yet used: the next identical call may run once.
    Approved,
    Rejected,
    /// Approved and already used by the call it authorized.
    Consumed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingExecution {
    pub id: Uuid,
    pub status: PendingStatus,
    pub plan: ExecutionPlan,
    pub created_at: i64,
    pub expires_at: Option<i64>,
    /// Reason the person gave when rejecting, returned to the requesting agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rejection_reason: Option<String>,
}

#[derive(Debug, Error)]
pub enum PendingStoreError {
    #[error("pending store backend error: {0}")]
    Backend(String),
    #[error("failed to (de)serialize pending payload: {0}")]
    Serialization(String),
}

/// Pluggable storage for pending executions awaiting approval.
///
/// All methods are fallible so that backend failures (SQLite I/O, serde) surface
/// explicitly rather than being swallowed.
///
/// Every method takes `&self` and implementations must be `Send + Sync`, so one
/// store is shared as `Arc<dyn PendingExecutionStore>` between owners (the MCP
/// runtime, an app-level facade running on another thread). Interior mutability
/// is the implementation's job, and each method must stay atomic on its own:
/// `consume_approved` in particular may be called concurrently for the same
/// plan and must hand the approval to exactly one caller.
pub trait PendingExecutionStore: Send + Sync {
    fn create_pending(
        &self,
        plan: &ExecutionPlan,
        expires_at: Option<i64>,
    ) -> Result<PendingExecution, PendingStoreError>;

    fn get_pending(&self, id: Uuid) -> Result<Option<PendingExecution>, PendingStoreError>;

    /// Returns the entry with `id` whatever its status or expiry, so a caller
    /// can report how a request was resolved.
    fn get_execution(&self, id: Uuid) -> Result<Option<PendingExecution>, PendingStoreError>;

    fn update_status(
        &self,
        id: Uuid,
        status: PendingStatus,
    ) -> Result<Option<PendingExecution>, PendingStoreError>;

    /// Marks the entry `Rejected` and stores the reason the person gave.
    fn record_rejection(
        &self,
        id: Uuid,
        reason: Option<&str>,
    ) -> Result<Option<PendingExecution>, PendingStoreError>;

    /// Decides a pending execution in one atomic step: moves the entry with
    /// `id` to `status` (`Approved` or `Rejected`) only while it is still
    /// `Pending` and unexpired, with the expiry rule `get_pending` applies.
    /// `rejection_reason` is stored when `status` is `Rejected` and ignored
    /// otherwise.
    ///
    /// Returns the updated entry, or `Ok(None)` when `id` is unknown, expired
    /// or already decided, so of several concurrent deciders exactly one gets
    /// `Some` and the others leave the entry untouched. Any other `status`
    /// is a `PendingStoreError::Backend` error.
    fn decide_pending(
        &self,
        id: Uuid,
        status: PendingStatus,
        rejection_reason: Option<&str>,
    ) -> Result<Option<PendingExecution>, PendingStoreError>;

    /// Returns only entries whose status is `Pending` AND whose `expires_at` is
    /// either absent or in the future relative to the current wall-clock time.
    fn list_pending(&self) -> Result<Vec<PendingExecution>, PendingStoreError>;

    /// Finds the oldest approved, unexpired entry whose actor, connection,
    /// tool and payload equal `plan`'s and marks it `Consumed`, so one approval
    /// authorizes exactly one call. The classification is not compared: an
    /// approval requested through `request_execution` carries the escalated
    /// class of that tool, not the class of the call it approves.
    fn consume_approved(
        &self,
        plan: &ExecutionPlan,
    ) -> Result<Option<PendingExecution>, PendingStoreError>;

    /// The entry [`Self::consume_approved`] would use for `plan`, left
    /// `Approved`: same matching, no status change. Lets a caller learn that
    /// a run is authorized, after a restart too, before it commits to it.
    fn find_approved(
        &self,
        plan: &ExecutionPlan,
    ) -> Result<Option<PendingExecution>, PendingStoreError>;

    /// Removes rows that are rejected or consumed OR whose `expires_at` is at
    /// or before `now_ms`. Approved rows that have not expired are kept,
    /// because they still authorize the call they were approved for. Call
    /// once at startup to prevent unbounded table growth.
    fn purge_terminal_and_expired(&self, now_ms: i64) -> Result<usize, PendingStoreError>;
}

/// Rejects a `decide_pending` target status that is not a decision.
pub fn ensure_decision_status(status: PendingStatus) -> Result<(), PendingStoreError> {
    match status {
        PendingStatus::Approved | PendingStatus::Rejected => Ok(()),
        other => Err(PendingStoreError::Backend(format!(
            "decide_pending accepts only Approved or Rejected, got {other:?}"
        ))),
    }
}

/// Whether an approved entry authorizes `plan`: same actor, connection,
/// tool and payload.
pub fn approval_matches_plan(approved: &ExecutionPlan, plan: &ExecutionPlan) -> bool {
    approved.actor_id == plan.actor_id
        && approved.connection_id == plan.connection_id
        && approved.tool_id == plan.tool_id
        && approved.payload == plan.payload
}

fn now_epoch_ms() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// In-process store. The list sits behind a `Mutex` held for the whole of each
/// operation, so every method is atomic with respect to the others.
#[derive(Debug, Default)]
pub struct InMemoryPendingExecutionStore {
    entries: Mutex<Vec<PendingExecution>>,
}

impl InMemoryPendingExecutionStore {
    fn lock(&self) -> Result<MutexGuard<'_, Vec<PendingExecution>>, PendingStoreError> {
        self.entries.lock().map_err(|_| {
            PendingStoreError::Backend("in-memory pending store lock poisoned".to_string())
        })
    }
}

impl PendingExecutionStore for InMemoryPendingExecutionStore {
    fn create_pending(
        &self,
        plan: &ExecutionPlan,
        expires_at: Option<i64>,
    ) -> Result<PendingExecution, PendingStoreError> {
        let pending = PendingExecution {
            id: Uuid::new_v4(),
            status: PendingStatus::Pending,
            plan: plan.clone(),
            created_at: now_epoch_ms(),
            expires_at,
            rejection_reason: None,
        };

        self.lock()?.push(pending.clone());
        Ok(pending)
    }

    fn get_pending(&self, id: Uuid) -> Result<Option<PendingExecution>, PendingStoreError> {
        let entries = self.lock()?;
        let now = now_epoch_ms();

        Ok(entries
            .iter()
            .find(|entry| {
                entry.id == id
                    && entry.status == PendingStatus::Pending
                    && entry.expires_at.is_none_or(|exp| exp > now)
            })
            .cloned())
    }

    fn update_status(
        &self,
        id: Uuid,
        status: PendingStatus,
    ) -> Result<Option<PendingExecution>, PendingStoreError> {
        let mut entries = self.lock()?;
        let entry = entries.iter_mut().find(|entry| entry.id == id);
        match entry {
            Some(pending) => {
                pending.status = status;
                Ok(Some(pending.clone()))
            }
            None => Ok(None),
        }
    }

    fn get_execution(&self, id: Uuid) -> Result<Option<PendingExecution>, PendingStoreError> {
        Ok(self.lock()?.iter().find(|entry| entry.id == id).cloned())
    }

    fn record_rejection(
        &self,
        id: Uuid,
        reason: Option<&str>,
    ) -> Result<Option<PendingExecution>, PendingStoreError> {
        let mut entries = self.lock()?;
        let entry = entries.iter_mut().find(|entry| entry.id == id);

        Ok(entry.map(|pending| {
            pending.status = PendingStatus::Rejected;
            pending.rejection_reason = reason.map(str::to_string);
            pending.clone()
        }))
    }

    fn decide_pending(
        &self,
        id: Uuid,
        status: PendingStatus,
        rejection_reason: Option<&str>,
    ) -> Result<Option<PendingExecution>, PendingStoreError> {
        ensure_decision_status(status)?;
        let mut entries = self.lock()?;
        let now = now_epoch_ms();
        let entry = entries.iter_mut().find(|entry| {
            entry.id == id
                && entry.status == PendingStatus::Pending
                && entry.expires_at.is_none_or(|exp| exp > now)
        });

        Ok(entry.map(|entry| {
            entry.status = status;
            entry.rejection_reason = if status == PendingStatus::Rejected {
                rejection_reason.map(str::to_string)
            } else {
                None
            };
            entry.clone()
        }))
    }

    fn list_pending(&self) -> Result<Vec<PendingExecution>, PendingStoreError> {
        let entries = self.lock()?;
        let now = now_epoch_ms();

        Ok(entries
            .iter()
            .filter(|entry| {
                entry.status == PendingStatus::Pending
                    && entry.expires_at.is_none_or(|exp| exp > now)
            })
            .cloned()
            .collect())
    }

    fn consume_approved(
        &self,
        plan: &ExecutionPlan,
    ) -> Result<Option<PendingExecution>, PendingStoreError> {
        // The clock is read under the lock: a caller that waited for it must
        // not judge expiry by the time it started waiting.
        let mut entries = self.lock()?;
        let now = now_epoch_ms();
        let entry = entries
            .iter_mut()
            .filter(|entry| {
                entry.status == PendingStatus::Approved
                    && entry.expires_at.is_none_or(|exp| exp > now)
                    && approval_matches_plan(&entry.plan, plan)
            })
            .min_by_key(|entry| entry.created_at);

        Ok(entry.map(|entry| {
            entry.status = PendingStatus::Consumed;
            entry.clone()
        }))
    }

    fn find_approved(
        &self,
        plan: &ExecutionPlan,
    ) -> Result<Option<PendingExecution>, PendingStoreError> {
        let entries = self.lock()?;
        let now = now_epoch_ms();

        Ok(entries
            .iter()
            .filter(|entry| {
                entry.status == PendingStatus::Approved
                    && entry.expires_at.is_none_or(|exp| exp > now)
                    && approval_matches_plan(&entry.plan, plan)
            })
            .min_by_key(|entry| entry.created_at)
            .cloned())
    }

    fn purge_terminal_and_expired(&self, now_ms: i64) -> Result<usize, PendingStoreError> {
        let mut entries = self.lock()?;
        let before = entries.len();
        entries.retain(|entry| {
            let is_finished = matches!(
                entry.status,
                PendingStatus::Rejected | PendingStatus::Consumed
            );
            let is_expired = entry.expires_at.is_some_and(|exp| exp <= now_ms);
            !is_finished && !is_expired
        });
        Ok(before - entries.len())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier};

    use dbflux_policy::ExecutionClassification;

    use super::{
        ExecutionPlan, InMemoryPendingExecutionStore, PendingExecutionStore, PendingStatus,
    };

    fn sample_plan() -> ExecutionPlan {
        ExecutionPlan {
            connection_id: "conn-a".to_string(),
            actor_id: "alice".to_string(),
            tool_id: "request_execution".to_string(),
            classification: ExecutionClassification::Write,
            payload: serde_json::json!({"query": "update users set active = true"}),
        }
    }

    #[test]
    fn create_pending_populates_created_at_and_id() {
        let store = InMemoryPendingExecutionStore::default();
        let entry = store
            .create_pending(&sample_plan(), None)
            .expect("create should succeed");

        assert_eq!(entry.status, PendingStatus::Pending);
        assert!(entry.created_at > 0, "created_at must be a real epoch ms");
        assert!(entry.expires_at.is_none());
    }

    #[test]
    fn list_pending_excludes_expired_entries() {
        let store = InMemoryPendingExecutionStore::default();

        let past_ms = 1_000i64;
        store
            .create_pending(&sample_plan(), Some(past_ms))
            .expect("create should succeed");

        let pending = store.list_pending().expect("list should succeed");
        assert!(
            pending.is_empty(),
            "expired entry must not appear in list_pending"
        );
    }

    #[test]
    fn list_pending_includes_non_expired_entries() {
        let store = InMemoryPendingExecutionStore::default();

        let far_future_ms = i64::MAX;
        store
            .create_pending(&sample_plan(), Some(far_future_ms))
            .expect("create should succeed");

        let pending = store.list_pending().expect("list should succeed");
        assert_eq!(
            pending.len(),
            1,
            "non-expired entry must appear in list_pending"
        );
    }

    #[test]
    fn update_status_round_trips() {
        let store = InMemoryPendingExecutionStore::default();
        let entry = store
            .create_pending(&sample_plan(), None)
            .expect("create should succeed");

        let updated = store
            .update_status(entry.id, PendingStatus::Approved)
            .expect("update should succeed")
            .expect("should find the entry");

        assert_eq!(updated.status, PendingStatus::Approved);
    }

    #[test]
    fn get_pending_returns_none_for_unknown_id() {
        let store = InMemoryPendingExecutionStore::default();
        let result = store
            .get_pending(uuid::Uuid::new_v4())
            .expect("get should succeed");
        assert!(result.is_none());
    }

    // S1: get_pending must return None for expired entries.
    #[test]
    fn get_pending_returns_none_for_expired_entry() {
        let store = InMemoryPendingExecutionStore::default();
        let entry = store
            .create_pending(&sample_plan(), Some(1_000i64))
            .expect("create should succeed");

        let result = store.get_pending(entry.id).expect("get should not error");
        assert!(
            result.is_none(),
            "expired entry must not be returned by get_pending"
        );
    }

    // S1: get_pending must return None for terminal (approved/rejected) entries.
    #[test]
    fn get_pending_returns_none_for_terminal_entry() {
        let store = InMemoryPendingExecutionStore::default();
        let entry = store
            .create_pending(&sample_plan(), None)
            .expect("create should succeed");

        store
            .update_status(entry.id, PendingStatus::Approved)
            .expect("update should succeed");

        let result = store.get_pending(entry.id).expect("get should not error");
        assert!(
            result.is_none(),
            "approved entry must not be returned by get_pending"
        );
    }

    #[test]
    fn consume_approved_uses_a_matching_approval_once() {
        let store = InMemoryPendingExecutionStore::default();
        let entry = store
            .create_pending(&sample_plan(), None)
            .expect("create should succeed");
        store
            .update_status(entry.id, PendingStatus::Approved)
            .expect("update should succeed");

        let consumed = store
            .consume_approved(&sample_plan())
            .expect("consume should succeed")
            .expect("the approved entry should match");

        assert_eq!(consumed.id, entry.id);
        assert_eq!(consumed.status, PendingStatus::Consumed);
        assert!(
            store
                .consume_approved(&sample_plan())
                .expect("consume should succeed")
                .is_none(),
            "an approval must authorize exactly one call"
        );
    }

    #[test]
    fn find_approved_finds_a_matching_approval_without_using_it() {
        let store = InMemoryPendingExecutionStore::default();
        let entry = store
            .create_pending(&sample_plan(), None)
            .expect("create should succeed");

        assert!(
            store
                .find_approved(&sample_plan())
                .expect("find should succeed")
                .is_none(),
            "a pending entry is not an approval"
        );

        store
            .update_status(entry.id, PendingStatus::Approved)
            .expect("update should succeed");

        for _ in 0..2 {
            let found = store
                .find_approved(&sample_plan())
                .expect("find should succeed")
                .expect("the approved entry should match");
            assert_eq!(found.id, entry.id);
            assert_eq!(found.status, PendingStatus::Approved);
        }

        let mut other = sample_plan();
        other.payload = serde_json::json!({ "different": true });
        assert!(store.find_approved(&other).expect("find").is_none());

        store
            .consume_approved(&sample_plan())
            .expect("consume should succeed")
            .expect("still approved after being found");
        assert!(
            store
                .find_approved(&sample_plan())
                .expect("find should succeed")
                .is_none(),
            "a used approval is gone"
        );
    }

    #[test]
    fn consume_approved_ignores_pending_rejected_and_different_payloads() {
        let store = InMemoryPendingExecutionStore::default();
        store
            .create_pending(&sample_plan(), None)
            .expect("create should succeed");
        let rejected = store
            .create_pending(&sample_plan(), None)
            .expect("create should succeed");
        store
            .update_status(rejected.id, PendingStatus::Rejected)
            .expect("update should succeed");

        let mut other_payload = sample_plan();
        other_payload.payload = serde_json::json!({"query": "drop table users"});
        let approved_other = store
            .create_pending(&other_payload, None)
            .expect("create should succeed");
        store
            .update_status(approved_other.id, PendingStatus::Approved)
            .expect("update should succeed");

        assert!(
            store
                .consume_approved(&sample_plan())
                .expect("consume should succeed")
                .is_none()
        );
    }

    #[test]
    fn consume_approved_ignores_classification_and_expired_approvals() {
        let store = InMemoryPendingExecutionStore::default();

        let expired = store
            .create_pending(&sample_plan(), Some(1_000i64))
            .expect("create should succeed");
        store
            .update_status(expired.id, PendingStatus::Approved)
            .expect("update should succeed");
        assert!(
            store
                .consume_approved(&sample_plan())
                .expect("consume should succeed")
                .is_none(),
            "an expired approval must not authorize a call"
        );

        let mut escalated = sample_plan();
        escalated.classification = ExecutionClassification::Admin;
        let approved = store
            .create_pending(&escalated, None)
            .expect("create should succeed");
        store
            .update_status(approved.id, PendingStatus::Approved)
            .expect("update should succeed");

        let consumed = store
            .consume_approved(&sample_plan())
            .expect("consume should succeed")
            .expect("classification is not part of the match");
        assert_eq!(consumed.id, approved.id);
    }

    #[test]
    fn purge_keeps_live_approvals_and_drops_finished_entries() {
        let store = InMemoryPendingExecutionStore::default();
        let approved = store
            .create_pending(&sample_plan(), None)
            .expect("create should succeed");
        store
            .update_status(approved.id, PendingStatus::Approved)
            .expect("update should succeed");
        let rejected = store
            .create_pending(&sample_plan(), None)
            .expect("create should succeed");
        store
            .update_status(rejected.id, PendingStatus::Rejected)
            .expect("update should succeed");
        let consumed = store
            .create_pending(&sample_plan(), None)
            .expect("create should succeed");
        store
            .update_status(consumed.id, PendingStatus::Consumed)
            .expect("update should succeed");

        let purged = store
            .purge_terminal_and_expired(now_epoch_ms_for_tests())
            .expect("purge should succeed");

        assert_eq!(purged, 2);
        assert!(
            store
                .consume_approved(&sample_plan())
                .expect("consume should succeed")
                .is_some(),
            "the live approval must survive the purge"
        );
    }

    fn now_epoch_ms_for_tests() -> i64 {
        super::now_epoch_ms()
    }

    #[test]
    fn two_arc_handles_see_the_same_queue() {
        let first: Arc<dyn PendingExecutionStore> =
            Arc::new(InMemoryPendingExecutionStore::default());
        let second = Arc::clone(&first);

        let created = first
            .create_pending(&sample_plan(), None)
            .expect("create should succeed");

        let listed = second.list_pending().expect("list should succeed");
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, created.id);

        second
            .update_status(created.id, PendingStatus::Approved)
            .expect("update should succeed")
            .expect("the entry created through the first handle must be found");

        let consumed = first
            .consume_approved(&sample_plan())
            .expect("consume should succeed")
            .expect("the approval given through the second handle must be visible");
        assert_eq!(consumed.id, created.id);
        assert_eq!(consumed.status, PendingStatus::Consumed);
    }

    #[test]
    fn concurrent_consume_approved_yields_exactly_one_winner() {
        const THREADS: usize = 8;
        const ROUNDS: usize = 200;

        let store = Arc::new(InMemoryPendingExecutionStore::default());

        for _ in 0..ROUNDS {
            let entry = store
                .create_pending(&sample_plan(), None)
                .expect("create should succeed");
            store
                .update_status(entry.id, PendingStatus::Approved)
                .expect("update should succeed");

            let barrier = Arc::new(Barrier::new(THREADS));
            let workers: Vec<_> = (0..THREADS)
                .map(|_| {
                    let store = Arc::clone(&store);
                    let barrier = Arc::clone(&barrier);
                    std::thread::spawn(move || {
                        barrier.wait();
                        store.consume_approved(&sample_plan())
                    })
                })
                .collect();

            let mut winners = 0;
            for worker in workers {
                let outcome = worker
                    .join()
                    .expect("worker must not panic")
                    .expect("consume should succeed");
                if outcome.is_some() {
                    winners += 1;
                }
            }

            assert_eq!(winners, 1, "one approval must authorize exactly one call");
            let stored = store
                .get_execution(entry.id)
                .expect("get should succeed")
                .expect("entry must still exist");
            assert_eq!(stored.status, PendingStatus::Consumed);
        }
    }

    #[test]
    fn concurrent_decide_pending_yields_exactly_one_winner() {
        const THREADS: usize = 8;
        const ROUNDS: usize = 200;

        let store = Arc::new(InMemoryPendingExecutionStore::default());

        for _ in 0..ROUNDS {
            let entry = store
                .create_pending(&sample_plan(), None)
                .expect("create should succeed");

            let barrier = Arc::new(Barrier::new(THREADS));
            let workers: Vec<_> = (0..THREADS)
                .map(|index| {
                    let store = Arc::clone(&store);
                    let barrier = Arc::clone(&barrier);
                    let status = if index % 2 == 0 {
                        PendingStatus::Approved
                    } else {
                        PendingStatus::Rejected
                    };
                    std::thread::spawn(move || {
                        barrier.wait();
                        store
                            .decide_pending(entry.id, status, Some("no"))
                            .map(|outcome| (status, outcome))
                    })
                })
                .collect();

            let mut winners = Vec::new();
            for worker in workers {
                let (status, outcome) = worker
                    .join()
                    .expect("worker must not panic")
                    .expect("decide should succeed");
                if let Some(decided) = outcome {
                    assert_eq!(decided.status, status);
                    winners.push(status);
                }
            }

            assert_eq!(winners.len(), 1, "exactly one decider may win");
            let stored = store
                .get_execution(entry.id)
                .expect("get should succeed")
                .expect("entry must still exist");
            assert_eq!(stored.status, winners[0]);
            assert_eq!(
                stored.rejection_reason.is_some(),
                winners[0] == PendingStatus::Rejected,
                "a reason is stored only when a reject won"
            );
        }
    }

    #[test]
    fn decide_pending_ignores_expired_unknown_and_decided_entries() {
        let store = InMemoryPendingExecutionStore::default();

        let expired = store
            .create_pending(&sample_plan(), Some(1_000i64))
            .expect("create should succeed");
        assert!(
            store
                .decide_pending(expired.id, PendingStatus::Approved, None)
                .expect("decide should not error")
                .is_none()
        );
        let stored = store
            .get_execution(expired.id)
            .expect("get should succeed")
            .expect("entry must still exist");
        assert_eq!(stored, expired, "an expired entry must stay unchanged");

        assert!(
            store
                .decide_pending(uuid::Uuid::new_v4(), PendingStatus::Approved, None)
                .expect("decide should not error")
                .is_none()
        );

        let live = store
            .create_pending(&sample_plan(), None)
            .expect("create should succeed");
        let rejected = store
            .decide_pending(live.id, PendingStatus::Rejected, Some("unsafe"))
            .expect("decide should succeed")
            .expect("a live pending entry can be decided");
        assert_eq!(rejected.status, PendingStatus::Rejected);
        assert_eq!(rejected.rejection_reason.as_deref(), Some("unsafe"));
        assert!(
            store
                .decide_pending(live.id, PendingStatus::Approved, None)
                .expect("decide should not error")
                .is_none()
        );
        let stored = store
            .get_execution(live.id)
            .expect("get should succeed")
            .expect("entry must still exist");
        assert_eq!(stored, rejected, "a decided entry must stay unchanged");
    }

    #[test]
    fn decide_pending_refuses_a_status_that_is_not_a_decision() {
        let store = InMemoryPendingExecutionStore::default();
        let entry = store
            .create_pending(&sample_plan(), None)
            .expect("create should succeed");

        assert!(
            store
                .decide_pending(entry.id, PendingStatus::Consumed, None)
                .is_err()
        );
        assert!(
            store
                .decide_pending(entry.id, PendingStatus::Pending, None)
                .is_err()
        );
        let stored = store
            .get_execution(entry.id)
            .expect("get should succeed")
            .expect("entry must still exist");
        assert_eq!(stored.status, PendingStatus::Pending);
    }
}
