//! Test double for the pending-approvals store that records where each call
//! ran, so a test can tell a read on the GPUI foreground from one on the
//! background executor.

use std::sync::{Arc, Mutex};

use dbflux_approval::{
    ExecutionPlan, PendingExecution, PendingExecutionStore, PendingStatus, PendingStoreError,
};
use uuid::Uuid;

/// Forwards every call to `inner` and notes the method name and the answer of
/// `on_foreground` at the moment of the call.
pub struct ProbedPendingStore {
    inner: Arc<dyn PendingExecutionStore>,
    on_foreground: Box<dyn Fn() -> bool + Send + Sync>,
    calls: Mutex<Vec<(&'static str, bool)>>,
}

impl ProbedPendingStore {
    pub fn new(
        inner: Arc<dyn PendingExecutionStore>,
        on_foreground: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            inner,
            on_foreground: Box::new(on_foreground),
            calls: Mutex::new(Vec::new()),
        }
    }

    /// Every call so far as `(method, ran on the foreground)`.
    pub fn calls(&self) -> Vec<(&'static str, bool)> {
        self.calls
            .lock()
            .map(|calls| calls.clone())
            .unwrap_or_default()
    }

    /// Forgets the calls made so far, to count only what a step does.
    pub fn forget_calls(&self) {
        if let Ok(mut calls) = self.calls.lock() {
            calls.clear();
        }
    }

    /// How many calls of `method` ran so far.
    pub fn count(&self, method: &str) -> usize {
        self.calls()
            .iter()
            .filter(|(name, _)| *name == method)
            .count()
    }

    /// How many calls ran on the foreground.
    pub fn foreground_calls(&self) -> usize {
        self.calls()
            .iter()
            .filter(|(_, foreground)| *foreground)
            .count()
    }

    fn note(&self, method: &'static str) {
        let foreground = (self.on_foreground)();

        if let Ok(mut calls) = self.calls.lock() {
            calls.push((method, foreground));
        }
    }
}

impl PendingExecutionStore for ProbedPendingStore {
    fn create_pending(
        &self,
        plan: &ExecutionPlan,
        expires_at: Option<i64>,
    ) -> Result<PendingExecution, PendingStoreError> {
        self.note("create_pending");
        self.inner.create_pending(plan, expires_at)
    }

    fn get_pending(&self, id: Uuid) -> Result<Option<PendingExecution>, PendingStoreError> {
        self.note("get_pending");
        self.inner.get_pending(id)
    }

    fn get_execution(&self, id: Uuid) -> Result<Option<PendingExecution>, PendingStoreError> {
        self.note("get_execution");
        self.inner.get_execution(id)
    }

    fn update_status(
        &self,
        id: Uuid,
        status: PendingStatus,
    ) -> Result<Option<PendingExecution>, PendingStoreError> {
        self.note("update_status");
        self.inner.update_status(id, status)
    }

    fn record_rejection(
        &self,
        id: Uuid,
        reason: Option<&str>,
    ) -> Result<Option<PendingExecution>, PendingStoreError> {
        self.note("record_rejection");
        self.inner.record_rejection(id, reason)
    }

    fn decide_pending(
        &self,
        id: Uuid,
        status: PendingStatus,
        rejection_reason: Option<&str>,
    ) -> Result<Option<PendingExecution>, PendingStoreError> {
        self.note("decide_pending");
        self.inner.decide_pending(id, status, rejection_reason)
    }

    fn list_pending(&self) -> Result<Vec<PendingExecution>, PendingStoreError> {
        self.note("list_pending");
        self.inner.list_pending()
    }

    fn consume_approved(
        &self,
        plan: &ExecutionPlan,
    ) -> Result<Option<PendingExecution>, PendingStoreError> {
        self.note("consume_approved");
        self.inner.consume_approved(plan)
    }

    fn find_approved(
        &self,
        plan: &ExecutionPlan,
    ) -> Result<Option<PendingExecution>, PendingStoreError> {
        self.note("find_approved");
        self.inner.find_approved(plan)
    }

    fn purge_terminal_and_expired(&self, now_ms: i64) -> Result<usize, PendingStoreError> {
        self.note("purge_terminal_and_expired");
        self.inner.purge_terminal_and_expired(now_ms)
    }
}
