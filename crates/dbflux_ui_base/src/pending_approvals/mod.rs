//! Async entry points to the pending-approvals queue.
//!
//! Each runs its store calls on the background executor through a clone of
//! the shared store handle (`AppState::pending_approvals_queue`) and applies
//! the result on the foreground: the snapshot first, then the audit row and
//! the events that make views re-render. The synchronous
//! `AppState::{list,get,approve,reject}_mcp_*` methods stay for callers that
//! have no executor.

use dbflux_mcp::{
    ApprovalOutcome, PendingDecision, PendingExecutionDetail, PendingExecutionSummary,
};
use gpui::{App, Entity, Task};

use crate::app_state_entity::{AppStateChanged, AppStateEntity, McpRuntimeEventRaised};

#[cfg(test)]
mod tests;

/// Reads the queue off the foreground and, once it arrives, stores it as the
/// snapshot. The caller owns the returned task: dropping it before the read
/// lands drops the read and leaves the snapshot as it was.
///
/// The task resolves to `None` when the read was superseded: a refresh or a
/// decision that started later stored its result first, so this one is older
/// than the snapshot and was discarded without touching it.
pub fn read_pending_approvals(
    app_state: &Entity<AppStateEntity>,
    cx: &mut App,
) -> Task<Option<Result<Vec<PendingExecutionSummary>, String>>> {
    let ticket = app_state.update(cx, |state, _| state.begin_pending_approvals_read());
    let queue = app_state.read(cx).pending_approvals_queue();
    let read = cx
        .background_executor()
        .spawn(async move { queue.list().map_err(|error| error.to_string()) });
    let app_state = app_state.downgrade();

    cx.spawn(async move |cx| {
        let listed = read.await;
        let snapshot = listed.clone();

        let stored = app_state
            .update(cx, |state, _| {
                state.store_pending_approvals_snapshot(ticket, snapshot)
            })
            .unwrap_or(false);

        stored.then_some(listed)
    })
}

/// Loads one pending execution off the foreground. A read only: the caller
/// may drop the returned task to discard a stale answer.
pub fn load_pending_execution(
    app_state: &Entity<AppStateEntity>,
    pending_id: String,
    cx: &mut App,
) -> Task<Result<PendingExecutionDetail, String>> {
    let queue = app_state.read(cx).pending_approvals_queue();

    cx.background_executor()
        .spawn(async move { queue.get(&pending_id).map_err(|error| error.to_string()) })
}

/// Sends a decision to the store off the foreground, then applies it on the
/// foreground: the audit row, the snapshot (from a queue read made right
/// after the decision on the background), the runtime events and
/// [`AppStateChanged`], and finally `on_done` with the outcome.
///
/// Returns `false` without doing anything when a decision for the same
/// pending execution is already on its way, so a double trigger makes one
/// store call and one audit row.
///
/// The work after the store call is detached on purpose: a decision the store
/// accepted must get its audit row even when the view that asked for it is
/// gone, so no caller-owned task can cancel it. `on_done` is where a caller
/// reaches back to its own (possibly dropped) entities.
pub fn decide_pending_execution(
    app_state: &Entity<AppStateEntity>,
    decision: PendingDecision,
    cx: &mut App,
    on_done: impl FnOnce(Result<ApprovalOutcome, String>, &mut App) + 'static,
) -> bool {
    let pending_id = decision.pending_id().to_string();
    let claim = app_state.update(cx, |state, _| state.begin_pending_decision(&pending_id));

    let Some(claim) = claim else {
        return false;
    };

    let queue = app_state.read(cx).pending_approvals_queue();
    let background = cx.background_executor().spawn(async move {
        let decided = queue.decide(decision);
        let queue_after = queue.list().map_err(|error| error.to_string());

        (decided, queue_after)
    });
    let app_state = app_state.clone();

    cx.spawn(async move |cx| {
        let (decided, queue_after) = background.await;

        let result = app_state.update(cx, |state, cx| {
            let result = state.complete_pending_decision(claim, decided, queue_after);

            if result.is_ok() {
                for event in state.drain_mcp_runtime_events() {
                    cx.emit(McpRuntimeEventRaised { event });
                }

                cx.emit(AppStateChanged);
            }

            result
        });

        cx.update(|cx| on_done(result, cx));
    })
    .detach();

    true
}
