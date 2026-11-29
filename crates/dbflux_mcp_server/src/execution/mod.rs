//! Ties the driver work of one MCP tool call to that request's cancellation.
//!
//! `call_tool` opens a [`ToolExecution`] from the request's cancellation token
//! and every blocking driver call runs through [`run_driver_work`], which
//! decides what a cancel may do:
//!
//! - [`DriverWork::Cancellable`] (reads, metadata): the call races the token;
//!   on cancel the driver's `cancel_active` is asked to stop the statement and
//!   the tool waits for the worker to return before answering.
//! - [`DriverWork::PointOfNoReturn`] (writes, DDL, scripts): a cancel that
//!   arrives before the statement is sent stops it; once sent, the statement
//!   runs to completion and the cancel is reported as not supported.
//!
//! The outcome of a cancel is never "cancelled" while work keeps running.

use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};

use dbflux_core::{CancelOutcome, Connection, DbError, DriverCapabilities};
use dbflux_policy::ExecutionClassification;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub(crate) mod report;

#[cfg(test)]
mod tests;

tokio::task_local! {
    static CURRENT_EXECUTION: Arc<ToolExecution>;
}

pub(crate) const CANCELLED_BEFORE_SEND: &str =
    "Cancelled before anything was sent to the database.";

const POINT_OF_NO_RETURN_REASON: &str = "The operation already sent statements to the database \
     and cannot be stopped; it runs until the database finishes it, including its remaining \
     statements.";

/// How a blocking driver call may be stopped once it started.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DriverWork {
    /// Reads and metadata: abandoning the call is safe, so a cancel asks the
    /// driver to stop the running statement.
    Cancellable,
    /// Writes, DDL and scripts: nothing stops the statement once it is sent.
    PointOfNoReturn,
}

impl DriverWork {
    /// Only reads and metadata may be abandoned once sent.
    pub(crate) fn for_classification(classification: ExecutionClassification) -> Self {
        match classification {
            ExecutionClassification::Metadata | ExecutionClassification::Read => Self::Cancellable,
            _ => Self::PointOfNoReturn,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Idle,
    PointOfNoReturn,
}

/// The cancellation state of one MCP tool call.
pub(crate) struct ToolExecution {
    /// The identity the GUI knows this execution by.
    execution_id: Uuid,
    token: CancellationToken,
    phase: Mutex<Phase>,
    cancel_outcome: Mutex<Option<CancelOutcome>>,
}

impl ToolExecution {
    pub(crate) fn new(token: CancellationToken) -> Arc<Self> {
        Arc::new(Self {
            execution_id: Uuid::now_v7(),
            token,
            phase: Mutex::new(Phase::Idle),
            cancel_outcome: Mutex::new(None),
        })
    }

    /// The identity the GUI knows this execution by.
    pub(crate) fn execution_id(&self) -> Uuid {
        self.execution_id
    }

    /// Runs `future` with this execution as the current one, so the driver
    /// calls it makes observe this execution's cancellation.
    pub(crate) async fn scope<F: Future>(self: Arc<Self>, future: F) -> F::Output {
        CURRENT_EXECUTION.scope(self, future).await
    }

    /// Fires the same token the MCP client's own cancellation fires, so a
    /// cancel asked for in the GUI stops the call exactly as the client's does.
    pub(crate) fn cancel(&self) {
        self.token.cancel();
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.token.is_cancelled()
    }

    /// What the last cancel of this execution achieved, if one was requested.
    pub(crate) fn cancel_outcome(&self) -> Option<CancelOutcome> {
        lock(&self.cancel_outcome).clone()
    }

    pub(crate) fn is_past_point_of_no_return(&self) -> bool {
        *lock(&self.phase) == Phase::PointOfNoReturn
    }

    /// Marks the point of no return unless the execution was cancelled first.
    /// Returns `false` when the statement must not be sent.
    fn enter_point_of_no_return(&self) -> bool {
        let mut phase = lock(&self.phase);
        if *phase == Phase::PointOfNoReturn {
            return true;
        }
        if self.token.is_cancelled() {
            return false;
        }
        *phase = Phase::PointOfNoReturn;
        true
    }

    pub(crate) fn record(&self, outcome: CancelOutcome) {
        log::info!("MCP tool execution cancel outcome: {outcome:?}");
        *lock(&self.cancel_outcome) = Some(outcome);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The execution of the tool call running on this task, if any.
pub(crate) fn current() -> Option<Arc<ToolExecution>> {
    CURRENT_EXECUTION.try_with(Arc::clone).ok()
}

/// The connection a driver call runs on, which a cancel may ask to stop.
///
/// A cancel may only reach a connection this call opened for itself
/// ([`CancelTarget::set_owned_session`]). A call that borrowed the connection
/// cached for every request ([`CancelTarget::shared`]) must never be stopped
/// that way: `cancel_active` on a shared root stops whichever statement is
/// running there now, which may belong to another request.
#[derive(Clone, Default)]
pub(crate) struct CancelTarget(Arc<Mutex<CancelTargetState>>);

#[derive(Clone, Default)]
struct CancelTargetState {
    connection: Option<Arc<dyn Connection>>,
    owned: bool,
}

impl CancelTarget {
    /// A connection other requests run on too, which a cancel must not touch.
    pub(crate) fn shared(connection: Arc<dyn Connection>) -> Self {
        Self(Arc::new(Mutex::new(CancelTargetState {
            connection: Some(connection),
            owned: false,
        })))
    }

    /// Records the isolated session this call opened and owns, so a cancel
    /// reaches the statement of this call and no other.
    pub(crate) fn set_owned_session(&self, connection: Arc<dyn Connection>) {
        *lock(&self.0) = CancelTargetState {
            connection: Some(connection),
            owned: true,
        };
    }

    fn state(&self) -> CancelTargetState {
        lock(&self.0).clone()
    }
}

/// Runs one blocking driver call for the current tool execution.
///
/// A cancel of a [`DriverWork::Cancellable`] call asks the driver of
/// `target` to stop; the driver's own error for the stopped statement comes
/// back inside `R`. The outer `Err` means `f` never ran (cancelled before
/// anything was sent) or its thread failed. Outside a tool execution (unit
/// tests, connection management) the call simply runs.
pub(crate) async fn run_driver_work<F, R>(
    target: CancelTarget,
    work: DriverWork,
    f: F,
) -> Result<R, String>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let Some(execution) = current() else {
        return join(tokio::task::spawn_blocking(f)).await;
    };

    match work {
        DriverWork::PointOfNoReturn => run_past_point_of_no_return(&execution, f).await,
        DriverWork::Cancellable if execution.is_past_point_of_no_return() => {
            run_past_point_of_no_return(&execution, f).await
        }
        DriverWork::Cancellable => run_cancellable(&execution, target, f).await,
    }
}

async fn run_past_point_of_no_return<F, R>(execution: &ToolExecution, f: F) -> Result<R, String>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    if !execution.enter_point_of_no_return() {
        execution.record(CancelOutcome::Stopped);
        return Err(CANCELLED_BEFORE_SEND.to_string());
    }

    let mut handle = tokio::task::spawn_blocking(f);
    tokio::select! {
        biased;
        result = &mut handle => return join_result(result),
        _ = execution.token.cancelled() => {}
    }

    execution.record(CancelOutcome::NotSupported {
        reason: POINT_OF_NO_RETURN_REASON.to_string(),
    });
    join(handle).await
}

async fn run_cancellable<F, R>(
    execution: &ToolExecution,
    target: CancelTarget,
    f: F,
) -> Result<R, String>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    if execution.is_cancelled() {
        execution.record(CancelOutcome::Stopped);
        return Err(CANCELLED_BEFORE_SEND.to_string());
    }

    let mut handle = tokio::task::spawn_blocking(f);
    tokio::select! {
        biased;
        result = &mut handle => return join_result(result),
        _ = execution.token.cancelled() => {}
    }

    execution.record(request_driver_cancel(target).await);
    join(handle).await
}

/// Asks the driver to stop the statement this call owns.
async fn request_driver_cancel(target: CancelTarget) -> CancelOutcome {
    let state = target.state();
    let Some(connection) = state.connection else {
        return not_supported("this operation");
    };
    let driver = connection.metadata().display_name.clone();

    if !state.owned {
        return CancelOutcome::NotSupported {
            reason: format!(
                "{driver} runs this call on a shared connection, so cancelling it could stop \
                 another request's statement; it runs until the database finishes it."
            ),
        };
    }

    if !connection.supports(DriverCapabilities::QUERY_CANCELLATION) {
        return not_supported(&driver);
    }

    // `DbError` is large; keep only what the outcome needs off the blocking thread.
    let sent = tokio::task::spawn_blocking(move || {
        connection.cancel_active().map_err(|error| match error {
            DbError::NotSupported(_) => None,
            error => Some(error.to_string()),
        })
    });

    match sent.await {
        Ok(Ok(())) => CancelOutcome::Requested,
        Ok(Err(None)) => not_supported(&driver),
        Ok(Err(Some(error))) => CancelOutcome::DeliveryFailed {
            reason: format!("The cancel request to {driver} failed: {error}"),
        },
        Err(error) => CancelOutcome::DeliveryFailed {
            reason: format!("The cancel request to {driver} could not run: {error}"),
        },
    }
}

fn not_supported(subject: &str) -> CancelOutcome {
    CancelOutcome::NotSupported {
        reason: format!(
            "{subject} cannot cancel a running statement; it runs until the database finishes it."
        ),
    }
}

async fn join<R>(handle: tokio::task::JoinHandle<R>) -> Result<R, String> {
    join_result(handle.await)
}

fn join_result<R>(result: Result<R, tokio::task::JoinError>) -> Result<R, String> {
    result.map_err(|error| format!("Blocking task failed: {error}"))
}
