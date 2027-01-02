//! Ties the driver work of one MCP tool call to that request's cancellation.
//!
//! `call_tool` opens a [`ToolExecution`] from the request's cancellation token
//! and every blocking driver call runs through [`run_driver_work`], which
//! decides what a cancel may do:
//!
//! - [`DriverWork::Cancellable`] (reads, metadata): the call races the token;
//!   on cancel the driver's `cancel_active` is asked to stop the statement and
//!   the tool waits for the worker to return before answering. A read that has
//!   not reached its dispatch point yet is never asked about: it sends nothing,
//!   so no cancel outcome is reported until it skips and records `Stopped`.
//! - [`DriverWork::PointOfNoReturn`] (writes, DDL, scripts): a cancel that
//!   arrives before the statement is sent stops it; once sent, the statement
//!   runs to completion and the cancel is reported as not supported.
//!
//! The point of no return is entered at the dispatch boundary, inside the
//! blocking worker and immediately before the statement is sent — never before
//! the worker opens its session or prepares the statement. A call that still
//! had work to do that can be stopped is therefore stopped: the GUI keeps its
//! Cancel, and a cancel that wins the gate sends nothing.
//!
//! # What a cancel means for the whole call
//!
//! The outcome of a cancel is never "cancelled" while work keeps running.
//! `CancelOutcome::Stopped`, and the `CancelledBeforeSend` status the GUI shows,
//! mean the call sent nothing at all, so they are recorded only while
//! [`ToolExecution::has_dispatched`] is `false`. A call that already ran a
//! driver call — a query that failed, a read that returned rows, a probe — keeps
//! its own outcome: a follow-up lookup a cancel skipped is reported as a skipped
//! step ([`CANCELLED_STEP_SKIPPED`]), never as a call that never reached the
//! database, and never hides the result of the statement it did send.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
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

/// The answer of a call whose follow-up step a cancel skipped after the call
/// had already sent statements. Those statements stand, so it must not read as
/// a call that never reached the database.
pub(crate) const CANCELLED_STEP_SKIPPED: &str = "The call was cancelled before this step ran; \
     the statements it already sent cannot be stopped.";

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
    /// Whether any driver call of this execution was sent. A cancel only means
    /// "nothing was sent" while this is `false`.
    dispatched: AtomicBool,
    /// Test-only signal: fires once the runner of a cancelled call read the
    /// token and decided what it may do about the worker.
    #[cfg(test)]
    cancel_decided: tokio::sync::Notify,
}

impl ToolExecution {
    pub(crate) fn new(token: CancellationToken) -> Arc<Self> {
        Arc::new(Self {
            execution_id: Uuid::now_v7(),
            token,
            phase: Mutex::new(Phase::Idle),
            cancel_outcome: Mutex::new(None),
            dispatched: AtomicBool::new(false),
            #[cfg(test)]
            cancel_decided: tokio::sync::Notify::new(),
        })
    }

    /// The identity the GUI knows this execution by.
    pub(crate) fn execution_id(&self) -> Uuid {
        self.execution_id
    }

    /// The token that is cancelled when this call is.
    pub(crate) fn cancellation(&self) -> CancellationToken {
        self.token.clone()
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

    /// Whether this execution already sent a driver call.
    pub(crate) fn has_dispatched(&self) -> bool {
        self.dispatched.load(Ordering::SeqCst)
    }

    fn mark_dispatched(&self) {
        self.dispatched.store(true, Ordering::SeqCst);
    }

    /// Records that a cancel stopped this call before it sent anything.
    ///
    /// Only a call that dispatched nothing may say that: once any driver call
    /// ran, the statements it sent stand and an earlier outcome is kept.
    fn record_stopped_if_nothing_was_sent(&self) {
        if !self.has_dispatched() {
            self.record(CancelOutcome::Stopped);
        }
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

    /// Test hook: waits until a cancel of this execution reached its runner and
    /// the runner decided what it may do about the worker. A test that slept
    /// instead would only hope the runner got there before it looked.
    #[cfg(test)]
    pub(crate) async fn cancel_decided(&self) {
        let waited = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            self.cancel_decided.notified(),
        )
        .await;
        assert!(
            waited.is_ok(),
            "the runner never read the cancel of its execution"
        );
    }

    /// Wakes a test waiting in [`ToolExecution::cancel_decided`].
    #[cfg(test)]
    fn mark_cancel_decided(&self) {
        self.cancel_decided.notify_one();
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

/// What the blocking half of one driver call reported to its runner.
pub(crate) enum DispatchOutcome<R> {
    /// The call reached its dispatch point and returned this.
    Ran(R),

    /// A cancel won the dispatch point, so nothing was sent. `cleanup_error`
    /// is a failure to close the session the call had opened; it is reported to
    /// the caller, but never hides that nothing was sent.
    NotDispatched { cleanup_error: Option<String> },
}

/// What a call asks a closure to report when it runs on a session of its own.
pub(crate) enum SessionStep<T> {
    /// The call sent what it had to send; this is its result.
    Ran(Result<T, String>),

    /// A cancel won the dispatch point, so nothing was sent.
    Cancelled,
}

/// The point where one driver call sends its first statement.
///
/// Entered inside the blocking worker, immediately before the work that talks
/// to the database, so a cancel that arrives while the session opens, while a
/// statement is being prepared or while the call waits in the blocking pool
/// still stops it.
pub(crate) struct Dispatch {
    execution: Option<Arc<ToolExecution>>,
    work: DriverWork,
    started: Option<DispatchState>,
}

impl Dispatch {
    fn new(execution: Arc<ToolExecution>, work: DriverWork) -> Self {
        Self {
            execution: Some(execution),
            work,
            started: None,
        }
    }

    /// A cancellable dispatch point whose worker reports whether it passed it,
    /// so the caller that waits for a cancel can tell a worker that is sending
    /// from one that is still queued and will send nothing.
    fn tracked(execution: Arc<ToolExecution>, started: DispatchState) -> Self {
        Self {
            execution: Some(execution),
            work: DriverWork::Cancellable,
            started: Some(started),
        }
    }

    /// A dispatch point outside any tool execution (unit tests, connection
    /// management), where nothing can cancel the work.
    fn untracked(work: DriverWork) -> Self {
        Self {
            execution: None,
            work,
            started: None,
        }
    }

    /// Marks this call as sent and returns whether it may be sent: `false`
    /// means a cancel won, so the caller sends nothing.
    pub(crate) fn enter(&self) -> bool {
        let Some(execution) = &self.execution else {
            return true;
        };
        let may_send = match self.work {
            DriverWork::PointOfNoReturn => execution.enter_point_of_no_return(),
            // Past the point of no return every statement runs, including a read.
            DriverWork::Cancellable => {
                let may_send =
                    || !execution.is_cancelled() || execution.is_past_point_of_no_return();
                match &self.started {
                    Some(started) => started.start_if_allowed(may_send),
                    None => may_send(),
                }
            }
        };
        if may_send {
            execution.mark_dispatched();
        }
        may_send
    }
}

/// Whether the worker of one driver call passed its dispatch point, shared
/// between that worker and the caller that waits for the call's cancellation.
#[derive(Clone, Default)]
struct DispatchState(Arc<Mutex<bool>>);

impl DispatchState {
    /// Marks the call as sent and returns whether it may be sent. The cancel
    /// token is read under this lock, so the caller that waits for the cancel
    /// only ever sees a state that agrees with the worker's decision: neither a
    /// worker that skipped the send as started, nor a sending worker as queued.
    fn start_if_allowed(&self, may_send: impl FnOnce() -> bool) -> bool {
        let mut started = lock(&self.0);
        let may_send = may_send();
        // Sticky: once a statement went out the call stays started, even if a
        // later dispatch point of the same call is refused.
        *started = *started || may_send;
        may_send
    }

    /// Whether the worker passed its dispatch point and is sending.
    fn has_started(&self) -> bool {
        *lock(&self.0)
    }
}

/// Runs one blocking driver call for the current tool execution.
///
/// A cancel of a [`DriverWork::Cancellable`] call asks the driver of
/// `target` to stop; the driver's own error for the stopped statement comes
/// back inside `R`. The outer `Err` means `f` never ran (a cancel won the
/// dispatch point) or its thread failed. Outside a tool execution (unit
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
    run_dispatching(target, work, move |dispatch| {
        if !dispatch.enter() {
            return DispatchOutcome::NotDispatched {
                cleanup_error: None,
            };
        }
        DispatchOutcome::Ran(f())
    })
    .await
}

/// Runs one blocking driver call whose closure decides where it dispatches.
///
/// A call that opens a session or prepares a statement first enters `dispatch`
/// itself, immediately before it sends, so everything before that point can
/// still be stopped by a cancel.
pub(crate) async fn run_dispatching<F, R>(
    target: CancelTarget,
    work: DriverWork,
    f: F,
) -> Result<R, String>
where
    F: FnOnce(Dispatch) -> DispatchOutcome<R> + Send + 'static,
    R: Send + 'static,
{
    let Some(execution) = current() else {
        let dispatch = Dispatch::untracked(work);
        let outcome = tokio::task::spawn_blocking(move || f(dispatch)).await;
        return settle(join_result(outcome)?, None);
    };

    if work == DriverWork::Cancellable && !execution.is_past_point_of_no_return() {
        return run_cancellable(execution, target, f).await;
    }

    run_past_point_of_no_return(execution, f).await
}

async fn run_past_point_of_no_return<F, R>(execution: Arc<ToolExecution>, f: F) -> Result<R, String>
where
    F: FnOnce(Dispatch) -> DispatchOutcome<R> + Send + 'static,
    R: Send + 'static,
{
    let mut handle = tokio::task::spawn_blocking({
        let execution = execution.clone();
        move || f(Dispatch::new(execution, DriverWork::PointOfNoReturn))
    });
    tokio::select! {
        biased;
        result = &mut handle => return settle(join_result(result)?, Some(&execution)),
        _ = execution.token.cancelled() => {}
    }

    // Only a statement that won the dispatch gate keeps running, so the cancel
    // is reported as unsupported only past the point of no return. The phase is
    // set under the same lock as the token check, so it says exactly whether
    // dispatch won; an earlier read of the same call does not. A write the gate
    // refused is recorded when the worker reports what it did.
    if execution.is_past_point_of_no_return() {
        execution.record(CancelOutcome::NotSupported {
            reason: POINT_OF_NO_RETURN_REASON.to_string(),
        });
    }
    #[cfg(test)]
    execution.mark_cancel_decided();
    settle(join_result(handle.await)?, Some(&execution))
}

async fn run_cancellable<F, R>(
    execution: Arc<ToolExecution>,
    target: CancelTarget,
    f: F,
) -> Result<R, String>
where
    F: FnOnce(Dispatch) -> DispatchOutcome<R> + Send + 'static,
    R: Send + 'static,
{
    let started = DispatchState::default();
    let mut handle = tokio::task::spawn_blocking({
        let execution = execution.clone();
        let started = started.clone();
        move || f(Dispatch::tracked(execution, started))
    });
    tokio::select! {
        biased;
        result = &mut handle => return settle(join_result(result)?, Some(&execution)),
        _ = execution.token.cancelled() => {}
    }

    // Only a call that reached its dispatch point is sending something to stop.
    // A read still queued in the blocking pool sends nothing, so asking the
    // driver would report a refusal for a statement that never runs, and the
    // worker records `Stopped` when it skips instead.
    if started.has_started() {
        execution.record(request_driver_cancel(target).await);
    }
    #[cfg(test)]
    execution.mark_cancel_decided();
    settle(join_result(handle.await)?, Some(&execution))
}

/// Turns what the worker reported into what the caller answers, recording the
/// cancel outcome only now, after the worker joined.
fn settle<R>(outcome: DispatchOutcome<R>, execution: Option<&ToolExecution>) -> Result<R, String> {
    match outcome {
        DispatchOutcome::Ran(value) => Ok(value),
        DispatchOutcome::NotDispatched { cleanup_error } => {
            if let Some(execution) = execution {
                execution.record_stopped_if_nothing_was_sent();
            }
            Err(stopped_message(execution, cleanup_error))
        }
    }
}

/// The error a call answers after a cancel stopped one of its steps.
fn stopped_message(execution: Option<&ToolExecution>, cleanup_error: Option<String>) -> String {
    let message = match execution {
        Some(execution) if execution.has_dispatched() => CANCELLED_STEP_SKIPPED,
        _ => CANCELLED_BEFORE_SEND,
    };
    match cleanup_error {
        Some(error) => format!("{message} Its session could not be closed: {error}"),
        None => message.to_string(),
    }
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

fn join_result<R>(result: Result<R, tokio::task::JoinError>) -> Result<R, String> {
    result.map_err(|error| format!("Blocking task failed: {error}"))
}
