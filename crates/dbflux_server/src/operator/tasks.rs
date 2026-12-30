//! The task registries: the tasks serving operator connections, and the
//! statement tasks of one connection with their admission count (C11).

use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::task::JoinHandle;

use super::{MAX_OUTSTANDING_STATEMENTS, lock_or_recover};

/// Runs `work` as a task of its own and waits for it.
///
/// The work runs to its end even when the caller is aborted while waiting —
/// a connection task is aborted when its peer leaves or the daemon stops —
/// because a task that is dropped at its next await point cannot finish what
/// it started. It is for work whose later steps (an audit row, a rollback)
/// must not be skipped once an earlier step changed state.
pub(super) async fn run_to_completion<T>(
    work: impl Future<Output = T> + Send + 'static,
) -> Result<T, tokio::task::JoinError>
where
    T: Send + 'static,
{
    tokio::spawn(work).await
}

/// Runs `prepare` in the caller, then hands its output to `dispatch` as a task
/// of its own that runs to its end.
///
/// Aborting the caller while `prepare` waits drops it and `dispatch` never
/// starts; once `prepare` finishes the caller is only waiting, and aborting it
/// no longer stops `dispatch`. A statement uses it so that connection setup
/// stays cancellable and only the driver call with its audit row cannot be
/// interrupted.
pub(super) async fn run_after_cancellable_stage<S, T, F>(
    prepare: impl Future<Output = S>,
    dispatch: impl FnOnce(S) -> F,
) -> Result<T, tokio::task::JoinError>
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let prepared = prepare.await;
    run_to_completion(dispatch(prepared)).await
}

/// The tasks serving operator connections, mirroring the agent side's
/// registry: handles of ended connections are dropped when the next one is
/// remembered.
#[derive(Default)]
pub(super) struct ConnectionTasks {
    handles: StdMutex<Vec<JoinHandle<()>>>,
}

impl ConnectionTasks {
    pub(super) fn remember(&self, handle: JoinHandle<()>) {
        let mut handles = lock_or_recover(&self.handles);
        handles.retain(|existing| !existing.is_finished());
        handles.push(handle);
    }

    /// Aborts every connection task, then waits for each one, bounded.
    pub(super) async fn stop_all(&self, timeout: Duration) -> Vec<String> {
        let handles: Vec<JoinHandle<()>> = {
            let mut handles = lock_or_recover(&self.handles);
            std::mem::take(&mut *handles)
        };
        for handle in &handles {
            handle.abort();
        }
        let deadline = std::time::Instant::now() + timeout;
        let mut errors = Vec::new();
        for (index, handle) in handles.into_iter().enumerate() {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            match tokio::time::timeout(remaining, handle).await {
                Ok(Ok(())) => {}
                Ok(Err(join_error)) if join_error.is_cancelled() => {}
                Ok(Err(join_error)) => errors.push(format!(
                    "operator connection {index} failed while it was being stopped: {join_error}"
                )),
                Err(_) => errors.push(format!(
                    "operator connection {index} did not stop within {}ms",
                    timeout.as_millis()
                )),
            }
        }
        errors
    }
}

/// The statement tasks of one connection, so a cancel can be read while a
/// statement runs and everything stops when the connection ends. The same
/// registry holds the connection's admission count: a connection may keep at
/// most [`MAX_OUTSTANDING_STATEMENTS`] statements in flight, and the count is
/// released when a statement ends — including when its task is aborted.
#[derive(Default)]
pub(super) struct StatementTasks {
    handles: StdMutex<Vec<JoinHandle<()>>>,
    in_flight: Arc<AtomicUsize>,
}

/// One in-flight statement's admission slot. Released on drop — including
/// when the statement's task is aborted — so a refused connection's count
/// cannot leak and starve the connection of its allowance.
pub(super) struct StatementAdmission {
    in_flight: Arc<AtomicUsize>,
}

impl Drop for StatementAdmission {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Drop for StatementTasks {
    /// A connection task that is aborted — by the daemon's shutdown — drops
    /// its registry with it, and a statement task nobody holds is a detached
    /// task: dropping the registry aborts every statement it still tracks.
    fn drop(&mut self) {
        let handles = match self.handles.get_mut() {
            Ok(handles) => handles,
            Err(poisoned) => poisoned.into_inner(),
        };
        for handle in handles.drain(..) {
            handle.abort();
        }
    }
}

impl StatementTasks {
    /// One admission slot, or `None` at the cap.
    pub(super) fn try_admit(&self) -> Option<StatementAdmission> {
        let mut current = self.in_flight.load(Ordering::Relaxed);
        loop {
            if current >= MAX_OUTSTANDING_STATEMENTS {
                return None;
            }
            match self.in_flight.compare_exchange_weak(
                current,
                current + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    return Some(StatementAdmission {
                        in_flight: Arc::clone(&self.in_flight),
                    });
                }
                Err(observed) => current = observed,
            }
        }
    }

    pub(super) fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::Relaxed)
    }

    pub(super) fn remember(&self, handle: JoinHandle<()>) {
        let mut handles = lock_or_recover(&self.handles);
        handles.retain(|existing| !existing.is_finished());
        handles.push(handle);
    }

    pub(super) async fn stop_all(&self) {
        let handles: Vec<JoinHandle<()>> = {
            let mut handles = lock_or_recover(&self.handles);
            std::mem::take(&mut *handles)
        };
        for handle in handles {
            handle.abort();
        }
    }

    /// Waits for every task of the connection to finish on its own, so a
    /// reply it is still writing lands whole and no task holds the writer when
    /// the connection becomes an MCP stream.
    pub(super) async fn wait_all(&self) {
        let mut handles: Vec<AbortOnDrop> = {
            let mut handles = lock_or_recover(&self.handles);
            std::mem::take(&mut *handles)
        }
        .into_iter()
        .map(AbortOnDrop)
        .collect();
        for handle in &mut handles {
            if let Err(error) = (&mut handle.0).await
                && !error.is_cancelled()
            {
                log::warn!("an operator task did not end cleanly: {error}");
            }
        }
    }
}

/// Keeps a task owned until its join finishes, aborting it if the waiting
/// caller is cancelled or dropped first.
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}
