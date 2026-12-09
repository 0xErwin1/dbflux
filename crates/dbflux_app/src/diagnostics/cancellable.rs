use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use dbflux_core::CancelToken;

/// How often a waiting step looks at the cancellation token.
const CANCEL_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Why a blocking step did not hand back a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Interrupted {
    /// The user stopped the run; the work was left to finish on its own.
    Cancelled,
    /// The helper thread could not start or panicked.
    WorkerLost,
}

enum Slot<T> {
    Pending,
    Done(T),
    /// The waiter gave up: the worker must dispose of its own result.
    Abandoned,
    Lost,
}

struct Shared<T> {
    slot: Mutex<Slot<T>>,
    ready: Condvar,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Runs blocking `work` on a helper thread and waits for it while polling
/// `cancel`, so a call that never returns (a driver connect against a server
/// that accepts the socket and stays silent) cannot hold the run hostage.
///
/// On cancellation the thread is left running; when it eventually produces a
/// value it hands it to `discard`, which must release whatever the value
/// holds (close the connection, drop the tunnel). A value that arrived before
/// the cancellation was noticed is still returned.
pub(super) fn run_cancellable<T, W, D>(
    cancel: &CancelToken,
    work: W,
    discard: D,
) -> Result<T, Interrupted>
where
    T: Send + 'static,
    W: FnOnce() -> T + Send + 'static,
    D: FnOnce(T) + Send + 'static,
{
    let shared = Arc::new(Shared {
        slot: Mutex::new(Slot::Pending),
        ready: Condvar::new(),
    });

    let worker = shared.clone();
    let spawned = std::thread::Builder::new()
        .name("diagnostics-step".to_string())
        .spawn(move || {
            let outcome = std::panic::catch_unwind(AssertUnwindSafe(work));
            let mut slot = lock(&worker.slot);
            let abandoned = matches!(*slot, Slot::Abandoned);

            match outcome {
                Ok(value) if abandoned => {
                    drop(slot);
                    discard(value);
                }
                Ok(value) => {
                    *slot = Slot::Done(value);
                    worker.ready.notify_all();
                }
                Err(_) if abandoned => {}
                Err(_) => {
                    log::error!("A diagnostics step panicked");
                    *slot = Slot::Lost;
                    worker.ready.notify_all();
                }
            }
        });

    if let Err(error) = spawned {
        log::error!("Diagnostics could not start a worker thread: {error}");
        return Err(Interrupted::WorkerLost);
    }

    let mut slot = lock(&shared.slot);
    loop {
        match std::mem::replace(&mut *slot, Slot::Pending) {
            Slot::Done(value) => return Ok(value),
            Slot::Lost => return Err(Interrupted::WorkerLost),
            Slot::Pending | Slot::Abandoned => {}
        }

        if cancel.is_cancelled() {
            *slot = Slot::Abandoned;
            return Err(Interrupted::Cancelled);
        }

        slot = shared
            .ready
            .wait_timeout(slot, CANCEL_POLL_INTERVAL)
            .unwrap_or_else(PoisonError::into_inner)
            .0;
    }
}
