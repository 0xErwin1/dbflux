//! Audit rows the accept loop writes without waiting for them (F18).
//!
//! A refusal or a cap row is an `INSERT` that can wait out the storage layer's
//! busy timeout. Written inline it would hold the accept loop, so one wedged
//! database would stop every legitimate peer from being accepted. The loop hands
//! the row to this queue instead and a single writer task writes them in order.
//!
//! The queue is bounded: when the database is wedged long enough to fill it, the
//! newest rows are dropped with a warning rather than growing memory or blocking
//! the loop. The refusal rate limit ([`super::refusals`]) keeps the number of rows
//! small to begin with. Shutdown closes the queue and waits, bounded, for the
//! writer to drain what is left, so the final flush of suppressed counts still
//! reaches the log.

use std::sync::Mutex as StdMutex;
use std::time::Duration;

use dbflux_core::observability::types::EventRecord;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;

/// How many rows wait for the writer before new ones are dropped.
pub(crate) const AUDIT_QUEUE_CAPACITY: usize = 256;

/// The longest shutdown waits for the writer to drain the queue. Each row is
/// itself bounded by `AUDIT_WRITE_BOUND`, so a wedged database cannot hold the
/// daemon's exit for longer than this.
pub(crate) const AUDIT_DRAIN_BOUND: Duration = Duration::from_secs(15);

/// One row waiting to be written, with the name its failure warning uses.
#[derive(Debug)]
pub(crate) struct AuditJob {
    pub(crate) event: EventRecord,
    pub(crate) failure: &'static str,
}

/// What became of a row handed to the queue.
#[derive(Debug)]
pub(crate) enum Enqueued {
    /// The writer will write it.
    Queued,
    /// The queue was full: the row was dropped and logged.
    Dropped,
    /// No writer is running: the caller owns the row and must write it itself.
    NoWriter(Box<AuditJob>),
}

/// The sending side of the accept loop's audit rows.
#[derive(Debug, Default)]
pub(crate) struct AuditQueue {
    sender: StdMutex<Option<mpsc::Sender<AuditJob>>>,
}

impl AuditQueue {
    /// Opens the queue and returns the receiver the writer task drains.
    pub(crate) fn open(&self) -> mpsc::Receiver<AuditJob> {
        let (sender, receiver) = mpsc::channel(AUDIT_QUEUE_CAPACITY);
        *self.lock() = Some(sender);
        receiver
    }

    /// Hands one row to the writer without waiting.
    pub(crate) fn enqueue(&self, job: AuditJob) -> Enqueued {
        let sender = self.lock().clone();
        let Some(sender) = sender else {
            return Enqueued::NoWriter(Box::new(job));
        };
        match sender.try_send(job) {
            Ok(()) => Enqueued::Queued,
            Err(TrySendError::Full(job)) => {
                log::warn!(
                    "{}: the audit queue is full, so the row was dropped",
                    job.failure
                );
                Enqueued::Dropped
            }
            Err(TrySendError::Closed(job)) => Enqueued::NoWriter(Box::new(job)),
        }
    }

    /// Closes the queue: the writer ends once it has written what is queued.
    pub(crate) fn close(&self) {
        *self.lock() = None;
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<mpsc::Sender<AuditJob>>> {
        match self.sender.lock() {
            Ok(sender) => sender,
            Err(poisoned) => poisoned.into_inner(),
        }
    }
}

/// Closes the queue when the accept loop ends by any path, including being
/// dropped mid-await, so the writer task never outlives the loop that fed it.
pub(crate) struct CloseOnDrop<'queue>(pub(crate) &'queue AuditQueue);

impl Drop for CloseOnDrop<'_> {
    fn drop(&mut self) {
        self.0.close();
    }
}
