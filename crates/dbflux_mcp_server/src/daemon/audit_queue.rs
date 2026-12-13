//! Audit rows the accept loop writes without waiting for them (F18).
//!
//! A refusal or a cap row is an `INSERT` that can wait out the storage layer's
//! busy timeout. Written inline it would hold the accept loop, so one wedged
//! database would stop every legitimate peer from being accepted. The loop hands
//! the row to this queue instead and a single writer task writes them in order.
//!
//! # What is dropped, and how it is reported
//!
//! The queue holds [`AUDIT_QUEUE_CAPACITY`] rows. When a wedged database fills it,
//! the newest rows are dropped (never the loop's progress) and counted. The next
//! row that finds room is preceded by one aggregate row that says how many were
//! dropped; a count still unreported at shutdown is written then. Every drop also
//! logs a warning. The refusal rate limit ([`super::refusals`]) keeps the number
//! of rows small to begin with.
//!
//! # Shutdown
//!
//! The writer is a task of the daemon, not of the accept loop. A caller that stops
//! the daemon calls [`super::DaemonServer::shutdown`], which closes the queue and
//! waits, bounded, for the writer to drain what is queued; dropping the accept
//! loop alone closes the queue but does not wait for the writer.

use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use dbflux_core::observability::types::EventRecord;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;

/// How many rows wait for the writer before new ones are dropped.
pub(crate) const AUDIT_QUEUE_CAPACITY: usize = 256;

/// The longest the daemon waits for the writer to drain the queue when the accept
/// loop ends by itself. Each row is itself bounded by `AUDIT_WRITE_BOUND`, so a
/// wedged database cannot hold the daemon's exit for longer than this.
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
    /// The queue was full: the row was dropped, counted and logged.
    Dropped,
    /// No writer is running: the caller owns the row and must write it itself.
    NoWriter(Box<AuditJob>),
}

/// The sending side of the accept loop's audit rows.
#[derive(Debug, Default)]
pub(crate) struct AuditQueue {
    sender: StdMutex<Option<mpsc::Sender<AuditJob>>>,
    /// Rows queued and not yet written.
    outstanding: AtomicUsize,
    /// Rows dropped since the last aggregate row.
    dropped: AtomicUsize,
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
        match self.send(job) {
            Ok(()) => Enqueued::Queued,
            Err(Rejected::Full(job)) => {
                log::warn!(
                    "{}: the audit queue is full, so the row was dropped",
                    job.failure
                );
                self.dropped.fetch_add(1, Ordering::SeqCst);
                Enqueued::Dropped
            }
            Err(Rejected::NoWriter(job)) => Enqueued::NoWriter(job),
        }
    }

    /// Hands over the aggregate row for the rows dropped so far, when there are
    /// any: `take` returns the count and the caller enqueues the row with
    /// [`Self::enqueue_aggregate`], which gives the count back if it cannot.
    pub(crate) fn take_dropped(&self) -> usize {
        self.dropped.swap(0, Ordering::SeqCst)
    }

    /// Enqueues an aggregate row for `count` dropped rows; when it does not fit
    /// the count is kept for the next try. Returns the job when no writer runs.
    pub(crate) fn enqueue_aggregate(&self, job: AuditJob, count: usize) -> Option<AuditJob> {
        match self.send(job) {
            Ok(()) => None,
            Err(Rejected::Full(_)) => {
                self.dropped.fetch_add(count, Ordering::SeqCst);
                None
            }
            Err(Rejected::NoWriter(job)) => Some(*job),
        }
    }

    fn send(&self, job: AuditJob) -> Result<(), Rejected> {
        let sender = self.lock().clone();
        let Some(sender) = sender else {
            return Err(Rejected::NoWriter(Box::new(job)));
        };
        // Counted before the send so the writer's decrement never runs first.
        self.outstanding.fetch_add(1, Ordering::SeqCst);
        match sender.try_send(job) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(job)) => {
                self.outstanding.fetch_sub(1, Ordering::SeqCst);
                Err(Rejected::Full(Box::new(job)))
            }
            Err(TrySendError::Closed(job)) => {
                self.outstanding.fetch_sub(1, Ordering::SeqCst);
                Err(Rejected::NoWriter(Box::new(job)))
            }
        }
    }

    /// The writer finished one row.
    pub(crate) fn row_written(&self) {
        self.outstanding.fetch_sub(1, Ordering::SeqCst);
    }

    /// Rows queued and not yet written.
    pub(crate) fn outstanding(&self) -> usize {
        self.outstanding.load(Ordering::SeqCst)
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

enum Rejected {
    Full(Box<AuditJob>),
    NoWriter(Box<AuditJob>),
}

/// Closes the queue when the accept loop ends by any path, including being
/// dropped mid-await, so the writer task never outlives the loop that fed it.
pub(crate) struct CloseOnDrop<'queue>(pub(crate) &'queue AuditQueue);

impl Drop for CloseOnDrop<'_> {
    fn drop(&mut self) {
        self.0.close();
    }
}
