//! What runs sync in the background of the application.
//!
//! One thread owns the lock of sync, the stores, the replica, the session and
//! the engine. The application holds a [`Worker`]: it sends requests, reads the
//! state and stops it. What happens is told to [`WorkerConfig::events`].

mod answer;
mod failure;
mod request;
mod run;
mod schedule;
mod state;

#[cfg(test)]
mod tests;

use std::{
    io,
    panic::{self, AssertUnwindSafe},
    path::PathBuf,
    sync::{
        Arc, Mutex, PoisonError, RwLock,
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, Sender},
    },
    thread,
    time::Duration,
};

use dbflux_core::SecretStore;
use dbflux_core::observability::EventSink;
use dbflux_storage::SyncGate;
use dbflux_sync_client::Keyring;

use self::run::{Clock, Message, Runner};

pub use self::answer::{Answer, Reason, Refused};
pub use self::request::{Request, RequestId, Secret, Step};
pub use self::state::{
    AccountInfo, DeviceInfo, FlowKind, FlowStep, KindInfo, PreviewView, Revocation, Status,
    StoppedReason, SyncEvent, SyncState,
};
pub use dbflux_sync::Choice;

/// What the worker is given.
pub struct WorkerConfig {
    /// The database that is open. The worker opens it for itself.
    pub database: PathBuf,
    /// The gate of the `StorageRuntime` the interface writes through.
    pub gate: SyncGate,
    pub keyring: Arc<dyn Keyring>,
    /// Where the application keeps the secrets of SSH tunnels. One that takes
    /// another id in a first sync is moved there.
    pub secrets: Arc<RwLock<Box<dyn SecretStore>>>,
    /// Names the conflict copies this device makes.
    pub device_name: String,
    pub audit: Arc<dyn EventSink>,
    /// Called on the thread of the worker, in order. It must return soon.
    pub events: Box<dyn Fn(SyncEvent) + Send>,
}

/// The worker is stopped: the request was not taken.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the sync worker is not running")]
pub struct WorkerGone;

/// How long [`Worker::stop`] waits.
const STOP_WAIT: Duration = Duration::from_secs(2);

/// The thread that syncs. An application has one, and only the graphical one.
///
/// Dropping it asks the thread to end without waiting.
pub struct Worker {
    queue: Sender<Message>,
    requests: AtomicU64,
    state: Arc<Mutex<SyncState>>,
    /// Disconnects when the thread ends.
    ended: Receiver<()>,
    #[cfg(test)]
    clock: Clock,
}

impl Worker {
    pub fn start(config: WorkerConfig) -> io::Result<Self> {
        let (queue, inbox) = mpsc::channel();
        let (ending, ended) = mpsc::channel::<()>();
        let state = Arc::new(Mutex::new(SyncState::default()));
        let clock = Clock::default();
        let shared = Arc::clone(&state);
        let time = clock.clone();
        let own_queue = queue.clone();

        thread::Builder::new()
            .name("dbflux-sync".to_owned())
            .spawn(move || {
                let _ending = ending;
                let mut runner = Runner::new(config, shared, time, own_queue);
                let ran = panic::catch_unwind(AssertUnwindSafe(|| runner.run(&inbox)));
                // Closed first, so that no request is taken and then lost.
                drop(inbox);
                match ran {
                    Ok(()) => runner.ended(),
                    Err(_) => runner.crashed(),
                }
            })?;

        Ok(Self {
            queue,
            requests: AtomicU64::new(1),
            state,
            ended,
            #[cfg(test)]
            clock,
        })
    }

    /// Returns at once: what comes of the request is told as events that name
    /// it.
    pub fn send(&self, request: Request) -> Result<RequestId, WorkerGone> {
        let id = RequestId(self.requests.fetch_add(1, Ordering::Relaxed));
        self.queue
            .send(Message::Request(id, request))
            .map_err(|_| WorkerGone)?;

        Ok(id)
    }

    pub fn state(&self) -> SyncState {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Asks the thread to end and waits for it at most 2 s, so it is not called
    /// on the interface thread. `false` if it was left at work: a request can
    /// take 75 s and cannot be cut, and what it saves stands a cut anywhere.
    pub fn stop(self) -> bool {
        // It fails only if the thread is gone already.
        self.queue.send(Message::Stop).ok();

        self.ended.recv_timeout(STOP_WAIT) != Err(RecvTimeoutError::Timeout)
    }

    #[cfg(test)]
    fn advance(&self, by: Duration) {
        self.clock.advance(by);
        self.queue.send(Message::Wake).ok();
    }

    /// Returns once the thread has nothing due.
    #[cfg(test)]
    fn settle(&self) {
        let bound = Duration::from_secs(120);
        let (settling, settled) = mpsc::channel();
        let sent = self.queue.send(Message::Settle(settling)).is_ok();
        if sent {
            let waited = settled.recv_timeout(bound);
            assert_ne!(waited, Err(RecvTimeoutError::Timeout), "never settled");
        }
        // The state may show a crash only once the thread is gone.
        if !sent || self.queue.send(Message::Wake).is_err() {
            let ended = self.ended.recv_timeout(bound);
            assert_ne!(ended, Err(RecvTimeoutError::Timeout), "never ended");
        }
    }
}

impl Drop for Worker {
    /// The thread holds a sender of its own queue, so it does not notice that
    /// nobody else does.
    fn drop(&mut self) {
        // It fails only if the thread is gone already.
        self.queue.send(Message::Stop).ok();
    }
}
