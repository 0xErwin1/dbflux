//! The serving side of object content (driver protocol v1.12): the reads and
//! writes under way, their limits and their temporary files. The daemon's
//! operator tunnel and the driver host serve the same requests with it.
//!
//! A read of a store with ranged reads asks the store for one chunk per
//! request, pinned to the version the read started with. A store without them
//! is copied once to a temporary file and read from the copy. A write collects
//! its chunks in a temporary file and hands the whole file to
//! `upload_object`, so nothing reaches the store before the commit.
//!
//! No request names a file: the temporary files are named here.

mod read;
mod spool;
mod write;

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use dbflux_core::{Connection, DbError, ObjectStoreConnection};
use uuid::Uuid;

use super::{CONTENT_CHUNK_BYTES, ObjectStoreRequest, ObjectStoreResponse};

const GIB: u64 = 1024 * 1024 * 1024;

/// How often idle transfers are looked for, at most.
const SWEEP_INTERVAL: Duration = Duration::from_secs(30);

/// What the transfers of one serving process may take.
#[derive(Debug, Clone, Copy)]
pub struct TransferLimits {
    /// The most content one request or response carries.
    pub chunk_bytes: u64,
    /// The largest object that waits in a temporary file: what one S3
    /// `PutObject` accepts, the desktop's own limit for an upload.
    pub max_object_bytes: u64,
    /// The transfers one session may have under way.
    pub max_per_owner: usize,
    pub max_total: usize,
    /// The bytes of temporary files one session may hold.
    pub max_owner_spool_bytes: u64,
    pub max_total_spool_bytes: u64,
    /// How long a transfer may go without a request before it is ended.
    pub idle_timeout: Duration,
    /// How long one request waits for the store before answering that it
    /// has not finished yet.
    pub commit_wait: Duration,
}

impl Default for TransferLimits {
    fn default() -> Self {
        Self {
            chunk_bytes: CONTENT_CHUNK_BYTES,
            max_object_bytes: 5 * GIB,
            max_per_owner: 8,
            max_total: 64,
            max_owner_spool_bytes: 5 * GIB,
            max_total_spool_bytes: 10 * GIB,
            idle_timeout: Duration::from_secs(600),
            commit_wait: Duration::from_secs(10),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransferDirection {
    Read,
    Write,
}

/// How one transfer ended. It names the object and never carries content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferEnd {
    pub direction: TransferDirection,
    pub bucket: String,
    pub key: String,
    pub size: u64,
    pub error: Option<String>,
}

/// Records how a transfer ended, once. It returns what the caller must be told
/// about the record, and it blocks, so it is never called on an async task.
pub type TransferRecorder = Box<dyn FnOnce(TransferEnd) -> Option<String> + Send>;

/// The answer to one content request.
pub struct Handled {
    pub response: ObjectStoreResponse,
    /// What the recorder of a transfer that ended here asked to be told.
    pub notice: Option<String>,
}

impl Handled {
    fn of(response: ObjectStoreResponse) -> Self {
        Self {
            response,
            notice: None,
        }
    }
}

/// The transfers of one serving process.
pub struct ObjectTransfers {
    directory: PathBuf,
    limits: TransferLimits,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    transfers: HashMap<Uuid, Arc<Transfer>>,
    /// The versions whose ranged reads are already recorded, so the many
    /// ranges of one opened object make one record.
    recorded: HashSet<RangedRead>,
    sweeping: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct RangedRead {
    owner: String,
    bucket: String,
    key: String,
    version: String,
}

/// The object one transfer moves and who records it.
struct Subject {
    owner: String,
    bucket: String,
    key: String,
    /// The bytes to move.
    size: u64,
    direction: TransferDirection,
    recorder: Mutex<Option<TransferRecorder>>,
}

impl Subject {
    fn record(&self, error: Option<String>) -> Option<String> {
        let recorder = lock(&self.recorder).take()?;
        recorder(TransferEnd {
            direction: self.direction,
            bucket: self.bucket.clone(),
            key: self.key.clone(),
            size: self.size,
            error,
        })
    }
}

struct Transfer {
    subject: Arc<Subject>,
    /// The bytes of temporary file it holds.
    spooled: Arc<AtomicU64>,
    touched: Mutex<Instant>,
    work: Work,
}

enum Work {
    Ranged(read::Ranged),
    Copy(read::Copied),
    Write(write::Write),
}

impl Transfer {
    fn new(subject: Subject, spooled: u64, work: Work) -> Arc<Self> {
        Arc::new(Self {
            subject: Arc::new(subject),
            spooled: Arc::new(AtomicU64::new(spooled)),
            touched: Mutex::new(Instant::now()),
            work,
        })
    }

    /// Whether the store is being written right now, which nothing stops.
    fn committing(&self) -> bool {
        matches!(&self.work, Work::Write(write) if write.committing())
    }
}

/// The outcome of the one store call a transfer makes on a thread of its own.
#[derive(Default)]
struct Job {
    outcome: Mutex<Option<Result<Option<String>, DbError>>>,
    finished: Condvar,
}

impl Job {
    fn finish(&self, outcome: Result<Option<String>, DbError>) {
        *lock(&self.outcome) = Some(outcome);
        self.finished.notify_all();
    }

    fn running(&self) -> bool {
        lock(&self.outcome).is_none()
    }

    /// `None` while the call has not answered within `wait`. A failure is
    /// handed out once; the transfer it ends is removed with it.
    #[allow(clippy::result_large_err)]
    fn wait(&self, wait: Duration) -> Option<Result<Option<String>, DbError>> {
        let (mut outcome, _) = self
            .finished
            .wait_timeout_while(lock(&self.outcome), wait, |outcome| outcome.is_none())
            .unwrap_or_else(PoisonError::into_inner);

        match outcome.take()? {
            Ok(notice) => {
                *outcome = Some(Ok(notice.clone()));
                Some(Ok(notice))
            }
            Err(error) => {
                *outcome = Some(Err(not_running()));
                Some(Err(error))
            }
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn not_running() -> DbError {
    DbError::query_failed(
        "This transfer is no longer running: it ended, or went too long without a request. \
         Start it again.",
    )
}

fn size_text(bytes: u64) -> String {
    if bytes >= GIB && bytes.is_multiple_of(GIB) {
        format!("{} GiB", bytes / GIB)
    } else {
        format!("{bytes} bytes")
    }
}

#[allow(clippy::result_large_err)]
fn store_of(connection: &dyn Connection) -> Result<&dyn ObjectStoreConnection, DbError> {
    connection
        .object_store_api()
        .ok_or_else(|| DbError::NotSupported("this connection has no object storage".to_string()))
}

#[allow(clippy::result_large_err)]
impl ObjectTransfers {
    /// Transfers whose temporary files wait in `directory`, which must belong
    /// to this process alone: what an earlier one left there is removed.
    pub fn new(directory: PathBuf, limits: TransferLimits) -> Arc<Self> {
        spool::remove_left_over(&directory);
        Arc::new(Self {
            directory,
            limits,
            state: Mutex::default(),
        })
    }

    /// Where temporary files wait.
    pub fn directory(&self) -> &Path {
        &self.directory
    }

    /// Serves one content request of `owner` against its `connection`.
    /// `recorder` is kept by a request that begins a transfer and records how
    /// it ended; a request refused here records nothing. Blocking.
    pub fn handle(
        self: &Arc<Self>,
        owner: &str,
        connection: &Arc<dyn Connection>,
        request: ObjectStoreRequest,
        recorder: TransferRecorder,
    ) -> Result<Handled, DbError> {
        use ObjectStoreRequest as Request;

        match request {
            Request::RangeReads => Ok(Handled::of(ObjectStoreResponse::RangeReads {
                supported: store_of(connection.as_ref())?.supports_range_reads(),
            })),
            Request::ReadBegin { bucket, key, range } => {
                let subject = self.subject(owner, bucket, key, TransferDirection::Read, recorder);
                self.begin_read(connection, subject, range)
            }
            Request::ReadChunk {
                transfer_id,
                offset,
            } => self.read_chunk(owner, transfer_id, offset),
            Request::WriteBegin {
                bucket,
                key,
                content_type,
                size,
            } => {
                let mut subject =
                    self.subject(owner, bucket, key, TransferDirection::Write, recorder);
                subject.size = size;
                self.begin_write(connection, subject, content_type)
            }
            Request::WriteChunk {
                transfer_id,
                offset,
                data,
            } => self.write_chunk(owner, transfer_id, offset, &data.0),
            Request::WriteCommit { transfer_id } => self.commit(owner, transfer_id),
            Request::EndTransfer { transfer_id } => Ok(self.end(owner, transfer_id)),
            _ => Err(DbError::NotSupported(
                "this request moves no object content".to_string(),
            )),
        }
    }

    fn subject(
        &self,
        owner: &str,
        bucket: String,
        key: String,
        direction: TransferDirection,
        recorder: TransferRecorder,
    ) -> Subject {
        Subject {
            owner: owner.to_string(),
            bucket,
            key,
            size: 0,
            direction,
            recorder: Mutex::new(Some(recorder)),
        }
    }

    /// Takes a place for `transfer`, or refuses it naming the limit in the
    /// way.
    fn admit(self: &Arc<Self>, transfer: Arc<Transfer>) -> Result<Uuid, DbError> {
        let limits = &self.limits;
        let owner = &transfer.subject.owner;
        let spooled = transfer.spooled.load(Ordering::SeqCst);
        let refused = |message: String| Err(DbError::query_failed(message));

        let mut state = lock(&self.state);
        let held = |of_owner: bool| {
            state
                .transfers
                .values()
                .filter(|other| !of_owner || other.subject.owner == *owner)
                .map(|other| other.spooled.load(Ordering::SeqCst))
                .fold((0usize, 0u64), |(count, bytes), more| {
                    (count + 1, bytes + more)
                })
        };
        let (own_count, own_bytes) = held(true);
        let (count, bytes) = held(false);

        if own_count >= limits.max_per_owner {
            return refused(format!(
                "this connection already has {} object transfers under way, the most it may; \
                 wait for one to finish",
                limits.max_per_owner
            ));
        }
        if count >= limits.max_total {
            return refused(format!(
                "the server already has {} object transfers under way, the most it takes; try \
                 again later",
                limits.max_total
            ));
        }
        if spooled > 0 && own_bytes + spooled > limits.max_owner_spool_bytes {
            return refused(format!(
                "the object transfers of this connection would hold more than {} on the server; \
                 wait for one to finish",
                size_text(limits.max_owner_spool_bytes)
            ));
        }
        if spooled > 0 && bytes + spooled > limits.max_total_spool_bytes {
            return refused(format!(
                "the object transfers of the server would hold more than {}; try again later",
                size_text(limits.max_total_spool_bytes)
            ));
        }

        let id = Uuid::new_v4();
        state.transfers.insert(id, transfer);
        if !state.sweeping {
            state.sweeping = true;
            self.sweep_while_busy();
        }
        Ok(id)
    }

    fn transfer(&self, owner: &str, id: Uuid) -> Result<Arc<Transfer>, DbError> {
        let state = lock(&self.state);
        let transfer = state
            .transfers
            .get(&id)
            .filter(|transfer| transfer.subject.owner == owner)
            .ok_or_else(not_running)?;
        *lock(&transfer.touched) = Instant::now();
        Ok(Arc::clone(transfer))
    }

    fn remove(&self, id: Uuid) -> Option<Arc<Transfer>> {
        lock(&self.state).transfers.remove(&id)
    }

    /// Ends the transfer `id` with `error`, which its record and the caller
    /// get.
    fn fail(&self, id: Uuid, error: DbError) -> DbError {
        if let Some(transfer) = self.remove(id) {
            transfer.subject.record(Some(error.to_string()));
        }
        error
    }

    /// A client gives a transfer up. A commit under way goes on: the store may
    /// already hold the object.
    fn end(&self, owner: &str, id: Uuid) -> Handled {
        let mut notice = None;
        if let Ok(transfer) = self.transfer(owner, id)
            && !transfer.committing()
            && let Some(transfer) = self.remove(id)
        {
            notice = transfer.subject.record(Some(
                "the transfer was given up before it finished".to_string(),
            ));
        }
        Handled {
            response: ObjectStoreResponse::Done,
            notice,
        }
    }

    fn take(&self, matching: impl Fn(&Transfer) -> bool) -> Vec<Arc<Transfer>> {
        let mut state = lock(&self.state);
        let ids: Vec<Uuid> = state
            .transfers
            .iter()
            .filter(|(_, transfer)| matching(transfer))
            .map(|(id, _)| *id)
            .collect();
        ids.iter()
            .filter_map(|id| state.transfers.remove(id))
            .collect()
    }

    /// Ends the transfers of `owner`, whose session is over. A commit under
    /// way goes on and records its own outcome. Blocking.
    pub fn close_owner(&self, owner: &str) {
        let ended = self.take(|transfer| transfer.subject.owner == owner);
        lock(&self.state)
            .recorded
            .retain(|read| read.owner != owner);
        for transfer in ended.iter().filter(|transfer| !transfer.committing()) {
            transfer.subject.record(Some(
                "the session ended before the transfer finished".to_string(),
            ));
        }
    }

    /// Ends every transfer, for a process that is stopping. Blocking.
    pub fn close_all(&self) {
        for transfer in self.take(|_| true) {
            let error = if transfer.committing() {
                "the server stopped before the store answered: the object may or may not have \
                 been written"
            } else {
                "the server stopped before the transfer finished"
            };
            transfer.subject.record(Some(error.to_string()));
        }
    }

    fn expire(&self) {
        let idle = self.limits.idle_timeout;
        let ended = self
            .take(|transfer| !transfer.committing() && lock(&transfer.touched).elapsed() >= idle);
        for transfer in ended {
            transfer.subject.record(Some(
                "the transfer went too long without a request".to_string(),
            ));
        }
    }

    /// Ends idle transfers until none is left.
    fn sweep_while_busy(self: &Arc<Self>) {
        let transfers = Arc::downgrade(self);
        let interval = (self.limits.idle_timeout / 2).min(SWEEP_INTERVAL);
        std::thread::spawn(move || {
            loop {
                std::thread::sleep(interval);
                let Some(transfers) = transfers.upgrade() else {
                    return;
                };
                transfers.expire();
                let mut state = lock(&transfers.state);
                if state.transfers.is_empty() {
                    state.sweeping = false;
                    return;
                }
            }
        });
    }
}
