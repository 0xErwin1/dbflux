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
mod reserve;
mod spool;
mod write;

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use dbflux_core::{Connection, DbError, ObjectStoreConnection};
use uuid::Uuid;

pub use self::reserve::Reservation;
use self::reserve::{Claim, Claims};
use self::spool::SpoolFile;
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

/// Why a content request failed, with what the recorder of a transfer that
/// ended there asked to be told.
#[derive(Debug)]
pub struct TransferFailure {
    pub error: DbError,
    pub notice: Option<String>,
    /// Whether the transfer's own recorder already wrote its end row.
    pub recorded: bool,
}

impl From<DbError> for TransferFailure {
    fn from(error: DbError) -> Self {
        Self {
            error,
            notice: None,
            recorded: false,
        }
    }
}

/// The transfers of one serving process.
pub struct ObjectTransfers {
    directory: PathBuf,
    limits: TransferLimits,
    state: Mutex<State>,
    /// Makes every thread start fail, as a system out of threads does.
    #[cfg(test)]
    refuse_threads: AtomicBool,
}

#[derive(Default)]
struct State {
    transfers: HashMap<Uuid, Arc<Transfer>>,
    /// The objects whose ranges are already recorded, so the many ranges of
    /// one opened read make one record.
    recorded: HashSet<RecordedRead>,
    sweeping: bool,
    /// What the changes under way claim, besides the uploads.
    reserved: HashMap<Uuid, Claims>,
    /// The sessions that are open, so a begin from any other owner is refused.
    open: HashSet<String>,
    stopped: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct RecordedRead {
    owner: String,
    bucket: String,
    key: String,
    /// The version reported by the store, or the digest of the content copied
    /// when it reports neither an ETag nor a date.
    identity: String,
}

/// The object one transfer moves and who records it.
struct Subject {
    owner: String,
    bucket: String,
    key: String,
    /// The bytes to move.
    size: u64,
    /// The size its record names, when that is not what moves: the object's,
    /// for the one record of the ranges read from it.
    object_size: Option<u64>,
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
            size: self.object_size.unwrap_or(self.size),
            error,
        })
    }
}

struct Transfer {
    subject: Arc<Subject>,
    /// The bytes of temporary file it holds.
    spooled: Arc<AtomicU64>,
    touched: Mutex<Instant>,
    /// Ended while the store call on its thread was still running. It keeps
    /// its place, its reservation and its key until that call returns, and no
    /// request reaches it.
    abandoned: AtomicBool,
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
            abandoned: AtomicBool::new(false),
            work,
        })
    }

    /// Whether the store is being written right now, which nothing stops.
    fn committing(&self) -> bool {
        matches!(&self.work, Work::Write(write) if write.committing())
    }

    /// Whether the store was ever asked to write this transfer.
    fn commit_started(&self) -> bool {
        matches!(&self.work, Work::Write(write) if write.commit_started())
    }

    /// Whether a thread of this transfer is in a store call.
    fn busy(&self) -> bool {
        self.committing() || matches!(&self.work, Work::Copy(copy) if copy.running())
    }

    fn abandoned(&self) -> bool {
        self.abandoned.load(Ordering::SeqCst)
    }

    /// Records the end of a transfer that did not finish. The temporary file
    /// goes first: the audit database is on the disk it fills.
    fn finish(&self, error: String) -> Option<String> {
        if !self.busy() {
            match &self.work {
                Work::Write(write) => write.remove_file(),
                Work::Copy(copy) => copy.remove_file(),
                Work::Ranged(_) => {}
            }
        }
        self.subject.record(Some(error))
    }
}

/// The outcome of the one store call a transfer makes on a thread of its own.
#[derive(Default)]
struct Job {
    outcome: Mutex<Option<Result<(), DbError>>>,
    notice: Mutex<Option<String>>,
    finished: Condvar,
}

impl Job {
    fn running(&self) -> bool {
        lock(&self.outcome).is_none()
    }

    /// What the record of the call asked to be told.
    fn notice(&self) -> Option<String> {
        lock(&self.notice).clone()
    }

    /// `None` while the call has not answered within `wait`. A failure is
    /// handed out once; the transfer it ends is removed with it.
    #[allow(clippy::result_large_err)]
    fn wait(&self, wait: Duration) -> Option<Result<(), DbError>> {
        let (mut outcome, _) = self
            .finished
            .wait_timeout_while(lock(&self.outcome), wait, |outcome| outcome.is_none())
            .unwrap_or_else(PoisonError::into_inner);

        match outcome.take()? {
            Ok(()) => {
                *outcome = Some(Ok(()));
                Some(Ok(()))
            }
            Err(error) => {
                *outcome = Some(Err(not_running()));
                Some(Err(error))
            }
        }
    }
}

/// The thread of one store call. Dropped without [`Running::finish`], because
/// the driver panicked, it still ends the job, or the client would ask for
/// ever and the key would stay taken.
struct Running {
    transfers: Arc<ObjectTransfers>,
    id: Uuid,
    job: Arc<Job>,
    /// A write until its thread has recorded it.
    unrecorded: Option<Unrecorded>,
    lost: &'static str,
}

struct Unrecorded {
    subject: Arc<Subject>,
    file: Arc<SpoolFile>,
    spooled: Arc<AtomicU64>,
}

impl Running {
    #[allow(clippy::result_large_err)]
    fn finish(self, outcome: Result<(), DbError>, notice: Option<String>) {
        *lock(&self.job.notice) = notice;
        *lock(&self.job.outcome) = Some(outcome);
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        // Before the job ends, so whoever waits for it finds the row written.
        // The file goes first: the audit database is on the disk it fills.
        if let Some(write) = self.unrecorded.take() {
            write.file.remove();
            write.spooled.store(0, Ordering::SeqCst);
            *lock(&self.job.notice) = write.subject.record(Some(self.lost.to_string()));
        }
        {
            let mut outcome = lock(&self.job.outcome);
            if outcome.is_none() {
                *outcome = Some(Err(DbError::query_failed(self.lost)));
            }
        }
        self.job.finished.notify_all();
        self.transfers.release(self.id);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn still_finishing(bucket: &str, key: &str) -> DbError {
    DbError::query_failed(format!(
        "an earlier change of s3://{bucket}/{key} is still finishing on the server; try again \
         when it has ended"
    ))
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
            #[cfg(test)]
            refuse_threads: AtomicBool::new(false),
        })
    }

    /// Where temporary files wait.
    pub fn directory(&self) -> &Path {
        &self.directory
    }

    /// Registers `owner` as an open session, so its transfers may begin.
    pub fn open_owner(&self, owner: &str) {
        lock(&self.state).open.insert(owner.to_string());
    }

    /// Refuses a begin from an owner whose session is not open.
    #[allow(clippy::result_large_err)]
    fn ensure_open(&self, owner: &str) -> Result<(), DbError> {
        let state = lock(&self.state);
        if state.stopped || !state.open.contains(owner) {
            return Err(DbError::query_failed(
                "the session is closed, so nothing was started".to_string(),
            ));
        }
        Ok(())
    }

    /// Ends a write whose profile no longer allows it, before it is committed.
    /// `None` when there is no such write, or its upload already started.
    pub fn refuse_commit(&self, owner: &str, id: Uuid, reason: &str) -> Option<TransferFailure> {
        let transfer = self
            .take(|held, transfer| {
                held == id && transfer.subject.owner == owner && !transfer.commit_started()
            })
            .pop()?;

        Some(TransferFailure {
            notice: transfer.finish(reason.to_string()),
            error: DbError::query_failed(reason.to_string()),
            recorded: true,
        })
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
    ) -> Result<Handled, TransferFailure> {
        use ObjectStoreRequest as Request;

        Ok(match request {
            Request::RangeReads => Handled::of(ObjectStoreResponse::RangeReads {
                supported: store_of(connection.as_ref())?.supports_range_reads(),
            }),
            Request::ReadBegin { bucket, key, range } => {
                let subject = self.subject(owner, bucket, key, TransferDirection::Read, recorder);
                self.begin_read(connection, subject, range)?
            }
            Request::ReadChunk {
                transfer_id,
                offset,
            } => self.read_chunk(owner, transfer_id, offset)?,
            Request::WriteBegin {
                bucket,
                key,
                content_type,
                size,
            } => {
                let mut subject =
                    self.subject(owner, bucket, key, TransferDirection::Write, recorder);
                subject.size = size;
                self.begin_write(connection, subject, content_type)?
            }
            Request::WriteChunk {
                transfer_id,
                offset,
                data,
            } => self.write_chunk(owner, transfer_id, offset, &data.0)?,
            Request::WriteCommit { transfer_id } => self.commit(owner, transfer_id)?,
            Request::EndTransfer { transfer_id } => self.end(owner, transfer_id),
            _ => {
                return Err(DbError::NotSupported(
                    "this request moves no object content".to_string(),
                )
                .into());
            }
        })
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
            object_size: None,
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
        if !state.sweeping {
            state.sweeping = self.sweep_while_busy();
        }
        if state.stopped || !state.open.contains(owner) {
            return refused("the session is closed, so nothing was started".to_string());
        }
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
        Ok(id)
    }

    fn transfer(&self, owner: &str, id: Uuid) -> Result<Arc<Transfer>, DbError> {
        let state = lock(&self.state);
        let transfer = state
            .transfers
            .get(&id)
            .filter(|transfer| transfer.subject.owner == owner && !transfer.abandoned())
            .ok_or_else(not_running)?;
        *lock(&transfer.touched) = Instant::now();
        Ok(Arc::clone(transfer))
    }

    fn remove(&self, id: Uuid) -> Option<Arc<Transfer>> {
        lock(&self.state).transfers.remove(&id)
    }

    /// Ends the transfer `id` with `error`, which its record and the caller
    /// get. A write the store already has goes on and records its own end.
    ///
    /// Every caller knows the transfer was admitted: its recorder owns the
    /// end row even when a close, a stop, a cancel or the sweep already took
    /// it. Failures before admission and unknown ids never reach here.
    fn fail(&self, id: Uuid, error: DbError) -> TransferFailure {
        let notice = self
            .take(|held, transfer| held == id && !transfer.committing())
            .pop()
            .and_then(|transfer| transfer.finish(error.to_string()));
        TransferFailure {
            error,
            notice,
            recorded: true,
        }
    }

    /// A client gives a transfer up. A commit under way goes on: the store may
    /// already hold the object.
    fn end(&self, owner: &str, id: Uuid) -> Handled {
        let notice = self
            .take(|held, transfer| {
                held == id && transfer.subject.owner == owner && !transfer.committing()
            })
            .pop()
            .and_then(|transfer| {
                transfer.finish("the transfer was given up before it finished".to_string())
            });
        Handled {
            response: ObjectStoreResponse::Done,
            notice,
        }
    }

    /// Ends every transfer `matching` picks and returns them. One whose thread
    /// is in a store call stays, abandoned, until that call returns.
    fn take(&self, matching: impl Fn(Uuid, &Transfer) -> bool) -> Vec<Arc<Transfer>> {
        Self::take_in(&mut lock(&self.state), matching)
    }

    fn take_in(
        state: &mut State,
        matching: impl Fn(Uuid, &Transfer) -> bool,
    ) -> Vec<Arc<Transfer>> {
        let ids: Vec<Uuid> = state
            .transfers
            .iter()
            .filter(|(id, transfer)| !transfer.abandoned() && matching(**id, transfer))
            .map(|(id, _)| *id)
            .collect();
        ids.iter()
            .filter_map(|id| {
                let transfer = Arc::clone(state.transfers.get(id)?);
                if transfer.busy() {
                    transfer.abandoned.store(true, Ordering::SeqCst);
                } else {
                    state.transfers.remove(id);
                }
                Some(transfer)
            })
            .collect()
    }

    /// Frees the place of an abandoned transfer whose store call returned.
    fn release(&self, id: Uuid) {
        let mut state = lock(&self.state);
        if state
            .transfers
            .get(&id)
            .is_some_and(|transfer| transfer.abandoned())
        {
            state.transfers.remove(&id);
        }
    }

    /// Ends the transfers of `owner`, whose session is over. A commit under
    /// way goes on and records its own outcome. Blocking.
    pub fn close_owner(&self, owner: &str) {
        // Closed and swept under the lock `admit` takes: a begin is either
        // swept or refused.
        let ended = {
            let mut state = lock(&self.state);
            state.open.remove(owner);
            state.recorded.retain(|read| read.owner != owner);
            Self::take_in(&mut state, |_, transfer| transfer.subject.owner == owner)
        };
        for transfer in ended.iter().filter(|transfer| !transfer.committing()) {
            transfer.finish("the session ended before the transfer finished".to_string());
        }
    }

    /// Ends every transfer, for a process that is stopping. Blocking.
    pub fn close_all(&self) {
        let ended: Vec<Arc<Transfer>> = {
            let mut state = lock(&self.state);
            state.stopped = true;
            state.open.clear();
            state.recorded.clear();
            state
                .transfers
                .drain()
                .map(|(_, transfer)| transfer)
                .collect()
        };
        for transfer in ended {
            let error = if transfer.committing() {
                "the server stopped before the store answered: the object may or may not have \
                 been written"
            } else {
                "the server stopped before the transfer finished"
            };
            transfer.finish(error.to_string());
        }
    }

    fn expire(&self) {
        let idle = self.limits.idle_timeout;
        let ended = self.take(|_, transfer| {
            !transfer.committing() && lock(&transfer.touched).elapsed() >= idle
        });
        for transfer in ended {
            transfer.finish("the transfer went too long without a request".to_string());
        }
    }

    /// Starts `work` on a thread of its own. `work` is dropped here when the
    /// system refuses the thread, so no lock may be held that its drop takes.
    fn start_thread(&self, work: impl FnOnce() + Send + 'static) -> std::io::Result<()> {
        #[cfg(test)]
        if self.refuse_threads.load(Ordering::SeqCst) {
            drop(work);
            return Err(std::io::Error::other("no thread"));
        }
        std::thread::Builder::new().spawn(work).map(drop)
    }

    /// Runs the store call `running` waits for on a thread of its own. When
    /// the thread cannot start, the call ends here with `unstarted`, on the
    /// calling thread, which must not hold the state.
    fn run_store_call(
        &self,
        running: Running,
        unstarted: &'static str,
        work: impl FnOnce(Running) + Send + 'static,
    ) {
        let slot = Arc::new(Mutex::new(Some(running)));
        let taken = Arc::clone(&slot);
        let started = self.start_thread(move || {
            let running = lock(&taken).take();
            if let Some(running) = running {
                work(running);
            }
        });
        if let Err(error) = started {
            log::warn!("could not start an object transfer's thread: {error}");
            let running = lock(&slot).take();
            if let Some(mut running) = running {
                running.lost = unstarted;
            }
        }
    }

    /// Ends idle transfers until none is left. False when the thread did not
    /// start, so the next transfer tries again.
    fn sweep_while_busy(self: &Arc<Self>) -> bool {
        let transfers = Arc::downgrade(self);
        let interval = (self.limits.idle_timeout / 2).min(SWEEP_INTERVAL);
        let started = self.start_thread(move || {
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
        if let Err(error) = &started {
            log::warn!("could not start the sweep of idle object transfers: {error}");
        }
        started.is_ok()
    }
}

#[cfg(test)]
mod tests;
