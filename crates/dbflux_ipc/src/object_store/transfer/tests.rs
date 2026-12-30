//! The transfer rules that need a step no request can reach, or a recorder of
//! their own.

#![allow(clippy::result_large_err)]

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, mpsc};
use std::time::Duration;

use dbflux_core::{
    BucketCreateOptions, BucketCreateOutcome, BucketDetails, BucketInfo, BucketSizeEstimate,
    Connection, DbError, DbKind, DeletePrefixOutcome, DriverMetadata, ObjectListingPage,
    ObjectMetadata, ObjectStoreConnection, ObjectVersionSummary, PresignMethod, QueryHandle,
    QueryRequest, QueryResult, SchemaLoadingStrategy, SchemaSnapshot, SqlDialect,
};
use uuid::Uuid;

use super::{Handled, ObjectTransfers, TransferEnd, TransferLimits, TransferRecorder, Work};
use crate::object_store::{Content, ObjectStoreRequest as Request, ObjectStoreResponse};

const OBJECT: &[u8] = b"0123456789abcdef";
const CHANGED: &[u8] = b"ABCDEFGHIJKLMNOP";
const GROWN: &[u8] = b"0123456789abcdefX";

#[derive(Default)]
struct Store {
    uploads: Mutex<usize>,
    downloads: AtomicUsize,
    bounded_limits: Mutex<Vec<u64>>,
    panics: AtomicBool,
    no_ranges: AtomicBool,
    no_version: AtomicBool,
    object_grew: AtomicBool,
    replaced: AtomicBool,
    head_entered: Mutex<Option<mpsc::Sender<()>>>,
    head_release: Mutex<Option<mpsc::Receiver<()>>>,
}

impl Store {
    fn content(&self) -> &'static [u8] {
        if self.object_grew.load(Ordering::SeqCst) {
            GROWN
        } else if self.replaced.load(Ordering::SeqCst) {
            CHANGED
        } else {
            OBJECT
        }
    }

    fn head_size(&self) -> u64 {
        if self.object_grew.load(Ordering::SeqCst) {
            OBJECT.len() as u64
        } else {
            self.content().len() as u64
        }
    }

    fn hold_head(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        *self
            .head_entered
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(entered_tx);
        *self
            .head_release
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(release_rx);
        (entered_rx, release_tx)
    }
}

fn not_here<T>() -> Result<T, DbError> {
    Err(DbError::NotSupported("not in this fake".to_string()))
}

impl Connection for Store {
    fn metadata(&self) -> &DriverMetadata {
        unreachable!("no transfer asks for metadata")
    }
    fn ping(&self) -> Result<(), DbError> {
        Ok(())
    }
    fn close(&mut self) -> Result<(), DbError> {
        Ok(())
    }
    fn execute(&self, _request: &QueryRequest) -> Result<QueryResult, DbError> {
        not_here()
    }
    fn cancel(&self, _handle: &QueryHandle) -> Result<(), DbError> {
        not_here()
    }
    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        not_here()
    }
    fn kind(&self) -> DbKind {
        DbKind::S3
    }
    fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
        SchemaLoadingStrategy::SingleDatabase
    }
    fn dialect(&self) -> &dyn SqlDialect {
        &dbflux_core::DefaultSqlDialect
    }
    fn object_store_api(&self) -> Option<&dyn ObjectStoreConnection> {
        Some(self)
    }
}

impl ObjectStoreConnection for Store {
    fn list_buckets(&self) -> Result<Vec<BucketInfo>, DbError> {
        not_here()
    }
    fn list_objects(
        &self,
        _bucket: &str,
        _prefix: &str,
        _token: Option<&str>,
    ) -> Result<ObjectListingPage, DbError> {
        not_here()
    }
    fn head_object(&self, _bucket: &str, key: &str) -> Result<ObjectMetadata, DbError> {
        let entered = self
            .head_entered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(entered) = entered
            && entered.send(()).is_err()
        {
            return Err(DbError::query_failed("the head observer vanished"));
        }
        let release = self
            .head_release
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(release) = release
            && let Err(error) = release.recv_timeout(Duration::from_secs(5))
        {
            return Err(DbError::query_failed(format!(
                "the head was not released: {error}"
            )));
        }
        let no_version = self.no_version.load(Ordering::SeqCst);
        Ok(ObjectMetadata {
            key: key.to_string(),
            size_bytes: self.head_size(),
            content_type: None,
            last_modified: None,
            etag: (!no_version).then(|| "1".to_string()),
            storage_class: None,
            encryption: None,
            version_count: None,
        })
    }
    fn get_object(&self, _bucket: &str, _key: &str) -> Result<Vec<u8>, DbError> {
        Ok(self.content().to_vec())
    }
    fn supports_range_reads(&self) -> bool {
        !self.no_ranges.load(Ordering::SeqCst)
    }
    fn get_object_range(
        &self,
        _bucket: &str,
        _key: &str,
        range: std::ops::Range<u64>,
    ) -> Result<Vec<u8>, DbError> {
        Ok(self.content()[range.start as usize..range.end as usize].to_vec())
    }
    fn download_object(&self, _bucket: &str, _key: &str, dest: &Path) -> Result<u64, DbError> {
        self.downloads.fetch_add(1, Ordering::SeqCst);
        let content = self.content();
        std::fs::write(dest, content)
            .map_err(|error| DbError::query_failed(format!("could not write: {error}")))?;
        Ok(content.len() as u64)
    }
    fn download_object_bounded(
        &self,
        _bucket: &str,
        _key: &str,
        dest: &Path,
        limit: u64,
    ) -> Result<u64, DbError> {
        self.bounded_limits
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(limit);
        let content = self.content();
        if content.len() as u64 > limit {
            return Err(dbflux_core::object_changed_while_read());
        }
        self.downloads.fetch_add(1, Ordering::SeqCst);
        std::fs::write(dest, content)
            .map_err(|error| DbError::query_failed(format!("could not write: {error}")))?;
        Ok(content.len() as u64)
    }
    fn put_object(
        &self,
        _bucket: &str,
        _key: &str,
        _bytes: Vec<u8>,
        _content_type: Option<&str>,
    ) -> Result<(), DbError> {
        not_here()
    }
    fn upload_object(
        &self,
        _bucket: &str,
        _key: &str,
        _source_path: &Path,
        _content_type: Option<&str>,
    ) -> Result<(), DbError> {
        assert!(!self.panics.load(Ordering::SeqCst), "the driver panics");
        *self.uploads.lock().unwrap_or_else(PoisonError::into_inner) += 1;
        Ok(())
    }
    fn delete_object(&self, _bucket: &str, _key: &str) -> Result<(), DbError> {
        not_here()
    }
    fn delete_prefix(&self, _bucket: &str, _prefix: &str) -> Result<DeletePrefixOutcome, DbError> {
        not_here()
    }
    fn copy_object(&self, _bucket: &str, _source: &str, _target: &str) -> Result<(), DbError> {
        not_here()
    }
    fn presign(
        &self,
        _bucket: &str,
        _key: &str,
        _method: PresignMethod,
        _expiry: Duration,
    ) -> Result<String, DbError> {
        not_here()
    }
    fn get_bucket_details(&self, _bucket: &str) -> Result<BucketDetails, DbError> {
        not_here()
    }
    fn estimate_bucket_size(
        &self,
        _bucket: &str,
        _object_cap: u64,
    ) -> Result<BucketSizeEstimate, DbError> {
        not_here()
    }
    fn list_object_versions(
        &self,
        _bucket: &str,
        _key: &str,
    ) -> Result<Vec<ObjectVersionSummary>, DbError> {
        not_here()
    }
    fn create_bucket(
        &self,
        _bucket: &str,
        _options: BucketCreateOptions,
    ) -> Result<BucketCreateOutcome, DbError> {
        not_here()
    }
    fn delete_bucket(&self, _bucket: &str) -> Result<(), DbError> {
        not_here()
    }
}

struct Fixture {
    store: Arc<Store>,
    connection: Arc<dyn Connection>,
    transfers: Arc<ObjectTransfers>,
    directory: std::path::PathBuf,
    /// Each record, with the temporary files that existed when it was made.
    records: Arc<Mutex<Vec<(TransferEnd, usize)>>>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.transfers.close_all();
        if let Err(error) = std::fs::remove_dir_all(&self.directory)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            log::warn!("the test directory stayed: {error}");
        }
    }
}

fn files(directory: &Path) -> usize {
    std::fs::read_dir(directory).map_or(0, |entries| entries.count())
}

impl Fixture {
    fn new() -> Self {
        Self::with_limits(TransferLimits::default())
    }

    fn with_limits(limits: TransferLimits) -> Self {
        let store = Arc::new(Store::default());
        let directory =
            std::env::temp_dir().join(format!("dbflux-transfer-test-{}", Uuid::new_v4()));
        let transfers = ObjectTransfers::new(directory.clone(), limits);
        transfers.open_owner("session");
        Self {
            connection: store.clone(),
            store,
            transfers,
            directory,
            records: Arc::default(),
        }
    }

    /// A recorder that keeps what it is told and answers `notice`.
    fn recorder(&self, notice: Option<&str>) -> TransferRecorder {
        let records = Arc::clone(&self.records);
        let directory = self.directory.clone();
        let notice = notice.map(str::to_string);
        Box::new(move |end| {
            records
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((end, files(&directory)));
            notice
        })
    }

    fn records(&self) -> Vec<(TransferEnd, usize)> {
        self.records
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn ask(
        &self,
        request: Request,
        notice: Option<&str>,
    ) -> Result<Handled, super::TransferFailure> {
        self.ask_as("session", request, notice)
    }

    fn ask_as(
        &self,
        owner: &str,
        request: Request,
        notice: Option<&str>,
    ) -> Result<Handled, super::TransferFailure> {
        self.transfers
            .handle(owner, &self.connection, request, self.recorder(notice))
    }

    fn begin_write(&self, notice: Option<&str>) -> Uuid {
        let request = Request::WriteBegin {
            bucket: "b".to_string(),
            key: "k".to_string(),
            content_type: None,
            size: 3,
        };
        match self.ask(request, notice).expect("begin").response {
            ObjectStoreResponse::WriteStarted { transfer_id } => transfer_id,
            other => panic!("{other:?}"),
        }
    }

    fn commit(&self, transfer_id: Uuid) -> Result<Handled, super::TransferFailure> {
        self.ask(Request::WriteCommit { transfer_id }, None)
    }

    fn refuse_threads(&self, refuse: bool) {
        self.transfers
            .refuse_threads
            .store(refuse, Ordering::SeqCst);
    }

    fn chunk(&self, transfer_id: Uuid, offset: u64) -> Result<Handled, super::TransferFailure> {
        self.ask(
            Request::WriteChunk {
                transfer_id,
                offset,
                data: Content(b"abc".to_vec()),
            },
            None,
        )
    }

    fn read(&self, range: Option<(u64, u64)>) -> Result<Vec<u8>, super::TransferFailure> {
        let begun = self.ask(
            Request::ReadBegin {
                bucket: "b".to_string(),
                key: "k".to_string(),
                range,
            },
            None,
        )?;
        let (transfer_id, size, mut bytes) = match begun.response {
            ObjectStoreResponse::ReadStarted {
                transfer_id,
                size,
                data,
            } => (transfer_id, size, data.0),
            ObjectStoreResponse::Preparing { transfer_id, size } => {
                (Some(transfer_id), size, Vec::new())
            }
            other => panic!("{other:?}"),
        };
        while (bytes.len() as u64) < size {
            let next = self.ask(
                Request::ReadChunk {
                    transfer_id: transfer_id.expect("a transfer id"),
                    offset: bytes.len() as u64,
                },
                None,
            )?;
            match next.response {
                ObjectStoreResponse::ReadData { data } => bytes.extend(data.0),
                ObjectStoreResponse::Preparing { .. } => {}
                other => panic!("{other:?}"),
            }
        }
        Ok(bytes)
    }
}

/// A commit that looked its transfer up before the transfer was ended must not
/// upload: its record already says the write failed.
#[test]
fn a_commit_of_a_transfer_that_ended_meanwhile_uploads_nothing() {
    for end in ["given up", "session closed"] {
        let fixture = Fixture::new();
        let id = fixture.begin_write(None);
        fixture.chunk(id, 0).expect("chunk");
        let held = fixture.transfers.transfer("session", id).expect("held");

        if end == "given up" {
            fixture
                .ask(Request::EndTransfer { transfer_id: id }, None)
                .expect("ended");
        } else {
            fixture.transfers.close_owner("session");
        }
        let committed = fixture.transfers.start_commit(id, &held);
        std::thread::sleep(Duration::from_millis(100));

        assert!(committed.is_err(), "{end}");
        assert_eq!(*fixture.store.uploads.lock().expect("uploads"), 0, "{end}");
    }
}

/// The audit database is on the disk the temporary file fills.
#[test]
fn a_failed_transfer_frees_its_file_before_recording_and_keeps_the_notice() {
    let fixture = Fixture::new();
    let id = fixture.begin_write(Some("not recorded"));

    let failure = fixture.chunk(id, 1).err().expect("the chunk is refused");

    let records = fixture.records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].1, 0, "the file was still there");
    assert_eq!(failure.notice.as_deref(), Some("not recorded"));
}

#[test]
fn the_row_of_ranged_reads_names_the_objects_size_and_is_retried() {
    let fixture = Fixture::new();
    let read = |range, notice| {
        fixture
            .ask(
                Request::ReadBegin {
                    bucket: "b".to_string(),
                    key: "k".to_string(),
                    range: Some(range),
                },
                notice,
            )
            .expect("read")
    };

    let first = read((0, 3), Some("not written"));
    read((3, 9), None);
    read((9, 12), None);

    assert_eq!(first.notice.as_deref(), Some("not written"));
    let sizes: Vec<u64> = fixture.records().iter().map(|(end, _)| end.size).collect();
    assert_eq!(sizes, [16, 16], "one retry, then recorded");
}

/// A second process on the same data directory, and a restart.
#[test]
fn only_the_files_no_process_holds_are_removed_at_start() {
    let fixture = Fixture::new();
    fixture.begin_write(None);
    let abandoned = fixture.directory.join("transfer-left-over");
    std::fs::write(&abandoned, b"old").expect("a file of a process that stopped");

    let second = ObjectTransfers::new(fixture.directory.clone(), TransferLimits::default());

    // Only a Unix server keeps its directory across processes and clears it.
    assert_eq!(abandoned.exists(), !cfg!(unix));
    let left = if cfg!(unix) { 1 } else { 2 };
    assert_eq!(files(&fixture.directory), left, "the live file was removed");
    drop(second);
}

#[cfg(unix)]
#[test]
fn a_transfer_directory_open_to_others_is_closed_before_use() {
    use std::os::unix::fs::PermissionsExt;

    let fixture = Fixture::new();
    std::fs::create_dir_all(&fixture.directory).expect("directory");
    std::fs::set_permissions(&fixture.directory, std::fs::Permissions::from_mode(0o755))
        .expect("open it to others");

    fixture.begin_write(None);

    let mode = std::fs::metadata(&fixture.directory)
        .expect("metadata")
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o700);
}

/// What `work` returns, or `None` when it hangs.
fn within<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Option<T> {
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || sender.send(work()));
    receiver.recv_timeout(Duration::from_secs(5)).ok()
}

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    for _ in 0..500 {
        if done() {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("{what} did not happen");
}

#[test]
fn an_upload_whose_thread_cannot_start_fails_and_leaves_nothing_taken() {
    let fixture = Fixture::new();
    let id = fixture.begin_write(None);
    fixture.chunk(id, 0).expect("chunk");
    fixture.refuse_threads(true);
    let (transfers, connection) = (Arc::clone(&fixture.transfers), fixture.connection.clone());
    let recorder = fixture.recorder(Some("not recorded"));

    let committed = within(move || {
        let request = Request::WriteCommit { transfer_id: id };
        transfers
            .handle("session", &connection, request, recorder)
            .map(|handled| handled.response)
    });
    // A hung commit holds the state, which dropping the fixture would wait on.
    let Some(committed) = committed else {
        std::mem::forget(fixture);
        panic!("the commit hung");
    };

    let failure = committed.expect_err("the upload did not start");
    assert!(
        failure.error.to_string().contains("nothing was written"),
        "{}",
        failure.error
    );
    let records = fixture.records();
    assert_eq!(records.len(), 1);
    assert!(
        records[0]
            .0
            .error
            .as_deref()
            .is_some_and(|error| error.contains("nothing was"))
    );
    assert_eq!(records[0].1, 0, "the file was still there");
    assert_eq!(files(&fixture.directory), 0);
    fixture.refuse_threads(false);
    let again = fixture.begin_write(None);
    fixture.chunk(again, 0).expect("chunk");
    fixture.commit(again).expect("the key is free");
}

#[test]
fn a_copy_whose_thread_cannot_start_fails_at_once_and_leaves_nothing() {
    let fixture = Fixture::new();
    fixture.store.no_ranges.store(true, Ordering::SeqCst);
    fixture.refuse_threads(true);

    let read = fixture.ask(
        Request::ReadBegin {
            bucket: "b".to_string(),
            key: "k".to_string(),
            range: None,
        },
        None,
    );

    assert!(read.is_err(), "the copy did not start");
    assert_eq!(fixture.store.downloads.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.records().len(), 1);
    assert_eq!(files(&fixture.directory), 0);
}

#[test]
fn a_repeated_commit_of_a_stored_write_is_not_refused() {
    let fixture = Fixture::new();
    let id = fixture.begin_write(None);
    fixture.chunk(id, 0).expect("chunk");
    let held = fixture.transfers.transfer("session", id).expect("held");
    fixture.transfers.start_commit(id, &held).expect("started");
    wait_for("the upload", || !held.committing());

    let refused = fixture
        .transfers
        .refuse_commit("session", id, "read-only now");

    assert!(refused.is_none(), "a stored write was reported as refused");
    let done = fixture.commit(id).expect("done").response;
    assert!(matches!(done, ObjectStoreResponse::Done), "{done:?}");
}

#[test]
fn a_panic_frees_the_file_before_the_record_and_keeps_its_notice() {
    let fixture = Fixture::new();
    fixture.store.panics.store(true, Ordering::SeqCst);
    let request = Request::WriteBegin {
        bucket: "b".to_string(),
        key: "k".to_string(),
        content_type: None,
        size: 3,
    };
    let begun = fixture.ask(request, Some("not recorded")).expect("begin");
    let ObjectStoreResponse::WriteStarted { transfer_id } = begun.response else {
        panic!("a write");
    };
    fixture.chunk(transfer_id, 0).expect("chunk");

    let failure = fixture
        .commit(transfer_id)
        .err()
        .expect("the upload failed");

    assert_eq!(fixture.records()[0].1, 0, "the file was still there");
    assert_eq!(failure.notice.as_deref(), Some("not recorded"));
}

#[test]
fn a_sweeper_that_cannot_start_is_started_by_a_later_transfer() {
    let fixture = Fixture::with_limits(TransferLimits {
        idle_timeout: Duration::from_millis(200),
        ..TransferLimits::default()
    });
    fixture.refuse_threads(true);
    fixture.begin_write(None);
    fixture.refuse_threads(false);

    fixture.begin_write(None);

    wait_for("the idle transfers' end", || files(&fixture.directory) == 0);
}

/// The state is what every transfer, copy and deletion waits on.
#[test]
fn a_commit_waiting_for_a_chunk_on_disk_does_not_hold_the_state() {
    let fixture = Fixture::new();
    let id = fixture.begin_write(None);
    fixture.chunk(id, 0).expect("chunk");
    let held = fixture.transfers.transfer("session", id).expect("held");
    let Work::Write(write) = &held.work else {
        panic!("a write");
    };
    let writing = write.written.lock().expect("written");
    let (transfers, committed) = (Arc::clone(&fixture.transfers), Arc::clone(&held));
    let commit = std::thread::spawn(move || transfers.start_commit(id, &committed).map(drop));
    std::thread::sleep(Duration::from_millis(100));

    let transfers = Arc::clone(&fixture.transfers);
    let delete = within(move || {
        transfers.reserve(&Request::Delete {
            bucket: "b".to_string(),
            key: "other".to_string(),
        })
    });
    drop(writing);
    commit.join().expect("joined").expect("committed");

    assert!(delete.is_some(), "a deletion waited for the chunk");
}

#[cfg(unix)]
#[test]
fn a_file_system_without_locks_still_holds_transfer_files() {
    use std::fs::TryLockError;

    use super::spool::SpoolFile;

    let fixture = Fixture::new();
    let unsupported =
        |_: &std::fs::File| Err(TryLockError::Error(std::io::ErrorKind::Unsupported.into()));

    let created = SpoolFile::create_locked(&fixture.directory, unsupported);

    assert!(created.is_ok(), "{:?}", created.err());
    drop(created);
    let failing = |_: &std::fs::File| Err(TryLockError::WouldBlock);
    assert!(SpoolFile::create_locked(&fixture.directory, failing).is_err());
    assert_eq!(files(&fixture.directory), 0, "an empty file stayed");
}

#[test]
fn an_empty_read_of_a_store_without_ranges_is_finished_at_once() {
    let fixture = Fixture::new();
    fixture.store.no_ranges.store(true, Ordering::SeqCst);

    let read = fixture
        .ask(
            Request::ReadBegin {
                bucket: "b".to_string(),
                key: "k".to_string(),
                range: Some((16, 17)),
            },
            None,
        )
        .expect("read");

    assert!(
        matches!(
            read.response,
            ObjectStoreResponse::ReadStarted {
                transfer_id: None,
                size: 0,
                ..
            }
        ),
        "{:?}",
        read.response
    );
    assert_eq!(files(&fixture.directory), 0);
    let records = fixture.records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].0.error, None);
}

/// A begin the daemon admitted before its session closed may arrive here after.
#[test]
fn nothing_begins_for_a_closed_session_or_a_stopped_server() {
    for stop_all in [false, true] {
        let fixture = Fixture::new();
        if stop_all {
            fixture.transfers.close_all();
        } else {
            fixture.transfers.close_owner("session");
        }

        let write = fixture.ask(
            Request::WriteBegin {
                bucket: "b".to_string(),
                key: "k".to_string(),
                content_type: None,
                size: 3,
            },
            None,
        );
        fixture.store.no_ranges.store(true, Ordering::SeqCst);
        let read = fixture.ask(
            Request::ReadBegin {
                bucket: "b".to_string(),
                key: "k".to_string(),
                range: None,
            },
            None,
        );

        assert!(write.is_err() && read.is_err(), "{stop_all}");
        assert_eq!(files(&fixture.directory), 0, "{stop_all}");
    }
}

/// After a stop no change starts: an upload of one key may still be finishing.
#[test]
fn nothing_is_reserved_after_the_server_stopped() {
    let fixture = Fixture::new();
    fixture.transfers.close_all();

    let refused = fixture.transfers.reserve(&Request::Delete {
        bucket: "b".to_string(),
        key: "k".to_string(),
    });

    assert!(refused.is_err(), "a deletion was reserved after the stop");
}

/// A begin must come from an owner that opened a session.
#[test]
fn an_unknown_owner_cannot_begin_a_transfer() {
    let fixture = Fixture::new();
    let started = fixture.ask_as(
        "stranger",
        Request::WriteBegin {
            bucket: "b".to_string(),
            key: "k".to_string(),
            content_type: None,
            size: 3,
        },
        None,
    );

    assert!(started.is_err(), "an unknown owner began a transfer");
    assert_eq!(files(&fixture.directory), 0);
}

/// The fence holds without a bounded list of closed owners.
#[test]
fn a_closed_owner_stays_refused_after_other_owners_come_and_go() {
    let fixture = Fixture::new();
    fixture.transfers.close_owner("session");
    for index in 0..4096 {
        let owner = format!("other-{index}");
        fixture.transfers.open_owner(&owner);
        fixture.transfers.close_owner(&owner);
    }

    let started = fixture.ask(
        Request::WriteBegin {
            bucket: "b".to_string(),
            key: "k".to_string(),
            content_type: None,
            size: 3,
        },
        None,
    );

    assert!(
        started.is_err(),
        "a closed owner was admitted after eviction"
    );
}

/// The file handles go before the reservation is freed and the row written.
#[test]
fn a_completed_upload_closes_its_file_before_recording() {
    let fixture = Fixture::new();
    let directory = fixture.directory.clone();
    let open_at_record = Arc::new(Mutex::new(None));
    let observed = Arc::clone(&open_at_record);
    let recorder: TransferRecorder = Box::new(move |_end| {
        *observed.lock().unwrap_or_else(PoisonError::into_inner) =
            Some((open_handles_to(&directory), files(&directory)));
        None
    });
    let request = Request::WriteBegin {
        bucket: "b".to_string(),
        key: "k".to_string(),
        content_type: None,
        size: 3,
    };
    let started = fixture
        .transfers
        .handle("session", &fixture.connection, request, recorder)
        .expect("begin");
    let ObjectStoreResponse::WriteStarted { transfer_id } = started.response else {
        panic!("a write");
    };
    fixture.chunk(transfer_id, 0).expect("chunk");
    fixture.commit(transfer_id).expect("commit");

    let seen = *open_at_record
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    assert_eq!(
        seen,
        Some((0, 0)),
        "a file handle was still open when recorded"
    );
}

/// A begin the quota refuses still retries the idle sweeper.
#[test]
fn a_begin_the_quota_refuses_retries_the_sweeper() {
    let fixture = Fixture::with_limits(TransferLimits {
        idle_timeout: Duration::from_millis(200),
        max_per_owner: 1,
        ..TransferLimits::default()
    });
    fixture.refuse_threads(true);
    fixture.begin_write(None);
    fixture.refuse_threads(false);

    let refused = fixture.ask(
        Request::WriteBegin {
            bucket: "b".to_string(),
            key: "k".to_string(),
            content_type: None,
            size: 3,
        },
        None,
    );
    assert!(
        refused.is_err(),
        "the quota did not refuse the second begin"
    );
    wait_for("the idle transfers' end", || files(&fixture.directory) == 0);
    fixture.begin_write(None);
}

/// A store that names no version cannot be read in several ranges.
#[test]
fn a_read_of_several_chunks_without_a_version_copies_the_whole_object() {
    let fixture = Fixture::with_limits(TransferLimits {
        chunk_bytes: 4,
        ..TransferLimits::default()
    });
    fixture.store.no_version.store(true, Ordering::SeqCst);

    let read = fixture
        .ask(
            Request::ReadBegin {
                bucket: "b".to_string(),
                key: "k".to_string(),
                range: None,
            },
            None,
        )
        .expect("read");
    let ObjectStoreResponse::Preparing { transfer_id, size } = read.response else {
        panic!("the read was not copied: {:?}", read.response);
    };
    let mut bytes = Vec::new();
    while (bytes.len() as u64) < size {
        let next = fixture
            .ask(
                Request::ReadChunk {
                    transfer_id,
                    offset: bytes.len() as u64,
                },
                None,
            )
            .expect("chunk");
        match next.response {
            ObjectStoreResponse::ReadData { data } => bytes.extend(data.0),
            other => panic!("{other:?}"),
        }
    }

    assert_eq!(bytes, OBJECT);
    assert_eq!(fixture.store.downloads.load(Ordering::SeqCst), 1);
    let records = fixture.records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].1, 0);
}

#[test]
fn an_empty_read_without_a_version_still_ends_at_once() {
    let fixture = Fixture::new();
    fixture.store.no_version.store(true, Ordering::SeqCst);

    let read = fixture
        .ask(
            Request::ReadBegin {
                bucket: "b".to_string(),
                key: "k".to_string(),
                range: Some((16, 17)),
            },
            None,
        )
        .expect("read");

    assert!(
        matches!(
            read.response,
            ObjectStoreResponse::ReadStarted {
                transfer_id: None,
                size: 0,
                ..
            }
        ),
        "{:?}",
        read.response
    );
    assert_eq!(fixture.store.downloads.load(Ordering::SeqCst), 0);
    assert_eq!(files(&fixture.directory), 0);
    assert_eq!(fixture.records().len(), 1);
}

/// A failure after the transfer was taken still belongs to its own row.
#[test]
fn a_failure_after_the_transfer_already_ended_says_it_was_recorded() {
    for end in ["given up", "owner closed", "server stopped"] {
        let fixture = Fixture::new();
        let id = fixture.begin_write(None);
        match end {
            "given up" => {
                fixture
                    .ask(Request::EndTransfer { transfer_id: id }, None)
                    .expect("ended");
            }
            "owner closed" => fixture.transfers.close_owner("session"),
            "server stopped" => fixture.transfers.close_all(),
            other => panic!("{other}"),
        }
        assert_eq!(fixture.records().len(), 1, "{end}");

        let failure = fixture
            .transfers
            .fail(id, DbError::query_failed("too late"));
        assert!(failure.recorded, "{end}");
        assert_eq!(fixture.records().len(), 1, "{end}: a second row");
    }
}

#[test]
fn an_unknown_transfer_id_keeps_its_request_row() {
    let fixture = Fixture::new();

    let failure = match fixture.ask(
        Request::ReadChunk {
            transfer_id: Uuid::new_v4(),
            offset: 0,
        },
        None,
    ) {
        Err(failure) => failure,
        Ok(_) => panic!("an unknown transfer was served"),
    };

    assert!(!failure.recorded);
}

#[test]
fn a_copied_range_carries_the_object_size_and_is_recorded_once() {
    for (no_ranges, no_version) in [(true, false), (false, true)] {
        let fixture = Fixture::new();
        fixture.store.no_ranges.store(no_ranges, Ordering::SeqCst);
        fixture.store.no_version.store(no_version, Ordering::SeqCst);

        for range in [(0, 3), (4, 16), (2, 4)] {
            let bytes = fixture.read(Some(range)).expect("read");
            assert_eq!(bytes.len() as u64, range.1 - range.0, "{range:?}");
        }

        let records = fixture.records();
        assert_eq!(records.len(), 1, "{no_ranges}/{no_version}: {records:?}");
        assert_eq!(records[0].0.size, 16, "{no_ranges}/{no_version}");
    }
}

#[test]
fn ranges_of_a_versionless_object_are_grouped_by_its_content_not_its_size() {
    let fixture = Fixture::new();
    fixture.store.no_version.store(true, Ordering::SeqCst);

    fixture.read(Some((0, 3))).expect("first read");
    fixture.store.replaced.store(true, Ordering::SeqCst);
    fixture.read(Some((0, 3))).expect("second read");

    let records = fixture.records();
    assert_eq!(
        records.len(),
        2,
        "different content of the same size: {records:?}"
    );
    assert!(records.iter().all(|(end, _)| end.size == 16));
}

#[test]
fn a_copy_uses_the_size_it_reserved_as_the_download_limit() {
    let fixture = Fixture::new();
    fixture.store.no_ranges.store(true, Ordering::SeqCst);
    fixture.store.object_grew.store(true, Ordering::SeqCst);

    let failure = match fixture.ask(
        Request::ReadBegin {
            bucket: "b".to_string(),
            key: "k".to_string(),
            range: None,
        },
        None,
    ) {
        Err(failure) => failure,
        Ok(handled) => match handled.response {
            ObjectStoreResponse::Preparing { transfer_id, .. } => {
                match fixture.ask(
                    Request::ReadChunk {
                        transfer_id,
                        offset: 0,
                    },
                    None,
                ) {
                    Err(failure) => failure,
                    Ok(_) => panic!("the grown object was refused"),
                }
            }
            other => panic!("{other:?}"),
        },
    };

    assert!(
        failure.error.to_string().contains("changed"),
        "{}",
        failure.error
    );
    assert_eq!(
        *fixture
            .store
            .bounded_limits
            .lock()
            .unwrap_or_else(PoisonError::into_inner),
        vec![16]
    );
    assert_eq!(fixture.records().len(), 1);
    assert_eq!(files(&fixture.directory), 0);
}

#[test]
fn a_begin_that_resumes_after_its_owner_closed_is_refused() {
    let fixture = Fixture::new();
    fixture.store.no_ranges.store(true, Ordering::SeqCst);
    let (head_entered, head_release) = fixture.store.hold_head();
    let transfers = Arc::clone(&fixture.transfers);
    let connection = fixture.connection.clone();
    let reader = std::thread::spawn(move || {
        transfers
            .handle(
                "session",
                &connection,
                Request::ReadBegin {
                    bucket: "b".to_string(),
                    key: "k".to_string(),
                    range: None,
                },
                Box::new(|_| None),
            )
            .map(|handled| handled.response)
    });
    head_entered
        .recv_timeout(Duration::from_secs(5))
        .expect("head entered");
    fixture.transfers.close_owner("session");
    head_release.send(()).expect("resume");

    let outcome = reader.join().expect("joined");

    assert!(
        outcome.is_err(),
        "a begin after its owner closed was admitted: {outcome:?}"
    );
    assert_eq!(files(&fixture.directory), 0);
    assert!(fixture.records().is_empty());
    assert!(
        fixture
            .transfers
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .transfers
            .is_empty(),
        "a transfer was left behind"
    );
}

/// The handles of files still open in `directory`, where the platform shows them.
fn open_handles_to(directory: &Path) -> usize {
    #[cfg(target_os = "linux")]
    {
        std::fs::read_dir("/proc/self/fd")
            .map(|entries| {
                entries
                    .flatten()
                    .filter(|entry| {
                        std::fs::read_link(entry.path())
                            .is_ok_and(|target| target.starts_with(directory))
                    })
                    .count()
            })
            .unwrap_or(0)
    }
    #[cfg(not(target_os = "linux"))]
    {
        files(directory)
    }
}
