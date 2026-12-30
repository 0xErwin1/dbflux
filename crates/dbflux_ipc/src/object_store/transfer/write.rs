//! Writing an object from chunks.

use std::io::Write as _;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use dbflux_core::{Connection, DbError};
use uuid::Uuid;

use super::spool::SpoolFile;
use super::{
    Claim, Handled, Job, ObjectTransfers, Running, Subject, Transfer, TransferFailure, Unrecorded,
    Work, lock, not_running, size_text, store_of,
};
use crate::object_store::ObjectStoreResponse;

pub(super) struct Write {
    connection: Arc<dyn Connection>,
    content_type: Option<String>,
    file: Arc<SpoolFile>,
    /// The open file and how much of the object it holds.
    pub(super) written: Mutex<(Option<std::fs::File>, u64)>,
    commit: Mutex<Option<Arc<Job>>>,
}

impl Write {
    pub(super) fn committing(&self) -> bool {
        lock(&self.commit).as_ref().is_some_and(|job| job.running())
    }

    pub(super) fn commit_started(&self) -> bool {
        lock(&self.commit).is_some()
    }

    /// Closes the writing handle so no open file holds the spool's blocks.
    pub(super) fn close_handle(&self) {
        let mut written = lock(&self.written);
        written.0 = None;
    }

    pub(super) fn remove_file(&self) {
        self.close_handle();
        self.file.remove();
    }

    #[allow(clippy::result_large_err)]
    fn append(&self, offset: u64, data: &[u8], size: u64) -> Result<(), DbError> {
        if lock(&self.commit).is_some() {
            return Err(DbError::query_failed(
                "the write is already being committed",
            ));
        }
        let mut written = lock(&self.written);
        let (file, held) = &mut *written;
        if offset != *held || data.len() as u64 > size - *held {
            return Err(DbError::query_failed(
                "a chunk did not continue the content announced for this write",
            ));
        }
        let Some(file) = file.as_mut() else {
            return Err(DbError::query_failed(
                "the write's temporary file was already closed",
            ));
        };
        file.write_all(data).map_err(|error| {
            DbError::query_failed(format!("the server could not keep the content: {error}"))
        })?;
        *held += data.len() as u64;
        Ok(())
    }
}

#[allow(clippy::result_large_err)]
impl ObjectTransfers {
    pub(super) fn begin_write(
        self: &Arc<Self>,
        connection: &Arc<dyn Connection>,
        subject: Subject,
        content_type: Option<String>,
    ) -> Result<Handled, DbError> {
        self.ensure_open(&subject.owner)?;
        if !store_of(connection.as_ref())?.supports_content_writes() {
            return Err(DbError::NotSupported(
                "this connection's driver cannot write object content".to_string(),
            ));
        }
        lock(&self.state).free_for(&Claim::write(&subject.bucket, &subject.key))?;
        let size = subject.size;
        if size > self.limits.max_object_bytes {
            return Err(DbError::query_failed(format!(
                "the object is larger than {}, the most a single upload carries",
                size_text(self.limits.max_object_bytes)
            )));
        }
        let (file, handle) = SpoolFile::create(&self.directory)?;
        let write = Write {
            connection: Arc::clone(connection),
            content_type,
            file: Arc::new(file),
            written: Mutex::new((Some(handle), 0)),
            commit: Mutex::new(None),
        };
        let id = self.admit(Transfer::new(subject, size, Work::Write(write)))?;

        Ok(Handled::of(ObjectStoreResponse::WriteStarted {
            transfer_id: id,
        }))
    }

    pub(super) fn write_chunk(
        &self,
        owner: &str,
        id: Uuid,
        offset: u64,
        data: &[u8],
    ) -> Result<Handled, TransferFailure> {
        let transfer = self.transfer(owner, id)?;
        let Work::Write(write) = &transfer.work else {
            return Err(not_running().into());
        };
        if data.len() as u64 > self.limits.chunk_bytes {
            let error = DbError::query_failed("a chunk is larger than one request carries");
            return Err(self.fail(id, error));
        }
        write
            .append(offset, data, transfer.subject.size)
            .map_err(|error| self.fail(id, error))?;

        Ok(Handled::of(ObjectStoreResponse::Done))
    }

    /// Starts the upload once, on a thread of its own, and waits a while for
    /// it. The thread records the outcome, whether or not anyone asks again.
    pub(super) fn commit(
        self: &Arc<Self>,
        owner: &str,
        id: Uuid,
    ) -> Result<Handled, TransferFailure> {
        let transfer = self.transfer(owner, id)?;
        let job = self.start_commit(id, &transfer)?;

        match job.wait(self.limits.commit_wait) {
            None => Ok(Handled::of(ObjectStoreResponse::Committing)),
            Some(outcome) => {
                self.remove(id);
                match outcome {
                    Ok(()) => Ok(Handled {
                        response: ObjectStoreResponse::Done,
                        notice: job.notice(),
                    }),
                    Err(error) => Err(TransferFailure {
                        error,
                        notice: job.notice(),
                        recorded: true,
                    }),
                }
            }
        }
    }

    /// The upload of `transfer`, started if it was not yet. The state stays
    /// locked from the check that the transfer and its key are free until the
    /// commit is marked, so nothing ends it or commits the same key in
    /// between. The thread starts after the lock is released.
    pub(super) fn start_commit(
        self: &Arc<Self>,
        id: Uuid,
        transfer: &Transfer,
    ) -> Result<Arc<Job>, TransferFailure> {
        let Work::Write(write) = &transfer.work else {
            return Err(TransferFailure {
                error: not_running(),
                notice: None,
                recorded: true,
            });
        };
        // Read before the state is locked: a chunk holds this while it writes
        // to disk.
        let complete = lock(&write.written).1 == transfer.subject.size;
        let prepared = {
            let state = lock(&self.state);
            if !state.transfers.contains_key(&id) || transfer.abandoned() {
                return Err(TransferFailure {
                    error: not_running(),
                    notice: None,
                    recorded: true,
                });
            }
            if let Some(job) = lock(&write.commit).as_ref() {
                return Ok(Arc::clone(job));
            }
            let subject = &transfer.subject;
            if !complete {
                Err(DbError::query_failed(
                    "not all of the content arrived, so nothing was written",
                ))
            } else {
                state
                    .free_for(&Claim::write(&subject.bucket, &subject.key))
                    .map(|()| {
                        let job = Arc::new(Job::default());
                        *lock(&write.commit) = Some(Arc::clone(&job));
                        job
                    })
            }
        };

        match prepared {
            Ok(job) => {
                write.close_handle();
                self.upload(id, transfer, write, Arc::clone(&job));
                Ok(job)
            }
            Err(refusal) => Err(self.fail(id, refusal)),
        }
    }

    fn upload(self: &Arc<Self>, id: Uuid, transfer: &Transfer, write: &Write, job: Arc<Job>) {
        let subject = Arc::clone(&transfer.subject);
        let spooled = Arc::clone(&transfer.spooled);
        let connection = Arc::clone(&write.connection);
        let content_type = write.content_type.clone();
        let file = Arc::clone(&write.file);
        let running = Running {
            transfers: Arc::clone(self),
            id,
            job,
            unrecorded: Some(Unrecorded {
                subject: Arc::clone(&subject),
                file: Arc::clone(&file),
                spooled: Arc::clone(&spooled),
            }),
            lost: "the driver stopped while it was writing the object: it may or may not have \
                   been stored",
        };
        let unstarted = "the server could not start the upload, so nothing was written";

        self.run_store_call(running, unstarted, move |mut running| {
            let outcome = store_of(connection.as_ref()).and_then(|store| {
                store.upload_object(
                    &subject.bucket,
                    &subject.key,
                    file.path(),
                    content_type.as_deref(),
                )
            });
            file.remove();
            spooled.store(0, Ordering::SeqCst);
            // A session that ended meanwhile no longer holds the connection.
            drop(connection);
            running.unrecorded = None;
            let notice = subject.record(outcome.as_ref().err().map(ToString::to_string));
            running.finish(outcome, notice);
        });
    }
}
