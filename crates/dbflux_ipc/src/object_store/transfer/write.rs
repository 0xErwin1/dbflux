//! Writing an object from chunks.

use std::io::Write as _;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use dbflux_core::{Connection, DbError};
use uuid::Uuid;

use super::spool::SpoolFile;
use super::{
    Handled, Job, ObjectTransfers, Subject, Transfer, Work, lock, not_running, size_text, store_of,
};
use crate::object_store::ObjectStoreResponse;

pub(super) struct Write {
    connection: Arc<dyn Connection>,
    content_type: Option<String>,
    file: Arc<SpoolFile>,
    /// The open file and how much of the object it holds.
    written: Mutex<(std::fs::File, u64)>,
    commit: Mutex<Option<Arc<Job>>>,
}

impl Write {
    pub(super) fn committing(&self) -> bool {
        lock(&self.commit).as_ref().is_some_and(|job| job.running())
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
        store_of(connection.as_ref())?;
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
            written: Mutex::new((handle, 0)),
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
    ) -> Result<Handled, DbError> {
        let transfer = self.transfer(owner, id)?;
        let Work::Write(write) = &transfer.work else {
            return Err(not_running());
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
    pub(super) fn commit(&self, owner: &str, id: Uuid) -> Result<Handled, DbError> {
        let transfer = self.transfer(owner, id)?;
        let Work::Write(write) = &transfer.work else {
            return Err(not_running());
        };
        let job = {
            let mut commit = lock(&write.commit);
            match &*commit {
                Some(job) => Arc::clone(job),
                None => {
                    if lock(&write.written).1 != transfer.subject.size {
                        drop(commit);
                        return Err(self.fail(
                            id,
                            DbError::query_failed(
                                "not all of the content arrived, so nothing was written",
                            ),
                        ));
                    }
                    let job = Arc::new(Job::default());
                    *commit = Some(Arc::clone(&job));
                    upload(&transfer, write, Arc::clone(&job));
                    job
                }
            }
        };

        match job.wait(self.limits.commit_wait) {
            None => Ok(Handled::of(ObjectStoreResponse::Committing)),
            Some(outcome) => {
                self.remove(id);
                Ok(Handled {
                    notice: outcome?,
                    response: ObjectStoreResponse::Done,
                })
            }
        }
    }
}

#[allow(clippy::result_large_err)]
fn upload(transfer: &Transfer, write: &Write, job: Arc<Job>) {
    let subject = Arc::clone(&transfer.subject);
    let spooled = Arc::clone(&transfer.spooled);
    let connection = Arc::clone(&write.connection);
    let content_type = write.content_type.clone();
    let file = Arc::clone(&write.file);

    std::thread::spawn(move || {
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
        let notice = subject.record(outcome.as_ref().err().map(ToString::to_string));
        job.finish(outcome.map(|()| notice));
    });
}
