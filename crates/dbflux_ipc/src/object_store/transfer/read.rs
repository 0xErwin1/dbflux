//! Reading an object chunk by chunk.

use std::io::{Read as _, Seek as _, SeekFrom};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dbflux_core::{Connection, DbError, ObjectMetadata, object_changed_while_read};
use uuid::Uuid;

use super::spool::SpoolFile;
use super::{
    Handled, Job, ObjectTransfers, RecordedRead, Running, Subject, Transfer, TransferFailure, Work,
    lock, not_running, size_text, store_of,
};
use crate::object_store::{Content, ObjectStoreResponse};

/// A read of a store with ranged reads.
pub(super) struct Ranged {
    connection: Arc<dyn Connection>,
    /// The version the read started with, and stays with.
    version: ObjectMetadata,
    start: u64,
    record_once: Option<RecordedRead>,
}

/// A read from a copy of the whole object.
pub(super) struct Copied {
    job: Arc<Job>,
    file: Arc<SpoolFile>,
    size: u64,
    start: u64,
    record_once: Arc<Mutex<Option<RecordedRead>>>,
}

impl Copied {
    pub(super) fn running(&self) -> bool {
        self.job.running()
    }

    pub(super) fn remove_file(&self) {
        self.file.remove();
    }
}

#[allow(clippy::result_large_err)]
fn range_of(
    connection: &dyn Connection,
    subject: &Subject,
    version: &ObjectMetadata,
    start: u64,
    length: u64,
) -> Result<Vec<u8>, DbError> {
    if length == 0 {
        return Ok(Vec::new());
    }
    let bytes = store_of(connection)?.get_object_range_of_version(
        &subject.bucket,
        &subject.key,
        start..start + length,
        version,
    )?;
    if bytes.len() as u64 != length {
        return Err(object_changed_while_read());
    }
    Ok(bytes)
}

fn version_identity(version: &ObjectMetadata) -> String {
    format!(
        "{:?} {:?} {}",
        version.etag, version.last_modified, version.size_bytes
    )
}

#[allow(clippy::result_large_err)]
impl ObjectTransfers {
    pub(super) fn begin_read(
        self: &Arc<Self>,
        connection: &Arc<dyn Connection>,
        mut subject: Subject,
        range: Option<(u64, u64)>,
    ) -> Result<Handled, TransferFailure> {
        self.ensure_open(&subject.owner)?;
        let store = store_of(connection.as_ref())?;
        let version = store.head_object(&subject.bucket, &subject.key)?;
        let (start, end) = range.unwrap_or((0, version.size_bytes));
        let end = end.min(version.size_bytes);
        let start = start.min(end);
        subject.size = end - start;
        subject.object_size = range.map(|_| version.size_bytes);

        // Nothing to read needs no copy: it is answered, and over, at once.
        // A store that cannot name the version it read cannot be pinned to it
        // across chunks either, so the whole object is copied first.
        let pinned = version.etag.is_some() || version.last_modified.is_some();
        let record_once = range.and_then(|_| {
            pinned.then(|| RecordedRead {
                owner: subject.owner.clone(),
                bucket: subject.bucket.clone(),
                key: subject.key.clone(),
                identity: version_identity(&version),
            })
        });
        if (!store.supports_range_reads() || !pinned) && subject.size > 0 {
            let digest_needed = range.is_some() && !pinned;
            return self.begin_copy(
                connection,
                subject,
                &version,
                start,
                record_once,
                digest_needed,
            );
        }
        let size = subject.size;
        let first = size.min(self.limits.chunk_bytes);
        let data = Content(range_of(
            connection.as_ref(),
            &subject,
            &version,
            start,
            first,
        )?);

        if first == size {
            let notice = self.record_read(&subject, record_once);
            return Ok(Handled {
                response: ObjectStoreResponse::ReadStarted {
                    transfer_id: None,
                    size,
                    data,
                },
                notice,
            });
        }

        let ranged = Ranged {
            connection: Arc::clone(connection),
            version,
            start,
            record_once,
        };
        let id = self.admit(Transfer::new(subject, 0, Work::Ranged(ranged)))?;
        Ok(Handled::of(ObjectStoreResponse::ReadStarted {
            transfer_id: Some(id),
            size,
            data,
        }))
    }

    /// Records a read that reached its end. The one row of an object's ranges
    /// is tried again by the next range when it could not be written.
    fn record_read(&self, subject: &Subject, once: Option<RecordedRead>) -> Option<String> {
        if let Some(read) = &once
            && !lock(&self.state).recorded.insert(read.clone())
        {
            return None;
        }
        let notice = subject.record(None);
        if notice.is_some()
            && let Some(read) = &once
        {
            lock(&self.state).recorded.remove(read);
        }
        notice
    }

    /// Copies the object to a temporary file on a thread of its own: it may
    /// take longer than a request waits.
    fn begin_copy(
        self: &Arc<Self>,
        connection: &Arc<dyn Connection>,
        subject: Subject,
        version: &ObjectMetadata,
        start: u64,
        record_once: Option<RecordedRead>,
        digest_needed: bool,
    ) -> Result<Handled, TransferFailure> {
        let object_size = version.size_bytes;
        if object_size > self.limits.max_object_bytes {
            return Err(DbError::query_failed(format!(
                "the object is larger than {}, the largest the server copies for a store that \
                 cannot read part of an object",
                size_text(self.limits.max_object_bytes)
            ))
            .into());
        }

        let size = subject.size;
        let file = Arc::new(SpoolFile::create(&self.directory)?.0);
        let job = Arc::new(Job::default());
        let record_once = Arc::new(Mutex::new(record_once));
        let copied = Copied {
            job: Arc::clone(&job),
            file: Arc::clone(&file),
            size: object_size,
            start,
            record_once: Arc::clone(&record_once),
        };
        let owner = subject.owner.clone();
        let (bucket, key) = (subject.bucket.clone(), subject.key.clone());
        let id = self.admit(Transfer::new(subject, object_size, Work::Copy(copied)))?;

        let connection = Arc::clone(connection);
        let running = Running {
            transfers: Arc::clone(self),
            id,
            job: Arc::clone(&job),
            unrecorded: None,
            lost: "the driver stopped while it was copying the object",
        };
        let unstarted = "the server could not start a thread to copy the object";

        self.run_store_call(running, unstarted, move |running| {
            let outcome = store_of(connection.as_ref()).and_then(|store| {
                let written =
                    store.download_object_bounded(&bucket, &key, file.path(), object_size)?;
                if written != object_size {
                    return Err(object_changed_while_read());
                }
                if digest_needed {
                    let digest = store.digest_downloaded_file(file.path())?;
                    *lock(&record_once) = Some(RecordedRead {
                        owner,
                        bucket: bucket.clone(),
                        key: key.clone(),
                        identity: format!("sha256:{digest} size:{object_size}"),
                    });
                }
                Ok(())
            });
            drop(file);
            running.finish(outcome, None);
        });
        // A copy that could not start is known by now, and ends the read here.
        if let Some(Err(error)) = job.wait(Duration::ZERO) {
            return Err(self.fail(id, error));
        }

        Ok(Handled::of(ObjectStoreResponse::Preparing {
            transfer_id: id,
            size,
        }))
    }

    pub(super) fn read_chunk(
        &self,
        owner: &str,
        id: Uuid,
        offset: u64,
    ) -> Result<Handled, TransferFailure> {
        let transfer = self.transfer(owner, id)?;
        let size = transfer.subject.size;
        if offset >= size {
            return Err(self.fail(
                id,
                DbError::query_failed("the chunk is past the read's end"),
            ));
        }
        let length = (size - offset).min(self.limits.chunk_bytes);

        let data = match &transfer.work {
            Work::Ranged(ranged) => range_of(
                ranged.connection.as_ref(),
                &transfer.subject,
                &ranged.version,
                ranged.start + offset,
                length,
            ),
            Work::Copy(copied) => match copied.job.wait(self.limits.commit_wait) {
                None => {
                    return Ok(Handled::of(ObjectStoreResponse::Preparing {
                        transfer_id: id,
                        size,
                    }));
                }
                Some(outcome) => outcome.and_then(|()| copied.chunk(offset, length)),
            },
            Work::Write(_) => return Err(not_running().into()),
        };
        let data = Content(data.map_err(|error| self.fail(id, error))?);

        let mut notice = None;
        if offset + length == size && self.remove(id).is_some() {
            if let Work::Copy(copied) = &transfer.work {
                copied.remove_file();
            }
            let once = match &transfer.work {
                Work::Ranged(ranged) => ranged.record_once.clone(),
                Work::Copy(copied) => lock(&copied.record_once).clone(),
                Work::Write(_) => None,
            };
            notice = self.record_read(&transfer.subject, once);
        }
        Ok(Handled {
            response: ObjectStoreResponse::ReadData { data },
            notice,
        })
    }
}

impl Copied {
    #[allow(clippy::result_large_err)]
    fn chunk(&self, offset: u64, length: u64) -> Result<Vec<u8>, DbError> {
        debug_assert!(self.start + offset + length <= self.size);
        let read = || -> std::io::Result<Vec<u8>> {
            let mut file = std::fs::File::open(self.file.path())?;
            file.seek(SeekFrom::Start(self.start + offset))?;
            let mut bytes = Vec::new();
            file.take(length).read_to_end(&mut bytes)?;
            Ok(bytes)
        };
        match read() {
            Ok(bytes) if bytes.len() as u64 == length => Ok(bytes),
            Ok(_) => Err(object_changed_while_read()),
            Err(error) => Err(DbError::query_failed(format!(
                "the server could not read its copy of the object: {error}"
            ))),
        }
    }
}
