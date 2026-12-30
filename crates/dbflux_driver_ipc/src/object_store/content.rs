//! Object content in chunks: reading what the machine holds and sending it
//! what is to be written. A transfer that fails here is given up, so the
//! machine keeps nothing of it.

use std::io::{Read, Write as _};
use std::path::Path;

use dbflux_core::DbError;
use dbflux_ipc::CONTENT_CHUNK_BYTES;
use dbflux_ipc::driver_protocol::DriverRequestBody;
use dbflux_ipc::object_store::{
    Content, ObjectStoreRequest as Request, ObjectStoreResponse as Response,
};
use uuid::Uuid;

use super::unexpected;
use crate::connection::{IpcConnection, object_store_answer};

/// The most bytes reserved for a read before any of it arrives.
const MAX_RESERVED_BYTES: u64 = 64 * 1024 * 1024;

/// A read that began: its length, its first chunk and, when there is more, the
/// transfer to ask for the rest.
struct Reading {
    transfer_id: Option<Uuid>,
    size: u64,
    first: Vec<u8>,
}

#[allow(clippy::result_large_err)]
impl IpcConnection {
    /// Asks, once, whether the store behind the session reads byte ranges.
    pub fn probe_object_content(mut self) -> Self {
        if self.carries_object_content() {
            match self.object_store_call(Request::RangeReads) {
                Ok(Response::RangeReads { supported }) => self.range_reads = supported,
                Ok(_) => log::warn!("Unexpected answer about ranged object reads"),
                Err(error) => log::warn!("Could not ask about ranged object reads: {error}"),
            }
        }
        self
    }

    pub(super) fn require_content(&self) -> Result<(), DbError> {
        if self.carries_object_content() {
            return Ok(());
        }
        Err(DbError::NotSupported(
            "Reading, writing, uploading and downloading object content is not supported over \
             this connection yet"
                .to_string(),
        ))
    }

    fn begin_read(
        &self,
        bucket: &str,
        key: &str,
        range: Option<(u64, u64)>,
    ) -> Result<Reading, DbError> {
        self.require_content()?;
        let request = Request::ReadBegin {
            bucket: bucket.to_string(),
            key: key.to_string(),
            range,
        };
        match self.object_store_call(request)? {
            Response::ReadStarted {
                transfer_id,
                size,
                data,
            } => {
                if data.0.len() as u64 > size {
                    return Err(self.give_up(transfer_id, unexpected()));
                }
                Ok(Reading {
                    transfer_id,
                    size,
                    first: data.0,
                })
            }
            Response::Preparing { transfer_id, size } => Ok(Reading {
                transfer_id: Some(transfer_id),
                size,
                first: Vec::new(),
            }),
            _ => Err(unexpected()),
        }
    }

    /// Hands every chunk of `reading` to `sink`, in order.
    fn finish_read(
        &self,
        reading: Reading,
        mut sink: impl FnMut(&[u8]) -> Result<(), DbError>,
    ) -> Result<u64, DbError> {
        let Reading {
            transfer_id,
            size,
            first,
        } = reading;
        let mut received = first.len() as u64;
        let outcome = sink(&first).and_then(|()| {
            while received < size {
                let request = Request::ReadChunk {
                    transfer_id: transfer_id.ok_or_else(unexpected)?,
                    offset: received,
                };
                match self.object_store_call(request)? {
                    Response::ReadData { data }
                        if !data.0.is_empty() && data.0.len() as u64 <= size - received =>
                    {
                        sink(&data.0)?;
                        received += data.0.len() as u64;
                    }
                    Response::Preparing { .. } => {}
                    _ => return Err(unexpected()),
                }
            }
            Ok(())
        });

        match outcome {
            Ok(()) => Ok(received),
            Err(error) => Err(self.give_up(transfer_id, error)),
        }
    }

    /// Tells the machine to drop a transfer that failed here.
    fn give_up(&self, transfer_id: Option<Uuid>, error: DbError) -> DbError {
        if let Some(transfer_id) = transfer_id
            && let Err(ending) = self.object_done(Request::EndTransfer { transfer_id })
        {
            log::warn!("Could not give up an object transfer: {ending}");
        }
        error
    }

    pub(super) fn read_object(
        &self,
        bucket: &str,
        key: &str,
        range: Option<(u64, u64)>,
    ) -> Result<Vec<u8>, DbError> {
        let reading = self.begin_read(bucket, key, range)?;
        let reserved = reading.size.min(MAX_RESERVED_BYTES);
        let mut bytes = Vec::with_capacity(usize::try_from(reserved).unwrap_or_default());
        self.finish_read(reading, |chunk| {
            bytes.extend_from_slice(chunk);
            Ok(())
        })?;
        Ok(bytes)
    }

    /// Writes the object to `dest` as the S3 driver does: the destination is
    /// created once the object answers, and keeps what arrived if the read
    /// fails later.
    pub(super) fn download(&self, bucket: &str, key: &str, dest: &Path) -> Result<u64, DbError> {
        let reading = self.begin_read(bucket, key, None)?;
        let transfer_id = reading.transfer_id;
        let mut file = std::fs::File::create(dest).map_err(|error| {
            let error =
                DbError::query_failed(format!("Failed to create {}: {error}", dest.display()));
            self.give_up(transfer_id, error)
        })?;

        self.finish_read(reading, |chunk| {
            file.write_all(chunk).map_err(|error| {
                DbError::query_failed(format!("Failed to write {}: {error}", dest.display()))
            })
        })
    }

    pub(super) fn upload(
        &self,
        bucket: &str,
        key: &str,
        source_path: &Path,
        content_type: Option<&str>,
    ) -> Result<(), DbError> {
        self.require_content()?;
        let failed = |error: std::io::Error| {
            DbError::query_failed(format!(
                "Failed to stream {}: {error}",
                source_path.display()
            ))
        };
        let mut file = std::fs::File::open(source_path).map_err(failed)?;
        let size = file.metadata().map_err(failed)?.len();

        self.write_object(
            bucket,
            key,
            content_type,
            size,
            &mut file,
            &source_path.display().to_string(),
        )
    }

    /// Sends `size` bytes of `source`, named `from` in a failure, and commits
    /// them.
    pub(super) fn write_object(
        &self,
        bucket: &str,
        key: &str,
        content_type: Option<&str>,
        size: u64,
        source: &mut dyn Read,
        from: &str,
    ) -> Result<(), DbError> {
        self.require_content()?;
        let request = Request::WriteBegin {
            bucket: bucket.to_string(),
            key: key.to_string(),
            content_type: content_type.map(str::to_string),
            size,
        };
        let Response::WriteStarted { transfer_id } = self.object_store_call(request)? else {
            return Err(unexpected());
        };

        self.send_chunks(transfer_id, size, source, from)
            .map_err(|error| self.give_up(Some(transfer_id), error))?;

        self.commit(transfer_id)
    }

    /// Commits, asking again while the store has not answered. A commit that
    /// was sent is never given up, and one whose answer never arrives may have
    /// stored the object.
    fn commit(&self, transfer_id: Uuid) -> Result<(), DbError> {
        loop {
            let request = DriverRequestBody::ObjectStore(Request::WriteCommit { transfer_id });
            let answer = self.kv_call(request).map_err(|error| {
                DbError::query_failed(format!(
                    "{error}. The object may have been stored; check it before writing it again."
                ))
            })?;
            match object_store_answer(answer)? {
                Response::Done => return Ok(()),
                Response::Committing => {}
                _ => return Err(unexpected()),
            }
        }
    }

    fn send_chunks(
        &self,
        transfer_id: Uuid,
        size: u64,
        source: &mut dyn Read,
        from: &str,
    ) -> Result<(), DbError> {
        let mut offset = 0;
        while offset < size {
            let mut chunk = vec![0; (size - offset).min(CONTENT_CHUNK_BYTES) as usize];
            source.read_exact(&mut chunk).map_err(|error| {
                DbError::query_failed(format!("Failed to stream {from}: {error}"))
            })?;
            let sent = chunk.len() as u64;
            self.object_done(Request::WriteChunk {
                transfer_id,
                offset,
                data: Content(chunk),
            })?;
            offset += sent;
        }
        Ok(())
    }
}
