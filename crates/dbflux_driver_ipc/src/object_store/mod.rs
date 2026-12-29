//! `ObjectStoreConnection` over the driver protocol (v1.11, content v1.12).
//!
//! No local path is sent: a download is written and an upload read here, and
//! only the content crosses, in chunks. A v1.11 session has no content
//! requests, so those calls fail there and nothing is sent.

mod content;

use std::path::Path;
use std::time::Duration;

use dbflux_core::{
    BucketCreateOptions, BucketCreateOutcome, BucketDetails, BucketInfo, BucketSizeEstimate,
    DbError, DeletePrefixOutcome, ObjectListingPage, ObjectMetadata, ObjectStoreConnection,
    ObjectVersionSummary, PresignMethod,
};
use dbflux_ipc::object_store::{ObjectStoreRequest as Request, ObjectStoreResponse as Response};

use crate::connection::IpcConnection;

fn unexpected() -> DbError {
    DbError::query_failed("Unexpected response to an object storage request")
}

impl IpcConnection {
    #[allow(clippy::result_large_err)]
    fn object_done(&self, request: Request) -> Result<(), DbError> {
        match self.object_store_call(request)? {
            Response::Done => Ok(()),
            _ => Err(unexpected()),
        }
    }
}

#[allow(clippy::result_large_err)]
impl ObjectStoreConnection for IpcConnection {
    fn list_buckets(&self) -> Result<Vec<BucketInfo>, DbError> {
        match self.object_store_call(Request::ListBuckets)? {
            Response::Buckets { buckets } => Ok(buckets),
            _ => Err(unexpected()),
        }
    }

    fn list_objects(
        &self,
        bucket: &str,
        prefix: &str,
        continuation_token: Option<&str>,
    ) -> Result<ObjectListingPage, DbError> {
        let request = Request::List {
            bucket: bucket.to_string(),
            prefix: prefix.to_string(),
            continuation_token: continuation_token.map(str::to_string),
        };
        match self.object_store_call(request)? {
            Response::Page { page } => Ok(page),
            _ => Err(unexpected()),
        }
    }

    fn head_object(&self, bucket: &str, key: &str) -> Result<ObjectMetadata, DbError> {
        let request = Request::Head {
            bucket: bucket.to_string(),
            key: key.to_string(),
        };
        match self.object_store_call(request)? {
            Response::Metadata { metadata } => Ok(metadata),
            _ => Err(unexpected()),
        }
    }

    fn supports_content_writes(&self) -> bool {
        self.carries_object_content()
    }

    fn supports_range_reads(&self) -> bool {
        self.range_reads
    }

    fn get_object(&self, bucket: &str, key: &str) -> Result<Vec<u8>, DbError> {
        self.read_object(bucket, key, None)
    }

    fn get_object_range(
        &self,
        bucket: &str,
        key: &str,
        range: std::ops::Range<u64>,
    ) -> Result<Vec<u8>, DbError> {
        self.require_content()?;
        if range.start >= range.end {
            return Ok(Vec::new());
        }
        self.read_object(bucket, key, Some((range.start, range.end)))
    }

    fn download_object(&self, bucket: &str, key: &str, dest: &Path) -> Result<u64, DbError> {
        self.download(bucket, key, dest)
    }

    /// An empty object, what creating a folder writes, has a request of its
    /// own, which a v1.11 peer serves too.
    fn put_object(
        &self,
        bucket: &str,
        key: &str,
        bytes: Vec<u8>,
        content_type: Option<&str>,
    ) -> Result<(), DbError> {
        if !bytes.is_empty() {
            let size = bytes.len() as u64;
            return self.write_object(
                bucket,
                key,
                content_type,
                size,
                &mut bytes.as_slice(),
                "the content",
            );
        }
        self.object_done(Request::CreateEmpty {
            bucket: bucket.to_string(),
            key: key.to_string(),
            content_type: content_type.map(str::to_string),
        })
    }

    fn upload_object(
        &self,
        bucket: &str,
        key: &str,
        source_path: &Path,
        content_type: Option<&str>,
    ) -> Result<(), DbError> {
        self.upload(bucket, key, source_path, content_type)
    }

    fn delete_object(&self, bucket: &str, key: &str) -> Result<(), DbError> {
        self.object_done(Request::Delete {
            bucket: bucket.to_string(),
            key: key.to_string(),
        })
    }

    fn delete_prefix(&self, bucket: &str, prefix: &str) -> Result<DeletePrefixOutcome, DbError> {
        let request = Request::DeletePrefix {
            bucket: bucket.to_string(),
            prefix: prefix.to_string(),
        };
        match self.object_store_call(request)? {
            Response::PrefixDeleted { outcome } => Ok(outcome),
            _ => Err(unexpected()),
        }
    }

    fn copy_object(&self, bucket: &str, src_key: &str, dest_key: &str) -> Result<(), DbError> {
        self.object_done(Request::Copy {
            bucket: bucket.to_string(),
            source_key: src_key.to_string(),
            target_key: dest_key.to_string(),
        })
    }

    fn presign(
        &self,
        bucket: &str,
        key: &str,
        method: PresignMethod,
        expiry: Duration,
    ) -> Result<String, DbError> {
        let request = Request::Presign {
            bucket: bucket.to_string(),
            key: key.to_string(),
            method,
            expiry_secs: expiry.as_secs(),
        };
        match self.object_store_call(request)? {
            Response::Presigned { url } => Ok(url.0),
            _ => Err(unexpected()),
        }
    }

    fn get_bucket_details(&self, bucket: &str) -> Result<BucketDetails, DbError> {
        let request = Request::BucketDetails {
            bucket: bucket.to_string(),
        };
        match self.object_store_call(request)? {
            Response::BucketDetails { details } => Ok(details),
            _ => Err(unexpected()),
        }
    }

    fn estimate_bucket_size(
        &self,
        bucket: &str,
        object_cap: u64,
    ) -> Result<BucketSizeEstimate, DbError> {
        let request = Request::EstimateBucketSize {
            bucket: bucket.to_string(),
            object_cap,
        };
        match self.object_store_call(request)? {
            Response::SizeEstimate { estimate } => Ok(estimate),
            _ => Err(unexpected()),
        }
    }

    fn list_object_versions(
        &self,
        bucket: &str,
        key: &str,
    ) -> Result<Vec<ObjectVersionSummary>, DbError> {
        let request = Request::Versions {
            bucket: bucket.to_string(),
            key: key.to_string(),
        };
        match self.object_store_call(request)? {
            Response::Versions { versions } => Ok(versions),
            _ => Err(unexpected()),
        }
    }

    fn create_bucket(
        &self,
        bucket: &str,
        options: BucketCreateOptions,
    ) -> Result<BucketCreateOutcome, DbError> {
        let request = Request::CreateBucket {
            bucket: bucket.to_string(),
            options,
        };
        match self.object_store_call(request)? {
            Response::BucketCreated { outcome } => Ok(outcome),
            _ => Err(unexpected()),
        }
    }

    fn delete_bucket(&self, bucket: &str) -> Result<(), DbError> {
        self.object_done(Request::DeleteBucket {
            bucket: bucket.to_string(),
        })
    }
}

#[cfg(test)]
mod tests;
