//! `ObjectStoreConnection` over the driver protocol (v1.11).
//!
//! The calls that take a local path or move an object's content have no
//! request, so they fail here and nothing is sent.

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

fn content_not_carried() -> DbError {
    DbError::NotSupported(
        "Reading, writing, uploading and downloading object content is not supported over this \
         connection yet"
            .to_string(),
    )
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

    fn get_object(&self, _bucket: &str, _key: &str) -> Result<Vec<u8>, DbError> {
        Err(content_not_carried())
    }

    fn download_object(&self, _bucket: &str, _key: &str, _dest: &Path) -> Result<u64, DbError> {
        Err(content_not_carried())
    }

    /// Only an empty object, what creating a folder writes, has a request.
    fn put_object(
        &self,
        bucket: &str,
        key: &str,
        bytes: Vec<u8>,
        content_type: Option<&str>,
    ) -> Result<(), DbError> {
        if !bytes.is_empty() {
            return Err(content_not_carried());
        }
        self.object_done(Request::CreateEmpty {
            bucket: bucket.to_string(),
            key: key.to_string(),
            content_type: content_type.map(str::to_string),
        })
    }

    fn upload_object(
        &self,
        _bucket: &str,
        _key: &str,
        _source_path: &Path,
        _content_type: Option<&str>,
    ) -> Result<(), DbError> {
        Err(content_not_carried())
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
            Response::Presigned { url } => Ok(url),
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
