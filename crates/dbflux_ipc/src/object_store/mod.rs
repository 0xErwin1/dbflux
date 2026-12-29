//! The object-storage requests of the driver protocol (v1.11): what
//! `ObjectStoreConnection` asks of a driver that runs in another process.
//!
//! No request names a file: `download_object` and `upload_object` take a local
//! path, which would be read or written on the serving machine, so they have no
//! request. No request carries or returns an object's content either; reading
//! and writing it will be further variants of these enums in a later minor,
//! which is why the enums are only ever appended to.

use std::time::Duration;

use dbflux_core::{
    BucketCreateOptions, BucketCreateOutcome, BucketDetails, BucketInfo, BucketSizeEstimate,
    DbError, DeletePrefixOutcome, ObjectListingPage, ObjectMetadata, ObjectStoreConnection,
    ObjectVersionSummary, PresignMethod,
};
use serde::{Deserialize, Serialize};

/// The most buckets one reply lists.
pub const MAX_BUCKETS: usize = 10_000;

/// The most versions of one object a reply lists.
pub const MAX_OBJECT_VERSIONS: usize = 10_000;

/// The most objects a size estimate walks, whatever the request asks for; the
/// estimate says it was truncated.
pub const MAX_SIZE_ESTIMATE_OBJECTS: u64 = 100_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ObjectStoreRequest {
    ListBuckets,
    BucketDetails {
        bucket: String,
    },
    EstimateBucketSize {
        bucket: String,
        object_cap: u64,
    },
    List {
        bucket: String,
        prefix: String,
        continuation_token: Option<String>,
    },
    Head {
        bucket: String,
        key: String,
    },
    Versions {
        bucket: String,
        key: String,
    },
    Copy {
        bucket: String,
        source_key: String,
        target_key: String,
    },
    /// `put_object` with no content, what creating a folder sends.
    CreateEmpty {
        bucket: String,
        key: String,
        content_type: Option<String>,
    },
    Delete {
        bucket: String,
        key: String,
    },
    DeletePrefix {
        bucket: String,
        prefix: String,
    },
    Presign {
        bucket: String,
        key: String,
        method: PresignMethod,
        expiry_secs: u64,
    },
    CreateBucket {
        bucket: String,
        options: BucketCreateOptions,
    },
    DeleteBucket {
        bucket: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ObjectStoreResponse {
    Buckets {
        buckets: Vec<BucketInfo>,
    },
    BucketDetails {
        details: BucketDetails,
    },
    SizeEstimate {
        estimate: BucketSizeEstimate,
    },
    Page {
        page: ObjectListingPage,
    },
    Metadata {
        metadata: ObjectMetadata,
    },
    Versions {
        versions: Vec<ObjectVersionSummary>,
    },
    Done,
    PrefixDeleted {
        outcome: DeletePrefixOutcome,
    },
    /// The URL grants access to whoever holds it: never log or persist it.
    Presigned {
        url: String,
    },
    BucketCreated {
        outcome: BucketCreateOutcome,
    },
}

/// A listing longer than a reply carries fails instead of being cut, since the
/// caller has no way to tell that entries are missing.
#[allow(clippy::result_large_err)]
fn within<T>(entries: Vec<T>, max: usize, what: &str) -> Result<Vec<T>, DbError> {
    if entries.len() > max {
        return Err(DbError::query_failed(format!(
            "there are more than {max} {what}, more than one reply carries"
        )));
    }
    Ok(entries)
}

#[allow(clippy::result_large_err)]
/// Makes the `ObjectStoreConnection` call a request stands for. Blocking.
pub fn call_object_store(
    store: &dyn ObjectStoreConnection,
    request: ObjectStoreRequest,
) -> Result<ObjectStoreResponse, DbError> {
    use ObjectStoreRequest as Request;
    use ObjectStoreResponse as Response;

    Ok(match request {
        Request::ListBuckets => Response::Buckets {
            buckets: within(store.list_buckets()?, MAX_BUCKETS, "buckets")?,
        },
        Request::BucketDetails { bucket } => Response::BucketDetails {
            details: store.get_bucket_details(&bucket)?,
        },
        Request::EstimateBucketSize { bucket, object_cap } => Response::SizeEstimate {
            estimate: store
                .estimate_bucket_size(&bucket, object_cap.min(MAX_SIZE_ESTIMATE_OBJECTS))?,
        },
        Request::List {
            bucket,
            prefix,
            continuation_token,
        } => Response::Page {
            page: store.list_objects(&bucket, &prefix, continuation_token.as_deref())?,
        },
        Request::Head { bucket, key } => Response::Metadata {
            metadata: store.head_object(&bucket, &key)?,
        },
        Request::Versions { bucket, key } => Response::Versions {
            versions: within(
                store.list_object_versions(&bucket, &key)?,
                MAX_OBJECT_VERSIONS,
                "versions of this object",
            )?,
        },
        Request::Copy {
            bucket,
            source_key,
            target_key,
        } => {
            store.copy_object(&bucket, &source_key, &target_key)?;
            Response::Done
        }
        Request::CreateEmpty {
            bucket,
            key,
            content_type,
        } => {
            store.put_object(&bucket, &key, Vec::new(), content_type.as_deref())?;
            Response::Done
        }
        Request::Delete { bucket, key } => {
            store.delete_object(&bucket, &key)?;
            Response::Done
        }
        Request::DeletePrefix { bucket, prefix } => Response::PrefixDeleted {
            outcome: store.delete_prefix(&bucket, &prefix)?,
        },
        Request::Presign {
            bucket,
            key,
            method,
            expiry_secs,
        } => Response::Presigned {
            url: store.presign(&bucket, &key, method, Duration::from_secs(expiry_secs))?,
        },
        Request::CreateBucket { bucket, options } => Response::BucketCreated {
            outcome: store.create_bucket(&bucket, options)?,
        },
        Request::DeleteBucket { bucket } => {
            store.delete_bucket(&bucket)?;
            Response::Done
        }
    })
}
