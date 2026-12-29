//! What the daemon makes of one object storage request: its classification
//! and what its audit row names. Reads are reads; copy, create and a presigned
//! upload URL are writes; a removed object or prefix is destructive; a removed
//! bucket is rated as the S3 driver declares its `delete_bucket` action.

use dbflux_core::{ExecutionClassification, PresignMethod};
use dbflux_ipc::object_store::ObjectStoreRequest;
use serde_json::{Value as Json, json};

use super::super::audit::AuditTarget;

pub(super) struct ObjectRating {
    pub(super) class: ExecutionClassification,
    pub(super) kind: &'static str,
    pub(super) target: AuditTarget,
}

/// `s3://bucket/path`, as the desktop's own rows name an object.
fn target(bucket: &str, path: Option<&str>, details: Json) -> AuditTarget {
    let resource = match path {
        Some(path) => format!("s3://{bucket}/{path}"),
        None => format!("s3://{bucket}"),
    };
    AuditTarget { resource, details }
}

fn bucket_target(bucket: &str) -> AuditTarget {
    target(bucket, None, json!({"bucket": bucket}))
}

fn key_target(bucket: &str, key: &str) -> AuditTarget {
    target(bucket, Some(key), json!({"bucket": bucket, "key": key}))
}

fn prefix_target(bucket: &str, prefix: &str) -> AuditTarget {
    target(
        bucket,
        Some(prefix),
        json!({"bucket": bucket, "prefix": prefix}),
    )
}

/// Rates one request. No catch-all arm: a request added to the protocol does
/// not compile until it is rated here.
pub(super) fn rate(request: &ObjectStoreRequest) -> ObjectRating {
    use ExecutionClassification::{AdminDestructive, Destructive, Metadata, Read, Write};
    use ObjectStoreRequest as Request;

    let (class, kind, target) = match request {
        Request::ListBuckets => (Read, "object_list_buckets", target("", None, json!({}))),
        Request::BucketDetails { bucket } => (Read, "object_bucket_details", bucket_target(bucket)),
        Request::EstimateBucketSize { bucket, .. } => {
            (Read, "object_estimate_bucket_size", bucket_target(bucket))
        }
        Request::List { bucket, prefix, .. } => {
            (Read, "object_list", prefix_target(bucket, prefix))
        }
        Request::Head { bucket, key } => (Read, "object_head", key_target(bucket, key)),
        Request::Versions { bucket, key } => (Read, "object_versions", key_target(bucket, key)),
        // It replaces what the target key holds, and it is the first half of
        // the desktop's rename: refused here, a rename changes nothing.
        Request::Copy {
            bucket,
            source_key,
            target_key,
        } => (
            Destructive,
            "object_copy",
            AuditTarget {
                resource: format!("s3://{bucket}/{source_key} -> s3://{bucket}/{target_key}"),
                details: json!({"bucket": bucket, "key": source_key, "target_key": target_key}),
            },
        ),
        Request::CreateEmpty { bucket, key, .. } => {
            (Write, "object_create_empty", key_target(bucket, key))
        }
        Request::Delete { bucket, key } => (Destructive, "object_delete", key_target(bucket, key)),
        Request::DeletePrefix { bucket, prefix } => (
            Destructive,
            "object_delete_prefix",
            prefix_target(bucket, prefix),
        ),
        // A URL gives its holder what it signs for, with the machine's
        // credentials: a download URL reads, an upload URL writes.
        Request::Presign {
            bucket,
            key,
            method,
            expiry_secs,
        } => (
            match method {
                PresignMethod::Get => Read,
                PresignMethod::Put => Write,
            },
            "object_presign",
            target(
                bucket,
                Some(key),
                json!({
                    "bucket": bucket,
                    "key": key,
                    "method": format!("{method:?}"),
                    "expiry_secs": expiry_secs,
                }),
            ),
        ),
        Request::CreateBucket { bucket, .. } => {
            (Write, "object_create_bucket", bucket_target(bucket))
        }
        Request::DeleteBucket { bucket } => (
            AdminDestructive,
            "object_delete_bucket",
            bucket_target(bucket),
        ),
        // Content is rated where its transfer begins, once per object.
        Request::ReadBegin { bucket, key, .. } => (Read, "object_read", key_target(bucket, key)),
        Request::WriteBegin {
            bucket, key, size, ..
        } => (
            Write,
            "object_write",
            target(
                bucket,
                Some(key),
                json!({"bucket": bucket, "key": key, "size": size}),
            ),
        ),
        // These act only on a transfer a rated request of this session began.
        Request::ReadChunk { .. }
        | Request::WriteChunk { .. }
        | Request::WriteCommit { .. }
        | Request::EndTransfer { .. }
        | Request::RangeReads => (Metadata, "object_transfer", target("", None, json!({}))),
    };

    ObjectRating {
        class,
        kind,
        target,
    }
}
