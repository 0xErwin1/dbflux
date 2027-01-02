//! S3 buckets and objects over the tunnel: what each request of
//! `ObjectStoreConnection` meets on the machine, through the wire protocol.
//! Requests are written as the JSON a desktop sends.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};

use dbflux_core::{
    BucketCreateOptions, BucketCreateOutcome, BucketDetails, BucketInfo, BucketSizeEstimate,
    DbError, DeletePrefixOutcome, EnvironmentRule, ObjectListingPage, ObjectMetadata,
    ObjectStoreConnection, ObjectVersionSummary, PresignMethod, VersioningStatus,
};
use dbflux_ipc::driver_protocol::DriverRequestBody;
use serde_json::{Value as Json, json};

use super::harness::{FakeConnection, FakeDatabase, Harness, Peer, ProfileSetup};

/// The URL the fake signs: it must reach the operator and nothing else.
const SIGNED_URL: &str = "https://store.invalid/reports/q1.csv?X-Amz-Signature=topsecret";

/// The objects the fake holds. A key it does not hold answers the fixed stubs
/// of the rating tests.
#[derive(Default)]
pub(super) struct Bucket {
    objects: Mutex<BTreeMap<String, (Vec<u8>, u64)>>,
    replacement: Mutex<Option<(usize, Vec<u8>)>>,
    pub(super) no_ranges: AtomicBool,
    pub(super) no_version: AtomicBool,
    pub(super) refuse_upload: AtomicBool,
    pub(super) refuse_download: AtomicBool,
    pub(super) panic_in_transfer: AtomicBool,
    pub(super) no_writes: AtomicBool,
    upload_gate: Mutex<Option<Receiver<()>>>,
    change_gate: Mutex<Option<Receiver<()>>>,
}

impl Bucket {
    pub(super) fn put(&self, key: &str, bytes: &[u8]) {
        let mut objects = self.objects.lock().expect("objects");
        let revision = objects.get(key).map_or(1, |(_, revision)| revision + 1);
        objects.insert(key.to_string(), (bytes.to_vec(), revision));
    }

    pub(super) fn read(&self, key: &str) -> Option<Vec<u8>> {
        let objects = self.objects.lock().expect("objects");
        objects.get(key).map(|(bytes, _)| bytes.clone())
    }

    fn revision(&self, key: &str) -> Option<(u64, u64)> {
        let objects = self.objects.lock().expect("objects");
        objects
            .get(key)
            .map(|(bytes, revision)| (bytes.len() as u64, *revision))
    }

    /// Replaces the object read right after its `reads`th read.
    pub(super) fn replace_after_reads(&self, reads: usize, bytes: &[u8]) {
        *self.replacement.lock().expect("replacement") = Some((reads, bytes.to_vec()));
    }

    fn count_read(&self, key: &str) {
        let mut replacement = self.replacement.lock().expect("replacement");
        let due = replacement.as_mut().is_some_and(|(left, _)| {
            *left -= 1;
            *left == 0
        });
        if due && let Some((_, bytes)) = replacement.take() {
            self.put(key, &bytes);
        }
    }

    /// Holds the next copy, deletion or empty create until the returned
    /// sender says so.
    pub(super) fn hold_changes(&self) -> Sender<()> {
        let (release, gate) = channel();
        *self
            .change_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(gate);
        release
    }

    #[allow(clippy::result_large_err)]
    fn held_change(&self) -> Result<(), DbError> {
        let gate = self
            .change_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        match gate {
            Some(gate) => gate
                .recv_timeout(std::time::Duration::from_secs(20))
                .map_err(|error| DbError::query_failed(error.to_string())),
            None => Ok(()),
        }
    }

    /// Holds the next upload until the returned sender says so.
    pub(super) fn hold_uploads(&self) -> Sender<()> {
        let (release, gate) = channel();
        *self.upload_gate.lock().expect("gate") = Some(gate);
        release
    }
}

impl ObjectStoreConnection for FakeConnection {
    fn supports_content_writes(&self) -> bool {
        !self.database.bucket.no_writes.load(Ordering::SeqCst)
    }

    fn supports_range_reads(&self) -> bool {
        !self.database.bucket.no_ranges.load(Ordering::SeqCst)
    }

    fn get_object_range(
        &self,
        _bucket: &str,
        key: &str,
        range: std::ops::Range<u64>,
    ) -> Result<Vec<u8>, DbError> {
        let bytes = self.database.bucket.read(key).unwrap_or_default();
        self.database.bucket.count_read(key);
        let end = (range.end as usize).min(bytes.len());
        let start = (range.start as usize).min(end);
        Ok(bytes[start..end].to_vec())
    }

    fn list_buckets(&self) -> Result<Vec<BucketInfo>, DbError> {
        self.database.record("list_buckets");
        Ok(vec![BucketInfo {
            name: "reports".to_string(),
            created_at: None,
        }])
    }

    fn list_objects(
        &self,
        _bucket: &str,
        prefix: &str,
        continuation_token: Option<&str>,
    ) -> Result<ObjectListingPage, DbError> {
        self.database.record("list_objects");
        Ok(ObjectListingPage {
            objects: Vec::new(),
            common_prefixes: vec![format!("{prefix}archive/")],
            next_continuation_token: continuation_token.is_none().then(|| "page-2".to_string()),
        })
    }

    fn head_object(&self, _bucket: &str, key: &str) -> Result<ObjectMetadata, DbError> {
        self.database.record("head_object");
        let stored = self.database.bucket.revision(key);
        let no_version = self.database.bucket.no_version.load(Ordering::SeqCst);
        Ok(ObjectMetadata {
            key: key.to_string(),
            size_bytes: stored.map_or(7, |(size, _)| size),
            content_type: None,
            last_modified: None,
            etag: (!no_version)
                .then(|| stored.map(|(_, revision)| revision.to_string()))
                .flatten(),
            storage_class: None,
            encryption: None,
            version_count: None,
        })
    }

    fn get_object(&self, _bucket: &str, _key: &str) -> Result<Vec<u8>, DbError> {
        self.database.record("get_object");
        Ok(Vec::new())
    }

    fn download_object(
        &self,
        _bucket: &str,
        key: &str,
        dest: &std::path::Path,
    ) -> Result<u64, DbError> {
        self.database.record("download_object");
        let panics = self
            .database
            .bucket
            .panic_in_transfer
            .load(Ordering::SeqCst);
        assert!(!panics, "the driver panics");
        if self.database.bucket.refuse_download.load(Ordering::SeqCst) {
            return Err(DbError::query_failed("the store refused the download"));
        }
        let bytes = self.database.bucket.read(key).unwrap_or_default();
        self.database.bucket.count_read(key);
        std::fs::write(dest, &bytes).map_err(|error| DbError::query_failed(error.to_string()))?;
        Ok(bytes.len() as u64)
    }

    fn put_object(
        &self,
        _bucket: &str,
        _key: &str,
        bytes: Vec<u8>,
        _content_type: Option<&str>,
    ) -> Result<(), DbError> {
        self.database.record(&format!("put_object:{}", bytes.len()));
        self.database.bucket.held_change()
    }

    fn upload_object(
        &self,
        _bucket: &str,
        key: &str,
        source_path: &std::path::Path,
        _content_type: Option<&str>,
    ) -> Result<(), DbError> {
        self.database.record("upload_object");
        let panics = self
            .database
            .bucket
            .panic_in_transfer
            .load(Ordering::SeqCst);
        assert!(!panics, "the driver panics");
        let gate = self
            .database
            .bucket
            .upload_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(gate) = gate {
            gate.recv_timeout(std::time::Duration::from_secs(20))
                .map_err(|error| DbError::query_failed(error.to_string()))?;
        }
        if self.database.bucket.refuse_upload.load(Ordering::SeqCst) {
            return Err(DbError::query_failed("the store refused the upload"));
        }
        let bytes =
            std::fs::read(source_path).map_err(|error| DbError::query_failed(error.to_string()))?;
        self.database.bucket.put(key, &bytes);
        Ok(())
    }

    fn delete_object(&self, _bucket: &str, _key: &str) -> Result<(), DbError> {
        self.database.record("delete_object");
        self.database.bucket.held_change()
    }

    fn delete_prefix(&self, _bucket: &str, _prefix: &str) -> Result<DeletePrefixOutcome, DbError> {
        self.database.record("delete_prefix");
        self.database.bucket.held_change()?;
        Ok(DeletePrefixOutcome { deleted_count: 3 })
    }

    fn copy_object(&self, _bucket: &str, _src: &str, _dest: &str) -> Result<(), DbError> {
        self.database.record("copy_object");
        self.database.bucket.held_change()
    }

    fn presign(
        &self,
        _bucket: &str,
        _key: &str,
        _method: PresignMethod,
        _expiry: std::time::Duration,
    ) -> Result<String, DbError> {
        self.database.record("presign");
        Ok(SIGNED_URL.to_string())
    }

    fn get_bucket_details(&self, _bucket: &str) -> Result<BucketDetails, DbError> {
        self.database.record("get_bucket_details");
        Ok(BucketDetails {
            region: "us-east-1".to_string(),
            versioning: VersioningStatus::Enabled,
            encryption: None,
            public_access: None,
        })
    }

    fn estimate_bucket_size(
        &self,
        _bucket: &str,
        object_cap: u64,
    ) -> Result<BucketSizeEstimate, DbError> {
        self.database
            .record(&format!("estimate_bucket_size:{object_cap}"));
        Ok(BucketSizeEstimate {
            object_count: 1,
            total_bytes: 7,
            truncated: false,
        })
    }

    fn list_object_versions(
        &self,
        _bucket: &str,
        key: &str,
    ) -> Result<Vec<ObjectVersionSummary>, DbError> {
        self.database.record("list_object_versions");
        let count = if key == "busy" { 10_001 } else { 1 };
        Ok((0..count)
            .map(|index| ObjectVersionSummary {
                version_id: index.to_string(),
                is_latest: index == 0,
                size_bytes: 7,
                last_modified: None,
            })
            .collect())
    }

    fn create_bucket(
        &self,
        _bucket: &str,
        _options: BucketCreateOptions,
    ) -> Result<BucketCreateOutcome, DbError> {
        self.database.record("create_bucket");
        Ok(BucketCreateOutcome {
            warnings: vec!["Versioning is not supported".to_string()],
        })
    }

    fn delete_bucket(&self, _bucket: &str) -> Result<(), DbError> {
        self.database.record("delete_bucket");
        Ok(())
    }
}

/// One request: its name, the body a desktop sends, the driver call it makes,
/// the classification it is rated at and what its audit row names.
struct Case {
    name: &'static str,
    kind: &'static str,
    request: Json,
    call: &'static str,
    classification: &'static str,
    target: &'static str,
}

fn case(
    (name, kind): (&'static str, &'static str),
    request: Json,
    call: &'static str,
    classification: &'static str,
    target: &'static str,
) -> Case {
    Case {
        name,
        kind,
        request,
        call,
        classification,
        target,
    }
}

fn object(request: &Json) -> Json {
    json!({"ObjectStore": request})
}

fn presign(method: &str) -> Json {
    json!({"Presign": {
        "bucket": "reports", "key": "q1.csv", "method": method, "expiry_secs": 3600,
    }})
}

fn reads() -> Vec<Case> {
    let key = json!({"bucket": "reports", "key": "q1.csv"});
    vec![
        case(
            ("list buckets", "object_list_buckets"),
            json!("ListBuckets"),
            "list_buckets",
            "Read",
            "s3://",
        ),
        case(
            ("bucket details", "object_bucket_details"),
            json!({"BucketDetails": {"bucket": "reports"}}),
            "get_bucket_details",
            "Read",
            "s3://reports",
        ),
        case(
            ("size estimate", "object_estimate_bucket_size"),
            json!({"EstimateBucketSize": {"bucket": "reports", "object_cap": 10}}),
            "estimate_bucket_size:10",
            "Read",
            "s3://reports",
        ),
        case(
            ("list objects", "object_list"),
            json!({"List": {"bucket": "reports", "prefix": "2026/", "continuation_token": null}}),
            "list_objects",
            "Read",
            "s3://reports/2026/",
        ),
        case(
            ("head", "object_head"),
            json!({"Head": key}),
            "head_object",
            "Read",
            "s3://reports/q1.csv",
        ),
        case(
            ("versions", "object_versions"),
            json!({"Versions": key}),
            "list_object_versions",
            "Read",
            "s3://reports/q1.csv",
        ),
        case(
            ("presign get", "object_presign"),
            presign("Get"),
            "presign",
            "Read",
            "s3://reports/q1.csv",
        ),
    ]
}

fn writes() -> Vec<Case> {
    vec![
        case(
            ("create empty object", "object_create_empty"),
            json!({"CreateEmpty": {"bucket": "reports", "key": "new/", "content_type": null}}),
            "put_object:0",
            "Write",
            "s3://reports/new/",
        ),
        case(
            ("presign put", "object_presign"),
            presign("Put"),
            "presign",
            "Write",
            "s3://reports/q1.csv",
        ),
        case(
            ("create bucket", "object_create_bucket"),
            json!({"CreateBucket": {"bucket": "fresh", "options": {
                "region": "us-east-1", "versioning": true, "block_public_access": true,
                "object_lock": false, "encryption": "SseS3",
            }}}),
            "create_bucket",
            "Write",
            "s3://fresh",
        ),
    ]
}

fn removals() -> Vec<Case> {
    vec![
        case(
            ("copy", "object_copy"),
            json!({"Copy": {"bucket": "reports", "source_key": "a", "target_key": "b"}}),
            "copy_object",
            "Destructive",
            "s3://reports/a",
        ),
        case(
            ("delete", "object_delete"),
            json!({"Delete": {"bucket": "reports", "key": "q1.csv"}}),
            "delete_object",
            "Destructive",
            "s3://reports/q1.csv",
        ),
        case(
            ("delete prefix", "object_delete_prefix"),
            json!({"DeletePrefix": {"bucket": "reports", "prefix": "2026/"}}),
            "delete_prefix",
            "Destructive",
            "s3://reports/2026/",
        ),
        case(
            ("delete bucket", "object_delete_bucket"),
            json!({"DeleteBucket": {"bucket": "reports"}}),
            "delete_bucket",
            "AdminDestructive",
            "s3://reports",
        ),
    ]
}

async fn open(setup: ProfileSetup) -> (Harness, Peer, String) {
    let harness = Harness::start_with(FakeDatabase::new(), setup).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    (harness, peer, session)
}

fn environment(rule: EnvironmentRule) -> ProfileSetup {
    ProfileSetup {
        name: Some("prod-files"),
        environment_rule: Some(rule),
        ..ProfileSetup::default()
    }
}

async fn send(peer: &mut Peer, session: &str, body: Json) -> Json {
    peer.call(json!({"op": "driver_request", "session_id": session, "body": body}))
        .await
}

/// The audit rows of the tunnel, as one text each.
async fn rows(harness: &Harness) -> Vec<String> {
    harness
        .audit_rows()
        .await
        .into_iter()
        .filter(|row| row.action.as_deref() == Some("operator_driver_request"))
        .map(|row| format!("{:?}", row))
        .collect()
}

fn ran(harness: &Harness, call: &str) -> bool {
    harness.database.calls().iter().any(|seen| seen == call)
}

#[tokio::test]
async fn every_object_request_runs_at_its_rating_and_is_audited_with_its_target() {
    let (harness, mut peer, session) = open(ProfileSetup::default()).await;

    for case in reads().into_iter().chain(writes()).chain(removals()) {
        let calls_before = harness.database.calls().len();
        let rows_before: Vec<_> = harness
            .audit_rows()
            .await
            .iter()
            .map(|row| row.id)
            .collect();

        let answer = send(&mut peer, &session, object(&case.request)).await;

        assert_eq!(answer["type"], "driver_response", "{}: {answer}", case.name);
        assert!(
            answer["body"]["ObjectStore"] != Json::Null,
            "{}: {answer}",
            case.name
        );
        assert_eq!(
            answer["classification"], case.classification,
            "{}",
            case.name
        );
        assert_eq!(
            harness.database.calls()[calls_before..],
            [case.call.to_string()],
            "{}",
            case.name
        );
        let added: Vec<_> = harness
            .audit_rows()
            .await
            .into_iter()
            .filter(|row| !rows_before.contains(&row.id))
            .collect();
        assert_eq!(added.len(), 1, "{}: {added:?}", case.name);
        let details: Json =
            serde_json::from_str(added[0].details_json.as_deref().unwrap_or_default())
                .expect("the row's details");
        assert_eq!(details["request_kind"], case.kind, "{}", case.name);
        assert_eq!(
            details["classification"], case.classification,
            "{}",
            case.name
        );
        let row = format!("{:?}", added[0]);
        assert!(row.contains(case.target), "{}: {row}", case.name);
        assert!(!row.contains("X-Amz-Signature"), "{}: {row}", case.name);
    }

    let all = rows(&harness).await.join("\n");
    assert!(
        !all.contains(SIGNED_URL) && !all.contains("topsecret"),
        "{all}"
    );
    assert!(
        all.contains("s3://reports/b"),
        "a copy names its target: {all}"
    );
}

#[tokio::test]
async fn a_read_only_connection_reads_objects_and_changes_none() {
    let (harness, mut peer, session) = open(ProfileSetup {
        read_only: true,
        ..ProfileSetup::default()
    })
    .await;

    for case in reads() {
        let answer = send(&mut peer, &session, object(&case.request)).await;
        assert_eq!(answer["type"], "driver_response", "{}: {answer}", case.name);
    }
    let before = harness.database.calls();
    for case in writes().into_iter().chain(removals()) {
        let answer = send(&mut peer, &session, object(&case.request)).await;
        assert_eq!(answer["code"], "read_only", "{}: {answer}", case.name);
    }

    assert_eq!(harness.database.calls(), before, "nothing changed");
}

#[tokio::test]
async fn an_environment_that_blocks_destructive_changes_refuses_the_removals_alone() {
    let (harness, mut peer, session) = open(environment(EnvironmentRule::BlockDestructive)).await;

    for case in removals() {
        let answer = send(&mut peer, &session, object(&case.request)).await;
        assert_eq!(
            answer["code"], "environment_refused",
            "{}: {answer}",
            case.name
        );
        assert!(!ran(&harness, case.call), "{}", case.name);
    }
    for case in writes() {
        let answer = send(&mut peer, &session, object(&case.request)).await;
        assert_eq!(answer["type"], "driver_response", "{}: {answer}", case.name);
    }
}

#[tokio::test]
async fn a_typed_confirmation_is_bound_to_the_object_it_was_asked_for() {
    let (harness, mut peer, session) = open(environment(EnvironmentRule::TypedConfirmation)).await;
    let delete =
        |prefix: &str| object(&json!({"DeletePrefix": {"bucket": "reports", "prefix": prefix}}));
    let challenged = send(&mut peer, &session, delete("2026/")).await;
    assert_eq!(challenged["code"], "confirmation_required", "{challenged}");
    let confirmed = |body: Json, challenge: &Json| {
        json!({"op": "driver_request", "session_id": session, "body": body, "confirmation": {
            "token": challenge["confirmation"]["token"], "phrase": "prod-files",
        }})
    };

    let other = peer.call(confirmed(delete(""), &challenged)).await;

    assert_eq!(other["code"], "confirmation_refused", "{other}");
    assert!(!ran(&harness, "delete_prefix"), "nothing ran");
    let again = send(&mut peer, &session, delete("2026/")).await;
    let done = peer.call(confirmed(delete("2026/"), &again)).await;
    assert_eq!(
        done["body"]["ObjectStore"]["PrefixDeleted"]["outcome"]["deleted_count"], 3,
        "{done}"
    );
}

#[tokio::test]
async fn replies_that_could_grow_without_bound_are_bounded() {
    let (harness, mut peer, session) = open(ProfileSetup::default()).await;

    let versions = send(
        &mut peer,
        &session,
        object(&json!({"Versions": {"bucket": "reports", "key": "busy"}})),
    )
    .await;
    send(
        &mut peer,
        &session,
        object(&json!({"EstimateBucketSize": {"bucket": "reports", "object_cap": u64::MAX}})),
    )
    .await;

    assert!(
        versions["body"]["Error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("10000")),
        "{versions}"
    );
    assert!(
        ran(&harness, "estimate_bucket_size:100000"),
        "{:?}",
        harness.database.calls()
    );
}

/// A frame holding such a request does not parse, so the machine refuses it
/// before anything looks at it.
#[test]
fn no_request_names_a_file_of_the_server() {
    for body in [
        json!({"Download": {"bucket": "reports", "key": "q1.csv", "dest": "/etc/passwd"}}),
        json!({"Upload": {"bucket": "reports", "key": "q1.csv", "source_path": "/etc/passwd"}}),
    ] {
        let parsed = serde_json::from_value::<DriverRequestBody>(object(&body));

        assert!(parsed.is_err(), "{body}");
    }
}

#[tokio::test]
async fn a_bucket_action_of_the_sidebar_names_the_bucket_in_its_audit_row() {
    let (harness, mut peer, session) = open(ProfileSetup::default()).await;

    send(
        &mut peer,
        &session,
        json!({"ExecuteRootSectionAction": {
            "section_id": "buckets", "item_id": "bucket-1", "action_id": "peek",
        }}),
    )
    .await;

    let all = rows(&harness).await.join("\n");
    assert!(all.contains("bucket-1"), "{all}");
}

#[tokio::test]
async fn the_tunnel_speaks_the_highest_protocol_both_sides_know() {
    let (_harness, mut peer, session) = open(ProfileSetup::default()).await;
    let hello = |minor: u16| {
        json!({"Hello": {
            "client_name": "desktop", "client_version": "0",
            "supported_versions": (0..=minor)
                .map(|minor| json!({"major": 1, "minor": minor}))
                .collect::<Vec<_>>(),
            "requested_capabilities": [],
        }})
    };

    for (offered, selected) in [
        (9, 9),
        (10, 10),
        (11, 11),
        (12, 12),
        (13, 13),
        (14, 14),
        (40, 14),
    ] {
        let answer = send(&mut peer, &session, hello(offered)).await;
        assert_eq!(
            answer["body"]["Hello"]["selected_version"]["minor"], selected,
            "{offered}: {answer}"
        );
    }
}
