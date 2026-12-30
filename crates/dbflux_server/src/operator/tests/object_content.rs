//! The content of S3 objects over the tunnel: chunked reads and writes, their
//! limits, their cleanup and their one audit row, through the wire protocol.

use std::sync::atomic::Ordering;
use std::time::Duration;

use dbflux_core::EnvironmentRule;
use dbflux_ipc::{Content, TransferLimits};
use serde_json::{Value as Json, json};

use super::harness::{FakeDatabase, Harness, Peer, ProfileSetup};

/// Four bytes a chunk, so a few bytes are already many chunks.
fn limits() -> TransferLimits {
    TransferLimits {
        chunk_bytes: 4,
        max_object_bytes: 64,
        max_per_owner: 2,
        max_total: 3,
        max_owner_spool_bytes: 80,
        max_total_spool_bytes: 100,
        commit_wait: Duration::from_millis(50),
        ..TransferLimits::default()
    }
}

struct Machine {
    harness: Harness,
    peer: Peer,
    session: String,
}

impl Machine {
    async fn start() -> Self {
        Self::start_with(ProfileSetup::default()).await
    }

    async fn start_with(mut setup: ProfileSetup) -> Self {
        setup.transfer_limits.get_or_insert_with(limits);
        let harness = Harness::start_with(FakeDatabase::new(), setup).await;
        let mut peer = harness.full_peer().await;
        let session = peer.open_session(&harness.profile_id).await;
        Self {
            harness,
            peer,
            session,
        }
    }

    async fn send(&mut self, request: Json) -> Json {
        self.peer
            .call(json!({"op": "driver_request", "session_id": self.session,
                "body": {"ObjectStore": request}}))
            .await
    }

    /// The answer's object storage body, or the failure text of the driver.
    async fn ask(&mut self, request: Json) -> Result<Json, String> {
        let answer = self.send(request).await;
        if let Some(message) = answer["body"]["Error"]["message"].as_str() {
            return Err(message.to_string());
        }
        match &answer["body"]["ObjectStore"] {
            Json::Null => Err(answer.to_string()),
            body => Ok(body.clone()),
        }
    }

    async fn begin_write(&mut self, key: &str, size: usize) -> Result<String, String> {
        let started = self.ask(write_begin(key, size)).await?;
        Ok(started["WriteStarted"]["transfer_id"]
            .as_str()
            .unwrap_or_else(|| panic!("a transfer id: {started}"))
            .to_string())
    }

    async fn chunk(&mut self, id: &str, offset: usize, data: &[u8]) -> Result<Json, String> {
        self.ask(json!({"WriteChunk": {
            "transfer_id": id, "offset": offset, "data": content(data),
        }}))
        .await
    }

    async fn commit(&mut self, id: &str) -> Result<Json, String> {
        loop {
            let answer = self
                .ask(json!({"WriteCommit": {"transfer_id": id}}))
                .await?;
            if answer != "Committing" {
                return Ok(answer);
            }
        }
    }

    async fn write(&mut self, key: &str, bytes: &[u8]) -> Result<(), String> {
        let id = self.begin_write(key, bytes.len()).await?;
        for (index, data) in bytes.chunks(4).enumerate() {
            self.chunk(&id, index * 4, data).await?;
        }
        assert_eq!(self.commit(&id).await?, "Done");
        Ok(())
    }

    async fn read(&mut self, key: &str, range: Option<(u64, u64)>) -> Result<Vec<u8>, String> {
        let started = self.ask(read_begin(key, range)).await?;
        let (id, size, mut bytes) = match (&started["ReadStarted"], &started["Preparing"]) {
            (Json::Null, preparing) => (
                preparing["transfer_id"].clone(),
                preparing["size"].as_u64().expect("a size"),
                Vec::new(),
            ),
            (first, _) => (
                first["transfer_id"].clone(),
                first["size"].as_u64().expect("a size"),
                bytes_of(&first["data"]),
            ),
        };
        while (bytes.len() as u64) < size {
            let next = self
                .ask(json!({"ReadChunk": {"transfer_id": id, "offset": bytes.len()}}))
                .await?;
            if next["Preparing"] != Json::Null {
                continue;
            }
            let data = bytes_of(&next["ReadData"]["data"]);
            assert!(!data.is_empty() && data.len() <= 4, "{next}");
            bytes.extend(data);
        }
        Ok(bytes)
    }

    fn stored(&self, key: &str) -> Option<Vec<u8>> {
        self.harness.database.bucket.read(key)
    }

    fn put(&self, key: &str, bytes: &[u8]) {
        self.harness.database.bucket.put(key, bytes);
    }

    fn spooled(&self) -> Vec<std::path::PathBuf> {
        std::fs::read_dir(self.harness.server.transfers.directory())
            .map(|entries| entries.flatten().map(|entry| entry.path()).collect())
            .unwrap_or_default()
    }

    /// The audit rows that name `key`, one text each.
    async fn rows(&self, key: &str) -> Vec<String> {
        let resource = format!("s3://reports/{key}");
        self.harness
            .audit_rows()
            .await
            .into_iter()
            .filter(|row| row.action.as_deref() == Some("operator_driver_request"))
            .map(|row| format!("{row:?}"))
            .filter(|row| row.contains(&resource))
            .collect()
    }
}

fn content(bytes: &[u8]) -> Json {
    serde_json::to_value(Content(bytes.to_vec())).expect("content serializes")
}

fn bytes_of(value: &Json) -> Vec<u8> {
    serde_json::from_value::<Content>(value.clone())
        .unwrap_or_else(|_| panic!("content: {value}"))
        .0
}

fn write_begin(key: &str, size: usize) -> Json {
    json!({"WriteBegin": {"bucket": "reports", "key": key, "content_type": "text/plain",
        "size": size}})
}

fn read_begin(key: &str, range: Option<(u64, u64)>) -> Json {
    json!({"ReadBegin": {"bucket": "reports", "key": key, "range": range}})
}

/// Waits for what another task of the daemon does.
async fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    for _ in 0..500 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{what} did not happen");
}

#[tokio::test]
async fn an_empty_a_small_and_a_many_chunk_object_round_trip() {
    let mut machine = Machine::start().await;

    for (key, bytes) in [
        ("empty", &b""[..]),
        ("small", b"abc"),
        ("many", b"0123456789abcdefg"),
    ] {
        machine.write(key, bytes).await.expect("write");

        assert_eq!(machine.stored(key).as_deref(), Some(bytes), "{key}");
        assert_eq!(machine.read(key, None).await.expect("read"), bytes, "{key}");
    }
    assert_eq!(machine.spooled(), Vec::<std::path::PathBuf>::new());
}

#[tokio::test]
async fn a_range_is_clamped_to_the_object() {
    let mut machine = Machine::start().await;
    machine.put("k", b"0123456789");

    for (range, expected) in [
        ((2, 9), &b"2345678"[..]),
        ((8, 100), b"89"),
        ((10, 20), b""),
    ] {
        assert_eq!(
            machine.read("k", Some(range)).await.expect("read"),
            expected,
            "{range:?}"
        );
    }
}

#[tokio::test]
async fn every_object_has_one_audit_row_with_its_size_and_no_content() {
    let mut machine = Machine::start().await;

    machine
        .write("w", b"topsecretcontent")
        .await
        .expect("write");
    machine.put("r", b"othersecretbytes");
    machine.read("r", None).await.expect("read");

    for (key, class) in [("w", "Write"), ("r", "Read")] {
        let rows = machine.rows(key).await;
        assert_eq!(rows.len(), 1, "{key}: {rows:?}");
        let row = &rows[0];
        assert!(row.contains(class) && row.contains("success"), "{row}");
        assert!(row.contains("\\\"size\\\":16"), "{row}");
        assert!(
            !row.contains("secret")
                && !row.contains(content(b"topsecretcontent").as_str().unwrap()),
            "{row}"
        );
    }
}

#[tokio::test]
async fn the_ranges_read_of_one_open_object_are_one_audit_row() {
    let mut machine = Machine::start().await;
    machine.put("table.csv", b"0123456789abcdef");

    for range in [(0, 3), (4, 16), (2, 4)] {
        machine.read("table.csv", Some(range)).await.expect("read");
    }

    assert_eq!(machine.rows("table.csv").await.len(), 1);
}

#[tokio::test]
async fn an_object_that_changes_in_the_middle_of_a_read_fails_and_is_not_mixed() {
    let mut machine = Machine::start().await;
    machine.put("k", b"0123456789");
    machine
        .harness
        .database
        .bucket
        .replace_after_reads(2, b"ABCDEFGHIJ");

    let failure = machine.read("k", None).await.expect_err("the read fails");

    assert!(failure.contains("changed"), "{failure}");
    assert!(!failure.contains("discarded"), "{failure}");
    let rows = machine.rows("k").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(rows[0].contains("failure"), "{rows:?}");
}

#[tokio::test]
async fn a_store_that_cannot_read_ranges_is_read_from_one_copy() {
    let mut machine = Machine::start().await;
    machine.put("k", b"0123456789");
    machine
        .harness
        .database
        .bucket
        .no_ranges
        .store(true, Ordering::SeqCst);
    machine
        .harness
        .database
        .bucket
        .replace_after_reads(1, b"ABCDEFGHIJ");

    let supported = machine.ask(json!("RangeReads")).await.expect("answered");
    let bytes = machine.read("k", None).await.expect("read");

    assert_eq!(supported["RangeReads"]["supported"], false);
    assert_eq!(bytes, b"0123456789");
    assert_eq!(machine.spooled(), Vec::<std::path::PathBuf>::new());
    assert_eq!(machine.rows("k").await.len(), 1);
}

#[tokio::test]
async fn the_ranges_of_a_copied_object_are_one_row_with_the_objects_size() {
    for (no_ranges, no_version) in [(true, false), (false, true)] {
        let mut machine = Machine::start().await;
        let key = format!("copy-{no_ranges}-{no_version}");
        machine.put(&key, b"0123456789abcdef");
        machine
            .harness
            .database
            .bucket
            .no_ranges
            .store(no_ranges, Ordering::SeqCst);
        machine
            .harness
            .database
            .bucket
            .no_version
            .store(no_version, Ordering::SeqCst);

        for range in [(0, 3), (4, 16), (2, 4)] {
            let bytes = machine.read(&key, Some(range)).await.expect("read");
            assert_eq!(bytes.len() as u64, range.1 - range.0, "{range:?}");
        }

        let rows = machine.rows(&key).await;
        assert_eq!(rows.len(), 1, "{key}: {rows:?}");
        assert!(rows[0].contains("\\\"size\\\":16"), "{key}: {rows:?}");
    }
}

#[tokio::test]
async fn nothing_is_stored_before_the_commit() {
    let mut machine = Machine::start().await;
    machine.put("k", b"old");

    let id = machine.begin_write("k", 6).await.expect("begin");
    machine.chunk(&id, 0, b"new ").await.expect("chunk");
    machine.chunk(&id, 4, b"ab").await.expect("chunk");

    assert_eq!(machine.stored("k").as_deref(), Some(&b"old"[..]));
    assert_eq!(machine.spooled().len(), 1);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |path: &std::path::Path| {
            std::fs::metadata(path)
                .expect("metadata")
                .permissions()
                .mode()
                & 0o777
        };
        assert_eq!(mode(&machine.spooled()[0]), 0o600);
        assert_eq!(mode(machine.harness.server.transfers.directory()), 0o700);
    }
    assert_eq!(machine.commit(&id).await.expect("commit"), "Done");
    assert_eq!(machine.stored("k").as_deref(), Some(&b"new ab"[..]));
}

#[tokio::test]
async fn a_write_that_fails_half_way_keeps_the_old_object_and_no_file() {
    let mut machine = Machine::start().await;
    machine.put("k", b"old");

    // A chunk out of place, one past the size, an early commit, a store that
    // refuses, and a client that gives up.
    for (offset, data) in [(4, &b"abcd"[..]), (0, b"abcdefgh")] {
        let id = machine.begin_write("k", 6).await.expect("begin");
        machine.chunk(&id, offset, data).await.expect_err("refused");
        machine.commit(&id).await.expect_err("the transfer ended");
    }
    let short = machine.begin_write("k", 6).await.expect("begin");
    machine.chunk(&short, 0, b"abcd").await.expect("chunk");
    machine.commit(&short).await.expect_err("incomplete");

    machine
        .harness
        .database
        .bucket
        .refuse_upload
        .store(true, Ordering::SeqCst);
    let failure = machine.write("k", b"new").await.expect_err("refused");
    assert!(failure.contains("the store refused"), "{failure}");

    let abandoned = machine.begin_write("k", 6).await.expect("begin");
    machine
        .ask(json!({"EndTransfer": {"transfer_id": abandoned}}))
        .await
        .expect("ended");

    assert_eq!(machine.stored("k").as_deref(), Some(&b"old"[..]));
    assert_eq!(machine.spooled(), Vec::<std::path::PathBuf>::new());
    let rows = machine.rows("k").await;
    assert_eq!(rows.len(), 5, "one a write: {rows:?}");
    assert!(rows.iter().all(|row| row.contains("failure")), "{rows:?}");
}

#[tokio::test]
async fn a_lost_link_in_the_middle_of_a_write_keeps_the_old_object_and_no_file() {
    let mut machine = Machine::start().await;
    machine.put("k", b"old");
    let id = machine.begin_write("k", 6).await.expect("begin");
    machine.chunk(&id, 0, b"new ").await.expect("chunk");
    let other = machine.harness.full_peer().await;
    let Machine {
        harness,
        peer,
        session: _,
    } = machine;

    drop(peer);
    let directory = harness.server.transfers.directory().to_path_buf();
    eventually("the spooled file's removal", || {
        std::fs::read_dir(&directory).is_ok_and(|mut entries| entries.next().is_none())
    })
    .await;

    assert_eq!(
        harness.database.bucket.read("k").as_deref(),
        Some(&b"old"[..])
    );
    drop(other);
}

#[tokio::test]
async fn closing_the_session_or_stopping_the_daemon_cleans_every_transfer() {
    let mut machine = Machine::start().await;
    let id = machine.begin_write("k", 6).await.expect("begin");
    machine.chunk(&id, 0, b"new ").await.expect("chunk");
    let session = machine.session.clone();
    machine
        .peer
        .call(json!({"op": "close_session", "session_id": session}))
        .await;
    assert_eq!(machine.spooled(), Vec::<std::path::PathBuf>::new());

    let mut machine = Machine::start().await;
    machine.begin_write("k", 6).await.expect("begin");
    let errors = machine
        .harness
        .server
        .close_sessions(Duration::from_secs(5))
        .await;

    assert_eq!(errors, Vec::<String>::new());
    assert_eq!(machine.spooled(), Vec::<std::path::PathBuf>::new());
    assert_eq!(machine.rows("k").await.len(), 1);
}

#[tokio::test]
async fn an_idle_transfer_is_ended_and_its_file_removed() {
    let mut machine = Machine::start_with(ProfileSetup {
        transfer_limits: Some(TransferLimits {
            idle_timeout: Duration::from_millis(100),
            ..limits()
        }),
        ..ProfileSetup::default()
    })
    .await;
    let id = machine.begin_write("k", 6).await.expect("begin");

    eventually("the idle transfer's removal", || {
        machine.spooled().is_empty()
    })
    .await;

    machine.chunk(&id, 0, b"new ").await.expect_err("it ended");
}

#[tokio::test]
async fn the_limits_refuse_a_transfer_before_any_content() {
    let mut machine = Machine::start().await;

    let large = machine.begin_write("k", 65).await.expect_err("too large");
    assert!(large.contains("64"), "{large}");
    machine.begin_write("a", 30).await.expect("first");
    machine.begin_write("b", 30).await.expect("second");
    let third = machine
        .begin_write("c", 1)
        .await
        .expect_err("per connection");
    assert!(third.contains("2"), "{third}");

    let other = machine.harness.full_peer().await;
    let mut other = other;
    let session = other.open_session(&machine.harness.profile_id).await;
    let answer = other
        .call(json!({"op": "driver_request", "session_id": session,
            "body": {"ObjectStore": write_begin("d", 50)}}))
        .await;
    assert!(
        answer["body"]["Error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("100")),
        "in total: {answer}"
    );
    assert_eq!(machine.spooled().len(), 2);
}

#[tokio::test]
async fn a_read_only_connection_reads_content_and_writes_none() {
    let mut machine = Machine::start_with(ProfileSetup {
        read_only: true,
        ..ProfileSetup::default()
    })
    .await;
    machine.put("k", b"old");

    assert_eq!(machine.read("k", None).await.expect("read"), b"old");
    let refused = machine.send(write_begin("k", 3)).await;

    assert_eq!(refused["code"], "read_only", "{refused}");
    assert_eq!(machine.spooled(), Vec::<std::path::PathBuf>::new());
    let rows = machine.rows("k").await;
    assert_eq!(rows.len(), 2, "the read and the refusal: {rows:?}");
}

#[tokio::test]
async fn a_typed_confirmation_is_asked_once_and_names_the_object() {
    let mut machine = Machine::start_with(ProfileSetup {
        name: Some("prod-files"),
        environment_rule: Some(EnvironmentRule::TypedConfirmation),
        ..ProfileSetup::default()
    })
    .await;

    let challenged = machine.send(write_begin("q1.csv", 6)).await;
    assert_eq!(challenged["code"], "confirmation_required", "{challenged}");
    let confirmed = machine
        .peer
        .call(
            json!({"op": "driver_request", "session_id": machine.session,
            "body": {"ObjectStore": write_begin("q1.csv", 6)},
            "confirmation": {"token": challenged["confirmation"]["token"],
                "phrase": "prod-files"}}),
        )
        .await;
    let id = confirmed["body"]["ObjectStore"]["WriteStarted"]["transfer_id"]
        .as_str()
        .unwrap_or_else(|| panic!("started: {confirmed}"))
        .to_string();
    machine.chunk(&id, 0, b"abcd").await.expect("no second ask");
    machine.chunk(&id, 4, b"ef").await.expect("no second ask");

    assert_eq!(machine.commit(&id).await.expect("commit"), "Done");
    let rows = machine.rows("q1.csv").await;
    assert_eq!(rows.len(), 2, "the challenge and the write: {rows:?}");
    assert!(rows.iter().any(|row| row.contains("confirmed")), "{rows:?}");
}

#[tokio::test]
async fn a_slow_store_does_not_hold_up_the_session() {
    let mut machine = Machine::start().await;
    let release = machine.harness.database.bucket.hold_uploads();
    let id = machine.begin_write("k", 3).await.expect("begin");
    machine.chunk(&id, 0, b"new").await.expect("chunk");

    let waiting = machine
        .ask(json!({"WriteCommit": {"transfer_id": id}}))
        .await
        .expect("answered");
    let listed = machine.ask(json!("ListBuckets")).await.expect("answered");
    release.send(()).expect("release the upload");

    assert_eq!(waiting, "Committing");
    assert!(listed["Buckets"] != Json::Null, "{listed}");
    assert_eq!(machine.commit(&id).await.expect("commit"), "Done");
    assert_eq!(machine.stored("k").as_deref(), Some(&b"new"[..]));
    assert_eq!(machine.rows("k").await.len(), 1);
}

#[tokio::test]
async fn a_commit_under_way_when_the_link_drops_still_ends_in_its_audit_row() {
    let mut machine = Machine::start().await;
    let release = machine.harness.database.bucket.hold_uploads();
    let id = machine.begin_write("k", 3).await.expect("begin");
    machine.chunk(&id, 0, b"new").await.expect("chunk");
    machine
        .ask(json!({"WriteCommit": {"transfer_id": id}}))
        .await
        .expect("answered");
    let session = machine.session.clone();
    machine
        .peer
        .call(json!({"op": "close_session", "session_id": session}))
        .await;

    release.send(()).expect("release the upload");

    eventually("the upload", || machine.stored("k").is_some()).await;
    eventually("the spooled file's removal", || {
        machine.spooled().is_empty()
    })
    .await;
    for _ in 0..500 {
        if !machine.rows("k").await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let rows = machine.rows("k").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(rows[0].contains("success"), "{rows:?}");
}

#[tokio::test]
async fn a_deleted_prefix_names_how_many_objects_went() {
    let mut machine = Machine::start().await;

    machine
        .ask(json!({"DeletePrefix": {"bucket": "reports", "prefix": "2026/"}}))
        .await
        .expect("deleted");

    let rows = machine.rows("2026/").await;
    assert!(rows[0].contains("\\\"deleted_count\\\":3"), "{rows:?}");
}

#[test]
fn a_debug_of_a_message_shows_neither_content_nor_a_signed_url() {
    let content = format!("{:?}", Content(b"topsecret".to_vec()));
    let url = format!(
        "{:?}",
        dbflux_ipc::ObjectStoreResponse::Presigned {
            url: dbflux_ipc::SignedUrl("https://x.invalid/?sig=topsecret".to_string())
        }
    );

    assert!(!content.contains("116"), "{content}");
    assert!(!url.contains("topsecret"), "{url}");
}

/// A second connection to the same daemon.
async fn second(machine: &Machine) -> (Peer, String) {
    let mut peer = machine.harness.full_peer().await;
    let session = peer.open_session(&machine.harness.profile_id).await;
    (peer, session)
}

async fn send_as(peer: &mut Peer, session: &str, request: Json) -> Json {
    peer.call(json!({"op": "driver_request", "session_id": session,
        "body": {"ObjectStore": request}}))
        .await
}

fn refusal(answer: &Json) -> &str {
    answer["body"]["Error"]["message"]
        .as_str()
        .unwrap_or_else(|| panic!("a refusal: {answer}"))
}

/// The old write is stuck in the store when its link drops; nothing may
/// replace, move or remove its key until it has ended.
#[tokio::test]
async fn a_newer_write_of_a_key_waits_for_the_one_that_is_still_finishing() {
    let mut machine = Machine::start().await;
    let release = machine.harness.database.bucket.hold_uploads();
    let id = machine.begin_write("k", 2).await.expect("begin");
    machine.chunk(&id, 0, b"v1").await.expect("chunk");
    let (mut other, other_session) = second(&machine).await;
    let early = send_as(&mut other, &other_session, write_begin("k", 2)).await;
    let early = early["body"]["ObjectStore"]["WriteStarted"]["transfer_id"].clone();
    send_as(
        &mut other,
        &other_session,
        json!({"WriteChunk": {"transfer_id": early, "offset": 0, "data": content(b"v2")}}),
    )
    .await;
    machine
        .ask(json!({"WriteCommit": {"transfer_id": id}}))
        .await
        .expect("answered");
    let session = machine.session.clone();
    machine
        .peer
        .call(json!({"op": "close_session", "session_id": session}))
        .await;

    let commit = send_as(
        &mut other,
        &other_session,
        json!({"WriteCommit": {"transfer_id": early}}),
    )
    .await;
    assert!(refusal(&commit).contains("still finishing"), "{commit}");
    let reached = machine.harness.database.calls();
    for request in [
        write_begin("k", 2),
        json!({"Delete": {"bucket": "reports", "key": "k"}}),
        json!({"DeletePrefix": {"bucket": "reports", "prefix": ""}}),
        json!({"Copy": {"bucket": "reports", "source_key": "k", "target_key": "z"}}),
        json!({"Copy": {"bucket": "reports", "source_key": "z", "target_key": "k"}}),
        json!({"CreateEmpty": {"bucket": "reports", "key": "k", "content_type": null}}),
    ] {
        let answer = send_as(&mut other, &other_session, request.clone()).await;
        assert!(
            refusal(&answer).contains("still finishing"),
            "{request}: {answer}"
        );
    }
    assert_eq!(
        machine.harness.database.calls(),
        reached,
        "a refused request reached the store"
    );
    assert_eq!(machine.spooled().len(), 1, "the file of the slow write");

    release.send(()).expect("release the upload");
    eventually("the upload", || machine.stored("k").is_some()).await;
    for _ in 0..500 {
        let answer = send_as(&mut other, &other_session, write_begin("k", 2)).await;
        if answer["body"]["ObjectStore"] != Json::Null {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the key stayed busy after its write ended");
}

#[tokio::test]
async fn a_chunk_after_the_commit_does_not_end_the_write_under_way() {
    let mut machine = Machine::start().await;
    let release = machine.harness.database.bucket.hold_uploads();
    let id = machine.begin_write("k", 3).await.expect("begin");
    machine.chunk(&id, 0, b"new").await.expect("chunk");
    machine
        .ask(json!({"WriteCommit": {"transfer_id": id}}))
        .await
        .expect("answered");

    machine.chunk(&id, 3, b"x").await.expect_err("refused");
    let busy = machine.begin_write("k", 3).await.expect_err("still busy");
    release.send(()).expect("release the upload");

    assert!(busy.contains("still finishing"), "{busy}");
    assert_eq!(machine.commit(&id).await.expect("commit"), "Done");
    let rows = machine.rows("k").await;
    let writes: Vec<_> = rows.iter().filter(|row| row.contains("success")).collect();
    assert_eq!(writes.len(), 1, "{rows:?}");
}

/// The sweep must not end a commit that takes longer than the idle time, and a
/// commit asked again after it was done answers that there is no transfer.
#[tokio::test]
async fn a_long_commit_outlives_the_idle_time_and_is_done_only_once() {
    let mut machine = Machine::start_with(ProfileSetup {
        transfer_limits: Some(TransferLimits {
            idle_timeout: Duration::from_secs(2),
            ..limits()
        }),
        ..ProfileSetup::default()
    })
    .await;
    let release = machine.harness.database.bucket.hold_uploads();
    let id = machine.begin_write("k", 3).await.expect("begin");
    machine.chunk(&id, 0, b"new").await.expect("chunk");
    machine
        .ask(json!({"WriteCommit": {"transfer_id": id}}))
        .await
        .expect("answered");

    tokio::time::sleep(Duration::from_millis(4500)).await;
    release.send(()).expect("release the upload");

    assert_eq!(machine.commit(&id).await.expect("commit"), "Done");
    machine.commit(&id).await.expect_err("no transfer");
    assert_eq!(machine.rows("k").await.len(), 1);
}

#[tokio::test]
async fn a_panic_in_the_store_ends_the_transfer_with_an_error() {
    let mut machine = Machine::start().await;
    machine.put("r", b"0123456789");
    let bucket = &machine.harness.database.bucket;
    bucket.panic_in_transfer.store(true, Ordering::SeqCst);
    bucket.no_ranges.store(true, Ordering::SeqCst);
    let id = machine.begin_write("k", 3).await.expect("begin");
    machine.chunk(&id, 0, b"new").await.expect("chunk");

    let write = tokio::time::timeout(Duration::from_secs(5), machine.commit(&id))
        .await
        .expect("the commit is answered");
    let read = tokio::time::timeout(Duration::from_secs(5), machine.read("r", None))
        .await
        .expect("the read is answered");

    write.expect_err("the write failed");
    read.expect_err("the read failed");
    assert_eq!(machine.spooled(), Vec::<std::path::PathBuf>::new());
    assert_eq!(machine.rows("k").await.len(), 1);
    machine.begin_write("k", 3).await.expect("the key is free");
}

#[tokio::test]
async fn a_store_that_cannot_write_content_is_refused_when_the_write_begins() {
    let mut machine = Machine::start().await;
    machine
        .harness
        .database
        .bucket
        .no_writes
        .store(true, Ordering::SeqCst);

    machine.begin_write("k", 3).await.expect_err("refused");

    assert_eq!(machine.spooled(), Vec::<std::path::PathBuf>::new());
}

#[tokio::test]
async fn another_sessions_transfer_cannot_be_written_committed_or_ended() {
    let mut machine = Machine::start().await;
    let id = machine.begin_write("k", 3).await.expect("begin");
    let (mut other, session) = second(&machine).await;

    for request in [
        json!({"WriteChunk": {"transfer_id": id, "offset": 0, "data": content(b"bad")}}),
        json!({"WriteCommit": {"transfer_id": id}}),
    ] {
        let answer = send_as(&mut other, &session, request).await;
        assert!(refusal(&answer).contains("no longer running"), "{answer}");
    }
    send_as(
        &mut other,
        &session,
        json!({"EndTransfer": {"transfer_id": id}}),
    )
    .await;

    machine.chunk(&id, 0, b"new").await.expect("still running");
    assert_eq!(machine.commit(&id).await.expect("commit"), "Done");
    assert_eq!(machine.stored("k").as_deref(), Some(&b"new"[..]));
}

#[tokio::test]
async fn a_profile_that_becomes_read_only_or_is_removed_writes_nothing_more() {
    for removed in [false, true] {
        let mut machine = Machine::start().await;
        machine.put("k", b"old");
        let id = machine.begin_write("k", 3).await.expect("begin");
        machine.chunk(&id, 0, b"new").await.expect("chunk");
        {
            let mut profiles = machine.harness.server.state.profile_manager.write().await;
            if removed {
                profiles.profiles.clear();
            } else {
                profiles.profiles[0].read_only_flag = true;
            }
        }

        machine.commit(&id).await.expect_err("refused");

        assert_eq!(
            machine.stored("k").as_deref(),
            Some(&b"old"[..]),
            "{removed}"
        );
    }
}

#[tokio::test]
async fn content_that_is_no_base64_and_an_impossible_size_are_refused() {
    let mut machine = Machine::start().await;
    let id = machine.begin_write("k", 3).await.expect("begin");

    // A frame that does not parse ends the connection, as for any request.
    let session = machine.session.clone();
    machine
        .peer
        .send(
            json!({"op": "driver_request", "session_id": session, "body": {"ObjectStore":
            {"WriteChunk": {"transfer_id": id, "offset": 0, "data": "!!not base64"}}}}),
        )
        .await;
    while machine.peer.read_line().await.is_some() {}
    let directory = machine.harness.server.transfers.directory().to_path_buf();
    eventually("the spooled file's removal", || {
        std::fs::read_dir(&directory).is_ok_and(|mut entries| entries.next().is_none())
    })
    .await;
    let mut fresh = Machine::start().await;
    let huge = fresh
        .ask(
            json!({"WriteBegin": {"bucket": "reports", "key": "k", "content_type": null,
            "size": u64::MAX}}),
        )
        .await;

    assert!(huge.expect_err("too large").contains("larger"));
    assert_eq!(fresh.spooled(), Vec::<std::path::PathBuf>::new());
    assert_eq!(machine.stored("k"), None);
}

#[tokio::test]
async fn transfer_files_wait_inside_the_harness_directory() {
    let machine = Machine::start().await;

    let directory = machine.harness.server.transfers.directory();

    assert!(
        directory.starts_with(machine.harness.scratch()),
        "{}",
        directory.display()
    );
}

/// A change of `bucket` that is inside its store call while the test goes on.
struct Held {
    peer: Peer,
    id: u64,
    release: std::sync::mpsc::Sender<()>,
}

impl Held {
    async fn start(machine: &Machine, request: Json) -> Self {
        let release = machine.harness.database.bucket.hold_changes();
        let (mut peer, session) = second(machine).await;
        let before = machine.harness.database.calls().len();
        let id = peer
            .send(json!({"op": "driver_request", "session_id": session,
                "body": {"ObjectStore": request}}))
            .await;
        eventually("the store call", || {
            machine.harness.database.calls().len() > before
        })
        .await;
        Self { peer, id, release }
    }

    async fn finish(mut self) {
        self.release.send(()).expect("release the store call");
        let answer = self.peer.answer(self.id).await;
        assert!(answer["body"]["ObjectStore"] != Json::Null, "{answer}");
    }
}

fn copy(source: &str, target: &str) -> Json {
    json!({"Copy": {"bucket": "reports", "source_key": source, "target_key": target}})
}

fn delete(key: &str) -> Json {
    json!({"Delete": {"bucket": "reports", "key": key}})
}

fn delete_prefix(prefix: &str) -> Json {
    json!({"DeletePrefix": {"bucket": "reports", "prefix": prefix}})
}

#[tokio::test]
async fn a_change_under_way_holds_its_keys_until_the_store_has_answered() {
    for change in [
        delete("dir/k"),
        delete_prefix("dir/"),
        delete_prefix(""),
        copy("z", "dir/k"),
        copy("dir/k", "z"),
        json!({"CreateEmpty": {"bucket": "reports", "key": "dir/k", "content_type": null}}),
    ] {
        let mut machine = Machine::start().await;
        let id = machine.begin_write("dir/k", 3).await.expect("begin");
        machine.chunk(&id, 0, b"new").await.expect("chunk");
        let held = Held::start(&machine, change.clone()).await;

        let commit = machine.commit(&id).await;
        let again = machine.begin_write("dir/k", 3).await;
        held.finish().await;

        for refused in [commit.map(drop), again.map(drop)] {
            let failure = refused.expect_err(&change.to_string());
            assert!(failure.contains("still finishing"), "{change}: {failure}");
        }
        assert_eq!(machine.stored("dir/k"), None, "{change}");
        machine.write("dir/k", b"new").await.expect("free again");
    }
}

#[tokio::test]
async fn changes_that_touch_different_keys_or_only_remove_run_together() {
    for (change, others, written) in [
        (delete("a"), vec![delete("b"), delete("a")], "c"),
        (delete_prefix("dir/"), vec![delete("dir/x")], "elsewhere/k"),
        (copy("source", "one"), vec![copy("source", "two")], "other"),
    ] {
        let mut machine = Machine::start().await;
        let held = Held::start(&machine, change.clone()).await;

        for other in others {
            let answer = machine.ask(other.clone()).await;
            assert!(answer.is_ok(), "{change} then {other}: {answer:?}");
        }
        machine.write(written, b"new").await.expect("written");
        held.finish().await;
    }
}

/// The desktop renames by copying and then deleting.
#[tokio::test]
async fn a_rename_is_not_refused_by_its_own_copy() {
    let mut machine = Machine::start().await;

    machine.ask(copy("old", "new")).await.expect("copied");
    machine.ask(delete("old")).await.expect("deleted");
}

#[tokio::test]
async fn a_read_refused_before_admission_keeps_its_request_level_row() {
    let mut machine = Machine::start_with(ProfileSetup {
        transfer_limits: Some(TransferLimits {
            max_object_bytes: 4,
            ..limits()
        }),
        ..ProfileSetup::default()
    })
    .await;
    machine.put("k", b"0123456789");
    machine
        .harness
        .database
        .bucket
        .no_ranges
        .store(true, Ordering::SeqCst);

    let failure = machine.read("k", None).await.expect_err("too large");

    assert!(failure.contains("larger"), "{failure}");
    let rows = machine.rows("k").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(rows[0].contains("failure"), "{rows:?}");
}

#[tokio::test]
async fn a_copied_read_that_cannot_start_has_one_audit_row() {
    let mut machine = Machine::start().await;
    for index in 0..8 {
        let key = format!("copy-{index}");
        machine.put(&key, b"0123456789");
        machine
            .harness
            .database
            .bucket
            .no_ranges
            .store(true, Ordering::SeqCst);
        machine
            .harness
            .database
            .bucket
            .refuse_download
            .store(true, Ordering::SeqCst);

        let failure = machine.read(&key, None).await.expect_err("download failed");

        assert!(failure.contains("refused the download"), "{failure}");
        let rows = machine.rows(&key).await;
        assert_eq!(rows.len(), 1, "{key}: {rows:?}");
        assert!(rows[0].contains("failure"), "{key}: {rows:?}");
        machine
            .harness
            .database
            .bucket
            .no_ranges
            .store(false, Ordering::SeqCst);
        machine
            .harness
            .database
            .bucket
            .refuse_download
            .store(false, Ordering::SeqCst);
    }
}
