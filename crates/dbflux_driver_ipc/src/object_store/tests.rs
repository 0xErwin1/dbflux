//! The client half of object content, against a machine that answers from a
//! script.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use dbflux_core::{
    CodeGenCapabilities, Connection, DatabaseCategory, DbError, DbKind, DriverCapabilities,
    DriverFormDef, DriverMetadataBuilder, QueryLanguage, SchemaFeatures, SchemaLoadingStrategy,
};
use dbflux_ipc::driver_protocol::{
    DriverHelloResponse, DriverRequestBody, DriverRequestEnvelope, DriverResponseBody,
    DriverResponseEnvelope, DriverRpcError, DriverRpcErrorCode,
};
use dbflux_ipc::object_store::{ObjectStoreRequest as Request, ObjectStoreResponse as Response};
use dbflux_ipc::{CONTENT_CHUNK_BYTES, Content, DRIVER_RPC_V1_12};
use uuid::Uuid;

use crate::connection::IpcConnection;
use crate::transport::{DriverWire, RpcClient, RpcError, WireAnswer};

const TRANSFER: Uuid = Uuid::from_u128(7);
/// An answer that never arrives.
const LOST: &str = "lost";

#[derive(Default)]
struct Machine {
    answers: Mutex<VecDeque<Result<Response, &'static str>>>,
    asked: Mutex<Vec<Request>>,
}

fn held<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl DriverWire for Machine {
    fn exchange(&self, request: DriverRequestEnvelope) -> Result<WireAnswer, RpcError> {
        let body = match request.body {
            DriverRequestBody::Hello(_) => DriverResponseBody::Hello(hello()),
            DriverRequestBody::ObjectStore(asked) => {
                held(&self.asked).push(asked);
                match held(&self.answers).pop_front() {
                    Some(Ok(answer)) => DriverResponseBody::ObjectStore(answer),
                    Some(Err(LOST)) => {
                        return Err(RpcError::Io(std::io::Error::other("the link dropped")));
                    }
                    Some(Err(message)) => DriverResponseBody::Error(DriverRpcError {
                        code: DriverRpcErrorCode::Driver,
                        message: message.to_string(),
                        retriable: false,
                    }),
                    None => panic!("an unexpected request"),
                }
            }
            other => panic!("unexpected: {other:?}"),
        };
        Ok(WireAnswer {
            response: DriverResponseEnvelope::ok(
                request.protocol_version,
                request.request_id,
                request.session_id,
                body,
            ),
            notes: Default::default(),
        })
    }
}

fn metadata() -> dbflux_core::DriverMetadata {
    DriverMetadataBuilder::new(
        "fake",
        "Fake",
        DatabaseCategory::ObjectStorage,
        QueryLanguage::Sql,
    )
    .capabilities(DriverCapabilities::OBJECT_STORAGE)
    .build()
}

fn hello() -> DriverHelloResponse {
    DriverHelloResponse {
        server_name: "machine".to_string(),
        server_version: "0".to_string(),
        selected_version: DRIVER_RPC_V1_12,
        capabilities: Vec::new(),
        driver_kind: DbKind::S3,
        driver_metadata: metadata(),
        form_definition: DriverFormDef { tabs: Vec::new() },
        settings_schema: None,
    }
}

fn connection(answers: Vec<Result<Response, &'static str>>) -> (Arc<Machine>, IpcConnection) {
    let machine = Arc::new(Machine::default());
    machine.answers.lock().expect("answers").extend(answers);
    let client = RpcClient::over_wire(machine.clone()).expect("hello");
    let connection = IpcConnection::new(
        Arc::new(client),
        Uuid::from_u128(1),
        DbKind::S3,
        metadata(),
        DriverCapabilities::OBJECT_STORAGE,
        SchemaLoadingStrategy::SingleDatabase,
        SchemaFeatures::empty(),
        CodeGenCapabilities::empty(),
    );
    (machine, connection)
}

fn asked(machine: &Machine) -> Vec<String> {
    machine
        .asked
        .lock()
        .expect("asked")
        .iter()
        .map(|request| format!("{request:?}"))
        .collect()
}

fn started(transfer_id: Option<Uuid>, size: u64, data: &[u8]) -> Result<Response, &'static str> {
    Ok(Response::ReadStarted {
        transfer_id,
        size,
        data: Content(data.to_vec()),
    })
}

fn data(bytes: &[u8]) -> Result<Response, &'static str> {
    Ok(Response::ReadData {
        data: Content(bytes.to_vec()),
    })
}

fn write_started() -> Result<Response, &'static str> {
    Ok(Response::WriteStarted {
        transfer_id: TRANSFER,
    })
}

fn kinds(machine: &Machine) -> Vec<String> {
    asked(machine)
        .iter()
        .map(|request| {
            request
                .split([' ', '('])
                .next()
                .unwrap_or_default()
                .to_string()
        })
        .collect()
}

#[test]
fn a_read_of_many_chunks_is_joined_in_order() {
    let (machine, connection) = connection(vec![
        started(Some(TRANSFER), 8, b"abc"),
        data(b"def"),
        Ok(Response::Preparing {
            transfer_id: TRANSFER,
            size: 8,
        }),
        data(b"gh"),
    ]);
    let store = connection.object_store_api().expect("store");

    let bytes = store.get_object("b", "k").expect("read");

    assert_eq!(bytes, b"abcdefgh");
    let asked = asked(&machine);
    assert!(asked[0].contains("ReadBegin") && asked[0].contains("range: None"));
    for (request, offset) in asked[1..].iter().zip([3, 6, 6]) {
        assert!(request.contains(&format!("offset: {offset}")), "{request}");
    }
}

#[test]
fn a_range_names_its_bytes_and_an_empty_one_sends_nothing() {
    let (machine, connection) = connection(vec![started(None, 3, b"cde")]);
    let store = connection.object_store_api().expect("store");

    assert_eq!(
        store.get_object_range("b", "k", 2..5).expect("read"),
        b"cde"
    );
    assert_eq!(store.get_object_range("b", "k", 4..4).expect("read"), b"");

    let asked = asked(&machine);
    assert_eq!(asked.len(), 1, "{asked:?}");
    assert!(asked[0].contains("range: Some((2, 5))"), "{asked:?}");
}

#[test]
fn a_download_writes_the_chunks_to_the_destination() {
    let directory = tempfile::tempdir().expect("directory");
    let destination = directory.path().join("out");
    std::fs::write(&destination, b"something much longer").expect("an existing file");
    let (_machine, connection) = connection(vec![started(Some(TRANSFER), 6, b"abc"), data(b"def")]);
    let store = connection.object_store_api().expect("store");

    let written = store
        .download_object("b", "k", &destination)
        .expect("download");

    assert_eq!(written, 6);
    assert_eq!(std::fs::read(&destination).expect("read"), b"abcdef");
}

#[test]
fn a_download_that_cannot_start_leaves_the_destination_alone() {
    let directory = tempfile::tempdir().expect("directory");
    let destination = directory.path().join("out");
    std::fs::write(&destination, b"kept").expect("an existing file");
    let (_machine, connection) = connection(vec![Err("no such key")]);
    let store = connection.object_store_api().expect("store");

    let failure = store
        .download_object("b", "k", &destination)
        .expect_err("refused");

    assert!(failure.to_string().contains("no such key"), "{failure}");
    assert_eq!(std::fs::read(&destination).expect("read"), b"kept");
}

#[test]
fn a_bounded_download_default_enforces_the_limit_and_removes_the_file() {
    let directory = tempfile::tempdir().expect("directory");
    let destination = directory.path().join("out");

    let (_machine, first) = connection(vec![started(Some(TRANSFER), 6, b"abc"), data(b"def")]);
    let store = first.object_store_api().expect("store");
    let failure = store
        .download_object_bounded("b", "k", &destination, 5)
        .expect_err("more than the limit");

    assert!(failure.to_string().contains("changed"), "{failure}");
    assert!(!destination.exists(), "the oversized copy stayed");

    let (_machine, connection) = connection(vec![started(Some(TRANSFER), 6, b"abc"), data(b"def")]);
    let store = connection.object_store_api().expect("store");
    assert_eq!(
        store
            .download_object_bounded("b", "k", &destination, 6)
            .expect("fits"),
        6
    );
    assert_eq!(std::fs::read(&destination).expect("read"), b"abcdef");
}

#[test]
fn a_download_that_fails_half_way_fails_and_gives_the_transfer_up() {
    let directory = tempfile::tempdir().expect("directory");
    let destination = directory.path().join("out");
    let (machine, connection) = connection(vec![
        started(Some(TRANSFER), 6, b"abc"),
        Err("the object changed"),
        Ok(Response::Done),
    ]);
    let store = connection.object_store_api().expect("store");

    let failure = store
        .download_object("b", "k", &destination)
        .expect_err("fails");

    assert!(failure.to_string().contains("changed"), "{failure}");
    // As with a local download, what arrived stays.
    assert_eq!(std::fs::read(&destination).expect("read"), b"abc");
    assert_eq!(kinds(&machine), ["ReadBegin", "ReadChunk", "EndTransfer"]);
}

#[test]
fn an_upload_sends_the_file_in_chunks_and_waits_for_the_commit() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("in");
    let chunk = CONTENT_CHUNK_BYTES as usize;
    std::fs::write(&source, vec![7u8; chunk + 3]).expect("source");
    let (machine, connection) = connection(vec![
        write_started(),
        Ok(Response::Done),
        Ok(Response::Done),
        Ok(Response::Committing),
        Ok(Response::Done),
    ]);
    let store = connection.object_store_api().expect("store");

    store
        .upload_object("b", "k", &source, Some("text/csv"))
        .expect("upload");

    assert_eq!(
        kinds(&machine),
        [
            "WriteBegin",
            "WriteChunk",
            "WriteChunk",
            "WriteCommit",
            "WriteCommit"
        ]
    );
    let asked = asked(&machine);
    assert!(
        asked[0].contains(&format!("size: {}", chunk + 3)),
        "{}",
        asked[0]
    );
    assert!(
        asked[2].contains(&format!("offset: {chunk}")),
        "{}",
        asked[2]
    );
    assert!(asked[2].contains("Content(3 bytes)"), "{}", asked[2]);
}

#[test]
fn an_upload_that_fails_half_way_gives_up_without_a_commit() {
    let (machine, connection) = connection(vec![
        write_started(),
        Err("no space left"),
        Ok(Response::Done),
    ]);
    let store = connection.object_store_api().expect("store");

    let failure = store
        .put_object("b", "k", b"body".to_vec(), None)
        .expect_err("fails");

    assert!(failure.to_string().contains("no space left"), "{failure}");
    assert_eq!(kinds(&machine), ["WriteBegin", "WriteChunk", "EndTransfer"]);
}

#[test]
fn an_upload_of_a_missing_file_sends_nothing() {
    let (machine, connection) = connection(Vec::new());
    let store = connection.object_store_api().expect("store");

    let failure = store
        .upload_object("b", "k", std::path::Path::new("/nonexistent/in"), None)
        .expect_err("fails");

    assert!(
        matches!(failure, DbError::QueryFailed(_)) && failure.to_string().contains("/nonexistent"),
        "{failure}"
    );
    assert!(asked(&machine).is_empty());
}

#[test]
fn the_store_behind_the_session_says_whether_it_reads_ranges() {
    for supported in [true, false] {
        let (_machine, connection) = connection(vec![Ok(Response::RangeReads { supported })]);

        let connection = connection.probe_object_content();

        let store = connection.object_store_api().expect("store");
        assert_eq!(store.supports_range_reads(), supported);
    }
}

#[test]
fn a_commit_whose_answer_is_lost_says_the_object_may_have_been_stored() {
    for (answers, unknown) in [
        (vec![Err(LOST)], true),
        (vec![Ok(Response::Committing), Err(LOST)], true),
        (vec![Err("the store refused")], false),
    ] {
        let mut script = vec![write_started(), Ok(Response::Done)];
        script.extend(answers);
        let (_machine, connection) = connection(script);
        let store = connection.object_store_api().expect("store");

        let failure = store
            .put_object("b", "k", b"body".to_vec(), None)
            .expect_err("fails")
            .to_string();

        assert_eq!(
            failure.contains("may have been stored"),
            unknown,
            "{failure}"
        );
    }
}

#[test]
fn a_chunk_past_the_end_of_the_read_is_rejected_before_it_is_written() {
    let directory = tempfile::tempdir().expect("directory");
    let destination = directory.path().join("out");
    for (answers, kept) in [
        (vec![started(None, 3, b"abcd")], &b"kept"[..]),
        (
            vec![
                started(Some(TRANSFER), 3, b"a"),
                data(b"bcd"),
                Ok(Response::Done),
            ],
            b"a",
        ),
    ] {
        std::fs::write(&destination, b"kept").expect("an existing file");
        let (_machine, connection) = connection(answers);
        let store = connection.object_store_api().expect("store");

        store
            .download_object("b", "k", &destination)
            .expect_err("more than was announced");

        assert_eq!(std::fs::read(&destination).expect("read"), kept);
    }
}
