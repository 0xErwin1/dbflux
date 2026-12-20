mod egress;
pub(crate) mod stub;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;

use dbflux_core::QueryHandle;
use dbflux_core::secrecy::SecretString;
use dbflux_egress_http::EgressPolicy;
use serde_json::json;

use super::{ProtocolClient, ProtocolError, ProtocolFlavor, ProtocolSettings, StatementOptions};
use stub::{Recorded, Reply, StubServer};

pub(crate) fn client_for(server: &StubServer) -> ProtocolClient {
    client_with(server.base(), Some("hive"), Some("web"))
}

pub(crate) fn client_with(
    endpoint: &str,
    catalog: Option<&str>,
    schema: Option<&str>,
) -> ProtocolClient {
    ProtocolClient::new(ProtocolSettings {
        flavor: ProtocolFlavor::TRINO,
        endpoint: endpoint.to_string(),
        user: "alice".to_string(),
        password: None,
        catalog: catalog.map(str::to_string),
        schema: schema.map(str::to_string),
        timeout: Duration::from_secs(10),
        egress: EgressPolicy::desktop(),
    })
    .unwrap()
}

pub(crate) fn client_for_flavor(endpoint: &str, flavor: ProtocolFlavor) -> ProtocolClient {
    ProtocolClient::new(ProtocolSettings {
        flavor,
        endpoint: endpoint.to_string(),
        user: "alice".to_string(),
        password: None,
        catalog: Some("hive".to_string()),
        schema: None,
        timeout: Duration::from_secs(10),
        egress: EgressPolicy::desktop(),
    })
    .unwrap()
}

pub(crate) fn page(next: Option<String>, extra: serde_json::Value) -> Reply {
    let mut body = json!({ "id": "q1", "stats": { "state": "RUNNING" } });
    if let Some(next) = next {
        body["nextUri"] = json!(next);
    }
    if let (Some(target), Some(extra)) = (body.as_object_mut(), extra.as_object()) {
        for (key, value) in extra {
            target.insert(key.clone(), value.clone());
        }
    }
    Reply::json(body)
}

#[test]
fn polls_every_page_and_accepts_columns_that_arrive_late() {
    let server =
        StubServer::start(
            |request, base| match (request.method.as_str(), request.path.as_str()) {
                ("POST", "/v1/statement") => {
                    page(Some(format!("{base}/v1/statement/q1/1")), json!({}))
                }
                ("GET", "/v1/statement/q1/1") => page(
                    Some(format!("{base}/v1/statement/q1/2")),
                    json!({ "columns": [{ "name": "n", "type": "bigint" }], "data": [[1], [2]] }),
                ),
                ("GET", "/v1/statement/q1/2") => page(None, json!({ "data": [[3]] })),
                _ => Reply::status(404),
            },
        );

    let result = client_for(&server)
        .execute("SELECT n FROM t", &StatementOptions::default())
        .unwrap();

    assert_eq!(result.columns.len(), 1);
    assert_eq!(result.columns[0].name, "n");
    assert_eq!(result.columns[0].type_name, "bigint");
    assert_eq!(
        result.rows,
        vec![vec![json!(1)], vec![json!(2)], vec![json!(3)]]
    );
    assert!(!result.truncated);
    assert_eq!(server.count("POST"), 1);
    assert_eq!(server.count("GET"), 2);
    assert_eq!(server.count("DELETE"), 0);
}

#[test]
fn initial_request_carries_identity_and_context_headers() {
    let server = StubServer::start(|_, _| page(None, json!({})));
    let client = client_for(&server);

    client
        .execute(
            "SELECT 1",
            &StatementOptions {
                session_properties: vec![("query_max_run_time".to_string(), "5s".to_string())],
                ..StatementOptions::default()
            },
        )
        .unwrap();

    let requests = server.requests();
    let post = &requests[0];
    assert_eq!(post.body, "SELECT 1");
    assert_eq!(post.header("X-Trino-User"), Some("alice"));
    assert_eq!(post.header("X-Trino-Source"), Some("dbflux"));
    assert_eq!(post.header("X-Trino-Catalog"), Some("hive"));
    assert_eq!(post.header("X-Trino-Schema"), Some("web"));
    assert_eq!(
        post.header_all("X-Trino-Session"),
        vec!["query_max_run_time=5s"]
    );
    assert!(post.header("X-Trino-Query-Data-Encoding").is_none());
    assert!(post.header("Authorization").is_none());
    assert_eq!(
        post.header("X-Trino-Client-Capabilities"),
        Some("PARAMETRIC_DATETIME")
    );
    assert_eq!(post.header("X-Trino-Transaction-Id"), Some("NONE"));
}

#[test]
fn catalog_override_replaces_the_session_schema() {
    let server = StubServer::start(|_, _| page(None, json!({})));

    client_for(&server)
        .execute(
            "SELECT 1",
            &StatementOptions {
                catalog: Some("tpch".to_string()),
                ..StatementOptions::default()
            },
        )
        .unwrap();

    let post = &server.requests()[0];
    assert_eq!(post.header("X-Trino-Catalog"), Some("tpch"));
    assert!(post.header("X-Trino-Schema").is_none());
}

#[test]
fn a_poll_retries_after_a_503_and_then_succeeds() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&attempts);
    let server = StubServer::start(move |request, base| match request.method.as_str() {
        "POST" => page(Some(format!("{base}/v1/statement/q1/1")), json!({})),
        _ if seen.fetch_add(1, Ordering::SeqCst) == 0 => Reply::status(503),
        _ => page(
            None,
            json!({ "columns": [{ "name": "x", "type": "integer" }], "data": [[7]] }),
        ),
    });

    let result = client_for(&server)
        .execute("SELECT 7", &StatementOptions::default())
        .unwrap();

    assert_eq!(result.rows, vec![vec![json!(7)]]);
    assert_eq!(server.count("POST"), 1);
    assert_eq!(server.count("GET"), 2);
}

#[test]
fn a_statement_submission_is_never_resent_after_a_gateway_error() {
    for status in [502, 503, 504] {
        let server = StubServer::start(move |_, _| Reply::status(status));

        let error = client_for(&server)
            .execute("INSERT INTO t VALUES (1)", &StatementOptions::default())
            .unwrap_err();

        assert!(
            matches!(&error, ProtocolError::Http { status: seen, .. } if *seen == status),
            "{error:?}"
        );
        assert_eq!(server.count("POST"), 1, "status {status}");
    }
}

#[test]
fn throttling_honours_retry_after_then_succeeds() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&attempts);
    let server = StubServer::start(move |_, _| {
        if seen.fetch_add(1, Ordering::SeqCst) == 0 {
            Reply::status(429).with_header("Retry-After", "0")
        } else {
            page(None, json!({}))
        }
    });

    client_for(&server)
        .execute("SELECT 1", &StatementOptions::default())
        .unwrap();

    assert_eq!(server.count("POST"), 2);
}

#[test]
fn gives_up_after_the_bounded_number_of_attempts() {
    let server = StubServer::start(|request, base| match request.method.as_str() {
        "POST" => page(Some(format!("{base}/v1/statement/q1/1")), json!({})),
        _ => Reply::status(503),
    });

    let error = client_for(&server)
        .execute("SELECT 1", &StatementOptions::default())
        .unwrap_err();

    assert!(matches!(error, ProtocolError::Http { status: 503, .. }));
    assert_eq!(server.count("GET"), 5);
}

#[test]
fn other_non_200_statuses_fail_without_retrying() {
    let server = StubServer::start(|_, _| {
        let mut reply = Reply::status(401);
        reply.body = "Unauthorized".to_string();
        reply
    });

    let error = client_for(&server)
        .execute("SELECT 1", &StatementOptions::default())
        .unwrap_err();

    assert!(matches!(&error, ProtocolError::Http { status: 401, body } if body == "Unauthorized"));
    assert_eq!(server.count("POST"), 1);
}

#[test]
fn query_error_json_becomes_a_query_failure() {
    let server = StubServer::start(|_, _| {
        page(
            None,
            json!({ "error": {
                "message": "line 1:8: Column 'x' cannot be resolved",
                "errorCode": 47,
                "errorName": "COLUMN_NOT_FOUND",
                "errorType": "USER_ERROR",
                "errorLocation": { "lineNumber": 1, "columnNumber": 8 }
            } }),
        )
    });

    let error = client_for(&server)
        .execute("SELECT x", &StatementOptions::default())
        .unwrap_err();

    let ProtocolError::Query(failure) = error else {
        panic!("expected a query failure, got {error:?}");
    };
    assert_eq!(failure.error_name.as_deref(), Some("COLUMN_NOT_FOUND"));
    assert_eq!(failure.error_type.as_deref(), Some("USER_ERROR"));
    assert_eq!(failure.error_code, Some(47));
    assert_eq!((failure.line, failure.column), (Some(1), Some(8)));
}

fn paged_rows_server() -> StubServer {
    StubServer::start(|request, base| match request.method.as_str() {
        "POST" => page(
            Some(format!("{base}/v1/statement/q1/1")),
            json!({ "columns": [{ "name": "n", "type": "bigint" }], "data": [[1], [2]] }),
        ),
        "GET" => page(
            Some(format!("{base}/v1/statement/q1/2")),
            json!({ "data": [[3], [4]] }),
        ),
        _ => Reply::status(204),
    })
}

#[test]
fn row_limit_truncates_and_cancels_the_remainder_when_asked_to() {
    let server = paged_rows_server();

    let result = client_for(&server)
        .execute(
            "SELECT n FROM t",
            &StatementOptions {
                row_limit: Some(3),
                stop_at_row_limit: true,
                ..StatementOptions::default()
            },
        )
        .unwrap();

    assert_eq!(result.rows.len(), 3);
    assert!(result.truncated);
    let deletes: Vec<_> = server
        .requests()
        .into_iter()
        .filter(|request| request.method == "DELETE")
        .collect();
    assert_eq!(deletes.len(), 1);
    assert_eq!(deletes[0].path, "/v1/statement/q1/2");
}

#[test]
fn row_limit_alone_keeps_polling_and_drops_the_extra_rows() {
    let server =
        StubServer::start(
            |request, base| match (request.method.as_str(), request.path.as_str()) {
                ("POST", _) => page(
                    Some(format!("{base}/v1/statement/q1/1")),
                    json!({ "columns": [{ "name": "n", "type": "bigint" }], "data": [[1], [2]] }),
                ),
                ("GET", "/v1/statement/q1/1") => page(
                    Some(format!("{base}/v1/statement/q1/2")),
                    json!({ "data": [[3], [4]] }),
                ),
                _ => page(None, json!({ "data": [[5]] })),
            },
        );

    let result = client_for(&server)
        .execute(
            "INSERT INTO t SELECT n FROM s",
            &StatementOptions {
                row_limit: Some(3),
                ..StatementOptions::default()
            },
        )
        .unwrap();

    assert_eq!(
        result.rows,
        vec![vec![json!(1)], vec![json!(2)], vec![json!(3)]]
    );
    assert!(result.truncated);
    assert_eq!(server.count("GET"), 2);
    assert_eq!(server.count("DELETE"), 0);
}

#[test]
fn a_page_error_after_the_row_limit_still_fails_the_statement() {
    let server = StubServer::start(|request, base| {
        match (request.method.as_str(), request.path.as_str()) {
            ("POST", _) => page(
                Some(format!("{base}/v1/statement/q1/1")),
                json!({ "columns": [{ "name": "n", "type": "bigint" }], "data": [[1], [2]] }),
            ),
            ("GET", "/v1/statement/q1/1") => page(
                Some(format!("{base}/v1/statement/q1/2")),
                json!({ "data": [[3]] }),
            ),
            _ => page(
                None,
                json!({ "error": { "message": "Division by zero", "errorName": "DIVISION_BY_ZERO" } }),
            ),
        }
    });

    let error = client_for(&server)
        .execute(
            "INSERT INTO t SELECT n FROM s",
            &StatementOptions {
                row_limit: Some(1),
                ..StatementOptions::default()
            },
        )
        .unwrap_err();

    assert!(
        matches!(&error, ProtocolError::Query(failure) if failure.message == "Division by zero")
    );
    assert_eq!(server.count("DELETE"), 0);
}

#[test]
fn exactly_the_row_limit_is_not_truncated() {
    let server = StubServer::start(|_, _| {
        page(
            None,
            json!({ "columns": [{ "name": "n", "type": "bigint" }], "data": [[1], [2]] }),
        )
    });

    let result = client_for(&server)
        .execute(
            "SELECT n FROM t",
            &StatementOptions {
                row_limit: Some(2),
                ..StatementOptions::default()
            },
        )
        .unwrap();

    assert_eq!(result.rows.len(), 2);
    assert!(!result.truncated);
    assert_eq!(server.count("DELETE"), 0);
}

#[test]
fn cancelling_from_another_thread_sends_delete_and_ends_the_poll() {
    let (polling_sender, polling_receiver) = mpsc::channel::<()>();
    let (release_sender, release_receiver) = mpsc::channel::<()>();
    let polling_sender = Mutex::new(polling_sender);
    let release_receiver = Mutex::new(release_receiver);
    let server = Arc::new(StubServer::start(move |request, base| {
        match request.method.as_str() {
            "POST" => page(Some(format!("{base}/v1/statement/q1/1")), json!({})),
            "GET" => {
                polling_sender.lock().unwrap().send(()).unwrap();
                release_receiver
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap();
                page(
                    None,
                    json!({ "error": { "message": "Query was canceled", "errorName": "USER_CANCELED" } }),
                )
            }
            _ => Reply::status(204),
        }
    }));
    let client = Arc::new(client_for(&server));
    let handle = client.cancel_handle();

    let runner = {
        let client = Arc::clone(&client);
        thread::spawn(move || {
            client.execute_tracked(
                "SELECT slow",
                &StatementOptions::default(),
                &QueryHandle::new(),
            )
        })
    };
    polling_receiver
        .recv_timeout(Duration::from_secs(10))
        .unwrap();
    handle.cancel().unwrap();
    release_sender.send(()).unwrap();

    let outcome = runner.join().unwrap();
    assert!(
        matches!(outcome, Err(ProtocolError::Cancelled)),
        "{outcome:?}"
    );
    assert!(handle.is_cancelled());
    let deletes: Vec<Recorded> = server
        .requests()
        .into_iter()
        .filter(|request| request.method == "DELETE")
        .collect();
    assert_eq!(deletes.len(), 1);
    assert_eq!(deletes[0].path, "/v1/statement/q1/1");
}

/// Holds every `GET` of a statement until released, and reports each start.
struct Gate {
    started: mpsc::Receiver<String>,
    release: mpsc::Sender<()>,
}

/// A server whose statements are told apart by their SQL text: `POST` answers
/// with a `nextUri` named after the statement (`/v1/statement/<sql>/1`), and
/// polling a path blocks until the test releases it, then fails as
/// cancelled if that path was deleted meanwhile. Statements named
/// `internal` finish at once.
fn gated_server() -> (Arc<StubServer>, Gate) {
    let (started_sender, started) = mpsc::channel::<String>();
    let (release, release_receiver) = mpsc::channel::<()>();
    let started_sender = Mutex::new(started_sender);
    let release_receiver = Arc::new(Mutex::new(release_receiver));
    let deleted = Mutex::new(Vec::<String>::new());
    let server = Arc::new(StubServer::start(move |request, base| {
        match request.method.as_str() {
            "POST" if request.body == "internal" => page(None, json!({ "data": [[1]] })),
            "POST" => page(
                Some(format!("{base}/v1/statement/{}/1", request.body)),
                json!({}),
            ),
            "GET" => {
                started_sender
                    .lock()
                    .unwrap()
                    .send(request.path.clone())
                    .unwrap();
                let released = release_receiver
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(10));
                if released.is_err() {
                    return Reply::status(500);
                }
                if deleted.lock().unwrap().contains(&request.path) {
                    return page(
                        None,
                        json!({ "error": { "message": "Query was canceled", "errorName": "USER_CANCELED" } }),
                    );
                }
                page(None, json!({ "data": [[1]] }))
            }
            _ => {
                deleted.lock().unwrap().push(request.path.clone());
                Reply::status(204)
            }
        }
    }));
    (server, Gate { started, release })
}

fn deleted_paths(server: &StubServer) -> Vec<String> {
    server
        .requests()
        .into_iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path)
        .collect()
}

fn spawn_tracked(
    client: &Arc<ProtocolClient>,
    sql: &'static str,
    handle: &QueryHandle,
) -> thread::JoinHandle<Result<super::StatementResult, ProtocolError>> {
    let client = Arc::clone(client);
    let handle = handle.clone();
    thread::spawn(move || client.execute_tracked(sql, &StatementOptions::default(), &handle))
}

#[test]
fn an_internal_statement_does_not_reset_a_running_user_statement() {
    let (server, gate) = gated_server();
    let client = Arc::new(client_for(&server));
    let user = QueryHandle::new();

    let runner = spawn_tracked(&client, "user", &user);
    gate.started.recv_timeout(Duration::from_secs(10)).unwrap();

    client
        .execute("internal", &StatementOptions::default())
        .unwrap();
    client.cancel_handle().cancel().unwrap();
    gate.release.send(()).unwrap();

    let outcome = runner.join().unwrap();
    assert!(
        matches!(outcome, Err(ProtocolError::Cancelled)),
        "{outcome:?}"
    );
    assert_eq!(deleted_paths(&server), vec!["/v1/statement/user/1"]);
}

#[test]
fn cancelling_one_statement_leaves_the_other_running() {
    let (server, gate) = gated_server();
    let client = Arc::new(client_for(&server));
    let first = QueryHandle::new();
    let second = QueryHandle::new();

    let first_runner = spawn_tracked(&client, "first", &first);
    gate.started.recv_timeout(Duration::from_secs(10)).unwrap();
    let second_runner = spawn_tracked(&client, "second", &second);
    gate.started.recv_timeout(Duration::from_secs(10)).unwrap();

    assert!(client.cancel_statement(&first).unwrap());
    gate.release.send(()).unwrap();
    gate.release.send(()).unwrap();

    let first_outcome = first_runner.join().unwrap();
    let second_outcome = second_runner.join().unwrap();
    assert!(
        matches!(first_outcome, Err(ProtocolError::Cancelled)),
        "{first_outcome:?}"
    );
    assert_eq!(second_outcome.unwrap().rows.len(), 1);
    assert_eq!(deleted_paths(&server), vec!["/v1/statement/first/1"]);
}

#[test]
fn the_cancel_handle_cancels_every_running_user_statement() {
    let (server, gate) = gated_server();
    let client = Arc::new(client_for(&server));
    let first = QueryHandle::new();
    let second = QueryHandle::new();

    let first_runner = spawn_tracked(&client, "first", &first);
    gate.started.recv_timeout(Duration::from_secs(10)).unwrap();
    let second_runner = spawn_tracked(&client, "second", &second);
    gate.started.recv_timeout(Duration::from_secs(10)).unwrap();

    let handle = client.cancel_handle();
    handle.cancel().unwrap();
    gate.release.send(()).unwrap();
    gate.release.send(()).unwrap();

    for runner in [first_runner, second_runner] {
        let outcome = runner.join().unwrap();
        assert!(
            matches!(outcome, Err(ProtocolError::Cancelled)),
            "{outcome:?}"
        );
    }
    assert!(handle.is_cancelled());
    let mut deleted = deleted_paths(&server);
    deleted.sort();
    assert_eq!(
        deleted,
        vec!["/v1/statement/first/1", "/v1/statement/second/1"]
    );
}

#[test]
fn cancelling_a_finished_statement_reports_that_it_was_not_running() {
    let server = StubServer::start(|_, _| page(None, json!({})));
    let client = client_for(&server);
    let finished = QueryHandle::new();
    client
        .execute_tracked("SELECT 1", &StatementOptions::default(), &finished)
        .unwrap();

    assert!(!client.cancel_statement(&finished).unwrap());
    assert_eq!(server.count("DELETE"), 0);
}

/// A server that holds the first `GET` until released and answers it with a
/// final page of rows, and answers `DELETE` with the next status of
/// `delete_statuses` (the last one repeats).
fn held_poll_server(
    delete_statuses: Vec<u16>,
) -> (Arc<StubServer>, mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (polling_sender, polling_receiver) = mpsc::channel::<()>();
    let (release_sender, release_receiver) = mpsc::channel::<()>();
    let polling_sender = Mutex::new(polling_sender);
    let release_receiver = Mutex::new(release_receiver);
    let deletes = AtomicUsize::new(0);
    let server = Arc::new(StubServer::start(move |request, base| {
        match request.method.as_str() {
            "POST" => page(Some(format!("{base}/v1/statement/q1/1")), json!({})),
            "GET" => {
                polling_sender.lock().unwrap().send(()).unwrap();
                release_receiver
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap();
                page(
                    None,
                    json!({ "columns": [{ "name": "n", "type": "bigint" }], "data": [[1]] }),
                )
            }
            _ => {
                let attempt = deletes.fetch_add(1, Ordering::SeqCst);
                let status = delete_statuses
                    .get(attempt)
                    .or(delete_statuses.last())
                    .copied()
                    .unwrap_or(204);
                Reply::status(status)
            }
        }
    }));
    (server, polling_receiver, release_sender)
}

#[test]
fn a_failed_delete_leaves_the_cancel_retryable() {
    let (server, polling, release) = held_poll_server(vec![503, 204]);
    let client = Arc::new(client_for(&server));
    let statement = QueryHandle::new();
    let runner = spawn_tracked(&client, "SELECT slow", &statement);
    polling.recv_timeout(Duration::from_secs(10)).unwrap();

    let first = client.cancel_statement(&statement);
    let second = client.cancel_statement(&statement);
    release.send(()).unwrap();

    assert!(
        matches!(first, Err(ProtocolError::Http { status: 503, .. })),
        "{first:?}"
    );
    assert!(second.unwrap());
    assert_eq!(
        deleted_paths(&server),
        vec!["/v1/statement/q1/1", "/v1/statement/q1/1"]
    );
    assert!(matches!(
        runner.join().unwrap(),
        Err(ProtocolError::Cancelled)
    ));
}

#[test]
fn a_cancel_that_won_makes_a_final_page_report_cancelled() {
    let (server, polling, release) = held_poll_server(vec![204]);
    let client = Arc::new(client_for(&server));
    let statement = QueryHandle::new();
    let runner = spawn_tracked(&client, "SELECT slow", &statement);
    polling.recv_timeout(Duration::from_secs(10)).unwrap();

    assert!(client.cancel_statement(&statement).unwrap());
    release.send(()).unwrap();

    let outcome = runner.join().unwrap();
    assert!(
        matches!(outcome, Err(ProtocolError::Cancelled)),
        "{outcome:?}"
    );
}

#[test]
fn a_statement_that_finished_first_is_not_reported_cancelled() {
    let (server, polling, release) = held_poll_server(vec![204]);
    let client = Arc::new(client_for(&server));
    let statement = QueryHandle::new();
    let runner = spawn_tracked(&client, "SELECT fast", &statement);
    polling.recv_timeout(Duration::from_secs(10)).unwrap();
    release.send(()).unwrap();

    let rows = runner.join().unwrap().unwrap().rows;

    assert_eq!(rows, vec![vec![json!(1)]]);
    assert!(!client.cancel_statement(&statement).unwrap());
    assert!(deleted_paths(&server).is_empty());
}

#[test]
fn cancelling_during_a_throttling_wait_does_not_resubmit_the_statement() {
    let server = Arc::new(StubServer::start(|_, _| {
        Reply::status(429).with_header("Retry-After", "5")
    }));
    let client = Arc::new(client_for(&server));
    let statement = QueryHandle::new();
    let started = std::time::Instant::now();
    let runner = spawn_tracked(&client, "INSERT INTO t VALUES (1)", &statement);
    while server.count("POST") == 0 {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "no POST arrived"
        );
        thread::sleep(Duration::from_millis(5));
    }

    client.cancel_handle().cancel().unwrap();

    let outcome = runner.join().unwrap();
    assert!(
        matches!(outcome, Err(ProtocolError::Cancelled)),
        "{outcome:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(4));
    assert_eq!(server.count("POST"), 1);
}

#[test]
fn a_cancel_with_nothing_running_does_not_fail_the_next_statement() {
    let server = StubServer::start(|_, _| page(None, json!({ "data": [[1]] })));
    let client = client_for(&server);
    let handle = client.cancel_handle();
    handle.cancel().unwrap();

    let user = QueryHandle::new();
    let tracked = client
        .execute_tracked("SELECT 1", &StatementOptions::default(), &user)
        .unwrap();
    let internal = client
        .execute("SELECT 1", &StatementOptions::default())
        .unwrap();

    assert_eq!(tracked.rows.len(), 1);
    assert_eq!(internal.rows.len(), 1);
}

#[test]
fn response_headers_update_the_session_for_later_statements() {
    let server = StubServer::start(|request, _| {
        if request.body.starts_with("USE") {
            page(None, json!({}))
                .with_header("X-Trino-Set-Catalog", "tpch")
                .with_header("X-Trino-Set-Schema", "tiny")
                .with_header("X-Trino-Set-Session", "query_max_run_time=1m")
                .with_header("X-Trino-Started-Transaction-Id", "tx-1")
        } else {
            page(None, json!({}))
        }
    });
    let client = client_for(&server);

    client
        .execute("USE tpch.tiny", &StatementOptions::default())
        .unwrap();
    client
        .execute("SELECT 1", &StatementOptions::default())
        .unwrap();

    let session = client.session();
    assert_eq!(session.catalog.as_deref(), Some("tpch"));
    assert_eq!(session.schema.as_deref(), Some("tiny"));
    let second = &server.requests()[1];
    assert_eq!(second.header("X-Trino-Catalog"), Some("tpch"));
    assert_eq!(second.header("X-Trino-Schema"), Some("tiny"));
    assert_eq!(
        second.header_all("X-Trino-Session"),
        vec!["query_max_run_time=1m"]
    );
    assert_eq!(second.header("X-Trino-Transaction-Id"), Some("tx-1"));
}

#[test]
fn clear_headers_drop_session_state() {
    let server = StubServer::start(|request, _| match request.body.as_str() {
        "RESET" => page(None, json!({}))
            .with_header("X-Trino-Clear-Session", "query_max_run_time")
            .with_header("X-Trino-Clear-Transaction-Id", "true"),
        "BEGIN" => page(None, json!({}))
            .with_header("X-Trino-Set-Session", "query_max_run_time=1m")
            .with_header("X-Trino-Started-Transaction-Id", "tx-1"),
        _ => page(None, json!({})),
    });
    let client = client_for(&server);

    client
        .execute("BEGIN", &StatementOptions::default())
        .unwrap();
    assert!(
        client
            .session()
            .properties
            .contains_key("query_max_run_time")
    );
    assert_eq!(client.session().transaction_id.as_deref(), Some("tx-1"));
    client
        .execute("RESET", &StatementOptions::default())
        .unwrap();
    client
        .execute("SELECT 1", &StatementOptions::default())
        .unwrap();

    assert!(client.session().properties.is_empty());
    assert_eq!(client.session().transaction_id, None);
    let next = &server.requests()[2];
    assert_eq!(next.header("X-Trino-Transaction-Id"), Some("NONE"));
}

#[test]
fn set_catalog_switches_the_catalog_and_forgets_the_schema() {
    let server = StubServer::start(|_, _| page(None, json!({})));
    let client = client_for(&server);

    client.set_catalog(Some("tpch".to_string()));
    client
        .execute("SELECT 1", &StatementOptions::default())
        .unwrap();

    let post = &server.requests()[0];
    assert_eq!(post.header("X-Trino-Catalog"), Some("tpch"));
    assert!(post.header("X-Trino-Schema").is_none());
}

#[test]
fn selecting_the_current_catalog_keeps_the_schema() {
    let server = StubServer::start(|_, _| page(None, json!({})));
    let client = client_for(&server);

    client.set_catalog(Some("hive".to_string()));
    client
        .execute("SELECT 1", &StatementOptions::default())
        .unwrap();

    let post = &server.requests()[0];
    assert_eq!(post.header("X-Trino-Catalog"), Some("hive"));
    assert_eq!(post.header("X-Trino-Schema"), Some("web"));
}

#[test]
fn a_statement_url_keeps_the_proxy_path_prefix() {
    let server = StubServer::start(|_, _| page(None, json!({})));
    let client = client_with(&format!("{}/trino/", server.base()), None, None);

    client
        .execute("SELECT 1", &StatementOptions::default())
        .unwrap();

    assert_eq!(server.requests()[0].path, "/trino/v1/statement");
}

#[test]
fn rejects_unsafe_endpoints_and_passwords_over_http() {
    for endpoint in [
        "ftp://trino.example.com",
        "https://user:secret@trino.example.com",
        "https://trino.example.com?x=1",
        "not a url",
    ] {
        assert!(super::validate_endpoint(endpoint).is_err(), "{endpoint}");
    }

    let error = ProtocolClient::new(ProtocolSettings {
        flavor: ProtocolFlavor::TRINO,
        endpoint: "http://trino.example.com:8080".to_string(),
        user: "alice".to_string(),
        password: Some(SecretString::from("hunter2".to_string())),
        catalog: None,
        schema: None,
        timeout: Duration::from_secs(5),
        egress: EgressPolicy::desktop(),
    })
    .err()
    .unwrap();
    assert!(matches!(error, ProtocolError::InvalidEndpoint(_)));
    assert!(!error.to_string().contains("hunter2"));
}

#[test]
fn flavor_prefix_drives_the_header_names() {
    const OTHER: ProtocolFlavor = ProtocolFlavor {
        header_prefix: "X-Other-",
        source: "dbflux",
        client_capabilities: None,
    };
    let server = StubServer::start(|_, _| page(None, json!({})));
    let client = ProtocolClient::new(ProtocolSettings {
        flavor: OTHER,
        endpoint: server.base().to_string(),
        user: "alice".to_string(),
        password: None,
        catalog: Some("c".to_string()),
        schema: None,
        timeout: Duration::from_secs(5),
        egress: EgressPolicy::desktop(),
    })
    .unwrap();

    client
        .execute("SELECT 1", &StatementOptions::default())
        .unwrap();

    let post = &server.requests()[0];
    assert_eq!(post.header("X-Other-User"), Some("alice"));
    assert_eq!(post.header("X-Other-Catalog"), Some("c"));
    assert!(post.header("X-Trino-User").is_none());
}

#[test]
fn presto_flavor_sends_presto_headers_and_no_client_capabilities() {
    let server = StubServer::start(|_, _| page(None, json!({})));
    let client = ProtocolClient::new(ProtocolSettings {
        flavor: ProtocolFlavor::PRESTO,
        endpoint: server.base().to_string(),
        user: "alice".to_string(),
        password: None,
        catalog: Some("tpch".to_string()),
        schema: Some("tiny".to_string()),
        timeout: Duration::from_secs(5),
        egress: EgressPolicy::desktop(),
    })
    .unwrap();

    client
        .execute("SELECT 1", &StatementOptions::default())
        .unwrap();

    let post = &server.requests()[0];
    assert_eq!(post.header("X-Presto-User"), Some("alice"));
    assert_eq!(post.header("X-Presto-Source"), Some("dbflux"));
    assert_eq!(post.header("X-Presto-Catalog"), Some("tpch"));
    assert_eq!(post.header("X-Presto-Schema"), Some("tiny"));
    assert_eq!(post.header("X-Presto-Transaction-Id"), Some("NONE"));
    assert!(post.header("X-Presto-Client-Capabilities").is_none());
    assert!(post.header("X-Trino-User").is_none());
}

#[test]
fn presto_flavor_applies_presto_session_headers() {
    let server = StubServer::start(|request, _| match request.body.as_str() {
        "USE tpch.tiny" => stub::Reply::json(json!({ "id": "q1" }))
            .with_header("X-Presto-Set-Catalog", "tpch")
            .with_header("X-Presto-Set-Schema", "tiny")
            .with_header("X-Presto-Set-Session", "query_max_run_time=5m")
            .with_header("X-Presto-Started-Transaction-Id", "tx1"),
        _ => page(None, json!({})),
    });
    let client = ProtocolClient::new(ProtocolSettings {
        flavor: ProtocolFlavor::PRESTO,
        endpoint: server.base().to_string(),
        user: "alice".to_string(),
        password: None,
        catalog: None,
        schema: None,
        timeout: Duration::from_secs(5),
        egress: EgressPolicy::desktop(),
    })
    .unwrap();

    client
        .execute("USE tpch.tiny", &StatementOptions::default())
        .unwrap();
    client
        .execute("SELECT 1", &StatementOptions::default())
        .unwrap();

    let select = &server.requests()[1];
    assert_eq!(select.header("X-Presto-Catalog"), Some("tpch"));
    assert_eq!(select.header("X-Presto-Schema"), Some("tiny"));
    assert_eq!(
        select.header_all("X-Presto-Session"),
        vec!["query_max_run_time=5m"]
    );
    assert_eq!(select.header("X-Presto-Transaction-Id"), Some("tx1"));
}
