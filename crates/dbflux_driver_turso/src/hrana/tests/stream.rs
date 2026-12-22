use dbflux_core::secrecy::SecretString;
use dbflux_egress_http::EgressPolicy;
use dbflux_egress_http::testing::TlsHop;
use serde_json::{Value as Json, json};

use crate::hrana::testing::{Reply, answer, body_of, done, failed, header_of, hop, skipped};
use crate::hrana::{Column, Database, Error, Statement, StatementResult, Stream, Value};

fn open(hop: &TlsHop, token: Option<&str>) -> Stream {
    Database::new(
        &format!("libsql://{}", crate::hrana::testing::HOST),
        token.map(SecretString::from),
        &EgressPolicy::through(hop.dialer.clone()),
    )
    .expect("a database")
    .connect()
}

fn sql(text: &str) -> Statement {
    Statement::new(text, Vec::new())
}

#[test]
fn a_batch_is_one_pipeline_with_each_statement_gated_on_the_one_before() {
    let hop = hop(vec![answer(None, &[done(0), done(0), done(0)], true)]);
    let stream = open(&hop, Some("s3cr3t"));

    stream
        .batch(vec![
            Statement::new(
                "INSERT INTO t VALUES (?, ?, ?, ?, ?)",
                vec![
                    Value::Null,
                    Value::Integer(i64::MIN),
                    Value::Real(0.25),
                    Value::Text("x".into()),
                    Value::Blob(vec![1, 2]),
                ],
            ),
            sql("UPDATE t SET a = 1"),
            sql("DELETE FROM t"),
        ])
        .expect("the batch runs");

    let requests = hop.requests();
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/v3/pipeline");
    assert_eq!(request.host.as_deref(), Some(crate::hrana::testing::HOST));
    assert_eq!(header_of(request, "content-type"), Some("application/json"));
    assert_eq!(header_of(request, "authorization"), Some("Bearer s3cr3t"));
    assert_eq!(
        body_of(request),
        json!({
            "baton": null,
            "requests": [
                {"type": "batch", "batch": {"steps": [
                    {"stmt": {
                        "sql": "INSERT INTO t VALUES (?, ?, ?, ?, ?)",
                        "args": [
                            {"type": "null"},
                            {"type": "integer", "value": "-9223372036854775808"},
                            {"type": "float", "value": 0.25},
                            {"type": "text", "value": "x"},
                            {"type": "blob", "base64": "AQI="},
                        ],
                        "named_args": [],
                        "want_rows": true,
                    }},
                    {"condition": {"type": "ok", "step": 0}, "stmt": {
                        "sql": "UPDATE t SET a = 1", "args": [], "named_args": [],
                        "want_rows": true}},
                    {"condition": {"type": "ok", "step": 1}, "stmt": {
                        "sql": "DELETE FROM t", "args": [], "named_args": [],
                        "want_rows": true}},
                ]}},
                {"type": "get_autocommit"},
            ],
        })
    );
}

#[test]
fn a_request_without_a_token_carries_no_authorization() {
    let hop = hop(vec![answer(None, &[done(0)], true)]);

    open(&hop, None).batch(vec![sql("SELECT 1")]).unwrap();

    assert_eq!(header_of(&hop.requests()[0], "authorization"), None);
}

#[test]
fn an_empty_batch_sends_nothing() {
    let hop = hop(Vec::new());

    let results = open(&hop, None).batch(Vec::new()).unwrap();

    assert!(results.is_empty());
    assert!(hop.requests().is_empty());
    assert!(hop.dialed().is_empty());
}

#[test]
fn results_carry_columns_rows_and_the_counts_of_each_statement() {
    let select = json!({"ok": {
        "cols": [
            {"name": "id", "decltype": "INTEGER"},
            {"name": "payload", "decltype": null},
            {"name": null, "decltype": "TEXT"},
        ],
        "rows": [
            [{"type": "integer", "value": "7"}, {"type": "blob", "base64": "3q2+7w"}, {"type": "null"}],
            [{"type": "integer", "value": "8"}, {"type": "float", "value": 2.5}, {"type": "text", "value": "t"}],
        ],
        "affected_row_count": 2,
        "last_insert_rowid": "41",
    }});
    let insert = json!({"ok": {
        "cols": [], "rows": [], "affected_row_count": 3, "last_insert_rowid": "9223372036854775807",
    }});
    let hop = hop(vec![answer(None, &[select, insert, done(0)], true)]);

    let results = open(&hop, None)
        .batch(vec![sql("SELECT"), sql("INSERT"), sql("CREATE")])
        .unwrap();

    assert_eq!(
        results,
        vec![
            StatementResult {
                columns: vec![
                    Column {
                        name: "id".into(),
                        decl_type: Some("INTEGER".into())
                    },
                    Column {
                        name: "payload".into(),
                        decl_type: None
                    },
                    Column {
                        name: String::new(),
                        decl_type: Some("TEXT".into())
                    },
                ],
                rows: vec![
                    vec![
                        Value::Integer(7),
                        Value::Blob(vec![0xde, 0xad, 0xbe, 0xef]),
                        Value::Null
                    ],
                    vec![Value::Integer(8), Value::Real(2.5), Value::Text("t".into())],
                ],
                // A statement that returns columns reports no changed rows.
                rows_affected: 0,
                last_insert_rowid: Some(41),
            },
            StatementResult {
                columns: Vec::new(),
                rows: Vec::new(),
                rows_affected: 3,
                last_insert_rowid: Some(i64::MAX),
            },
            StatementResult {
                columns: Vec::new(),
                rows: Vec::new(),
                rows_affected: 0,
                last_insert_rowid: None,
            },
        ]
    );
}

#[test]
fn the_baton_of_each_answer_is_sent_with_the_next_request() {
    let hop = hop(vec![
        answer(Some("baton-1"), &[done(0)], true),
        answer(Some("baton-2"), &[done(0)], true),
        answer(None, &[done(0)], true),
        answer(None, &[done(0)], true),
    ]);
    let stream = open(&hop, None);

    for _ in 0..4 {
        stream.batch(vec![sql("SELECT 1")]).unwrap();
    }

    let batons: Vec<Json> = hop
        .requests()
        .iter()
        .map(|request| body_of(request)["baton"].clone())
        .collect();
    assert_eq!(
        batons,
        vec![Json::Null, json!("baton-1"), json!("baton-2"), Json::Null],
        "a stream the server ended (no baton) starts over"
    );
}

#[test]
fn two_streams_never_share_a_baton() {
    let hop = hop(vec![
        answer(Some("first"), &[done(0)], true),
        answer(Some("second"), &[done(0)], true),
    ]);
    let database = Database::new(
        &format!("libsql://{}", crate::hrana::testing::HOST),
        None,
        &EgressPolicy::through(hop.dialer.clone()),
    )
    .unwrap();
    let (one, two) = (database.connect(), database.connect());

    one.batch(vec![sql("SELECT 1")]).unwrap();
    two.batch(vec![sql("SELECT 1")]).unwrap();

    let batons: Vec<Json> = hop
        .requests()
        .iter()
        .map(|request| body_of(request)["baton"].clone())
        .collect();
    assert_eq!(batons, vec![Json::Null, Json::Null]);
}

#[test]
fn the_autocommit_flag_follows_what_the_server_reports() {
    let hop = hop(vec![
        answer(Some("tx"), &[done(0)], false),
        answer(Some("tx"), &[done(0)], true),
    ]);
    let stream = open(&hop, None);
    assert!(stream.is_autocommit(), "a stream nothing was sent on");

    stream.batch(vec![sql("BEGIN")]).unwrap();
    assert!(!stream.is_autocommit());

    stream.batch(vec![sql("COMMIT")]).unwrap();
    assert!(stream.is_autocommit());
}

#[test]
fn a_base_url_in_an_answer_redirects_the_stream_that_follows() {
    let first = Reply::json(&json!({
        "baton": "b",
        "base_url": "libsql://node2.example.test/",
        "results": [
            {"type": "ok", "response": {"type": "batch", "result": {
                "step_results": [done(0)["ok"].clone()], "step_errors": [null]}}},
            {"type": "ok", "response": {"type": "get_autocommit", "is_autocommit": true}},
        ],
    }));
    let hop = hop(vec![first, answer(Some("b"), &[done(0)], true)]);
    let stream = open(&hop, Some("token"));

    stream.batch(vec![sql("SELECT 1")]).unwrap();
    stream.batch(vec![sql("SELECT 1")]).unwrap();

    assert_eq!(
        hop.dialed(),
        vec![
            (crate::hrana::testing::HOST.to_string(), 443),
            ("node2.example.test".to_string(), 443)
        ]
    );
    let requests = hop.requests();
    assert_eq!(requests[1].host.as_deref(), Some("node2.example.test"));
    assert_eq!(body_of(&requests[1])["baton"], json!("b"));
}

#[test]
fn the_first_failing_statement_stops_the_batch_and_names_its_index() {
    let hop = hop(vec![answer(
        None,
        &[
            done(1),
            failed("SQLITE_CONSTRAINT_UNIQUE", "UNIQUE constraint failed: t.id"),
            skipped(),
        ],
        true,
    )]);

    let error = open(&hop, None)
        .batch(vec![sql("a"), sql("b"), sql("c")])
        .unwrap_err();

    assert_eq!(
        error,
        Error::BatchStatementFailed {
            index: 1,
            error: Box::new(Error::Constraint("UNIQUE constraint failed: t.id".into())),
        }
    );
}

#[test]
fn server_error_codes_are_sorted_by_their_prefix() {
    let cases = [
        ("SQLITE_CONSTRAINT_PRIMARYKEY", "Constraint"),
        ("SQLITE_BUSY_SNAPSHOT", "BusySnapshot"),
        ("SQLITE_BUSY_RECOVERY", "Busy"),
        ("SQLITE_BUSY", "Busy"),
        ("SQLITE_INTERRUPT", "Interrupt"),
        ("SQLITE_MISUSE", "Misuse"),
        ("SQLITE_READONLY_DBMOVED", "Readonly"),
        ("SQLITE_FULL", "DatabaseFull"),
        ("SQLITE_NOTADB", "NotAdb"),
        ("SQLITE_CORRUPT_VTAB", "Corrupt"),
        ("SQLITE_ERROR", "Sql"),
    ];
    for (code, expected) in cases {
        let hop = hop(vec![answer(None, &[failed(code, "m")], true)]);
        let error = open(&hop, None).batch(vec![sql("x")]).unwrap_err();
        let Error::BatchStatementFailed { error, .. } = error else {
            panic!("{code}: {error:?}");
        };
        let name = format!("{error:?}");
        assert!(name.starts_with(expected), "{code}: {name}");
    }
}

#[test]
fn an_error_without_a_code_is_a_plain_sql_error() {
    let hop = hop(vec![answer(
        None,
        &[json!({"error": {"message": "near \"SELEC\": syntax error"}})],
        true,
    )]);

    let error = open(&hop, None).batch(vec![sql("SELEC")]).unwrap_err();

    assert_eq!(
        error,
        Error::BatchStatementFailed {
            index: 0,
            error: Box::new(Error::Sql("near \"SELEC\": syntax error".into())),
        }
    );
}

#[test]
fn a_failure_of_the_whole_request_is_not_tied_to_a_statement() {
    let hop = hop(vec![Reply::json(&json!({
        "baton": null,
        "results": [
            {"type": "error", "error": {"message": "stream expired", "code": "STREAM_EXPIRED"}},
            {"type": "ok", "response": {"type": "get_autocommit", "is_autocommit": true}},
        ],
    }))]);

    let error = open(&hop, None).batch(vec![sql("x")]).unwrap_err();

    assert_eq!(error, Error::Sql("stream expired".into()));
}

#[test]
fn a_status_other_than_success_ends_the_stream_and_names_the_server_message() {
    let hop = hop(vec![
        answer(Some("live"), &[done(0)], false),
        Reply::status(401, r#"{"error":"Unauthorized: invalid token"}"#),
        answer(None, &[done(0)], true),
    ]);
    let stream = open(&hop, Some("bad"));
    stream.batch(vec![sql("BEGIN")]).unwrap();
    assert!(!stream.is_autocommit());

    let error = stream.batch(vec![sql("SELECT 1")]).unwrap_err();

    assert_eq!(
        error,
        Error::Status {
            status: 401,
            message: "Unauthorized: invalid token".into(),
        }
    );
    assert_eq!(
        error.to_string(),
        "HTTP status 401 Unauthorized: Unauthorized: invalid token"
    );
    assert!(stream.is_autocommit(), "the server rolled the stream back");
    stream.batch(vec![sql("SELECT 1")]).unwrap();
    assert_eq!(
        body_of(&hop.requests()[2])["baton"],
        Json::Null,
        "the next request opens a new stream"
    );
}

#[test]
fn a_status_with_no_json_body_has_no_message() {
    let hop = hop(vec![Reply::status(503, "<html>down</html>")]);

    let error = open(&hop, None).batch(vec![sql("x")]).unwrap_err();

    assert_eq!(
        error,
        Error::Status {
            status: 503,
            message: String::new()
        }
    );
    assert_eq!(error.to_string(), "HTTP status 503 Service Unavailable");
}

#[test]
fn an_answer_that_is_not_a_pipeline_response_ends_the_stream() {
    let hop = hop(vec![
        answer(Some("live"), &[done(0)], true),
        Reply::status(200, "not json"),
        answer(None, &[done(0)], true),
    ]);
    let stream = open(&hop, None);
    stream.batch(vec![sql("a")]).unwrap();

    let error = stream.batch(vec![sql("b")]).unwrap_err();
    assert!(matches!(&error, Error::Http(text) if text.contains("invalid pipeline response")));
    stream.batch(vec![sql("c")]).unwrap();

    assert_eq!(body_of(&hop.requests()[2])["baton"], Json::Null);
}

#[test]
fn an_answer_that_does_not_match_the_request_is_refused() {
    let wrong_count = Reply::json(&json!({"baton": null, "results": []}));
    let wrong_steps = answer(None, &[done(0)], true);
    let both = Reply::json(&json!({
        "baton": null,
        "results": [
            {"type": "ok", "response": {"type": "batch", "result": {
                "step_results": [done(0)["ok"].clone()],
                "step_errors": [{"message": "m"}]}}},
            {"type": "ok", "response": {"type": "get_autocommit", "is_autocommit": true}},
        ],
    }));
    let missing = answer(None, &[json!({})], true);
    let hop = hop(vec![wrong_count, wrong_steps, both, missing]);
    let stream = open(&hop, None);

    let count = stream.batch(vec![sql("a")]).unwrap_err().to_string();
    let steps = stream
        .batch(vec![sql("a"), sql("b")])
        .unwrap_err()
        .to_string();
    let both = stream.batch(vec![sql("a")]).unwrap_err().to_string();
    let missing = stream.batch(vec![sql("a")]).unwrap_err().to_string();

    assert!(count.contains("0 results for 2 requests"), "{count}");
    assert!(
        steps.contains("1 results and 1 errors for 2 steps"),
        "{steps}"
    );
    assert!(both.contains("both a result and an error"), "{both}");
    assert!(
        missing.contains("missing the result for statement 0"),
        "{missing}"
    );
}

#[test]
fn a_value_that_cannot_be_sent_fails_its_statement_before_anything_is_sent() {
    let hop = hop(Vec::new());

    let error = open(&hop, None)
        .batch(vec![
            sql("ok"),
            Statement::new("bad", vec![Value::Real(f64::INFINITY)]),
        ])
        .unwrap_err();

    assert!(
        matches!(&error, Error::BatchStatementFailed { index: 1, .. }),
        "{error:?}"
    );
    assert!(hop.requests().is_empty());
}

#[test]
fn closing_sends_close_with_the_baton_and_forgets_it() {
    let hop = hop(vec![
        answer(Some("tx"), &[done(0)], false),
        Reply::json(&json!({"baton": null, "results": [
            {"type": "ok", "response": {"type": "close"}}]})),
        answer(None, &[done(0)], true),
    ]);
    let stream = open(&hop, Some("t"));
    stream.batch(vec![sql("BEGIN")]).unwrap();

    stream.close();

    let requests = hop.requests();
    assert_eq!(
        body_of(&requests[1]),
        json!({"baton": "tx", "requests": [{"type": "close"}]})
    );
    assert_eq!(header_of(&requests[1], "authorization"), Some("Bearer t"));
    assert!(stream.is_autocommit());
    stream.batch(vec![sql("SELECT 1")]).unwrap();
    assert_eq!(body_of(&hop.requests()[2])["baton"], Json::Null);
}

#[test]
fn closing_a_stream_the_server_never_saw_sends_nothing() {
    let hop = hop(Vec::new());
    let stream = open(&hop, None);

    stream.close();
    stream.close();

    assert!(hop.requests().is_empty());
    assert!(hop.dialed().is_empty());
}

#[test]
fn a_close_that_fails_is_not_an_error_and_still_forgets_the_stream() {
    let hop = hop(vec![
        answer(Some("tx"), &[done(0)], false),
        Reply::status(500, ""),
        answer(None, &[done(0)], true),
    ]);
    let stream = open(&hop, None);
    stream.batch(vec![sql("BEGIN")]).unwrap();

    stream.close();

    assert!(stream.is_autocommit());
    stream.batch(vec![sql("SELECT 1")]).unwrap();
    assert_eq!(body_of(&hop.requests()[2])["baton"], Json::Null);
}
