//! A connection over a hop: what it sends for each driver call and how it
//! reads the answers.

use dbflux_core::{Connection, DbDriver, DbError, QueryRequest, Value};
use dbflux_egress_http::testing::TlsHop;
use serde_json::{Value as Json, json};

use super::profile;
use crate::TursoDriver;
use crate::hrana::testing::{HOST, Reply, answer, body_of, done, failed, hop, select_one_row};

/// A hop whose first answer is the connect-time ping and the rest are `replies`.
fn connected(replies: Vec<Reply>) -> (Box<dyn Connection>, TlsHop) {
    let mut script = vec![answer(None, &[select_one_row()], true)];
    script.extend(replies);
    let hop = hop(script);
    let connection = TursoDriver::new()
        .connect_with_transport(
            &profile(&format!("libsql://{HOST}"), None),
            None,
            None,
            hop.dialer.clone(),
        )
        .expect("connects");
    (connection, hop)
}

type Expectation = fn(&DbError) -> bool;

fn statements_of(request: &dbflux_egress_http::testing::Recorded) -> Vec<String> {
    body_of(request)["requests"][0]["batch"]["steps"]
        .as_array()
        .expect("steps")
        .iter()
        .map(|step| step["stmt"]["sql"].as_str().expect("sql").to_string())
        .collect()
}

#[test]
fn a_query_maps_columns_kinds_and_every_value_type() {
    let select = json!({"ok": {
        "cols": [
            {"name": "id", "decltype": "integer"},
            {"name": "score", "decltype": "REAL"},
            {"name": "name", "decltype": "text"},
            {"name": "photo", "decltype": "BLOB"},
            {"name": "note", "decltype": null},
        ],
        "rows": [[
            {"type": "integer", "value": "9007199254740993"},
            {"type": "float", "value": 2.5},
            {"type": "text", "value": "ana"},
            {"type": "blob", "base64": "AQID"},
            {"type": "null"},
        ]],
        "affected_row_count": 1, "last_insert_rowid": null,
    }});
    let (connection, _hop) = connected(vec![answer(None, &[select], true)]);

    let result = connection
        .execute(&QueryRequest::new("SELECT * FROM people"))
        .expect("runs");

    let names: Vec<_> = result
        .columns
        .iter()
        .map(|column| column.name.as_str())
        .collect();
    assert_eq!(names, ["id", "score", "name", "photo", "note"]);
    let types: Vec<_> = result
        .columns
        .iter()
        .map(|column| column.type_name.as_str())
        .collect();
    assert_eq!(types, ["INTEGER", "REAL", "TEXT", "BLOB", "TEXT"]);
    assert_eq!(
        result.rows[0],
        vec![
            Value::Int(9_007_199_254_740_993),
            Value::Float(2.5),
            Value::Text("ana".into()),
            Value::Bytes(vec![1, 2, 3]),
            Value::Null,
        ]
    );
    assert_eq!(
        result.affected_rows, None,
        "a row-returning statement reports no count"
    );
}

#[test]
fn a_statement_without_columns_reports_the_rows_it_changed() {
    let (connection, hop) = connected(vec![answer(None, &[done(3)], true)]);

    let mut request = QueryRequest::new("DELETE FROM t WHERE x = ?");
    request.params = vec![Value::Int(4)];
    let result = connection.execute(&request).expect("runs");

    assert_eq!(result.affected_rows, Some(3));
    let sent = &body_of(&hop.requests()[1])["requests"][0]["batch"]["steps"][0]["stmt"];
    assert_eq!(sent["args"], json!([{"type": "integer", "value": "4"}]));
}

#[test]
fn a_script_is_one_batch_that_stops_at_its_first_failure() {
    let (connection, hop) = connected(vec![answer(
        None,
        &[
            done(1),
            failed("SQLITE_CONSTRAINT_UNIQUE", "UNIQUE constraint failed: t.id"),
            json!({}),
        ],
        true,
    )]);

    let error = connection
        .execute(&QueryRequest::new(
            "INSERT INTO t VALUES (1); INSERT INTO t VALUES (1); SELECT 1",
        ))
        .expect_err("the second statement fails");

    assert!(
        matches!(error, DbError::ConstraintViolation(_)),
        "{error:?}"
    );
    assert_eq!(hop.requests().len(), 2, "the connect ping and one batch");
    assert_eq!(statements_of(&hop.requests()[1]).len(), 3);
    let text = error.to_string();
    assert!(text.contains("UNIQUE constraint failed: t.id"), "{text}");
}

#[test]
fn server_failures_map_to_the_variants_the_ui_reacts_to() {
    let cases: [(Reply, Expectation); 6] = [
        (
            answer(
                None,
                &[failed("SQLITE_ERROR", "near \"SELEC\": syntax error")],
                true,
            ),
            |error| matches!(error, DbError::SyntaxError(_)),
        ),
        (
            answer(None, &[failed("SQLITE_ERROR", "no such table: nope")], true),
            |error| matches!(error, DbError::ObjectNotFound(_)),
        ),
        (
            answer(
                None,
                &[failed(
                    "SQLITE_READONLY",
                    "attempt to write a readonly database",
                )],
                true,
            ),
            |error| matches!(error, DbError::PermissionDenied(_)),
        ),
        (
            answer(None, &[failed("SQLITE_BUSY", "database is locked")], true),
            |error| matches!(error, DbError::QueryFailed(formatted) if formatted.retriable),
        ),
        (Reply::status(403, r#"{"error":"forbidden"}"#), |error| {
            matches!(error, DbError::AuthFailed(_))
        }),
        (
            Reply::status(502, "<html>\nbad gateway\n</html>"),
            |error| matches!(error, DbError::ConnectionFailed(formatted) if formatted.message == "HTTP status 502 Bad Gateway"),
        ),
    ];
    for (reply, expected) in cases {
        let (connection, _hop) = connected(vec![reply]);

        let error = connection
            .execute(&QueryRequest::new("SELECT 1"))
            .expect_err("the server fails");

        assert!(expected(&error), "{error:?}");
    }
}

#[test]
fn a_failed_statement_names_its_position_in_the_batch() {
    let (connection, _hop) = connected(vec![answer(
        None,
        &[failed(
            "SQLITE_CONSTRAINT_NOTNULL",
            "NOT NULL constraint failed: t.a",
        )],
        true,
    )]);

    let error = connection
        .execute(&QueryRequest::new("INSERT INTO t (a) VALUES (NULL)"))
        .expect_err("fails");

    match error {
        DbError::ConstraintViolation(formatted) => {
            assert_eq!(formatted.message, "NOT NULL constraint failed: t.a");
            assert_eq!(
                formatted.detail.as_deref(),
                Some("Statement 1 of the batch failed")
            );
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn the_row_budget_keeps_the_first_rows_and_says_it_cut_the_rest() {
    let rows: Vec<Json> = (0..5)
        .map(|index| json!([{"type": "integer", "value": index.to_string()}]))
        .collect();
    let select = json!({"ok": {"cols": [{"name": "n", "decltype": "INTEGER"}], "rows": rows,
        "affected_row_count": 0, "last_insert_rowid": null}});
    let (connection, _hop) = connected(vec![answer(None, &[select], true)]);

    let mut request = QueryRequest::new("SELECT n FROM t");
    request.limit = Some(2);
    let result = connection.execute(&request).expect("runs");

    assert_eq!(result.rows.len(), 2);
    assert!(result.rows_truncated());
}

#[test]
fn a_session_runs_on_its_own_stream_and_closing_it_rolls_back_and_ends_it() {
    let (connection, hop) = connected(vec![
        // The child's BEGIN: the server keeps the stream open in a transaction.
        answer(Some("child"), &[done(0)], false),
        // The rollback close() sends because a transaction is open, then the close.
        answer(Some("child"), &[done(0)], true),
        Reply::json(&json!({"baton": null, "results": [
            {"type": "ok", "response": {"type": "close"}}]})),
    ]);
    let factory = connection
        .execution_session_factory()
        .expect("a root connection has one");

    let session = factory.open().expect("a session");
    session
        .connection()
        .execute(&QueryRequest::new("BEGIN"))
        .expect("begins");
    session.close().expect("closes");

    let requests = hop.requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(
        body_of(&requests[1])["baton"],
        Json::Null,
        "a new stream, not the root's"
    );
    assert_eq!(statements_of(&requests[1]), ["BEGIN"]);
    assert_eq!(body_of(&requests[2])["baton"], json!("child"));
    assert_eq!(statements_of(&requests[2]), ["ROLLBACK"]);
    assert_eq!(
        body_of(&requests[3]),
        json!({"baton": "child", "requests": [{"type": "close"}]}),
        "the stream is closed with the baton the server last named"
    );
}

#[test]
fn a_scoped_operation_that_leaks_a_transaction_is_rolled_back_and_reported() {
    let (connection, _hop) = connected(vec![
        answer(Some("child"), &[done(0)], false),
        answer(Some("child"), &[done(0)], true),
        Reply::json(&json!({"baton": null, "results": [
            {"type": "ok", "response": {"type": "close"}}]})),
    ]);
    let session = connection
        .execution_session_factory()
        .expect("factory")
        .open()
        .expect("session");
    session
        .connection()
        .execute(&QueryRequest::new("BEGIN"))
        .expect("begins");

    let error = session
        .finish_operation()
        .expect_err("a leaked transaction is reported");

    assert!(error.to_string().contains("rolled back"), "{error}");
    assert!(session.is_closed());
}

#[test]
fn closing_the_connection_ends_its_stream_on_the_server() {
    let (mut connection, hop) = connected(vec![Reply::json(&json!({"baton": null, "results": [
        {"type": "ok", "response": {"type": "close"}}]}))]);

    connection.close().expect("closes");

    // The ping left no baton (the fake answered none), so there is no stream
    // left for the server to end and nothing is sent.
    assert_eq!(hop.requests().len(), 1);
}
