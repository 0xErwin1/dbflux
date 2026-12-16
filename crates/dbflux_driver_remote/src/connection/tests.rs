use dbflux_core::{Connection, DbError, QueryRequest, ReadOnlyEnforcement};
use dbflux_ipc::daemon_socket::{OperatorOp, OperatorReply, error_code};

use crate::test_support::replies::{challenge, error, executed, fetched, page, rows};
use crate::test_support::{FakeMachine, connection};
use crate::{CURSOR_UNAVAILABLE_KEY, HARD_CAP_ROWS_KEY, TransportError};

fn failure_text(error: &DbError) -> String {
    format!("{error:?}")
}

#[test]
fn the_schema_is_only_the_databases() {
    let machine = FakeMachine::new(|op| match op {
        OperatorOp::ListDatabases { .. } => Ok(OperatorReply::Databases {
            databases: vec![dbflux_core::DatabaseInfo {
                name: "shop".to_string(),
                is_current: true,
            }],
        }),
        other => panic!("unexpected {other:?}"),
    });
    let (connection, _) = connection(&machine);

    let schema = connection.schema().unwrap();

    let relational = schema.as_relational().unwrap();
    assert_eq!(relational.databases.len(), 1);
    assert!(relational.tables.is_empty());
    assert_eq!(machine.seen().len(), 1);
}

#[test]
fn a_database_and_a_table_are_asked_for_on_the_session() {
    let machine = FakeMachine::new(|op| match op {
        OperatorOp::SchemaForDatabase { .. } => Ok(OperatorReply::DatabaseSchema {
            schema: dbflux_core::DbSchemaInfo {
                name: "shop".to_string(),
                tables: Vec::new(),
                views: Vec::new(),
                custom_types: None,
            },
        }),
        OperatorOp::TableDetails { .. } => Ok(error(error_code::OBJECT_NOT_FOUND, "no such table")),
        other => panic!("unexpected {other:?}"),
    });
    let (connection, _) = connection(&machine);

    assert_eq!(connection.schema_for_database("shop").unwrap().name, "shop");
    let missing = connection.table_details("shop", Some("public"), "orders");

    assert!(matches!(missing, Err(DbError::ObjectNotFound(_))));
    let seen = machine.seen();
    assert!(matches!(
        &seen[0],
        OperatorOp::SchemaForDatabase { session_id, database } if session_id == "session-1" && database == "shop"
    ));
    assert!(matches!(
        &seen[1],
        OperatorOp::TableDetails { schema: Some(schema), table, .. } if schema == "public" && table == "orders"
    ));
}

#[test]
fn a_result_that_fits_one_page_is_returned_as_it_came() {
    let machine = FakeMachine::new(|_| Ok(executed(rows(1, 3), Some(page(3, 0, None)))));
    let (connection, _) = connection(&machine);

    let result = connection
        .execute(&QueryRequest::new("SELECT n FROM t"))
        .unwrap();

    assert_eq!(result.rows.len(), 3);
    assert!(!result.rows_truncated());
    assert_eq!(machine.seen().len(), 1);
}

#[test]
fn every_page_is_fetched_when_the_caller_sets_no_limit() {
    let mut calls = 0;
    let machine = FakeMachine::new(move |op| {
        calls += 1;
        Ok(match (calls, op) {
            (1, OperatorOp::ExecuteStatement { .. }) => {
                executed(rows(0, 500), Some(page(500, 0, Some("c1"))))
            }
            (2, OperatorOp::FetchPage { cursor, .. }) if cursor == "c1" => {
                fetched(rows(500, 500), page(500, 500, Some("c2")))
            }
            (3, OperatorOp::FetchPage { cursor, .. }) if cursor == "c2" => {
                fetched(rows(1000, 20), page(20, 1000, None))
            }
            other => panic!("unexpected {other:?}"),
        })
    });
    let (connection, _) = connection(&machine);

    let result = connection
        .execute(&QueryRequest::new("SELECT n FROM t"))
        .unwrap();

    assert_eq!(result.rows.len(), 1020);
    assert!(!result.rows_truncated());
}

#[test]
fn the_statement_asks_for_a_page_as_big_as_the_limit_allows() {
    let machine = FakeMachine::new(|_| Ok(executed(rows(0, 3), Some(page(3, 0, None)))));
    let (connection, _) = connection(&machine);

    connection
        .execute(&QueryRequest::new("SELECT n FROM t").with_limit(40))
        .unwrap();
    connection
        .execute(&QueryRequest::new("SELECT n FROM t"))
        .unwrap();

    let limits: Vec<_> = machine
        .seen()
        .into_iter()
        .filter_map(|op| match op {
            OperatorOp::ExecuteStatement { request, .. } => Some(request.limit),
            _ => None,
        })
        .collect();
    assert_eq!(limits, vec![Some(40), Some(500)]);
}

#[test]
fn the_limit_stops_the_paging_and_marks_the_result_truncated() {
    let mut calls = 0;
    let machine = FakeMachine::new(move |op| {
        calls += 1;
        Ok(match (calls, op) {
            (1, OperatorOp::ExecuteStatement { .. }) => {
                executed(rows(0, 500), Some(page(500, 0, Some("c1"))))
            }
            (2, OperatorOp::FetchPage { .. }) => {
                fetched(rows(500, 500), page(500, 500, Some("c2")))
            }
            other => panic!("unexpected {other:?}"),
        })
    });
    let (connection, _) = connection(&machine);

    let result = connection
        .execute(&QueryRequest::new("SELECT n FROM t").with_limit(700))
        .unwrap();

    assert_eq!(result.rows.len(), 700);
    assert!(result.rows_truncated());
    assert_eq!(machine.seen().len(), 2);
}

#[test]
fn the_hard_cap_is_reported_with_the_rows_the_machine_kept() {
    let mut capped = page(10, 0, None);
    capped.truncated_at_hard_cap = true;
    capped.rows_retained = 10_000;
    let machine = FakeMachine::new(move |_| Ok(executed(rows(0, 10), Some(capped.clone()))));
    let (connection, _) = connection(&machine);

    let result = connection
        .execute(&QueryRequest::new("SELECT n FROM t"))
        .unwrap();

    assert!(result.rows_truncated());
    assert_eq!(
        result.metadata_extra.unwrap().get(HARD_CAP_ROWS_KEY),
        Some(&serde_json_value(10_000))
    );
}

fn serde_json_value(number: u64) -> serde_json::Value {
    serde_json::Value::from(number)
}

#[test]
fn rows_past_the_first_page_that_the_machine_dropped_are_reported() {
    let mut unavailable = page(500, 0, None);
    unavailable.cursor_unavailable = Some("memory_budget".to_string());
    let machine = FakeMachine::new(move |_| Ok(executed(rows(0, 500), Some(unavailable.clone()))));
    let (connection, _) = connection(&machine);

    let result = connection
        .execute(&QueryRequest::new("SELECT n FROM t"))
        .unwrap();

    assert!(result.rows_truncated());
    assert_eq!(
        result.metadata_extra.unwrap().get(CURSOR_UNAVAILABLE_KEY),
        Some(&serde_json::Value::from("memory_budget"))
    );
}

#[test]
fn a_cursor_that_is_gone_fails_the_statement_with_a_message_that_says_why() {
    let mut calls = 0;
    let machine = FakeMachine::new(move |_| {
        calls += 1;
        Ok(if calls == 1 {
            executed(rows(0, 500), Some(page(500, 0, Some("c1"))))
        } else {
            error(error_code::CURSOR_NOT_FOUND, "gone")
        })
    });
    let (connection, _) = connection(&machine);

    let failure = connection
        .execute(&QueryRequest::new("SELECT n FROM t"))
        .unwrap_err();

    let text = failure_text(&failure);
    assert!(text.contains("no longer available on vps-agents"), "{text}");
    assert!(text.contains("Run the statement again"), "{text}");
}

#[test]
fn server_refusals_read_as_what_they_are() {
    let cases = [
        (
            error_code::SECRETS_LOCKED,
            "secret store on vps-agents is locked",
        ),
        (error_code::READ_ONLY, "the profile is read-only"),
        (
            error_code::ENVIRONMENT_REFUSED,
            "environment does not allow it",
        ),
        (error_code::RATE_LIMITED, "receiving requests too fast"),
        (error_code::RESPONSE_TOO_LARGE, "too large to send"),
        (
            error_code::CONFIRMATION_REQUIRED,
            "needs a confirmation or an approval",
        ),
    ];
    for (code, expected) in cases {
        let machine = FakeMachine::new(move |_| Ok(error(code, "server text")));
        let (connection, _) = connection(&machine);

        let failure = connection
            .execute(&QueryRequest::new("DELETE FROM t"))
            .unwrap_err();

        let text = failure_text(&failure);
        assert!(text.contains(expected), "{code}: {text}");
    }
}

#[test]
fn server_text_cannot_carry_terminal_controls_to_the_screen() {
    let machine = FakeMachine::new(|_| {
        Ok(error(
            error_code::EXECUTION_FAILED,
            "bad\u{1b}[31m \u{202e}text",
        ))
    });
    let (connection, _) = connection(&machine);

    let failure = connection
        .execute(&QueryRequest::new("SELECT 1"))
        .unwrap_err();

    let text = failure.to_string();
    assert!(
        !text.contains('\u{1b}') && !text.contains('\u{202e}'),
        "{text:?}"
    );
}

#[test]
fn a_link_that_is_down_reads_as_not_connected() {
    let machine =
        FakeMachine::new(|_| Err(TransportError::NotConnected("unreachable".to_string())));
    let (connection, _) = connection(&machine);

    let failure = connection.list_databases().unwrap_err();

    assert!(failure_text(&failure).contains("vps-agents is not connected"));
}

#[test]
fn what_a_link_cannot_certify_is_refused_before_anything_is_sent() {
    let machine = FakeMachine::new(|_| panic!("nothing should be sent"));
    let (connection, _) = connection(&machine);

    let mut timed = QueryRequest::new("SELECT 1");
    timed.statement_timeout = Some(std::time::Duration::from_secs(1));
    let enforced = QueryRequest::new("SELECT 1").with_read_only(ReadOnlyEnforcement::Required);

    assert!(matches!(
        connection.execute(&timed),
        Err(DbError::NotSupported(_))
    ));
    assert!(matches!(
        connection.execute(&enforced),
        Err(DbError::NotSupported(_))
    ));
    assert!(machine.seen().is_empty());
}

#[test]
fn cancel_and_close_name_the_session() {
    let machine = FakeMachine::new(|op| {
        Ok(match op {
            OperatorOp::CancelStatement { session_id } => OperatorReply::StatementCancelled {
                session_id: session_id.clone(),
                outcome: "cancelled".to_string(),
            },
            OperatorOp::CloseSession { session_id } => OperatorReply::SessionClosed {
                session_id: session_id.clone(),
            },
            other => panic!("unexpected {other:?}"),
        })
    });
    let (mut connection, _) = connection(&machine);

    let handle = connection.cancel_handle();
    handle.cancel().unwrap();
    connection.close().unwrap();

    assert!(handle.is_cancelled());
    let seen = machine.seen();
    assert!(
        matches!(&seen[0], OperatorOp::CancelStatement { session_id } if session_id == "session-1")
    );
    assert!(
        matches!(&seen[1], OperatorOp::CloseSession { session_id } if session_id == "session-1")
    );
}

#[test]
fn a_challenged_statement_waits_for_the_typed_phrase_and_is_resent_once_with_the_token() {
    let mut calls = 0;
    let machine = FakeMachine::new(move |_| {
        calls += 1;
        Ok(if calls == 1 {
            challenge(error_code::CONFIRMATION_REQUIRED, "token-1", 60_000)
        } else {
            executed(rows(0, 1), None)
        })
    });
    let (connection, state) = connection(&machine);
    let statement = "DELETE FROM orders";

    assert!(connection.execute(&QueryRequest::new(statement)).is_err());
    let pending = state.pending_challenge().unwrap();
    assert_eq!(pending.phrase, "shop-eu");
    assert_eq!(pending.statement, statement);
    assert_eq!(
        pending.reasons,
        vec!["dangerous:delete_no_where".to_string()]
    );

    assert_eq!(
        state.confirm("shop").unwrap_err(),
        crate::ConfirmError::WrongPhrase
    );
    assert!(state.pending_challenge().is_some());
    assert_eq!(state.confirm("shop-eu").unwrap(), statement);
    connection.execute(&QueryRequest::new(statement)).unwrap();

    let sent: Vec<_> = machine
        .seen()
        .into_iter()
        .filter_map(|op| match op {
            OperatorOp::ExecuteStatement { confirmation, .. } => Some(confirmation),
            _ => None,
        })
        .collect();
    assert_eq!(sent[0], None);
    let confirmation = sent[1].clone().unwrap();
    assert_eq!(
        (confirmation.token.as_str(), confirmation.phrase.as_str()),
        ("token-1", "shop-eu")
    );
    assert!(state.pending_challenge().is_none());
}

#[test]
fn the_answer_is_not_sent_with_a_different_statement_and_is_used_up() {
    let machine = FakeMachine::new(|_| Ok(executed(rows(0, 1), None)));
    let (connection, state) = connection(&machine);
    state.record_challenge(
        "DELETE FROM orders",
        dbflux_ipc::daemon_socket::ConfirmationChallenge {
            token: "t".to_string(),
            phrase: "shop-eu".to_string(),
            reasons: Vec::new(),
            expires_in_ms: 60_000,
        },
    );
    state.confirm("shop-eu").unwrap();

    connection.execute(&QueryRequest::new("SELECT 1")).unwrap();
    connection
        .execute(&QueryRequest::new("DELETE FROM orders"))
        .unwrap();

    let sent: Vec<_> = machine
        .seen()
        .into_iter()
        .filter_map(|op| match op {
            OperatorOp::ExecuteStatement { confirmation, .. } => Some(confirmation),
            _ => None,
        })
        .collect();
    assert_eq!(sent, vec![None, None]);
}

#[test]
fn a_refused_confirmation_brings_a_fresh_challenge_or_ends_the_attempt() {
    let mut calls = 0;
    let machine = FakeMachine::new(move |_| {
        calls += 1;
        Ok(match calls {
            1 => challenge(error_code::CONFIRMATION_REQUIRED, "token-1", 60_000),
            2 => challenge(error_code::CONFIRMATION_REFUSED, "token-2", 60_000),
            _ => error(error_code::CONFIRMATION_REFUSED, "refused for good"),
        })
    });
    let (connection, state) = connection(&machine);
    let statement = "DELETE FROM orders";

    let _ = connection.execute(&QueryRequest::new(statement));
    state.confirm("shop-eu").unwrap();
    let refused = connection
        .execute(&QueryRequest::new(statement))
        .unwrap_err();
    assert!(failure_text(&refused).contains("refused the confirmation"));
    assert!(
        state.pending_challenge().is_some(),
        "a fresh challenge is waiting"
    );

    state.confirm("shop-eu").unwrap();
    let _ = connection.execute(&QueryRequest::new(statement));
    assert!(
        state.pending_challenge().is_none(),
        "a final refusal leaves nothing to answer"
    );
}

#[test]
fn an_expired_challenge_cannot_be_answered() {
    let machine = FakeMachine::new(|_| Ok(challenge(error_code::CONFIRMATION_REQUIRED, "t", 0)));
    let (connection, state) = connection(&machine);

    let _ = connection.execute(&QueryRequest::new("DELETE FROM orders"));

    assert_eq!(
        state.confirm("shop-eu").unwrap_err(),
        crate::ConfirmError::Expired
    );
    assert!(state.pending_challenge().is_none());
}

#[test]
fn the_connection_does_not_flag_statements_the_machine_will_judge() {
    let machine = FakeMachine::new(|_| panic!("no request"));
    let (connection, _) = connection(&machine);

    assert!(
        connection
            .language_service()
            .detect_dangerous("DROP TABLE orders")
            .is_none()
    );
}

#[test]
fn two_statements_of_one_connection_never_interleave_their_pages() {
    use std::sync::{Arc, Mutex};

    use dbflux_core::DbKind;

    use crate::session::SessionState;
    use crate::transport::RemoteTransport;

    /// A machine that serves requests from several threads at once, so only
    /// the connection itself can keep a statement and its pages together.
    struct ConcurrentMachine(Mutex<Vec<&'static str>>);

    impl ConcurrentMachine {
        fn note(&self, step: &'static str) {
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(step);
        }
    }

    impl RemoteTransport for ConcurrentMachine {
        fn request(&self, op: OperatorOp) -> Result<OperatorReply, TransportError> {
            Ok(match op {
                OperatorOp::ExecuteStatement { .. } => {
                    self.note("execute");
                    std::thread::sleep(std::time::Duration::from_millis(30));
                    executed(rows(0, 500), Some(page(500, 0, Some("c"))))
                }
                OperatorOp::FetchPage { .. } => {
                    self.note("fetch");
                    fetched(rows(500, 1), page(1, 500, None))
                }
                other => panic!("unexpected {other:?}"),
            })
        }
    }

    let machine = Arc::new(ConcurrentMachine(Mutex::new(Vec::new())));
    let connection = crate::RemoteConnection::new(
        machine.clone(),
        "vps-agents".to_string(),
        "session-1".to_string(),
        DbKind::Postgres,
        crate::test_support::metadata(),
        Arc::new(SessionState::default()),
    );

    std::thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                connection
                    .execute(&QueryRequest::new("SELECT n FROM t"))
                    .unwrap()
            });
        }
    });

    let steps = machine
        .0
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    assert_eq!(steps, ["execute", "fetch", "execute", "fetch"]);
}
