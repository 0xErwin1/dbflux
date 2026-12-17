//! The tunnel through a connection built the way the app builds one.

use std::sync::Arc;

use dbflux_core::{
    ConnectionProfile, DbDriver, DbError, KeySetRequest, QueryRequest, RowIdentity, RowPatch, Value,
};
use dbflux_ipc::daemon_socket::{
    OperatorOp, OperatorReply, StatementConfirmation, TruncatedBy, error_code,
};
use dbflux_ipc::driver_protocol::{DriverRequestBody, DriverResponseBody};

use super::{CURSOR_UNAVAILABLE_KEY, HARD_CAP_CAUSE_KEY, HARD_CAP_ROWS_KEY, MACHINE_KEY};
use crate::test_support::replies::{challenge, driver_response, error, executed, page, rows};
use crate::test_support::{FakeMachine, FakePrompter, driver, remote_profile};

fn connect(
    machine: &Arc<FakeMachine>,
    prompter: Option<Arc<FakePrompter>>,
) -> Box<dyn dbflux_core::Connection> {
    let prompter = prompter.map(|prompter| prompter as Arc<dyn crate::ConfirmationPrompter>);
    driver(machine, prompter)
        .connect_with_secrets(&remote_profile(), None, None)
        .expect("the connection opens")
}

fn select(sql: &str, limit: Option<u32>) -> QueryRequest {
    let mut request = QueryRequest::new(sql);
    request.limit = limit;
    request
}

fn executed_sql(seen: &[crate::test_support::Seen]) -> Vec<String> {
    seen.iter()
        .filter_map(|(body, _)| match body {
            DriverRequestBody::Execute { request }
            | DriverRequestBody::ExecuteWithHandle { request } => Some(request.sql.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn a_statement_travels_as_a_driver_request_on_the_operator_session() {
    let machine = FakeMachine::new(|_, _| executed(rows(1, 3), Some(page(3, 0, None))));
    let connection = connect(&machine, None);

    let result = connection
        .execute(&select("SELECT n FROM t", None))
        .expect("the statement runs");

    assert_eq!(result.rows.len(), 3);
    assert_eq!(executed_sql(&machine.tunnelled()), vec!["SELECT n FROM t"]);
    assert!(machine.operations().iter().any(|operation| matches!(
        operation,
        OperatorOp::DriverRequest { session_id, .. } if session_id == "s-1"
    )));
}

#[test]
fn pages_are_fetched_until_the_row_limit_and_the_rest_is_reported() {
    let machine = FakeMachine::new(|_, _| executed(rows(1, 500), Some(page(500, 0, Some("c1")))));
    machine.queue_pages(vec![OperatorReply::PageFetched {
        rows: rows(501, 500),
        page: page(500, 500, Some("c2")),
    }]);
    let connection = connect(&machine, None);

    let result = connection
        .execute(&select("SELECT n FROM t", Some(700)))
        .expect("the statement runs");

    assert_eq!(result.rows.len(), 700);
    assert!(result.rows_truncated(), "rows remain behind the limit");
    let fetches = machine
        .operations()
        .into_iter()
        .filter(
            |operation| matches!(operation, OperatorOp::FetchPage { cursor, .. } if cursor == "c1"),
        )
        .count();
    assert_eq!(fetches, 1);
}

#[test]
fn every_page_is_joined_when_the_caller_sets_no_limit() {
    let machine = FakeMachine::new(|_, _| executed(rows(1, 500), Some(page(500, 0, Some("c1")))));
    machine.queue_pages(vec![OperatorReply::PageFetched {
        rows: rows(501, 20),
        page: page(20, 500, None),
    }]);
    let connection = connect(&machine, None);

    let result = connection
        .execute(&select("SELECT n FROM t", None))
        .expect("the statement runs");

    assert_eq!(result.rows.len(), 520);
    assert!(!result.rows_truncated());
    let extra = result.metadata_extra.expect("the machine is noted");
    assert_eq!(
        extra.len(),
        1,
        "nothing but where the rows came from: {extra:?}"
    );
    assert_eq!(extra[MACHINE_KEY], serde_json::json!("vps-agents"));
}

#[test]
fn the_hard_cap_is_noted_on_the_result_with_the_rows_the_machine_kept() {
    let machine = FakeMachine::new(|_, _| {
        let mut first = page(500, 0, Some("c1"));
        first.truncated_at_hard_cap = true;
        first.truncated_by = Some(TruncatedBy::Rows);
        first.rows_retained = 10_000;
        executed(rows(1, 500), Some(first))
    });
    let mut last = page(500, 9_500, None);
    last.truncated_at_hard_cap = true;
    last.truncated_by = Some(TruncatedBy::Rows);
    last.rows_retained = 10_000;
    machine.queue_pages(vec![OperatorReply::PageFetched {
        rows: rows(501, 500),
        page: last,
    }]);
    let connection = connect(&machine, None);

    let result = connection
        .execute(&select("SELECT n FROM t", None))
        .expect("the statement runs");

    assert!(result.rows_truncated());
    let extra = result.metadata_extra.expect("the cap is noted");
    assert_eq!(extra[HARD_CAP_ROWS_KEY], serde_json::json!(10_000));
    assert_eq!(extra[HARD_CAP_CAUSE_KEY], serde_json::json!("rows"));
    assert_eq!(extra[MACHINE_KEY], serde_json::json!("vps-agents"));
}

#[test]
fn the_cause_the_machine_names_is_noted_with_the_cap_and_none_is_invented() {
    for (cause, noted) in [
        (Some(TruncatedBy::Bytes), Some("bytes")),
        (Some(TruncatedBy::Driver), Some("driver")),
        (None, None),
    ] {
        let machine = FakeMachine::new(move |_, _| {
            let mut only = page(3, 0, None);
            only.truncated_at_hard_cap = true;
            only.truncated_by = cause;
            executed(rows(1, 3), Some(only))
        });
        let connection = connect(&machine, None);

        let result = connection
            .execute(&select("SELECT n FROM t", None))
            .expect("the statement runs");

        let extra = result.metadata_extra.expect("the cap is noted");
        assert_eq!(extra[HARD_CAP_ROWS_KEY], serde_json::json!(3));
        assert_eq!(
            extra.get(HARD_CAP_CAUSE_KEY),
            noted.map(serde_json::Value::from).as_ref(),
            "cause {cause:?}"
        );
    }
}

#[test]
fn a_result_with_only_its_first_page_says_why() {
    let machine = FakeMachine::new(|_, _| {
        let mut only = page(500, 0, None);
        only.cursor_unavailable = Some("memory_budget".to_string());
        executed(rows(1, 500), Some(only))
    });
    let connection = connect(&machine, None);

    let result = connection
        .execute(&select("SELECT n FROM t", None))
        .expect("the statement runs");

    assert!(result.rows_truncated());
    let extra = result.metadata_extra.expect("the reason is noted");
    assert_eq!(
        extra[CURSOR_UNAVAILABLE_KEY],
        serde_json::json!("memory_budget")
    );
    assert!(!extra.contains_key(HARD_CAP_ROWS_KEY));
}

#[test]
fn a_challenged_statement_is_asked_once_and_sent_again_with_the_token() {
    let machine = FakeMachine::new(|_, confirmation| match confirmation {
        None => challenge(error_code::CONFIRMATION_REQUIRED, "tok-1", 120_000),
        Some(_) => executed(rows(1, 1), Some(page(1, 0, None))),
    });
    let prompter = FakePrompter::typing("shop-eu");
    let connection = connect(&machine, Some(prompter.clone()));

    let result = connection
        .execute(&select("DELETE FROM sessions", None))
        .expect("the confirmed statement runs");

    assert_eq!(result.rows.len(), 1);
    let asked = prompter.asked();
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0].machine, "vps-agents");
    assert_eq!(asked[0].profile_name, "shop-eu");
    assert_eq!(asked[0].operation, "DELETE FROM sessions");
    assert_eq!(asked[0].phrase, "shop-eu");
    let seen = machine.tunnelled();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].1, None);
    assert_eq!(
        seen[1].1,
        Some(StatementConfirmation {
            token: "tok-1".to_string(),
            phrase: "shop-eu".to_string(),
        })
    );
    assert_eq!(executed_sql(&seen), vec!["DELETE FROM sessions"; 2]);
}

#[test]
fn a_declined_confirmation_runs_nothing_and_is_a_cancellation() {
    let machine =
        FakeMachine::new(|_, _| challenge(error_code::CONFIRMATION_REQUIRED, "tok-1", 120_000));
    let connection = connect(&machine, Some(FakePrompter::declining()));

    let failure = connection
        .execute(&select("DELETE FROM sessions", None))
        .expect_err("nothing ran");

    assert!(matches!(failure, DbError::Cancelled), "{failure:?}");
    assert_eq!(
        machine.tunnelled().len(),
        1,
        "the statement was not sent again"
    );
}

#[test]
fn text_other_than_the_phrase_is_not_sent() {
    let machine =
        FakeMachine::new(|_, _| challenge(error_code::CONFIRMATION_REQUIRED, "tok-1", 120_000));
    let connection = connect(&machine, Some(FakePrompter::typing("shop-us")));

    let failure = connection
        .execute(&select("DELETE FROM sessions", None))
        .expect_err("nothing ran");

    assert!(
        matches!(failure, DbError::PermissionDenied(_)),
        "{failure:?}"
    );
    assert_eq!(machine.tunnelled().len(), 1);
}

#[test]
fn a_refused_confirmation_asks_again_with_the_fresh_challenge() {
    let machine = FakeMachine::new(|_, confirmation| match confirmation {
        None => challenge(error_code::CONFIRMATION_REQUIRED, "tok-1", 120_000),
        Some(sent) if sent.token == "tok-1" => {
            challenge(error_code::CONFIRMATION_REFUSED, "tok-2", 120_000)
        }
        Some(_) => executed(rows(1, 1), Some(page(1, 0, None))),
    });
    let prompter = FakePrompter::typing("shop-eu");
    let connection = connect(&machine, Some(prompter.clone()));

    connection
        .execute(&select("DELETE FROM sessions", None))
        .expect("the second confirmation is accepted");

    assert_eq!(prompter.asked().len(), 2);
    let tokens: Vec<_> = machine
        .tunnelled()
        .into_iter()
        .map(|(_, confirmation)| confirmation.map(|sent| sent.token))
        .collect();
    assert_eq!(
        tokens,
        vec![None, Some("tok-1".to_string()), Some("tok-2".to_string())]
    );
}

#[test]
fn without_a_prompter_the_machines_refusal_stands() {
    let machine =
        FakeMachine::new(|_, _| challenge(error_code::CONFIRMATION_REQUIRED, "tok-1", 120_000));
    let connection = connect(&machine, None);

    let failure = connection
        .execute(&select("DELETE FROM sessions", None))
        .expect_err("nothing ran");

    assert!(
        failure.to_string().contains("needs a confirmation"),
        "{failure}"
    );
}

#[test]
fn a_row_edit_is_confirmed_like_a_statement() {
    let machine = FakeMachine::new(|body, confirmation| match (body, confirmation) {
        (DriverRequestBody::UpdateRow { .. }, None) => {
            challenge(error_code::CONFIRMATION_REQUIRED, "row-tok", 120_000)
        }
        (DriverRequestBody::UpdateRow { .. }, Some(_)) => driver_response(
            DriverResponseBody::CrudResult {
                result: dbflux_core::CrudResult::new(1, None).into(),
            },
            None,
        ),
        other => panic!("unexpected {other:?}"),
    });
    let prompter = FakePrompter::typing("shop-eu");
    let connection = connect(&machine, Some(prompter.clone()));
    let patch = RowPatch::new(
        RowIdentity::composite(vec!["id".to_string()], vec![Value::Int(7)]),
        "orders".to_string(),
        Some("public".to_string()),
        vec![("status".to_string(), Value::Text("paid".to_string()))],
    );

    let done = connection.update_row(&patch).expect("the edit is applied");

    assert_eq!(done.affected_rows, 1);
    let asked = prompter.asked();
    assert_eq!(asked.len(), 1);
    assert!(
        asked[0].operation.starts_with("UpdateRow "),
        "{}",
        asked[0].operation
    );
    assert!(asked[0].operation.contains("orders"));
    let seen = machine.tunnelled();
    assert_eq!(seen.len(), 2);
    assert_eq!(
        serde_json::to_value(&seen[0].0).unwrap(),
        serde_json::to_value(&seen[1].0).unwrap(),
        "the same request is sent again"
    );
}

#[test]
fn a_key_value_write_is_confirmed_like_a_statement() {
    let mut declared = crate::test_support::metadata();
    declared.category = dbflux_core::DatabaseCategory::KeyValue;
    declared.query_language = dbflux_core::QueryLanguage::RedisCommands;
    let machine = FakeMachine::describing(
        declared,
        dbflux_core::SchemaLoadingStrategy::SingleDatabase,
        |body, confirmation| match (body, confirmation) {
            (DriverRequestBody::KvSetKey { .. }, None) => {
                challenge(error_code::CONFIRMATION_REQUIRED, "kv-tok", 120_000)
            }
            (DriverRequestBody::KvSetKey { .. }, Some(_)) => {
                driver_response(DriverResponseBody::KvBoolResult { value: true }, None)
            }
            other => panic!("unexpected {other:?}"),
        },
    );
    let prompter = FakePrompter::typing("shop-eu");
    let connection = connect(&machine, Some(prompter.clone()));
    let store = connection
        .key_value_api()
        .expect("a key-value profile has the key-value surface");

    store
        .set_key(&KeySetRequest::new("session:1", b"on".to_vec()))
        .expect("the write is applied");

    assert_eq!(prompter.asked().len(), 1);
    assert!(prompter.asked()[0].operation.starts_with("KvSetKey "));
    assert_eq!(machine.tunnelled().len(), 2);
}

#[test]
fn the_machines_refusals_keep_their_wording() {
    let machine = FakeMachine::new(|_, _| error(error_code::READ_ONLY, "the profile is read-only"));
    let connection = connect(&machine, None);

    let failure = connection
        .execute(&select("DELETE FROM t WHERE id = 1", None))
        .expect_err("refused");

    assert!(
        matches!(failure, DbError::PermissionDenied(_)),
        "{failure:?}"
    );
    assert!(failure.to_string().contains("read-only"), "{failure}");
}

#[test]
fn closing_the_connection_closes_the_operator_session() {
    let machine = FakeMachine::new(|_, _| panic!("no request"));
    let mut connection = connect(&machine, None);

    connection.close().expect("the session closes");

    assert!(machine.operations().iter().any(|operation| matches!(
        operation,
        OperatorOp::CloseSession { session_id } if session_id == "s-1"
    )));
}

#[test]
fn a_profile_that_is_not_remote_is_not_opened() {
    let machine = FakeMachine::new(|_, _| panic!("no request"));
    let profile = ConnectionProfile::new("local", dbflux_core::DbConfig::default_postgres());

    let failure = driver(&machine, None)
        .connect_with_secrets(&profile, None, None)
        .err()
        .expect("refused");

    assert!(matches!(failure, DbError::InvalidProfile(_)));
    assert!(machine.operations().is_empty());
}
