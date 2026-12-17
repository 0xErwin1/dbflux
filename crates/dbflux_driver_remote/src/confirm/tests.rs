use dbflux_core::DangerousQueryKind;
use dbflux_ipc::daemon_socket::ConfirmationChallenge;
use dbflux_ipc::driver_protocol::{DriverRequestBody, QueryRequestDto};

use super::*;

fn challenge(reasons: &[&str]) -> ConfirmationChallenge {
    ConfirmationChallenge {
        token: "t".to_string(),
        phrase: "shop-eu".to_string(),
        reasons: reasons.iter().map(|reason| reason.to_string()).collect(),
        expires_in_ms: 120_000,
    }
}

fn statement(sql: &str) -> DriverRequestBody {
    DriverRequestBody::Execute {
        request: QueryRequestDto {
            sql: sql.to_string(),
            params: Vec::new(),
            limit: None,
            offset: None,
            statement_timeout_ms: None,
            database: None,
            execution_context: None,
        },
    }
}

fn request(body: &DriverRequestBody, reasons: &[&str]) -> ConfirmationRequest {
    ConfirmationRequest::new("vps-agents", "shop-eu", None, body, &challenge(reasons))
}

#[test]
fn a_statement_is_shown_as_written() {
    let asked = request(&statement("DELETE FROM sessions"), &[]);

    assert_eq!(asked.operation, "DELETE FROM sessions");
    assert_eq!(asked.phrase, "shop-eu");
    assert_eq!(asked.machine, "vps-agents");
    assert_eq!(asked.expires_in, Duration::from_secs(120));
}

#[test]
fn a_write_that_is_not_a_statement_is_named_with_its_fields() {
    let body = DriverRequestBody::KvKeyCount { keyspace: Some(2) };

    let asked = request(&body, &[]);

    assert!(
        asked.operation.starts_with("KvKeyCount "),
        "{}",
        asked.operation
    );
    assert!(asked.operation.contains('2'), "{}", asked.operation);
}

#[test]
fn a_long_operation_is_cut_with_an_ellipsis() {
    let asked = request(&statement(&"x".repeat(5_000)), &[]);

    assert_eq!(asked.operation.chars().count(), MAX_OPERATION_CHARS + 1);
    assert!(asked.operation.ends_with('…'));
}

#[test]
fn the_dangerous_kind_comes_from_the_machines_reason() {
    let asked = request(&statement("x"), &["dangerous:delete_no_where"]);

    assert_eq!(
        asked.dangerous_kind(),
        Some(DangerousQueryKind::DeleteNoWhere)
    );
    assert!(!asked.asks_for_environment_rule());
}

#[test]
fn an_unknown_dangerous_kind_is_not_guessed() {
    let asked = request(&statement("x"), &["dangerous:something_new"]);

    assert_eq!(asked.dangerous_kind(), None);
}

#[test]
fn the_environment_rule_is_read_from_its_reason() {
    let asked = request(&statement("x"), &["environment_confirm_typed"]);

    assert!(asked.asks_for_environment_rule());
    assert_eq!(asked.dangerous_kind(), None);
}
