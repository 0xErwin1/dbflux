//! The statement rules as pure decisions (F1).

use dbflux_core::{
    DangerousQueryKind, EnvironmentDecision, EnvironmentRefusal, ExecutionClassification,
};

use crate::operator::policy::statement_refusal;

fn code_of(
    classification: ExecutionClassification,
    read_only: bool,
    environment: EnvironmentDecision,
    dangerous: Option<DangerousQueryKind>,
) -> Option<&'static str> {
    statement_refusal(
        "profile",
        classification,
        read_only,
        &environment,
        dangerous,
    )
    .err()
    .map(|failure| failure.code)
}

#[test]
fn an_environment_that_asks_a_human_refuses_with_confirmation_required() {
    for decision in [
        EnvironmentDecision::ConfirmTyped,
        EnvironmentDecision::RequireApproval,
    ] {
        assert_eq!(
            code_of(ExecutionClassification::Write, false, decision, None),
            Some("confirmation_required")
        );
    }
}

#[test]
fn a_dangerous_statement_refuses_with_confirmation_required_even_when_the_environment_allows() {
    assert_eq!(
        code_of(
            ExecutionClassification::Destructive,
            false,
            EnvironmentDecision::Allow,
            Some(DangerousQueryKind::DeleteNoWhere),
        ),
        Some("confirmation_required")
    );
}

#[test]
fn the_decisions_that_ask_nobody_let_the_statement_run() {
    for decision in [EnvironmentDecision::Allow, EnvironmentDecision::Warn] {
        assert_eq!(
            code_of(ExecutionClassification::Write, false, decision, None),
            None
        );
    }
}

#[test]
fn read_only_and_environment_refusals_keep_their_codes() {
    assert_eq!(
        code_of(
            ExecutionClassification::Write,
            true,
            EnvironmentDecision::Allow,
            None
        ),
        Some("read_only")
    );
    assert_eq!(
        code_of(
            ExecutionClassification::Write,
            false,
            EnvironmentDecision::Refuse(EnvironmentRefusal::ReadOnly),
            None
        ),
        Some("environment_refused")
    );
}

#[test]
fn a_read_on_a_read_only_profile_is_not_refused() {
    assert_eq!(
        code_of(
            ExecutionClassification::Read,
            true,
            EnvironmentDecision::Allow,
            None
        ),
        None
    );
}
