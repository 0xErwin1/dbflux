//! The statement rules as pure decisions (F1).

use dbflux_core::{
    DangerousQueryKind, EnvironmentDecision, EnvironmentRefusal, ExecutionClassification,
};

use crate::operator::policy::statement_requirement;

fn requirement_of(
    classification: ExecutionClassification,
    read_only: bool,
    environment: EnvironmentDecision,
    dangerous: Option<DangerousQueryKind>,
) -> Result<Vec<String>, &'static str> {
    statement_requirement(
        "profile",
        classification,
        read_only,
        &environment,
        dangerous,
    )
    .map_err(|failure| failure.code)
}

fn code_of(
    classification: ExecutionClassification,
    read_only: bool,
    environment: EnvironmentDecision,
    dangerous: Option<DangerousQueryKind>,
) -> Option<&'static str> {
    requirement_of(classification, read_only, environment, dangerous).err()
}

#[test]
fn an_environment_that_asks_for_a_typed_confirmation_lists_it_as_a_reason() {
    assert_eq!(
        requirement_of(
            ExecutionClassification::Write,
            false,
            EnvironmentDecision::ConfirmTyped,
            None
        ),
        Ok(vec!["environment_confirm_typed".to_string()])
    );
}

#[test]
fn an_environment_that_requires_approval_is_a_refusal_no_confirmation_lists() {
    assert_eq!(
        code_of(
            ExecutionClassification::Write,
            false,
            EnvironmentDecision::RequireApproval,
            None
        ),
        Some("confirmation_required")
    );
}

#[test]
fn a_dangerous_statement_lists_its_kind_even_when_the_environment_allows() {
    assert_eq!(
        requirement_of(
            ExecutionClassification::Destructive,
            false,
            EnvironmentDecision::Allow,
            Some(DangerousQueryKind::DeleteNoWhere),
        ),
        Ok(vec!["dangerous:delete_no_where".to_string()])
    );
}

#[test]
fn the_reasons_are_sorted_so_one_statement_always_lists_the_same_ones() {
    assert_eq!(
        requirement_of(
            ExecutionClassification::Destructive,
            false,
            EnvironmentDecision::ConfirmTyped,
            Some(DangerousQueryKind::Truncate),
        ),
        Ok(vec![
            "dangerous:truncate".to_string(),
            "environment_confirm_typed".to_string()
        ])
    );
}

#[test]
fn the_decisions_that_ask_nobody_let_the_statement_run() {
    for decision in [EnvironmentDecision::Allow, EnvironmentDecision::Warn] {
        assert_eq!(
            requirement_of(ExecutionClassification::Write, false, decision, None),
            Ok(Vec::new())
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

#[test]
fn a_read_on_a_driver_that_cannot_enforce_read_only_is_refused_naming_the_driver() {
    use crate::operator::policy::refuse_unenforceable_read;

    let failure = refuse_unenforceable_read("redis", ExecutionClassification::Read, false)
        .expect_err("an unenforceable read is refused");
    assert_eq!(failure.code, "read_only_unenforceable");
    assert!(failure.message.contains("'redis'"), "{}", failure.message);

    assert!(refuse_unenforceable_read("postgres", ExecutionClassification::Read, true).is_ok());
    assert!(
        refuse_unenforceable_read("redis", ExecutionClassification::Write, false).is_ok(),
        "a mutation is judged by the profile's rules, not by this check"
    );
}
