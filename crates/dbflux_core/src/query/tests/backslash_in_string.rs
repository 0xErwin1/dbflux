//! A backslash inside a SQL string literal is an ordinary character in the
//! standard dialect, so it must not make the scanner treat the closing quote as
//! escaped and hide the statements that follow (the T11 verification finding).

use dbflux_policy::ExecutionClassification;

use crate::query::{DangerousQueryKind, classify_sql_execution, detect_dangerous_sql};

fn at_least_write(classification: ExecutionClassification) -> bool {
    matches!(
        classification,
        ExecutionClassification::Write
            | ExecutionClassification::Destructive
            | ExecutionClassification::Admin
            | ExecutionClassification::AdminSafe
            | ExecutionClassification::AdminDestructive
    )
}

#[test]
fn a_lone_backslash_literal_does_not_hide_a_following_delete() {
    let script = r"SELECT 1; SELECT '\'; DELETE FROM t; --'";
    assert!(at_least_write(classify_sql_execution(script)));
    assert_eq!(
        detect_dangerous_sql(r"SELECT '\'; DELETE FROM t; --'"),
        Some(DangerousQueryKind::Script)
    );
}

#[test]
fn a_doubled_backslash_literal_does_not_hide_a_following_delete() {
    let script = r"SELECT 1; SELECT '\\'; DELETE FROM t; --'";
    assert!(at_least_write(classify_sql_execution(script)));
    assert_eq!(
        detect_dangerous_sql(r"SELECT '\\'; DELETE FROM t; --'"),
        Some(DangerousQueryKind::Script)
    );
}
