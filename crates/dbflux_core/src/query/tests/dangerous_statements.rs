//! The confirmation before a dangerous statement must see the statement the
//! server runs, whatever comments, parentheses, CTEs or `EXPLAIN ANALYZE`
//! surround it, and must stay quiet for the ones that touch no extra row.

use crate::query::{DangerousQueryKind, detect_dangerous_sql};

fn assert_kind(expected: Option<DangerousQueryKind>, statements: &[&str]) {
    for statement in statements {
        assert_eq!(detect_dangerous_sql(statement), expected, "{statement}");
    }
}

#[test]
fn a_where_inside_a_comment_does_not_restrict_the_statement() {
    assert_kind(
        Some(DangerousQueryKind::UpdateNoWhere),
        &[
            "UPDATE users SET active = false -- WHERE id = 1",
            "UPDATE users SET active = false /* WHERE id = 1 */",
            "UPDATE users SET active = false # WHERE id = 1",
        ],
    );
}

#[test]
fn a_where_that_belongs_to_another_query_does_not_restrict_the_statement() {
    assert_kind(
        Some(DangerousQueryKind::UpdateNoWhere),
        &["UPDATE users SET plan = (SELECT id FROM plans WHERE name = 'free')"],
    );
    assert_kind(
        Some(DangerousQueryKind::DeleteNoWhere),
        &["WITH old AS (SELECT id FROM users WHERE age > 9) DELETE FROM users"],
    );
}

#[test]
fn a_write_inside_a_cte_is_dangerous_without_its_own_where() {
    assert_kind(
        Some(DangerousQueryKind::DeleteNoWhere),
        &[
            "WITH gone AS (DELETE FROM users RETURNING *) SELECT * FROM gone",
            "WITH gone AS (DELETE FROM users RETURNING *) SELECT * FROM gone WHERE id = 1",
            "WITH a AS (SELECT 1), gone AS MATERIALIZED (DELETE FROM users) SELECT 1",
            "WITH\ngone AS (DELETE FROM users) SELECT 1",
        ],
    );
    assert_kind(
        None,
        &[
            "WITH gone AS (DELETE FROM users WHERE id = 1 RETURNING *) SELECT * FROM gone",
            "WITH a AS (SELECT 1) SELECT * FROM a FOR UPDATE",
            "WITH a AS (SELECT 1) INSERT INTO t SELECT * FROM a ON CONFLICT (id) DO UPDATE SET b = 1",
        ],
    );
}

#[test]
fn parentheses_and_a_byte_order_mark_do_not_hide_the_statement() {
    assert_kind(
        Some(DangerousQueryKind::DeleteNoWhere),
        &[
            "(DELETE FROM users)",
            "((DELETE FROM users))",
            "\u{feff}DELETE FROM users",
            "\u{feff}-- note\nDELETE FROM users",
            "/* a /* b */ c */ DELETE FROM users",
        ],
    );
    assert_kind(
        Some(DangerousQueryKind::Drop),
        &["\u{feff}DROP TABLE users"],
    );
    assert_kind(
        Some(DangerousQueryKind::Script),
        &["\u{feff}DO $$ BEGIN DELETE FROM users; END $$"],
    );
    assert_kind(
        None,
        &[
            "(DELETE FROM users WHERE id = 1)",
            "\u{feff}SELECT 1",
            "INSERT INTO log (update, name) VALUES (1, 'a')",
        ],
    );
}

#[test]
fn explain_is_dangerous_only_when_it_runs_the_statement() {
    assert_kind(
        Some(DangerousQueryKind::DeleteNoWhere),
        &[
            "EXPLAIN ANALYZE DELETE FROM users",
            "EXPLAIN (ANALYZE, BUFFERS) DELETE FROM users",
            "explain analyze verbose with a as (select 1) delete from users",
        ],
    );
    assert_kind(
        None,
        &[
            "EXPLAIN DELETE FROM users",
            "EXPLAIN (FORMAT JSON) DELETE FROM users",
            "EXPLAIN ANALYZE DELETE FROM users WHERE id = 1",
            "EXPLAIN ANALYZE SELECT * FROM users",
        ],
    );
}

#[test]
fn a_restricted_statement_stays_safe_in_the_dialect_that_accepts_it() {
    assert_kind(
        None,
        &[
            r"UPDATE files SET directory = 'C:\logs\' WHERE id = 1",
            r"UPDATE users SET name = 'it\'s' WHERE id = 1",
            "UPDATE docs SET body = body #- '{a}' WHERE id = 1",
            "UPDATE docs SET body = body #> '{a}' WHERE id = 1",
            "UPDATE users SET name = 'a' /* why */ WHERE id = 1 -- done",
            "UPDATE users SET active = false\nWHERE(id = 1)",
        ],
    );
}
