//! The single-statement guard of `EXPLAIN`: a plan is built from one
//! statement, so a query that stacks a second one is refused before the
//! driver prefixes it, and a data-modifying CTE is never rated as a read.

use dbflux_core::{
    ExecutionClassification, classify_sql_execution, single_plan_statement, sqlite_plan_statement,
};

const STACKED: &[&str] = &[
    "SELECT 1; DELETE FROM t",
    "SELECT 1 /* c */; DELETE FROM t",
    "SELECT ';'; DELETE FROM t",
    "SELECT $$;$$; DELETE FROM t",
    "SELECT 1;\nDELETE FROM t;",
    "SELECT 1; -- c\nDELETE FROM t",
];

const SINGLE: &[&str] = &[
    "SELECT 1",
    "SELECT 1;",
    "SELECT 1 -- ; DELETE FROM t",
    "SELECT ';DELETE FROM t'",
    "WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d",
];

#[test]
fn stacked_queries_are_refused_by_both_guards() {
    for query in STACKED {
        assert!(
            single_plan_statement(query).is_err(),
            "the PostgreSQL/MySQL guard let through: {query}"
        );
        assert!(
            sqlite_plan_statement(query).is_err(),
            "the SQLite guard let through: {query}"
        );
    }
}

#[test]
fn single_queries_pass_both_guards() {
    for query in SINGLE {
        assert!(
            single_plan_statement(query).is_ok(),
            "the PostgreSQL/MySQL guard refused: {query}"
        );
        assert!(
            sqlite_plan_statement(query).is_ok(),
            "the SQLite guard refused: {query}"
        );
    }
}

#[test]
fn a_data_modifying_cte_is_rated_as_a_change() {
    let class = classify_sql_execution("WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d");

    assert!(
        !matches!(
            class,
            ExecutionClassification::Read | ExecutionClassification::Metadata
        ),
        "{class:?}"
    );
}
