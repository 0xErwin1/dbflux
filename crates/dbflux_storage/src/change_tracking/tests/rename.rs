//! What a rename may take, and how it finds the states it moves.

use super::apply::rename;
use super::*;

#[test]
fn a_rename_alone_onto_an_id_with_a_state_is_refused() {
    let fixture = Fixture::enabled();
    fixture.sql("INSERT INTO st_saved_queries (id, name, sql) VALUES ('acct', 'a', 'a')");
    fixture.settle();
    fixture.sql("DELETE FROM st_saved_queries");
    fixture.settle();
    fixture.sql("INSERT INTO st_saved_queries (id, name, sql) VALUES ('local', 'l', 'l')");
    let deleted = fixture.state(QUERY, "acct");

    let error = fixture.resolve(1, vec![rename(QUERY, "local", "acct")], fixture.pending());

    assert!(matches!(error, Err(StorageError::Data(_))), "{error:?}");
    assert_eq!(fixture.state(QUERY, "acct"), deleted);
    assert_eq!(fixture.marked(), vec![change(QUERY, "local", false)]);
}

thread_local! {
    static STATEMENTS: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}

fn record_statement(event: rusqlite::trace::TraceEvent<'_>) {
    if let rusqlite::trace::TraceEvent::Stmt(_, sql) = event
        && sql.contains("syn_records")
        && !sql.starts_with("--")
    {
        STATEMENTS.with_borrow_mut(|statements| statements.push(sql.to_string()));
    }
}

/// A rename searched by less than the whole key reads every state of the
/// account, which holds the database for seconds in a large batch.
#[test]
fn a_state_is_found_by_the_whole_key() {
    let mut fixture = Fixture::enabled();
    let query = fixture.query();
    let resolved = fixture.pending();

    fixture
        .tracking
        .conn
        .trace_v2(
            rusqlite::trace::TraceEventCodes::SQLITE_TRACE_STMT,
            Some(record_statement),
        )
        .expect("trace");
    fixture
        .resolve(1, vec![rename(QUERY, &query.id, "theirs")], resolved)
        .expect("rename");
    let change = SentChange {
        change: fixture.pending().remove(0),
        version: 1,
        digest: Some([1; 32]),
    };
    let sent = fixture
        .tracking
        .save_sent("commit", &[change])
        .expect("save");
    fixture.tracking.settle_sent(sent).expect("settle");
    fixture
        .apply(
            2,
            vec![RemoteOp::Raise {
                collection: QUERY,
                id: "theirs".into(),
                version: 2,
                digest: None,
            }],
        )
        .expect("raise");
    fixture.tracking.snapshot(&[]).expect("snapshot");
    fixture
        .tracking
        .conn
        .trace_v2(
            rusqlite::trace::TraceEventCodes::empty(),
            None::<fn(rusqlite::trace::TraceEvent<'_>)>,
        )
        .expect("untrace");

    // The pending changes are every dirty state, so that one reads them all.
    let statements: Vec<String> = STATEMENTS
        .take()
        .into_iter()
        .filter(|sql| !sql.contains("WHERE dirty = 1"))
        .collect();
    for expected in [
        "UPDATE syn_records",
        "SET synced_version = MAX",
        "SET synced_version = ?1",
        "LEFT JOIN syn_records",
        "deleted = 1 AND dirty = 0",
    ] {
        assert!(
            statements.iter().any(|sql| sql.contains(expected)),
            "{expected}"
        );
    }
    for sql in statements {
        // A list of the delete marks of a kind has no record id to name.
        let key = if sql.contains("deleted = 1 AND dirty = 0") {
            "(space_id=? AND collection=?)"
        } else {
            "(space_id=? AND collection=? AND record_id=?)"
        };
        let mut explain = fixture
            .tracking
            .conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .expect("explain");
        let mut rows = explain.raw_query();
        while let Some(row) = rows.next().expect("plan") {
            let step: String = row.get(3).expect("detail");
            assert!(
                !step.contains("syn_records") || step.contains(key),
                "{step}: {sql}"
            );
        }
    }
}
