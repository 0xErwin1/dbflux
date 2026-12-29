//! The operator's own reads run as the desktop runs them: without asking the
//! database to refuse writes, except on a read-only connection.

use std::sync::{Arc, Mutex};

use dbflux_core::{
    ConnectionEnvironment, EnvironmentRule, ExecutionContext, ExecutionSourceContext,
    ExplainRequest, QueryResult, ReadOnlyEnforcement, TableBrowseRequest, TableRef,
};
use dbflux_ipc::driver_protocol::{DriverRequestBody, QueryRequestDto};

use super::harness::{FakeDatabase, FakeDialect, Harness, ProfileSetup};
use super::tunnel::{request, tunnel};

/// What each statement reached the driver with.
type Seen = Arc<Mutex<Vec<(String, ReadOnlyEnforcement)>>>;

fn recording(enforces: bool) -> (FakeDatabase, Seen) {
    let seen: Seen = Arc::default();
    let mut database = FakeDatabase::new().with_executor({
        let seen = Arc::clone(&seen);
        move |query| {
            if let Ok(mut seen) = seen.lock() {
                seen.push((query.sql.clone(), query.read_only));
            }
            Ok(QueryResult::empty())
        }
    });
    database.cannot_enforce_read_only = !enforces;
    (database, seen)
}

fn taken(seen: &Seen) -> Vec<(String, ReadOnlyEnforcement)> {
    std::mem::take(&mut *seen.lock().expect("lock"))
}

fn writable_profiles() -> [(&'static str, ProfileSetup); 2] {
    [
        ("normal", ProfileSetup::default()),
        (
            "production",
            ProfileSetup {
                environment: Some(ConnectionEnvironment::Production),
                ..ProfileSetup::default()
            },
        ),
    ]
}

fn read_only() -> ProfileSetup {
    ProfileSetup {
        read_only: true,
        ..ProfileSetup::default()
    }
}

/// A function that writes, which only the database could tell apart from a read.
const HIDDEN_WRITE: &str = "SELECT my_function()";

#[tokio::test]
async fn reads_on_a_writable_connection_ask_for_no_enforcement_on_any_driver() {
    for enforces in [true, false] {
        for (name, setup) in writable_profiles() {
            let (database, seen) = recording(enforces);
            let harness = Harness::start_with(database, setup).await;
            let mut peer = harness.full_peer().await;
            let session = peer.open_session(&harness.profile_id).await;

            let answer = peer.execute(&session, HIDDEN_WRITE).await;
            assert_eq!(
                answer["type"], "statement_executed",
                "{name} {enforces}: {answer}"
            );
            let tunnelled = tunnel(
                &mut peer,
                &session,
                DriverRequestBody::Execute {
                    request: request(HIDDEN_WRITE),
                },
            )
            .await;
            assert_eq!(
                tunnelled["type"], "driver_response",
                "{name} {enforces}: {tunnelled}"
            );

            assert_eq!(
                taken(&seen),
                vec![(HIDDEN_WRITE.to_string(), ReadOnlyEnforcement::None); 2],
                "{name}, enforcing {enforces}"
            );
        }
    }
}

#[tokio::test]
async fn filter_and_explain_text_on_a_writable_connection_ask_for_no_enforcement() {
    for enforces in [true, false] {
        for (name, setup) in writable_profiles() {
            let (database, _) = recording(enforces);
            let harness = Harness::start_with(database, setup).await;
            let mut peer = harness.full_peer().await;
            let session = peer.open_session(&harness.profile_id).await;

            let mut browse = TableBrowseRequest::new(TableRef::new("orders"));
            browse.filter = Some("my_function() > 0".to_string());
            for body in [
                DriverRequestBody::BrowseTable { request: browse },
                DriverRequestBody::Explain {
                    request: ExplainRequest::new(TableRef::new("orders")).with_query(HIDDEN_WRITE),
                },
            ] {
                let answer = tunnel(&mut peer, &session, body).await;
                assert_eq!(
                    answer["type"], "driver_response",
                    "{name} {enforces}: {answer}"
                );
            }

            for call in ["browse_table", "explain"] {
                assert_eq!(
                    harness.database.enforcements_of(call),
                    vec![ReadOnlyEnforcement::None],
                    "{name}, enforcing {enforces}, {call}"
                );
            }
        }
    }
}

#[tokio::test]
async fn a_read_only_connection_asks_an_enforcing_driver_and_lets_the_rating_decide_otherwise() {
    for (enforces, expected) in [
        (true, ReadOnlyEnforcement::Required),
        (false, ReadOnlyEnforcement::None),
    ] {
        let (database, seen) = recording(enforces);
        let harness = Harness::start_with(database, read_only()).await;
        let mut peer = harness.full_peer().await;
        let session = peer.open_session(&harness.profile_id).await;

        let answer = peer.execute(&session, HIDDEN_WRITE).await;
        assert_eq!(answer["type"], "statement_executed", "{enforces}: {answer}");
        assert_eq!(answer["classification"], "Read", "{answer}");
        assert_eq!(taken(&seen), vec![(HIDDEN_WRITE.to_string(), expected)]);

        for write in [
            "SELECT nextval('orders_id')",
            "DELETE FROM orders WHERE id = 1",
            "SELECT 1; DROP TABLE orders",
            "SELECT * INTO copy FROM orders",
        ] {
            let refused = peer.execute(&session, write).await;
            assert_eq!(refused["code"], "read_only", "{write}: {refused}");
        }
        assert!(taken(&seen).is_empty(), "a refused statement never runs");
    }
}

#[tokio::test]
async fn a_read_on_a_writable_connection_keeps_its_audit_row() {
    let (database, _) = recording(false);
    let harness = Harness::start(database).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    peer.execute(&session, HIDDEN_WRITE).await;

    let rows: Vec<_> = harness
        .audit_rows()
        .await
        .into_iter()
        .filter_map(|row| row.details_json)
        .filter(|details| details.contains("\"Read\""))
        .collect();
    assert_eq!(rows.len(), 1, "{rows:?}");
}

/// Per dialect: what a read-only connection runs, and what it keeps refusing.
const DIALECT_RATINGS: [(FakeDialect, &[&str], &[&str]); 3] = [
    (
        FakeDialect::Influx,
        &[
            "SELECT usage FROM cpu",
            "SHOW MEASUREMENTS",
            r#"from(bucket:"b") |> range(start:-1h)"#,
        ],
        &[
            "SELECT usage INTO copy FROM cpu",
            "SELECT usage INTO copy FROM (SELECT usage FROM cpu) WHERE tag = '|>'",
            "DELETE FROM cpu",
            "DROP MEASUREMENT cpu",
            "SELECT usage FROM cpu; DROP MEASUREMENT cpu",
            "SELECT usage FROM cpu --\n; DELETE FROM cpu",
            r#"DROP MEASUREMENT "from(|>""#,
            r#"from(bucket:"b") |> range(start:-1h) |> to(bucket:"c")"#,
            r#"influxdb.delete(bucket:"b", start: 0, stop: 1)"#,
            "from(bucket:\"b\") // read\n|> to(bucket:\"c\")",
        ],
    ),
    (
        FakeDialect::LogPipeline,
        &[
            "fields @timestamp, @message | filter @message like /DROP/",
            "# note\nstats count() by service",
            "source = `group` | where status >= 500",
            "SELECT * FROM `group`",
        ],
        &[
            "DELETE FROM t",
            "SELECT * INTO copy FROM t",
            "EXEC sp_who",
            "DROP TABLE t",
            "WITH gone AS (SELECT 1) DELETE FROM t",
            "# fields\nDELETE FROM t",
            "SELECT 1; DROP TABLE t",
        ],
    ),
    (
        FakeDialect::ConnectedOnly,
        &["SELECT * FROM \"users\""],
        &["DELETE FROM \"users\""],
    ),
];

fn dialect_database(dialect: FakeDialect) -> (FakeDatabase, Seen) {
    let (mut database, seen) = recording(false);
    database.dialect = Some(dialect);
    (database, seen)
}

#[tokio::test]
async fn a_read_only_connection_runs_each_dialects_reads_and_refuses_its_writes() {
    for (dialect, reads, writes) in DIALECT_RATINGS {
        let (database, seen) = dialect_database(dialect);
        let harness = Harness::start_with(database, read_only()).await;
        let mut peer = harness.full_peer().await;
        let session = peer.open_session(&harness.profile_id).await;

        for read in reads {
            let answer = peer.execute(&session, read).await;
            assert_eq!(
                answer["type"], "statement_executed",
                "{dialect:?} {read:?}: {answer}"
            );
        }
        assert_eq!(taken(&seen).len(), reads.len(), "{dialect:?}");

        for write in writes {
            let answer = peer.execute(&session, write).await;
            assert_eq!(
                answer["code"], "read_only",
                "{dialect:?} {write:?}: {answer}"
            );
            let tunnelled = tunnel(
                &mut peer,
                &session,
                DriverRequestBody::Execute {
                    request: request(write),
                },
            )
            .await;
            assert_eq!(
                tunnelled["code"], "read_only",
                "{dialect:?} {write:?}: {tunnelled}"
            );
        }
        assert!(taken(&seen).is_empty(), "{dialect:?}: a write never runs");
    }
}

#[tokio::test]
async fn a_dialects_write_still_asks_for_the_environments_typed_confirmation() {
    for (dialect, reads, writes) in DIALECT_RATINGS {
        let (database, seen) = dialect_database(dialect);
        let harness = Harness::start_with(
            database,
            ProfileSetup {
                environment_rule: Some(EnvironmentRule::TypedConfirmation),
                ..ProfileSetup::default()
            },
        )
        .await;
        let mut peer = harness.full_peer().await;
        let session = peer.open_session(&harness.profile_id).await;

        for read in reads {
            let answer = peer.execute(&session, read).await;
            assert_eq!(
                answer["type"], "statement_executed",
                "{dialect:?} {read:?}: {answer}"
            );
        }
        taken(&seen);

        for write in writes {
            let answer = peer.execute(&session, write).await;
            assert_eq!(
                answer["code"], "confirmation_required",
                "{dialect:?} {write:?}: {answer}"
            );
        }
        assert!(taken(&seen).is_empty(), "{dialect:?}");
    }
}

/// A Flux script InfluxQL reads as nothing but a comment.
const HIDDEN_FLUX_WRITE: &str =
    r#"--1 to(tables: range(tables: from(bucket: "a"), start: -1h), bucket: "b")"#;

fn in_mode(sql: &str, mode: &str) -> QueryRequestDto {
    let mut request = request(sql);
    request.execution_context = Some(ExecutionContext {
        source: Some(ExecutionSourceContext::CollectionWindow {
            targets: vec!["a".to_string()],
            start_ms: 0,
            end_ms: 1,
            query_mode: Some(mode.to_string()),
        }),
        ..ExecutionContext::default()
    });
    request
}

#[tokio::test]
async fn a_statement_is_rated_by_the_query_mode_it_runs_in() {
    let (database, seen) = dialect_database(FakeDialect::Influx);
    let harness = Harness::start_with(database, read_only()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = tunnel(
        &mut peer,
        &session,
        DriverRequestBody::Execute {
            request: in_mode(HIDDEN_FLUX_WRITE, "flux"),
        },
    )
    .await;
    assert_eq!(answer["code"], "read_only", "{answer}");

    let statement = peer
        .call(serde_json::json!({
            "op": "execute_statement",
            "session_id": session,
            "request": in_mode(HIDDEN_FLUX_WRITE, "flux"),
        }))
        .await;
    assert_eq!(statement["code"], "read_only", "{statement}");
    assert!(taken(&seen).is_empty());

    // A read in its own mode still runs, and so does the same text as InfluxQL,
    // where it is only a comment.
    for (sql, mode) in [
        ("x = 1\nfrom(bucket: \"b\")", "flux"),
        (HIDDEN_FLUX_WRITE, "influxql"),
    ] {
        let answer = tunnel(
            &mut peer,
            &session,
            DriverRequestBody::Execute {
                request: in_mode(sql, mode),
            },
        )
        .await;
        assert_eq!(answer["type"], "driver_response", "{sql:?}: {answer}");
    }
    assert_eq!(taken(&seen).len(), 2);
}

#[cfg(feature = "influxdb")]
#[tokio::test]
async fn dangerous_influxql_and_flux_ask_for_a_confirmation() {
    let (database, seen) = dialect_database(FakeDialect::Influx);
    let harness = Harness::start(database).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    for (sql, reason) in [
        ("DELETE FROM cpu", "dangerous:delete_no_where"),
        ("DROP MEASUREMENT cpu", "dangerous:drop"),
        (
            "import \"influxdata/influxdb/v1\"\ninfluxdb.delete(bucket: \"b\", start: 0, stop: 1)",
            "dangerous:delete_no_where",
        ),
    ] {
        let answer = peer.execute(&session, sql).await;
        assert_eq!(answer["code"], "confirmation_required", "{sql:?}: {answer}");
        assert!(
            answer["confirmation"]["reasons"]
                .to_string()
                .contains(reason),
            "{sql:?}: {answer}"
        );
    }
    assert!(taken(&seen).is_empty());
}

#[tokio::test]
async fn a_read_only_environment_runs_each_dialects_reads_and_refuses_its_writes() {
    for (dialect, reads, writes) in DIALECT_RATINGS {
        let (database, seen) = dialect_database(dialect);
        let harness = Harness::start_with(
            database,
            ProfileSetup {
                environment_rule: Some(EnvironmentRule::ReadOnly),
                ..ProfileSetup::default()
            },
        )
        .await;
        let mut peer = harness.full_peer().await;
        let session = peer.open_session(&harness.profile_id).await;

        for read in reads {
            let answer = peer.execute(&session, read).await;
            assert_eq!(
                answer["type"], "statement_executed",
                "{dialect:?} {read:?}: {answer}"
            );
        }
        assert_eq!(taken(&seen).len(), reads.len(), "{dialect:?}");

        for write in writes {
            let answer = peer.execute(&session, write).await;
            assert_eq!(
                answer["code"], "environment_refused",
                "{dialect:?} {write:?}: {answer}"
            );
        }
        assert!(taken(&seen).is_empty(), "{dialect:?}");
    }
}
