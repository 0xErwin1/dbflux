use dbflux_core::observability::actions::{CONFIG_CHANGE, QUERY_EXECUTE};

use super::*;
use crate::migrations::MigrationRegistry;
use crate::sqlite::open_database;

fn temp_db(name: &str) -> std::path::PathBuf {
    let path =
        std::env::temp_dir().join(format!("dbflux_repo_audit_{}_{}", name, std::process::id()));

    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = std::fs::remove_file(&path);
    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = std::fs::remove_file(path.with_extension("sqlite-wal"));
    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = std::fs::remove_file(path.with_extension("sqlite-shm"));

    path
}

#[test]
fn free_text_matches_connection_context_columns() {
    let path = temp_db("free_text_connection_context");
    let conn = open_database(&path).expect("should open");
    MigrationRegistry::new()
        .run_all(&conn)
        .expect("migrations should run");

    let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

    repo.append_extended(AppendAuditEventExtended {
        actor_id: "local",
        tool_id: "",
        decision: "",
        reason: None,
        profile_id: None,
        classification: None,
        duration_ms: Some(10),
        created_at_epoch_ms: 1000,
        level: Some("info"),
        category: Some("query"),
        action: Some(QUERY_EXECUTE.as_str()),
        outcome: Some("success"),
        actor_type: Some("user"),
        source_id: Some("local"),
        summary: Some("Query executed"),
        connection_id: Some("conn-reporting"),
        database_name: Some("analytics"),
        driver_id: Some("postgres"),
        object_type: Some("table"),
        object_id: Some("orders"),
        details_json: Some("{}"),
        error_code: None,
        error_message: None,
        session_id: None,
        correlation_id: None,
    })
    .expect("insert should succeed");

    for term in ["postgres", "analytics", "conn-reporting", "orders"] {
        let events = repo
            .query(&AuditQueryFilter {
                free_text: Some(term.to_string()),
                ..Default::default()
            })
            .expect("free-text query should succeed");

        assert_eq!(events.len(), 1, "free text {term:?} should match");
    }

    let events = repo
        .query(&AuditQueryFilter {
            free_text: Some("mysql".to_string()),
            ..Default::default()
        })
        .expect("free-text query should succeed");

    assert!(events.is_empty());
}

#[test]
fn query_filters_by_action_and_object_type() {
    let path = temp_db("action_object_type");
    let conn = open_database(&path).expect("should open");
    MigrationRegistry::new()
        .run_all(&conn)
        .expect("migrations should run");

    let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

    repo.append_extended(AppendAuditEventExtended {
        actor_id: "alice",
        tool_id: "",
        decision: "",
        reason: None,
        profile_id: None,
        classification: None,
        duration_ms: Some(10),
        created_at_epoch_ms: 1000,
        level: Some("info"),
        category: Some("query"),
        action: Some(QUERY_EXECUTE.as_str()),
        outcome: Some("success"),
        actor_type: Some("user"),
        source_id: Some("local"),
        summary: Some("Query executed"),
        connection_id: Some("conn-1"),
        database_name: Some("main"),
        driver_id: Some("sqlite"),
        object_type: Some("table"),
        object_id: Some("users"),
        details_json: Some("{}"),
        error_code: None,
        error_message: None,
        session_id: None,
        correlation_id: None,
    })
    .expect("first insert should succeed");

    repo.append_extended(AppendAuditEventExtended {
        actor_id: "alice",
        tool_id: "",
        decision: "",
        reason: None,
        profile_id: None,
        classification: None,
        duration_ms: None,
        created_at_epoch_ms: 1001,
        level: Some("info"),
        category: Some("config"),
        action: Some(CONFIG_CHANGE.as_str()),
        outcome: Some("success"),
        actor_type: Some("user"),
        source_id: Some("local"),
        summary: Some("Config changed"),
        connection_id: None,
        database_name: None,
        driver_id: None,
        object_type: Some("profile"),
        object_id: Some("local-dev"),
        details_json: Some("{}"),
        error_code: None,
        error_message: None,
        session_id: None,
        correlation_id: None,
    })
    .expect("second insert should succeed");

    let query_events = repo
        .query(&AuditQueryFilter {
            action: Some(QUERY_EXECUTE.as_str().to_string()),
            object_type: Some("table".to_string()),
            ..Default::default()
        })
        .expect("query filter should succeed");

    assert_eq!(query_events.len(), 1);
    assert_eq!(
        query_events[0].action.as_deref(),
        Some(QUERY_EXECUTE.as_str())
    );
    assert_eq!(query_events[0].object_type.as_deref(), Some("table"));

    let config_events = repo
        .query(&AuditQueryFilter {
            action: Some(CONFIG_CHANGE.as_str().to_string()),
            object_type: Some("profile".to_string()),
            ..Default::default()
        })
        .expect("query filter should succeed");

    assert_eq!(config_events.len(), 1);
    assert_eq!(config_events[0].object_id.as_deref(), Some("local-dev"));

    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = std::fs::remove_file(&path);
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn query_matches_legacy_and_canonical_tool_and_decision_aliases() {
    let path = temp_db("tool_decision_aliases");
    let conn = open_database(&path).expect("should open");
    MigrationRegistry::new()
        .run_all(&conn)
        .expect("migrations should run");

    let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

    repo.append_extended(AppendAuditEventExtended {
        actor_id: "reviewer-a",
        tool_id: "approve_execution",
        decision: "allow",
        reason: None,
        profile_id: None,
        classification: None,
        duration_ms: None,
        created_at_epoch_ms: 1000,
        level: None,
        category: None,
        action: Some("approve_execution"),
        outcome: Some("allow"),
        actor_type: None,
        source_id: None,
        summary: None,
        connection_id: None,
        database_name: None,
        driver_id: None,
        object_type: None,
        object_id: None,
        details_json: None,
        error_code: None,
        error_message: None,
        session_id: None,
        correlation_id: None,
    })
    .expect("legacy insert should succeed");

    repo.append_extended(AppendAuditEventExtended {
        actor_id: "reviewer-b",
        tool_id: "",
        decision: "",
        reason: None,
        profile_id: None,
        classification: None,
        duration_ms: None,
        created_at_epoch_ms: 1001,
        level: Some("info"),
        category: Some("mcp"),
        action: Some("mcp_approve_execution"),
        outcome: Some("success"),
        actor_type: Some("user"),
        source_id: Some("mcp"),
        summary: Some("Approved pending execution"),
        connection_id: Some("conn-1"),
        database_name: None,
        driver_id: None,
        object_type: Some("pending_execution"),
        object_id: Some("pending-1"),
        details_json: Some("{}"),
        error_code: None,
        error_message: None,
        session_id: None,
        correlation_id: None,
    })
    .expect("canonical insert should succeed");

    repo.append_extended(AppendAuditEventExtended {
        actor_id: "reviewer-c",
        tool_id: "",
        decision: "",
        reason: Some("unsafe change"),
        profile_id: None,
        classification: None,
        duration_ms: None,
        created_at_epoch_ms: 1002,
        level: Some("warn"),
        category: Some("mcp"),
        action: Some("mcp_reject_execution"),
        outcome: Some("failure"),
        actor_type: Some("mcp_client"),
        source_id: Some("mcp"),
        summary: Some("Rejected pending execution"),
        connection_id: Some("conn-1"),
        database_name: None,
        driver_id: None,
        object_type: Some("pending_execution"),
        object_id: Some("pending-2"),
        details_json: Some("{}"),
        error_code: Some("rejected"),
        error_message: Some("unsafe change"),
        session_id: None,
        correlation_id: None,
    })
    .expect("canonical reject insert should succeed");

    let legacy_query = repo
        .query(&AuditQueryFilter {
            tool_id: Some("approve_execution".to_string()),
            decision: Some("allow".to_string()),
            ..Default::default()
        })
        .expect("legacy query should succeed");
    assert_eq!(legacy_query.len(), 2);

    let canonical_query = repo
        .query(&AuditQueryFilter {
            tool_id: Some("mcp_approve_execution".to_string()),
            decision: Some("success".to_string()),
            ..Default::default()
        })
        .expect("canonical query should succeed");
    assert_eq!(canonical_query.len(), 2);

    let deny_query = repo
        .query(&AuditQueryFilter {
            decision: Some("deny".to_string()),
            ..Default::default()
        })
        .expect("deny query should succeed");
    assert_eq!(deny_query.len(), 1);
    assert!(
        deny_query
            .iter()
            .all(|event| event.action.as_deref() == Some("mcp_reject_execution"))
    );

    let failure_query = repo
        .query(&AuditQueryFilter {
            decision: Some("failure".to_string()),
            ..Default::default()
        })
        .expect("failure query should succeed");
    assert!(failure_query.is_empty());

    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = std::fs::remove_file(&path);
}

// --- Helper used by aggregate tests ---

fn insert_event(
    repo: &AuditRepository,
    ts_ms: i64,
    category: Option<&str>,
    outcome: Option<&str>,
    level: Option<&str>,
) {
    repo.append_extended(AppendAuditEventExtended {
        actor_id: "test",
        tool_id: "test_tool",
        decision: "allow",
        reason: None,
        profile_id: None,
        classification: None,
        duration_ms: None,
        created_at_epoch_ms: ts_ms,
        level,
        category,
        action: Some("test_action"),
        outcome,
        actor_type: Some("user"),
        source_id: Some("local"),
        summary: Some("test event"),
        connection_id: None,
        database_name: None,
        driver_id: None,
        object_type: None,
        object_id: None,
        details_json: None,
        error_code: None,
        error_message: None,
        session_id: None,
        correlation_id: None,
    })
    .expect("insert should succeed");
}

#[test]
fn group_column_names() {
    assert_eq!(AuditGroupColumn::Category.column(), "category");
    assert_eq!(AuditGroupColumn::Outcome.column(), "outcome");
    assert_eq!(AuditGroupColumn::Level.column(), "level");
}

#[test]
fn aggregate_zero_bucket_returns_error() {
    let path = temp_db("aggregate_zero_bucket");
    let conn = open_database(&path).expect("should open");
    MigrationRegistry::new()
        .run_all(&conn)
        .expect("migrations should run");

    let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

    let params = AuditAggregateParams {
        bucket_ms: 0,
        group_by: AuditGroupColumn::Category,
        filter: AuditQueryFilter::default(),
    };

    let err = repo
        .aggregate(&params)
        .expect_err("should reject bucket_ms <= 0");
    assert!(
        matches!(err, RepositoryError::Validation(_)),
        "expected Validation variant, got {:?}",
        err
    );

    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = std::fs::remove_file(&path);
}

#[test]
fn aggregate_empty_result() {
    let path = temp_db("aggregate_empty");
    let conn = open_database(&path).expect("should open");
    MigrationRegistry::new()
        .run_all(&conn)
        .expect("migrations should run");

    let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

    let params = AuditAggregateParams {
        bucket_ms: 60_000,
        group_by: AuditGroupColumn::Category,
        filter: AuditQueryFilter {
            start_epoch_ms: Some(9_000_000_000),
            ..Default::default()
        },
    };

    let results = repo.aggregate(&params).expect("aggregate should succeed");
    assert!(results.is_empty());

    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = std::fs::remove_file(&path);
}

#[test]
fn aggregate_buckets_by_category() {
    let path = temp_db("aggregate_buckets_category");
    let conn = open_database(&path).expect("should open");
    MigrationRegistry::new()
        .run_all(&conn)
        .expect("migrations should run");

    let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

    // bucket_ms = 60_000; bucket 0 = ts [0, 60_000), bucket 1 = ts [60_000, 120_000)
    // Insert 3 events in bucket 0 (category=query)
    insert_event(&repo, 0, Some("query"), Some("success"), Some("info"));
    insert_event(&repo, 10_000, Some("query"), Some("success"), Some("info"));
    insert_event(&repo, 50_000, Some("query"), Some("success"), Some("info"));

    // Insert 2 events in bucket 1 (category=connection)
    insert_event(
        &repo,
        60_000,
        Some("connection"),
        Some("success"),
        Some("info"),
    );
    insert_event(
        &repo,
        90_000,
        Some("connection"),
        Some("success"),
        Some("info"),
    );

    let params = AuditAggregateParams {
        bucket_ms: 60_000,
        group_by: AuditGroupColumn::Category,
        filter: AuditQueryFilter::default(),
    };

    let results = repo.aggregate(&params).expect("aggregate should succeed");

    assert_eq!(results.len(), 2);
    assert_eq!(results[0], (0, "query".to_string(), 3));
    assert_eq!(results[1], (60_000, "connection".to_string(), 2));

    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = std::fs::remove_file(&path);
}

#[test]
fn aggregate_null_group_becomes_unknown() {
    let path = temp_db("aggregate_null_group");
    let conn = open_database(&path).expect("should open");
    MigrationRegistry::new()
        .run_all(&conn)
        .expect("migrations should run");

    let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

    // NULL category — should appear as "unknown"
    insert_event(&repo, 0, None, Some("success"), Some("info"));
    insert_event(&repo, 1_000, None, Some("success"), Some("info"));

    let params = AuditAggregateParams {
        bucket_ms: 60_000,
        group_by: AuditGroupColumn::Category,
        filter: AuditQueryFilter::default(),
    };

    let results = repo.aggregate(&params).expect("aggregate should succeed");

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].1, "unknown");
    assert_eq!(results[0].2, 2);

    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = std::fs::remove_file(&path);
}

#[test]
fn aggregate_time_filter() {
    let path = temp_db("aggregate_time_filter");
    let conn = open_database(&path).expect("should open");
    MigrationRegistry::new()
        .run_all(&conn)
        .expect("migrations should run");

    let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

    insert_event(&repo, 100, Some("query"), Some("success"), Some("info"));
    insert_event(&repo, 200, Some("query"), Some("success"), Some("info"));
    insert_event(&repo, 300, Some("query"), Some("success"), Some("info"));

    // Only the event at ts=200 should match [150, 250]
    let params = AuditAggregateParams {
        bucket_ms: 1_000,
        group_by: AuditGroupColumn::Category,
        filter: AuditQueryFilter {
            start_epoch_ms: Some(150),
            end_epoch_ms: Some(250),
            ..Default::default()
        },
    };

    let results = repo.aggregate(&params).expect("aggregate should succeed");

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].2, 1);

    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = std::fs::remove_file(&path);
}

#[test]
fn aggregate_group_by_outcome() {
    let path = temp_db("aggregate_group_by_outcome");
    let conn = open_database(&path).expect("should open");
    MigrationRegistry::new()
        .run_all(&conn)
        .expect("migrations should run");

    let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

    insert_event(&repo, 0, Some("query"), Some("success"), Some("info"));
    insert_event(&repo, 1_000, Some("query"), Some("failure"), Some("error"));
    // NULL outcome -> "unknown"
    insert_event(&repo, 2_000, Some("query"), None, Some("info"));

    let params = AuditAggregateParams {
        bucket_ms: 60_000,
        group_by: AuditGroupColumn::Outcome,
        filter: AuditQueryFilter::default(),
    };

    let results = repo.aggregate(&params).expect("aggregate should succeed");

    assert_eq!(results.len(), 3);

    // Results are ordered by bucket_ms ASC, group_label ASC.
    // All events fall in bucket 0; labels sorted: "failure", "success", "unknown".
    let labels: Vec<&str> = results.iter().map(|(_, l, _)| l.as_str()).collect();
    assert!(labels.contains(&"success"));
    assert!(labels.contains(&"failure"));
    assert!(labels.contains(&"unknown"));

    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = std::fs::remove_file(&path);
}

#[test]
fn aggregate_group_by_level() {
    let path = temp_db("aggregate_group_by_level");
    let conn = open_database(&path).expect("should open");
    MigrationRegistry::new()
        .run_all(&conn)
        .expect("migrations should run");

    let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

    insert_event(&repo, 0, Some("query"), Some("success"), Some("info"));
    insert_event(&repo, 1_000, Some("query"), Some("failure"), Some("error"));
    insert_event(&repo, 2_000, Some("query"), Some("success"), Some("warn"));

    let params = AuditAggregateParams {
        bucket_ms: 60_000,
        group_by: AuditGroupColumn::Level,
        filter: AuditQueryFilter::default(),
    };

    let results = repo.aggregate(&params).expect("aggregate should succeed");

    assert_eq!(results.len(), 3);

    let labels: Vec<&str> = results.iter().map(|(_, l, _)| l.as_str()).collect();
    assert!(labels.contains(&"info"));
    assert!(labels.contains(&"error"));
    assert!(labels.contains(&"warn"));

    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = std::fs::remove_file(&path);
}

#[test]
fn aggregate_ordering_ascending() {
    let path = temp_db("aggregate_ordering");
    let conn = open_database(&path).expect("should open");
    MigrationRegistry::new()
        .run_all(&conn)
        .expect("migrations should run");

    let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

    // Insert in reverse order to verify sorting is by bucket_ms ASC.
    insert_event(&repo, 120_000, Some("query"), Some("success"), Some("info"));
    insert_event(&repo, 60_000, Some("query"), Some("success"), Some("info"));
    insert_event(&repo, 0, Some("query"), Some("success"), Some("info"));

    let params = AuditAggregateParams {
        bucket_ms: 60_000,
        group_by: AuditGroupColumn::Category,
        filter: AuditQueryFilter::default(),
    };

    let results = repo.aggregate(&params).expect("aggregate should succeed");

    assert_eq!(results.len(), 3);
    assert_eq!(results[0].0, 0);
    assert_eq!(results[1].0, 60_000);
    assert_eq!(results[2].0, 120_000);

    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = std::fs::remove_file(&path);
}

mod write_deadline {
    use std::sync::Mutex;
    use std::time::{Duration, Instant};

    use rusqlite::Connection;

    use super::super::{AppendAuditEventExtended, AuditRepository, DEFAULT_WRITE_DEADLINE};

    fn minimal_event(created_at_epoch_ms: i64) -> AppendAuditEventExtended<'static> {
        AppendAuditEventExtended {
            actor_id: "writer",
            tool_id: "t",
            decision: "allow",
            reason: None,
            profile_id: None,
            classification: None,
            duration_ms: None,
            created_at_epoch_ms,
            level: None,
            category: None,
            action: None,
            outcome: None,
            actor_type: None,
            source_id: None,
            summary: None,
            connection_id: None,
            database_name: None,
            driver_id: None,
            object_type: None,
            object_id: None,
            details_json: None,
            error_code: None,
            error_message: None,
            session_id: None,
            correlation_id: None,
        }
    }

    const DEADLINE: Duration = Duration::from_millis(800);
    const CALLERS_BOUND: Duration = Duration::from_millis(2_000);

    struct Fixture {
        _directory: tempfile::TempDir,
        path: std::path::PathBuf,
        repository: AuditRepository,
    }

    fn fixture() -> Fixture {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("audit.db");
        let repository = AuditRepository::open_at(&path)
            .unwrap()
            .with_write_deadline(DEADLINE);

        Fixture {
            _directory: directory,
            path,
            repository,
        }
    }

    fn hold_write_lock(path: &std::path::Path) -> Connection {
        let holder = Connection::open(path).unwrap();
        holder.execute_batch("BEGIN IMMEDIATE").unwrap();
        holder
    }

    /// Runs `write` as a caller that gives up after `CALLERS_BOUND`, the way the
    /// daemon bounds a write on the blocking pool, and returns whether it
    /// finished with an error inside that bound.
    fn fails_within_the_callers_bound<T: Send + 'static>(
        write: impl FnOnce() -> Result<T, crate::error::RepositoryError> + Send + 'static,
    ) -> Duration {
        let (sender, receiver) = std::sync::mpsc::channel();
        let started = Instant::now();

        std::thread::spawn(move || {
            sender.send(write().map(|_| ())).unwrap();
        });

        let outcome = receiver
            .recv_timeout(CALLERS_BOUND)
            .expect("the write gave up before its caller's bound");
        assert!(outcome.is_err(), "the write cannot commit while locked");

        started.elapsed()
    }

    #[test]
    fn the_default_deadline_is_no_longer_than_the_daemons_write_bound() {
        assert!(DEFAULT_WRITE_DEADLINE <= Duration::from_secs(6));
    }

    #[test]
    fn an_append_gives_up_before_its_callers_bound_and_never_commits_late() {
        let fixture = fixture();
        let holder = hold_write_lock(&fixture.path);

        let repository = fixture.repository.clone();
        let elapsed =
            fails_within_the_callers_bound(move || repository.append_extended(minimal_event(1)));

        assert!(
            elapsed >= DEADLINE - Duration::from_millis(100),
            "{elapsed:?}"
        );

        holder.execute_batch("COMMIT").unwrap();
        std::thread::sleep(Duration::from_millis(500));

        assert_eq!(fixture.repository.count().unwrap(), 0, "no late commit");
    }

    #[test]
    fn a_purge_gives_up_before_its_callers_bound_and_deletes_nothing_late() {
        let fixture = fixture();
        fixture
            .repository
            .append_extended(minimal_event(1))
            .unwrap();
        let holder = hold_write_lock(&fixture.path);

        let repository = fixture.repository.clone();
        fails_within_the_callers_bound(move || repository.delete_older_than(i64::MAX, 10));

        holder.execute_batch("COMMIT").unwrap();
        std::thread::sleep(Duration::from_millis(500));

        assert_eq!(fixture.repository.count().unwrap(), 1, "no late purge");
    }

    #[test]
    fn a_clear_gives_up_before_its_callers_bound_and_deletes_nothing_late() {
        let fixture = fixture();
        fixture
            .repository
            .append_extended(minimal_event(1))
            .unwrap();
        let holder = hold_write_lock(&fixture.path);

        let repository = fixture.repository.clone();
        fails_within_the_callers_bound(move || repository.clear());

        holder.execute_batch("COMMIT").unwrap();
        std::thread::sleep(Duration::from_millis(500));

        assert_eq!(fixture.repository.count().unwrap(), 1, "no late clear");
    }

    #[test]
    fn a_write_that_waited_leaves_the_connection_busy_timeout_as_it_was() {
        let fixture = fixture();
        let holder = hold_write_lock(&fixture.path);

        assert!(
            fixture
                .repository
                .append_extended(minimal_event(1))
                .is_err()
        );
        holder.execute_batch("COMMIT").unwrap();

        let timeout: i64 = fixture
            .repository
            .locked_connection()
            .unwrap()
            .query_row("PRAGMA busy_timeout", [], |row| row.get(0))
            .unwrap();
        assert_eq!(timeout, 5_000);
    }

    static LOGGED: Mutex<Vec<(std::thread::ThreadId, String)>> = Mutex::new(Vec::new());

    struct CapturingLogger;

    impl log::Log for CapturingLogger {
        fn enabled(&self, _metadata: &log::Metadata<'_>) -> bool {
            true
        }

        fn log(&self, record: &log::Record<'_>) {
            LOGGED
                .lock()
                .unwrap()
                .push((std::thread::current().id(), record.args().to_string()));
        }

        fn flush(&self) {}
    }

    #[test]
    fn a_waiting_write_logs_once_when_it_starts_waiting_and_once_when_it_gives_up() {
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = log::set_logger(&CapturingLogger);
        log::set_max_level(log::LevelFilter::Warn);

        let fixture = fixture();
        let holder = hold_write_lock(&fixture.path);

        assert!(
            fixture
                .repository
                .append_extended(minimal_event(1))
                .is_err()
        );
        holder.execute_batch("COMMIT").unwrap();

        let current = std::thread::current().id();
        let messages: Vec<String> = LOGGED
            .lock()
            .unwrap()
            .iter()
            .filter(|(thread, _)| *thread == current)
            .map(|(_, message)| message.clone())
            .collect();

        let waiting: Vec<_> = messages
            .iter()
            .filter(|message| message.starts_with("audit write waiting for the database lock"))
            .collect();
        let gave_up: Vec<_> = messages
            .iter()
            .filter(|message| {
                message.starts_with("audit write gave up waiting for the database lock")
            })
            .collect();

        assert_eq!(waiting.len(), 1, "{messages:?}");
        assert!(waiting[0].contains("an audit row append"), "{waiting:?}");
        assert_eq!(gave_up.len(), 1, "{messages:?}");
        assert!(gave_up[0].contains("an audit row append"), "{gave_up:?}");
    }
}
