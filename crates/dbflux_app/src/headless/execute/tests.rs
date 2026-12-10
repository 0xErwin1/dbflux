use dbflux_core::{
    ConnectionEnvironment, ConnectionProfile, DbConfig, EnvironmentCatalog, EnvironmentRef,
    EnvironmentRefusal, EnvironmentRule, MutationPolicy, QueryRequest, ReadOnlyEnforcement, Value,
};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::repositories::audit::{AuditEventDto, AuditQueryFilter};
use uuid::Uuid;

use super::gate::gate_statement;
use super::{ExecuteError, ExecuteMode, ExecuteRequest, PolicyRefusal, execute};
use crate::AppState;
use crate::headless::{HeadlessConnectOptions, connect, open_app_state_with_runtime};

fn connected_state(read_only: bool) -> (AppState, Uuid) {
    connected_state_with(read_only, |_| {})
}

fn connected_state_with(
    read_only: bool,
    configure: impl FnOnce(&mut ConnectionProfile),
) -> (AppState, Uuid) {
    let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
    let mut state = open_app_state_with_runtime(runtime).expect("headless app state");
    state.audit_service().set_enabled(true);

    let path = state
        .storage_runtime()
        .temp_root()
        .expect("in-memory runtime owns a temp root")
        .join("execute.sqlite");
    let mut profile = ConnectionProfile::new(
        "local",
        DbConfig::SQLite {
            path,
            connection_id: None,
        },
    );
    profile.read_only_flag = read_only;
    configure(&mut profile);
    let id = profile.id;
    state.add_profile_in_folder(profile, None);
    connect(&mut state, id, &HeadlessConnectOptions::default()).expect("sqlite connects");

    if !read_only {
        run_directly(
            &state,
            id,
            "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)",
        );
        run_directly(&state, id, "INSERT INTO t (name) VALUES ('a'), ('b')");
    }

    (state, id)
}

fn run_directly(state: &AppState, id: Uuid, sql: &str) -> dbflux_core::QueryResult {
    state
        .connections()
        .get(&id)
        .expect("connected")
        .connection
        .execute(&QueryRequest::new(sql))
        .expect("direct statement runs")
}

fn row_count(state: &AppState, id: Uuid) -> i64 {
    let result = run_directly(state, id, "SELECT COUNT(*) FROM t");
    match result.rows[0][0] {
        Value::Int(count) => count,
        ref other => panic!("unexpected count value {other:?}"),
    }
}

fn query_events(state: &AppState) -> Vec<AuditEventDto> {
    let mut events: Vec<_> = state
        .storage_runtime()
        .audit()
        .expect("audit repository")
        .query(&AuditQueryFilter::default())
        .expect("query audit")
        .into_iter()
        .filter(|event| event.category.as_deref() == Some("query"))
        .collect();
    events.sort_by_key(|event| event.id);
    events
}

fn actions(state: &AppState) -> Vec<String> {
    query_events(state)
        .into_iter()
        .filter_map(|event| event.action)
        .collect()
}

fn statement(text: &str) -> ExecuteRequest {
    ExecuteRequest {
        text: text.to_string(),
        mode: ExecuteMode::Statement,
        confirm_dangerous: false,
    }
}

fn script(text: &str) -> ExecuteRequest {
    ExecuteRequest {
        text: text.to_string(),
        mode: ExecuteMode::Script,
        confirm_dangerous: false,
    }
}

#[test]
fn read_query_returns_rows_and_records_one_audit_event() {
    let (state, id) = connected_state(false);

    let outcome =
        execute(&state, id, &statement("SELECT name FROM t ORDER BY id")).expect("read runs");

    assert_eq!(outcome.results.len(), 1);
    assert_eq!(outcome.results[0].text, "SELECT name FROM t ORDER BY id");
    assert_eq!(outcome.results[0].result.rows.len(), 2);

    let events = query_events(&state);
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event.action.as_deref(), Some("query_execute"));
    assert_eq!(event.outcome.as_deref(), Some("success"));
    assert_eq!(
        event.connection_id.as_deref(),
        Some(id.to_string().as_str())
    );
    assert_eq!(event.driver_id.as_deref(), Some("sqlite"));
    assert_eq!(event.actor_type.as_deref(), Some("user"));
    assert_eq!(event.source_id.as_deref(), Some("local"));
    assert!(event.duration_ms.is_some());
    assert!(
        event
            .details_json
            .as_deref()
            .is_some_and(|details| details.contains("[FINGERPRINT:"))
    );
}

#[test]
fn write_on_a_read_only_profile_is_refused_and_audited() {
    let (state, id) = connected_state(true);

    let error = execute(&state, id, &statement("CREATE TABLE t (id INTEGER)"))
        .expect_err("read-only refuses writes");

    assert!(error.is_policy_refusal());
    assert!(matches!(
        error,
        ExecuteError::Policy {
            statement_index: 0,
            refusal: PolicyRefusal::ReadOnly
        }
    ));
    let tables = run_directly(
        &state,
        id,
        "SELECT name FROM sqlite_master WHERE name = 't'",
    );
    assert!(tables.rows.is_empty());

    let events = query_events(&state);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].action.as_deref(), Some("query_execute_failed"));
    assert_eq!(events[0].outcome.as_deref(), Some("failure"));
    assert!(
        events[0]
            .error_message
            .as_deref()
            .is_some_and(|message| message.contains("read-only"))
    );
}

#[test]
fn approval_required_profile_refuses_a_write_but_allows_a_read() {
    let (mut state, id) = connected_state(false);
    state
        .connections_mut()
        .get_mut(&id)
        .expect("connected")
        .mutation_policy = MutationPolicy::ApprovalRequired;

    let error = execute(
        &state,
        id,
        &statement("UPDATE t SET name = 'x' WHERE id = 1"),
    )
    .expect_err("approval is required");

    assert!(matches!(
        error,
        ExecuteError::Policy {
            refusal: PolicyRefusal::ApprovalRequired,
            ..
        }
    ));
    assert_eq!(actions(&state), vec!["query_execute_failed".to_string()]);

    execute(&state, id, &statement("SELECT * FROM t")).expect("reads stay allowed");
}

#[test]
fn delete_without_where_needs_confirmation() {
    let (state, id) = connected_state(false);

    let error = execute(&state, id, &statement("DELETE FROM t")).expect_err("not confirmed");

    assert!(matches!(
        error,
        ExecuteError::Policy {
            refusal: PolicyRefusal::DangerousNotConfirmed { .. },
            ..
        }
    ));
    assert_eq!(row_count(&state, id), 2);
    assert_eq!(actions(&state), vec!["query_execute_failed".to_string()]);
}

#[test]
fn confirmed_dangerous_statement_runs_and_audits_the_confirmation() {
    let (state, id) = connected_state(false);
    let request = ExecuteRequest {
        confirm_dangerous: true,
        ..statement("DELETE FROM t")
    };

    execute(&state, id, &request).expect("confirmed delete runs");

    assert_eq!(row_count(&state, id), 0);
    assert_eq!(
        actions(&state),
        vec![
            "dangerous_query_confirmed".to_string(),
            "query_execute".to_string()
        ]
    );
}

#[test]
fn script_with_a_refused_statement_runs_nothing() {
    let (state, id) = connected_state(false);

    let error = execute(
        &state,
        id,
        &script(
            "INSERT INTO t (name) VALUES ('c'); DELETE FROM t; INSERT INTO t (name) VALUES ('d')",
        ),
    )
    .expect_err("the middle statement is refused");

    assert!(matches!(
        error,
        ExecuteError::Policy {
            statement_index: 1,
            ..
        }
    ));
    assert_eq!(row_count(&state, id), 2);
    assert_eq!(actions(&state), vec!["query_execute_failed".to_string()]);
}

#[test]
fn script_stops_at_the_first_failing_statement() {
    let (state, id) = connected_state(false);

    let error = execute(
        &state,
        id,
        &script(
            "INSERT INTO t (name) VALUES ('c'); INSERT INTO missing VALUES (1); INSERT INTO t (name) VALUES ('d')",
        ),
    )
    .expect_err("the second statement fails");

    assert!(error.is_query_failure());
    assert_eq!(error.statement_index(), Some(1));
    match &error {
        ExecuteError::Query { completed, .. } => assert_eq!(completed.len(), 1),
        other => panic!("unexpected error {other:?}"),
    }
    assert_eq!(row_count(&state, id), 3);
    assert_eq!(
        actions(&state),
        vec![
            "query_execute".to_string(),
            "query_execute_failed".to_string()
        ]
    );
}

#[test]
fn script_runs_every_statement_in_order() {
    let (state, id) = connected_state(false);

    let outcome = execute(
        &state,
        id,
        &script("INSERT INTO t (name) VALUES ('c'); SELECT COUNT(*) FROM t;"),
    )
    .expect("script runs");

    assert_eq!(outcome.results.len(), 2);
    assert_eq!(outcome.results[1].result.rows[0][0], Value::Int(3));
}

#[test]
fn unconnected_profile_is_a_configuration_error() {
    let (state, _) = connected_state(false);

    let error = execute(&state, Uuid::new_v4(), &statement("SELECT 1")).expect_err("not connected");

    assert!(error.is_configuration_error());
    assert!(state.connections().len() == 1);
    assert!(actions(&state).is_empty());
}

#[test]
fn blank_text_is_a_configuration_error() {
    let (state, id) = connected_state(false);

    let error = execute(&state, id, &script("  ;  ")).expect_err("nothing to run");

    assert!(matches!(error, ExecuteError::EmptyRequest));
    assert!(error.is_configuration_error());
}

fn confirm_scripts_as_a_whole(state: &mut AppState) {
    let mut settings = state.general_settings().clone();
    settings.confirm_dangerous_queries = true;
    settings.dangerous_requires_where = false;
    settings.dangerous_requires_preview = false;
    state.update_general_settings(settings);
}

#[test]
fn script_the_gui_would_confirm_as_a_whole_is_refused_without_confirmation() {
    let (mut state, id) = connected_state(false);
    confirm_scripts_as_a_whole(&mut state);

    let error = execute(&state, id, &script("DELETE FROM t; SELECT 1"))
        .expect_err("the script as a whole needs confirmation");

    assert!(error.is_policy_refusal(), "{error:?}");
    assert!(
        matches!(error, ExecuteError::ScriptPolicy { .. }),
        "{error:?}"
    );
    assert_eq!(error.statement_index(), None);
    assert_eq!(row_count(&state, id), 2);
    assert_eq!(actions(&state), vec!["query_execute_failed".to_string()]);
}

#[test]
fn script_the_gui_would_confirm_as_a_whole_runs_with_confirmation() {
    let (mut state, id) = connected_state(false);
    confirm_scripts_as_a_whole(&mut state);
    let mut request = script("DELETE FROM t; SELECT 1");
    request.confirm_dangerous = true;

    let outcome = execute(&state, id, &request).expect("confirmed script runs");

    assert_eq!(outcome.results.len(), 2);
    assert_eq!(row_count(&state, id), 0);
    assert_eq!(
        actions(&state),
        vec![
            "dangerous_query_confirmed".to_string(),
            "query_execute".to_string(),
            "query_execute".to_string()
        ]
    );
}

#[test]
fn a_single_statement_script_is_gated_like_a_statement() {
    let (mut state, id) = connected_state(false);
    confirm_scripts_as_a_whole(&mut state);

    let outcome = execute(&state, id, &script("SELECT 1")).expect("one read runs");

    assert_eq!(outcome.results.len(), 1);
    assert_eq!(actions(&state), vec!["query_execute".to_string()]);
}

#[test]
fn a_semicolon_inside_a_comment_does_not_make_a_script_dangerous() {
    let (state, id) = connected_state(false);

    let outcome = execute(
        &state,
        id,
        &script("SELECT 1; SELECT 2 /* ; DROP TABLE t; */"),
    )
    .expect("the comment hides no statement");

    assert_eq!(outcome.results.len(), 2);
    assert_eq!(row_count(&state, id), 2);
}

fn restrict(state: &mut AppState, id: Uuid, policy: MutationPolicy) {
    let connected = state.connections_mut().get_mut(&id).expect("connected");
    connected.mutation_policy = policy;
    connected.read_only_reason = Some(dbflux_core::ReadOnlyReason::ProfileSetting);
}

fn gate_enforcement(state: &AppState, id: Uuid, sql: &str) -> ReadOnlyEnforcement {
    let connected = state.connections().get(&id).expect("connected");
    let Ok(cleared) = gate_statement(state, id, connected, sql, false) else {
        panic!("{sql} should pass the gate");
    };
    cleared.read_only
}

#[test]
fn a_read_admitted_under_a_restricting_policy_requires_read_only_enforcement() {
    for policy in [MutationPolicy::ReadOnly, MutationPolicy::ApprovalRequired] {
        let (mut state, id) = connected_state(false);
        restrict(&mut state, id, policy);

        assert_eq!(
            gate_enforcement(&state, id, "SELECT * FROM t"),
            ReadOnlyEnforcement::Required,
            "{policy:?}"
        );
    }
}

#[test]
fn a_read_on_an_unrestricted_profile_is_sent_without_enforcement() {
    let (state, id) = connected_state(false);

    assert_eq!(
        gate_enforcement(&state, id, "SELECT * FROM t"),
        ReadOnlyEnforcement::None
    );
}

#[test]
fn an_ordinary_read_on_a_read_only_profile_still_runs() {
    let (state, id) = connected_state(true);

    let outcome = execute(&state, id, &statement("SELECT 1")).expect("the read runs");

    assert_eq!(outcome.results[0].result.rows, vec![vec![Value::Int(1)]]);
}

/// A writable production connection whose environment carries `rule` and whose
/// profile carries `profile_override`.
fn environment_state(
    rule: EnvironmentRule,
    profile_override: Option<EnvironmentRule>,
) -> (AppState, Uuid) {
    let (mut state, id) = connected_state_with(false, |profile| {
        profile.environment = Some(ConnectionEnvironment::Production);
        profile.environment_rule_override = profile_override;
    });
    let mut catalog = EnvironmentCatalog::default();
    catalog.set_rule(
        EnvironmentRef::BuiltIn(ConnectionEnvironment::Production),
        rule,
    );
    state.set_environment_catalog(catalog);
    (state, id)
}

fn table_exists(state: &AppState, id: Uuid, name: &str) -> bool {
    !run_directly(
        state,
        id,
        &format!("SELECT name FROM sqlite_master WHERE name = '{name}'"),
    )
    .rows
    .is_empty()
}

#[test]
fn a_read_only_environment_refuses_a_write_and_nothing_runs() {
    let (state, id) = environment_state(EnvironmentRule::ReadOnly, None);

    let error = execute(&state, id, &statement("INSERT INTO t (name) VALUES ('c')"))
        .expect_err("the environment refuses writes");

    assert!(matches!(
        error,
        ExecuteError::Policy {
            statement_index: 0,
            refusal: PolicyRefusal::Environment(EnvironmentRefusal::ReadOnly)
        }
    ));
    assert_eq!(row_count(&state, id), 2);
    assert!(error.to_string().contains("environment rule is read-only"));
}

#[test]
fn a_read_only_environment_still_runs_a_read() {
    let (state, id) = environment_state(EnvironmentRule::ReadOnly, None);

    execute(&state, id, &statement("SELECT * FROM t")).expect("reads are not gated");
}

#[test]
fn a_destructive_block_refuses_a_drop_but_lets_a_plain_write_run() {
    let (state, id) = environment_state(EnvironmentRule::BlockDestructive, None);

    let error = execute(&state, id, &statement("DROP TABLE t")).expect_err("drop is blocked");

    assert!(matches!(
        error,
        ExecuteError::Policy {
            refusal: PolicyRefusal::Environment(EnvironmentRefusal::DestructiveBlocked),
            ..
        }
    ));
    assert!(table_exists(&state, id, "t"));

    execute(&state, id, &statement("INSERT INTO t (name) VALUES ('c')")).expect("writes run");
    assert_eq!(row_count(&state, id), 3);
}

#[test]
fn a_typed_confirmation_environment_refuses_a_write_even_when_dangerous_is_confirmed() {
    let (state, id) = environment_state(EnvironmentRule::TypedConfirmation, None);
    let mut request = statement("DELETE FROM t");
    request.confirm_dangerous = true;

    let error = execute(&state, id, &request).expect_err("no human can type the confirmation");

    assert!(matches!(
        error,
        ExecuteError::Policy {
            refusal: PolicyRefusal::EnvironmentConfirmationRequired,
            ..
        }
    ));
    assert_eq!(row_count(&state, id), 2);
}

#[test]
fn an_approval_environment_refuses_a_write() {
    let (state, id) = environment_state(EnvironmentRule::RequireApproval, None);

    let error = execute(&state, id, &statement("INSERT INTO t (name) VALUES ('c')"))
        .expect_err("a headless run cannot obtain approval");

    assert!(matches!(
        error,
        ExecuteError::Policy {
            refusal: PolicyRefusal::EnvironmentApprovalRequired,
            ..
        }
    ));
    assert_eq!(row_count(&state, id), 2);
}

#[test]
fn a_warn_only_environment_runs_the_write() {
    let (state, id) = environment_state(EnvironmentRule::WarnOnly, None);

    execute(&state, id, &statement("INSERT INTO t (name) VALUES ('c')")).expect("warn runs");

    assert_eq!(row_count(&state, id), 3);
}

#[test]
fn a_profile_override_tightens_an_environment_without_a_rule() {
    let (state, id) = environment_state(EnvironmentRule::None, Some(EnvironmentRule::ReadOnly));

    let error = execute(&state, id, &statement("INSERT INTO t (name) VALUES ('c')"))
        .expect_err("the override refuses");

    assert!(error.is_policy_refusal());
    assert_eq!(row_count(&state, id), 2);
}

#[test]
fn a_refused_statement_in_a_script_stops_every_statement() {
    let (state, id) = environment_state(EnvironmentRule::ReadOnly, None);

    let error = execute(
        &state,
        id,
        &script("SELECT 1; INSERT INTO t (name) VALUES ('c')"),
    )
    .expect_err("the second statement is refused");

    assert!(matches!(
        error,
        ExecuteError::Policy {
            statement_index: 1,
            ..
        }
    ));
    assert_eq!(row_count(&state, id), 2);
}

#[test]
fn an_environment_without_a_rule_behaves_as_before() {
    let (state, id) = environment_state(EnvironmentRule::None, None);

    execute(&state, id, &statement("INSERT INTO t (name) VALUES ('c')")).expect("write runs");
    let mut drop = statement("DROP TABLE t");
    drop.confirm_dangerous = true;
    execute(&state, id, &drop).expect("drop runs as before");

    assert!(!table_exists(&state, id, "t"));
}

#[test]
fn an_override_saved_while_connected_applies_to_the_next_statement() {
    let (mut state, id) = environment_state(EnvironmentRule::None, None);
    execute(&state, id, &statement("INSERT INTO t (name) VALUES ('c')")).expect("write runs");

    state
        .profiles_mut()
        .iter_mut()
        .find(|profile| profile.id == id)
        .expect("saved profile")
        .environment_rule_override = Some(EnvironmentRule::ReadOnly);

    let error = execute(&state, id, &statement("INSERT INTO t (name) VALUES ('d')"))
        .expect_err("the saved override refuses");

    assert!(error.is_policy_refusal());
    assert_eq!(row_count(&state, id), 3);
}

fn details_of(event: &AuditEventDto) -> serde_json::Value {
    serde_json::from_str(event.details_json.as_deref().expect("details")).expect("json details")
}

fn last_query_details(state: &AppState) -> serde_json::Value {
    details_of(query_events(state).last().expect("a query event"))
}

#[test]
fn a_query_event_records_the_built_in_environment() {
    let (state, id) = environment_state(EnvironmentRule::None, None);

    execute(&state, id, &statement("INSERT INTO t (name) VALUES ('c')")).expect("write runs");

    let details = last_query_details(&state);
    assert_eq!(details["environment"], "production");
    assert_eq!(details["environment_name"], "Production");
    assert!(details.get("environment_rule").is_none());
    assert!(details.get("environment_decision").is_none());
}

#[test]
fn a_query_event_records_a_custom_environment() {
    let custom = Uuid::new_v4();
    let (mut state, id) = connected_state_with(false, |profile| {
        profile.custom_environment_id = Some(custom);
    });
    let mut catalog = EnvironmentCatalog::default();
    catalog.upsert_custom(
        custom,
        "QA".to_string(),
        dbflux_core::EnvironmentTone::Neutral,
        EnvironmentRule::None,
    );
    state.set_environment_catalog(catalog);

    execute(&state, id, &statement("SELECT * FROM t")).expect("read runs");

    let details = last_query_details(&state);
    assert_eq!(details["environment"], format!("custom:{custom}"));
    assert_eq!(details["environment_name"], "QA");
}

#[test]
fn a_refused_run_records_the_rule_and_the_refusal() {
    for (rule, rule_id) in [
        (EnvironmentRule::ReadOnly, "read_only"),
        (EnvironmentRule::TypedConfirmation, "typed_confirmation"),
        (EnvironmentRule::RequireApproval, "require_approval"),
    ] {
        let (state, id) = environment_state(rule, None);

        execute(&state, id, &statement("INSERT INTO t (name) VALUES ('c')"))
            .expect_err("the environment refuses the write");

        let details = last_query_details(&state);
        assert_eq!(details["environment"], "production");
        assert_eq!(details["environment_rule"], rule_id);
        let decision = match rule {
            EnvironmentRule::ReadOnly => "refuse",
            EnvironmentRule::TypedConfirmation => "confirm_typed",
            _ => "require_approval",
        };
        assert_eq!(details["environment_decision"], decision);
    }
}

#[test]
fn a_warned_run_records_the_warning() {
    let (state, id) = environment_state(EnvironmentRule::WarnOnly, None);

    execute(&state, id, &statement("INSERT INTO t (name) VALUES ('c')")).expect("warn runs");

    let details = last_query_details(&state);
    assert_eq!(details["environment_rule"], "warn_only");
    assert_eq!(details["environment_decision"], "warn");
}

#[test]
fn a_profile_without_an_environment_records_no_environment_keys() {
    let (state, id) = connected_state(false);

    execute(&state, id, &statement("SELECT * FROM t")).expect("read runs");

    let details = last_query_details(&state);
    let keys: Vec<_> = details
        .as_object()
        .expect("object")
        .keys()
        .filter(|key| key.starts_with("environment"))
        .collect();
    assert!(keys.is_empty(), "unexpected keys {keys:?}");
}

#[test]
fn connection_events_record_the_environment() {
    let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
    let mut state = open_app_state_with_runtime(runtime).expect("headless app state");
    state.audit_service().set_enabled(true);
    let path = state
        .storage_runtime()
        .temp_root()
        .expect("temp root")
        .join("connect.sqlite");
    let mut profile = ConnectionProfile::new(
        "local",
        DbConfig::SQLite {
            path,
            connection_id: None,
        },
    );
    profile.environment = Some(ConnectionEnvironment::Staging);
    let id = profile.id;
    state.add_profile_in_folder(profile, None);

    connect(&mut state, id, &HeadlessConnectOptions::default()).expect("sqlite connects");

    let event = state
        .storage_runtime()
        .audit()
        .expect("audit repository")
        .query(&AuditQueryFilter::default())
        .expect("query audit")
        .into_iter()
        .find(|event| event.category.as_deref() == Some("connection"))
        .expect("a connection event");
    let details = details_of(&event);
    assert_eq!(details["environment"], "staging");
    assert_eq!(details["environment_name"], "Staging");
}
