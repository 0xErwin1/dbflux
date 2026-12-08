use dbflux_core::secrecy::SecretString;
use dbflux_core::{ConnectionProfile, DbConfig};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::repositories::audit::AuditQueryFilter;
use uuid::Uuid;

use super::{
    HeadlessConnectOptions, HeadlessError, PromptKind, connect, open_app_state_with_runtime,
    resolve_profile,
};
use crate::AppState;

fn new_state() -> AppState {
    let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
    let state = open_app_state_with_runtime(runtime).expect("headless app state");
    state.audit_service().set_enabled(true);
    state
}

fn add_profile(state: &mut AppState, profile: ConnectionProfile) -> Uuid {
    let id = profile.id;
    state.add_profile_in_folder(profile, None);
    id
}

fn sqlite_profile(name: &str, path: std::path::PathBuf) -> ConnectionProfile {
    ConnectionProfile::new(
        name,
        DbConfig::SQLite {
            path,
            connection_id: None,
        },
    )
}

fn audit_actions(state: &AppState) -> Vec<String> {
    state
        .storage_runtime()
        .audit()
        .expect("audit repository")
        .query(&AuditQueryFilter::default())
        .expect("query audit")
        .into_iter()
        .filter(|event| event.category.as_deref() == Some("connection"))
        .filter_map(|event| event.action)
        .collect()
}

fn scratch_dir(state: &AppState) -> std::path::PathBuf {
    state
        .storage_runtime()
        .temp_root()
        .expect("in-memory runtime owns a temp root")
        .to_path_buf()
}

#[test]
fn open_app_state_with_in_memory_runtime_starts_without_profiles() {
    let state = new_state();

    assert!(state.profiles().is_empty());
    assert!(state.connections().is_empty());
}

#[test]
fn resolve_profile_matches_by_id() {
    let mut state = new_state();
    let id = add_profile(
        &mut state,
        sqlite_profile("by-id", std::path::PathBuf::new()),
    );

    let resolved = resolve_profile(&state, &id.to_string()).expect("resolved by id");

    assert_eq!(resolved, id);
}

#[test]
fn resolve_profile_matches_by_exact_name() {
    let mut state = new_state();
    let id = add_profile(
        &mut state,
        sqlite_profile("reporting", std::path::PathBuf::new()),
    );
    add_profile(
        &mut state,
        sqlite_profile("reporting-2", std::path::PathBuf::new()),
    );

    let resolved = resolve_profile(&state, "reporting").expect("resolved by name");

    assert_eq!(resolved, id);
}

#[test]
fn resolve_profile_without_match_is_not_found() {
    let state = new_state();

    let error = resolve_profile(&state, "missing").expect_err("no such profile");

    assert!(matches!(
        &error,
        HeadlessError::ProfileNotFound { query } if query == "missing"
    ));
    assert!(error.is_configuration_error());
}

#[test]
fn resolve_profile_with_duplicate_names_lists_every_id() {
    let mut state = new_state();
    let first = add_profile(
        &mut state,
        sqlite_profile("twin", std::path::PathBuf::new()),
    );
    let second = add_profile(
        &mut state,
        sqlite_profile("twin", std::path::PathBuf::new()),
    );

    let error = resolve_profile(&state, "twin").expect_err("ambiguous name");

    match &error {
        HeadlessError::AmbiguousProfile { ids, .. } => {
            assert_eq!(ids.len(), 2);
            assert!(ids.contains(&first) && ids.contains(&second));
        }
        other => panic!("expected AmbiguousProfile, got {other:?}"),
    }
    let message = error.to_string();
    assert!(message.contains(&first.to_string()) && message.contains(&second.to_string()));
    assert!(error.is_configuration_error());
}

#[test]
fn connect_needing_a_password_without_one_prompts_and_changes_nothing() {
    let mut state = new_state();
    let mut profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
    profile.save_password = false;
    let id = add_profile(&mut state, profile);

    let error = connect(&mut state, id, &HeadlessConnectOptions::default())
        .expect_err("password is required");

    assert!(matches!(
        error,
        HeadlessError::PromptRequired(PromptKind::Password)
    ));
    assert!(error.is_configuration_error());
    assert!(state.connections().is_empty());
    assert!(audit_actions(&state).is_empty());
}

#[test]
fn connect_sqlite_registers_the_connection_and_audits_it() {
    let mut state = new_state();
    let path = scratch_dir(&state).join("headless.sqlite");
    let id = add_profile(&mut state, sqlite_profile("local", path));

    connect(&mut state, id, &HeadlessConnectOptions::default()).expect("sqlite connects");

    assert!(state.connections().contains_key(&id));
    assert_eq!(
        audit_actions(&state),
        vec!["connection_connect".to_string()]
    );
}

#[test]
fn connect_failure_is_a_connect_error_audited_as_failed() {
    let mut state = new_state();
    let path = scratch_dir(&state)
        .join("missing")
        .join("dir")
        .join("x.sqlite");
    let id = add_profile(&mut state, sqlite_profile("broken", path));

    let error = connect(&mut state, id, &HeadlessConnectOptions::default())
        .expect_err("the database file cannot be created");

    assert!(matches!(error, HeadlessError::Connect(_)), "{error:?}");
    assert!(!error.is_configuration_error());
    assert!(state.connections().is_empty());
    assert_eq!(
        audit_actions(&state),
        vec!["connection_connect_failed".to_string()]
    );
}

#[test]
fn connect_unknown_profile_is_not_found() {
    let mut state = new_state();

    let error = connect(
        &mut state,
        Uuid::new_v4(),
        &HeadlessConnectOptions::default(),
    )
    .expect_err("no such profile");

    assert!(matches!(error, HeadlessError::ProfileNotFound { .. }));
}

#[test]
fn supplied_password_is_scrubbed_from_connect_errors() {
    let mut state = new_state();
    let secret = "s3cr3t-value";
    let path = scratch_dir(&state).join(secret).join("x.sqlite");
    let id = add_profile(&mut state, sqlite_profile("leaky", path));
    let options = HeadlessConnectOptions {
        password: Some(SecretString::from(secret.to_string())),
    };

    let error = connect(&mut state, id, &options).expect_err("the directory is missing");

    assert!(!error.to_string().contains(secret), "{error}");
    assert!(
        audit_actions(&state).contains(&"connection_connect_failed".to_string()),
        "failure is audited"
    );
}

#[test]
fn only_connect_and_hook_failures_are_not_configuration_errors() {
    assert!(HeadlessError::Prepare("x".into()).is_configuration_error());
    assert!(HeadlessError::PromptRequired(PromptKind::Login).is_configuration_error());
    assert!(!HeadlessError::Connect("x".into()).is_configuration_error());
    assert!(!HeadlessError::HookAborted("x".into()).is_configuration_error());
}
