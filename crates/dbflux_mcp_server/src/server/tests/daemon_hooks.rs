//! Daemon mode runs no connection hooks (C3, M7).
//!
//! A profile copied to a daemon can carry hooks, which are commands. The daemon
//! disables them unless the operator turns them on, and a disabled hook must
//! fail the connection with an explicit message instead of being skipped
//! silently: an operator who expected the hook to run has to see why it did not.

use super::*;

use dbflux_core::ConnectionHooks;

#[tokio::test]
async fn a_daemon_state_refuses_a_profile_with_hooks_instead_of_running_them() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let trace = temp_dir.path().join("hook-events.log");
    let driver =
        RecordingDriver::new(FakeDriver::new(DbKind::Postgres)).with_event_trace(trace.clone());
    let driver_handle = Arc::new(driver.clone()) as Arc<dyn DbDriver>;

    let mut hooks = ConnectionHooks::default();
    hooks
        .pre_connect
        .push(process_hook(&trace, "pre_connect", false));
    let profile = pipeline_profile_with_hooks(hooks);
    let connection_id = profile.id.to_string();

    let mut state = test_state_with_driver("postgres", driver_handle, profile);
    state.hooks_enabled = false;

    let error = McpConnectionFactory::new(state)
        .connect(&connection_id, None)
        .await
        .err()
        .expect("daemon mode must refuse a profile whose hooks it will not run");

    assert!(
        error.contains("disabled"),
        "the refusal must say the hooks are disabled, got: {error}"
    );
    assert!(
        error.contains("Pre-connect"),
        "the refusal must name the phase that could not run, got: {error}"
    );
    assert!(
        driver.invocations().is_empty(),
        "the connection must not be made when its pre-connect hook was refused"
    );
    assert!(
        !trace.exists()
            || !std::fs::read_to_string(&trace)
                .unwrap_or_default()
                .contains("pre_connect"),
        "no hook process may run in daemon mode"
    );
}

#[tokio::test]
async fn a_profile_without_hooks_connects_even_when_hooks_are_disabled() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let trace = temp_dir.path().join("hook-events.log");
    let driver =
        RecordingDriver::new(FakeDriver::new(DbKind::Postgres)).with_event_trace(trace.clone());
    let driver_handle = Arc::new(driver.clone()) as Arc<dyn DbDriver>;

    let profile = pipeline_profile_with_hooks(ConnectionHooks::default());
    let connection_id = profile.id.to_string();

    let mut state = test_state_with_driver("postgres", driver_handle, profile);
    state.hooks_enabled = false;

    McpConnectionFactory::new(state)
        .connect(&connection_id, None)
        .await
        .expect("a profile without hooks connects in daemon mode");

    assert_eq!(driver.invocations().len(), 1);
}
