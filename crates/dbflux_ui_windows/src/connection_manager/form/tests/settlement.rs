use super::*;

const PROBE_FAILURE: &str = "probe refused the connection";

/// Wraps a registered driver and fails every connect, so the probe of a
/// connection test fails inside the driver.
struct FailingProbeDriver(Arc<dyn DbDriver>);

impl DbDriver for FailingProbeDriver {
    fn kind(&self) -> dbflux_core::DbKind {
        self.0.kind()
    }

    fn metadata(&self) -> &dbflux_core::DriverMetadata {
        self.0.metadata()
    }

    fn form_definition(&self) -> &dbflux_core::DriverFormDef {
        self.0.form_definition()
    }

    fn driver_key(&self) -> dbflux_core::DriverKey {
        self.0.driver_key()
    }

    fn build_config(
        &self,
        values: &dbflux_core::FormValues,
    ) -> Result<DbConfig, dbflux_core::DbError> {
        self.0.build_config(values)
    }

    fn extract_values(&self, config: &DbConfig) -> dbflux_core::FormValues {
        self.0.extract_values(config)
    }

    fn connect_with_secrets(
        &self,
        _profile: &ConnectionProfile,
        _password: Option<&SecretString>,
        _ssh_secret: Option<&SecretString>,
    ) -> Result<Box<dyn dbflux_core::Connection>, dbflux_core::DbError> {
        Err(dbflux_core::DbError::connection_failed(PROBE_FAILURE))
    }

    fn test_connection(&self, _profile: &ConnectionProfile) -> Result<(), dbflux_core::DbError> {
        Err(dbflux_core::DbError::connection_failed(PROBE_FAILURE))
    }
}

fn settle_with(
    window: &WindowHandle<ConnectionManagerWindow>,
    cx: &mut TestAppContext,
    outcome: TestConnectionOutcome,
    cancelled: bool,
) {
    window
        .update(cx, |manager, _window, cx| {
            manager.apply_test_settlement(
                TestSettlement::from_outcome("settled".to_string(), outcome),
                cancelled,
                cx,
            );
        })
        .expect("window available");
}

fn settle_with_ssh_target(
    window: &WindowHandle<ConnectionManagerWindow>,
    cx: &mut TestAppContext,
    outcome: TestConnectionOutcome,
    ssh_target: Option<dbflux_core::SshTunnelConfig>,
) {
    window
        .update(cx, |manager, _window, cx| {
            manager.apply_test_settlement(
                TestSettlement::from_outcome("settled".to_string(), outcome)
                    .with_ssh_target(ssh_target),
                false,
                cx,
            );
        })
        .expect("window available");
}

fn failed_probe_outcome(failure: TestConnectionFailure) -> TestConnectionOutcome {
    TestConnectionOutcome {
        probe: Err(failure),
        cleanup: Ok(()),
    }
}

#[::core::prelude::v1::test]
fn an_uncancelled_driver_probe_failure_is_reported_once_and_shown_inline() {
    let mut cx = TestAppContext::single();
    let host = init_form_test_runtime(&mut cx);
    let app_state = test_app_state(
        &mut cx,
        SecretStoreFixture::new(PasswordSaveOutcome::Success),
    );
    let window = open_new_profile_window(app_state.clone(), &mut cx);
    window
        .update(&mut cx, |manager, _window, _cx| {
            let inner = manager.form.selected_driver.clone().expect("driver");
            manager.form.selected_driver = Some(Arc::new(FailingProbeDriver(inner)));
        })
        .expect("swap in the failing driver");

    window
        .update(&mut cx, |manager, window, cx| {
            manager.test_connection(window, cx)
        })
        .expect("test connection starts");
    cx.run_until_parked();

    assert!(matches!(
        test_connection_task(&app_state, &mut cx)
            .expect("task")
            .status,
        dbflux_core::TaskStatus::Failed(_)
    ));
    window
        .update(&mut cx, |manager, _, _| {
            assert!(matches!(manager.test_status, TestStatus::Failed));
            assert!(
                manager
                    .test_error
                    .as_deref()
                    .is_some_and(|error| error.contains(PROBE_FAILURE)),
                "the inline error stays: {:?}",
                manager.test_error
            );
        })
        .expect("window available");
    assert_eq!(
        cx.update(|cx| host.read(cx).toast_count()),
        1,
        "the driver failure is reported once"
    );
    window
        .update(&mut cx, |_, window, _| window.remove_window())
        .expect("close the test window");
}

#[::core::prelude::v1::test]
fn an_aborting_hook_failure_is_shown_inline_and_reported_once() {
    let mut cx = TestAppContext::single();
    let host = init_form_test_runtime(&mut cx);
    let app_state = test_app_state(
        &mut cx,
        SecretStoreFixture::new(PasswordSaveOutcome::Success),
    );
    let window = open_new_profile_window(app_state, &mut cx);

    settle_with(
        &window,
        &mut cx,
        failed_probe_outcome(TestConnectionFailure::Hook("hook aborted".to_string())),
        false,
    );

    window
        .update(&mut cx, |manager, _, _| {
            assert!(matches!(manager.test_status, TestStatus::Failed));
            assert_eq!(manager.test_error.as_deref(), Some("hook aborted"));
        })
        .expect("window available");
    assert_eq!(
        cx.update(|cx| host.read(cx).toast_count()),
        1,
        "the aborting hook failure is reported once"
    );
    window
        .update(&mut cx, |_, window, _| window.remove_window())
        .expect("close the test window");
}

#[::core::prelude::v1::test]
fn a_cancelled_probe_with_failed_cleanup_surfaces_the_cleanup_failure() {
    let mut cx = TestAppContext::single();
    let host = init_form_test_runtime(&mut cx);
    let app_state = test_app_state(
        &mut cx,
        SecretStoreFixture::new(PasswordSaveOutcome::Success),
    );
    let window = open_new_profile_window(app_state, &mut cx);

    settle_with(
        &window,
        &mut cx,
        TestConnectionOutcome {
            probe: Err(TestConnectionFailure::Probe("Cancelled".to_string())),
            cleanup: Err("detached hook still running".to_string()),
        },
        true,
    );

    window
        .update(&mut cx, |manager, _, _| {
            assert!(matches!(manager.test_status, TestStatus::Failed));
            let error = manager.test_error.as_deref().expect("cleanup error shown");
            assert!(error.contains("detached hook still running"), "{error}");
            assert!(
                !error.contains("Cancelled"),
                "the cancelled probe outcome stays separate: {error}"
            );
        })
        .expect("window available");
    assert_eq!(
        cx.update(|cx| host.read(cx).toast_count()),
        1,
        "the cleanup failure is reported once"
    );
    window
        .update(&mut cx, |_, window, _| window.remove_window())
        .expect("close the test window");
}

/// A probe that succeeded but left a detached hook it could not clean up is
/// still a failed test, shown inline and reported once.
#[::core::prelude::v1::test]
fn a_successful_probe_with_failed_cleanup_is_reported_once() {
    let mut cx = TestAppContext::single();
    let host = init_form_test_runtime(&mut cx);
    let app_state = test_app_state(
        &mut cx,
        SecretStoreFixture::new(PasswordSaveOutcome::Success),
    );
    let window = open_new_profile_window(app_state, &mut cx);

    settle_with(
        &window,
        &mut cx,
        TestConnectionOutcome {
            probe: Ok(super::super::TestConnectionOrchestrationResult {
                test_result: dbflux_core::TestConnectionResult::default(),
                warnings: Vec::new(),
            }),
            cleanup: Err("detached hook still running".to_string()),
        },
        false,
    );

    window
        .update(&mut cx, |manager, _, _| {
            assert!(matches!(manager.test_status, TestStatus::Failed));
            let error = manager.test_error.as_deref().expect("cleanup error shown");
            assert!(error.contains("detached hook still running"), "{error}");
        })
        .expect("window available");
    assert_eq!(
        cx.update(|cx| host.read(cx).toast_count()),
        1,
        "the cleanup failure is reported once"
    );
    window
        .update(&mut cx, |_, window, _| window.remove_window())
        .expect("close the test window");
}

#[::core::prelude::v1::test]
fn a_cancelled_probe_with_clean_cleanup_stays_quiet() {
    let mut cx = TestAppContext::single();
    let host = init_form_test_runtime(&mut cx);
    let app_state = test_app_state(
        &mut cx,
        SecretStoreFixture::new(PasswordSaveOutcome::Success),
    );
    let window = open_new_profile_window(app_state, &mut cx);

    settle_with(
        &window,
        &mut cx,
        failed_probe_outcome(TestConnectionFailure::Probe("Cancelled".to_string())),
        true,
    );

    window
        .update(&mut cx, |manager, _, _| {
            assert!(matches!(manager.test_status, TestStatus::None));
            assert!(manager.test_error.is_none());
        })
        .expect("window available");
    assert_eq!(cx.update(|cx| host.read(cx).toast_count()), 0);
    window
        .update(&mut cx, |_, window, _| window.remove_window())
        .expect("close the test window");
}

#[::core::prelude::v1::test]
fn a_second_test_activation_while_one_is_running_is_rejected() {
    let mut cx = TestAppContext::single();
    let _host = init_form_test_runtime(&mut cx);
    let app_state = test_app_state(
        &mut cx,
        SecretStoreFixture::new(PasswordSaveOutcome::Success),
    );
    let window = open_new_profile_window(app_state.clone(), &mut cx);

    for _ in 0..2 {
        window
            .update(&mut cx, |manager, window, cx| {
                manager.test_connection(window, cx)
            })
            .expect("test connection starts");
    }

    let started = cx.read(|cx| {
        app_state
            .read(cx)
            .tasks()
            .recent_tasks(10)
            .into_iter()
            .filter(|task| task.kind == dbflux_core::TaskKind::TestConnection)
            .count()
    });
    assert_eq!(started, 1, "the repeat activation starts no second test");
    window
        .update(&mut cx, |manager, _, _| {
            assert!(matches!(manager.test_status, TestStatus::Testing));
        })
        .expect("window available");

    cx.run_until_parked();
    window
        .update(&mut cx, |_, window, _| window.remove_window())
        .expect("close the test window");
}

/// The message the connect path surfaces for an unknown host key, built from
/// the real `dbflux_ssh` error and the driver's own wrapping.
fn unknown_host_refusal() -> String {
    let refusal = dbflux_core::DbError::from(dbflux_ssh::SshHostKeyError::Unknown {
        host: "127.0.0.1".to_string(),
        port: 1,
        presented: "SHA256:nK5wR8tY3uJm7xQzP2vBc9dF1hG4eA6sL0oZiXwCqVb".to_string(),
    });

    dbflux_core::DbError::connection_failed(refusal.to_string()).to_string()
}

/// An SSH host-key refusal from the connect path is the same typed state the
/// Test SSH action shows: the raw text is dropped, the Access tab opens and
/// the typed SSH test runs for the banner (and its Trust action).
#[::core::prelude::v1::test]
fn a_host_key_refusal_on_test_connection_yields_the_host_key_state_not_raw_text() {
    let mut cx = TestAppContext::single();
    let _host = init_form_test_runtime(&mut cx);
    let app_state = test_app_state(
        &mut cx,
        SecretStoreFixture::new(PasswordSaveOutcome::Success),
    );
    let window = open_new_profile_window(app_state, &mut cx);
    window
        .update(&mut cx, |manager, window, cx| {
            manager.access.ssh_enabled = true;
            manager
                .access
                .input_ssh_host
                .update(cx, |state, cx| state.set_value("127.0.0.1", window, cx));
            manager
                .access
                .input_ssh_port
                .update(cx, |state, cx| state.set_value("1", window, cx));
            manager
                .access
                .input_ssh_user
                .update(cx, |state, cx| state.set_value("ec2-user", window, cx));
        })
        .expect("configure the inline tunnel");

    let tested = window
        .update(&mut cx, |manager, _, cx| {
            manager.effective_ssh_test_config(cx)
        })
        .expect("window available")
        .expect("the inline form builds a target");

    settle_with_ssh_target(
        &window,
        &mut cx,
        failed_probe_outcome(TestConnectionFailure::Probe(unknown_host_refusal())),
        Some(tested),
    );

    window
        .update(&mut cx, |manager, _, _| {
            assert_eq!(
                manager.test_error, None,
                "the raw refusal text must not be shown"
            );
            assert!(matches!(
                manager.active_tab,
                crate::connection_manager::ActiveTab::Access
            ));
            assert!(
                matches!(manager.ssh_test_status, TestStatus::Testing),
                "the typed SSH test runs for the banner"
            );
        })
        .expect("window available");
    window
        .update(&mut cx, |_, window, _| window.remove_window())
        .expect("close the test window");
}

/// A refusal for the tunnel a test dialled is stale once the user has edited
/// the form to name another host: it is dropped, and no SSH test starts for
/// the host the user never asked to test.
#[::core::prelude::v1::test]
fn a_host_key_refusal_for_an_edited_away_tunnel_is_dropped_without_a_probe() {
    let mut cx = TestAppContext::single();
    let _host = init_form_test_runtime(&mut cx);
    let app_state = test_app_state(
        &mut cx,
        SecretStoreFixture::new(PasswordSaveOutcome::Success),
    );
    let window = open_new_profile_window(app_state, &mut cx);
    let configure = |host: &'static str| {
        move |manager: &mut ConnectionManagerWindow,
              window: &mut Window,
              cx: &mut Context<ConnectionManagerWindow>| {
            manager.access.ssh_enabled = true;
            manager
                .access
                .input_ssh_host
                .update(cx, |state, cx| state.set_value(host, window, cx));
            manager
                .access
                .input_ssh_port
                .update(cx, |state, cx| state.set_value("1", window, cx));
            manager
                .access
                .input_ssh_user
                .update(cx, |state, cx| state.set_value("ec2-user", window, cx));
        }
    };
    window
        .update(&mut cx, configure("first.example.com"))
        .expect("configure the tested tunnel");
    let tested = window
        .update(&mut cx, |manager, _, cx| {
            manager.effective_ssh_test_config(cx)
        })
        .expect("window available")
        .expect("the inline form builds a target");
    window
        .update(&mut cx, configure("second.example.com"))
        .expect("edit the tunnel while the test ran");

    settle_with_ssh_target(
        &window,
        &mut cx,
        failed_probe_outcome(TestConnectionFailure::Probe(unknown_host_refusal())),
        Some(tested),
    );

    window
        .update(&mut cx, |manager, _, _| {
            assert!(matches!(manager.test_status, TestStatus::None));
            assert_eq!(manager.test_error, None);
            assert!(
                matches!(manager.ssh_test_status, TestStatus::None),
                "no SSH test starts for the edited target"
            );
        })
        .expect("window available");
    window
        .update(&mut cx, |_, window, _| window.remove_window())
        .expect("close the test window");
}

/// Every other error keeps one prefix: the driver already says "Connection
/// failed", so the shown text never repeats it.
#[::core::prelude::v1::test]
fn a_doubled_connection_failed_prefix_is_shown_once() {
    let mut cx = TestAppContext::single();
    let _host = init_form_test_runtime(&mut cx);
    let app_state = test_app_state(
        &mut cx,
        SecretStoreFixture::new(PasswordSaveOutcome::Success),
    );
    let window = open_new_profile_window(app_state, &mut cx);

    settle_with(
        &window,
        &mut cx,
        failed_probe_outcome(TestConnectionFailure::Probe(
            "Connection failed: Connection failed: refused".to_string(),
        )),
        false,
    );
    window
        .update(&mut cx, |manager, _, _| {
            assert_eq!(
                manager.test_error.as_deref(),
                Some("Connection failed: refused")
            );
        })
        .expect("window available");
    window
        .update(&mut cx, |_, window, _| window.remove_window())
        .expect("close the test window");
}
