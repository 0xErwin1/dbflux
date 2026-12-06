//! The connection manager saves a profile through the access writer: the
//! window closes when the row write has landed, stays as the user left it when
//! the write fails, and ignores a second save while the write is in flight.

use super::*;
use dbflux_storage::repositories::audit::AuditQueryFilter;
use dbflux_ui_base::AppStateGlobal;

/// An app state whose connection profile rows are written in the background,
/// as in the running app.
fn deferred_app_state(
    cx: &mut TestAppContext,
    fixture: SecretStoreFixture,
) -> Entity<AppStateEntity> {
    let app_state = test_app_state(cx, fixture);
    cx.update(|cx| {
        cx.set_global(AppStateGlobal {
            entity: app_state.clone(),
        });
        app_state.read(cx).audit_service().set_enabled(true);
        dbflux_ui_base::access_writer::persist_access_writes_in_background(&app_state, cx);
    });

    app_state
}

fn reader(
    app_state: &Entity<AppStateEntity>,
    cx: &mut TestAppContext,
) -> dbflux_storage::bootstrap::StorageRuntime {
    let path = cx.update(|cx| {
        app_state
            .read(cx)
            .storage_runtime()
            .dbflux_db_path()
            .to_path_buf()
    });

    StorageRuntime::for_path(path).expect("reopen the database")
}

fn stored_profiles(
    app_state: &Entity<AppStateEntity>,
    cx: &mut TestAppContext,
) -> Vec<ConnectionProfile> {
    dbflux_app::config_loader::load_config(&reader(app_state, cx))
        .expect("load configuration")
        .profiles
}

/// The actions of the connection profile audit events.
fn audit_actions(app_state: &Entity<AppStateEntity>, cx: &mut TestAppContext) -> Vec<String> {
    let mut actions: Vec<String> = reader(app_state, cx)
        .audit()
        .expect("audit repository")
        .query(&AuditQueryFilter::default())
        .expect("query audit")
        .into_iter()
        .filter(|event| event.object_type.as_deref() == Some("connection_profile"))
        .filter_map(|event| event.action)
        .collect();
    actions.sort();
    actions
}

fn refuse_profile_rows(app_state: &Entity<AppStateEntity>, cx: &mut TestAppContext) {
    let path = cx.update(|cx| {
        app_state
            .read(cx)
            .storage_runtime()
            .dbflux_db_path()
            .to_path_buf()
    });
    dbflux_storage::test_support::execute_batch_at(
        &path,
        "CREATE TRIGGER refuse_profiles BEFORE INSERT ON cfg_connection_profiles \
         BEGIN SELECT RAISE(ABORT, 'refused'); END; \
         CREATE TRIGGER refuse_profiles_edit BEFORE UPDATE ON cfg_connection_profiles \
         BEGIN SELECT RAISE(ABORT, 'refused'); END;",
    )
    .expect("install triggers");
}

fn accept_profile_rows(app_state: &Entity<AppStateEntity>, cx: &mut TestAppContext) {
    let path = cx.update(|cx| {
        app_state
            .read(cx)
            .storage_runtime()
            .dbflux_db_path()
            .to_path_buf()
    });
    dbflux_storage::test_support::execute_batch_at(
        &path,
        "DROP TRIGGER refuse_profiles; DROP TRIGGER refuse_profiles_edit;",
    )
    .expect("remove triggers");
}

static LOGGED: Mutex<Vec<String>> = Mutex::new(Vec::new());

struct CapturingLogger;

impl log::Log for CapturingLogger {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        metadata.level() <= log::Level::Error
    }

    fn log(&self, record: &log::Record) {
        if self.enabled(record.metadata()) {
            LOGGED
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(record.args().to_string());
        }
    }

    fn flush(&self) {}
}

fn install_capturing_logger() {
    static INSTALL: std::sync::Once = std::sync::Once::new();
    static LOGGER: CapturingLogger = CapturingLogger;

    INSTALL.call_once(|| {
        if log::set_logger(&LOGGER).is_ok() {
            log::set_max_level(log::LevelFilter::Error);
        }
    });
}

/// The error-level lines logged since the logger was installed.
fn logged_errors() -> Vec<String> {
    LOGGED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

fn save(window: &WindowHandle<ConnectionManagerWindow>, cx: &mut TestAppContext) {
    window
        .update(cx, |manager, window, cx| manager.save_profile(window, cx))
        .expect("the form window is available");
}

fn close_if_open(window: &WindowHandle<ConnectionManagerWindow>, cx: &mut TestAppContext) {
    if window.root(cx).is_ok() {
        window
            .update(cx, |_, window, _| window.remove_window())
            .expect("close the test window");
    }
}

#[::core::prelude::v1::test]
fn the_window_stays_open_until_the_row_write_lands_and_then_closes() {
    let mut cx = TestAppContext::single();
    let host = init_form_test_runtime(&mut cx);
    let app_state = deferred_app_state(
        &mut cx,
        SecretStoreFixture::new(PasswordSaveOutcome::Success),
    );
    let window = open_new_profile_window(app_state.clone(), &mut cx);

    save(&window, &mut cx);

    assert!(window.root(&mut cx).is_ok(), "the write has not landed yet");
    assert_eq!(
        cx.update(|cx| app_state.read(cx).profiles().len()),
        1,
        "the list has the profile at once"
    );
    assert!(
        stored_profiles(&app_state, &mut cx).is_empty(),
        "the row is not stored on the foreground"
    );

    cx.run_until_parked();

    assert!(
        window_is_closed(&window, &mut cx),
        "the window closes when the row is stored"
    );
    let stored = stored_profiles(&app_state, &mut cx);
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].name, "new profile");
    assert_eq!(cx.update(|cx| host.read(cx).toast_count()), 0);

    close_if_open(&window, &mut cx);
}

#[::core::prelude::v1::test]
fn a_second_save_while_the_write_is_in_flight_is_ignored() {
    let mut cx = TestAppContext::single();
    let host = init_form_test_runtime(&mut cx);
    let app_state = deferred_app_state(
        &mut cx,
        SecretStoreFixture::new(PasswordSaveOutcome::Success),
    );
    let window = open_new_profile_window(app_state.clone(), &mut cx);

    save(&window, &mut cx);
    save(&window, &mut cx);
    cx.run_until_parked();

    assert!(window_is_closed(&window, &mut cx));
    assert_eq!(stored_profiles(&app_state, &mut cx).len(), 1);
    assert_eq!(
        audit_actions(&app_state, &mut cx),
        ["config_create"],
        "the second save requested no write"
    );
    assert_eq!(cx.update(|cx| host.read(cx).toast_count()), 0);

    close_if_open(&window, &mut cx);
}

#[::core::prelude::v1::test]
fn a_failed_row_write_keeps_the_window_open_and_reports_once() {
    let mut cx = TestAppContext::single();
    let host = init_form_test_runtime(&mut cx);
    let app_state = deferred_app_state(
        &mut cx,
        SecretStoreFixture::new(PasswordSaveOutcome::Success),
    );
    refuse_profile_rows(&app_state, &mut cx);
    let window = open_new_profile_window(app_state.clone(), &mut cx);

    save(&window, &mut cx);
    cx.run_until_parked();

    assert!(window.root(&mut cx).is_ok(), "the window stays open");
    assert_eq!(cx.update(|cx| host.read(cx).toast_count()), 1);
    assert!(
        cx.update(|cx| host.read(cx).last_toast_title())
            .is_some_and(|title| title.starts_with("Failed to save the connection profile")),
    );
    assert!(stored_profiles(&app_state, &mut cx).is_empty());
    let name = window
        .update(&mut cx, |manager, _, cx| {
            manager.form.input_name.read(cx).value().to_string()
        })
        .expect("window is open");
    assert_eq!(name, "new profile", "the form is as the user left it");

    close_if_open(&window, &mut cx);
}

/// After a failure the user saves again: the profile already in the list is
/// updated, not added a second time, and the window closes when it lands.
#[::core::prelude::v1::test]
fn saving_again_after_a_failed_write_stores_the_same_profile_and_closes() {
    let mut cx = TestAppContext::single();
    let host = init_form_test_runtime(&mut cx);
    let app_state = deferred_app_state(
        &mut cx,
        SecretStoreFixture::new(PasswordSaveOutcome::Success),
    );
    refuse_profile_rows(&app_state, &mut cx);
    let window = open_new_profile_window(app_state.clone(), &mut cx);
    save(&window, &mut cx);
    cx.run_until_parked();
    let first_id = cx.update(|cx| app_state.read(cx).profiles()[0].id);

    accept_profile_rows(&app_state, &mut cx);
    save(&window, &mut cx);
    cx.run_until_parked();

    assert!(window_is_closed(&window, &mut cx));
    let profiles = cx.update(|cx| app_state.read(cx).profiles().to_vec());
    assert_eq!(profiles.len(), 1, "no duplicate profile");
    assert_eq!(profiles[0].id, first_id);
    let stored = stored_profiles(&app_state, &mut cx);
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].id, first_id);
    assert_eq!(cx.update(|cx| host.read(cx).toast_count()), 1);

    close_if_open(&window, &mut cx);
}

/// After a failed save of a new profile the form remembers its id so a retry
/// updates it; leaving the draft with Back forgets it.
#[::core::prelude::v1::test]
fn going_back_to_the_driver_list_forgets_the_failed_new_profile() {
    let mut cx = TestAppContext::single();
    let _host = init_form_test_runtime(&mut cx);
    let app_state = deferred_app_state(
        &mut cx,
        SecretStoreFixture::new(PasswordSaveOutcome::Success),
    );
    refuse_profile_rows(&app_state, &mut cx);
    let window = open_new_profile_window(app_state.clone(), &mut cx);
    save(&window, &mut cx);
    cx.run_until_parked();

    let remembered = window
        .update(&mut cx, |manager, _, _| manager.saved_new_profile_id)
        .expect("window is open");
    let first_id = cx.update(|cx| app_state.read(cx).profiles()[0].id);
    assert_eq!(remembered, Some(first_id), "a retry would update it");

    window
        .update(&mut cx, |manager, window, cx| {
            manager.back_to_driver_select(window, cx)
        })
        .expect("window is open");

    let after_back = window
        .update(&mut cx, |manager, _, _| manager.saved_new_profile_id)
        .expect("window is open");
    assert_eq!(after_back, None, "the abandoned draft is forgotten");

    close_if_open(&window, &mut cx);
}

/// A new draft started after Back creates its own profile instead of
/// overwriting the one whose save failed.
#[::core::prelude::v1::test]
fn a_draft_started_after_back_creates_a_new_profile() {
    let mut cx = TestAppContext::single();
    let _host = init_form_test_runtime(&mut cx);
    let app_state = deferred_app_state(
        &mut cx,
        SecretStoreFixture::new(PasswordSaveOutcome::Success),
    );
    refuse_profile_rows(&app_state, &mut cx);
    let window = open_new_profile_window(app_state.clone(), &mut cx);
    save(&window, &mut cx);
    cx.run_until_parked();
    let failed_id = cx.update(|cx| app_state.read(cx).profiles()[0].id);

    window
        .update(&mut cx, |manager, window, cx| {
            manager.back_to_driver_select(window, cx);
            manager.select_driver("sqlite", window, cx);
            manager.form.input_name.update(cx, |input, cx| {
                input.set_value("second profile", window, cx)
            });
            manager
                .form
                .driver_inputs
                .get("path")
                .expect("SQLite path input")
                .update(cx, |input, cx| input.set_value(":memory:", window, cx));
        })
        .expect("window is open");
    accept_profile_rows(&app_state, &mut cx);
    save(&window, &mut cx);
    cx.run_until_parked();

    let profiles = cx.update(|cx| app_state.read(cx).profiles().to_vec());
    assert_eq!(profiles.len(), 2, "both drafts are in the list");
    let second = profiles
        .iter()
        .find(|profile| profile.name == "second profile")
        .expect("the second draft is in the list");
    assert_ne!(second.id, failed_id, "the second save did not reuse the id");

    // The failed profile was marked dirty again, so the flush of the second
    // save stores it as well.
    let mut stored: Vec<(uuid::Uuid, String)> = stored_profiles(&app_state, &mut cx)
        .into_iter()
        .map(|profile| (profile.id, profile.name))
        .collect();
    stored.sort_by(|left, right| left.1.cmp(&right.1));
    assert_eq!(
        stored,
        [
            (failed_id, "new profile".to_string()),
            (second.id, "second profile".to_string()),
        ]
    );

    close_if_open(&window, &mut cx);
}

#[::core::prelude::v1::test]
fn a_failed_primary_password_save_aborts_before_any_row_write() {
    let mut cx = TestAppContext::single();
    let host = init_form_test_runtime(&mut cx);
    let app_state = deferred_app_state(
        &mut cx,
        SecretStoreFixture::new(PasswordSaveOutcome::FailBeforeWrite),
    );
    let window = open_new_profile_window(app_state.clone(), &mut cx);

    save(&window, &mut cx);
    cx.run_until_parked();

    assert!(window.root(&mut cx).is_ok());
    assert!(cx.update(|cx| app_state.read(cx).profiles().is_empty()));
    assert!(stored_profiles(&app_state, &mut cx).is_empty());
    assert!(
        audit_actions(&app_state, &mut cx).is_empty(),
        "no row write was requested"
    );
    assert_eq!(cx.update(|cx| host.read(cx).toast_count()), 1);
    assert_eq!(
        cx.update(|cx| host.read(cx).last_toast_title()),
        Some(PRIMARY_PASSWORD_SAVE_ERROR.to_string())
    );

    // The abort leaves the form usable: with the keyring accepting again the
    // same save goes through.
    close_if_open(&window, &mut cx);
}

/// What the save did besides writing the row happens when the save is
/// requested, in the order it always had, and the window closes last.
#[::core::prelude::v1::test]
fn the_events_of_a_save_are_emitted_when_it_is_requested_and_the_window_closes_after() {
    let mut cx = TestAppContext::single();
    let _host = init_form_test_runtime(&mut cx);
    let app_state = deferred_app_state(
        &mut cx,
        SecretStoreFixture::new(PasswordSaveOutcome::Success),
    );
    let window = open_new_profile_window(app_state.clone(), &mut cx);
    let events = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let _changed = cx.update(|cx| {
        let events = events.clone();
        cx.subscribe(
            &app_state,
            move |_, _: &dbflux_ui_base::AppStateChanged, _| {
                events.lock().expect("events").push("state changed");
            },
        )
    });
    #[cfg(feature = "mcp")]
    let _mcp = cx.update(|cx| {
        let events = events.clone();
        cx.subscribe(
            &app_state,
            move |_, _: &dbflux_ui_base::McpRuntimeEventRaised, _| {
                events.lock().expect("events").push("mcp event");
            },
        )
    });
    save(&window, &mut cx);
    let before_the_write = events.lock().expect("events").clone();
    assert!(
        window.root(&mut cx).is_ok(),
        "the window is still open when the events are emitted"
    );
    cx.run_until_parked();

    #[cfg(feature = "mcp")]
    assert_eq!(before_the_write, ["mcp event", "state changed"]);
    #[cfg(not(feature = "mcp"))]
    assert_eq!(before_the_write, ["state changed"]);
    assert_eq!(
        *events.lock().expect("events"),
        before_the_write,
        "the write completing emits nothing more"
    );
    assert!(window_is_closed(&window, &mut cx));

    close_if_open(&window, &mut cx);
}

/// Editing a connected profile still raises the reconnect prompt at save time.
#[::core::prelude::v1::test]
fn editing_a_connected_profile_raises_the_reconnect_prompt_at_save_time() {
    let mut cx = TestAppContext::single();
    let _host = init_form_test_runtime(&mut cx);
    let app_state = deferred_app_state(
        &mut cx,
        SecretStoreFixture::new(PasswordSaveOutcome::Success),
    );
    let profile = sqlite_profile("connected profile");
    cx.update(|cx| {
        app_state.update(cx, |state, _| {
            state.add_profile_in_folder(profile.clone(), None);
            let driver = state
                .driver_for_profile(&profile)
                .expect("the SQLite driver is registered");
            let connection: Arc<dyn dbflux_core::Connection> =
                Arc::from(driver.connect(&profile).expect("in-memory connection"));
            state.apply_connect_profile(
                profile.clone(),
                connection,
                None,
                None,
                false,
                dbflux_core::WritePrivilege::Unknown,
            );
        })
    });
    cx.run_until_parked();
    let window = open_edit_profile_window(app_state.clone(), profile.clone(), &mut cx);
    cx.run_until_parked();

    save(&window, &mut cx);

    assert_eq!(
        cx.update(|cx| app_state.read(cx).pending_edit_reconnect_prompt),
        Some(profile.id),
        "the prompt is requested before the write lands"
    );
    cx.run_until_parked();
    assert!(window_is_closed(&window, &mut cx));

    close_if_open(&window, &mut cx);
}

/// With no writer installed the write runs inside the save, so the window
/// closes at once, as it did before the write moved.
#[::core::prelude::v1::test]
fn without_a_writer_the_window_closes_in_the_save_itself() {
    let mut cx = TestAppContext::single();
    let _host = init_form_test_runtime(&mut cx);
    let app_state = test_app_state(
        &mut cx,
        SecretStoreFixture::new(PasswordSaveOutcome::Success),
    );
    let window = open_new_profile_window(app_state.clone(), &mut cx);

    save(&window, &mut cx);

    assert!(window_is_closed(&window, &mut cx));
    assert_eq!(stored_profiles(&app_state, &mut cx).len(), 1);

    close_if_open(&window, &mut cx);
}

/// The user closes the window while the write is in flight: the write is
/// still stored and audited once, and completing it neither reports nor logs
/// an error.
#[::core::prelude::v1::test]
fn closing_the_window_while_the_write_is_in_flight_still_stores_the_profile() {
    let mut cx = TestAppContext::single();
    let host = init_form_test_runtime(&mut cx);
    let app_state = deferred_app_state(
        &mut cx,
        SecretStoreFixture::new(PasswordSaveOutcome::Success),
    );
    let window = open_new_profile_window(app_state.clone(), &mut cx);
    install_capturing_logger();
    save(&window, &mut cx);

    window
        .update(&mut cx, |_, window, _| window.remove_window())
        .expect("close the window");
    cx.run_until_parked();

    assert_eq!(stored_profiles(&app_state, &mut cx).len(), 1);
    assert_eq!(audit_actions(&app_state, &mut cx), ["config_create"]);
    assert_eq!(cx.update(|cx| host.read(cx).toast_count()), 0);
    let errors = logged_errors();
    assert!(
        errors.iter().all(|line| !line.contains("window not found")),
        "completing a write for a closed window is not an error: {errors:?}"
    );
}
