use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use dbflux_app::config_loader::load_config;
use dbflux_core::{DriverKey, FormValues, GlobalOverrides};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::test_support;
use gpui::{AppContext as _, Entity, TestAppContext};

use super::{
    DriverSettingsRequest, driver_settings_as_saved, enqueue, flush_pending,
    outstanding_driver_settings, persist_driver_settings,
};
use crate::app_state_entity::{AppStateEntity, AppStateGlobal};
use crate::toast::{ToastGlobal, ToastHost};

fn app_state(cx: &mut TestAppContext) -> Entity<AppStateEntity> {
    let app_state = cx.update(|cx| {
        cx.new(|_| {
            AppStateEntity::new_with_storage_runtime(
                StorageRuntime::in_memory().expect("isolated storage runtime"),
            )
            .expect("test storage setup")
        })
    });
    cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host });
        cx.set_global(AppStateGlobal {
            entity: app_state.clone(),
        });
    });
    app_state
}

fn db_path(app_state: &Entity<AppStateEntity>, cx: &gpui::App) -> std::path::PathBuf {
    app_state
        .read(cx)
        .storage_runtime()
        .dbflux_db_path()
        .to_path_buf()
}

/// A request that stores `interval` seconds as the overrides of `postgres`
/// and `timeout` as one of its settings.
fn request(interval: u32, timeout: &str) -> DriverSettingsRequest {
    DriverSettingsRequest {
        overrides: HashMap::from([(
            DriverKey::from("postgres"),
            GlobalOverrides {
                refresh_interval_secs: Some(interval),
                ..GlobalOverrides::default()
            },
        )]),
        settings: HashMap::from([(
            DriverKey::from("postgres"),
            FormValues::from([("statement_timeout".to_string(), timeout.to_string())]),
        )]),
    }
}

/// The interval stored on disk for `postgres`, read back through `load_config`.
fn stored_interval(app_state: &Entity<AppStateEntity>, cx: &mut TestAppContext) -> Option<u32> {
    cx.update(|cx| {
        load_config(app_state.read(cx).storage_runtime())
            .expect("load stored configuration")
            .driver_overrides
            .get(&DriverKey::from("postgres"))
            .and_then(|overrides| overrides.refresh_interval_secs)
    })
}

fn stored_timeout(app_state: &Entity<AppStateEntity>, cx: &mut TestAppContext) -> Option<String> {
    cx.update(|cx| {
        load_config(app_state.read(cx).storage_runtime())
            .expect("load stored configuration")
            .driver_settings
            .get(&DriverKey::from("postgres"))
            .and_then(|values| values.get("statement_timeout").cloned())
    })
}

fn applied_interval(app_state: &Entity<AppStateEntity>, cx: &mut TestAppContext) -> Option<u32> {
    cx.update(|cx| {
        app_state
            .read(cx)
            .driver_overrides()
            .get(&DriverKey::from("postgres"))
            .and_then(|overrides| overrides.refresh_interval_secs)
    })
}

fn applied_timeout(app_state: &Entity<AppStateEntity>, cx: &mut TestAppContext) -> Option<String> {
    cx.update(|cx| {
        app_state
            .read(cx)
            .driver_settings()
            .get(&DriverKey::from("postgres"))
            .and_then(|values| values.get("statement_timeout").cloned())
    })
}

type Outcomes = Rc<RefCell<Vec<(usize, bool)>>>;

fn record(outcomes: &Outcomes, tag: usize) -> impl FnOnce(bool, &mut gpui::App) + 'static {
    let outcomes = outcomes.clone();
    move |saved, _cx| outcomes.borrow_mut().push((tag, saved))
}

/// The save leaves the UI thread: nothing is stored and `AppState` is
/// untouched until the background work has run, and both hold the values
/// after it.
#[gpui::test]
fn a_save_is_stored_and_applied_only_after_the_background_write(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let outcomes = Outcomes::default();

    cx.update(|cx| {
        persist_driver_settings(&app_state, request(45, "15s"), record(&outcomes, 1), cx)
    });

    assert_eq!(stored_interval(&app_state, cx), None);
    assert_eq!(applied_interval(&app_state, cx), None);
    assert_eq!(applied_timeout(&app_state, cx), None);
    assert!(outcomes.borrow().is_empty());

    cx.run_until_parked();

    assert_eq!(stored_interval(&app_state, cx), Some(45));
    assert_eq!(stored_timeout(&app_state, cx).as_deref(), Some("15s"));
    assert_eq!(applied_interval(&app_state, cx), Some(45));
    assert_eq!(applied_timeout(&app_state, cx).as_deref(), Some("15s"));
    assert_eq!(*outcomes.borrow(), vec![(1, true)]);
    assert_eq!(cx.update(|cx| app_state.read(cx).unread_error_count), 0);
}

/// A drivers whose settings have values and no overrides still saves: the
/// overrides row the values reference is written with them.
#[gpui::test]
fn a_driver_with_values_and_no_overrides_is_saved(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let values_only = DriverSettingsRequest {
        overrides: HashMap::new(),
        settings: request(45, "15s").settings,
    };

    cx.update(|cx| persist_driver_settings(&app_state, values_only, |_, _| {}, cx));
    cx.run_until_parked();

    assert_eq!(stored_timeout(&app_state, cx).as_deref(), Some("15s"));
    assert_eq!(applied_timeout(&app_state, cx).as_deref(), Some("15s"));
    assert_eq!(cx.update(|cx| app_state.read(cx).unread_error_count), 0);
}

/// Two saves in a row end with the last one stored and applied, in one write.
#[gpui::test]
fn two_saves_in_a_row_end_with_the_last_one(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let outcomes = Outcomes::default();

    cx.update(|cx| {
        persist_driver_settings(&app_state, request(30, "1s"), record(&outcomes, 1), cx);
        persist_driver_settings(&app_state, request(60, "2s"), record(&outcomes, 2), cx);
    });
    cx.run_until_parked();

    assert_eq!(stored_interval(&app_state, cx), Some(60));
    assert_eq!(applied_interval(&app_state, cx), Some(60));
    assert_eq!(applied_timeout(&app_state, cx).as_deref(), Some("2s"));
    assert_eq!(*outcomes.borrow(), vec![(1, true), (2, true)]);
    assert_eq!(cx.update(|cx| super::writes_started(cx)), 1);
}

/// A save made while another is being written waits for it: the first write
/// lands, then the later one is written, and it is the one stored and applied
/// last.
#[gpui::test]
fn a_save_made_during_a_write_lands_after_it(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let path = cx.update(|cx| db_path(&app_state, cx));
    let outcomes = Outcomes::default();

    let (in_flight, guard) = cx.update(|cx| {
        persist_driver_settings(&app_state, request(30, "1s"), record(&outcomes, 1), cx);
        super::take_pending(&path, cx).expect("the drain takes the first save")
    });
    cx.update(|cx| {
        persist_driver_settings(&app_state, request(60, "2s"), record(&outcomes, 2), cx);
    });

    let result = super::write_guarded(&guard, in_flight.seq, &path, &in_flight.request);
    cx.update(|cx| super::finish(&path, in_flight, result, cx));

    assert_eq!(
        *outcomes.borrow(),
        vec![(1, true)],
        "the first write landed"
    );
    assert_eq!(stored_interval(&app_state, cx), Some(30));
    assert_eq!(applied_interval(&app_state, cx), Some(30));

    cx.run_until_parked();

    assert_eq!(*outcomes.borrow(), vec![(1, true), (2, true)]);
    assert_eq!(stored_interval(&app_state, cx), Some(60));
    assert_eq!(applied_interval(&app_state, cx), Some(60));
    assert_eq!(applied_timeout(&app_state, cx).as_deref(), Some("2s"));
}

/// A failed write applies nothing, is reported once, tells its callers it was
/// not saved, and does not stop the next save.
#[gpui::test]
fn a_failed_write_applies_nothing_and_reports_once(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let outcomes = Outcomes::default();
    let not_a_database = tempfile::tempdir().expect("scratch directory");

    cx.update(|cx| {
        enqueue(
            not_a_database.path().to_path_buf(),
            app_state.clone(),
            request(45, "15s"),
            record(&outcomes, 1),
            cx,
        );
        enqueue(
            not_a_database.path().to_path_buf(),
            app_state.clone(),
            request(50, "20s"),
            record(&outcomes, 2),
            cx,
        );
    });
    cx.run_until_parked();

    assert_eq!(*outcomes.borrow(), vec![(1, false), (2, false)]);
    assert_eq!(applied_interval(&app_state, cx), None);
    assert_eq!(applied_timeout(&app_state, cx), None);
    assert_eq!(cx.update(|cx| app_state.read(cx).unread_error_count), 1);

    cx.update(|cx| {
        persist_driver_settings(&app_state, request(60, "2s"), record(&outcomes, 3), cx)
    });
    cx.run_until_parked();

    assert_eq!(stored_interval(&app_state, cx), Some(60));
    assert_eq!(applied_interval(&app_state, cx), Some(60));
    assert_eq!(outcomes.borrow().last(), Some(&(3, true)));
    assert_eq!(cx.update(|cx| app_state.read(cx).unread_error_count), 1);
}

/// While a save is outstanding the newest request can be read back, so the
/// screen can tell it apart from a change nobody saved; once the write has
/// finished nothing is outstanding.
#[gpui::test]
fn the_outstanding_request_is_visible_until_the_write_finishes(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let path = cx.update(|cx| db_path(&app_state, cx));

    assert_eq!(
        cx.update(|cx| outstanding_driver_settings(&app_state, cx)),
        None
    );

    let (taken, guard) = cx.update(|cx| {
        persist_driver_settings(&app_state, request(30, "1s"), |_, _| {}, cx);
        let waiting = outstanding_driver_settings(&app_state, cx).expect("waiting request");
        assert_eq!(*waiting, request(30, "1s"));

        let taken = super::take_pending(&path, cx).expect("the drain takes the save");
        let writing = outstanding_driver_settings(&app_state, cx).expect("request in flight");
        assert_eq!(*writing, request(30, "1s"));
        taken
    });

    let result = super::write_guarded(&guard, taken.seq, &path, &taken.request);
    cx.update(|cx| super::finish(&path, taken, result, cx));

    assert_eq!(
        cx.update(|cx| outstanding_driver_settings(&app_state, cx)),
        None
    );
    assert_eq!(applied_interval(&app_state, cx), Some(30));
}

/// The maps the screen compares against are the outstanding request while a
/// save is waiting or being written, and what `AppState` holds otherwise,
/// including after a write that failed.
#[gpui::test]
fn the_saved_maps_follow_the_outstanding_request(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let path = cx.update(|cx| db_path(&app_state, cx));

    let saved = cx.update(|cx| driver_settings_as_saved(&app_state, cx));
    assert_eq!(saved, DriverSettingsRequest::default());

    cx.update(|cx| {
        persist_driver_settings(&app_state, request(30, "1s"), |_, _| {}, cx);
        assert_eq!(driver_settings_as_saved(&app_state, cx), request(30, "1s"));
    });
    assert_eq!(applied_interval(&app_state, cx), None);

    cx.run_until_parked();
    assert_eq!(
        cx.update(|cx| driver_settings_as_saved(&app_state, cx)),
        request(30, "1s")
    );

    let (taken, guard) = cx.update(|cx| {
        persist_driver_settings(&app_state, request(60, "2s"), |_, _| {}, cx);
        super::take_pending(&path, cx).expect("the drain takes the save")
    });
    assert_eq!(
        cx.update(|cx| driver_settings_as_saved(&app_state, cx)),
        request(60, "2s")
    );

    let failed = Err(dbflux_storage::error::StorageError::Data(
        "refused".to_string(),
    ));
    drop(guard);
    cx.update(|cx| super::finish(&path, taken, failed, cx));
    assert_eq!(
        cx.update(|cx| driver_settings_as_saved(&app_state, cx)),
        request(30, "1s"),
        "a failed write falls back to what AppState holds"
    );
}

/// Quitting writes a pending request on the spot instead of dropping it with
/// the background task, and applies it.
#[gpui::test]
fn a_pending_save_is_written_when_the_app_quits(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let outcomes = Outcomes::default();

    cx.update(|cx| {
        persist_driver_settings(&app_state, request(88, "9s"), record(&outcomes, 1), cx);
        flush_pending(cx);
    });

    assert_eq!(stored_interval(&app_state, cx), Some(88));
    assert_eq!(applied_interval(&app_state, cx), Some(88));
    assert_eq!(*outcomes.borrow(), vec![(1, true)]);

    cx.run_until_parked();
    assert_eq!(cx.update(|cx| super::writes_started(cx)), 0);
}

/// A request the drain has taken but not finished is still written when the
/// app quits. Its callback stays with the drain task, so quitting does not
/// run it.
#[gpui::test]
fn quitting_writes_a_request_already_taken_by_the_drain(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let outcomes = Outcomes::default();

    cx.update(|cx| {
        persist_driver_settings(&app_state, request(88, "9s"), record(&outcomes, 1), cx);
        let in_flight = super::take_pending(&db_path(&app_state, cx), cx);
        assert!(in_flight.is_some(), "the drain takes the save");
        flush_pending(cx);
        assert!(outcomes.borrow().is_empty());
    });

    assert_eq!(stored_interval(&app_state, cx), Some(88));
}

/// A stale write that only starts after a newer one was written on quit
/// stores nothing, and its completion never applies the older values over
/// the newer ones.
#[gpui::test]
fn a_stale_completion_never_applies_over_a_newer_one(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let outcomes = Outcomes::default();
    let path = cx.update(|cx| db_path(&app_state, cx));

    let (stale, guard) = cx.update(|cx| {
        persist_driver_settings(&app_state, request(30, "1s"), record(&outcomes, 1), cx);
        let taken = super::take_pending(&path, cx).expect("the drain takes the first save");
        persist_driver_settings(&app_state, request(70, "7s"), record(&outcomes, 2), cx);
        flush_pending(cx);
        taken
    });

    let result = super::write_guarded(&guard, stale.seq, &path, &stale.request);
    assert!(result.is_ok(), "a stale write is skipped, not failed");
    cx.update(|cx| super::finish(&path, stale, result, cx));

    assert_eq!(stored_interval(&app_state, cx), Some(70));
    assert_eq!(applied_interval(&app_state, cx), Some(70));
    assert_eq!(applied_timeout(&app_state, cx).as_deref(), Some("7s"));
    assert_eq!(*outcomes.borrow(), vec![(2, true), (1, true)]);
    assert_eq!(cx.update(|cx| app_state.read(cx).unread_error_count), 0);
}

/// A write that fails on quit goes through the same error report, and its
/// caller hears that it was not saved.
#[gpui::test]
fn a_failed_write_on_quit_is_reported(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let outcomes = Outcomes::default();
    let not_a_database = tempfile::tempdir().expect("scratch directory");

    cx.update(|cx| {
        enqueue(
            not_a_database.path().to_path_buf(),
            app_state.clone(),
            request(45, "15s"),
            record(&outcomes, 1),
            cx,
        );
        flush_pending(cx);
    });

    assert_eq!(*outcomes.borrow(), vec![(1, false)]);
    assert_eq!(applied_interval(&app_state, cx), None);
    assert_eq!(cx.update(|cx| app_state.read(cx).unread_error_count), 1);
}

/// Quitting the app runs the registered quit hook, which writes the request
/// the drain never got to.
#[gpui::test]
fn quitting_the_app_writes_the_pending_save(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let path = cx.update(|cx| db_path(&app_state, cx));

    cx.update(|cx| persist_driver_settings(&app_state, request(88, "9s"), |_, _| {}, cx));
    cx.quit();

    let stored = test_support::query_value_at(
        &path,
        "SELECT refresh_interval_secs FROM cfg_driver_overrides WHERE driver_key = 'postgres'",
        &[],
    )
    .expect("read the stored overrides");
    assert_eq!(stored, Some(test_support::SqlValue::Integer(88)));
}

/// Drivers the new request no longer holds are reset in `AppState`, as the
/// synchronous save did.
#[gpui::test]
fn drivers_missing_from_a_later_save_are_reset_in_app_state(cx: &mut TestAppContext) {
    let app_state = app_state(cx);

    cx.update(|cx| persist_driver_settings(&app_state, request(30, "1s"), |_, _| {}, cx));
    cx.run_until_parked();
    assert_eq!(applied_interval(&app_state, cx), Some(30));

    cx.update(|cx| {
        persist_driver_settings(&app_state, DriverSettingsRequest::default(), |_, _| {}, cx)
    });
    cx.run_until_parked();

    assert_eq!(stored_interval(&app_state, cx), None);
    assert_eq!(applied_interval(&app_state, cx), None);
    assert_eq!(applied_timeout(&app_state, cx), None);
}
