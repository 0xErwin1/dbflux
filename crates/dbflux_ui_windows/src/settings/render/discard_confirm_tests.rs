// Explicit imports rather than the parent glob: combining `use super::*`
// with `#[gpui::test]` sends the gpui_macros expansion into unbounded
// recursion.
use super::SettingsCoordinator;
use crate::settings::{ActiveSettingsSection, SettingsSectionId};
use dbflux_core::ThemeSetting;
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};
use std::cell::RefCell;
use std::rc::Rc;

fn open_settings(cx: &mut TestAppContext) -> (Entity<SettingsCoordinator>, &mut VisualTestContext) {
    let (settings, _, window) = open_settings_at(SettingsSectionId::Appearance, cx);
    (settings, window)
}

fn open_settings_at(
    section: SettingsSectionId,
    cx: &mut TestAppContext,
) -> (
    Entity<SettingsCoordinator>,
    Entity<AppStateEntity>,
    &mut VisualTestContext,
) {
    cx.update(gpui_component::init);
    cx.update(dbflux_components::theme::init);
    cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host });
    });

    let app_state: Entity<AppStateEntity> = cx.update(|cx| {
        cx.new(|_| {
            let runtime = StorageRuntime::in_memory().expect("in-memory storage");
            AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
        })
    });

    cx.update(|cx| {
        cx.set_global(dbflux_ui_base::AppStateGlobal {
            entity: app_state.clone(),
        });
    });

    let slot: Rc<RefCell<Option<Entity<SettingsCoordinator>>>> = Rc::default();
    let opened_app_state = app_state.clone();
    let (_, window) = cx.add_window_view({
        let slot = slot.clone();
        move |window, cx| {
            let settings =
                cx.new(|cx| SettingsCoordinator::new_with_section(app_state, section, window, cx));
            slot.replace(Some(settings.clone()));
            gpui_component::Root::new(settings, window, cx)
        }
    });
    window.run_until_parked();

    let settings = slot.borrow().clone().expect("the settings window is built");
    (settings, opened_app_state, window)
}

/// Stages an unsaved theme change so the section reports dirty.
fn stage_unsaved_theme_change(
    settings: &Entity<SettingsCoordinator>,
    window: &mut VisualTestContext,
) {
    window.update(|_, cx| {
        let section = match &settings.read(cx).active_section_entity {
            ActiveSettingsSection::Appearance(section) => section.clone(),
            _ => unreachable!("the appearance section is open"),
        };
        section.update(cx, |section, _| {
            section.gen_settings.theme = ThemeSetting::Light;
        });
    });
}

fn active_section(
    window: &mut VisualTestContext,
    settings: &Entity<SettingsCoordinator>,
) -> SettingsSectionId {
    window.update(|_, cx| settings.read(cx).active_section)
}

#[gpui::test]
fn a_dirty_section_switch_confirms_through_the_shared_modal(cx: &mut TestAppContext) {
    let (settings, window) = open_settings(cx);
    stage_unsaved_theme_change(&settings, window);

    // The dirty section opens the shared confirmation instead of
    // switching, and the confirmation takes focus.
    window.update(|window, cx| {
        settings.update(cx, |settings, cx| {
            settings.request_section_transition(SettingsSectionId::About, window, cx);
        });
    });
    window.run_until_parked();

    assert_eq!(
        active_section(window, &settings),
        SettingsSectionId::Appearance,
        "a dirty section does not switch before the confirmation"
    );
    assert!(
        window.update(|_, cx| settings.read(cx).section_confirm.read(cx).is_visible()),
        "the discard confirmation opens"
    );
    assert!(
        window.update(|window, cx| settings
            .read(cx)
            .section_confirm
            .read(cx)
            .contains_focus(window, cx)),
        "opening the confirmation moves focus into it"
    );

    // Cancelling keeps the section and closes the confirmation.
    window.update(|_, cx| {
        settings.update(cx, |settings, cx| {
            settings
                .section_confirm
                .update(cx, |confirm, cx| confirm.cancel(cx));
        });
    });
    window.run_until_parked();
    assert!(
        !window.update(|_, cx| settings.read(cx).section_confirm.read(cx).is_visible()),
        "cancelling closes the confirmation"
    );
    assert_eq!(
        active_section(window, &settings),
        SettingsSectionId::Appearance,
        "cancelling keeps the current section"
    );
    assert!(
        window.update(|_, cx| settings.read(cx).pending_section_confirm.is_none()),
        "cancelling clears the pending switch"
    );

    // Confirming switches to the requested section.
    window.update(|window, cx| {
        settings.update(cx, |settings, cx| {
            settings.request_section_transition(SettingsSectionId::About, window, cx);
        });
    });
    window.run_until_parked();
    window.update(|_, cx| {
        settings.update(cx, |settings, cx| {
            settings
                .section_confirm
                .update(cx, |confirm, cx| confirm.confirm(cx));
        });
    });
    window.run_until_parked();
    assert!(
        !window.update(|_, cx| settings.read(cx).section_confirm.read(cx).is_visible()),
        "confirming closes the confirmation"
    );
    assert_eq!(
        active_section(window, &settings),
        SettingsSectionId::About,
        "confirming switches to the requested section"
    );
}

fn drivers_section(
    settings: &Entity<SettingsCoordinator>,
    window: &mut VisualTestContext,
) -> Entity<crate::settings::drivers_section::DriversSection> {
    window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::Drivers(section) => section.clone(),
        _ => unreachable!("the drivers section is open"),
    })
}

/// Sets the refresh interval override of `postgres` in the open section.
fn edit_driver_override(
    settings: &Entity<SettingsCoordinator>,
    interval: u32,
    window: &mut VisualTestContext,
) {
    let section = drivers_section(settings, window);
    window.update(|_, cx| {
        section.update(cx, |section, _| {
            section.drv_overrides.insert(
                dbflux_core::DriverKey::from("postgres"),
                dbflux_core::GlobalOverrides {
                    refresh_interval_secs: Some(interval),
                    ..Default::default()
                },
            );
        });
    });
}

fn save_drivers(settings: &Entity<SettingsCoordinator>, window: &mut VisualTestContext) {
    let section = drivers_section(settings, window);
    window.update(|window, cx| {
        section.update(cx, |section, cx| section.save_driver_settings(window, cx));
    });
}

fn request_transition(
    settings: &Entity<SettingsCoordinator>,
    target: SettingsSectionId,
    window: &mut VisualTestContext,
) {
    window.update(|window, cx| {
        settings.update(cx, |settings, cx| {
            settings.request_section_transition(target, window, cx);
        });
    });
    window.run_until_parked();
}

fn applied_interval(
    app_state: &Entity<AppStateEntity>,
    window: &mut VisualTestContext,
) -> Option<u32> {
    window.update(|_, cx| {
        app_state
            .read(cx)
            .driver_overrides()
            .get(&dbflux_core::DriverKey::from("postgres"))
            .and_then(|overrides| overrides.refresh_interval_secs)
    })
}

fn confirm_visible(settings: &Entity<SettingsCoordinator>, window: &mut VisualTestContext) -> bool {
    window.update(|_, cx| settings.read(cx).section_confirm.read(cx).is_visible())
}

#[gpui::test]
fn switching_away_while_a_driver_save_is_written_does_not_prompt(cx: &mut TestAppContext) {
    let (settings, app_state, window) = open_settings_at(SettingsSectionId::Drivers, cx);
    edit_driver_override(&settings, 45, window);
    save_drivers(&settings, window);

    assert_eq!(
        applied_interval(&app_state, window),
        None,
        "the write has not landed yet"
    );

    request_transition(&settings, SettingsSectionId::About, window);

    assert_eq!(active_section(window, &settings), SettingsSectionId::About);
    assert!(!confirm_visible(&settings, window));
    assert_eq!(applied_interval(&app_state, window), Some(45));
}

#[gpui::test]
fn an_edit_after_a_save_still_prompts(cx: &mut TestAppContext) {
    let (settings, _app_state, window) = open_settings_at(SettingsSectionId::Drivers, cx);
    edit_driver_override(&settings, 45, window);
    save_drivers(&settings, window);
    edit_driver_override(&settings, 60, window);

    request_transition(&settings, SettingsSectionId::About, window);

    assert_eq!(
        active_section(window, &settings),
        SettingsSectionId::Drivers
    );
    assert!(confirm_visible(&settings, window));
}

#[gpui::test]
fn a_failed_driver_save_prompts_on_switch(cx: &mut TestAppContext) {
    let (settings, app_state, window) = open_settings_at(SettingsSectionId::Drivers, cx);
    window.update(|_, cx| {
        dbflux_storage::test_support::execute_batch(
            app_state.read(cx).storage_runtime(),
            "CREATE TRIGGER refuse_driver_overrides BEFORE INSERT ON cfg_driver_overrides \
             BEGIN SELECT RAISE(ABORT, 'refused'); END;",
        )
        .expect("install trigger");
    });
    edit_driver_override(&settings, 45, window);
    save_drivers(&settings, window);
    window.run_until_parked();

    assert_eq!(
        window.update(|_, cx| app_state.read(cx).unread_error_count),
        1
    );
    assert_eq!(applied_interval(&app_state, window), None);

    request_transition(&settings, SettingsSectionId::About, window);

    assert_eq!(
        active_section(window, &settings),
        SettingsSectionId::Drivers
    );
    assert!(confirm_visible(&settings, window));
}

#[gpui::test]
fn a_section_rebuilt_during_a_driver_write_holds_the_saved_values(cx: &mut TestAppContext) {
    let (settings, app_state, window) = open_settings_at(SettingsSectionId::Drivers, cx);
    edit_driver_override(&settings, 45, window);
    save_drivers(&settings, window);

    // Away and back before the write lands: `request_transition` parks, so
    // go back through the coordinator without running the executor between.
    window.update(|window, cx| {
        settings.update(cx, |settings, cx| {
            settings.request_section_transition(SettingsSectionId::About, window, cx);
            settings.request_section_transition(SettingsSectionId::Drivers, window, cx);
        });
    });

    let section = drivers_section(&settings, window);
    let (interval, dirty) = window.update(|_, cx| {
        let section = section.read(cx);
        (
            section
                .drv_overrides
                .get(&dbflux_core::DriverKey::from("postgres"))
                .and_then(|overrides| overrides.refresh_interval_secs),
            section.has_unsaved_driver_changes(cx),
        )
    });
    assert_eq!(interval, Some(45));
    assert!(!dirty);

    window.run_until_parked();
    assert_eq!(applied_interval(&app_state, window), Some(45));
}
