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

// --- Proxies and SSH tunnels: the storage write runs off the foreground ---

fn start_access_writer(app_state: &Entity<AppStateEntity>, window: &mut VisualTestContext) {
    window.update(|_, cx| {
        dbflux_ui_base::access_writer::persist_access_writes_in_background(app_state, cx);
    });
}

fn db_path(
    app_state: &Entity<AppStateEntity>,
    window: &mut VisualTestContext,
) -> std::path::PathBuf {
    window.update(|_, cx| {
        app_state
            .read(cx)
            .storage_runtime()
            .dbflux_db_path()
            .to_path_buf()
    })
}

/// Counts every statement that stores a row of `table` (an insert, or the
/// update an upsert falls back to), so a test can tell how many writes a
/// single user action made.
fn log_writes_to(table: &str, app_state: &Entity<AppStateEntity>, window: &mut VisualTestContext) {
    dbflux_storage::test_support::execute_batch_at(
        &db_path(app_state, window),
        &format!(
            "CREATE TABLE write_log (n INTEGER); \
             CREATE TRIGGER log_insert AFTER INSERT ON {table} BEGIN INSERT INTO write_log VALUES (1); END; \
             CREATE TRIGGER log_update AFTER UPDATE ON {table} BEGIN INSERT INTO write_log VALUES (1); END;"
        ),
    )
    .expect("install the write log");
}

fn logged_writes(app_state: &Entity<AppStateEntity>, window: &mut VisualTestContext) -> usize {
    dbflux_storage::test_support::query_column_at(
        &db_path(app_state, window),
        "SELECT n FROM write_log",
        &[],
    )
    .expect("read the write log")
    .len()
}

fn stored_config(
    app_state: &Entity<AppStateEntity>,
    window: &mut VisualTestContext,
) -> dbflux_app::config_loader::LoadedConfig {
    let reader = StorageRuntime::for_path(db_path(app_state, window)).expect("reopen database");

    dbflux_app::config_loader::load_config(&reader).expect("load configuration")
}

fn unread_errors(app_state: &Entity<AppStateEntity>, window: &mut VisualTestContext) -> u32 {
    window.update(|_, cx| app_state.read(cx).unread_error_count)
}

fn proxies_section(
    settings: &Entity<SettingsCoordinator>,
    window: &mut VisualTestContext,
) -> Entity<crate::settings::proxies_section::ProxiesSection> {
    window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::Proxies(section) => section.clone(),
        _ => unreachable!("the proxies section is open"),
    })
}

fn tunnels_section(
    settings: &Entity<SettingsCoordinator>,
    window: &mut VisualTestContext,
) -> Entity<crate::settings::ssh_tunnels_section::SshTunnelsSection> {
    window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::SshTunnels(section) => section.clone(),
        _ => unreachable!("the SSH tunnels section is open"),
    })
}

/// Fills the name of a new proxy and saves it, as the Save button does.
fn save_new_proxy(
    settings: &Entity<SettingsCoordinator>,
    name: &str,
    window: &mut VisualTestContext,
) {
    let section = proxies_section(settings, window);
    window.update(|window, cx| {
        section.update(cx, |section, cx| {
            section
                .input_proxy_name
                .update(cx, |input, cx| input.set_value(name, window, cx));
            section.save_proxy(window, cx);
        });
    });
}

fn save_new_tunnel(
    settings: &Entity<SettingsCoordinator>,
    name: &str,
    window: &mut VisualTestContext,
) {
    let section = tunnels_section(settings, window);
    window.update(|window, cx| {
        section.update(cx, |section, cx| {
            section
                .input_tunnel_name
                .update(cx, |input, cx| input.set_value(name, window, cx));
            section.save_tunnel(window, cx);
        });
    });
}

fn request_transition_unparked(
    settings: &Entity<SettingsCoordinator>,
    target: SettingsSectionId,
    window: &mut VisualTestContext,
) {
    window.update(|window, cx| {
        settings.update(cx, |settings, cx| {
            settings.request_section_transition(target, window, cx);
        });
    });
}

/// The list, the selection and the form are settled when the save returns,
/// so leaving the section right away neither prompts nor loses the proxy,
/// and the one write lands once the executor runs.
#[gpui::test]
fn saving_a_proxy_and_switching_away_at_once_does_not_prompt(cx: &mut TestAppContext) {
    let (settings, app_state, window) = open_settings_at(SettingsSectionId::Proxies, cx);
    start_access_writer(&app_state, window);
    log_writes_to("cfg_proxy_profiles", &app_state, window);

    save_new_proxy(&settings, "corp", window);

    let section = proxies_section(&settings, window);
    let (selected, proxy_count) = window.update(|_, cx| {
        (
            section.read(cx).proxy_selected_idx,
            app_state.read(cx).proxies().len(),
        )
    });
    assert_eq!(proxy_count, 1, "the list holds the proxy at once");
    assert_eq!(selected, Some(0), "the saved proxy is selected by id");
    assert!(stored_config(&app_state, window).proxy_profiles.is_empty());

    request_transition_unparked(&settings, SettingsSectionId::About, window);
    window.run_until_parked();

    assert_eq!(active_section(window, &settings), SettingsSectionId::About);
    assert!(!confirm_visible(&settings, window));
    assert_eq!(stored_config(&app_state, window).proxy_profiles.len(), 1);
    assert_eq!(
        logged_writes(&app_state, window),
        1,
        "one write per user action"
    );
    assert_eq!(unread_errors(&app_state, window), 0);
}

#[gpui::test]
fn editing_a_saved_proxy_makes_one_write(cx: &mut TestAppContext) {
    let (settings, app_state, window) = open_settings_at(SettingsSectionId::Proxies, cx);
    start_access_writer(&app_state, window);
    save_new_proxy(&settings, "corp", window);
    window.run_until_parked();
    log_writes_to("cfg_proxy_profiles", &app_state, window);

    let proxy = window.update(|_, cx| app_state.read(cx).proxies()[0].clone());
    let section = proxies_section(&settings, window);
    window.update(|window, cx| {
        section.update(cx, |section, cx| {
            section.edit_proxy(&proxy, window, cx);
            section
                .input_proxy_name
                .update(cx, |input, cx| input.set_value("corp renamed", window, cx));
            section.save_proxy(window, cx);
        });
    });
    window.run_until_parked();

    assert_eq!(logged_writes(&app_state, window), 1);
    let stored = stored_config(&app_state, window).proxy_profiles;
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].name, "corp renamed");
}

/// A failed write is reported once. The list keeps the proxy and the store
/// does not have it; the screen stays as it was after a save.
#[gpui::test]
fn a_failed_proxy_write_is_reported_once_and_the_list_keeps_the_proxy(cx: &mut TestAppContext) {
    let (settings, app_state, window) = open_settings_at(SettingsSectionId::Proxies, cx);
    start_access_writer(&app_state, window);
    dbflux_storage::test_support::execute_batch_at(
        &db_path(&app_state, window),
        "CREATE TRIGGER refuse_proxies BEFORE INSERT ON cfg_proxy_profiles \
         BEGIN SELECT RAISE(ABORT, 'refused'); END;",
    )
    .expect("install trigger");

    save_new_proxy(&settings, "corp", window);
    window.run_until_parked();

    assert_eq!(unread_errors(&app_state, window), 1);
    assert_eq!(window.update(|_, cx| app_state.read(cx).proxies().len()), 1);
    assert!(stored_config(&app_state, window).proxy_profiles.is_empty());
    let section = proxies_section(&settings, window);
    let selected = window.update(|_, cx| section.read(cx).proxy_selected_idx);
    assert_eq!(selected, Some(0));
}

#[gpui::test]
fn saving_a_tunnel_and_switching_away_at_once_does_not_prompt(cx: &mut TestAppContext) {
    let (settings, app_state, window) = open_settings_at(SettingsSectionId::SshTunnels, cx);
    start_access_writer(&app_state, window);
    log_writes_to("cfg_ssh_tunnel_profiles", &app_state, window);

    save_new_tunnel(&settings, "bastion", window);

    let section = tunnels_section(&settings, window);
    let (selected, tunnel_count) = window.update(|_, cx| {
        (
            section.read(cx).ssh_selected_idx,
            app_state.read(cx).ssh_tunnels().len(),
        )
    });
    assert_eq!(tunnel_count, 1);
    assert_eq!(selected, Some(0));
    assert!(stored_config(&app_state, window).ssh_tunnels.is_empty());

    request_transition_unparked(&settings, SettingsSectionId::About, window);
    window.run_until_parked();

    assert_eq!(active_section(window, &settings), SettingsSectionId::About);
    assert!(!confirm_visible(&settings, window));
    assert_eq!(stored_config(&app_state, window).ssh_tunnels.len(), 1);
    assert_eq!(logged_writes(&app_state, window), 1);
    assert_eq!(unread_errors(&app_state, window), 0);
}

/// Confirming the delete of a proxy that a connection profile uses: the
/// profile ends without the proxy, the proxy row is gone, nothing failed.
#[gpui::test]
fn deleting_a_proxy_in_use_through_the_screen_settles_without_errors(cx: &mut TestAppContext) {
    let (settings, app_state, window) = open_settings_at(SettingsSectionId::Proxies, cx);
    start_access_writer(&app_state, window);
    let proxy = dbflux_core::ProxyProfile::new("corp", dbflux_core::ProxyKind::Http);
    let mut profile =
        dbflux_core::ConnectionProfile::new("via proxy", dbflux_core::DbConfig::default_postgres());
    profile.proxy_profile_id = Some(proxy.id);
    profile.access_kind = Some(dbflux_core::access::AccessKind::Proxy {
        proxy_profile_id: proxy.id,
    });
    window.update(|_, cx| {
        app_state.update(cx, |state, _| {
            state.add_proxy(proxy.clone());
            state.add_profile_in_folder(profile.clone(), None);
        });
    });
    window.run_until_parked();
    assert_eq!(
        stored_config(&app_state, window).profiles[0].proxy_profile_id,
        Some(proxy.id)
    );

    let section = proxies_section(&settings, window);
    window.update(|_, cx| {
        section.update(cx, |section, cx| {
            section.request_delete_proxy(proxy.id, cx);
            section.confirm_delete_proxy(cx);
        });
    });
    window.run_until_parked();

    let stored = stored_config(&app_state, window);
    assert!(stored.proxy_profiles.is_empty());
    assert_eq!(stored.profiles.len(), 1);
    assert_eq!(stored.profiles[0].proxy_profile_id, None);
    assert_eq!(unread_errors(&app_state, window), 0);
}

#[gpui::test]
fn editing_a_saved_tunnel_makes_one_write_and_keeps_the_selection(cx: &mut TestAppContext) {
    let (settings, app_state, window) = open_settings_at(SettingsSectionId::SshTunnels, cx);
    start_access_writer(&app_state, window);
    save_new_tunnel(&settings, "bastion", window);
    window.run_until_parked();
    log_writes_to("cfg_ssh_tunnel_profiles", &app_state, window);

    let tunnel = window.update(|_, cx| app_state.read(cx).ssh_tunnels()[0].clone());
    let section = tunnels_section(&settings, window);
    window.update(|window, cx| {
        section.update(cx, |section, cx| {
            section.edit_tunnel(&tunnel, window, cx);
            section.input_tunnel_name.update(cx, |input, cx| {
                input.set_value("bastion renamed", window, cx)
            });
            section.save_tunnel(window, cx);
        });
    });
    let selected = window.update(|_, cx| section.read(cx).ssh_selected_idx);
    assert_eq!(selected, Some(0), "the edited tunnel is selected by id");

    request_transition_unparked(&settings, SettingsSectionId::About, window);
    window.run_until_parked();

    assert_eq!(active_section(window, &settings), SettingsSectionId::About);
    assert!(!confirm_visible(&settings, window));
    assert_eq!(logged_writes(&app_state, window), 1);
    let stored = stored_config(&app_state, window).ssh_tunnels;
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].name, "bastion renamed");
    assert_eq!(unread_errors(&app_state, window), 0);
}

#[gpui::test]
fn deleting_a_tunnel_through_the_screen_makes_one_write_and_does_not_prompt(
    cx: &mut TestAppContext,
) {
    let (settings, app_state, window) = open_settings_at(SettingsSectionId::SshTunnels, cx);
    start_access_writer(&app_state, window);
    save_new_tunnel(&settings, "bastion", window);
    window.run_until_parked();
    dbflux_storage::test_support::execute_batch_at(
        &db_path(&app_state, window),
        "CREATE TABLE write_log (n INTEGER); \
         CREATE TRIGGER log_delete AFTER DELETE ON cfg_ssh_tunnel_profiles \
         BEGIN INSERT INTO write_log VALUES (1); END;",
    )
    .expect("install the delete log");

    let tunnel = window.update(|_, cx| app_state.read(cx).ssh_tunnels()[0].clone());
    let section = tunnels_section(&settings, window);
    window.update(|_, cx| {
        section.update(cx, |section, cx| {
            section.request_delete_tunnel(tunnel.id, cx);
            section.confirm_delete_tunnel(cx);
        });
    });
    let (listed, selected) = window.update(|_, cx| {
        (
            app_state.read(cx).ssh_tunnels().len(),
            section.read(cx).ssh_selected_idx,
        )
    });
    assert_eq!(listed, 0, "the list drops the tunnel at once");
    assert_eq!(selected, None);
    assert_eq!(stored_config(&app_state, window).ssh_tunnels.len(), 1);

    request_transition_unparked(&settings, SettingsSectionId::About, window);
    window.run_until_parked();

    assert_eq!(active_section(window, &settings), SettingsSectionId::About);
    assert!(!confirm_visible(&settings, window));
    assert!(stored_config(&app_state, window).ssh_tunnels.is_empty());
    assert_eq!(logged_writes(&app_state, window), 1);
    assert_eq!(unread_errors(&app_state, window), 0);
}

fn pending_host_key_reveal(
    window: &mut VisualTestContext,
    settings: &Entity<SettingsCoordinator>,
) -> Option<u8> {
    window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::SshTunnels(section) => {
            Some(section.read(cx).pending_reveal_host_keys)
        }
        _ => None,
    })
}

/// The Connection Manager's Open Settings action moves an open Settings
/// window from another page to the SSH tunnels page and starts the scroll to
/// its recorded host keys.
#[gpui::test]
fn revealing_the_host_keys_moves_to_the_ssh_tunnels_page_and_scrolls(cx: &mut TestAppContext) {
    let (settings, window) = open_settings(cx);

    window.update(|window, cx| {
        settings.update(cx, |settings, cx| {
            settings.reveal_ssh_host_keys(None, window, cx)
        });
    });

    assert_eq!(
        active_section(window, &settings),
        SettingsSectionId::SshTunnels
    );
    assert!(
        pending_host_key_reveal(window, &settings).is_some_and(|frames| frames > 0),
        "the page scrolls to the recorded host keys"
    );

    for _ in 0..4 {
        window.update(|window, _| window.refresh());
        window.run_until_parked();
    }
    assert_eq!(
        pending_host_key_reveal(window, &settings),
        Some(0),
        "the scroll runs over the next frames and stops"
    );
}

/// Revealing the host keys with a `host:port` pre-sets the recorded keys'
/// search to it and shows the arrival note; revealing without one leaves the
/// filter empty.
#[gpui::test]
fn revealing_the_host_keys_pre_sets_the_filter_to_the_changed_host(cx: &mut TestAppContext) {
    let (settings, window) = open_settings(cx);

    window.update(|window, cx| {
        settings.update(cx, |settings, cx| {
            settings.reveal_ssh_host_keys(Some("bastion.example.com:22".to_string()), window, cx)
        });
    });
    window.run_until_parked();

    assert_eq!(
        window.update(|_, cx| settings.read(cx).ssh_host_key_filter(cx)),
        Some(("bastion.example.com:22".to_string(), true))
    );
}

/// A page with unsaved changes asks before it is left, as any section switch
/// does; the scroll to the host keys happens once the user confirms.
#[gpui::test]
fn revealing_the_host_keys_waits_for_the_discard_confirmation(cx: &mut TestAppContext) {
    let (settings, window) = open_settings(cx);
    stage_unsaved_theme_change(&settings, window);

    window.update(|window, cx| {
        settings.update(cx, |settings, cx| {
            settings.reveal_ssh_host_keys(None, window, cx)
        });
    });
    window.run_until_parked();

    assert_eq!(
        active_section(window, &settings),
        SettingsSectionId::Appearance,
        "unsaved changes are not discarded without a confirmation"
    );
    assert!(window.update(|_, cx| settings.read(cx).section_confirm.read(cx).is_visible()));

    window.update(|window, cx| {
        settings.update(cx, |settings, cx| {
            settings.confirm_section_transition(window, cx);
        });
    });
    window.run_until_parked();

    assert_eq!(
        active_section(window, &settings),
        SettingsSectionId::SshTunnels
    );
    assert!(
        pending_host_key_reveal(window, &settings).is_some_and(|frames| frames > 0),
        "confirming starts the scroll on the SSH tunnels page"
    );
}

/// Cancelling the discard prompt drops the reveal that was waiting behind it:
/// a later ordinary switch to the SSH tunnels page must not scroll.
#[gpui::test]
fn cancelling_the_discard_prompt_drops_the_pending_host_key_reveal(cx: &mut TestAppContext) {
    let (settings, window) = open_settings(cx);
    stage_unsaved_theme_change(&settings, window);

    window.update(|window, cx| {
        settings.update(cx, |settings, cx| {
            settings.reveal_ssh_host_keys(None, window, cx)
        });
    });
    window.update(|_, cx| {
        settings.update(cx, |settings, cx| settings.cancel_section_transition(cx));
    });

    window.update(|window, cx| {
        settings.update(cx, |settings, cx| {
            settings.request_section_transition(SettingsSectionId::SshTunnels, window, cx);
            settings.confirm_section_transition(window, cx);
        });
    });
    window.run_until_parked();

    assert_eq!(
        active_section(window, &settings),
        SettingsSectionId::SshTunnels
    );
    assert_eq!(
        pending_host_key_reveal(window, &settings),
        Some(0),
        "the cancelled reveal must not fire on a later ordinary switch"
    );
}

/// PRESERVE: a plain section switch does not scroll anything.
#[gpui::test]
fn an_ordinary_switch_to_the_ssh_tunnels_page_does_not_reveal(cx: &mut TestAppContext) {
    let (settings, window) = open_settings(cx);

    window.update(|window, cx| {
        settings.update(cx, |settings, cx| {
            settings.request_section_transition(SettingsSectionId::SshTunnels, window, cx);
        });
    });
    window.run_until_parked();

    assert_eq!(
        pending_host_key_reveal(window, &settings),
        Some(0),
        "no reveal was asked for"
    );
}
