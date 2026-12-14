//! Centralized entry point for opening (or focusing) the Settings window.
//!
//! Only one Settings window may exist at a time. All call sites should go
//! through [`open_or_focus_settings`] so the singleton invariant is preserved
//! regardless of which UI surface (workspace, sidebar footer, connection
//! manager) triggers the action.

use dbflux_ui_base::{AppStateEntity, platform};
use gpui::*;
use gpui_component::Root;

use super::{SettingsCoordinator, SettingsSectionId};

/// Initial Settings window size, from the P1Settings* boards. Shrunk to the
/// display when it does not fit.
const WINDOW_WIDTH: f32 = 1320.0;
const WINDOW_HEIGHT: f32 = 900.0;

/// Smallest Settings window; the navigation and the pages scroll below the
/// initial size.
const WINDOW_MIN_WIDTH: f32 = 800.0;
const WINDOW_MIN_HEIGHT: f32 = 600.0;

/// Opens the Settings window at the SSH tunnels page scrolled to its recorded
/// host keys — or, when a Settings window is already open, moves it there —
/// the recovery path after a host's key changed. `host_port` is the changed
/// key's `host:port`: the recorded keys are filtered to it.
pub fn open_settings_at_ssh_host_keys(
    app_state: Entity<AppStateEntity>,
    host_port: Option<String>,
    cx: &mut App,
) {
    if let Some(handle) = app_state.read(cx).settings_window {
        let revealed = handle.update(cx, |root, window, cx| {
            window.activate_window();

            match root.view().clone().downcast::<SettingsCoordinator>() {
                Ok(coordinator) => {
                    coordinator.update(cx, |coordinator, cx| {
                        coordinator.reveal_ssh_host_keys(host_port.clone(), window, cx);
                    });
                    true
                }
                Err(_) => false,
            }
        });

        if matches!(revealed, Ok(true)) {
            return;
        }
    }

    open_or_focus_settings(
        app_state,
        Some(SettingsSectionId::SshTunnels),
        cx,
        |settings, cx| {
            settings.update(cx, |coordinator, cx| {
                coordinator.pending_reveal_ssh_host_keys = true;
                coordinator.pending_ssh_host_key_filter = host_port;
                coordinator.reveal_pending_ssh_host_keys(cx);
            });
        },
    );
}

/// Opens the Settings window or focuses it if one is already open.
///
/// When a window already exists, focuses it and returns without invoking
/// `setup`. The `section` parameter is only honored when opening a new
/// window — existing windows keep whichever section the user was on.
///
/// `setup` runs inside the new window's `Context<Root>` and is the right
/// place to attach event subscriptions (e.g. forwarding `OpenScript` /
/// `OpenLoginModal` events back to the host entity that opened settings).
pub fn open_or_focus_settings<S>(
    app_state: Entity<AppStateEntity>,
    section: Option<SettingsSectionId>,
    cx: &mut App,
    setup: S,
) where
    S: FnOnce(&Entity<SettingsCoordinator>, &mut App) + 'static,
{
    if let Some(handle) = app_state.read(cx).settings_window {
        match handle.update(cx, |_root, window, _cx| {
            window.activate_window();
        }) {
            Ok(()) => return,
            Err(e) => {
                log::warn!("Stale settings window handle, reopening: {:?}", e);
                app_state.update(cx, |state, _| {
                    state.settings_window = None;
                });
            }
        }
    }

    let bounds = platform::fitted_window_bounds(WINDOW_WIDTH, WINDOW_HEIGHT, cx);

    let mut options = WindowOptions {
        app_id: Some(dbflux_core::ReleaseChannel::current().app_id().into()),
        titlebar: Some(TitlebarOptions {
            title: Some(dbflux_i18n::t!("connection_manager.tab.settings").into()),
            ..Default::default()
        }),
        window_bounds: Some(WindowBounds::Windowed(bounds)),
        focus: true,
        ..Default::default()
    };
    platform::apply_window_options(&mut options, WINDOW_MIN_WIDTH, WINDOW_MIN_HEIGHT);

    let app_state_for_new = app_state.clone();

    let open_result = cx.open_window(options, move |window, cx| {
        dbflux_ui_base::ui_automation::install(window, cx);

        let settings = cx.new(|cx| match section {
            Some(section) => {
                SettingsCoordinator::new_with_section(app_state_for_new, section, window, cx)
            }
            None => SettingsCoordinator::new(app_state_for_new, window, cx),
        });

        setup(&settings, cx);

        cx.new(|cx| Root::new(settings, window, cx))
    });

    let Ok(handle) = open_result else {
        return;
    };

    app_state.update(cx, |state, _| {
        state.settings_window = Some(handle);
    });

    if let Err(e) = handle.update(cx, |_root, window, cx| {
        window.activate_window();
        cx.notify();
    }) {
        log::warn!("Failed to activate settings window: {:?}", e);
    }
}

#[cfg(test)]
mod window_title_i18n_tests {
    #[test]
    fn settings_window_title_key_resolves_in_both_locales() {
        for locale in ["en", "es"] {
            let value = dbflux_i18n::t!("connection_manager.tab.settings", locale = locale);

            assert!(
                !value.is_empty(),
                "connection_manager.tab.settings resolved empty for locale {locale}"
            );
        }
    }
}
