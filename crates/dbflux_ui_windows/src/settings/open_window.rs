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

/// Opens the Settings window at Sync, or moves the open one there. `setup` is
/// that of [`open_or_focus_settings`].
pub fn open_settings_at_sync<S>(app_state: Entity<AppStateEntity>, cx: &mut App, setup: S)
where
    S: FnOnce(&Entity<SettingsCoordinator>, &mut App) + 'static,
{
    if let Some(handle) = app_state.read(cx).settings_window {
        let shown = handle.update(cx, |root, window, cx| {
            window.activate_window();

            match root.view().clone().downcast::<SettingsCoordinator>() {
                Ok(coordinator) => {
                    coordinator.update(cx, |coordinator, cx| {
                        coordinator.request_section_transition(SettingsSectionId::Sync, window, cx);
                    });
                    true
                }
                Err(_) => false,
            }
        });

        if matches!(shown, Ok(true)) {
            return;
        }
    }

    open_or_focus_settings(app_state, Some(SettingsSectionId::Sync), cx, setup);
}

/// Opens the Settings window or focuses it if one is already open.
///
/// When a window already exists, or is still being opened by an earlier call,
/// focuses it (or does nothing, while it has no handle yet) and returns without
/// invoking `setup`. The `section` parameter is only honored when opening a new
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

    // `open_window` returns a task, so the handle is stored one turn after the
    // call. A second call in that gap would find neither a handle nor a window.
    if app_state.read(cx).settings_window_opening {
        return;
    }
    app_state.update(cx, |state, _| {
        state.settings_window_opening = true;
    });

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

    let open_task = cx.open_window(options, move |window, cx| {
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

    cx.spawn(async move |cx| {
        let handle = match open_task.await {
            Ok(handle) => handle,
            Err(error) => {
                log::warn!("Failed to open settings window: {:?}", error);
                cx.update(|cx| {
                    app_state.update(cx, |state, _| {
                        state.settings_window_opening = false;
                    });
                });
                return;
            }
        };

        cx.update(|cx| {
            app_state.update(cx, |state, _| {
                state.settings_window = Some(handle);
                state.settings_window_opening = false;
            });

            if let Err(e) = handle.update(cx, |_root, window, cx| {
                window.activate_window();
                cx.notify();
            }) {
                log::warn!("Failed to activate settings window: {:?}", e);
            }
        });
    })
    .detach();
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

#[cfg(test)]
mod open_window_tests {
    use super::{AppStateEntity, Entity, Root, SettingsCoordinator, open_or_focus_settings};
    use dbflux_storage::bootstrap::StorageRuntime;
    use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
    use gpui::{AppContext as _, TestAppContext};

    fn app_state(cx: &mut TestAppContext) -> Entity<AppStateEntity> {
        cx.update(gpui_component::init);
        cx.update(dbflux_components::theme::init);
        cx.update(dbflux_ui_base::keymap::init_keymap);
        cx.update(|cx| {
            let host = cx.new(|_| ToastHost::new());
            cx.set_global(ToastGlobal { host });
            cx.new(|_| {
                let runtime = StorageRuntime::in_memory().expect("in-memory storage");
                AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
            })
        })
    }

    fn settings_windows(cx: &mut TestAppContext) -> usize {
        cx.update(|cx| {
            cx.windows()
                .into_iter()
                .filter_map(|handle| handle.downcast::<Root>())
                .filter(|handle| {
                    handle
                        .read_with(cx, |root, _| {
                            root.view()
                                .clone()
                                .downcast::<SettingsCoordinator>()
                                .is_ok()
                        })
                        .unwrap_or(false)
                })
                .count()
        })
    }

    #[gpui::test]
    fn two_opens_in_a_row_open_one_settings_window(cx: &mut TestAppContext) {
        let app_state = app_state(cx);

        cx.update(|cx| {
            open_or_focus_settings(app_state.clone(), None, cx, |_, _| {});
            open_or_focus_settings(app_state.clone(), None, cx, |_, _| {});
        });
        cx.run_until_parked();

        assert_eq!(settings_windows(cx), 1, "the second open found the first");
        let recorded = cx.update(|cx| app_state.read(cx).settings_window);
        assert!(recorded.is_some(), "the opened window is recorded");
    }

    #[gpui::test]
    fn an_open_after_the_window_settled_focuses_it(cx: &mut TestAppContext) {
        let app_state = app_state(cx);

        cx.update(|cx| open_or_focus_settings(app_state.clone(), None, cx, |_, _| {}));
        cx.run_until_parked();
        cx.update(|cx| open_or_focus_settings(app_state.clone(), None, cx, |_, _| {}));
        cx.run_until_parked();

        assert_eq!(settings_windows(cx), 1);
    }

    #[gpui::test]
    fn an_open_after_the_window_closed_opens_a_new_one(cx: &mut TestAppContext) {
        let app_state = app_state(cx);

        cx.update(|cx| open_or_focus_settings(app_state.clone(), None, cx, |_, _| {}));
        cx.run_until_parked();
        let handle = cx
            .update(|cx| app_state.read(cx).settings_window)
            .expect("the opened window is recorded");
        cx.update(|cx| {
            handle
                .update(cx, |_, window, _| window.remove_window())
                .expect("close the settings window");
        });
        cx.run_until_parked();
        assert_eq!(settings_windows(cx), 0);

        cx.update(|cx| open_or_focus_settings(app_state.clone(), None, cx, |_, _| {}));
        cx.run_until_parked();

        assert_eq!(settings_windows(cx), 1, "a closed window is opened again");
    }

    #[gpui::test]
    fn an_open_at_sync_moves_the_open_window_there(cx: &mut TestAppContext) {
        let app_state = app_state(cx);
        cx.executor().allow_parking();
        cx.update(|cx| {
            let keyring = std::sync::Arc::new(crate::settings::sync_section::tests::NoKeyring);
            dbflux_ui_base::sync::test_support::install(&app_state, keyring, cx)
        });
        cx.update(|cx| open_or_focus_settings(app_state.clone(), None, cx, |_, _| {}));
        cx.run_until_parked();

        cx.update(|cx| super::open_settings_at_sync(app_state.clone(), cx, |_, _| {}));
        cx.run_until_parked();

        assert_eq!(settings_windows(cx), 1);
        assert_eq!(
            shown_in_window(cx, &app_state),
            super::SettingsSectionId::Sync
        );
    }

    fn shown_in_window(
        cx: &mut TestAppContext,
        app_state: &gpui::Entity<AppStateEntity>,
    ) -> super::SettingsSectionId {
        let handle = cx
            .update(|cx| app_state.read(cx).settings_window)
            .expect("the opened window is recorded");
        let shown = cx.update(|cx| {
            handle.read_with(cx, |root, cx| {
                root.view()
                    .clone()
                    .downcast::<SettingsCoordinator>()
                    .map(|settings| settings.read(cx).shown_section())
                    .ok()
            })
        });

        shown.expect("open").expect("the settings window")
    }

    /// The navigation ids listed for `query`.
    fn listed(
        cx: &mut gpui::VisualTestContext,
        settings: &gpui::Entity<SettingsCoordinator>,
        query: &str,
    ) -> Vec<String> {
        cx.update(|window, cx| {
            settings.update(cx, |settings, cx| {
                settings.nav_search.update(cx, |input, cx| {
                    input.set_value(query.to_owned(), window, cx)
                });
                settings.apply_nav_search(cx);
                settings
                    .sidebar_tree
                    .rows()
                    .iter()
                    .map(|row| row.id.to_string())
                    .collect()
            })
        })
    }

    #[gpui::test]
    fn without_sync_its_section_is_nowhere_and_cannot_be_opened(cx: &mut TestAppContext) {
        let app_state = app_state(cx);
        let sync = super::SettingsSectionId::Sync;
        let general = super::SettingsSectionId::General;
        let (settings, window) = cx.add_window_view(|window, cx| {
            SettingsCoordinator::new_with_section(app_state.clone(), sync, window, cx)
        });
        window.run_until_parked();
        let shown = |window: &mut gpui::VisualTestContext| {
            window.update(|_, cx| settings.read(cx).shown_section())
        };
        assert_eq!(shown(window), general, "a window asked for it");

        for query in ["", "sync"] {
            let ids = listed(window, &settings, query);
            assert!(!ids.iter().any(|id| id == "sync"), "{query}: {ids:?}");
        }

        window.update(|window, cx| {
            settings.update(cx, |settings, cx| {
                settings.request_section_transition(sync, window, cx);
                settings.set_active_section(sync, window, cx);
            })
        });
        window.run_until_parked();
        assert_eq!(shown(window), general, "a switch to it");
    }

    #[gpui::test]
    fn without_sync_an_open_at_sync_shows_another_section(cx: &mut TestAppContext) {
        let app_state = app_state(cx);

        cx.update(|cx| super::open_settings_at_sync(app_state.clone(), cx, |_, _| {}));
        cx.run_until_parked();

        assert_eq!(
            shown_in_window(cx, &app_state),
            super::SettingsSectionId::General
        );
    }
}
