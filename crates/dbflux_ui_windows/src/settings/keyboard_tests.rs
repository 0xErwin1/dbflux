//! Keyboard tests of the settings window: the keymap's FormNavigation keys
//! reach the navigation and the sections as commands, and the segmented
//! fields answer Left and Right.

use super::hooks_section::{HookFocus, HookFormField};
use super::keybindings_section::{KeybindingsListItem, KeybindingsSelection};
use super::{ActiveSettingsSection, SettingsCoordinator, SettingsFocus, SettingsSectionId};
use dbflux_app::keymap::{Command, ContextId};
use dbflux_core::{HookExecutionMode, ThemeSetting};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::keymap::init_keymap;
use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
use gpui::{AppContext as _, Entity, KeyDownEvent, Keystroke, TestAppContext, VisualTestContext};
use std::cell::RefCell;
use std::rc::Rc;

fn open_settings(
    cx: &mut TestAppContext,
    section: SettingsSectionId,
) -> (Entity<SettingsCoordinator>, &mut VisualTestContext) {
    cx.update(gpui_component::init);
    cx.update(dbflux_components::theme::init);
    cx.update(init_keymap);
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

    // Sync is listed only where the application started it.
    cx.executor().allow_parking();
    cx.update(|cx| {
        let keyring = std::sync::Arc::new(crate::settings::sync_section::tests::NoKeyring);
        dbflux_ui_base::sync::test_support::install(&app_state, keyring, cx)
    });

    let slot: Rc<RefCell<Option<Entity<SettingsCoordinator>>>> = Rc::default();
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
    (settings, window)
}

/// Moves the keyboard into the section content, as Ctrl+L does.
fn focus_content(settings: &Entity<SettingsCoordinator>, window: &mut VisualTestContext) {
    window.update(|window, cx| {
        settings.update(cx, |settings, cx| {
            settings.focus_handle.focus(window, cx);
            settings.handle_command(Command::FocusRight, window, cx);
        })
    });
    window.run_until_parked();
}

fn general_theme(
    settings: &Entity<SettingsCoordinator>,
    window: &mut VisualTestContext,
) -> ThemeSetting {
    window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::General(section) | ActiveSettingsSection::Appearance(section) => {
            section.read(cx).gen_settings.theme
        }
        _ => unreachable!("the general section is open"),
    })
}

fn general_cursor(settings: &Entity<SettingsCoordinator>, window: &mut VisualTestContext) -> usize {
    window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::General(section) | ActiveSettingsSection::Appearance(section) => {
            section.read(cx).gen_form_cursor
        }
        _ => unreachable!("the general section is open"),
    })
}

#[gpui::test]
fn ctrl_h_and_ctrl_l_move_between_navigation_and_section(cx: &mut TestAppContext) {
    let (settings, window) = open_settings(cx, SettingsSectionId::General);
    let area = |window: &mut VisualTestContext| window.update(|_, cx| settings.read(cx).focus_area);

    window.simulate_keystrokes("ctrl-l");
    assert!(
        area(window) == SettingsFocus::Content,
        "Ctrl+L enters the section"
    );

    window.simulate_keystrokes("ctrl-h");
    assert!(
        area(window) == SettingsFocus::Sidebar,
        "Ctrl+H returns to the navigation"
    );
}

/// The theme row is a segmented field: Left and Right pick the choice next
/// to the current one and stop at either end.
#[gpui::test]
fn arrows_move_the_choice_of_a_segmented_appearance_row(cx: &mut TestAppContext) {
    let (settings, window) = open_settings(cx, SettingsSectionId::Appearance);
    focus_content(&settings, window);
    assert_eq!(
        general_cursor(&settings, window),
        0,
        "the cursor starts on Theme"
    );

    window.update(|_, cx| {
        let section = match &settings.read(cx).active_section_entity {
            ActiveSettingsSection::Appearance(section) => section.clone(),
            _ => unreachable!("the appearance section is open"),
        };
        section.update(cx, |section, _| {
            section.gen_settings.theme = ThemeSetting::Dark
        });
    });

    window.simulate_keystrokes("left");
    let after_left = general_theme(&settings, window);
    window.simulate_keystrokes("right");
    let after_right = general_theme(&settings, window);

    assert_ne!(after_left, after_right, "Left and Right change the choice");
    assert_eq!(
        general_cursor(&settings, window),
        0,
        "the cursor stays on the row"
    );
}

/// A FormNavigation key reaches the section as its command; the same key
/// arriving without a binding (the user removed it) is ignored.
#[gpui::test]
fn form_navigation_keys_only_move_through_the_keymap(cx: &mut TestAppContext) {
    let (settings, window) = open_settings(cx, SettingsSectionId::General);
    focus_content(&settings, window);

    window.simulate_keystrokes("j");
    assert_eq!(general_cursor(&settings, window), 1, "`j` moves down");

    window.update(|window, cx| {
        settings.update(cx, |settings, cx| {
            let event = KeyDownEvent {
                keystroke: Keystroke::parse("j").expect("valid keystroke"),
                is_held: false,
                prefer_character_input: false,
            };
            settings.handle_key_event(&event, window, cx);
        })
    });
    assert_eq!(
        general_cursor(&settings, window),
        1,
        "an unbound `j` does not move the cursor"
    );
}

/// Execution mode is one stop of the hook form; Left and Right switch it
/// between blocking and detached.
#[gpui::test]
fn arrows_switch_the_hook_execution_mode(cx: &mut TestAppContext) {
    let (settings, window) = open_settings(cx, SettingsSectionId::Hooks);
    focus_content(&settings, window);

    let hooks = window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::Hooks(section) => section.clone(),
        _ => unreachable!("the hooks section is open"),
    });
    window.update(|_, cx| {
        hooks.update(cx, |section, _| {
            section.hook_focus = HookFocus::Form;
            section.hook_form_field = HookFormField::ExecutionMode;
        })
    });

    let mode =
        |window: &mut VisualTestContext| window.update(|_, cx| hooks.read(cx).hook_execution_mode);

    window.simulate_keystrokes("right");
    assert_eq!(mode(window), HookExecutionMode::Detached);

    window.simulate_keystrokes("left");
    assert_eq!(mode(window), HookExecutionMode::Blocking);
}

/// Recording in the keybindings editor captures a key sequence and saves it
/// after a pause; the context editor saves a predicate that parses and keeps
/// one that does not open with its error. Both apply to the live keymap, so
/// the test restores the defaults at the end.
#[gpui::test]
fn the_keybindings_editor_records_sequences_and_edits_predicates(cx: &mut TestAppContext) {
    let _keymap_state = dbflux_ui_base::keymap::keymap_state_test_guard();
    use dbflux_app::keymap::{BindingSlot, ContextId, KeyChord, KeySequence, Modifiers};
    use dbflux_ui_base::keymap::{effective_keymap, keymap_overrides};

    let (settings, window) = open_settings(cx, SettingsSectionId::Keybindings);
    focus_content(&settings, window);

    let keybindings = window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::Keybindings(section) => section.clone(),
        _ => unreachable!("the keybindings section is open"),
    });

    let slot = BindingSlot::new(
        ContextId::Global,
        Command::OpenAuditViewer,
        KeyChord::new("a", Modifiers::primary_shift()),
    );

    window.update(|_, cx| {
        keybindings.update(cx, |section, cx| {
            section.start_recording(slot.clone(), ContextId::Global, cx)
        })
    });
    window.simulate_keystrokes("ctrl-k shift-a");
    window
        .executor()
        .advance_clock(std::time::Duration::from_secs(1));
    window.run_until_parked();

    let sequence = KeySequence::parse("ctrl+k shift+a").expect("valid sequence");
    assert_eq!(
        keymap_overrides().effective_keys(&slot),
        Some(sequence.clone()),
        "the pause saves the recorded sequence"
    );
    assert_eq!(
        effective_keymap().resolve_sequence(ContextId::Global, &sequence),
        Some(Command::OpenAuditViewer)
    );

    window.update(|window, cx| {
        keybindings.update(cx, |section, cx| {
            section.start_predicate_editing(slot.clone(), window, cx)
        })
    });
    window.run_until_parked();
    // The editor row opens below the drawn rows of the virtual list; opening
    // it scrolls it into view, or its input could not take keys.
    for _ in 0..2 {
        window.update(|window, _| window.refresh());
        window.run_until_parked();
    }

    let set_predicate_text = |text: &str, window: &mut VisualTestContext| {
        window.update(|window, cx| {
            let input = keybindings
                .read(cx)
                .predicate_editing
                .as_ref()
                .expect("the context editor is open")
                .input
                .clone();
            input.update(cx, |state, cx| {
                state.set_value(text.to_string(), window, cx)
            });
        });
    };

    set_predicate_text("Editor &&", window);
    window.simulate_keystrokes("enter");
    assert!(
        window.update(|_, cx| {
            keybindings
                .read(cx)
                .predicate_editing
                .as_ref()
                .is_some_and(|editing| editing.error.is_some())
        }),
        "an invalid predicate keeps the editor open with its error"
    );

    set_predicate_text("Editor && vim_mode == normal", window);
    window.simulate_keystrokes("enter");
    assert_eq!(
        keymap_overrides().custom_predicate(&slot),
        Some("Editor && vim_mode == normal"),
        "a valid predicate is saved"
    );

    window.update(|_, cx| keybindings.update(cx, |section, cx| section.reset_all(cx)));
    assert!(keymap_overrides().is_empty(), "the defaults are back");
}

/// The unbound Copy as Markdown row takes a recorded shortcut like any other
/// row: the override is stored and bound in the Results context, and the
/// row's reset unbinds it again.
#[gpui::test]
fn recording_keys_for_an_unbound_row_binds_them_and_reset_unbinds(cx: &mut TestAppContext) {
    let _keymap_state = dbflux_ui_base::keymap::keymap_state_test_guard();
    use dbflux_app::keymap::{BindingSlot, ContextId, KeyChord, Modifiers};
    use dbflux_ui_base::keymap::{effective_keymap, keymap_overrides};

    let (settings, window) = open_settings(cx, SettingsSectionId::Keybindings);
    focus_content(&settings, window);

    let keybindings = window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::Keybindings(section) => section.clone(),
        _ => unreachable!("the keybindings section is open"),
    });

    let slot = BindingSlot::unbound(ContextId::Results, Command::ResultsCopyAsMarkdown);
    let chord = KeyChord::new("f19", Modifiers::ctrl_shift());

    window.update(|_, cx| {
        keybindings.update(cx, |section, cx| {
            section.start_recording(slot.clone(), ContextId::Results, cx)
        })
    });
    window.simulate_keystrokes("ctrl-shift-f19");
    window
        .executor()
        .advance_clock(std::time::Duration::from_secs(1));
    window.run_until_parked();

    assert!(keymap_overrides().is_overridden(&slot));
    assert_eq!(
        effective_keymap().resolve(ContextId::Results, &chord),
        Some(Command::ResultsCopyAsMarkdown)
    );

    window.update(|_, cx| keybindings.update(cx, |section, cx| section.reset_binding(&slot, cx)));
    assert!(!keymap_overrides().is_overridden(&slot));
    assert_eq!(effective_keymap().resolve(ContextId::Results, &chord), None);
}

/// The Key hints group applies at once: toggling "Show key hints" updates
/// the live and stored general settings without arming the unsaved-changes
/// guard, and the group's rows disable with the hints.
#[gpui::test]
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn key_hints_changes_apply_at_once_and_disable_the_other_rows(cx: &mut TestAppContext) {
    use dbflux_core::{KeyHintScopeSetting, KeyHintStyleSetting};
    use dbflux_ui_base::keyboard_coverage::FrameCapture;

    let (settings, window) = open_settings(cx, SettingsSectionId::Keybindings);
    let capture = FrameCapture::observe(window);

    let keybindings = window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::Keybindings(section) => section.clone(),
        _ => unreachable!("the keybindings section is open"),
    });

    let live_settings = |window: &mut VisualTestContext| {
        window.update(|_, cx| {
            keybindings
                .read(cx)
                .app_state
                .read(cx)
                .general_settings()
                .clone()
        })
    };

    assert!(
        live_settings(window).key_hints_enabled,
        "the hints start enabled"
    );

    // The checkbox's click handler path.
    window.update(|_, cx| {
        keybindings.update(cx, |section, cx| section.set_key_hints_enabled(false, cx))
    });

    assert!(
        !live_settings(window).key_hints_enabled,
        "the toggle applies to the live settings at once"
    );
    assert_eq!(
        window.update(|_, cx| settings
            .read(cx)
            .active_section_entity
            .unsaved_change_count(cx)),
        0,
        "an applied change never counts as unsaved"
    );

    window.run_until_parked();
    let stored_enabled = window.update(|_, cx| {
        keybindings
            .read(cx)
            .app_state
            .read(cx)
            .storage_runtime()
            .general_settings()
            .get()
            .expect("stored general settings readable")
            .map(|dto| dto.key_hints_enabled)
    });
    assert_eq!(
        stored_enabled,
        Some(0),
        "the toggle reached the database without a save"
    );

    // The other rows are disabled while the hints are off.
    window.update(|window, _| window.refresh());
    window.run_until_parked();
    let frame = capture.frame(window);
    let node_disabled =
        |id: &str| control_accessibility_node(&frame, id).is_some_and(|node| node.is_disabled());
    for id in [
        "key-hints-style",
        "key-hints-order",
        "key-hints-scope",
        "key-hints-delay",
    ] {
        assert!(
            node_disabled(id),
            "{id} must be disabled while the hints are off"
        );
    }

    // A style change and a delay change take the same immediate path, and
    // turning the hints back on enables the rows again.
    window.update(|_, cx| {
        keybindings.update(cx, |section, cx| {
            section.set_key_hints_enabled(true, cx);
            section.set_key_hints_style(KeyHintStyleSetting::Corner, cx);
            section.set_key_hints_scope(KeyHintScopeSetting::AnyPending, cx);
        })
    });
    window.update(|window, cx| {
        keybindings.update(cx, |section, cx| {
            section.key_hints_delay.update(cx, |input, cx| {
                input.set_value("5000".to_string(), window, cx)
            });
            section.apply_key_hints_delay(window, cx);
        })
    });
    window.run_until_parked();
    assert_eq!(
        window.update(|_, cx| keybindings
            .read(cx)
            .key_hints_delay
            .read(cx)
            .value()
            .to_string()),
        "2000",
        "an out-of-range delay is saved clamped and the field shows the saved value"
    );
    assert_eq!(live_settings(window).key_hints_delay_ms, 2000);

    window.update(|window, cx| {
        keybindings.update(cx, |section, cx| {
            section.key_hints_delay.update(cx, |input, cx| {
                input.set_value("1500".to_string(), window, cx)
            });
            section.apply_key_hints_delay(window, cx);
        })
    });
    window.run_until_parked();

    let live = live_settings(window);
    assert!(live.key_hints_enabled);
    assert_eq!(live.key_hints_style, KeyHintStyleSetting::Corner);
    assert_eq!(live.key_hints_delay_ms, 1500);
    assert_eq!(live.key_hints_scope, KeyHintScopeSetting::AnyPending);
    assert_eq!(
        window.update(|_, cx| settings
            .read(cx)
            .active_section_entity
            .unsaved_change_count(cx)),
        0,
        "no change of the group counts as unsaved"
    );

    window.update(|window, _| window.refresh());
    window.run_until_parked();
    let frame = capture.frame(window);
    for id in [
        "key-hints-style",
        "key-hints-order",
        "key-hints-scope",
        "key-hints-delay",
    ] {
        let node = control_accessibility_node(&frame, id);
        assert!(node.is_some(), "{id} is an accessible control");
        assert!(
            !node.is_some_and(|node| node.is_disabled()),
            "{id} must be enabled again once the hints are on"
        );
    }
}

fn proxies_focus(
    settings: &Entity<SettingsCoordinator>,
    window: &mut VisualTestContext,
) -> super::proxies_section::ProxyFocus {
    window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::Proxies(section) => section.read(cx).proxy_focus,
        _ => unreachable!("the proxies section is open"),
    })
}

/// The section keys (`n` new, `d` delete, `i` import) are keymap commands of
/// the Settings context: `n` opens a new profile form, the same key arriving
/// without its binding does nothing, and a rebound key takes over.
#[gpui::test]
fn section_keys_run_through_the_keymap_and_follow_a_rebind(cx: &mut TestAppContext) {
    let _keymap_state = dbflux_ui_base::keymap::keymap_state_test_guard();
    use super::proxies_section::ProxyFocus;
    use dbflux_app::keymap::{BindingSlot, ContextId, KeyChord, KeySequence, Modifiers};
    use dbflux_ui_base::keymap::{apply_keymap_overrides, keymap_overrides};

    let (settings, window) = open_settings(cx, SettingsSectionId::Proxies);
    focus_content(&settings, window);
    assert_eq!(proxies_focus(&settings, window), ProxyFocus::ProfileList);

    window.update(|window, cx| {
        settings.update(cx, |settings, cx| {
            let event = KeyDownEvent {
                keystroke: Keystroke::parse("n").expect("valid keystroke"),
                is_held: false,
                prefer_character_input: false,
            };
            settings.handle_key_event(&event, window, cx);
        })
    });
    assert_eq!(
        proxies_focus(&settings, window),
        ProxyFocus::ProfileList,
        "an `n` that no binding turned into a command does nothing"
    );

    window.simulate_keystrokes("n");
    assert_eq!(
        proxies_focus(&settings, window),
        ProxyFocus::Form,
        "`n` opens the form of a new proxy"
    );

    window.simulate_keystrokes("escape");
    assert_eq!(proxies_focus(&settings, window), ProxyFocus::ProfileList);

    // The section keys carry their own predicate, and so does their slot.
    let slot = BindingSlot::new(
        ContextId::Settings,
        Command::AddItem,
        KeyChord::new("n", Modifiers::none()),
    )
    .with_predicate("Settings && focus == section && !Input");
    let mut overrides = keymap_overrides();
    overrides.set(slot, Some(KeySequence::parse("a").expect("valid sequence")));
    window.update(|_, cx| apply_keymap_overrides(overrides, cx));
    window.run_until_parked();

    window.simulate_keystrokes("n");
    assert_eq!(
        proxies_focus(&settings, window),
        ProxyFocus::ProfileList,
        "the old key no longer adds a proxy"
    );

    window.simulate_keystrokes("a");
    assert_eq!(
        proxies_focus(&settings, window),
        ProxyFocus::Form,
        "the new key adds one"
    );
}

/// Tab and Shift+Tab wrap around the proxy form, as they do in every other
/// settings form.
#[gpui::test]
fn tab_wraps_around_the_proxy_form(cx: &mut TestAppContext) {
    use super::proxies_section::{ProxyFocus, ProxyFormField};

    let (settings, window) = open_settings(cx, SettingsSectionId::Proxies);
    focus_content(&settings, window);
    window.simulate_keystrokes("n");
    assert_eq!(proxies_focus(&settings, window), ProxyFocus::Form);

    let proxies = window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::Proxies(section) => section.clone(),
        _ => unreachable!("the proxies section is open"),
    });
    let field =
        |window: &mut VisualTestContext| window.update(|_, cx| proxies.read(cx).proxy_form_field);

    window.update(|_, cx| {
        proxies.update(cx, |section, _| {
            section.proxy_form_field = ProxyFormField::SaveButton;
        })
    });
    window.simulate_keystrokes("tab");
    assert_eq!(
        field(window),
        ProxyFormField::Name,
        "Tab wraps to the first field"
    );

    window.simulate_keystrokes("shift-tab");
    assert_eq!(
        field(window),
        ProxyFormField::SaveButton,
        "Shift+Tab wraps to the last field"
    );
}

/// Tab and Shift+Tab wrap around the service form too.
#[gpui::test]
fn tab_wraps_around_the_service_form(cx: &mut TestAppContext) {
    use super::services_section::ServiceFocus;

    let (settings, window) = open_settings(cx, SettingsSectionId::Services);
    focus_content(&settings, window);

    let services = window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::Services(section) => section.clone(),
        _ => unreachable!("the services section is open"),
    });
    let (last_row, last_col) = window.update(|_, cx| {
        services.update(cx, |section, _| {
            section.svc_focus = ServiceFocus::Form;
            section.svc_move_last();
            let last_row = section.svc_form_cursor;
            let last_col = section
                .current_form_row()
                .map_or(0, super::rpc_services::service_row_max_col);
            section.svc_env_col = last_col;
            (last_row, last_col)
        })
    });
    let cursor = |window: &mut VisualTestContext| {
        window.update(|_, cx| {
            let section = services.read(cx);
            (section.svc_form_cursor, section.svc_env_col)
        })
    };

    window.simulate_keystrokes("tab");
    assert_eq!(cursor(window), (0, 0), "Tab wraps to the first field");

    window.simulate_keystrokes("shift-tab");
    assert_eq!(
        cursor(window),
        (last_row, last_col),
        "Shift+Tab wraps to the last field"
    );
}

/// `G` jumps to the last row of the virtual list, which is far below the
/// rows that were measured.
#[gpui::test]
fn shift_g_scrolls_the_keybindings_list_to_its_last_row(cx: &mut TestAppContext) {
    let _keymap_state = dbflux_ui_base::keymap::keymap_state_test_guard();

    let (settings, window) = open_settings(cx, SettingsSectionId::Keybindings);
    focus_content(&settings, window);

    let keybindings = window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::Keybindings(section) => section.clone(),
        _ => unreachable!("the keybindings section is open"),
    });

    // Expand every context, so the list is long.
    window.update(|_, cx| {
        keybindings.update(cx, |section, cx| {
            section.keybindings_expanded.extend(
                dbflux_app::keymap::ContextId::all_variants()
                    .iter()
                    .copied(),
            );
            cx.notify();
        });
    });
    window.run_until_parked();

    window.simulate_keystrokes("shift-g");
    for _ in 0..2 {
        window.update(|window, _| window.refresh());
        window.run_until_parked();
    }

    window.update(|_, cx| {
        let section = keybindings.read(cx);
        let last = section.keybindings_items.len() - 1;
        assert!(
            section.keybindings_list.bounds_for_item(last).is_some(),
            "the last row is drawn"
        );
    });
}

/// Collapsing a group halfway down the list keeps the list where it was,
/// instead of jumping back to the top.
#[gpui::test]
fn collapsing_a_keybindings_group_keeps_the_scroll_position(cx: &mut TestAppContext) {
    let _keymap_state = dbflux_ui_base::keymap::keymap_state_test_guard();

    let (settings, window) = open_settings(cx, SettingsSectionId::Keybindings);
    focus_content(&settings, window);

    let keybindings = window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::Keybindings(section) => section.clone(),
        _ => unreachable!("the keybindings section is open"),
    });

    window.update(|_, cx| {
        keybindings.update(cx, |section, cx| {
            section.keybindings_expanded.extend(
                dbflux_app::keymap::ContextId::all_variants()
                    .iter()
                    .copied(),
            );
            cx.notify();
        });
    });
    window.run_until_parked();

    // Scroll to a context header far down, select it, and collapse it.
    let header_index = window.update(|_, cx| {
        keybindings.update(cx, |section, cx| {
            let (header_index, ctx_idx) = section
                .keybindings_items
                .iter()
                .enumerate()
                .find_map(|(index, item)| match item {
                    KeybindingsListItem::ContextHeader { ctx_idx, .. } if index > 20 => {
                        Some((index, *ctx_idx))
                    }
                    _ => None,
                })
                .expect("a context header far down the list");
            section.keybindings_selection = KeybindingsSelection::Context(ctx_idx);
            section.keybindings_list.scroll_to(gpui::ListOffset {
                item_ix: header_index,
                offset_in_item: gpui::px(0.),
            });
            cx.notify();
            header_index
        })
    });
    window.run_until_parked();

    window.simulate_keystrokes("enter");
    for _ in 0..2 {
        window.update(|window, _| window.refresh());
        window.run_until_parked();
    }

    let top = window.update(|_, cx| keybindings.read(cx).keybindings_list.logical_scroll_top());
    assert_eq!(top.item_ix, header_index, "the list stays where it was");
}

/// Typing in the key bindings filter types: its letters are not the page's
/// single-key commands, however the field got focus.
#[gpui::test]
fn typing_in_the_keybindings_filter_does_not_run_the_page_commands(cx: &mut TestAppContext) {
    let _keymap_state = dbflux_ui_base::keymap::keymap_state_test_guard();

    let (settings, window) = open_settings(cx, SettingsSectionId::Keybindings);
    focus_content(&settings, window);

    let keybindings = window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::Keybindings(section) => section.clone(),
        _ => unreachable!("the keybindings section is open"),
    });

    window.update(|window, cx| {
        // Focus events reach an input only in the active window.
        window.activate_window();
        let filter = keybindings.read(cx).keybindings_filter.clone();
        filter.update(cx, |state, cx| state.focus(window, cx));
    });
    window.run_until_parked();

    window.simulate_keystrokes("c");

    let (open, value) = window.update(|_, cx| {
        let section = keybindings.read(cx);
        (
            section.context_filter.read(cx).is_open(),
            section.keybindings_filter.read(cx).value().to_string(),
        )
    });
    assert!(
        !open,
        "`c` typed in the filter does not open the context filter"
    );
    assert_eq!(value, "c");
}

/// In the key bindings editor `c` opens the context filter with keyboard
/// focus and Shift+R drops every override, as the Reset to defaults button.
#[gpui::test]
fn keybindings_keys_open_the_context_filter_and_reset_everything(cx: &mut TestAppContext) {
    let _keymap_state = dbflux_ui_base::keymap::keymap_state_test_guard();
    use dbflux_app::keymap::{BindingSlot, ContextId, KeyChord, KeySequence, Modifiers};
    use dbflux_ui_base::keymap::{apply_keymap_overrides, keymap_overrides};

    let (settings, window) = open_settings(cx, SettingsSectionId::Keybindings);
    focus_content(&settings, window);

    let keybindings = window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::Keybindings(section) => section.clone(),
        _ => unreachable!("the keybindings section is open"),
    });

    window.simulate_keystrokes("c");
    let (open, focused) = window.update(|window, cx| {
        let filter = keybindings.read(cx).context_filter.read(cx);
        (filter.is_open(), filter.is_focused(window))
    });
    assert!(open && focused, "`c` opens the context filter with focus");

    window.simulate_keystrokes("escape");
    window.run_until_parked();

    let slot = BindingSlot::new(
        ContextId::Global,
        Command::OpenAuditViewer,
        KeyChord::new("a", Modifiers::primary_shift()),
    );
    let mut overrides = keymap_overrides();
    overrides.set(
        slot,
        Some(KeySequence::parse("ctrl+k a").expect("valid sequence")),
    );
    window.update(|_, cx| {
        apply_keymap_overrides(overrides.clone(), cx);
        keybindings.update(cx, |section, _| section.overrides = overrides);
    });

    window.simulate_keystrokes("shift-r");
    assert!(
        keymap_overrides().is_empty(),
        "Shift+R restores the defaults"
    );
}

/// The About page's links take the keyboard: Down moves to View source and
/// Enter opens it.
#[gpui::test]
fn the_about_links_open_from_the_keyboard(cx: &mut TestAppContext) {
    let (settings, window) = open_settings(cx, SettingsSectionId::About);
    focus_content(&settings, window);

    window.simulate_keystrokes("j enter");

    assert_eq!(
        window.opened_url().as_deref(),
        Some(env!("CARGO_PKG_REPOSITORY"))
    );
}

/// Recording a Vim leader binding stores the leader key pressed first as
/// the leader itself, so the new keys keep following the leader when it
/// changes.
#[gpui::test]
fn recording_a_leader_binding_keeps_it_relative_to_the_leader(cx: &mut TestAppContext) {
    let _keymap_state = dbflux_ui_base::keymap::keymap_state_test_guard();
    use dbflux_app::keymap::{BindingSlot, ContextId, KeyChord, KeySequence, Modifiers};
    use dbflux_ui_base::keymap::{
        apply_keymap_overrides, default_vim_leader, effective_keymap, keymap_overrides,
        set_vim_leader,
    };

    let (settings, window) = open_settings(cx, SettingsSectionId::Keybindings);
    let keybindings = window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::Keybindings(section) => section.clone(),
        _ => unreachable!("the keybindings section is open"),
    });

    let leader_then = |key: &str| {
        KeySequence::new(vec![
            KeyChord::leader(),
            KeyChord::new(key, Modifiers::none()),
        ])
        .expect("two chords")
    };
    let slot = BindingSlot::new(
        ContextId::VimNormal,
        Command::OpenPaneActions,
        leader_then("a"),
    );

    window.update(|_, cx| {
        keybindings.update(cx, |section, cx| {
            section.start_recording(slot.clone(), ContextId::VimNormal, cx)
        })
    });
    window.simulate_keystrokes("space x");
    window
        .executor()
        .advance_clock(std::time::Duration::from_secs(2));
    window.run_until_parked();

    assert_eq!(
        keymap_overrides().effective_keys(&slot),
        Some(leader_then("x")),
        "Space pressed first is recorded as the leader"
    );

    window.update(|_, cx| set_vim_leader(KeyChord::new(",", Modifiers::none()), cx));
    assert_eq!(
        effective_keymap()
            .keys_for_command(ContextId::VimNormal, Command::OpenPaneActions)
            .map(KeySequence::to_storage_string)
            .as_deref(),
        Some(", x"),
        "the recorded binding follows the new leader"
    );

    window.update(|_, cx| {
        set_vim_leader(default_vim_leader(), cx);
        apply_keymap_overrides(dbflux_app::keymap::KeymapOverrides::new(), cx);
    });
}

/// The Snippets section's own clickable elements: a row is picked with J and
/// K, Delete (D) asks to delete the open snippet, Cancel (Escape) leaves a new
/// snippet's form and the language dropdown opens with Enter.
const SNIPPETS_SURFACE: dbflux_ui_base::keyboard_coverage::SurfaceRegistry =
    dbflux_ui_base::keyboard_coverage::SurfaceRegistry {
        name: "settings snippets",
        contexts: &[ContextId::Settings, ContextId::FormNavigation],
        entries: &[
            (
                "snippet-row-*",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::SelectNext),
            ),
            (
                "delete-snippet",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Delete),
            ),
            (
                "cancel-snippet",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Cancel),
            ),
            (
                "snippet-read-only-help",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "snippet-language.*",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
        ],
    };

/// The Sync section's clickable elements: J and K reach each one and Enter
/// works it; Escape or a click elsewhere closes a pinned "?".
pub(super) const SYNC_SURFACE: dbflux_ui_base::keyboard_coverage::SurfaceRegistry =
    dbflux_ui_base::keyboard_coverage::SurfaceRegistry {
        name: "settings sync",
        contexts: &[ContextId::Settings, ContextId::FormNavigation],
        entries: &[
            (
                "sync-create",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-join",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-recover",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-now",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-review",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-retry",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-check-again",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-view-audit",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-told-change-words-*",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-dismiss-*",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-discard-*",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-continue-*",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-close-approval",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-revoke-*",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-add-device",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-kind-*",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-change-words",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-turn-off",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-title-help",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-offline-help",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-kinds-help",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-*-help-help-away",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Cancel),
            ),
        ],
    };

/// The dialogs of the Sync section: Enter runs the main action, Escape closes,
/// and Tab reaches the rest.
pub(super) const SYNC_DIALOG_SURFACE: dbflux_ui_base::keyboard_coverage::SurfaceRegistry =
    dbflux_ui_base::keyboard_coverage::SurfaceRegistry {
        name: "settings sync dialog",
        contexts: &[ContextId::Modal],
        entries: &[
            (
                "sync-delete-kind",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
            (
                "sync-keep-help",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
            (
                "sync-conflicts-help",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
            (
                "sync-different",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
            (
                "sync-match",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
            (
                "sync-copy-code",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
            (
                "sync-check-help",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
            (
                "sync-new-check-help",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
            (
                "sync-wipe",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
            (
                "sync-wipe-help",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
            (
                "sync-also-*",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
            (
                "sync-keys-help",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
            (
                "sync-delete-local",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
            (
                "sync-delete-help",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
            (
                "sync-primary",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Execute),
            ),
            (
                "sync-cancel",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::Command(Command::Cancel),
            ),
            (
                "sync-copy-words",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
            (
                "sync-start-over",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
            (
                "sync-turn-off-here",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
            (
                "sync-seen",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
            (
                "sync-seen-help",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
            (
                "sync-invite-help",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
            (
                "sync-words-help",
                dbflux_ui_base::keyboard_coverage::KeyboardPath::TabStop,
            ),
        ],
    };

/// Every section of the settings window. The tests above prove the
/// navigation, section keys and form rings.
#[gpui::test]
fn every_settings_section_is_covered(cx: &mut TestAppContext) {
    use crate::keyboard_coverage::SETTINGS;
    use dbflux_ui_base::keyboard_coverage::{Coverage, FrameCapture};

    let (settings, window) = open_settings(cx, SettingsSectionId::General);
    let capture = FrameCapture::observe(window);

    let sections = [
        SettingsSectionId::General,
        SettingsSectionId::Appearance,
        SettingsSectionId::Audit,
        SettingsSectionId::Keybindings,
        SettingsSectionId::Snippets,
        SettingsSectionId::Sync,
        SettingsSectionId::Updates,
        SettingsSectionId::Proxies,
        SettingsSectionId::SshTunnels,
        SettingsSectionId::AuthProfiles,
        SettingsSectionId::Services,
        SettingsSectionId::Environments,
        SettingsSectionId::Hooks,
        SettingsSectionId::Drivers,
        SettingsSectionId::About,
        #[cfg(feature = "mcp")]
        SettingsSectionId::McpClients,
        #[cfg(feature = "mcp")]
        SettingsSectionId::McpRoles,
        #[cfg(feature = "mcp")]
        SettingsSectionId::McpPolicies,
    ];

    for section in sections {
        window.update(|window, cx| {
            settings.update(cx, |settings, cx| {
                settings.set_active_section(section, window, cx)
            })
        });
        window.run_until_parked();

        let checked = Coverage::new(SETTINGS)
            .with_surface(SNIPPETS_SURFACE)
            .with_surface(SYNC_SURFACE)
            .assert_covered(&capture.frame(window));
        assert!(
            checked.iter().any(|id| id.starts_with("settings-nav-")),
            "{section:?}: {checked:?}"
        );
    }
}

/// The SSH tunnels section's host-key states: the unknown-host banner's
/// Trust this host button and the recorded-host-key rows' Remove buttons
/// each have a keyboard path.
#[gpui::test]
fn the_ssh_host_key_states_are_covered(cx: &mut TestAppContext) {
    use crate::keyboard_coverage::SETTINGS;
    use dbflux_ssh::RecordedHostKey;
    use dbflux_ui_base::keyboard_coverage::{Coverage, FrameCapture};

    let (settings, window) = open_settings(cx, SettingsSectionId::SshTunnels);
    let capture = FrameCapture::observe(window);

    let section = window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::SshTunnels(section) => section.clone(),
        _ => unreachable!("the SSH section is open"),
    });

    window.update(|_, cx| {
        section.update(cx, |section, cx| {
            section.ssh_test_status = super::ssh_tunnels_section::SshTestStatus::UnknownHostKey;
            section.ssh_host_key_refusal = Some(crate::ssh_host_key_banner::HostKeyRefusal {
                host: "bastion-lab.example.com".to_string(),
                port: 22,
                recorded: None,
                presented: "SHA256:nK5wR8tY3uJm7xQzP2vBc9dF1hG4eA6sL0oZiXwCqVb".to_string(),
            });
            section.ssh_host_keys = vec![
                RecordedHostKey {
                    host: "bastion.example.com".to_string(),
                    port: 22,
                    fingerprint: "SHA256:q3n7Wc2vJm8pLxT4bR6sYd1kHf5aEgUoZ9rPiNv0XwQ".to_string(),
                },
                RecordedHostKey {
                    host: "jump.us.example.com".to_string(),
                    port: 2222,
                    fingerprint: "SHA256:tR8x2mWq5nB7cJd4Kf9gHs1eL6pZa3vXyCu0MoNwQzI".to_string(),
                },
            ];
            cx.notify();
        })
    });
    window.update(|window, _| window.refresh());
    window.run_until_parked();

    let covered = Coverage::new(SETTINGS).assert_covered(&capture.frame(window));
    // Both recorded hosts' Remove controls and the Trust action must be in
    // the checked set — a single prefix match would pass with one control
    // silently missing from the frame.
    for expected in [
        "trust-ssh-host-key",
        "ssh-host-key-remove-bastion__2eexample__2ecom-22",
        "ssh-host-key-remove-jump__2eus__2eexample__2ecom-2222",
    ] {
        assert!(
            covered.iter().any(|id| id == expected),
            "{expected} in {covered:?}"
        );
    }

    // An arrival from the Connection Manager adds the field's clear button
    // and the note's Clear filter; a query nothing matches adds the empty
    // state's.
    for (query, arrival, expected) in [
        (
            "example",
            true,
            ["ssh-host-keys-clear-filter", "ssh-host-keys-arrival-clear"],
        ),
        (
            "gateway-7",
            false,
            ["ssh-host-keys-clear-filter", "ssh-host-keys-no-match-clear"],
        ),
    ] {
        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                section.set_host_key_query(query.to_string(), arrival);
                cx.notify();
            })
        });
        window.update(|window, _| window.refresh());
        window.run_until_parked();

        let covered = Coverage::new(SETTINGS).assert_covered(&capture.frame(window));
        for expected in expected {
            assert!(
                covered.iter().any(|id| id == expected),
                "{expected} with the query {query:?} in {covered:?}"
            );
        }
    }
}

/// The Environments page with a custom environment adds its name field, tone
/// and rule dropdowns and the delete button to the built-in rows, the add
/// form's tone chips and its button; each has a keyboard path.
#[gpui::test]
fn the_environments_page_with_a_custom_environment_is_covered(cx: &mut TestAppContext) {
    use crate::keyboard_coverage::SETTINGS;
    use dbflux_ui_base::keyboard_coverage::{Coverage, FrameCapture};

    let (settings, window) = open_settings(cx, SettingsSectionId::General);
    let capture = FrameCapture::observe(window);

    window.update(|window, cx| {
        settings.update(cx, |settings, cx| {
            settings.app_state.update(cx, |state, _| {
                state
                    .save_custom_environment(
                        uuid::Uuid::new_v4(),
                        "QA".to_string(),
                        dbflux_core::EnvironmentTone::Success,
                        dbflux_core::EnvironmentRule::None,
                    )
                    .expect("add a custom environment");
            });
            settings.set_active_section(SettingsSectionId::Environments, window, cx)
        })
    });
    window.run_until_parked();

    let checked = Coverage::new(SETTINGS).assert_covered(&capture.frame(window));
    for expected in [
        "env-rule-production",
        "env-tone-",
        "env-delete-",
        "env-new-tone-",
        "env-new-rule",
        "env-add",
    ] {
        assert!(
            checked.iter().any(|id| id.starts_with(expected)),
            "{expected} in {checked:?}"
        );
    }
}

/// Keys on the Environments page: J walks the ring, Enter opens a rule
/// dropdown and picks from it, D deletes the custom environment under the
/// cursor, and Escape gives the keys back to the navigation.
#[gpui::test]
fn the_environments_page_answers_the_form_keys(cx: &mut TestAppContext) {
    let (settings, window) = open_settings(cx, SettingsSectionId::Environments);
    focus_content(&settings, window);

    let rule_of_production = |window: &mut VisualTestContext| {
        window.update(|_, cx| {
            settings
                .read(cx)
                .app_state
                .read(cx)
                .environment_catalog()
                .rule_for(dbflux_core::EnvironmentRef::BuiltIn(
                    dbflux_core::ConnectionEnvironment::Production,
                ))
        })
    };

    // Development, Staging, then Production.
    window.simulate_keystrokes("j j");
    window.simulate_keystrokes("enter j j enter");

    assert_eq!(
        rule_of_production(window),
        dbflux_core::EnvironmentRule::TypedConfirmation,
        "Enter opens the dropdown, J moves twice and Enter picks Require typed confirmation"
    );
}

/// A new snippet's form adds the Cancel button, and each key it answers is
/// bound.
#[gpui::test]
fn the_new_snippet_form_is_covered(cx: &mut TestAppContext) {
    use crate::keyboard_coverage::SETTINGS;
    use dbflux_ui_base::keyboard_coverage::{Coverage, FrameCapture};

    let (settings, window) = open_settings(cx, SettingsSectionId::Snippets);
    let capture = FrameCapture::observe(window);
    window.update(|window, cx| {
        settings.update(cx, |settings, cx| match &settings.active_section_entity {
            ActiveSettingsSection::Snippets(section) => {
                section.update(cx, |section, cx| section.begin_new_snippet(window, cx))
            }
            _ => unreachable!("the snippets section is open"),
        })
    });
    window.update(|window, _| window.refresh());
    window.run_until_parked();

    let covered = Coverage::new(SETTINGS)
        .with_surface(SNIPPETS_SURFACE)
        .assert_covered(&capture.frame(window));
    assert!(
        covered.iter().any(|id| id == "cancel-snippet"),
        "{covered:?}"
    );
}

/// The read-only line of a synced snippet has its "?", which the form's
/// cursor reaches.
#[gpui::test]
fn the_read_only_snippet_form_is_covered(cx: &mut TestAppContext) {
    use crate::keyboard_coverage::SETTINGS;
    use dbflux_storage::{GateReason, GateState, KindChoice, SyncCollection};
    use dbflux_ui_base::keyboard_coverage::{Coverage, FrameCapture};

    let (settings, window) = open_settings(cx, SettingsSectionId::Snippets);
    let capture = FrameCapture::observe(window);
    window.update(|window, cx| {
        let app_state = settings.read(cx).app_state.clone();
        let runtime = app_state.read(cx).storage_runtime();
        runtime
            .change_tracking()
            .expect("tracking")
            .choose(
                "space",
                &[KindChoice::Enable {
                    collection: SyncCollection::Snippet,
                    generation: 1,
                }],
                None,
            )
            .expect("enable");
        runtime.sync_gate().set(GateState::Closed {
            reason: GateReason::Offline,
            open_kinds: Vec::new(),
        });
        settings.update(cx, |settings, cx| match &settings.active_section_entity {
            ActiveSettingsSection::Snippets(section) => {
                section.update(cx, |section, cx| section.begin_new_snippet(window, cx))
            }
            _ => unreachable!("the snippets section is open"),
        })
    });
    window.run_until_parked();
    window.update(|window, _| window.refresh());
    window.run_until_parked();

    let covered = Coverage::new(SETTINGS)
        .with_surface(SNIPPETS_SURFACE)
        .assert_covered(&capture.frame(window));
    assert!(
        covered.iter().any(|id| id == "snippet-read-only-help"),
        "{covered:?}"
    );
}

/// The shared confirmation a section opens adds its buttons and the dialog
/// close button to the settings window, and each answers a key.
#[gpui::test]
fn the_settings_confirmation_controls_are_covered(cx: &mut TestAppContext) {
    use crate::keyboard_coverage::{SETTINGS, SETTINGS_CONFIRM};
    use dbflux_components::modals::{ConfirmRequest, ModalVariant};
    use dbflux_ui_base::keyboard_coverage::{Coverage, FrameCapture, MODAL_CHROME};

    let (settings, window) = open_settings(cx, SettingsSectionId::General);
    let capture = FrameCapture::observe(window);
    window.update(|_, cx| {
        settings.update(cx, |settings, cx| {
            settings.section_confirm.update(cx, |confirm, cx| {
                confirm.open(
                    ConfirmRequest {
                        title: "Discard changes".to_string(),
                        body: "Discard the unsaved changes?".to_string(),
                        variant: ModalVariant::Default,
                        confirm_label: "Discard".to_string(),
                    },
                    cx,
                )
            })
        })
    });
    window.update(|window, _| window.refresh());
    window.run_until_parked();

    let covered = Coverage::new(SETTINGS)
        .with_surface(SETTINGS_CONFIRM)
        .with_surface(MODAL_CHROME)
        .assert_covered(&capture.frame(window));
    assert!(
        covered.iter().any(|id| id == "confirm-confirm"),
        "{covered:?}"
    );
}

/// `R` on an accent field of the Appearance page puts the palette accent
/// back, through the keymap's own binding.
#[gpui::test]
fn r_resets_the_focused_accent_field(cx: &mut TestAppContext) {
    let (settings, window) = open_settings(cx, SettingsSectionId::Appearance);
    focus_content(&settings, window);

    let section = window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::Appearance(section) => section.clone(),
        _ => unreachable!("the appearance section is open"),
    });
    window.update(|window, cx| {
        section.update(cx, |section, cx| {
            section
                .input_accent_dark
                .update(cx, |input, cx| input.set_value("#2F7D6D", window, cx));
        })
    });

    window.simulate_keystrokes("j");
    assert_eq!(
        general_cursor(&settings, window),
        1,
        "the cursor is on the dark accent"
    );

    window.simulate_keystrokes("r");

    let text = window.update(|_, cx| {
        section
            .read(cx)
            .input_accent_dark
            .read(cx)
            .value()
            .to_string()
    });
    assert_eq!(text, "#702963", "R resets the focused field");
}

/// The enabled Reset buttons of a custom accent are covered.
#[gpui::test]
fn the_accent_reset_buttons_are_covered(cx: &mut TestAppContext) {
    use crate::keyboard_coverage::SETTINGS;
    use dbflux_ui_base::keyboard_coverage::{Coverage, FrameCapture};

    let (settings, window) = open_settings(cx, SettingsSectionId::Appearance);
    let capture = FrameCapture::observe(window);
    let section = window.update(|_, cx| match &settings.read(cx).active_section_entity {
        ActiveSettingsSection::Appearance(section) => section.clone(),
        _ => unreachable!("the appearance section is open"),
    });
    window.update(|window, cx| {
        section.update(cx, |section, cx| {
            section
                .input_accent_dark
                .update(cx, |input, cx| input.set_value("#2F7D6D", window, cx));
        })
    });
    window.update(|window, _| window.refresh());
    window.run_until_parked();

    let checked = Coverage::new(SETTINGS).assert_covered(&capture.frame(window));
    assert!(
        checked.iter().any(|id| id == "accent-reset-dark"),
        "{checked:?}"
    );
}

/// The accessible node of the control `id` names: the element itself when it
/// carries a role, otherwise its first child that does (a dropdown's root has
/// no role; its trigger button does).
fn control_accessibility_node<'a>(
    frame: &'a gpui::AccessibilityFrame,
    id: &str,
) -> Option<&'a gpui::accesskit::Node> {
    let own = frame
        .nodes()
        .find(|(_, node)| node.id() == id)
        .and_then(|(_, node)| frame.accessibility_node(node));
    own.or_else(|| {
        frame
            .nodes()
            .filter(|(_, node)| node.parent() == Some(id))
            .find_map(|(_, node)| frame.accessibility_node(node))
    })
}
