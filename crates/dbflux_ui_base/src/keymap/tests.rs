use super::*;

#[test]
fn test_default_keymap_resolves_global() {
    let keymap = default_keymap();

    let chord = KeyChord::new("p", Modifiers::primary_shift());
    assert_eq!(
        keymap.resolve(ContextId::Global, &chord),
        Some(Command::ToggleCommandPalette)
    );
}

#[test]
fn primary_shift_n_opens_connection_manager_from_global_and_workspace_panels() {
    let keymap = default_keymap();
    let chord = KeyChord::new("n", Modifiers::primary_shift());

    for context in [
        ContextId::Global,
        ContextId::Sidebar,
        ContextId::Editor,
        ContextId::Results,
        ContextId::BackgroundTasks,
    ] {
        assert_eq!(
            keymap.resolve(context, &chord),
            Some(Command::OpenConnectionManager),
            "primary+shift+n must open the Connection Manager in {context:?}"
        );
    }
}

#[test]
fn primary_shift_n_is_not_bound_to_any_other_command() {
    let keymap = default_keymap();
    let chord = KeyChord::new("n", Modifiers::primary_shift());

    for context in ContextId::all_variants() {
        let resolved = keymap.resolve(*context, &chord);
        assert!(
            resolved.is_none() || resolved == Some(Command::OpenConnectionManager),
            "primary+shift+n resolves to {resolved:?} in {context:?}"
        );
    }
}

#[test]
fn primary_q_quits_from_the_global_context() {
    let keymap = default_keymap();
    let chord = KeyChord::new("q", Modifiers::primary());

    assert_eq!(
        keymap.resolve(ContextId::Global, &chord),
        Some(Command::Quit)
    );
}

/// The quit chord belongs to the application wherever the global layer
/// applies: no panel takes it away, and the macOS application menu labels its
/// Quit item from this single binding. The Settings window is a window of its
/// own with its own layer, which keeps the literal Ctrl+Q that closed it
/// before this chord existed.
#[test]
fn primary_q_runs_quit_wherever_the_global_layer_applies() {
    let keymap = default_keymap();
    let chord = KeyChord::new("q", Modifiers::primary());

    for context in [
        ContextId::Global,
        ContextId::Sidebar,
        ContextId::Editor,
        ContextId::Results,
        ContextId::BackgroundTasks,
        ContextId::TextInput,
        ContextId::ContextBar,
    ] {
        assert_eq!(
            keymap.resolve(context, &chord),
            Some(Command::Quit),
            "primary+q must quit in {context:?}"
        );
    }

    for context in ContextId::all_variants() {
        let resolved = keymap.resolve(*context, &chord);
        assert!(
            resolved.is_none()
                || resolved == Some(Command::Quit)
                || (*context == ContextId::Settings && resolved == Some(Command::CloseWindow)),
            "primary+q resolves to {resolved:?} in {context:?}"
        );
    }
}

#[test]
fn chord_display_parts_follow_the_platform_modifier() {
    let chord = KeyChord::new("n", Modifiers::primary_shift());

    #[cfg(target_os = "macos")]
    let expected = ["Shift", "Cmd", "N"];
    #[cfg(not(target_os = "macos"))]
    let expected = ["Ctrl", "Shift", "N"];

    let parts = chord_display_parts(&chord);
    let parts: Vec<&str> = parts.iter().map(|part| part.as_ref()).collect();

    assert_eq!(parts, expected);
}

#[test]
fn chord_display_parts_keep_a_bare_letter_lowercase_and_uppercase_it_after_a_modifier() {
    let bare = chord_display_parts(&KeyChord::new("r", Modifiers::none()));
    let with_shift = chord_display_parts(&KeyChord::new("r", Modifiers::shift()));
    let with_ctrl = chord_display_parts(&KeyChord::new("c", Modifiers::ctrl()));

    assert_eq!(
        bare.iter().map(|part| part.as_ref()).collect::<Vec<_>>(),
        ["r"]
    );
    assert_eq!(with_shift.last().map(|part| part.as_ref()), Some("R"));
    assert_eq!(with_ctrl.last().map(|part| part.as_ref()), Some("C"));
}

#[test]
fn chord_display_parts_draw_enter_as_a_glyph_after_a_modifier() {
    let run = KeyChord::new("enter", Modifiers::primary());
    let parts = chord_display_parts(&run);

    assert_eq!(parts.last().map(|part| part.as_ref()), Some("\u{21b5}"));

    let confirm = KeyChord::new("enter", Modifiers::none());
    let parts = chord_display_parts(&confirm);
    let parts: Vec<&str> = parts.iter().map(|part| part.as_ref()).collect();

    assert_eq!(parts, ["Enter"]);
}

#[test]
fn test_sidebar_vim_navigation() {
    let keymap = default_keymap();

    let j = KeyChord::new("j", Modifiers::none());
    let k = KeyChord::new("k", Modifiers::none());

    assert_eq!(
        keymap.resolve(ContextId::Sidebar, &j),
        Some(Command::SelectNext)
    );
    assert_eq!(
        keymap.resolve(ContextId::Sidebar, &k),
        Some(Command::SelectPrev)
    );
}

#[test]
fn test_editor_history_bindings() {
    let keymap = default_keymap();

    let alt_h = KeyChord::new("h", Modifiers::alt());
    let primary_p = KeyChord::new("p", Modifiers::primary());
    let primary_s = KeyChord::new("s", Modifiers::primary());

    assert_eq!(
        keymap.resolve(ContextId::Editor, &alt_h),
        Some(Command::ToggleHistoryDropdown)
    );
    assert_eq!(
        keymap.resolve(ContextId::Editor, &primary_p),
        Some(Command::OpenSavedQueries)
    );
    assert_eq!(
        keymap.resolve(ContextId::Editor, &primary_s),
        Some(Command::SaveQuery)
    );
}

#[test]
fn test_editor_toggle_comment_binding() {
    let keymap = default_keymap();

    let primary_slash = KeyChord::new("/", Modifiers::primary());
    assert_eq!(
        keymap.resolve(ContextId::Editor, &primary_slash),
        Some(Command::ToggleComment)
    );

    // An unmodified `/` stays with the text input: it must not be claimed
    // by the editor layer, or typing a slash in a query would toggle a
    // comment instead.
    assert_eq!(
        keymap.resolve(ContextId::Editor, &KeyChord::new("/", Modifiers::none())),
        None
    );
}

#[test]
fn format_query_is_bound_in_the_editor_without_taking_replace() {
    let keymap = default_keymap();

    #[cfg(target_os = "macos")]
    let format_chord = KeyChord::new(
        "l",
        Modifiers {
            platform: true,
            alt: true,
            ..Modifiers::none()
        },
    );
    #[cfg(not(target_os = "macos"))]
    let format_chord = KeyChord::new("f", Modifiers::ctrl_shift());

    assert_eq!(
        keymap.resolve(ContextId::Editor, &format_chord),
        Some(Command::FormatQuery)
    );
    // Outside the editor the chord keeps whatever it had: Format is an
    // editor command.
    assert_ne!(
        keymap.resolve(ContextId::Sidebar, &format_chord),
        Some(Command::FormatQuery)
    );
    // Cmd+Shift+F stays the editor's Replace on macOS.
    assert_eq!(
        keymap.resolve(
            ContextId::Editor,
            &KeyChord::new("f", Modifiers::primary_shift())
        ),
        if cfg!(target_os = "macos") {
            None
        } else {
            Some(Command::FormatQuery)
        }
    );
}

#[test]
fn insert_snippet_is_bound_in_the_editor_next_to_the_pane_move() {
    let keymap = default_keymap();

    #[cfg(target_os = "macos")]
    let snippet_chord = KeyChord::new("j", Modifiers::primary());
    #[cfg(not(target_os = "macos"))]
    let snippet_chord = KeyChord::new(
        "j",
        Modifiers {
            ctrl: true,
            alt: true,
            ..Modifiers::none()
        },
    );

    assert_eq!(
        keymap.resolve(ContextId::Editor, &snippet_chord),
        Some(Command::InsertSnippet)
    );
    // Insert snippet is an editor command; the sidebar keeps whatever the
    // chord had there.
    assert_ne!(
        keymap.resolve(ContextId::Sidebar, &snippet_chord),
        Some(Command::InsertSnippet)
    );
    // Plain Ctrl+J stays the pane move.
    assert_eq!(
        keymap.resolve(ContextId::Editor, &KeyChord::new("j", Modifiers::ctrl())),
        Some(Command::FocusDown)
    );
    assert_eq!(
        Command::from_palette_id("insert_snippet"),
        Some(Command::InsertSnippet)
    );
    assert_eq!(Command::InsertSnippet.id(), "insert_snippet");
}

#[test]
fn test_global_fallback_from_sidebar() {
    let keymap = default_keymap();

    let primary_enter = KeyChord::new("enter", Modifiers::primary());
    assert_eq!(
        keymap.resolve(ContextId::Sidebar, &primary_enter),
        Some(Command::RunQuery)
    );
}

#[test]
fn test_primary_n_available_in_sidebar_and_text_input() {
    let keymap = default_keymap();

    let primary_n = KeyChord::new("n", Modifiers::primary());

    assert_eq!(
        keymap.resolve(ContextId::Sidebar, &primary_n),
        Some(Command::NewQueryTab)
    );
    assert_eq!(
        keymap.resolve(ContextId::TextInput, &primary_n),
        Some(Command::NewQueryTab)
    );
}

#[test]
fn test_command_palette_no_fallback() {
    let keymap = default_keymap();

    let primary_n = KeyChord::new("n", Modifiers::primary());
    assert_eq!(keymap.resolve(ContextId::CommandPalette, &primary_n), None);
}

#[test]
fn command_palette_opens_in_a_new_tab_with_the_primary_enter_chord() {
    let keymap = default_keymap();

    let primary_enter = KeyChord::new("enter", Modifiers::primary());
    assert_eq!(
        keymap.resolve(ContextId::CommandPalette, &primary_enter),
        Some(Command::RunQueryInNewTab)
    );
}

/// On macOS the literal Ctrl+C must not trigger ResultsCopyCell — the
/// platform convention is Cmd+C, and Ctrl+C is reserved for editor
/// interrupt semantics. See the per-platform branch in `results_layer`.
#[cfg(target_os = "macos")]
#[test]
fn macos_results_copy_uses_cmd_not_ctrl() {
    let keymap = default_keymap();
    let ctrl_c = KeyChord::new("c", Modifiers::ctrl());
    assert_eq!(keymap.resolve(ContextId::Results, &ctrl_c), None);

    let cmd_c = KeyChord {
        key: "c".to_string(),
        modifiers: Modifiers {
            platform: true,
            ..Modifiers::none()
        },
    };
    assert_eq!(
        keymap.resolve(ContextId::Results, &cmd_c),
        Some(Command::ResultsCopyCell)
    );
}

/// Regression test for the "missing letters in the SQL editor after
/// Ctrl+Enter" bug: while focus is on the editor input, the Editor
/// keymap layer must not consume plain ASCII letters — they have to fall
/// through to gpui-component's `InputState` so they get inserted as text.
#[test]
fn editor_layer_does_not_steal_unmodified_letters() {
    let keymap = default_keymap();
    for letter in ['h', 'j', 'k', 'l', 'o', 'r', 's', 'v', 'x', 'y'] {
        let chord = KeyChord::new(letter.to_string(), Modifiers::none());
        assert_eq!(
            keymap.resolve(ContextId::Editor, &chord),
            None,
            "Editor layer must not bind unmodified `{letter}` — it would be \
             swallowed by Workspace::on_key_down before the SQL input ever \
             sees the keystroke",
        );
    }
}

/// Pairs with `editor_layer_does_not_steal_unmodified_letters`: these
/// single-letter bindings are intentionally claimed by the Results layer,
/// which is exactly why `CodeDocument::process_pending_result` must keep
/// `focus_mode = Editor` while the input is focused — otherwise the same
/// letters would get routed here and never reach the editor.
#[test]
fn results_layer_owns_navigation_and_crud_letters() {
    let keymap = default_keymap();
    let expectations: &[(char, Command)] = &[
        ('h', Command::ColumnLeft),
        ('l', Command::ColumnRight),
        ('j', Command::SelectNext),
        ('k', Command::SelectPrev),
        ('r', Command::Rename),
        ('o', Command::ResultsAddRow),
        ('i', Command::ToggleRecordView),
        ('v', Command::ToggleValuePanel),
        ('x', Command::Delete),
    ];
    for (letter, expected) in expectations {
        let chord = KeyChord::new(letter.to_string(), Modifiers::none());
        assert_eq!(
            keymap.resolve(ContextId::Results, &chord),
            Some(*expected),
            "Results layer must keep `{letter}` → {expected:?} so the \
             typing-vs-grid focus invariant in CodeDocument stays meaningful",
        );
    }
}

#[test]
fn results_layer_binds_shift_s_to_find_similar_rows() {
    let keymap = default_keymap();
    let chord = KeyChord::new("s", Modifiers::shift());
    assert_eq!(
        keymap.resolve(ContextId::Results, &chord),
        Some(Command::FindSimilarRows),
    );
}

/// A text field inside a results document keeps every printable key the
/// Results layer binds. A text input binds no printable key of its own, so a
/// bare letter bound at the window root would take the character before the
/// field saw it: `r` renames a row and `t` cycles the view, but in a focused
/// filter, sort, projection or builder-rail field they are typed text. The
/// keys a field does not consume — F5, the panel chords, the result tabs and
/// Enter — keep reaching the layer from it.
#[test]
fn results_layer_letters_are_typed_in_a_focused_field() {
    let keymap = native_keymap();
    let root = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Results, &[]);
    let grid = element_stack(root.clone(), &[]);
    let field = element_stack(root, &["Input"]);

    for (keys, command) in [
        ("r", Command::Rename),
        ("t", Command::CycleDocumentView),
        ("o", Command::ResultsAddRow),
        ("y", Command::ResultsCopyRow),
        ("i", Command::ToggleRecordView),
        ("v", Command::ToggleValuePanel),
        ("x", Command::Delete),
        ("space", Command::ExpandCollapse),
    ] {
        let in_grid = top_action(&keymap, keys, &grid)
            .unwrap_or_else(|| panic!("`{keys}` bound in the results grid"));
        assert!(
            runs_command(in_grid.as_ref(), command),
            "`{keys}` must run {command:?} in the results grid"
        );

        let in_field = top_action(&keymap, keys, &field);
        assert!(
            in_field
                .as_ref()
                .is_none_or(|action| !action.as_any().is::<RunCommand>()),
            "`{keys}` is typed text in a focused results field"
        );
    }

    // The keys a field does not consume keep reaching the layer from it. Ctrl+J
    // and Ctrl+K stay the input's own Down and Up, and Ctrl+Z its undo, which
    // is why they are not listed here.
    for (keys, command) in [
        ("f5", Command::RefreshSchema),
        ("ctrl-h", Command::FocusLeft),
        ("ctrl-l", Command::FocusRight),
        ("alt-h", Command::PrevResultTab),
        ("alt-l", Command::NextResultTab),
        ("enter", Command::Execute),
    ] {
        let in_field = top_action(&keymap, keys, &field)
            .unwrap_or_else(|| panic!("`{keys}` bound in a focused results field"));
        assert!(
            runs_command(in_field.as_ref(), command),
            "`{keys}` must run {command:?} from a focused results field"
        );
    }
}

/// The audit log and the side panels hold text fields of their own, so they
/// get the same gate: a bare printable key a field would receive as typed text
/// stops matching while that field has the keyboard, and every other key the
/// layer binds keeps behaving exactly as it does outside a field.
#[test]
fn panel_letters_are_typed_in_a_focused_field() {
    let keymap = native_keymap();

    for context in [ContextId::Audit, ContextId::Inspector] {
        let root = root_key_context(WORKSPACE_KEY_CONTEXT, context, &[]);
        let panel = element_stack(root.clone(), &[]);
        let field = element_stack(root, &["Input"]);
        let mut gated = 0;

        for letter in 'a'..='z' {
            let keys = letter.to_string();
            let Some(in_panel) = top_action(&keymap, &keys, &panel) else {
                continue;
            };

            gated += 1;
            let in_field = top_action(&keymap, &keys, &field);
            assert!(
                in_field
                    .as_ref()
                    .is_none_or(|action| !action.as_any().is::<RunCommand>()),
                "`{keys}` is typed text in a focused {context:?} field"
            );
            assert!(
                in_panel.as_any().is::<RunCommand>(),
                "`{keys}` runs a {context:?} command in the panel"
            );
        }

        assert!(gated > 0, "{context:?} binds printable keys");

        for keys in ["f5", "enter", "escape", "down", "up", "pagedown", "ctrl-h"] {
            let (Some(in_panel), Some(in_field)) = (
                top_action(&keymap, keys, &panel),
                top_action(&keymap, keys, &field),
            ) else {
                continue;
            };

            assert!(
                runs_same_command(in_panel.as_ref(), in_field.as_ref()),
                "`{keys}` does the same thing from a focused {context:?} field"
            );
        }
    }
}

/// `space` in the Results layer must resolve to `ExpandCollapse`, matching
/// the Sidebar layer's binding, so the object browser's "Space
/// preview"/"Space properties" footer hints are actually live.
#[test]
fn results_layer_binds_space_to_expand_collapse() {
    let keymap = default_keymap();
    let chord = KeyChord::new("space", Modifiers::none());
    assert_eq!(
        keymap.resolve(ContextId::Results, &chord),
        Some(Command::ExpandCollapse),
    );
}

/// `F5` refreshes the focused document from the Results layer, and it is
/// the only refresh chord there: `r` keeps renaming, and documents render
/// their refresh hint from `shortcut_for_command`.
#[test]
fn results_layer_binds_f5_to_refresh() {
    let keymap = default_keymap();
    let f5 = KeyChord::new("f5", Modifiers::none());

    assert_eq!(
        keymap.resolve(ContextId::Results, &f5),
        Some(Command::RefreshSchema)
    );
    assert_eq!(
        keymap.resolve(ContextId::Results, &KeyChord::new("r", Modifiers::none())),
        Some(Command::Rename)
    );
    assert_eq!(
        keymap
            .shortcut_for_command(ContextId::Results, Command::RefreshSchema)
            .as_deref(),
        Some("f5")
    );
}

/// `F5` refreshes the focused document: only the Results, chart and
/// dashboard layers bind it, and always to `RefreshSchema`, so it cannot
/// shadow or be shadowed by another command.
#[test]
fn f5_is_bound_only_in_the_document_refresh_layers() {
    let keymap = default_keymap();
    let f5 = KeyChord::new("f5", Modifiers::none());
    let refresh_layers = [
        ContextId::Results,
        ContextId::Chart,
        ContextId::Dashboard,
        ContextId::McpApprovals,
    ];

    for context in ContextId::all_variants() {
        let bindings: Vec<Command> = keymap
            .bindings_for_context(*context)
            .into_iter()
            .filter(|(keys, _, owner)| *keys == KeySequence::from(f5.clone()) && owner == context)
            .map(|(_, command, _)| command)
            .collect();

        assert_eq!(
            !bindings.is_empty(),
            refresh_layers.contains(context),
            "unexpected F5 binding ownership in {context:?}"
        );
        assert!(
            bindings
                .iter()
                .all(|command| *command == Command::RefreshSchema),
            "F5 must refresh in {context:?}"
        );
    }
}

/// The find shortcut must stay unbound in the text-input context (and in
/// every context it inherits from).
///
/// `gpui-component` owns `cmd-f` / `ctrl-f` inside its own `Input` key
/// context, where it opens the code editor's find panel. The workspace
/// only calls `stop_propagation` for chords this stack resolves, so
/// binding the chord here would silently take find away from every code
/// editor in the app.
#[test]
fn find_shortcut_stays_available_to_the_editor_component() {
    let keymap = default_keymap();

    for modifiers in [Modifiers::primary(), Modifiers::ctrl()] {
        let chord = KeyChord::new("f", modifiers);

        assert_eq!(keymap.resolve(ContextId::TextInput, &chord), None);
        assert_eq!(keymap.resolve(ContextId::Editor, &chord), None);
    }
}

/// In the results grid, Cmd+S and Cmd+Enter commit the edited row. The
/// grid's own binding must win over the inherited script Save, and only
/// there — an editor with focus still saves the script.
/// Save must resolve while a text buffer owns the keyboard — the S3
/// object editors report `ContextId::TextInput`, which inherits from no
/// parent layer.
#[test]
fn text_input_layer_binds_save() {
    let keymap = default_keymap();

    assert_eq!(
        keymap.resolve(
            ContextId::TextInput,
            &KeyChord::new("s", Modifiers::primary())
        ),
        Some(Command::SaveQuery),
    );
    assert_eq!(
        keymap.resolve(
            ContextId::TextInput,
            &KeyChord::new("s", Modifiers::primary_shift())
        ),
        Some(Command::SaveFileAs),
    );
}

/// Every unmodified a-z keystroke must reach the palette's search input
/// instead of being swallowed by the workspace keydown handler, so the
/// CommandPalette layer must bind none of them. Navigation stays on the
/// arrow keys; Enter confirms and Escape closes.
#[test]
fn command_palette_does_not_steal_unmodified_letters() {
    let keymap = default_keymap();
    for letter in 'a'..='z' {
        let chord = KeyChord::new(letter.to_string(), Modifiers::none());
        assert_eq!(
            keymap.resolve(ContextId::CommandPalette, &chord),
            None,
            "CommandPalette must not bind unmodified `{letter}` — it would be \
             swallowed before the search input ever sees the keystroke",
        );
    }
}

/// Arrow navigation, Enter and Escape must keep resolving in the palette
/// once the bare-letter bindings are gone.
#[test]
fn command_palette_keeps_navigation_and_dismiss_chords() {
    let keymap = default_keymap();

    assert_eq!(
        keymap.resolve(
            ContextId::CommandPalette,
            &KeyChord::new("down", Modifiers::none())
        ),
        Some(Command::SelectNext)
    );
    assert_eq!(
        keymap.resolve(
            ContextId::CommandPalette,
            &KeyChord::new("up", Modifiers::none())
        ),
        Some(Command::SelectPrev)
    );
    assert_eq!(
        keymap.resolve(
            ContextId::CommandPalette,
            &KeyChord::new("enter", Modifiers::none())
        ),
        Some(Command::Execute)
    );
    assert_eq!(
        keymap.resolve(
            ContextId::CommandPalette,
            &KeyChord::new("escape", Modifiers::none())
        ),
        Some(Command::Cancel)
    );
}

/// Confirm-only modals must own exactly two chords: Enter confirms and
/// Escape cancels. The context has no parent, so nothing else (including
/// the Global escape binding) may resolve while a confirm modal is up.
#[test]
fn confirm_modal_layer_binds_enter_and_escape_only() {
    let keymap = default_keymap();

    assert_eq!(
        keymap.resolve(
            ContextId::ConfirmModal,
            &KeyChord::new("enter", Modifiers::none())
        ),
        Some(Command::Execute),
    );
    assert_eq!(
        keymap.resolve(
            ContextId::ConfirmModal,
            &KeyChord::new("escape", Modifiers::none())
        ),
        Some(Command::Cancel),
    );

    // No fallthrough to document or global shortcuts.
    for chord in [
        KeyChord::new("p", Modifiers::primary_shift()),
        KeyChord::new("s", Modifiers::primary()),
        KeyChord::new("j", Modifiers::none()),
        KeyChord::new("h", Modifiers::ctrl()),
    ] {
        assert_eq!(
            keymap.resolve(ContextId::ConfirmModal, &chord),
            None,
            "ConfirmModal must not resolve {chord:?}",
        );
    }
}

/// Every key the schema diagram used to parse by hand in `on_key_down`
/// must resolve, in the SchemaViz context, to the command that performs
/// the same action.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn schema_viz_layer_keeps_the_diagram_keys() {
    let keymap = default_keymap();
    let mut expectations = vec![
        (KeyChord::new("+", Modifiers::none()), Command::ZoomIn),
        (KeyChord::new("+", Modifiers::shift()), Command::ZoomIn),
        (KeyChord::new("=", Modifiers::none()), Command::ZoomIn),
        (KeyChord::new("=", Modifiers::shift()), Command::ZoomIn),
        (KeyChord::new("-", Modifiers::none()), Command::ZoomOut),
        (
            KeyChord::new("r", Modifiers::none()),
            Command::LayoutLeftRight,
        ),
        (
            KeyChord::new("s", Modifiers::none()),
            Command::LayoutSnowflake,
        ),
        (
            KeyChord::new("c", Modifiers::none()),
            Command::LayoutCompact,
        ),
        (
            KeyChord::new("m", Modifiers::none()),
            Command::OpenContextMenu,
        ),
        (KeyChord::new("escape", Modifiers::none()), Command::Cancel),
        (
            KeyChord::new("e", Modifiers::none()),
            Command::SchemaToggleEdit,
        ),
        (
            KeyChord::new("n", Modifiers::none()),
            Command::SchemaAddTable,
        ),
        (
            KeyChord::new("a", Modifiers::none()),
            Command::SchemaAddColumn,
        ),
        (
            KeyChord::new("f", Modifiers::none()),
            Command::SchemaForeignKey,
        ),
        (
            KeyChord::new("d", Modifiers::shift()),
            Command::SchemaDiscardChanges,
        ),
        (KeyChord::new("z", Modifiers::ctrl()), Command::Undo),
        (KeyChord::new("enter", Modifiers::none()), Command::Execute),
        // Opens the Review panel and, with it open, applies; G switches how
        // the panel groups its rows.
        (
            KeyChord::new("enter", Modifiers::ctrl()),
            Command::SchemaReviewChanges,
        ),
        (
            KeyChord::new("g", Modifiers::none()),
            Command::SchemaReviewGroupBy,
        ),
        (
            KeyChord::new("/", Modifiers::none()),
            Command::SchemaFindTable,
        ),
    ];

    let directions = [
        (
            ["h", "left"],
            Command::PanLeft,
            Command::SelectTableLeft,
            Command::MoveTableLeft,
        ),
        (
            ["l", "right"],
            Command::PanRight,
            Command::SelectTableRight,
            Command::MoveTableRight,
        ),
        (
            ["k", "up"],
            Command::PanUp,
            Command::SelectTableUp,
            Command::MoveTableUp,
        ),
        (
            ["j", "down"],
            Command::PanDown,
            Command::SelectTableDown,
            Command::MoveTableDown,
        ),
    ];
    for (keys, pan, select_table, move_table) in directions {
        for key in keys {
            expectations.push((KeyChord::new(key, Modifiers::none()), pan));
            expectations.push((KeyChord::new(key, Modifiers::shift()), select_table));
            expectations.push((KeyChord::new(key, Modifiers::alt()), move_table));
        }
    }

    for (chord, expected) in expectations {
        assert_eq!(
            keymap.resolve(ContextId::SchemaViz, &chord),
            Some(expected),
            "SchemaViz must resolve {chord:?} to {expected:?}",
        );
    }

    // Shift+- types `_` and never zoomed out.
    assert_eq!(
        keymap.resolve(
            ContextId::SchemaViz,
            &KeyChord::new("-", Modifiers::shift())
        ),
        None
    );
}

/// While its context menu is open the diagram resolves keys in the
/// ContextMenu context, which must keep the keys the diagram's menu used.
#[test]
fn context_menu_layer_keeps_the_diagram_menu_keys() {
    let keymap = default_keymap();
    let expectations = [
        ("up", Command::MenuUp),
        ("k", Command::MenuUp),
        ("down", Command::MenuDown),
        ("j", Command::MenuDown),
        ("right", Command::MenuSelect),
        ("enter", Command::MenuSelect),
        ("l", Command::MenuSelect),
        ("escape", Command::MenuBack),
        ("h", Command::MenuBack),
        ("left", Command::MenuBack),
    ];

    for (key, expected) in expectations {
        assert_eq!(
            keymap.resolve(
                ContextId::ContextMenu,
                &KeyChord::new(key, Modifiers::none())
            ),
            Some(expected),
            "ContextMenu must resolve `{key}` to {expected:?}",
        );
    }
}

// ============================================================================
// Native bindings
// ============================================================================

/// Runs `build` with the application context native bindings are loaded under.
fn with_app<R>(build: impl FnOnce(&gpui::App) -> R) -> R {
    gpui::TestAppContext::single().update(|cx| build(cx))
}

fn native_keymap() -> gpui::Keymap {
    let mut keymap = gpui::Keymap::default();
    keymap.add_bindings(with_app(keymap_keybindings));
    keymap
}

fn parse_keys(text: &str) -> Vec<Keystroke> {
    text.split(' ')
        .map(|keystroke| bolt::key_hints::parse_keystroke(keystroke).expect("valid keystroke"))
        .collect()
}

fn element_stack(root: KeyContext, elements: &[&str]) -> Vec<KeyContext> {
    std::iter::once(root)
        .chain(
            elements
                .iter()
                .map(|element| KeyContext::parse(element).expect("valid key context")),
        )
        .collect()
}

/// The action the top-ranked binding of `keys` runs in `stack`.
fn top_action(keymap: &gpui::Keymap, keys: &str, stack: &[KeyContext]) -> Option<Box<dyn Action>> {
    let (matches, _pending) = keymap.bindings_for_input(&parse_keys(keys), stack);
    matches
        .first()
        .map(|binding| binding.action().boxed_clone())
}

fn runs_command(action: &dyn Action, command: Command) -> bool {
    action
        .as_any()
        .downcast_ref::<RunCommand>()
        .is_some_and(|run| run.command.as_ref() == command.action_id())
}

/// Whether both actions run the same command.
fn runs_same_command(left: &dyn Action, right: &dyn Action) -> bool {
    match (
        left.as_any().downcast_ref::<RunCommand>(),
        right.as_any().downcast_ref::<RunCommand>(),
    ) {
        (Some(left), Some(right)) => left.command.as_ref() == right.command.as_ref(),
        _ => false,
    }
}

/// The key contexts a window root reports for `context`. The settings
/// window adds the active section and whether the section or its navigation
/// has the keyboard, which the section keys of the Settings layer match on.
fn roots_reported_for(context: ContextId) -> Vec<KeyContext> {
    if context != ContextId::Settings {
        return vec![root_key_context(WORKSPACE_KEY_CONTEXT, context, &[])];
    }

    ["proxies", "keybindings", "appearance"]
        .into_iter()
        .map(|section| {
            root_key_context(
                WORKSPACE_KEY_CONTEXT,
                context,
                &[
                    ("section".into(), section.into()),
                    ("focus".into(), "section".into()),
                ],
            )
        })
        .collect()
}

/// Every default binding of a context a window root reports resolves, in
/// that root's key context, to the command the keymap stack resolves for it
/// (the context's own binding first, then the inherited one), so moving key
/// dispatch to GPUI keeps every default where it was.
#[test]
fn every_root_default_resolves_to_the_same_command_natively() {
    let keymap = native_keymap();

    for context in ContextId::all_variants() {
        if context.is_element_context() {
            continue;
        }

        let roots = roots_reported_for(*context);

        for (keys, command, _) in default_keymap().bindings_for_context(*context) {
            let typed = gpui_keystrokes(&keys);
            let actions: Vec<Box<dyn Action>> = roots
                .iter()
                .filter_map(|root| top_action(&keymap, &typed, std::slice::from_ref(root)))
                .collect();

            assert!(
                !actions.is_empty(),
                "`{typed}` must be bound in {context:?}"
            );
            assert!(
                actions
                    .iter()
                    .any(|action| runs_command(action.as_ref(), command)),
                "`{typed}` in {context:?} must run {command:?}, got {:?}",
                actions
                    .iter()
                    .map(|action| action.name())
                    .collect::<Vec<_>>()
            );
        }
    }
}

/// `R` is the reset key of the Settings window: it reaches the key bindings
/// editor and the Appearance page, and no other section.
#[test]
fn r_resets_only_in_the_keybindings_and_appearance_sections() {
    let keymap = native_keymap();
    let typed = gpui_keystrokes(&KeySequence::from(KeyChord::new("r", Modifiers::none())));

    for (section, resets) in [
        ("keybindings", true),
        ("appearance", true),
        ("proxies", false),
        ("general", false),
    ] {
        let root = root_key_context(
            WORKSPACE_KEY_CONTEXT,
            ContextId::Settings,
            &[
                ("section".into(), section.into()),
                ("focus".into(), "section".into()),
            ],
        );
        let runs_reset = top_action(&keymap, &typed, std::slice::from_ref(&root))
            .is_some_and(|action| runs_command(action.as_ref(), Command::ResetBinding));

        assert_eq!(runs_reset, resets, "section {section}");
    }
}

/// Global bindings reach every context that inherits them and none of the
/// contexts that capture the keyboard.
#[test]
fn global_bindings_stop_at_capturing_contexts_and_modals() {
    let keymap = native_keymap();
    let palette = gpui_keystrokes(
        default_keymap()
            .keys_for_command(ContextId::Global, Command::ToggleCommandPalette)
            .expect("the palette has a default shortcut"),
    );

    let editor = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Editor, &[]);
    assert!(
        top_action(&keymap, &palette, std::slice::from_ref(&editor))
            .is_some_and(|action| runs_command(action.as_ref(), Command::ToggleCommandPalette))
    );

    let confirm = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::ConfirmModal, &[]);
    assert!(top_action(&keymap, &palette, &[confirm]).is_none());

    let inside_modal = element_stack(editor, &["Modal"]);
    assert!(
        top_action(&keymap, &palette, &inside_modal).is_none(),
        "the panels behind an open modal do not see the keys"
    );
}

/// The workspace commands that used to run only from the command palette,
/// and the keyboard shell commands, with the global keys they have.
fn workspace_command_chords() -> Vec<(Command, KeyChord)> {
    #[cfg_attr(not(feature = "mcp"), allow(unused_mut))]
    let mut chords = vec![
        (
            Command::OpenSettings,
            KeyChord::new(",", Modifiers::primary()),
        ),
        (
            Command::ToggleEditor,
            KeyChord::new("e", Modifiers::primary_shift()),
        ),
        (
            Command::ToggleResults,
            KeyChord::new("r", Modifiers::primary_shift()),
        ),
        (
            Command::ToggleTasks,
            KeyChord::new("t", Modifiers::primary_shift()),
        ),
        (
            Command::ToggleNotifications,
            KeyChord::new("b", Modifiers::primary_shift()),
        ),
        (
            Command::OpenLastErrorInAudit,
            KeyChord::new("x", Modifiers::primary_shift()),
        ),
        (
            Command::OpenToastActions,
            KeyChord::new("y", Modifiers::primary_shift()),
        ),
        (
            Command::MoveTabLeft,
            KeyChord::new("pageup", Modifiers::ctrl_shift()),
        ),
        (
            Command::MoveTabRight,
            KeyChord::new("pagedown", Modifiers::ctrl_shift()),
        ),
        (
            Command::OpenLoginModal,
            KeyChord::new("l", Modifiers::primary_shift()),
        ),
        (
            Command::OpenSsoWizard,
            KeyChord::new("o", Modifiers::primary_shift()),
        ),
        (
            Command::OpenSavedChart,
            KeyChord::new("c", Modifiers::primary_shift()),
        ),
        (
            Command::NewDashboard,
            KeyChord::new("d", Modifiers::primary_shift()),
        ),
        (
            Command::ShowConnectionsView,
            KeyChord::new("5", Modifiers::ctrl_shift()),
        ),
        (
            Command::ShowScriptsView,
            KeyChord::new("6", Modifiers::ctrl_shift()),
        ),
        (
            Command::ShowDashboardsView,
            KeyChord::new("7", Modifiers::ctrl_shift()),
        ),
    ];

    #[cfg(feature = "mcp")]
    chords.extend([
        (
            Command::OpenMcpApprovals,
            KeyChord::new("m", Modifiers::primary_shift()),
        ),
        (
            Command::RefreshMcpGovernance,
            KeyChord::new("g", Modifiers::primary_shift()),
        ),
    ]);

    chords
}

#[test]
fn workspace_commands_have_global_chords() {
    let keymap = effective_keymap();

    for (command, chord) in workspace_command_chords() {
        assert_eq!(
            keymap.keys_for_command(ContextId::Global, command),
            Some(&KeySequence::from(chord.clone())),
            "{command:?} must be bound to {chord} in the global layer"
        );

        for context in [
            ContextId::Sidebar,
            ContextId::Editor,
            ContextId::Results,
            ContextId::TextInput,
        ] {
            assert_eq!(
                keymap.resolve(context, &chord),
                Some(command),
                "{chord} must run {command:?} in {context:?}"
            );
        }
    }
}

/// The new global chords take no key another layer already binds, so no
/// panel shadows them and they shadow no panel. A layer without the global
/// parent may bind the chord to the same command (the notifications popover
/// closes with the shortcut that opened it).
#[test]
fn workspace_command_chords_are_bound_nowhere_else() {
    let keymap = default_keymap();

    for (command, chord) in workspace_command_chords() {
        let keys = KeySequence::from(chord.clone());

        for context in ContextId::all_variants() {
            let Some(layer) = keymap.layer(*context) else {
                continue;
            };

            if let Some(bound) = layer.get_sequence(&keys) {
                assert!(
                    bound == command,
                    "{chord} is also bound to {bound:?} in {context:?}"
                );
            }
        }
    }
}

/// While text is typed in a field or the context bar, the global chords
/// still reach the workspace, inside the field's own `Input` element too.
#[test]
fn global_chords_reach_text_entry_roots() {
    let keymap = native_keymap();

    for context in [ContextId::TextInput, ContextId::ContextBar] {
        let root = root_key_context(WORKSPACE_KEY_CONTEXT, context, &[]);
        let inside_input = element_stack(root.clone(), &["Input"]);

        for (keys, command) in [
            ("ctrl-shift-p", Command::ToggleCommandPalette),
            ("ctrl-tab", Command::NextTab),
            ("ctrl-shift-tab", Command::PrevTab),
            ("ctrl-w", Command::CloseCurrentTab),
            ("ctrl-3", Command::SwitchToTab(3)),
            ("ctrl-shift-2", Command::FocusEditor),
        ] {
            for stack in [std::slice::from_ref(&root), inside_input.as_slice()] {
                let action = top_action(&keymap, keys, stack)
                    .unwrap_or_else(|| panic!("`{keys}` must be bound in {context:?}"));

                assert!(
                    runs_command(action.as_ref(), command),
                    "`{keys}` in {context:?} must run {command:?}, got {}",
                    action.name()
                );
            }
        }
    }
}

/// Unmodified keys in a text root stay with the field: the global layer's
/// Tab cycle and Escape never take them from the text being typed.
#[test]
fn text_entry_roots_keep_unmodified_keys_from_the_global_layer() {
    let keymap = native_keymap();
    let root = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::TextInput, &[]);
    let inside_input = element_stack(root.clone(), &["Input"]);

    for keys in ["j", "tab", "shift-tab", "enter", "down"] {
        let action = top_action(&keymap, keys, &inside_input);

        assert!(
            !action.as_ref().is_some_and(|action| {
                [
                    Command::CycleFocusForward,
                    Command::CycleFocusBackward,
                    Command::SelectNext,
                    Command::Execute,
                ]
                .into_iter()
                .any(|command| runs_command(action.as_ref(), command))
            }),
            "`{keys}` in a text field must not run a workspace command"
        );
    }

    let escape = top_action(&keymap, "escape", std::slice::from_ref(&root)).expect("bound");
    assert!(runs_command(escape.as_ref(), Command::Cancel));
}

/// Dialogs, menus, dropdowns and pickers own the keyboard until they close:
/// the global chords do not fire through them.
#[test]
fn global_chords_stop_at_dialogs_menus_and_pickers() {
    let keymap = native_keymap();

    for context in [
        ContextId::HistoryModal,
        ContextId::ConfirmModal,
        ContextId::Dropdown,
        ContextId::EventStreamsPicker,
        ContextId::SqlPreviewModal,
        ContextId::FormNavigation,
        ContextId::ContextMenu,
        ContextId::CommandPalette,
    ] {
        let root = root_key_context(WORKSPACE_KEY_CONTEXT, context, &[]);

        for keys in ["ctrl-tab", "ctrl-shift-p", "ctrl-1"] {
            assert!(
                top_action(&keymap, keys, std::slice::from_ref(&root)).is_none(),
                "`{keys}` must not fire while {context:?} owns the keyboard"
            );
        }
    }

    let text_root = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::TextInput, &[]);
    let text_in_modal = element_stack(text_root, &["Modal", "Input"]);
    assert!(
        top_action(&keymap, "ctrl-tab", &text_in_modal).is_none(),
        "a text field inside a modal keeps the chords out"
    );
}

/// While an overlay owns the keyboard, the root drops the global chords even
/// for a text root, whether or not focus reached the overlay's `Modal`.
#[test]
fn overlay_roots_do_not_keep_the_global_chords() {
    let keymap = native_keymap();
    let overlay = overlay_root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::TextInput, &[]);

    assert!(overlay.contains("TextInput"));
    assert!(!overlay.contains(ContextId::GLOBAL_CHORDS_IDENTIFIER));
    assert!(top_action(&keymap, "ctrl-tab", &[overlay]).is_none());
}

/// The copies of the global chords follow the user's overrides: a rebound
/// chord moves, a shortcut moved to a function key comes along, and one
/// moved to a bare letter or to a predicate of the user's own stays out of
/// the text roots.
#[test]
fn global_chords_in_text_roots_follow_the_overrides() {
    let next_tab = BindingSlot::new(
        ContextId::Global,
        Command::NextTab,
        KeyChord::new("tab", Modifiers::ctrl()),
    );
    let close_tab = BindingSlot::new(
        ContextId::Global,
        Command::CloseCurrentTab,
        KeyChord::new("w", Modifiers::primary()),
    );
    let palette = BindingSlot::new(
        ContextId::Global,
        Command::ToggleCommandPalette,
        KeyChord::new("p", Modifiers::primary_shift()),
    );
    let prev_tab = BindingSlot::new(
        ContextId::Global,
        Command::PrevTab,
        KeyChord::new("tab", Modifiers::ctrl_shift()),
    );

    let mut overrides = KeymapOverrides::new();
    overrides.set(
        next_tab,
        Some(KeySequence::from(KeyChord::new(
            "j",
            Modifiers::ctrl_shift(),
        ))),
    );
    overrides.set(
        close_tab,
        Some(KeySequence::from(KeyChord::new("f4", Modifiers::none()))),
    );
    overrides.set(
        prev_tab,
        Some(KeySequence::from(KeyChord::new("x", Modifiers::none()))),
    );
    overrides.set_predicate(palette, Some("Editor && !Modal".to_string()));

    let mut keymap = gpui::Keymap::default();
    keymap.add_bindings(with_app(|cx| {
        native_bindings(&overrides.effective_bindings(default_keymap()), false, cx)
    }));

    let root = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::TextInput, &[]);
    let stack = std::slice::from_ref(&root);

    let rebound = top_action(&keymap, "ctrl-shift-j", stack).expect("the rebound chord");
    assert!(runs_command(rebound.as_ref(), Command::NextTab));
    assert!(top_action(&keymap, "ctrl-tab", stack).is_none());
    let function_key = top_action(&keymap, "f4", stack).expect("the function key");
    assert!(runs_command(
        function_key.as_ref(),
        Command::CloseCurrentTab
    ));
    assert!(top_action(&keymap, "x", stack).is_none());
    assert!(top_action(&keymap, "ctrl-shift-p", stack).is_none());
}

/// GPUI normalizes Ctrl+Shift+digit at the platform layer (GitHub #65); as
/// native bindings the focus chords go through the same normalization.
#[test]
fn ctrl_shift_digit_focus_chords_are_native_bindings() {
    let keymap = native_keymap();
    let root = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Sidebar, &[]);

    let action = top_action(&keymap, "ctrl-shift-2", &[root]).expect("bound");
    assert!(runs_command(action.as_ref(), Command::FocusEditor));
}

fn native_keymap_for_layout(is_us_layout: bool) -> gpui::Keymap {
    let mut keymap = gpui::Keymap::default();
    keymap.add_bindings(with_app(|cx| {
        native_bindings(
            &KeymapOverrides::new().effective_bindings(default_keymap()),
            is_us_layout,
            cx,
        )
    }));
    keymap
}

/// GPUI's Linux backend reports Ctrl+Shift+digit as Ctrl and the shifted
/// symbol, so with the US layout those keystrokes must reach the same
/// commands.
#[cfg(any(target_os = "linux", target_os = "freebsd"))]
#[test]
fn ctrl_shift_digit_chords_match_the_keystrokes_linux_reports() {
    let keymap = native_keymap_for_layout(true);
    let root = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Sidebar, &[]);

    for (keys, command) in [
        ("ctrl-!", Command::FocusSidebar),
        ("ctrl-@", Command::FocusEditor),
        ("ctrl-#", Command::FocusResults),
        ("ctrl-$", Command::FocusBackgroundTasks),
        ("ctrl-%", Command::ShowConnectionsView),
        ("ctrl-^", Command::ShowScriptsView),
        ("ctrl-&", Command::ShowDashboardsView),
    ] {
        let action = top_action(&keymap, keys, std::slice::from_ref(&root))
            .unwrap_or_else(|| panic!("{keys} is unbound"));
        assert!(runs_command(action.as_ref(), command), "{keys}");
    }
}

/// On another layout the same symbol can come from a different digit
/// (Shift+6 types `&` on the Spanish layout), so no symbol copy is bound and
/// the original chords keep their commands.
#[test]
fn ctrl_shift_digit_symbol_copies_are_not_bound_on_other_layouts() {
    let keymap = native_keymap_for_layout(false);
    let root = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Sidebar, &[]);
    let stack = std::slice::from_ref(&root);

    for keys in [
        "ctrl-!", "ctrl-@", "ctrl-#", "ctrl-$", "ctrl-%", "ctrl-^", "ctrl-&",
    ] {
        assert!(top_action(&keymap, keys, stack).is_none(), "{keys}");
    }

    for (keys, command) in [
        ("ctrl-shift-1", Command::FocusSidebar),
        ("ctrl-shift-2", Command::FocusEditor),
        ("ctrl-shift-5", Command::ShowConnectionsView),
        ("ctrl-shift-6", Command::ShowScriptsView),
        ("ctrl-shift-7", Command::ShowDashboardsView),
    ] {
        let action =
            top_action(&keymap, keys, stack).unwrap_or_else(|| panic!("{keys} is unbound"));
        assert!(runs_command(action.as_ref(), command), "{keys}");
    }
}

#[test]
fn only_us_keyboard_layouts_are_classified_as_us() {
    for layout in ["English (US)", "English (US, euro on 5)"] {
        assert!(is_us_keyboard_layout(layout), "{layout}");
    }

    for layout in [
        "Spanish",
        "Spanish (Latin American)",
        "German",
        "French",
        "English (UK)",
        "unknown",
        "",
    ] {
        assert!(!is_us_keyboard_layout(layout), "{layout}");
    }
}

/// The keys the document tree bound itself before the keymap owned them,
/// and the action each one ran.
fn former_document_tree_bindings() -> Vec<(&'static str, Box<dyn Action>)> {
    use document_tree::actions;

    vec![
        ("up", Box::new(actions::MoveUp)),
        ("k", Box::new(actions::MoveUp)),
        ("down", Box::new(actions::MoveDown)),
        ("j", Box::new(actions::MoveDown)),
        ("left", Box::new(actions::MoveLeft)),
        ("h", Box::new(actions::MoveLeft)),
        ("right", Box::new(actions::MoveRight)),
        ("l", Box::new(actions::MoveRight)),
        ("home", Box::new(actions::MoveToTop)),
        ("g", Box::new(actions::MoveToTop)),
        ("end", Box::new(actions::MoveToBottom)),
        ("shift-g", Box::new(actions::MoveToBottom)),
        ("pageup", Box::new(actions::PageUp)),
        ("ctrl-u", Box::new(actions::PageUp)),
        ("pagedown", Box::new(actions::PageDown)),
        ("ctrl-d", Box::new(actions::PageDown)),
        ("space", Box::new(actions::ToggleExpand)),
        ("enter", Box::new(actions::StartEdit)),
        ("f2", Box::new(actions::StartEdit)),
        ("e", Box::new(actions::OpenPreview)),
        ("delete", Box::new(actions::DeleteDocument)),
        ("d d", Box::new(actions::DeleteDocument)),
        ("t", Box::new(actions::CycleDataView)),
        ("r", Box::new(actions::ToggleViewMode)),
        ("ctrl-f", Box::new(actions::OpenSearch)),
        ("/", Box::new(actions::OpenSearch)),
        ("n", Box::new(actions::NextMatch)),
        ("shift-n", Box::new(actions::PrevMatch)),
        ("escape", Box::new(actions::CloseSearch)),
    ]
}

/// The keys the data table bound itself before the keymap owned them, and
/// the action each one ran.
fn former_data_table_bindings() -> Vec<(&'static str, Box<dyn Action>)> {
    use data_table::actions;

    #[cfg(target_os = "macos")]
    let primary = "cmd";
    #[cfg(not(target_os = "macos"))]
    let primary = "ctrl";

    let with_primary =
        |key: &str| -> &'static str { Box::leak(format!("{primary}-{key}").into_boxed_str()) };

    vec![
        ("up", Box::new(actions::MoveUp)),
        ("down", Box::new(actions::MoveDown)),
        ("left", Box::new(actions::MoveLeft)),
        ("right", Box::new(actions::MoveRight)),
        ("k", Box::new(actions::MoveUp)),
        ("j", Box::new(actions::MoveDown)),
        ("h", Box::new(actions::MoveLeft)),
        ("l", Box::new(actions::MoveRight)),
        ("shift-up", Box::new(actions::SelectUp)),
        ("shift-down", Box::new(actions::SelectDown)),
        ("shift-left", Box::new(actions::SelectLeft)),
        ("shift-right", Box::new(actions::SelectRight)),
        ("home", Box::new(actions::MoveToLineStart)),
        ("end", Box::new(actions::MoveToLineEnd)),
        ("ctrl-home", Box::new(actions::MoveToTop)),
        ("ctrl-end", Box::new(actions::MoveToBottom)),
        ("shift-home", Box::new(actions::SelectToLineStart)),
        ("shift-end", Box::new(actions::SelectToLineEnd)),
        ("ctrl-shift-home", Box::new(actions::SelectToTop)),
        ("ctrl-shift-end", Box::new(actions::SelectToBottom)),
        (with_primary("a"), Box::new(actions::SelectAll)),
        ("escape", Box::new(actions::ClearSelection)),
        (with_primary("c"), Box::new(actions::Copy)),
        ("y y", Box::new(actions::Copy)),
        ("shift-y shift-y", Box::new(actions::CopyRow)),
        ("enter", Box::new(actions::StartEdit)),
        ("f2", Box::new(actions::StartEdit)),
        (with_primary("enter"), Box::new(actions::SaveRow)),
        (with_primary("s"), Box::new(actions::SaveRow)),
        ("d d", Box::new(actions::DeleteRow)),
        ("delete", Box::new(actions::DeleteRow)),
        ("a a", Box::new(actions::AddRow)),
        ("shift-a shift-a", Box::new(actions::DuplicateRow)),
        ("ctrl-n", Box::new(actions::SetNull)),
        ("u", Box::new(actions::Undo)),
        (with_primary("z"), Box::new(actions::Undo)),
        ("ctrl-r", Box::new(actions::Redo)),
        (with_primary("shift-z"), Box::new(actions::Redo)),
        ("e", Box::new(actions::ToggleColumnGroup)),
        ("backspace", Box::new(actions::StepOut)),
    ]
}

fn assert_element_bindings(
    stack: &[KeyContext],
    bindings: Vec<(&'static str, Box<dyn Action>)>,
    element: &str,
) {
    let keymap = native_keymap();

    for (keys, expected) in bindings {
        let action = top_action(&keymap, keys, stack)
            .unwrap_or_else(|| panic!("`{keys}` must have a native {element} binding"));

        assert!(
            action.partial_eq(expected.as_ref()),
            "`{keys}` in the {element} must run {}, got {}",
            expected.name(),
            action.name(),
        );
    }
}

/// Each former tree key reaches the same tree action through the keymap,
/// with the tree focused under the Results panel, and so does `d d`.
#[test]
fn document_tree_bindings_run_the_same_actions_as_before() {
    let _keymap_state = keymap_state_test_guard();
    let stack = element_stack(
        root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Results, &[]),
        &[document_tree::CONTEXT],
    );

    assert_element_bindings(&stack, former_document_tree_bindings(), "document tree");
}

/// Each former table key reaches the same table action through the keymap,
/// and the Results panel's own single keys do not take the table's
/// sequences (`y y`, `d d`) away.
#[test]
fn data_table_bindings_run_the_same_actions_as_before() {
    let stack = element_stack(
        root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Results, &[]),
        &[data_table::CONTEXT],
    );

    assert_element_bindings(&stack, former_data_table_bindings(), "data table");

    let keymap = native_keymap();
    let (_, pending) = keymap.bindings_for_input(&parse_keys("y"), &stack);
    assert!(pending, "`y` waits for the second `y` of the table's copy");
}

/// The table's keys stay with an inline editor or any input nested in it.
#[test]
fn data_table_bindings_leave_nested_inputs_alone() {
    let keymap = native_keymap();
    let stack = element_stack(
        root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::TextInput, &[]),
        &[data_table::CONTEXT, "Input"],
    );

    assert!(top_action(&keymap, "j", &stack).is_none());
}

/// Every binding of an element context has an element action: a command
/// without one would be listed in the settings but never run.
#[test]
fn every_element_binding_has_an_element_action() {
    for context in ContextId::all_variants()
        .iter()
        .filter(|context| context.is_element_context())
    {
        let Some(layer) = default_keymap().layer(*context) else {
            continue;
        };

        for (keys, command) in layer.ordered_bindings() {
            let passes_through_root = (*context == ContextId::Input
                && matches!(
                    command,
                    Command::RunQuery | Command::RunQueryInNewTab | Command::FocusLeft
                ))
                || RUN_COMMAND_ELEMENT_CONTEXTS.contains(context);

            assert!(
                passes_through_root || element_action(*context, command).is_some(),
                "{context:?} binds {keys} to {command:?}, which it cannot run"
            );
        }
    }
}

#[test]
fn input_bindings_run_the_input_actions() {
    let stack = element_stack(
        root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::TextInput, &[]),
        &["Input"],
    );

    let expected: Vec<(&'static str, Box<dyn Action>)> = vec![
        ("ctrl-j", Box::new(InputMoveDown)),
        ("ctrl-k", Box::new(InputMoveUp)),
        ("ctrl-space", Box::new(TriggerCompletion)),
    ];
    #[cfg(not(target_os = "macos"))]
    let expected: Vec<(&'static str, Box<dyn Action>)> = {
        let mut expected = expected;
        expected.push(("ctrl-shift-z", Box::new(gpui_component::input::Redo)));
        expected
    };

    assert_element_bindings(&stack, expected, "input");
}

/// Inside the code editor, including the text fields of its find panel,
/// Ctrl+h / Ctrl+j / Ctrl+k move focus between panes. Every other text field
/// keeps Ctrl+j / Ctrl+k as its own Down / Up.
#[test]
fn code_editor_inputs_move_focus_with_ctrl_h_j_k() {
    let keymap = native_keymap();
    let root = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Editor, &[]);

    for elements in [
        &["CodeEditor", "Input"][..],
        &["CodeEditor", "Input", "SearchPanel", "Input"][..],
    ] {
        let stack = element_stack(root.clone(), elements);

        for (keys, command) in [
            ("ctrl-h", Command::FocusLeft),
            ("ctrl-j", Command::FocusDown),
            ("ctrl-k", Command::FocusUp),
        ] {
            let action = top_action(&keymap, keys, &stack).expect("bound");
            assert!(
                runs_command(action.as_ref(), command),
                "`{keys}` in {elements:?} must run {command:?}, got {}",
                action.name()
            );
        }
    }

    let plain_input = element_stack(root, &["Input"]);
    assert_element_bindings(
        &plain_input,
        vec![
            ("ctrl-j", Box::new(InputMoveDown)),
            ("ctrl-k", Box::new(InputMoveUp)),
        ],
        "input outside the code editor",
    );
}

/// The input component binds the primary modifier + Enter to a newline; the
/// keymap's run chord is registered later at the same depth and wins.
#[test]
fn run_query_wins_over_the_inputs_own_primary_enter() {
    gpui::actions!(dbflux_test_only, [PriorEnterBinding]);

    let mut keymap = gpui::Keymap::default();
    #[cfg(target_os = "macos")]
    let (input_binding, run) = ("cmd-enter", "cmd-enter");
    #[cfg(not(target_os = "macos"))]
    let (input_binding, run) = ("ctrl-enter", "ctrl-enter");

    keymap.add_bindings([KeyBinding::new(
        input_binding,
        PriorEnterBinding,
        Some("Input"),
    )]);
    keymap.add_bindings(with_app(keymap_keybindings));

    let stack = element_stack(
        root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Editor, &[]),
        &["CodeEditor", "Input"],
    );
    let action = top_action(&keymap, run, &stack).expect("bound");
    assert!(runs_command(action.as_ref(), Command::RunQuery));
}

#[test]
fn toggle_full_screen_has_a_global_default_chord() {
    let mut keymap = gpui::Keymap::default();
    keymap.add_bindings(with_app(keymap_keybindings));

    #[cfg(target_os = "macos")]
    let chord = "ctrl-cmd-f";
    #[cfg(not(target_os = "macos"))]
    let chord = "f11";

    let stack = element_stack(
        root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Editor, &[]),
        &["CodeEditor", "Input"],
    );
    let action = top_action(&keymap, chord, &stack).expect("bound");
    assert!(runs_command(action.as_ref(), Command::ToggleFullScreen));
}

/// A function key types no character, so a global binding on one reaches the
/// text roots like a Ctrl or Cmd chord does, and stops at dialogs the same way.
#[test]
fn toggle_full_screen_reaches_text_roots_and_stops_at_dialogs() {
    let keymap = native_keymap();

    #[cfg(target_os = "macos")]
    let chord = "ctrl-cmd-f";
    #[cfg(not(target_os = "macos"))]
    let chord = "f11";

    for context in [ContextId::TextInput, ContextId::ContextBar] {
        let root = root_key_context(WORKSPACE_KEY_CONTEXT, context, &[]);
        let inside_input = element_stack(root.clone(), &["Input"]);

        for stack in [std::slice::from_ref(&root), inside_input.as_slice()] {
            let action = top_action(&keymap, chord, stack)
                .unwrap_or_else(|| panic!("`{chord}` must be bound in {context:?}"));
            assert!(
                runs_command(action.as_ref(), Command::ToggleFullScreen),
                "`{chord}` in {context:?} must toggle full screen, got {}",
                action.name()
            );
        }
    }

    for context in [ContextId::ConfirmModal, ContextId::CommandPalette] {
        let root = root_key_context(WORKSPACE_KEY_CONTEXT, context, &[]);
        assert!(
            top_action(&keymap, chord, std::slice::from_ref(&root)).is_none(),
            "`{chord}` must not fire while {context:?} owns the keyboard"
        );
    }
}

/// The interface size chords work wherever the workspace keeps the global
/// chords, including the schema diagram, which swallows every key it does
/// not bind, and stop at dialogs.
#[test]
fn interface_size_chords_reach_every_workspace_context() {
    let keymap = native_keymap();

    #[cfg(target_os = "macos")]
    let chords = [
        ("cmd-=", Command::IncreaseInterfaceSize),
        ("cmd-shift-=", Command::IncreaseInterfaceSize),
        ("cmd-+", Command::IncreaseInterfaceSize),
        ("cmd--", Command::DecreaseInterfaceSize),
        ("cmd-0", Command::ResetInterfaceSize),
    ];
    #[cfg(not(target_os = "macos"))]
    let chords = [
        ("ctrl-=", Command::IncreaseInterfaceSize),
        ("ctrl-shift-=", Command::IncreaseInterfaceSize),
        ("ctrl-+", Command::IncreaseInterfaceSize),
        ("ctrl--", Command::DecreaseInterfaceSize),
        ("ctrl-0", Command::ResetInterfaceSize),
    ];

    let stacks = [
        element_stack(
            root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Editor, &[]),
            &["CodeEditor", "Input"],
        ),
        element_stack(
            root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::TextInput, &[]),
            &["Input"],
        ),
        vec![root_key_context(
            WORKSPACE_KEY_CONTEXT,
            ContextId::Sidebar,
            &[],
        )],
        vec![root_key_context(
            WORKSPACE_KEY_CONTEXT,
            ContextId::Results,
            &[],
        )],
        vec![root_key_context(
            WORKSPACE_KEY_CONTEXT,
            ContextId::SchemaViz,
            &[],
        )],
    ];

    for (chord, command) in chords {
        for stack in &stacks {
            let action = top_action(&keymap, chord, stack)
                .unwrap_or_else(|| panic!("`{chord}` must be bound in {stack:?}"));
            assert!(
                runs_command(action.as_ref(), command),
                "`{chord}` in {stack:?} must run {command:?}, got {}",
                action.name()
            );
        }

        for context in [ContextId::ConfirmModal, ContextId::CommandPalette] {
            let root = root_key_context(WORKSPACE_KEY_CONTEXT, context, &[]);
            assert!(
                top_action(&keymap, chord, std::slice::from_ref(&root)).is_none(),
                "`{chord}` must not fire while {context:?} owns the keyboard"
            );
        }
    }
}

#[test]
fn modal_keys_run_the_modal_actions() {
    let stack = element_stack(
        root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Editor, &[]),
        &["Modal"],
    );

    assert_element_bindings(
        &stack,
        vec![
            ("escape", Box::new(component_actions::Cancel)),
            ("enter", Box::new(component_actions::Execute)),
            ("down", Box::new(component_actions::ScrollDown)),
            ("pagedown", Box::new(component_actions::ScrollPageDown)),
            ("end", Box::new(component_actions::ScrollToBottom)),
        ],
        "modal",
    );
}

#[test]
fn modal_editors_cancel_and_save() {
    #[cfg(target_os = "macos")]
    let save = "cmd-s";
    #[cfg(not(target_os = "macos"))]
    let save = "ctrl-s";

    for editor in ["Modal CellEditorModal", "Modal DocumentPreviewModal"] {
        let stack = element_stack(
            root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Results, &[]),
            &[editor],
        );

        assert_element_bindings(
            &stack,
            vec![
                ("escape", Box::new(component_actions::Cancel)),
                (save, Box::new(component_actions::SaveEdit)),
            ],
            editor,
        );
    }
}

/// The SQL preview and the dialogs that share its context: Escape, Enter,
/// j / k and the paging keys run the modal actions, and the primary modifier
/// + C copies the preview. The letter keys stay with a focused text field.
#[test]
fn sql_preview_modal_keys_run_the_modal_actions() {
    #[cfg(target_os = "macos")]
    let copy = "cmd-c";
    #[cfg(not(target_os = "macos"))]
    let copy = "ctrl-c";

    let root = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::SqlPreviewModal, &[]);
    let stack = element_stack(root.clone(), &["Modal SqlPreviewModal"]);

    assert_element_bindings(
        &stack,
        vec![
            ("escape", Box::new(component_actions::Cancel)),
            ("enter", Box::new(component_actions::Execute)),
            ("j", Box::new(component_actions::ScrollDown)),
            ("down", Box::new(component_actions::ScrollDown)),
            ("k", Box::new(component_actions::ScrollUp)),
            ("up", Box::new(component_actions::ScrollUp)),
            ("pagedown", Box::new(component_actions::ScrollPageDown)),
            ("pageup", Box::new(component_actions::ScrollPageUp)),
            (copy, Box::new(crate::sql_preview_modal::CopyPreview)),
        ],
        "SQL preview",
    );

    let keymap = native_keymap();
    let text_field = element_stack(root, &["Modal SqlPreviewModal", "Input"]);
    for keys in ["j", "k"] {
        assert!(
            top_action(&keymap, keys, &text_field).is_none(),
            "`{keys}` must stay with a text field inside the SQL preview"
        );
    }
}

#[test]
fn command_palette_navigates_with_arrows_and_ctrl_j_k() {
    let keymap = native_keymap();
    let stack = element_stack(
        root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::CommandPalette, &[]),
        &["CommandPalette", "Input"],
    );

    for (keys, command) in [
        ("down", Command::SelectNext),
        ("ctrl-j", Command::SelectNext),
        ("up", Command::SelectPrev),
        ("ctrl-k", Command::SelectPrev),
    ] {
        let action = top_action(&keymap, keys, &stack).expect("bound");
        assert!(
            runs_command(action.as_ref(), command)
                || (keys.starts_with("ctrl") && action.name().contains("Move")),
            "`{keys}` must navigate the palette, got {}",
            action.name()
        );
    }
}

// ============================================================================
// Predicates, sequences and overlap
// ============================================================================

#[test]
fn root_key_context_adds_global_only_to_inheriting_contexts() {
    let editor = root_key_context(
        WORKSPACE_KEY_CONTEXT,
        ContextId::Editor,
        &[(VIM_MODE_KEY.into(), "normal".into())],
    );
    assert!(editor.contains("Workspace"));
    assert!(editor.contains("Editor"));
    assert!(editor.contains("Global"));
    assert_eq!(
        editor.get(VIM_MODE_KEY).map(|value| value.as_ref()),
        Some("normal")
    );

    let palette = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::CommandPalette, &[]);
    assert!(!palette.contains("Global"));
    assert!(!palette.contains(ContextId::GLOBAL_CHORDS_IDENTIFIER));

    let text = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::TextInput, &[]);
    assert!(!text.contains("Global"));
    assert!(text.contains(ContextId::GLOBAL_CHORDS_IDENTIFIER));
}

#[test]
fn predicates_validate_and_flag_unknown_names() {
    assert_eq!(
        validate_predicate("Editor && vim_mode == normal"),
        Ok(vec![])
    );
    assert_eq!(validate_predicate("Workspace > Input"), Ok(vec![]));
    assert_eq!(
        validate_predicate("Editr || Results"),
        Ok(vec!["Editr".to_string()])
    );
    assert!(validate_predicate("Editor &&").is_err());
    assert!(validate_predicate("   ").is_err());
}

#[test]
fn every_default_predicate_is_valid_and_known() {
    for context in ContextId::all_variants() {
        assert_eq!(
            validate_predicate(context.default_predicate()),
            Ok(vec![]),
            "{context:?}"
        );
    }
}

#[test]
fn gpui_overlap_follows_the_context_tree_and_vim_modes() {
    let overlap = GpuiPredicateOverlap::new();

    assert!(overlap.overlaps(
        ContextId::Global.default_predicate(),
        ContextId::Editor.default_predicate()
    ));
    assert!(!overlap.overlaps(
        ContextId::Sidebar.default_predicate(),
        ContextId::Editor.default_predicate()
    ));
    assert!(!overlap.overlaps(
        ContextId::Global.default_predicate(),
        ContextId::CommandPalette.default_predicate()
    ));
    assert!(overlap.overlaps("Editor && vim_mode == normal", "Editor"));
    assert!(!overlap.overlaps(
        "Editor && vim_mode == normal",
        "Editor && vim_mode == insert"
    ));
    assert!(overlap.overlaps(
        ContextId::DataTable.default_predicate(),
        ContextId::Results.default_predicate()
    ));
}

#[test]
fn printable_keys_in_text_contexts_are_flagged() {
    let j = KeySequence::parse("j").expect("valid");
    let ctrl_j = KeySequence::parse("ctrl+j").expect("valid");

    assert!(binds_typed_text(&j, ContextId::Editor.default_predicate()));
    assert!(binds_typed_text(&j, "Input"));
    assert!(!binds_typed_text(&j, "Editor && vim_mode == normal"));
    assert!(!binds_typed_text(&ctrl_j, "Editor"));
    assert!(!binds_typed_text(
        &j,
        ContextId::Sidebar.default_predicate()
    ));
}

#[test]
fn key_sequences_format_for_gpui_and_labels() {
    let keys = KeySequence::parse("ctrl+k ctrl+s").expect("valid");

    assert_eq!(gpui_keystrokes(&keys), "ctrl-k ctrl-s");
    assert_eq!(key_sequence_label(&keys), "Ctrl K  Ctrl S");
    assert_eq!(
        gpui_keystrokes(&KeySequence::from(KeyChord {
            key: "p".to_string(),
            modifiers: Modifiers {
                platform: true,
                alt: true,
                ..Modifiers::none()
            },
        })),
        "cmd-alt-p"
    );
}

/// A user binding with a Vim-mode predicate and a key sequence becomes a
/// native binding that waits for its second key and fires only in that mode.
#[test]
fn user_sequences_with_predicates_become_native_bindings() {
    let slot = BindingSlot::new(
        ContextId::Global,
        Command::RunQuery,
        KeyChord::new("enter", Modifiers::primary()),
    );
    let mut overrides = KeymapOverrides::new();
    overrides.set(
        slot.clone(),
        Some(KeySequence::parse("space r").expect("valid")),
    );
    overrides.set_predicate(slot, Some("Editor && vim_mode == normal".to_string()));

    let binding = overrides
        .effective_bindings(default_keymap())
        .into_iter()
        .find(|binding| binding.slot.command == Command::RunQuery && binding.is_user)
        .expect("the user binding");
    let native = with_app(|cx| native_binding(&binding, cx)).expect("valid binding");

    let mut keymap = gpui::Keymap::default();
    keymap.add_bindings([native]);

    let normal = root_key_context(
        WORKSPACE_KEY_CONTEXT,
        ContextId::Editor,
        &[(VIM_MODE_KEY.into(), "normal".into())],
    );
    let insert = root_key_context(
        WORKSPACE_KEY_CONTEXT,
        ContextId::Editor,
        &[(VIM_MODE_KEY.into(), "insert".into())],
    );

    let (_, pending) =
        keymap.bindings_for_input(&parse_keys("space"), std::slice::from_ref(&normal));
    assert!(pending, "`space` waits for `r` in Normal mode");

    let action = top_action(&keymap, "space r", std::slice::from_ref(&normal)).expect("bound");
    assert!(runs_command(action.as_ref(), Command::RunQuery));

    assert!(top_action(&keymap, "space r", &[insert]).is_none());
}

// ============================================================================
// Live key presses
// ============================================================================

/// Key presses reach the tree through the generated bindings, `d d`
/// included.
#[gpui::test]
fn document_tree_key_presses_run_the_tree_actions(cx: &mut gpui::TestAppContext) {
    use dbflux_components::components::document_tree::{
        DocumentTree, DocumentTreeEvent, DocumentTreeState, NodeId,
    };
    use dbflux_core::Value;
    use gpui::{AppContext as _, VisualTestContext};
    use std::cell::RefCell;

    cx.update(gpui_component::init);
    cx.update(dbflux_components::theme::init);
    cx.update(init_keymap);

    let state = cx.update(|cx| {
        cx.new(|cx| {
            let mut state = DocumentTreeState::new(cx);
            state.load_from_values(
                vec![
                    ("first".to_string(), Value::Int(1)),
                    ("second".to_string(), Value::Int(2)),
                    ("third".to_string(), Value::Int(3)),
                ],
                cx,
            );
            state
        })
    });
    let (_tree, window) = cx.add_window_view({
        let state = state.clone();
        move |_, cx| DocumentTree::new("test-document-tree", state, cx)
    });

    let events: Rc<RefCell<Vec<DocumentTreeEvent>>> = Rc::default();
    window.update(|window, cx| {
        let events = events.clone();
        cx.subscribe(&state, move |_, event: &DocumentTreeEvent, _| {
            events.borrow_mut().push(event.clone());
        })
        .detach();
        state.update(cx, |state, cx| state.focus(window, cx));
    });
    window.run_until_parked();

    let cursor =
        |window: &mut VisualTestContext| window.update(|_, cx| state.read(cx).cursor().cloned());

    window.simulate_keystrokes("j");
    assert_eq!(cursor(window), Some(NodeId::root(1)), "j moves down");

    window.simulate_keystrokes("shift-g");
    assert_eq!(cursor(window), Some(NodeId::root(2)), "Shift+G moves last");

    window.simulate_keystrokes("g");
    assert_eq!(cursor(window), Some(NodeId::root(0)), "g moves first");

    window.simulate_keystrokes("down");
    assert_eq!(cursor(window), Some(NodeId::root(1)), "Down moves down");

    window.simulate_keystrokes("d d");
    assert!(
        events.borrow().iter().any(|event| matches!(
            event,
            DocumentTreeEvent::DeleteRequested(id) if *id == NodeId::root(1)
        )),
        "`d d` must request deleting the document under the cursor",
    );

    window.simulate_keystrokes("e");
    assert!(
        events.borrow().iter().any(|event| matches!(
            event,
            DocumentTreeEvent::DocumentPreviewRequested { doc_index: 1, .. }
        )),
        "`e` must request the document preview",
    );

    window.simulate_keystrokes("/");
    window.run_until_parked();
    assert!(
        window.update(|_, cx| state.read(cx).is_search_visible()),
        "`/` must open the search bar",
    );
}

/// The search field types the letters the tree binds, Enter hands the
/// keyboard back to the tree with the matches kept, and Escape closes the
/// search from the field.
#[gpui::test]
fn document_tree_search_field_types_the_tree_letters(cx: &mut gpui::TestAppContext) {
    use dbflux_components::components::document_tree::{DocumentTree, DocumentTreeState, NodeId};
    use dbflux_core::Value;
    use gpui::{AppContext as _, VisualTestContext};

    cx.update(gpui_component::init);
    cx.update(dbflux_components::theme::init);
    cx.update(init_keymap);

    let state = cx.update(|cx| {
        cx.new(|cx| {
            let mut state = DocumentTreeState::new(cx);
            state.load_from_values(
                vec![
                    ("jgt".to_string(), Value::Int(1)),
                    ("other".to_string(), Value::Int(2)),
                    ("third".to_string(), Value::Int(3)),
                ],
                cx,
            );
            state
        })
    });
    let (_tree, window) = cx.add_window_view({
        let state = state.clone();
        move |_, cx| DocumentTree::new("test-document-tree-search", state, cx)
    });

    window.update(|window, cx| state.update(cx, |state, cx| state.focus(window, cx)));
    window.run_until_parked();

    let cursor =
        |window: &mut VisualTestContext| window.update(|_, cx| state.read(cx).cursor().cloned());
    let query = |window: &mut VisualTestContext| {
        window.update(|_, cx| state.read(cx).search_query().map(str::to_string))
    };

    window.simulate_keystrokes("/");
    window.run_until_parked();

    window.simulate_keystrokes("j g t");
    window.run_until_parked();
    assert_eq!(
        query(window).as_deref(),
        Some("jgt"),
        "letters type in the search"
    );
    assert_eq!(
        cursor(window),
        Some(NodeId::root(0)),
        "typing leaves the cursor on the match"
    );

    window.simulate_keystrokes("enter");
    window.run_until_parked();
    assert!(
        window.update(|_, cx| state.read(cx).is_search_visible()),
        "Enter keeps the search open",
    );

    window.simulate_keystrokes("j");
    window.run_until_parked();
    assert_eq!(
        cursor(window),
        Some(NodeId::root(1)),
        "after Enter, j moves the tree cursor"
    );
    assert_eq!(query(window).as_deref(), Some("jgt"), "the query is kept");

    window.simulate_keystrokes("n");
    window.run_until_parked();
    assert_eq!(
        cursor(window),
        Some(NodeId::root(0)),
        "n jumps to the match"
    );

    window.simulate_keystrokes("/");
    window.run_until_parked();
    window.simulate_keystrokes("escape");
    window.run_until_parked();
    assert!(
        !window.update(|_, cx| state.read(cx).is_search_visible()),
        "Escape in the search field closes the search",
    );
}

/// A rebinding reaches the effective keymap and the generated native
/// bindings at once, a key sequence works, and resetting it restores the
/// default key. It changes the process-wide overrides, so it holds the
/// keymap state guard and restores the defaults at the end.
#[gpui::test]
fn overrides_rebind_native_document_tree_keys_live(cx: &mut gpui::TestAppContext) {
    let _keymap_state = keymap_state_test_guard();
    use dbflux_components::components::document_tree::{
        DocumentTree, DocumentTreeEvent, DocumentTreeState,
    };
    use dbflux_core::Value;
    use gpui::AppContext as _;
    use std::cell::RefCell;

    cx.update(gpui_component::init);
    cx.update(dbflux_components::theme::init);
    cx.update(init_keymap);

    let state = cx.update(|cx| {
        cx.new(|cx| {
            let mut state = DocumentTreeState::new(cx);
            state.load_from_values(vec![("first".to_string(), Value::Int(1))], cx);
            state
        })
    });
    let (_tree, window) = cx.add_window_view({
        let state = state.clone();
        move |_, cx| DocumentTree::new("test-document-tree-overrides", state, cx)
    });

    let cycles = Rc::new(RefCell::new(0usize));
    window.update(|window, cx| {
        let cycles = cycles.clone();
        cx.subscribe(&state, move |_, event: &DocumentTreeEvent, _| {
            if matches!(event, DocumentTreeEvent::CycleDataViewRequested) {
                *cycles.borrow_mut() += 1;
            }
        })
        .detach();
        state.update(cx, |state, cx| state.focus(window, cx));
    });
    window.run_until_parked();

    // The tree's letters stay out of its text fields, so the slot carries
    // that predicate rather than the context's own.
    let slot = BindingSlot::new(
        ContextId::DocumentTree,
        Command::CycleDocumentView,
        KeyChord::new("t", Modifiers::none()),
    )
    .with_predicate("DocumentTree && !Input");
    let rebound = KeyChord::new("t", Modifiers::alt());

    let mut overrides = KeymapOverrides::new();
    overrides.set(slot.clone(), Some(KeySequence::from(rebound.clone())));
    window.update(|_, cx| apply_keymap_overrides(overrides.clone(), cx));

    assert_eq!(keymap_overrides(), overrides);
    assert_eq!(
        effective_keymap().resolve(ContextId::DocumentTree, &rebound),
        Some(Command::CycleDocumentView)
    );
    assert_eq!(
        default_keymap().resolve(ContextId::DocumentTree, &rebound),
        None,
        "the defaults stay untouched"
    );

    window.simulate_keystrokes("t");
    assert_eq!(*cycles.borrow(), 0, "the old key no longer cycles the view");

    window.simulate_keystrokes("alt-t");
    assert_eq!(*cycles.borrow(), 1, "the new key cycles the view");

    overrides.set(
        slot.clone(),
        Some(KeySequence::parse("ctrl+k t").expect("valid")),
    );
    window.update(|_, cx| apply_keymap_overrides(overrides.clone(), cx));

    window.simulate_keystrokes("ctrl-k t");
    assert_eq!(*cycles.borrow(), 2, "a key sequence cycles the view");

    overrides.reset(&slot);
    window.update(|_, cx| apply_keymap_overrides(overrides, cx));

    window.simulate_keystrokes("t");
    assert_eq!(*cycles.borrow(), 3, "the reset restores the default key");
}

/// A dropdown or multi-select focused from the keyboard carries the
/// `Dropdown` key context itself, so its keys win over the pane around it
/// (here the code editor's context bar, which binds the same letters) and
/// reach the control as keymap commands.
#[test]
fn a_focused_dropdown_takes_its_keys_before_the_pane() {
    let keymap = native_keymap();
    let stack = element_stack(
        root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::ContextBar, &[]),
        &["Dropdown"],
    );

    for (keys, command) in [
        ("j", Command::SelectNext),
        ("down", Command::SelectNext),
        ("k", Command::SelectPrev),
        ("up", Command::SelectPrev),
        ("enter", Command::Execute),
        ("space", Command::ExpandCollapse),
        ("escape", Command::Cancel),
    ] {
        let action = top_action(&keymap, keys, &stack).expect("bound");
        assert!(
            runs_command(action.as_ref(), command),
            "`{keys}` in a focused dropdown must run {command:?}"
        );
    }
}

/// `m` opens the pane-actions menu in the code editor's chrome (its context
/// bar), while the data table keeps `m` for its own context menu, which is
/// that pane's actions menu. The text area keeps `m` for typing.
#[test]
fn m_opens_the_pane_actions_in_the_editor_chrome_and_the_grid_menu_in_results() {
    let keymap = native_keymap();

    let context_bar = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::ContextBar, &[]);
    for keys in ["m", "shift-f10"] {
        let action = top_action(&keymap, keys, std::slice::from_ref(&context_bar)).expect("bound");
        assert!(
            runs_command(action.as_ref(), Command::OpenPaneActions),
            "{keys}"
        );
    }

    let results = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Results, &[]);
    let action = top_action(&keymap, "m", std::slice::from_ref(&results)).expect("bound");
    assert!(runs_command(action.as_ref(), Command::OpenContextMenu));

    let typing = element_stack(
        root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Editor, &[]),
        &[CODE_EDITOR_KEY_CONTEXT, "Input"],
    );
    assert!(top_action(&keymap, "m", &typing).is_none());
}

/// Shift+F10 opens the pane-actions menu from the code editor's text, in
/// every Vim mode and without Vim, so the toolbar menu does not require
/// leaving the editor. It types nothing, so it takes no text away.
#[test]
fn shift_f10_opens_the_pane_actions_from_the_code_editor_text() {
    let keymap = native_keymap();

    let mut roots = vec![root_key_context(
        WORKSPACE_KEY_CONTEXT,
        ContextId::Editor,
        &[],
    )];
    for mode in [
        "normal",
        "insert",
        "replace",
        "visual",
        "visual_line",
        "visual_block",
    ] {
        roots.push(root_key_context(
            WORKSPACE_KEY_CONTEXT,
            ContextId::Editor,
            &[(VIM_MODE_KEY.into(), mode.into())],
        ));
    }

    for root in roots {
        let typing = element_stack(root.clone(), &[CODE_EDITOR_KEY_CONTEXT, "Input"]);
        let action = top_action(&keymap, "shift-f10", &typing).expect("bound");
        assert!(
            runs_command(action.as_ref(), Command::OpenPaneActions),
            "{root:?}"
        );
    }
}

/// A query's result tabs are switched and closed from the results area, on
/// the grid itself too: `Alt+l` / `Alt+h` move to the next / previous tab and
/// `Alt+w` closes the one shown.
#[test]
fn alt_keys_switch_and_close_result_tabs_from_the_results() {
    let keymap = native_keymap();
    let results = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Results, &[]);
    let grid = element_stack(results.clone(), &[data_table::CONTEXT]);

    for stack in [vec![results], grid] {
        for (keys, command) in [
            ("alt-l", Command::NextResultTab),
            ("alt-h", Command::PrevResultTab),
            ("alt-w", Command::CloseResultTab),
        ] {
            let action = top_action(&keymap, keys, &stack).expect("bound");
            assert!(
                runs_command(action.as_ref(), command),
                "`{keys}` must run {command:?} in {stack:?}"
            );
        }
    }
}

/// `/` focuses the query history's search from its list, but stays a typed
/// character in the history's own fields (search, rename, save name), which
/// sit inside the history element.
#[test]
fn slash_in_the_query_history_fields_is_typed_text() {
    let keymap = native_keymap();
    let root = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::HistoryModal, &[]);
    let list = element_stack(root, &["HistoryModal"]);

    let action = top_action(&keymap, "/", &list).expect("bound");
    assert!(runs_command(action.as_ref(), Command::FocusSearch));

    let mut field = list.clone();
    field.push(KeyContext::parse("Input").expect("valid key context"));
    assert!(top_action(&keymap, "/", &field).is_none());
}

/// Alt+L and Alt+H show the next and previous tab of the query history
/// (Recent, Saved) from its list. In its search, rename and save fields they
/// do too, except on macOS, where Option+letter types a character.
#[test]
fn alt_keys_switch_the_query_history_tabs() {
    let keymap = native_keymap();
    let root = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::HistoryModal, &[]);
    let list = element_stack(root, &["HistoryModal"]);
    let mut field = list.clone();
    field.push(KeyContext::parse("Input").expect("valid key context"));

    for (keys, command) in [
        ("alt-l", Command::NextPanelTab),
        ("alt-h", Command::PrevPanelTab),
    ] {
        let action = top_action(&keymap, keys, &list).expect("bound");
        assert!(
            runs_command(action.as_ref(), command),
            "`{keys}` must run {command:?} in the history list"
        );

        let in_field = top_action(&keymap, keys, &field);
        if cfg!(target_os = "macos") {
            assert!(in_field.is_none(), "`{keys}` types a character on macOS");
        } else {
            let action = in_field.expect("bound in the history fields");
            assert!(runs_command(action.as_ref(), command));
        }
    }
}

/// Inside either query builder rail the in-pane keys move the cursor and act
/// on its row, while a text field or a dropdown inside the rail keeps its
/// letters; Escape, Ctrl+H, the run and save chords and the mode keys still
/// reach the rail from a text field.
#[test]
fn builder_rail_keys_drive_the_rail_and_leave_its_fields_their_letters() {
    let keymap = native_keymap();

    for context in [ContextId::QueryBuilder, ContextId::DocumentBuilder] {
        let root = root_key_context(WORKSPACE_KEY_CONTEXT, context, &[]);
        let rail = element_stack(root.clone(), &[]);
        let field = element_stack(root.clone(), &["Input"]);
        let dropdown = element_stack(root, &["Dropdown"]);

        for (keys, command) in [
            ("j", Command::SelectNext),
            ("k", Command::SelectPrev),
            ("g", Command::SelectFirst),
            ("shift-g", Command::SelectLast),
            ("h", Command::ColumnLeft),
            ("l", Command::ColumnRight),
            ("enter", Command::Execute),
            ("i", Command::Execute),
            ("space", Command::ExpandCollapse),
            ("a", Command::AddItem),
            ("shift-a", Command::AddGroup),
            ("x", Command::Delete),
            ("d", Command::Delete),
            ("shift-k", Command::MoveSelectedUp),
            ("shift-j", Command::MoveSelectedDown),
            ("m", Command::OpenPaneActions),
            ("shift-f10", Command::OpenPaneActions),
            ("alt-l", Command::NextPanelTab),
            ("alt-h", Command::PrevPanelTab),
            ("escape", Command::Cancel),
            ("ctrl-h", Command::FocusLeft),
        ] {
            let action = top_action(&keymap, keys, &rail)
                .unwrap_or_else(|| panic!("`{keys}` bound in {context:?}"));
            assert!(
                runs_command(action.as_ref(), command),
                "`{keys}` must run {command:?} in {context:?}"
            );
        }

        for keys in ["j", "a", "x", "l", "i", "m", "space"] {
            let in_field = top_action(&keymap, keys, &field);
            assert!(
                in_field
                    .as_ref()
                    .is_none_or(|action| !action.as_any().is::<RunCommand>()),
                "`{keys}` is typed text in a {context:?} field"
            );
            let in_dropdown = top_action(&keymap, keys, &dropdown);
            assert!(
                in_dropdown.as_ref().is_none_or(|action| {
                    !runs_command(action.as_ref(), Command::AddItem)
                        && !runs_command(action.as_ref(), Command::Delete)
                        && !runs_command(action.as_ref(), Command::ColumnRight)
                        && !runs_command(action.as_ref(), Command::OpenPaneActions)
                }),
                "`{keys}` does not act on the rail row from a focused dropdown"
            );
        }
    }
}

/// The schema designer's table inspector: J / K move between rows, Tab
/// between cells, Enter edits, Space toggles, A / C add a column or a
/// constraint, D or Delete drops the row and U reverts it. A text field or a
/// dropdown inside the inspector keeps its letters; Escape still reaches the
/// inspector from a field to end the edit.
#[test]
fn schema_inspector_keys_drive_its_rows_and_leave_its_fields_their_letters() {
    let keymap = native_keymap();
    let root = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::SchemaInspector, &[]);
    let rail = element_stack(root.clone(), &[]);
    let field = element_stack(root.clone(), &["Input"]);
    let dropdown = element_stack(root, &["Dropdown"]);

    for (keys, command) in [
        ("j", Command::SelectNext),
        ("down", Command::SelectNext),
        ("k", Command::SelectPrev),
        ("up", Command::SelectPrev),
        ("tab", Command::ColumnRight),
        ("shift-tab", Command::ColumnLeft),
        ("enter", Command::Execute),
        ("space", Command::ExpandCollapse),
        ("a", Command::SchemaAddColumn),
        ("c", Command::SchemaAddConstraint),
        ("r", Command::SchemaRenameTable),
        ("d", Command::Delete),
        ("delete", Command::Delete),
        ("u", Command::SchemaRevertRow),
        ("escape", Command::Cancel),
        ("ctrl-h", Command::FocusLeft),
        ("ctrl-enter", Command::SchemaReviewChanges),
    ] {
        let action = top_action(&keymap, keys, &rail)
            .unwrap_or_else(|| panic!("`{keys}` bound in the schema inspector"));
        assert!(
            runs_command(action.as_ref(), command),
            "`{keys}` must run {command:?} in the schema inspector"
        );
    }

    for keys in ["j", "a", "c", "r", "d", "u", "space"] {
        let in_field = top_action(&keymap, keys, &field);
        assert!(
            in_field
                .as_ref()
                .is_none_or(|action| !action.as_any().is::<RunCommand>()),
            "`{keys}` is typed text in a schema inspector field"
        );
        let in_dropdown = top_action(&keymap, keys, &dropdown);
        assert!(
            in_dropdown.as_ref().is_none_or(|action| {
                !runs_command(action.as_ref(), Command::SchemaAddColumn)
                    && !runs_command(action.as_ref(), Command::SchemaAddConstraint)
                    && !runs_command(action.as_ref(), Command::SchemaRevertRow)
                    && !runs_command(action.as_ref(), Command::Delete)
                    && !runs_command(action.as_ref(), Command::ColumnRight)
            }),
            "`{keys}` does not act on the inspector row from a focused dropdown"
        );
    }
}

/// A chart document moves its highlighted point with H and L, the series
/// with J and K, switches the chart kind with Alt+H / Alt+L and the time
/// range with [ and ], and lists its toolbar on M. A focused dropdown in the
/// chart (refresh interval, custom range) keeps those letters.
#[test]
fn chart_keys_move_the_point_and_reach_the_toolbar() {
    let keymap = native_keymap();
    let root = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Chart, &[]);
    let chart = element_stack(root.clone(), &[]);
    let dropdown = element_stack(root, &["Dropdown"]);

    for (keys, command) in [
        ("h", Command::ColumnLeft),
        ("left", Command::ColumnLeft),
        ("l", Command::ColumnRight),
        ("right", Command::ColumnRight),
        ("j", Command::SelectNext),
        ("k", Command::SelectPrev),
        ("g", Command::SelectFirst),
        ("shift-g", Command::SelectLast),
        ("enter", Command::Execute),
        ("space", Command::ExpandCollapse),
        ("alt-l", Command::NextPanelTab),
        ("alt-h", Command::PrevPanelTab),
        ("]", Command::NextTimeRange),
        ("[", Command::PrevTimeRange),
        ("f5", Command::RefreshSchema),
        ("m", Command::OpenPaneActions),
        ("shift-f10", Command::OpenPaneActions),
        ("escape", Command::Cancel),
        ("ctrl-h", Command::FocusLeft),
        ("ctrl-l", Command::FocusRight),
    ] {
        let action = top_action(&keymap, keys, &chart)
            .unwrap_or_else(|| panic!("`{keys}` bound in the chart"));
        assert!(
            runs_command(action.as_ref(), command),
            "`{keys}` must run {command:?} in the chart"
        );
    }

    for keys in ["h", "l", "m", "]"] {
        let in_dropdown = top_action(&keymap, keys, &dropdown);
        assert!(
            in_dropdown.as_ref().is_none_or(|action| {
                !runs_command(action.as_ref(), Command::ColumnLeft)
                    && !runs_command(action.as_ref(), Command::ColumnRight)
                    && !runs_command(action.as_ref(), Command::OpenPaneActions)
                    && !runs_command(action.as_ref(), Command::NextTimeRange)
            }),
            "`{keys}` stays with a focused dropdown in the chart"
        );
    }
}

/// A dashboard selects panels with hjkl and the arrows, acts on the selected
/// one (open, configure, rename, remove, fold), moves it with Shift and
/// resizes it with Alt+Shift, and switches between View and Edit with
/// Alt+H / Alt+L.
#[test]
fn dashboard_keys_select_and_act_on_panels() {
    let keymap = native_keymap();
    let root = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Dashboard, &[]);
    let grid = element_stack(root.clone(), &[]);
    let field = element_stack(root, &["Input"]);

    for (keys, command) in [
        ("h", Command::ColumnLeft),
        ("left", Command::ColumnLeft),
        ("l", Command::ColumnRight),
        ("right", Command::ColumnRight),
        ("j", Command::SelectNext),
        ("down", Command::SelectNext),
        ("k", Command::SelectPrev),
        ("up", Command::SelectPrev),
        ("g", Command::SelectFirst),
        ("shift-g", Command::SelectLast),
        ("enter", Command::Execute),
        ("i", Command::Execute),
        ("c", Command::ConfigurePanel),
        ("r", Command::Rename),
        ("f2", Command::Rename),
        ("x", Command::Delete),
        ("delete", Command::Delete),
        ("a", Command::AddItem),
        ("space", Command::ExpandCollapse),
        ("shift-h", Command::MovePanelLeft),
        ("shift-l", Command::MovePanelRight),
        ("shift-k", Command::MovePanelUp),
        ("shift-j", Command::MovePanelDown),
        ("alt-shift-h", Command::ResizePanelNarrower),
        ("alt-shift-l", Command::ResizePanelWider),
        ("alt-shift-k", Command::ResizePanelShorter),
        ("alt-shift-j", Command::ResizePanelTaller),
        ("alt-l", Command::NextPanelTab),
        ("alt-h", Command::PrevPanelTab),
        ("]", Command::NextTimeRange),
        ("[", Command::PrevTimeRange),
        ("f5", Command::RefreshSchema),
        ("m", Command::OpenPaneActions),
        ("shift-f10", Command::OpenPaneActions),
        ("escape", Command::Cancel),
        ("ctrl-h", Command::FocusLeft),
    ] {
        let action = top_action(&keymap, keys, &grid)
            .unwrap_or_else(|| panic!("`{keys}` bound in the dashboard"));
        assert!(
            runs_command(action.as_ref(), command),
            "`{keys}` must run {command:?} in the dashboard"
        );
    }

    for keys in ["h", "x", "r", "a", "c"] {
        let in_field = top_action(&keymap, keys, &field);
        assert!(
            in_field
                .as_ref()
                .is_none_or(|action| !action.as_any().is::<RunCommand>()),
            "`{keys}` is typed text in a dashboard title field"
        );
    }
}

/// The MCP approvals keys run as commands in the view and leave the reason
/// field its letters, while Escape brings the keyboard back from the field.
#[test]
fn mcp_approvals_keys_move_and_decide() {
    let keymap = native_keymap();
    let root = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::McpApprovals, &[]);
    let list = element_stack(root.clone(), &[]);
    let field = element_stack(root, &["Input"]);

    #[cfg_attr(not(feature = "mcp"), allow(unused_mut))]
    let mut expected = vec![
        ("j", Command::SelectNext),
        ("down", Command::SelectNext),
        ("k", Command::SelectPrev),
        ("up", Command::SelectPrev),
        ("g", Command::SelectFirst),
        ("shift-g", Command::SelectLast),
        ("enter", Command::Execute),
        ("i", Command::Execute),
        ("escape", Command::Cancel),
        ("f5", Command::RefreshSchema),
        ("m", Command::OpenPaneActions),
        ("shift-f10", Command::OpenPaneActions),
        ("ctrl-h", Command::FocusLeft),
    ];
    #[cfg(feature = "mcp")]
    expected.extend([
        ("a", Command::ApproveExecution),
        ("r", Command::RejectExecution),
    ]);

    for (keys, command) in expected {
        let action = top_action(&keymap, keys, &list)
            .unwrap_or_else(|| panic!("`{keys}` bound in the approvals"));
        assert!(
            runs_command(action.as_ref(), command),
            "`{keys}` must run {command:?} in the approvals"
        );
    }

    for keys in ["j", "k", "a", "r", "i", "g"] {
        let in_field = top_action(&keymap, keys, &field);
        assert!(
            in_field
                .as_ref()
                .is_none_or(|action| !action.as_any().is::<RunCommand>()),
            "`{keys}` is typed text in the reason field"
        );
    }

    for (keys, command) in [("escape", Command::Cancel), ("ctrl-h", Command::FocusLeft)] {
        let action = top_action(&keymap, keys, &field)
            .unwrap_or_else(|| panic!("`{keys}` bound in the reason field"));
        assert!(runs_command(action.as_ref(), command));
    }
}

/// A dashboard panel's Configure popover carries the Chart context on its
/// dialog, so the chart keys drive its axis pickers and chart type there,
/// while the dashboard's own panel keys and the pane focus chords do not
/// reach behind the dialog. Enter and Escape stay the dialog's own keys; the
/// popover hands them to an open picker first.
#[test]
fn the_configure_popover_takes_the_chart_keys() {
    let keymap = native_keymap();
    let root = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Dashboard, &[]);
    let popover = element_stack(root, &["Modal Chart"]);

    for (keys, command) in [
        ("h", Command::ColumnLeft),
        ("j", Command::SelectNext),
        ("alt-l", Command::NextPanelTab),
        ("space", Command::ExpandCollapse),
    ] {
        let action = top_action(&keymap, keys, &popover)
            .unwrap_or_else(|| panic!("`{keys}` bound in the popover"));
        assert!(
            runs_command(action.as_ref(), command),
            "`{keys}` must run {command:?} in the popover"
        );
    }

    for (keys, command) in [
        ("shift-j", Command::MovePanelDown),
        ("x", Command::Delete),
        ("ctrl-h", Command::FocusLeft),
    ] {
        let action = top_action(&keymap, keys, &popover);
        assert!(
            action
                .as_ref()
                .is_none_or(|action| !runs_command(action.as_ref(), command)),
            "`{keys}` does not reach behind the popover"
        );
    }
}

/// The Add Panel dialog carries its own context: Alt+H / Alt+L switch its
/// tabs from anywhere in it (the text fields too, except on macOS), and the
/// list letters work outside its text fields.
#[test]
fn add_panel_picker_keys_switch_tabs_and_move_the_lists() {
    let keymap = native_keymap();
    let root = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::TextInput, &[]);
    let list = element_stack(root.clone(), &["Modal AddPanelPicker"]);
    let field = element_stack(root, &["Modal AddPanelPicker", "Input"]);

    for (keys, command) in [
        ("j", Command::SelectNext),
        ("k", Command::SelectPrev),
        ("g", Command::SelectFirst),
        ("shift-g", Command::SelectLast),
        ("h", Command::ColumnLeft),
        ("l", Command::ColumnRight),
        ("space", Command::ExpandCollapse),
        ("/", Command::FocusSearch),
        ("alt-l", Command::NextPanelTab),
        ("alt-h", Command::PrevPanelTab),
    ] {
        let action = top_action(&keymap, keys, &list)
            .unwrap_or_else(|| panic!("`{keys}` bound in the Add Panel dialog"));
        assert!(
            runs_command(action.as_ref(), command),
            "`{keys}` must run {command:?} in the Add Panel dialog"
        );
    }

    for keys in ["j", "space", "/"] {
        let in_field = top_action(&keymap, keys, &field);
        assert!(
            in_field
                .as_ref()
                .is_none_or(|action| !action.as_any().is::<RunCommand>()),
            "`{keys}` is typed text in the dialog's fields"
        );
    }

    if !cfg!(target_os = "macos") {
        let action = top_action(&keymap, "alt-l", &field).expect("bound in the fields");
        assert!(runs_command(action.as_ref(), Command::NextPanelTab));
    }
}

/// The migrate wizard keys run as commands on every step: the lists and
/// fields move with j / k and h / l, Alt+L / Alt+H step the wizard, Ctrl+Enter
/// continues or starts the run, and a text field keeps its letters while the
/// step keys and Escape still reach the wizard from it.
#[test]
fn migrate_wizard_keys_step_the_wizard_and_drive_each_step() {
    let keymap = native_keymap();
    let root = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::MigrateWizard, &[]);
    let step = element_stack(root.clone(), &[]);
    let field = element_stack(root, &["Input"]);

    let expected = [
        ("j", Command::SelectNext),
        ("down", Command::SelectNext),
        ("k", Command::SelectPrev),
        ("up", Command::SelectPrev),
        ("h", Command::ColumnLeft),
        ("left", Command::ColumnLeft),
        ("l", Command::ColumnRight),
        ("right", Command::ColumnRight),
        ("enter", Command::Execute),
        ("i", Command::Execute),
        ("space", Command::ExpandCollapse),
        ("shift-k", Command::MoveSelectedUp),
        ("shift-j", Command::MoveSelectedDown),
        ("alt-l", Command::NextPanelTab),
        ("alt-h", Command::PrevPanelTab),
        ("escape", Command::Cancel),
        ("m", Command::OpenPaneActions),
        ("shift-f10", Command::OpenPaneActions),
    ];

    for (keys, command) in expected {
        let action = top_action(&keymap, keys, &step)
            .unwrap_or_else(|| panic!("`{keys}` bound in the migrate wizard"));
        assert!(
            runs_command(action.as_ref(), command),
            "`{keys}` must run {command:?} in the migrate wizard"
        );
    }

    let primary_enter = if cfg!(target_os = "macos") {
        "cmd-enter"
    } else {
        "ctrl-enter"
    };
    let action = top_action(&keymap, primary_enter, &step).expect("Ctrl+Enter bound");
    assert!(runs_command(action.as_ref(), Command::RunQuery));

    for keys in ["j", "k", "h", "l", "i", "m"] {
        let in_field = top_action(&keymap, keys, &field);
        assert!(
            in_field
                .as_ref()
                .is_none_or(|action| !action.as_any().is::<RunCommand>()),
            "`{keys}` stays text in a wizard field"
        );
    }

    let escape = top_action(&keymap, "escape", &field).expect("Escape bound in a field");
    assert!(
        runs_command(escape.as_ref(), Command::Cancel),
        "Escape brings the keyboard back from a wizard field"
    );
}

// ============================================================================
// Vim leader
// ============================================================================

fn leader_then(key: &str) -> KeySequence {
    KeySequence::new(vec![
        KeyChord::leader(),
        KeyChord::new(key, Modifiers::none()),
    ])
    .expect("two chords")
}

/// The key context stack of an editor's text while the leader is active:
/// the workspace root for the editor, the editor's container with the
/// `VimNormal` identifier, and the input.
fn leader_stack() -> Vec<KeyContext> {
    element_stack(
        root_key_context(
            WORKSPACE_KEY_CONTEXT,
            ContextId::Editor,
            &[(VIM_MODE_KEY.into(), "normal".into())],
        ),
        &[
            &format!(
                "{CODE_EDITOR_KEY_CONTEXT} {}",
                ContextId::VimNormal.as_gpui_context()
            ),
            "Input",
        ],
    )
}

/// Whether `action` is the leader action of `command`, which the Vim wrapper
/// runs so that the sequence's last key never reaches Vim.
fn runs_ahead_of_vim(action: &dyn Action, command: Command) -> bool {
    action
        .as_any()
        .downcast_ref::<dbflux_components::vim::LeaderCommand>()
        .is_some_and(|leader| leader.command.as_ref() == command.action_id())
}

/// With the default leader, Space waits for its second key where the
/// leader is active, each default sequence runs its command ahead of Vim, an
/// editor without the context does not see them, and a dialog's editor gets
/// the same leader action, which its Vim wrapper hands to the dialog.
#[test]
fn default_leader_sequences_run_their_commands_where_the_leader_is_active() {
    let _keymap_state = keymap_state_test_guard();
    let keymap = native_keymap();
    let stack = leader_stack();

    let (_, pending) = keymap.bindings_for_input(&parse_keys("space"), &stack);
    assert!(pending, "Space waits for the key after the leader");

    for (key, command) in [
        ("a", Command::OpenPaneActions),
        ("r", Command::RunQuery),
        ("e", Command::ExplainQuery),
        ("s", Command::SaveQuery),
        ("f", Command::FocusSearch),
        ("h", Command::PrevPanelTab),
        ("l", Command::NextPanelTab),
        ("p", Command::ToggleCommandPalette),
    ] {
        let action = top_action(&keymap, &format!("space {key}"), &stack)
            .unwrap_or_else(|| panic!("`space {key}` is bound"));
        assert!(
            runs_ahead_of_vim(action.as_ref(), command),
            "`space {key}` must run {command:?} ahead of Vim, got {}",
            action.name()
        );
    }

    let insert = element_stack(
        root_key_context(
            WORKSPACE_KEY_CONTEXT,
            ContextId::Editor,
            &[(VIM_MODE_KEY.into(), "insert".into())],
        ),
        &[CODE_EDITOR_KEY_CONTEXT, "Input"],
    );
    assert!(top_action(&keymap, "space a", &insert).is_none());

    let in_dialog = element_stack(
        root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Results, &[]),
        &[
            "Modal CellEditorModal",
            ContextId::VimNormal.as_gpui_context(),
            "Input",
        ],
    );
    let action = top_action(&keymap, "space s", &in_dialog)
        .unwrap_or_else(|| panic!("`space s` is bound in a dialog's editor"));
    assert!(
        runs_ahead_of_vim(action.as_ref(), Command::SaveQuery),
        "a dialog's editor takes the leader action, never a workspace RunCommand, got {}",
        action.name()
    );
}

/// The leader shows as its own keycap in the key bindings list.
#[test]
fn the_leader_placeholder_reads_leader() {
    assert_eq!(key_sequence_label(&leader_then("a")), "Leader  a");
}

/// Changing the leader moves every leader sequence to the new key at once,
/// and a user's leader binding follows it, because the override is keyed by
/// the default keys and stores the leader placeholder.
#[gpui::test]
fn changing_the_leader_moves_default_and_user_leader_bindings(cx: &mut gpui::TestAppContext) {
    let _keymap_state = keymap_state_test_guard();
    cx.update(init_keymap);

    let comma = KeyChord::new(",", Modifiers::none());
    let slot = BindingSlot::new(
        ContextId::VimNormal,
        Command::OpenPaneActions,
        leader_then("a"),
    );

    let mut overrides = KeymapOverrides::new();
    overrides.set(slot.clone(), Some(leader_then("x")));
    let stored = overrides.to_dtos();
    assert_eq!(stored[0].default_keys, "<leader> a");
    assert_eq!(stored[0].keys.as_deref(), Some("<leader> x"));

    cx.update(|cx| {
        apply_keymap_overrides(overrides.clone(), cx);
        set_vim_leader(comma.clone(), cx);
    });

    let reloaded = KeymapOverrides::from_dtos(default_keymap(), &stored);
    assert_eq!(reloaded, overrides, "the override matches its default slot");

    let keymap = native_keymap();
    let stack = leader_stack();

    let action = top_action(&keymap, ", x", &stack).expect("the user binding follows the leader");
    assert!(runs_ahead_of_vim(action.as_ref(), Command::OpenPaneActions));
    let action = top_action(&keymap, ", r", &stack).expect("a default follows the leader");
    assert!(runs_ahead_of_vim(action.as_ref(), Command::RunQuery));
    assert!(top_action(&keymap, "space r", &stack).is_none());
    assert!(top_action(&keymap, ", a", &stack).is_none());

    assert_eq!(
        effective_keymap()
            .keys_for_command(ContextId::VimNormal, Command::RunQuery)
            .map(KeySequence::to_storage_string)
            .as_deref(),
        Some(", r"),
        "labels show the configured leader"
    );

    cx.update(|cx| {
        set_vim_leader(default_vim_leader(), cx);
        apply_keymap_overrides(KeymapOverrides::new(), cx);
    });
}

/// The action a menu item carries is the one the keymap binds, so the chord
/// the menu shows is the effective one, user overrides included.
#[gpui::test]
fn run_command_for_returns_the_bound_action(cx: &mut gpui::TestAppContext) {
    let _keymap_state = keymap_state_test_guard();

    let bound = run_command_for(ContextId::Global, Command::Quit).expect("quit is bound");
    assert!(runs_command(&bound, Command::Quit));
    assert!(
        !bound.from_user_binding,
        "the default binding is not a user one"
    );

    assert!(
        run_command_for(ContextId::Sidebar, Command::Quit).is_none(),
        "the sidebar binds no quit"
    );

    let slot = BindingSlot::new(
        ContextId::Global,
        Command::Quit,
        KeyChord::new("q", Modifiers::primary()),
    );
    let mut overrides = KeymapOverrides::new();
    overrides.set(
        slot,
        Some(KeySequence::from(KeyChord::new(
            "q",
            Modifiers::primary_shift(),
        ))),
    );
    cx.update(|cx| apply_keymap_overrides(overrides, cx));

    let rebound = run_command_for(ContextId::Global, Command::Quit).expect("quit stays bound");
    assert!(runs_command(&rebound, Command::Quit));
    assert!(
        rebound.from_user_binding,
        "the rebound chord comes from the user's binding"
    );
}

/// A command declares a home context only while the default keymap leaves it
/// unbound there: a default binding would list it through that binding, and
/// the declaration would be stale.
#[test]
fn commands_with_a_home_context_have_no_default_binding_in_it() {
    let slots = dbflux_app::keymap::default_slots(default_keymap());
    let mut declared = 0;

    for command in Command::all_variants() {
        let Some(context) = command.home_context() else {
            continue;
        };
        declared += 1;

        assert!(
            !slots.iter().any(|slot| slot.context == context
                && slot.command == command
                && slot.default_keys.is_some()),
            "{command:?} has a default binding in {context:?}: drop its home_context"
        );
        assert!(
            slots.iter().any(|slot| slot.context == context
                && slot.command == command
                && slot.default_keys.is_none()),
            "{command:?} is listed as an unbound slot of {context:?}"
        );
    }

    assert!(declared > 0);
}

/// Keys the user gives an unbound command work like any other binding, and
/// resetting the slot unbinds them again.
#[gpui::test]
fn a_user_key_on_an_unbound_command_dispatches_and_reset_unbinds(cx: &mut gpui::TestAppContext) {
    let _keymap_state = keymap_state_test_guard();
    cx.update(init_keymap);

    let slot = BindingSlot::unbound(ContextId::Results, Command::ResultsCopyAsMarkdown);
    let keys = KeyChord::new("f19", Modifiers::ctrl_shift());

    assert!(
        run_command_for(ContextId::Results, Command::ResultsCopyAsMarkdown).is_none(),
        "no default binding"
    );
    assert_eq!(effective_keymap().resolve(ContextId::Results, &keys), None);

    let mut overrides = KeymapOverrides::new();
    overrides.set(slot.clone(), Some(KeySequence::from(keys.clone())));
    cx.update(|cx| apply_keymap_overrides(overrides.clone(), cx));

    assert_eq!(
        effective_keymap().resolve(ContextId::Results, &keys),
        Some(Command::ResultsCopyAsMarkdown)
    );
    let bound = run_command_for(ContextId::Results, Command::ResultsCopyAsMarkdown)
        .expect("the user key binds the command");
    assert!(runs_command(&bound, Command::ResultsCopyAsMarkdown));
    assert!(bound.from_user_binding);

    overrides.reset(&slot);
    cx.update(|cx| apply_keymap_overrides(overrides, cx));

    assert_eq!(effective_keymap().resolve(ContextId::Results, &keys), None);
    assert!(run_command_for(ContextId::Results, Command::ResultsCopyAsMarkdown).is_none());
}

/// The native keymap the user's overrides produce.
fn native_keymap_with(overrides: &KeymapOverrides) -> gpui::Keymap {
    let mut keymap = gpui::Keymap::default();
    keymap.add_bindings(with_app(|cx| {
        native_bindings(&overrides.effective_bindings(default_keymap()), false, cx)
    }));
    keymap
}

/// Whether `keys` runs `command` in the results grid and in a focused results
/// text field, in that order.
fn results_dispatch(keymap: &gpui::Keymap, keys: &str, command: Command) -> (bool, bool) {
    let root = root_key_context(WORKSPACE_KEY_CONTEXT, ContextId::Results, &[]);
    let grid = element_stack(root.clone(), &[]);
    let field = element_stack(root, &["Input"]);

    let runs_in = |stack: &[KeyContext]| {
        top_action(keymap, keys, stack).is_some_and(|action| runs_command(action.as_ref(), command))
    };

    (runs_in(&grid), runs_in(&field))
}

fn unbound_markdown_slot() -> BindingSlot {
    BindingSlot::unbound(ContextId::Results, Command::ResultsCopyAsMarkdown)
}

/// A printable key the user gives an unbound Results command is typed text in
/// a focused field, as the default Results letters are.
#[test]
fn a_printable_user_key_on_an_unbound_command_is_typed_text_in_a_results_field() {
    let mut overrides = KeymapOverrides::new();
    overrides.set(
        unbound_markdown_slot(),
        Some(KeySequence::from(KeyChord::new("m", Modifiers::none()))),
    );
    let keymap = native_keymap_with(&overrides);

    assert_eq!(
        results_dispatch(&keymap, "m", Command::ResultsCopyAsMarkdown),
        (true, false),
        "fires in the grid, does not reach a focused field"
    );
    assert_eq!(
        overrides.effective_predicate(&unbound_markdown_slot()),
        "Results && !Modal && !Input"
    );
}

/// A chord that does not print keeps the context default, so it still runs
/// from a focused field like the shipped Results chords.
#[test]
fn a_non_printing_user_key_on_an_unbound_command_keeps_the_context_predicate() {
    let mut overrides = KeymapOverrides::new();
    overrides.set(
        unbound_markdown_slot(),
        Some(KeySequence::from(KeyChord::new(
            "f19",
            Modifiers::ctrl_shift(),
        ))),
    );
    let keymap = native_keymap_with(&overrides);

    assert_eq!(
        results_dispatch(&keymap, "ctrl-shift-f19", Command::ResultsCopyAsMarkdown),
        (true, true)
    );
    assert_eq!(
        overrides.effective_predicate(&unbound_markdown_slot()),
        "Results && !Modal"
    );
}

/// A predicate the user set wins over the narrowing.
#[test]
fn a_custom_predicate_wins_over_the_printable_key_narrowing() {
    let mut overrides = KeymapOverrides::new();
    overrides.set(
        unbound_markdown_slot(),
        Some(KeySequence::from(KeyChord::new("m", Modifiers::none()))),
    );
    overrides.set_predicate(unbound_markdown_slot(), Some("Results".to_string()));
    let keymap = native_keymap_with(&overrides);

    assert_eq!(
        results_dispatch(&keymap, "m", Command::ResultsCopyAsMarkdown),
        (true, true),
        "the user's own predicate is kept as typed"
    );
}

/// A shipped Results binding moved to a bare letter takes the same path.
/// Before the narrowing it kept its own default predicate, which for a
/// non-printing default (`Results && !Modal`) held inside a text field and
/// took the letter from it.
#[test]
fn a_default_moved_to_a_printable_key_is_typed_text_in_a_results_field() {
    let slots = dbflux_app::keymap::default_slots(default_keymap());
    let slot_of = |command: Command| {
        slots
            .iter()
            .find(|slot| {
                slot.context == ContextId::Results
                    && slot.command == command
                    && slot.default_keys.is_some()
            })
            .cloned()
            .unwrap_or_else(|| panic!("{command:?} has a default Results binding"))
    };
    let letter = || Some(KeySequence::from(KeyChord::new("m", Modifiers::none())));

    let copy_cell = slot_of(Command::ResultsCopyCell);
    assert!(
        copy_cell
            .default_keys
            .as_ref()
            .is_some_and(|keys| keys.first().modifiers != Modifiers::none()),
        "the default copy chord is a modified, non-printing one"
    );
    let mut overrides = KeymapOverrides::new();
    overrides.set(copy_cell, letter());
    assert_eq!(
        results_dispatch(
            &native_keymap_with(&overrides),
            "m",
            Command::ResultsCopyCell
        ),
        (true, false)
    );

    let copy_row = slot_of(Command::ResultsCopyRow);
    let mut overrides = KeymapOverrides::new();
    overrides.set(copy_row, letter());
    assert_eq!(
        results_dispatch(
            &native_keymap_with(&overrides),
            "m",
            Command::ResultsCopyRow
        ),
        (true, false),
        "a default that was already narrowed behaves as before"
    );
}

#[test]
fn test_sidebar_tab_switch_bindings() {
    let keymap = default_keymap();

    assert_eq!(
        keymap.resolve(ContextId::Sidebar, &KeyChord::new("q", Modifiers::none())),
        Some(Command::SidebarPrevTab)
    );
    assert_eq!(
        keymap.resolve(ContextId::Sidebar, &KeyChord::new("e", Modifiers::none())),
        Some(Command::SidebarNextTab)
    );
}

/// Users' keybinding overrides store three identifiers per row: the context
/// name, the command id and the default keys in their storage form. The
/// keyboard engine now lives in `bolt_keys`; these identifiers must survive
/// that move byte for byte, so a row saved by an earlier release still
/// names the same binding.
#[test]
fn persisted_identifiers_round_trip_through_their_storage_forms() {
    let keymap = default_keymap();
    let slots = dbflux_app::keymap::default_slots(keymap);
    assert!(!slots.is_empty());

    for slot in &slots {
        let context_id = slot.context.id();
        let command_id = slot.command.id();
        let default_keys = slot
            .default_keys
            .as_ref()
            .map(KeySequence::to_storage_string)
            .unwrap_or_default();

        assert_eq!(
            slot.default_keys.is_none(),
            default_keys.is_empty(),
            "{context_id}/{command_id}: only an unbound slot stores empty default keys"
        );
        if let Some(keys) = &slot.default_keys {
            assert_eq!(
                KeySequence::from_storage_string(&default_keys).as_ref(),
                Ok(keys),
                "{context_id}/{command_id}: the stored keys parse back unchanged"
            );
        }
        assert!(
            ContextId::all_variants()
                .iter()
                .any(|context| context.id() == context_id),
            "{context_id}: the stored context name still names a context"
        );
        assert!(
            Command::all_variants()
                .into_iter()
                .any(|command| command.id() == command_id),
            "{command_id}: the stored command id still names a command"
        );
    }

    // A row in the exact form the overrides have always stored — including
    // a payload command's family id (`switch_to_tab`, never
    // `switch_to_tab_3`) — still matches its binding after the move.
    use dbflux_storage::repositories::keybinding_overrides::KeybindingOverrideDto;

    assert_eq!(ContextId::Global.id(), "global");
    assert_eq!(Command::SwitchToTab(3).id(), "switch_to_tab");
    assert_eq!(Command::SwitchToTab(3).action_id(), "switch_to_tab_3");

    let slot = BindingSlot::new(
        ContextId::Global,
        Command::NewQueryTab,
        KeyChord::new("n", Modifiers::ctrl()),
    );
    let row = KeybindingOverrideDto {
        context: "global".to_string(),
        command_id: "new_query_tab".to_string(),
        default_keys: "ctrl+n".to_string(),
        keys: Some("ctrl+t".to_string()),
        predicate: None,
    };

    let reloaded = KeymapOverrides::from_dtos(keymap, &[row]);
    assert_eq!(
        reloaded.effective_keys(&slot),
        Some(KeySequence::parse("ctrl+t").expect("valid sequence")),
        "a stored row keeps rebinding the same binding"
    );
}

#[test]
fn test_results_e_edits_the_value() {
    let keymap = default_keymap();

    assert_eq!(
        keymap.resolve(ContextId::Results, &KeyChord::new("e", Modifiers::none())),
        Some(Command::EditValue)
    );
}

#[test]
fn test_results_b_rolls_the_secret_back() {
    let keymap = default_keymap();

    assert_eq!(
        keymap.resolve(ContextId::Results, &KeyChord::new("b", Modifiers::none())),
        Some(Command::RollBackVersion)
    );
}

/// The literal / expression toggle must reach the grid while the cell input
/// has focus, where the other grid chords are held back by `!Input`.
#[test]
fn the_expression_toggle_stays_active_inside_the_cell_input() {
    let keymap = default_keymap();
    let keys = KeySequence::from(KeyChord::new("i", Modifiers::ctrl_shift()));
    let layer = keymap.layer(ContextId::DataTable).expect("grid layer");

    assert_eq!(
        layer.get_sequence(&keys),
        Some(Command::ResultsToggleExpression)
    );
    assert_eq!(layer.predicate_for(&keys), "DataTable");
}

/// A surface that caches what it read from the keymap compares this number to
/// know the keymap changed under it: every applied change moves it, and
/// re-applying nothing new (an unchanged leader) does not.
#[gpui::test]
fn the_keymap_revision_moves_when_the_keymap_changes(cx: &mut gpui::TestAppContext) {
    let _keymap_state = keymap_state_test_guard();
    cx.update(init_keymap);

    let start = keymap_revision();

    cx.update(|cx| set_vim_leader(default_vim_leader(), cx));
    assert_eq!(keymap_revision(), start, "an unchanged leader is no change");

    cx.update(|cx| apply_keymap_overrides(KeymapOverrides::new(), cx));
    let after_overrides = keymap_revision();
    assert_ne!(after_overrides, start, "applying overrides is a change");

    cx.update(|cx| set_vim_leader(KeyChord::new(",", Modifiers::none()), cx));
    let after_leader = keymap_revision();
    assert_ne!(after_leader, after_overrides, "a new leader is a change");

    cx.update(|cx| set_vim_leader(default_vim_leader(), cx));
}
