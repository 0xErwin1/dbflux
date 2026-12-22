//! The default keymap: one layer of bindings per context.

use dbflux_app::keymap::{
    Command, ContextId, KeyChord, KeySequence, KeymapLayer, KeymapStack, Modifiers,
};
use std::sync::LazyLock;

pub(super) static DEFAULT_KEYMAP: LazyLock<KeymapStack> = LazyLock::new(|| {
    let mut stack = KeymapStack::new();

    stack.add_layer(global_layer());
    stack.add_layer(sidebar_layer());
    stack.add_layer(editor_layer());
    stack.add_layer(history_modal_layer());
    stack.add_layer(results_layer());
    stack.add_layer(background_tasks_layer());
    stack.add_layer(command_palette_layer());
    stack.add_layer(connection_manager_layer());
    stack.add_layer(text_input_layer());
    stack.add_layer(dropdown_layer());
    stack.add_layer(context_menu_layer());
    stack.add_layer(confirm_modal_layer());
    stack.add_layer(form_navigation_layer());
    stack.add_layer(context_bar_layer());
    stack.add_layer(audit_layer());
    stack.add_layer(event_streams_picker_layer());
    stack.add_layer(schema_viz_layer());
    stack.add_layer(document_tree_layer());
    stack.add_layer(data_table_layer());
    stack.add_layer(input_layer());
    stack.add_layer(modal_layer());
    stack.add_layer(sql_preview_modal_layer());
    stack.add_layer(cell_editor_modal_layer());
    stack.add_layer(document_preview_modal_layer());
    stack.add_layer(key_value_layer());
    stack.add_layer(settings_layer());
    stack.add_layer(inspector_layer());
    stack.add_layer(notifications_layer());
    stack.add_layer(builder_rail_layer(ContextId::QueryBuilder));
    stack.add_layer(builder_rail_layer(ContextId::DocumentBuilder));
    stack.add_layer(schema_inspector_layer());
    stack.add_layer(chart_layer());
    stack.add_layer(dashboard_layer());
    stack.add_layer(add_panel_picker_layer());
    stack.add_layer(mcp_approvals_layer());
    stack.add_layer(migrate_wizard_layer());
    stack.add_layer(import_wizard_layer());
    stack.add_layer(vim_normal_layer());

    stack
});

/// A key sequence written as space-separated chords (`d d`).
fn sequence(text: &str) -> KeySequence {
    match KeySequence::parse(text) {
        Ok(keys) => keys,
        Err(error) => unreachable!("default key sequence `{text}` does not parse: {error}"),
    }
}

/// The leader followed by `key`: `<leader> a`. The leader is a placeholder the
/// keymap resolves to the configured key (Settings > General).
fn leader(key: &str) -> KeySequence {
    match KeySequence::new(vec![
        KeyChord::leader(),
        KeyChord::new(key, Modifiers::none()),
    ]) {
        Some(keys) => keys,
        None => unreachable!("a leader sequence has two chords"),
    }
}

/// Leader sequences of an editor in Vim's Normal or Visual mode. The editor
/// opens its own find panel for Focus search; every other command goes to
/// the workspace, which hands it to the active document, and a document
/// without the command ignores it. Inside a dialog the command goes to the
/// dialog instead (Save confirms it) and never reaches the workspace.
fn vim_normal_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::VimNormal);

    layer.bind(leader("a"), Command::OpenPaneActions);
    layer.bind(leader("r"), Command::RunQuery);
    layer.bind(leader("e"), Command::ExplainQuery);
    layer.bind(leader("s"), Command::SaveQuery);
    layer.bind(leader("f"), Command::FocusSearch);
    layer.bind(leader("h"), Command::PrevPanelTab);
    layer.bind(leader("l"), Command::NextPanelTab);
    layer.bind(leader("p"), Command::ToggleCommandPalette);

    layer
}

#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn global_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::Global);

    // Command palette — Cmd+Shift+P on macOS, Ctrl+Shift+P elsewhere.
    layer.bind(
        KeyChord::new("p", Modifiers::primary_shift()),
        Command::ToggleCommandPalette,
    );

    // Connection Manager — Cmd+Shift+N on macOS, Ctrl+Shift+N elsewhere.
    layer.bind(
        KeyChord::new("n", Modifiers::primary_shift()),
        Command::OpenConnectionManager,
    );

    // Tab management — primary modifier (Cmd on macOS, Ctrl elsewhere).
    layer.bind(
        KeyChord::new("n", Modifiers::primary()),
        Command::NewQueryTab,
    );
    layer.bind(
        KeyChord::new("w", Modifiers::primary()),
        Command::CloseCurrentTab,
    );
    // Quit goes through the workspace, which asks first when a query is still
    // running. macOS also shows this chord beside Quit in the application menu.
    layer.bind(KeyChord::new("q", Modifiers::primary()), Command::Quit);
    // Ctrl+Tab / Ctrl+Shift+Tab stay literal Ctrl on every platform — that is
    // the long-standing tabbed-UI idiom (browsers, terminals). Cmd+Tab on
    // macOS is the system app switcher and must not be shadowed.
    layer.bind(KeyChord::new("tab", Modifiers::ctrl()), Command::NextTab);
    layer.bind(
        KeyChord::new("tab", Modifiers::ctrl_shift()),
        Command::PrevTab,
    );
    // Move the active tab, as dragging it does; literal Ctrl like Ctrl+Tab.
    layer.bind(
        KeyChord::new("pageup", Modifiers::ctrl_shift()),
        Command::MoveTabLeft,
    );
    layer.bind(
        KeyChord::new("pagedown", Modifiers::ctrl_shift()),
        Command::MoveTabRight,
    );
    for i in 1..=9 {
        layer.bind(
            KeyChord::new(i.to_string(), Modifiers::primary()),
            Command::SwitchToTab(i),
        );
    }

    // File operations
    layer.bind(
        KeyChord::new("o", Modifiers::primary()),
        Command::OpenScriptFile,
    );

    // Query execution
    layer.bind(
        KeyChord::new("enter", Modifiers::primary()),
        Command::RunQuery,
    );
    layer.bind(
        KeyChord::new("enter", Modifiers::primary_shift()),
        Command::RunQueryInNewTab,
    );

    // Cancel / close modals
    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);

    // Panel cycle (Tab/Shift+Tab)
    layer.bind(
        KeyChord::new("tab", Modifiers::none()),
        Command::CycleFocusForward,
    );
    layer.bind(
        KeyChord::new("tab", Modifiers::shift()),
        Command::CycleFocusBackward,
    );

    // Direct focus shortcuts — stay Ctrl+Shift+1..4 on every platform.
    // Cmd+Shift+3 and Cmd+Shift+4 are reserved by macOS for screenshots, so
    // switching the whole group to the primary modifier would silently break
    // two of the four bindings on Mac.
    //
    // GPUI normalizes Ctrl+Shift+digit at the platform layer (GitHub #65);
    // registering every binding natively applies the same normalization to
    // the binding and the incoming keystroke, so these match on every OS.
    layer.bind(
        KeyChord::new("1", Modifiers::ctrl_shift()),
        Command::FocusSidebar,
    );
    layer.bind(
        KeyChord::new("2", Modifiers::ctrl_shift()),
        Command::FocusEditor,
    );
    layer.bind(
        KeyChord::new("3", Modifiers::ctrl_shift()),
        Command::FocusResults,
    );
    layer.bind(
        KeyChord::new("4", Modifiers::ctrl_shift()),
        Command::FocusBackgroundTasks,
    );

    // Open audit viewer
    layer.bind(
        KeyChord::new("a", Modifiers::primary_shift()),
        Command::OpenAuditViewer,
    );

    // Toggle sidebar
    layer.bind(
        KeyChord::new("b", Modifiers::primary()),
        Command::ToggleSidebar,
    );

    // Ctrl+Cmd+F is the macOS full-screen convention; F11 elsewhere.
    #[cfg(target_os = "macos")]
    let full_screen = KeyChord::new(
        "f",
        Modifiers {
            ctrl: true,
            platform: true,
            ..Modifiers::none()
        },
    );
    #[cfg(not(target_os = "macos"))]
    let full_screen = KeyChord::new("f11", Modifiers::none());
    layer.bind(full_screen, Command::ToggleFullScreen);

    // Interface size, as in most desktop apps. `+` and `=` share a key on
    // common layouts, and some platforms report the chord with Shift held as
    // `+`, so every form of that key makes the interface larger.
    for key in ["=", "+"] {
        layer.bind(
            KeyChord::new(key, Modifiers::primary()),
            Command::IncreaseInterfaceSize,
        );
        layer.bind(
            KeyChord::new(key, Modifiers::primary_shift()),
            Command::IncreaseInterfaceSize,
        );
    }
    layer.bind(
        KeyChord::new("-", Modifiers::primary()),
        Command::DecreaseInterfaceSize,
    );
    layer.bind(
        KeyChord::new("0", Modifiers::primary()),
        Command::ResetInterfaceSize,
    );

    // Tab context menu — stays Ctrl+M everywhere: Cmd+M is the system
    // "minimize window" shortcut on macOS.
    layer.bind(KeyChord::new("m", Modifiers::ctrl()), Command::OpenTabMenu);

    // The native console of the active document, where its connection has
    // one. A global chord, so it also closes the console from its input. The
    // key-value document binds the same keys on itself.
    layer.bind(
        KeyChord::new("`", Modifiers::ctrl()),
        Command::ToggleConsole,
    );

    bind_workspace_commands(&mut layer);

    layer
}

/// Workspace commands that also have an activity rail entry, a status bar
/// chip or a title bar button. Every chord holds the primary modifier or
/// Ctrl, so it also works while a text field has focus, and none uses Alt:
/// Ctrl+Alt is AltGr on Windows and types characters on many layouts.
fn bind_workspace_commands(layer: &mut KeymapLayer) {
    layer.bind(
        KeyChord::new(",", Modifiers::primary()),
        Command::OpenSettings,
    );

    layer.bind(
        KeyChord::new("e", Modifiers::primary_shift()),
        Command::ToggleEditor,
    );
    layer.bind(
        KeyChord::new("r", Modifiers::primary_shift()),
        Command::ToggleResults,
    );
    layer.bind(
        KeyChord::new("t", Modifiers::primary_shift()),
        Command::ToggleTasks,
    );
    layer.bind(
        KeyChord::new("b", Modifiers::primary_shift()),
        Command::ToggleNotifications,
    );
    layer.bind(
        KeyChord::new("x", Modifiers::primary_shift()),
        Command::OpenLastErrorInAudit,
    );
    layer.bind(
        KeyChord::new("y", Modifiers::primary_shift()),
        Command::OpenToastActions,
    );

    layer.bind(
        KeyChord::new("l", Modifiers::primary_shift()),
        Command::OpenLoginModal,
    );
    layer.bind(
        KeyChord::new("o", Modifiers::primary_shift()),
        Command::OpenSsoWizard,
    );

    layer.bind(
        KeyChord::new("c", Modifiers::primary_shift()),
        Command::OpenSavedChart,
    );
    layer.bind(
        KeyChord::new("d", Modifiers::primary_shift()),
        Command::NewDashboard,
    );

    // The sidebar views continue the Ctrl+Shift+digit focus group, literal
    // Ctrl on every platform for the same reason.
    layer.bind(
        KeyChord::new("5", Modifiers::ctrl_shift()),
        Command::ShowConnectionsView,
    );
    layer.bind(
        KeyChord::new("6", Modifiers::ctrl_shift()),
        Command::ShowScriptsView,
    );
    layer.bind(
        KeyChord::new("7", Modifiers::ctrl_shift()),
        Command::ShowDashboardsView,
    );

    #[cfg(feature = "mcp")]
    {
        layer.bind(
            KeyChord::new("m", Modifiers::primary_shift()),
            Command::OpenMcpApprovals,
        );
        layer.bind(
            KeyChord::new("g", Modifiers::primary_shift()),
            Command::RefreshMcpGovernance,
        );
    }
}

fn sidebar_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::Sidebar);

    layer.bind(
        KeyChord::new("n", Modifiers::primary()),
        Command::NewQueryTab,
    );
    layer.bind(KeyChord::new("/", Modifiers::none()), Command::FocusSearch);
    layer.bind(
        KeyChord::new("q", Modifiers::none()),
        Command::SidebarPrevTab,
    );
    layer.bind(
        KeyChord::new("e", Modifiers::none()),
        Command::SidebarNextTab,
    );

    // Panel navigation (Ctrl+hjkl)
    layer.bind(KeyChord::new("l", Modifiers::ctrl()), Command::FocusRight);

    // Tree collapse/expand
    layer.bind(KeyChord::new("h", Modifiers::none()), Command::ColumnLeft);
    layer.bind(KeyChord::new("l", Modifiers::none()), Command::ColumnRight);

    // List navigation
    layer.bind(KeyChord::new("j", Modifiers::none()), Command::SelectNext);
    layer.bind(
        KeyChord::new("down", Modifiers::none()),
        Command::SelectNext,
    );
    layer.bind(KeyChord::new("k", Modifiers::none()), Command::SelectPrev);
    layer.bind(KeyChord::new("up", Modifiers::none()), Command::SelectPrev);

    layer.bind(KeyChord::new("g", Modifiers::none()), Command::SelectFirst);
    layer.bind(
        KeyChord::new("home", Modifiers::none()),
        Command::SelectFirst,
    );
    layer.bind(KeyChord::new("g", Modifiers::shift()), Command::SelectLast);
    layer.bind(KeyChord::new("end", Modifiers::none()), Command::SelectLast);

    layer.bind(KeyChord::new("d", Modifiers::ctrl()), Command::PageDown);
    layer.bind(
        KeyChord::new("pagedown", Modifiers::none()),
        Command::PageDown,
    );
    layer.bind(KeyChord::new("u", Modifiers::ctrl()), Command::PageUp);
    layer.bind(KeyChord::new("pageup", Modifiers::none()), Command::PageUp);

    // Actions
    layer.bind(KeyChord::new("enter", Modifiers::none()), Command::Execute);
    layer.bind(
        KeyChord::new("space", Modifiers::none()),
        Command::ExpandCollapse,
    );
    layer.bind(
        KeyChord::new("r", Modifiers::none()),
        Command::RefreshSchema,
    );
    layer.bind(
        KeyChord::new("c", Modifiers::none()),
        Command::OpenConnectionManager,
    );
    layer.bind(KeyChord::new("d", Modifiers::none()), Command::Disconnect);
    layer.bind(KeyChord::new("m", Modifiers::none()), Command::OpenItemMenu);

    // Multi-selection
    layer.bind(
        KeyChord::new("j", Modifiers::shift()),
        Command::ExtendSelectNext,
    );
    layer.bind(
        KeyChord::new("down", Modifiers::shift()),
        Command::ExtendSelectNext,
    );
    layer.bind(
        KeyChord::new("k", Modifiers::shift()),
        Command::ExtendSelectPrev,
    );
    layer.bind(
        KeyChord::new("up", Modifiers::shift()),
        Command::ExtendSelectPrev,
    );
    layer.bind(
        KeyChord::new("space", Modifiers::shift()),
        Command::ToggleSelection,
    );

    // Move selected items
    layer.bind(
        KeyChord::new("j", Modifiers::ctrl()),
        Command::MoveSelectedDown,
    );
    layer.bind(
        KeyChord::new("k", Modifiers::ctrl()),
        Command::MoveSelectedUp,
    );

    // Rename and delete
    layer.bind(KeyChord::new("r", Modifiers::shift()), Command::Rename);
    layer.bind(KeyChord::new("x", Modifiers::none()), Command::Delete);

    // Create folder
    layer.bind(
        KeyChord::new("n", Modifiers::shift()),
        Command::CreateFolder,
    );

    layer
}

fn editor_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::Editor);

    // Panel navigation (Ctrl+hjkl)
    layer.bind(KeyChord::new("h", Modifiers::ctrl()), Command::FocusLeft);
    layer.bind(KeyChord::new("j", Modifiers::ctrl()), Command::FocusDown);
    layer.bind(KeyChord::new("k", Modifiers::ctrl()), Command::FocusUp);

    // Enter focuses the SQL input
    layer.bind(KeyChord::new("enter", Modifiers::none()), Command::Execute);

    // Query history / saved queries
    layer.bind(
        KeyChord::new("h", Modifiers::alt()),
        Command::ToggleHistoryDropdown,
    );
    layer.bind(
        KeyChord::new("p", Modifiers::primary()),
        Command::OpenSavedQueries,
    );
    layer.bind(KeyChord::new("s", Modifiers::primary()), Command::SaveQuery);
    layer.bind(
        KeyChord::new("s", Modifiers::primary_shift()),
        Command::SaveFileAs,
    );
    layer.bind(
        KeyChord::new("/", Modifiers::primary()),
        Command::ToggleComment,
    );

    // Format: Ctrl+Shift+F as in most SQL clients. On macOS Cmd+Shift+F is
    // the editor's Replace, so Format takes Cmd+Option+L (JetBrains' Reformat
    // Code) instead.
    #[cfg(target_os = "macos")]
    let format_query = KeyChord::new(
        "l",
        Modifiers {
            platform: true,
            alt: true,
            ..Modifiers::none()
        },
    );
    #[cfg(not(target_os = "macos"))]
    let format_query = KeyChord::new("f", Modifiers::ctrl_shift());
    layer.bind(format_query, Command::FormatQuery);

    // Insert snippet. Plain Ctrl+J is the pane move FocusDown, so Linux and
    // Windows add Alt; Cmd+J is free on macOS.
    #[cfg(target_os = "macos")]
    let insert_snippet = KeyChord::new("j", Modifiers::primary());
    #[cfg(not(target_os = "macos"))]
    let insert_snippet = KeyChord::new(
        "j",
        Modifiers {
            ctrl: true,
            alt: true,
            ..Modifiers::none()
        },
    );
    layer.bind(insert_snippet, Command::InsertSnippet);

    // The toolbar menu from the text itself: Shift+F10 types nothing, so it
    // is free in every Vim mode and without Vim.
    layer.bind(
        KeyChord::new("f10", Modifiers::shift()),
        Command::OpenPaneActions,
    );

    layer
}

fn event_streams_picker_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::EventStreamsPicker);

    layer.bind(KeyChord::new("j", Modifiers::none()), Command::SelectNext);
    layer.bind(
        KeyChord::new("down", Modifiers::none()),
        Command::SelectNext,
    );
    layer.bind(KeyChord::new("k", Modifiers::none()), Command::SelectPrev);
    layer.bind(KeyChord::new("up", Modifiers::none()), Command::SelectPrev);

    layer.bind(KeyChord::new("g", Modifiers::none()), Command::SelectFirst);
    layer.bind(
        KeyChord::new("home", Modifiers::none()),
        Command::SelectFirst,
    );
    layer.bind(KeyChord::new("g", Modifiers::shift()), Command::SelectLast);
    layer.bind(KeyChord::new("end", Modifiers::none()), Command::SelectLast);

    layer.bind(KeyChord::new("enter", Modifiers::none()), Command::Execute);
    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);
    layer.bind(KeyChord::new("/", Modifiers::none()), Command::FocusSearch);

    layer
}

fn history_modal_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::HistoryModal);

    layer.bind(KeyChord::new("j", Modifiers::ctrl()), Command::SelectNext);
    layer.bind(
        KeyChord::new("down", Modifiers::none()),
        Command::SelectNext,
    );
    layer.bind(KeyChord::new("k", Modifiers::ctrl()), Command::SelectPrev);
    layer.bind(KeyChord::new("up", Modifiers::none()), Command::SelectPrev);

    layer.bind(KeyChord::new("enter", Modifiers::none()), Command::Execute);
    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);

    // Local mnemonics — Ctrl on every platform. Mapping these to the primary
    // modifier would clash with macOS conventions (Cmd+F = system Find,
    // Cmd+R = reload/run) without giving the user anything they didn't already
    // have via the standard Save command below.
    layer.bind(KeyChord::new("d", Modifiers::ctrl()), Command::Delete);
    layer.bind(
        KeyChord::new("f", Modifiers::ctrl()),
        Command::ToggleFavorite,
    );
    layer.bind(KeyChord::new("r", Modifiers::ctrl()), Command::Rename);
    // A typed character in the history's own search, rename and save fields.
    layer.bind_with_predicate(
        KeyChord::new("/", Modifiers::none()),
        Command::FocusSearch,
        "HistoryModal && !Input",
    );
    layer.bind(KeyChord::new("s", Modifiers::primary()), Command::SaveQuery);

    // Recent / Saved, with the Alt+H / Alt+L pair every in-pane tab strip
    // uses. The workspace keeps Ctrl+Tab for the document tabs. On macOS
    // Option+letter types a character, so there the fields keep it.
    let panel_tab_predicate = if cfg!(target_os = "macos") {
        "HistoryModal && !Input"
    } else {
        "HistoryModal"
    };
    layer.bind_with_predicate(
        KeyChord::new("l", Modifiers::alt()),
        Command::NextPanelTab,
        panel_tab_predicate,
    );
    layer.bind_with_predicate(
        KeyChord::new("h", Modifiers::alt()),
        Command::PrevPanelTab,
        panel_tab_predicate,
    );

    layer
}

#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn results_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::Results);

    layer.bind(
        KeyChord::new("n", Modifiers::primary()),
        Command::NewQueryTab,
    );

    // The secret store's Edit value; other documents leave it unhandled.
    layer.bind(KeyChord::new("e", Modifiers::none()), Command::EditValue);

    // The secret store's Roll back; other documents leave it unhandled.
    layer.bind(
        KeyChord::new("b", Modifiers::none()),
        Command::RollBackVersion,
    );

    // Panel navigation (Ctrl+hjkl) — vim-style, literal Ctrl on every platform.
    layer.bind(KeyChord::new("h", Modifiers::ctrl()), Command::FocusLeft);
    layer.bind(KeyChord::new("j", Modifiers::ctrl()), Command::FocusToolbar);
    layer.bind(KeyChord::new("k", Modifiers::ctrl()), Command::FocusUp);
    layer.bind(KeyChord::new("l", Modifiers::ctrl()), Command::FocusRight);

    // Table navigation
    layer.bind(KeyChord::new("j", Modifiers::none()), Command::SelectNext);
    layer.bind(
        KeyChord::new("down", Modifiers::none()),
        Command::SelectNext,
    );
    layer.bind(KeyChord::new("k", Modifiers::none()), Command::SelectPrev);
    layer.bind(KeyChord::new("up", Modifiers::none()), Command::SelectPrev);

    layer.bind(KeyChord::new("h", Modifiers::none()), Command::ColumnLeft);
    layer.bind(
        KeyChord::new("left", Modifiers::none()),
        Command::ColumnLeft,
    );
    layer.bind(KeyChord::new("l", Modifiers::none()), Command::ColumnRight);
    layer.bind(
        KeyChord::new("right", Modifiers::none()),
        Command::ColumnRight,
    );

    layer.bind(KeyChord::new("g", Modifiers::none()), Command::SelectFirst);
    layer.bind(
        KeyChord::new("home", Modifiers::none()),
        Command::SelectFirst,
    );
    layer.bind(KeyChord::new("g", Modifiers::shift()), Command::SelectLast);
    layer.bind(KeyChord::new("end", Modifiers::none()), Command::SelectLast);

    layer.bind(KeyChord::new("d", Modifiers::ctrl()), Command::PageDown);
    layer.bind(
        KeyChord::new("pagedown", Modifiers::none()),
        Command::PageDown,
    );
    layer.bind(KeyChord::new("u", Modifiers::ctrl()), Command::PageUp);
    layer.bind(KeyChord::new("pageup", Modifiers::none()), Command::PageUp);

    // Pagination
    layer.bind(
        KeyChord::new("]", Modifiers::none()),
        Command::ResultsNextPage,
    );
    layer.bind(
        KeyChord::new("[", Modifiers::none()),
        Command::ResultsPrevPage,
    );

    // Result tabs of a query document: Alt with the in-pane h / l moves
    // between them, Alt+W closes the one shown (Ctrl+W closes the document).
    layer.bind(KeyChord::new("l", Modifiers::alt()), Command::NextResultTab);
    layer.bind(KeyChord::new("h", Modifiers::alt()), Command::PrevResultTab);
    layer.bind(
        KeyChord::new("w", Modifiers::alt()),
        Command::CloseResultTab,
    );

    // Refresh the focused document. `r` stays Rename in this layer.
    layer.bind(
        KeyChord::new("f5", Modifiers::none()),
        Command::RefreshSchema,
    );

    // Export
    layer.bind(
        KeyChord::new("e", Modifiers::primary()),
        Command::ExportResults,
    );

    // Execute (Enter to edit input in toolbar mode)
    layer.bind(KeyChord::new("enter", Modifiers::none()), Command::Execute);

    // Expand/collapse — object browser preview/properties, per-document meaning
    // otherwise (matches the Sidebar layer's `space` binding).
    layer.bind(
        KeyChord::new("space", Modifiers::none()),
        Command::ExpandCollapse,
    );

    // Toolbar / filter focus
    layer.bind(KeyChord::new("f", Modifiers::none()), Command::FocusToolbar);
    layer.bind(KeyChord::new("f", Modifiers::shift()), Command::ClearFilter);
    layer.bind(KeyChord::new("/", Modifiers::none()), Command::FocusSearch);

    // CRUD operations
    layer.bind(KeyChord::new("x", Modifiers::none()), Command::Delete);
    layer.bind(KeyChord::new("r", Modifiers::none()), Command::Rename);
    layer.bind(
        KeyChord::new("o", Modifiers::none()),
        Command::ResultsAddRow,
    );
    layer.bind(
        KeyChord::new("y", Modifiers::none()),
        Command::ResultsCopyRow,
    );
    layer.bind(
        KeyChord::new("i", Modifiers::none()),
        Command::ToggleRecordView,
    );
    layer.bind(
        KeyChord::new("t", Modifiers::none()),
        Command::CycleDocumentView,
    );
    // The result's own views (Data, JSON, Chart). Alt+H / Alt+L stay the
    // result tabs of a query document, which hold these views.
    layer.bind(
        KeyChord::new("t", Modifiers::shift()),
        Command::CycleResultView,
    );
    layer.bind(
        KeyChord::new("v", Modifiers::none()),
        Command::ToggleValuePanel,
    );
    layer.bind(
        KeyChord::new("space", Modifiers::ctrl()),
        Command::ToggleRowInspector,
    );
    layer.bind(
        KeyChord::new("s", Modifiers::shift()),
        Command::FindSimilarRows,
    );
    layer.bind(
        KeyChord::new("0", Modifiers::ctrl_shift()),
        Command::ResultsSetDefault,
    );

    // Copy selected cell(s) to clipboard — Cmd+C on macOS, Ctrl+C elsewhere.
    // GPUI reports cmd vs ctrl on separate modifier fields, so binding only
    // the platform-correct chord keeps Ctrl+C on macOS from triggering copy.
    layer.bind(
        KeyChord::new("c", Modifiers::primary()),
        Command::ResultsCopyCell,
    );

    // Toggle panel collapse
    layer.bind(KeyChord::new("z", Modifiers::none()), Command::TogglePanel);

    // Context menu
    layer.bind(
        KeyChord::new("m", Modifiers::none()),
        Command::OpenContextMenu,
    );
    layer.bind(
        KeyChord::new("f10", Modifiers::shift()),
        Command::OpenContextMenu,
    );

    layer
}

fn context_menu_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::ContextMenu);

    // Navigation
    layer.bind(KeyChord::new("j", Modifiers::none()), Command::MenuDown);
    layer.bind(KeyChord::new("down", Modifiers::none()), Command::MenuDown);
    layer.bind(KeyChord::new("k", Modifiers::none()), Command::MenuUp);
    layer.bind(KeyChord::new("up", Modifiers::none()), Command::MenuUp);

    // Select / Enter submenu
    layer.bind(
        KeyChord::new("enter", Modifiers::none()),
        Command::MenuSelect,
    );
    layer.bind(KeyChord::new("l", Modifiers::none()), Command::MenuSelect);
    layer.bind(
        KeyChord::new("right", Modifiers::none()),
        Command::MenuSelect,
    );

    // Back / Close
    layer.bind(
        KeyChord::new("escape", Modifiers::none()),
        Command::MenuBack,
    );
    layer.bind(KeyChord::new("h", Modifiers::none()), Command::MenuBack);
    layer.bind(KeyChord::new("left", Modifiers::none()), Command::MenuBack);

    layer
}

/// Confirm-only modals (dangerous query, script confirm, delete, unsaved
/// changes) capture the keyboard: Enter confirms and Escape cancels. The
/// context has no parent, so nothing else resolves while a confirm modal is up.
fn confirm_modal_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::ConfirmModal);

    layer.bind(KeyChord::new("enter", Modifiers::none()), Command::Execute);
    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);

    layer
}

fn background_tasks_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::BackgroundTasks);

    layer.bind(
        KeyChord::new("n", Modifiers::primary()),
        Command::NewQueryTab,
    );

    // Panel navigation (Ctrl+hjkl) — vim-style, literal Ctrl on every platform.
    layer.bind(KeyChord::new("h", Modifiers::ctrl()), Command::FocusLeft);
    layer.bind(KeyChord::new("j", Modifiers::ctrl()), Command::FocusDown);
    layer.bind(KeyChord::new("k", Modifiers::ctrl()), Command::FocusUp);

    // List navigation
    layer.bind(KeyChord::new("j", Modifiers::none()), Command::SelectNext);
    layer.bind(
        KeyChord::new("down", Modifiers::none()),
        Command::SelectNext,
    );
    layer.bind(KeyChord::new("k", Modifiers::none()), Command::SelectPrev);
    layer.bind(KeyChord::new("up", Modifiers::none()), Command::SelectPrev);

    layer.bind(KeyChord::new("g", Modifiers::none()), Command::SelectFirst);
    layer.bind(
        KeyChord::new("home", Modifiers::none()),
        Command::SelectFirst,
    );
    layer.bind(KeyChord::new("g", Modifiers::shift()), Command::SelectLast);
    layer.bind(KeyChord::new("end", Modifiers::none()), Command::SelectLast);

    // The selected task: show its output, cancel it, dismiss it once finished.
    layer.bind(
        KeyChord::new("space", Modifiers::none()),
        Command::ExpandCollapse,
    );
    layer.bind(
        KeyChord::new("enter", Modifiers::none()),
        Command::ExpandCollapse,
    );
    layer.bind(KeyChord::new("c", Modifiers::none()), Command::CancelTask);
    layer.bind(KeyChord::new("x", Modifiers::none()), Command::Delete);
    layer.bind(
        KeyChord::new("x", Modifiers::shift()),
        Command::ClearFinishedTasks,
    );

    layer.bind(
        KeyChord::new("m", Modifiers::none()),
        Command::OpenPaneActions,
    );
    layer.bind(
        KeyChord::new("f10", Modifiers::shift()),
        Command::OpenPaneActions,
    );

    // Toggle panel collapse
    layer.bind(KeyChord::new("z", Modifiers::none()), Command::TogglePanel);

    layer
}

/// The open notifications popover. Its context has no parent, so the
/// panels behind it see none of these keys; the bell shortcut is bound here
/// again so it closes the popover it opened.
fn notifications_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::Notifications);

    layer.bind(KeyChord::new("j", Modifiers::none()), Command::SelectNext);
    layer.bind(
        KeyChord::new("down", Modifiers::none()),
        Command::SelectNext,
    );
    layer.bind(KeyChord::new("k", Modifiers::none()), Command::SelectPrev);
    layer.bind(KeyChord::new("up", Modifiers::none()), Command::SelectPrev);
    layer.bind(KeyChord::new("g", Modifiers::none()), Command::SelectFirst);
    layer.bind(
        KeyChord::new("home", Modifiers::none()),
        Command::SelectFirst,
    );
    layer.bind(KeyChord::new("g", Modifiers::shift()), Command::SelectLast);
    layer.bind(KeyChord::new("end", Modifiers::none()), Command::SelectLast);

    layer.bind(KeyChord::new("enter", Modifiers::none()), Command::Execute);
    layer.bind(
        KeyChord::new("r", Modifiers::none()),
        Command::MarkNotificationRead,
    );
    layer.bind(KeyChord::new("x", Modifiers::none()), Command::Delete);
    layer.bind(
        KeyChord::new("i", Modifiers::none()),
        Command::InstallUpdate,
    );
    layer.bind(
        KeyChord::new("r", Modifiers::shift()),
        Command::MarkAllNotificationsRead,
    );
    layer.bind(
        KeyChord::new("x", Modifiers::shift()),
        Command::ClearReadNotifications,
    );

    // The filter chips, with the Alt+H / Alt+L pair of in-pane tab strips.
    layer.bind(KeyChord::new("l", Modifiers::alt()), Command::NextPanelTab);
    layer.bind(KeyChord::new("h", Modifiers::alt()), Command::PrevPanelTab);

    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);
    layer.bind(
        KeyChord::new("b", Modifiers::primary_shift()),
        Command::ToggleNotifications,
    );

    layer
}

fn command_palette_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::CommandPalette);

    // The palette's search input must receive every unmodified letter, so this
    // layer binds no bare a-z chords; list navigation stays on the arrow keys
    // and on Ctrl+J / Ctrl+K.
    layer.bind(
        KeyChord::new("down", Modifiers::none()),
        Command::SelectNext,
    );
    layer.bind(KeyChord::new("up", Modifiers::none()), Command::SelectPrev);
    layer.bind(KeyChord::new("j", Modifiers::ctrl()), Command::SelectNext);
    layer.bind(KeyChord::new("k", Modifiers::ctrl()), Command::SelectPrev);

    layer.bind(KeyChord::new("enter", Modifiers::none()), Command::Execute);
    // Opens the chosen table or collection in another tab instead of the
    // one already showing it.
    layer.bind(
        KeyChord::new("enter", Modifiers::primary()),
        Command::RunQueryInNewTab,
    );
    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);

    layer
}

fn connection_manager_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::ConnectionManager);

    // Bare printable keys stay out of the window's text fields, so typing
    // them inserts text instead of navigating.
    const OUTSIDE_TEXT_FIELDS: &str = "ConnectionManager && !Input";

    // Up, Down and Ctrl+H also apply inside a text field of the form: a
    // single-line field answers them itself without using them, so these
    // bindings match at the field's depth as well (registered after the
    // field's own, they win there) and let the keys leave the field for the
    // previous or next field or tab.
    let form_or_field = "ConnectionManager || (ConnectionManager > Input)";

    // Vertical navigation (j/k without Ctrl, plus arrow keys for the picker).
    layer.bind_with_predicate(
        KeyChord::new("j", Modifiers::none()),
        Command::SelectNext,
        OUTSIDE_TEXT_FIELDS,
    );
    layer.bind_with_predicate(
        KeyChord::new("k", Modifiers::none()),
        Command::SelectPrev,
        OUTSIDE_TEXT_FIELDS,
    );
    layer.bind_with_predicate(
        KeyChord::new("down", Modifiers::none()),
        Command::FocusDown,
        form_or_field,
    );
    layer.bind_with_predicate(
        KeyChord::new("up", Modifiers::none()),
        Command::FocusUp,
        form_or_field,
    );

    // Horizontal navigation within row (h/l without Ctrl, plus arrows).
    layer.bind_with_predicate(
        KeyChord::new("h", Modifiers::none()),
        Command::FocusLeft,
        OUTSIDE_TEXT_FIELDS,
    );
    layer.bind_with_predicate(
        KeyChord::new("l", Modifiers::none()),
        Command::FocusRight,
        OUTSIDE_TEXT_FIELDS,
    );
    layer.bind(KeyChord::new("left", Modifiers::none()), Command::FocusLeft);
    layer.bind(
        KeyChord::new("right", Modifiers::none()),
        Command::FocusRight,
    );

    // Tab switching (C-h/C-l)
    layer.bind_with_predicate(
        KeyChord::new("h", Modifiers::ctrl()),
        Command::CycleFocusBackward,
        form_or_field,
    );
    layer.bind(
        KeyChord::new("l", Modifiers::ctrl()),
        Command::CycleFocusForward,
    );

    // Page through an open dropdown.
    layer.bind(
        KeyChord::new("pagedown", Modifiers::none()),
        Command::PageDown,
    );
    layer.bind(KeyChord::new("pageup", Modifiers::none()), Command::PageUp);

    // Filter focus shortcut used by the New-Connection picker.
    layer.bind_with_predicate(
        KeyChord::new("/", Modifiers::none()),
        Command::FocusSearch,
        OUTSIDE_TEXT_FIELDS,
    );

    // The picker's Import connections and Import from another client, as in
    // the settings lists. They stay out of text fields, so the driver filter
    // still takes the letter as text.
    layer.bind_with_predicate(
        KeyChord::new("i", Modifiers::none()),
        Command::ImportItems,
        OUTSIDE_TEXT_FIELDS,
    );
    layer.bind_with_predicate(
        KeyChord::new("i", Modifiers::shift()),
        Command::ImportFromClient,
        OUTSIDE_TEXT_FIELDS,
    );

    // Save the connection from anywhere in the form, fields included.
    layer.bind(KeyChord::new("s", Modifiers::primary()), Command::SaveQuery);

    // Actions
    layer.bind(KeyChord::new("enter", Modifiers::none()), Command::Execute);
    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);

    layer
}

/// Keys of a navigable form or list that is not a text field: the forms of
/// the key-value modals, and the navigation and sections of the settings
/// window, which translates each command to the key its sections handle.
fn form_navigation_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::FormNavigation);

    layer.bind(
        KeyChord::new("n", Modifiers::primary()),
        Command::NewQueryTab,
    );

    layer.bind(KeyChord::new("j", Modifiers::none()), Command::SelectNext);
    layer.bind(
        KeyChord::new("down", Modifiers::none()),
        Command::SelectNext,
    );
    layer.bind(KeyChord::new("k", Modifiers::none()), Command::SelectPrev);
    layer.bind(KeyChord::new("up", Modifiers::none()), Command::SelectPrev);
    // `h` / `l` move between panes (a form and its list), the arrows move
    // within a form row; forms without panes treat both the same.
    layer.bind(KeyChord::new("h", Modifiers::none()), Command::FocusLeft);
    layer.bind(
        KeyChord::new("left", Modifiers::none()),
        Command::ColumnLeft,
    );
    layer.bind(KeyChord::new("l", Modifiers::none()), Command::FocusRight);
    layer.bind(
        KeyChord::new("right", Modifiers::none()),
        Command::ColumnRight,
    );
    layer.bind(KeyChord::new("g", Modifiers::none()), Command::SelectFirst);
    layer.bind(KeyChord::new("g", Modifiers::shift()), Command::SelectLast);
    layer.bind(
        KeyChord::new("tab", Modifiers::none()),
        Command::CycleFocusForward,
    );
    layer.bind(
        KeyChord::new("tab", Modifiers::shift()),
        Command::CycleFocusBackward,
    );
    layer.bind(
        KeyChord::new("space", Modifiers::none()),
        Command::ExpandCollapse,
    );
    layer.bind(KeyChord::new("enter", Modifiers::none()), Command::Execute);
    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);
    layer.bind(KeyChord::new("/", Modifiers::none()), Command::FocusSearch);

    layer
}

fn text_input_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::TextInput);

    layer.bind(
        KeyChord::new("n", Modifiers::primary()),
        Command::NewQueryTab,
    );

    // Save must keep working while a text buffer owns the keyboard: the S3
    // object editors report `ContextId::TextInput`, which has no parent
    // layer, so without these bindings Ctrl/Cmd+S is silently dropped.
    layer.bind(KeyChord::new("s", Modifiers::primary()), Command::SaveQuery);
    layer.bind(
        KeyChord::new("s", Modifiers::primary_shift()),
        Command::SaveFileAs,
    );

    // Escape exits text input mode
    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);

    layer
}

fn context_bar_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::ContextBar);

    // Commands that should pass through to the workspace/document.
    layer.bind(
        KeyChord::new("n", Modifiers::primary()),
        Command::NewQueryTab,
    );
    layer.bind(
        KeyChord::new("enter", Modifiers::primary()),
        Command::RunQuery,
    );
    layer.bind(
        KeyChord::new("enter", Modifiers::primary_shift()),
        Command::RunQueryInNewTab,
    );
    layer.bind(
        KeyChord::new("w", Modifiers::primary()),
        Command::CloseCurrentTab,
    );
    layer.bind(KeyChord::new("s", Modifiers::primary()), Command::SaveQuery);
    layer.bind(
        KeyChord::new("s", Modifiers::primary_shift()),
        Command::SaveFileAs,
    );

    // Navigate between dropdowns
    layer.bind(KeyChord::new("h", Modifiers::none()), Command::FocusLeft);
    layer.bind(KeyChord::new("left", Modifiers::none()), Command::FocusLeft);
    layer.bind(KeyChord::new("l", Modifiers::none()), Command::FocusRight);
    layer.bind(
        KeyChord::new("right", Modifiers::none()),
        Command::FocusRight,
    );

    // Navigate items within an open dropdown
    layer.bind(KeyChord::new("j", Modifiers::none()), Command::SelectNext);
    layer.bind(
        KeyChord::new("down", Modifiers::none()),
        Command::SelectNext,
    );
    layer.bind(KeyChord::new("k", Modifiers::none()), Command::SelectPrev);
    layer.bind(KeyChord::new("up", Modifiers::none()), Command::SelectPrev);

    // Open/select dropdown
    layer.bind(KeyChord::new("enter", Modifiers::none()), Command::Execute);

    // Return to editor
    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);
    layer.bind(KeyChord::new("j", Modifiers::ctrl()), Command::FocusDown);

    // C-k stays in context bar (no-op)
    layer.bind(KeyChord::new("k", Modifiers::ctrl()), Command::FocusUp);

    // Ctrl+h/l also navigate between dropdowns
    layer.bind(KeyChord::new("h", Modifiers::ctrl()), Command::FocusLeft);
    layer.bind(KeyChord::new("l", Modifiers::ctrl()), Command::FocusRight);

    // The editor's toolbar, as a menu: the context bar is the editor's
    // chrome, where letters are free (the text area keeps them for typing).
    layer.bind(
        KeyChord::new("m", Modifiers::none()),
        Command::OpenPaneActions,
    );
    layer.bind(
        KeyChord::new("f10", Modifiers::shift()),
        Command::OpenPaneActions,
    );

    layer
}

fn audit_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::Audit);

    // Panel navigation (Ctrl+hjkl) — identical to Results layer.
    layer.bind(KeyChord::new("h", Modifiers::ctrl()), Command::FocusLeft);
    layer.bind(KeyChord::new("j", Modifiers::ctrl()), Command::FocusDown);
    layer.bind(KeyChord::new("k", Modifiers::ctrl()), Command::FocusUp);
    layer.bind(KeyChord::new("l", Modifiers::ctrl()), Command::FocusRight);

    // Focus the search/filter toolbar.
    layer.bind(KeyChord::new("f", Modifiers::none()), Command::FocusToolbar);
    layer.bind(KeyChord::new("/", Modifiers::none()), Command::FocusSearch);

    // Toolbar item navigation (h/l without ctrl) — only consumed by
    // dispatch_command when the filter bar is in Navigating mode.
    layer.bind(KeyChord::new("h", Modifiers::none()), Command::ColumnLeft);
    layer.bind(
        KeyChord::new("left", Modifiers::none()),
        Command::ColumnLeft,
    );
    layer.bind(KeyChord::new("l", Modifiers::none()), Command::ColumnRight);
    layer.bind(
        KeyChord::new("right", Modifiers::none()),
        Command::ColumnRight,
    );

    // Row navigation — same bindings as Results and Sidebar.
    layer.bind(KeyChord::new("j", Modifiers::none()), Command::SelectNext);
    layer.bind(
        KeyChord::new("down", Modifiers::none()),
        Command::SelectNext,
    );
    layer.bind(KeyChord::new("k", Modifiers::none()), Command::SelectPrev);
    layer.bind(KeyChord::new("up", Modifiers::none()), Command::SelectPrev);

    layer.bind(KeyChord::new("g", Modifiers::none()), Command::SelectFirst);
    layer.bind(
        KeyChord::new("home", Modifiers::none()),
        Command::SelectFirst,
    );
    layer.bind(KeyChord::new("g", Modifiers::shift()), Command::SelectLast);
    layer.bind(KeyChord::new("end", Modifiers::none()), Command::SelectLast);

    layer.bind(KeyChord::new("d", Modifiers::ctrl()), Command::PageDown);
    layer.bind(
        KeyChord::new("pagedown", Modifiers::none()),
        Command::PageDown,
    );
    layer.bind(KeyChord::new("u", Modifiers::ctrl()), Command::PageUp);
    layer.bind(KeyChord::new("pageup", Modifiers::none()), Command::PageUp);

    // Pagination between pages.
    layer.bind(
        KeyChord::new("]", Modifiers::none()),
        Command::ResultsNextPage,
    );
    layer.bind(
        KeyChord::new("[", Modifiers::none()),
        Command::ResultsPrevPage,
    );

    // Expand/collapse the selected row.
    layer.bind(KeyChord::new("enter", Modifiers::none()), Command::Execute);
    layer.bind(
        KeyChord::new("space", Modifiers::none()),
        Command::ExpandCollapse,
    );

    // Context menu.
    layer.bind(
        KeyChord::new("m", Modifiers::none()),
        Command::OpenContextMenu,
    );
    layer.bind(
        KeyChord::new("f10", Modifiers::shift()),
        Command::OpenContextMenu,
    );

    // Refresh.
    layer.bind(
        KeyChord::new("r", Modifiers::none()),
        Command::RefreshSchema,
    );

    // Export menu (CSV / JSON), driven by the context menu keys once open.
    layer.bind(
        KeyChord::new("e", Modifiers::primary()),
        Command::ExportResults,
    );

    // Table / chart view of the internal audit log.
    layer.bind(KeyChord::new("l", Modifiers::alt()), Command::NextPanelTab);
    layer.bind(KeyChord::new("h", Modifiers::alt()), Command::PrevPanelTab);

    // Dismiss / exit toolbar navigation.
    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);

    layer
}

/// The schema diagram resolves every keystroke through this layer from its own
/// key handler (see `SchemaVizDocument`), and swallows the keystroke whether
/// or not it resolves, so the workspace never takes focus away from the
/// diagram.
fn schema_viz_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::SchemaViz);

    // Zoom. `+` and `=` share a key on common layouts, so both zoom in with
    // or without Shift.
    for key in ["+", "="] {
        layer.bind(KeyChord::new(key, Modifiers::none()), Command::ZoomIn);
        layer.bind(KeyChord::new(key, Modifiers::shift()), Command::ZoomIn);
    }
    layer.bind(KeyChord::new("-", Modifiers::none()), Command::ZoomOut);

    // Layout
    layer.bind(
        KeyChord::new("r", Modifiers::none()),
        Command::LayoutLeftRight,
    );
    layer.bind(
        KeyChord::new("s", Modifiers::none()),
        Command::LayoutSnowflake,
    );
    layer.bind(
        KeyChord::new("c", Modifiers::none()),
        Command::LayoutCompact,
    );

    // Each direction pans with the bare key, selects the nearest table with
    // Shift, and moves the selected table with Alt.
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
            layer.bind(KeyChord::new(key, Modifiers::none()), pan);
            layer.bind(KeyChord::new(key, Modifiers::shift()), select_table);
            layer.bind(KeyChord::new(key, Modifiers::alt()), move_table);
        }
    }

    // Edit mode of the schema designer. `e` switches between View and Edit;
    // the rest only act in Edit mode and say why when they cannot.
    for (key, modifiers, command) in [
        ("e", Modifiers::none(), Command::SchemaToggleEdit),
        ("n", Modifiers::none(), Command::SchemaAddTable),
        ("a", Modifiers::none(), Command::SchemaAddColumn),
        ("f", Modifiers::none(), Command::SchemaForeignKey),
        ("d", Modifiers::shift(), Command::SchemaDiscardChanges),
        ("z", Modifiers::ctrl(), Command::Undo),
        // Opens the Review panel; with it open, applies what it lists.
        ("enter", Modifiers::ctrl(), Command::SchemaReviewChanges),
        ("g", Modifiers::none(), Command::SchemaReviewGroupBy),
        // Find a table by name and focus it, in View and Edit.
        ("/", Modifiers::none(), Command::SchemaFindTable),
        ("enter", Modifiers::none(), Command::Execute),
        // Into the inspector of the selected table; Ctrl+H comes back.
        ("l", Modifiers::ctrl(), Command::FocusRight),
    ] {
        layer.bind(KeyChord::new(key, modifiers), command);
    }

    // Context menu
    layer.bind(
        KeyChord::new("m", Modifiers::none()),
        Command::OpenContextMenu,
    );

    // Close the context menu, or clear the table selection.
    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);

    layer
}

/// Keys of the document tree (document databases and JSON values).
///
/// The tree handles these as its own GPUI actions inside its own key
/// context, which keeps the precedence it has always had over the window
/// root. The text inputs nested in it (search box, inline value editor)
/// keep their typed keys: only Escape and Ctrl+F reach the tree from them.
fn document_tree_layer() -> KeymapLayer {
    const OUTSIDE_FIELDS: &str = "DocumentTree && !Input";

    let mut layer = KeymapLayer::new(ContextId::DocumentTree);

    let chord = |key: &str, modifiers: Modifiers| KeySequence::from(KeyChord::new(key, modifiers));

    for (keys, command) in [
        // Cursor movement
        (chord("up", Modifiers::none()), Command::SelectPrev),
        (chord("k", Modifiers::none()), Command::SelectPrev),
        (chord("down", Modifiers::none()), Command::SelectNext),
        (chord("j", Modifiers::none()), Command::SelectNext),
        // Collapse / go to parent, and expand / go to first child.
        (chord("left", Modifiers::none()), Command::ColumnLeft),
        (chord("h", Modifiers::none()), Command::ColumnLeft),
        (chord("right", Modifiers::none()), Command::ColumnRight),
        (chord("l", Modifiers::none()), Command::ColumnRight),
        (chord("home", Modifiers::none()), Command::SelectFirst),
        (chord("g", Modifiers::none()), Command::SelectFirst),
        (chord("end", Modifiers::none()), Command::SelectLast),
        (chord("g", Modifiers::shift()), Command::SelectLast),
        (chord("pageup", Modifiers::none()), Command::PageUp),
        (chord("u", Modifiers::ctrl()), Command::PageUp),
        (chord("pagedown", Modifiers::none()), Command::PageDown),
        (chord("d", Modifiers::ctrl()), Command::PageDown),
        // Node actions
        (chord("space", Modifiers::none()), Command::ExpandCollapse),
        (chord("enter", Modifiers::none()), Command::Execute),
        (chord("f2", Modifiers::none()), Command::Execute),
        (chord("e", Modifiers::none()), Command::PreviewDocument),
        (chord("delete", Modifiers::none()), Command::Delete),
        (sequence("d d"), Command::Delete),
        (chord("t", Modifiers::none()), Command::CycleDocumentView),
        (chord("r", Modifiers::none()), Command::ToggleRawView),
        // Search
        (chord("/", Modifiers::none()), Command::FocusSearch),
        (chord("n", Modifiers::none()), Command::NextMatch),
        (chord("n", Modifiers::shift()), Command::PrevMatch),
    ] {
        layer.bind_with_predicate(keys, command, OUTSIDE_FIELDS);
    }

    // Also from the search field: Ctrl+F reopens it, Escape closes it.
    layer.bind(KeyChord::new("f", Modifiers::ctrl()), Command::FocusSearch);
    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);

    layer
}

/// Keys of a dropdown or multi-select. A window root reports this context
/// while its owner drives an open dropdown (the key-value new key dialog);
/// a dropdown focused from the keyboard carries it on itself and answers the
/// keys directly, passing on the ones it has no use for.
fn dropdown_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::Dropdown);

    layer.bind(
        KeyChord::new("n", Modifiers::primary()),
        Command::NewQueryTab,
    );

    // Navigation within dropdown
    layer.bind(KeyChord::new("j", Modifiers::none()), Command::SelectNext);
    layer.bind(
        KeyChord::new("down", Modifiers::none()),
        Command::SelectNext,
    );

    layer.bind(KeyChord::new("k", Modifiers::none()), Command::SelectPrev);
    layer.bind(KeyChord::new("up", Modifiers::none()), Command::SelectPrev);

    layer.bind(KeyChord::new("enter", Modifiers::none()), Command::Execute);
    // Opens a closed dropdown, confirms an open one, and toggles the
    // highlighted item of a multi-select.
    layer.bind(
        KeyChord::new("space", Modifiers::none()),
        Command::ExpandCollapse,
    );
    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);
    layer.bind(KeyChord::new("s", Modifiers::none()), Command::SaveQuery);

    layer
}

/// Keys of the data table grid (results, table documents, audit rows).
///
/// The table handles these as its own GPUI actions in its `DataTable` key
/// context, below the window root, and never while an inline cell editor or
/// another input inside it has focus.
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn data_table_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::DataTable);

    // Navigation
    layer.bind(KeyChord::new("up", Modifiers::none()), Command::SelectPrev);
    layer.bind(
        KeyChord::new("down", Modifiers::none()),
        Command::SelectNext,
    );
    layer.bind(
        KeyChord::new("left", Modifiers::none()),
        Command::ColumnLeft,
    );
    layer.bind(
        KeyChord::new("right", Modifiers::none()),
        Command::ColumnRight,
    );
    layer.bind(KeyChord::new("k", Modifiers::none()), Command::SelectPrev);
    layer.bind(KeyChord::new("j", Modifiers::none()), Command::SelectNext);
    layer.bind(KeyChord::new("h", Modifiers::none()), Command::ColumnLeft);
    layer.bind(KeyChord::new("l", Modifiers::none()), Command::ColumnRight);

    // Extend the selection
    layer.bind(
        KeyChord::new("up", Modifiers::shift()),
        Command::ExtendSelectPrev,
    );
    layer.bind(
        KeyChord::new("down", Modifiers::shift()),
        Command::ExtendSelectNext,
    );
    layer.bind(
        KeyChord::new("left", Modifiers::shift()),
        Command::ExtendSelectLeft,
    );
    layer.bind(
        KeyChord::new("right", Modifiers::shift()),
        Command::ExtendSelectRight,
    );

    // Row and table edges
    layer.bind(
        KeyChord::new("home", Modifiers::none()),
        Command::MoveToRowStart,
    );
    layer.bind(
        KeyChord::new("end", Modifiers::none()),
        Command::MoveToRowEnd,
    );
    layer.bind(
        KeyChord::new("home", Modifiers::ctrl()),
        Command::SelectFirst,
    );
    layer.bind(KeyChord::new("end", Modifiers::ctrl()), Command::SelectLast);
    layer.bind(
        KeyChord::new("home", Modifiers::shift()),
        Command::ExtendSelectRowStart,
    );
    layer.bind(
        KeyChord::new("end", Modifiers::shift()),
        Command::ExtendSelectRowEnd,
    );
    layer.bind(
        KeyChord::new("home", Modifiers::ctrl_shift()),
        Command::ExtendSelectFirst,
    );
    layer.bind(
        KeyChord::new("end", Modifiers::ctrl_shift()),
        Command::ExtendSelectLast,
    );

    // The system-standard commands use the primary modifier (Cmd on macOS,
    // Ctrl elsewhere); binding the literal Ctrl chord too would shadow the
    // editor's interrupt semantics on macOS.
    layer.bind(KeyChord::new("a", Modifiers::primary()), Command::SelectAll);
    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);

    // Copy
    layer.bind(
        KeyChord::new("c", Modifiers::primary()),
        Command::ResultsCopyCell,
    );
    layer.bind(sequence("y y"), Command::ResultsCopyCell);
    layer.bind(sequence("shift+y shift+y"), Command::ResultsCopyRow);

    // Edit
    layer.bind(KeyChord::new("enter", Modifiers::none()), Command::Execute);
    layer.bind(KeyChord::new("f2", Modifiers::none()), Command::Execute);
    layer.bind(
        KeyChord::new("enter", Modifiers::primary()),
        Command::SaveRow,
    );
    // Commit (Ctrl+S / Cmd+S) saves every staged edit, as Save does.
    layer.bind(KeyChord::new("s", Modifiers::primary()), Command::SaveRow);

    // Row operations (vim-style)
    layer.bind(sequence("d d"), Command::ResultsDeleteRow);
    layer.bind(
        KeyChord::new("delete", Modifiers::none()),
        Command::ResultsDeleteRow,
    );
    layer.bind(sequence("a a"), Command::ResultsAddRow);
    layer.bind(sequence("shift+a shift+a"), Command::ResultsDuplicateRow);
    // "N" for NULL, literal Ctrl on every platform: Cmd+N on macOS is New
    // Query Tab.
    layer.bind(
        KeyChord::new("n", Modifiers::ctrl()),
        Command::ResultsSetNull,
    );
    // The literal / expression editor toggle. Ctrl+E and Ctrl+Shift+E belong
    // to the input component and the export menu, so it takes Ctrl+Shift+I.
    // It also works inside the cell input, to flip an open editor.
    layer.bind_with_predicate(
        KeyChord::new("i", Modifiers::ctrl_shift()),
        Command::ResultsToggleExpression,
        "DataTable",
    );

    // Undo / redo: the standard primary chords plus the vim-style `u` and
    // `ctrl-r`, kept literal as familiar editor aliases.
    layer.bind(KeyChord::new("u", Modifiers::none()), Command::Undo);
    layer.bind(KeyChord::new("z", Modifiers::primary()), Command::Undo);
    layer.bind(KeyChord::new("r", Modifiers::ctrl()), Command::Redo);
    layer.bind(
        KeyChord::new("z", Modifiers::primary_shift()),
        Command::Redo,
    );

    // Document grids: `e` expands an object column in place, Backspace
    // leaves a nested value. Relational grids ignore both.
    layer.bind(
        KeyChord::new("e", Modifiers::none()),
        Command::ToggleColumnGroup,
    );
    layer.bind(
        KeyChord::new("backspace", Modifiers::none()),
        Command::StepOut,
    );

    layer
}

/// Keys of every text input and code editor buffer, on top of the editing
/// keys the input component binds itself.
fn input_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::Input);

    // Vim-style aliases for the input's own Down / Up, which also move
    // through an open completion menu. The code editor leaves them to the
    // Editor layer's pane navigation and steps its menus itself.
    layer.bind_with_predicate(
        KeyChord::new("j", Modifiers::ctrl()),
        Command::SelectNext,
        "Input && !CodeEditor",
    );
    layer.bind_with_predicate(
        KeyChord::new("k", Modifiers::ctrl()),
        Command::SelectPrev,
        "Input && !CodeEditor",
    );

    // The input component binds Ctrl+H to its replace panel at this depth.
    // Inside the code editor, and its find panel, it moves focus left like
    // everywhere else; replace moves to Ctrl+Shift+H (see `init_keymap`).
    layer.bind_with_predicate(
        KeyChord::new("h", Modifiers::ctrl()),
        Command::FocusLeft,
        "CodeEditor > Input",
    );
    layer.bind(
        KeyChord::new("space", Modifiers::ctrl()),
        Command::TriggerCompletion,
    );

    // The input binds the primary modifier + Enter to a newline; binding the
    // run chords here, at the input's own depth and after it, lets them run
    // the query instead.
    layer.bind(
        KeyChord::new("enter", Modifiers::primary()),
        Command::RunQuery,
    );
    layer.bind(
        KeyChord::new("enter", Modifiers::primary_shift()),
        Command::RunQueryInNewTab,
    );

    // The input binds only Ctrl+Y as redo on Linux and Windows (macOS
    // already has Cmd+Shift+Z); Ctrl+Shift+Z is the redo most editors pair
    // with Ctrl+Z.
    #[cfg(not(target_os = "macos"))]
    layer.bind(KeyChord::new("z", Modifiers::ctrl_shift()), Command::Redo);

    layer
}

/// Keys of every modal dialog: Escape cancels, Enter confirms, and a modal
/// with a scrolling body scrolls with the arrows, Page Up/Down, Home and
/// End. A modal left without a handler lets the key through to the context
/// below it.
fn modal_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::Modal);

    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);
    layer.bind(KeyChord::new("enter", Modifiers::none()), Command::Execute);

    layer.bind(KeyChord::new("up", Modifiers::none()), Command::SelectPrev);
    layer.bind(
        KeyChord::new("down", Modifiers::none()),
        Command::SelectNext,
    );
    layer.bind(KeyChord::new("pageup", Modifiers::none()), Command::PageUp);
    layer.bind(
        KeyChord::new("pagedown", Modifiers::none()),
        Command::PageDown,
    );
    layer.bind(
        KeyChord::new("home", Modifiers::none()),
        Command::SelectFirst,
    );
    layer.bind(KeyChord::new("end", Modifiers::none()), Command::SelectLast);

    layer
}

/// The SQL preview and the dialogs that share its context: Escape closes,
/// Enter runs the primary action, j / k and the arrows scroll the content a
/// line, Page Up / Page Down a page, and the primary modifier + C copies the
/// preview. The letters stay with a focused text field inside the dialog.
fn sql_preview_modal_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::SqlPreviewModal);

    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);
    layer.bind(KeyChord::new("enter", Modifiers::none()), Command::Execute);

    layer.bind(KeyChord::new("j", Modifiers::none()), Command::SelectNext);
    layer.bind(
        KeyChord::new("down", Modifiers::none()),
        Command::SelectNext,
    );
    layer.bind(KeyChord::new("k", Modifiers::none()), Command::SelectPrev);
    layer.bind(KeyChord::new("up", Modifiers::none()), Command::SelectPrev);
    layer.bind(
        KeyChord::new("pagedown", Modifiers::none()),
        Command::PageDown,
    );
    layer.bind(KeyChord::new("pageup", Modifiers::none()), Command::PageUp);

    layer.bind(
        KeyChord::new("c", Modifiers::primary()),
        Command::CopyPreview,
    );

    layer
}

/// The cell editor modal: Escape closes it (a focused editor only lets
/// Escape through when it has nothing of its own to cancel) and the primary
/// modifier + S saves the value.
fn cell_editor_modal_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::CellEditorModal);

    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);
    layer.bind(KeyChord::new("s", Modifiers::primary()), Command::SaveQuery);

    layer
}

/// The document preview modal, with the same keys as the cell editor.
fn document_preview_modal_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::DocumentPreviewModal);

    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);
    layer.bind(KeyChord::new("s", Modifiers::primary()), Command::SaveQuery);

    layer
}

/// Keys of a side panel the keyboard moved into from its document (the
/// value panel, row inspector, document panel and query builder): Ctrl+H or
/// Escape go back to the document, J and K scroll, Enter edits the value
/// panel's text, M opens the document's menu, whose Toolbar entry lists the
/// panel's buttons.
fn inspector_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::Inspector);

    layer.bind(KeyChord::new("h", Modifiers::ctrl()), Command::FocusLeft);
    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);
    layer.bind(KeyChord::new("enter", Modifiers::none()), Command::Execute);

    layer.bind(KeyChord::new("j", Modifiers::none()), Command::SelectNext);
    layer.bind(
        KeyChord::new("down", Modifiers::none()),
        Command::SelectNext,
    );
    layer.bind(KeyChord::new("k", Modifiers::none()), Command::SelectPrev);
    layer.bind(KeyChord::new("up", Modifiers::none()), Command::SelectPrev);
    layer.bind(KeyChord::new("d", Modifiers::ctrl()), Command::PageDown);
    layer.bind(
        KeyChord::new("pagedown", Modifiers::none()),
        Command::PageDown,
    );
    layer.bind(KeyChord::new("u", Modifiers::ctrl()), Command::PageUp);
    layer.bind(KeyChord::new("pageup", Modifiers::none()), Command::PageUp);
    layer.bind(KeyChord::new("g", Modifiers::none()), Command::SelectFirst);
    layer.bind(
        KeyChord::new("home", Modifiers::none()),
        Command::SelectFirst,
    );
    layer.bind(KeyChord::new("g", Modifiers::shift()), Command::SelectLast);
    layer.bind(KeyChord::new("end", Modifiers::none()), Command::SelectLast);

    layer.bind(
        KeyChord::new("m", Modifiers::none()),
        Command::OpenContextMenu,
    );
    layer.bind(
        KeyChord::new("f10", Modifiers::shift()),
        Command::OpenContextMenu,
    );

    layer
}

/// Keys of the schema designer's table inspector once the keyboard moved into
/// it: J / K move between rows, Tab and Shift+Tab between the cells of a row,
/// Enter edits the cell (and stages it), Space toggles the cell's switch, A
/// adds a column, C a constraint, D or Delete drops the row and U reverts it.
/// The default predicate keeps these letters out of a text field or a
/// dropdown; Escape ends an edit or leaves the inspector.
fn schema_inspector_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::SchemaInspector);

    for (key, modifiers, command) in [
        ("h", Modifiers::ctrl(), Command::FocusLeft),
        ("escape", Modifiers::none(), Command::Cancel),
        ("enter", Modifiers::none(), Command::Execute),
        ("j", Modifiers::none(), Command::SelectNext),
        ("down", Modifiers::none(), Command::SelectNext),
        ("k", Modifiers::none(), Command::SelectPrev),
        ("up", Modifiers::none(), Command::SelectPrev),
        ("tab", Modifiers::none(), Command::ColumnRight),
        ("tab", Modifiers::shift(), Command::ColumnLeft),
        ("space", Modifiers::none(), Command::ExpandCollapse),
        ("a", Modifiers::none(), Command::SchemaAddColumn),
        ("c", Modifiers::none(), Command::SchemaAddConstraint),
        ("r", Modifiers::none(), Command::SchemaRenameTable),
        ("d", Modifiers::none(), Command::Delete),
        ("delete", Modifiers::none(), Command::Delete),
        ("u", Modifiers::none(), Command::SchemaRevertRow),
        ("z", Modifiers::ctrl(), Command::Undo),
        ("enter", Modifiers::ctrl(), Command::SchemaReviewChanges),
    ] {
        layer.bind(KeyChord::new(key, modifiers), command);
    }

    layer
}

/// Keys of a query builder rail (SQL or document) once the keyboard moved
/// into it: J and K move between its rows, H and L between the fields of a
/// row, Enter or I work the field (type in it, open its list, press it),
/// Space toggles the row's switch, A and Shift+A add an entry or a group, X
/// or D remove the row, Shift+J / Shift+K move it (document sort keys), M
/// lists every action of the rail, Alt+H / Alt+L switch its mode. The
/// default predicate keeps these letters out of a text field or a dropdown
/// inside the rail; Escape, Ctrl+H and the chords work from those too.
fn builder_rail_layer(context: ContextId) -> KeymapLayer {
    let mut layer = KeymapLayer::new(context);

    let from_fields = match context {
        ContextId::QueryBuilder => "QueryBuilder && !Modal",
        _ => "DocumentBuilder && !Modal",
    };
    // On macOS Option+letter types a character, so there the fields keep it.
    let mode_predicate = if cfg!(target_os = "macos") {
        context.default_predicate()
    } else {
        from_fields
    };

    layer.bind_with_predicate(
        KeyChord::new("escape", Modifiers::none()),
        Command::Cancel,
        from_fields,
    );
    layer.bind_with_predicate(
        KeyChord::new("h", Modifiers::ctrl()),
        Command::FocusLeft,
        from_fields,
    );
    layer.bind_with_predicate(
        KeyChord::new("enter", Modifiers::primary()),
        Command::RunQuery,
        from_fields,
    );
    layer.bind_with_predicate(
        KeyChord::new("s", Modifiers::primary()),
        Command::SaveQuery,
        from_fields,
    );
    layer.bind_with_predicate(
        KeyChord::new("l", Modifiers::alt()),
        Command::NextPanelTab,
        mode_predicate,
    );
    layer.bind_with_predicate(
        KeyChord::new("h", Modifiers::alt()),
        Command::PrevPanelTab,
        mode_predicate,
    );

    layer.bind(KeyChord::new("j", Modifiers::none()), Command::SelectNext);
    layer.bind(
        KeyChord::new("down", Modifiers::none()),
        Command::SelectNext,
    );
    layer.bind(KeyChord::new("k", Modifiers::none()), Command::SelectPrev);
    layer.bind(KeyChord::new("up", Modifiers::none()), Command::SelectPrev);
    layer.bind(KeyChord::new("g", Modifiers::none()), Command::SelectFirst);
    layer.bind(
        KeyChord::new("home", Modifiers::none()),
        Command::SelectFirst,
    );
    layer.bind(KeyChord::new("g", Modifiers::shift()), Command::SelectLast);
    layer.bind(KeyChord::new("end", Modifiers::none()), Command::SelectLast);
    layer.bind(KeyChord::new("d", Modifiers::ctrl()), Command::PageDown);
    layer.bind(
        KeyChord::new("pagedown", Modifiers::none()),
        Command::PageDown,
    );
    layer.bind(KeyChord::new("u", Modifiers::ctrl()), Command::PageUp);
    layer.bind(KeyChord::new("pageup", Modifiers::none()), Command::PageUp);

    layer.bind(KeyChord::new("h", Modifiers::none()), Command::ColumnLeft);
    layer.bind(
        KeyChord::new("left", Modifiers::none()),
        Command::ColumnLeft,
    );
    layer.bind(KeyChord::new("l", Modifiers::none()), Command::ColumnRight);
    layer.bind(
        KeyChord::new("right", Modifiers::none()),
        Command::ColumnRight,
    );

    layer.bind(KeyChord::new("enter", Modifiers::none()), Command::Execute);
    layer.bind(KeyChord::new("i", Modifiers::none()), Command::Execute);
    layer.bind(
        KeyChord::new("space", Modifiers::none()),
        Command::ExpandCollapse,
    );
    layer.bind(KeyChord::new("a", Modifiers::none()), Command::AddItem);
    layer.bind(KeyChord::new("a", Modifiers::shift()), Command::AddGroup);
    layer.bind(KeyChord::new("x", Modifiers::none()), Command::Delete);
    layer.bind(KeyChord::new("d", Modifiers::none()), Command::Delete);
    layer.bind(
        KeyChord::new("k", Modifiers::shift()),
        Command::MoveSelectedUp,
    );
    layer.bind(
        KeyChord::new("j", Modifiers::shift()),
        Command::MoveSelectedDown,
    );

    layer.bind(
        KeyChord::new("m", Modifiers::none()),
        Command::OpenPaneActions,
    );
    layer.bind(
        KeyChord::new("f10", Modifiers::shift()),
        Command::OpenPaneActions,
    );

    layer
}

/// Keys a chart document and a dashboard share: Ctrl+H/J/K/L leave the
/// pane (also from a focused control inside it), [ and ] step the time range,
/// F5 re-runs, M and Shift+F10 list the pane's actions.
fn bind_chart_pane_keys(layer: &mut KeymapLayer, from_controls: &'static str) {
    for (key, command) in [
        ("h", Command::FocusLeft),
        ("j", Command::FocusDown),
        ("k", Command::FocusUp),
        ("l", Command::FocusRight),
    ] {
        layer.bind_with_predicate(
            KeyChord::new(key, Modifiers::ctrl()),
            command,
            from_controls,
        );
    }

    layer.bind(
        KeyChord::new("]", Modifiers::none()),
        Command::NextTimeRange,
    );
    layer.bind(
        KeyChord::new("[", Modifiers::none()),
        Command::PrevTimeRange,
    );
    layer.bind(
        KeyChord::new("f5", Modifiers::none()),
        Command::RefreshSchema,
    );
    layer.bind(
        KeyChord::new("m", Modifiers::none()),
        Command::OpenPaneActions,
    );
    layer.bind(
        KeyChord::new("f10", Modifiers::shift()),
        Command::OpenPaneActions,
    );
}

/// Keys of a chart document (and of a chart panel a dashboard entered, and
/// of a dashboard panel's Configure popover, which carries the context):
/// H and L move the highlighted point, J and K the series (or the rows of an
/// open axis picker), G and Shift+G jump to the first and last point, Enter
/// picks the picker row, Space toggles a Y column or hides the focused
/// series, Escape closes the picker or clears the point, Alt+H / Alt+L switch
/// the chart kind and Ctrl/Cmd+S saves.
fn chart_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::Chart);

    bind_chart_pane_keys(&mut layer, "Chart && !Modal");

    layer.bind(KeyChord::new("escape", Modifiers::none()), Command::Cancel);

    for (keys, command) in [
        (["h", "left"], Command::ColumnLeft),
        (["l", "right"], Command::ColumnRight),
        (["j", "down"], Command::SelectNext),
        (["k", "up"], Command::SelectPrev),
        (["g", "home"], Command::SelectFirst),
    ] {
        for key in keys {
            layer.bind(KeyChord::new(key, Modifiers::none()), command);
        }
    }
    layer.bind(KeyChord::new("g", Modifiers::shift()), Command::SelectLast);
    layer.bind(KeyChord::new("end", Modifiers::none()), Command::SelectLast);

    layer.bind(KeyChord::new("enter", Modifiers::none()), Command::Execute);
    layer.bind(
        KeyChord::new("space", Modifiers::none()),
        Command::ExpandCollapse,
    );
    layer.bind(KeyChord::new("l", Modifiers::alt()), Command::NextPanelTab);
    layer.bind(KeyChord::new("h", Modifiers::alt()), Command::PrevPanelTab);
    layer.bind(KeyChord::new("s", Modifiers::primary()), Command::SaveQuery);

    layer
}

/// Keys of a dashboard's panel grid: hjkl and the arrows select a panel,
/// Enter or I open it (its chart or table takes the keys until Escape), C
/// configures it, R or F2 renames it, X or Delete removes it, Space folds a
/// divider's section, A adds a panel, Shift+hjkl moves the panel and
/// Alt+Shift+hjkl resizes it, Alt+H / Alt+L switch View and Edit.
fn dashboard_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::Dashboard);

    bind_chart_pane_keys(&mut layer, "Dashboard && !Modal");

    for (keys, command) in [
        (["h", "left"], Command::ColumnLeft),
        (["l", "right"], Command::ColumnRight),
        (["j", "down"], Command::SelectNext),
        (["k", "up"], Command::SelectPrev),
        (["g", "home"], Command::SelectFirst),
        (["enter", "i"], Command::Execute),
        (["r", "f2"], Command::Rename),
        (["x", "delete"], Command::Delete),
    ] {
        for key in keys {
            layer.bind(KeyChord::new(key, Modifiers::none()), command);
        }
    }
    layer.bind(KeyChord::new("g", Modifiers::shift()), Command::SelectLast);
    layer.bind(KeyChord::new("end", Modifiers::none()), Command::SelectLast);

    layer.bind(
        KeyChord::new("c", Modifiers::none()),
        Command::ConfigurePanel,
    );
    layer.bind(KeyChord::new("a", Modifiers::none()), Command::AddItem);
    layer.bind(
        KeyChord::new("space", Modifiers::none()),
        Command::ExpandCollapse,
    );
    layer.bind(KeyChord::new("l", Modifiers::alt()), Command::NextPanelTab);
    layer.bind(KeyChord::new("h", Modifiers::alt()), Command::PrevPanelTab);

    let alt_shift = Modifiers {
        alt: true,
        shift: true,
        ..Modifiers::none()
    };

    for (keys, move_command, resize_command) in [
        (
            ["h", "left"],
            Command::MovePanelLeft,
            Command::ResizePanelNarrower,
        ),
        (
            ["l", "right"],
            Command::MovePanelRight,
            Command::ResizePanelWider,
        ),
        (
            ["k", "up"],
            Command::MovePanelUp,
            Command::ResizePanelShorter,
        ),
        (
            ["j", "down"],
            Command::MovePanelDown,
            Command::ResizePanelTaller,
        ),
    ] {
        for key in keys {
            layer.bind(KeyChord::new(key, Modifiers::shift()), move_command);
            layer.bind(KeyChord::new(key, alt_shift), resize_command);
        }
    }

    layer
}

/// Keys of a dashboard's Add Panel dialog, carried by the dialog itself:
/// Alt+H / Alt+L switch its tabs (also from its text fields, except on macOS
/// where Option+letter types a character), and outside the text fields J / K
/// and G / Shift+G move through the focused list, H / L switch between the
/// metric tab's namespace and metric lists, Space toggles or picks the row
/// and / goes to the search. The arrows, Enter and Escape are the dialog's
/// own keys.
fn add_panel_picker_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::AddPanelPicker);

    let tab_predicate = if cfg!(target_os = "macos") {
        ContextId::AddPanelPicker.default_predicate()
    } else {
        "AddPanelPicker"
    };
    layer.bind_with_predicate(
        KeyChord::new("l", Modifiers::alt()),
        Command::NextPanelTab,
        tab_predicate,
    );
    layer.bind_with_predicate(
        KeyChord::new("h", Modifiers::alt()),
        Command::PrevPanelTab,
        tab_predicate,
    );

    layer.bind(KeyChord::new("j", Modifiers::none()), Command::SelectNext);
    layer.bind(KeyChord::new("k", Modifiers::none()), Command::SelectPrev);
    layer.bind(KeyChord::new("g", Modifiers::none()), Command::SelectFirst);
    layer.bind(KeyChord::new("g", Modifiers::shift()), Command::SelectLast);
    layer.bind(KeyChord::new("h", Modifiers::none()), Command::ColumnLeft);
    layer.bind(KeyChord::new("l", Modifiers::none()), Command::ColumnRight);
    layer.bind(
        KeyChord::new("space", Modifiers::none()),
        Command::ExpandCollapse,
    );
    layer.bind(KeyChord::new("/", Modifiers::none()), Command::FocusSearch);

    layer
}

/// Window-level keys of the settings window. Sections handle their own
/// navigation keys below these.
/// Keys of the migration wizard. Each step handles the list and field keys
/// itself: J and K (or the arrows) move its cursor, H and L its field or tree,
/// Enter or I works the item under the cursor, Space toggles it and Shift+J /
/// Shift+K reorder a load-order row. Alt+L and Alt+H step the wizard forward
/// and back, Ctrl+Enter continues or starts the run, and M lists the footer
/// and step buttons. The step keys and Escape also work from a text field.
fn migrate_wizard_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::MigrateWizard);

    for (key, command) in [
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
        ("m", Command::OpenPaneActions),
    ] {
        layer.bind(KeyChord::new(key, Modifiers::none()), command);
    }

    layer.bind(
        KeyChord::new("k", Modifiers::shift()),
        Command::MoveSelectedUp,
    );
    layer.bind(
        KeyChord::new("j", Modifiers::shift()),
        Command::MoveSelectedDown,
    );
    layer.bind(
        KeyChord::new("f10", Modifiers::shift()),
        Command::OpenPaneActions,
    );

    // From a text field too; on macOS Option with a letter types a character,
    // so there the step keys stay out of the fields.
    let step_predicate = if cfg!(target_os = "macos") {
        "MigrateWizard && !Input && !Dropdown && !Modal"
    } else {
        "MigrateWizard && !Dropdown && !Modal"
    };
    layer.bind_with_predicate(
        KeyChord::new("l", Modifiers::alt()),
        Command::NextPanelTab,
        step_predicate,
    );
    layer.bind_with_predicate(
        KeyChord::new("h", Modifiers::alt()),
        Command::PrevPanelTab,
        step_predicate,
    );

    let from_field = "MigrateWizard && !Dropdown && !Modal";
    layer.bind_with_predicate(
        KeyChord::new("enter", Modifiers::primary()),
        Command::RunQuery,
        from_field,
    );
    layer.bind_with_predicate(
        KeyChord::new("escape", Modifiers::none()),
        Command::Cancel,
        from_field,
    );

    layer
}

/// Keys of the import wizard's configure step. J and K move the cursor over
/// its choices (the CSV delimiter and encoding, then each table's mapping
/// mode, target column and source column); H and L (or the arrows) pick the
/// previous or next delimiter and encoding. Enter, which the dialog hands to
/// its owner, picks the next delimiter or encoding, or opens the dropdown
/// under the cursor. The keys stay with a text field and an open dropdown.
fn import_wizard_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::ImportWizard);

    for (key, command) in [
        ("j", Command::SelectNext),
        ("k", Command::SelectPrev),
        ("h", Command::ColumnLeft),
        ("left", Command::ColumnLeft),
        ("l", Command::ColumnRight),
        ("right", Command::ColumnRight),
    ] {
        layer.bind(KeyChord::new(key, Modifiers::none()), command);
    }

    layer
}

/// Keys of the MCP approvals document: J and K move over the pending calls,
/// A approves the selected one and R rejects it with the typed reason, Enter
/// or I types the reason, and Escape brings the keyboard back from it.
fn mcp_approvals_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::McpApprovals);

    // Panel navigation, also from the reason field.
    for (key, command) in [
        ("h", Command::FocusLeft),
        ("j", Command::FocusDown),
        ("k", Command::FocusUp),
        ("l", Command::FocusRight),
    ] {
        layer.bind_with_predicate(
            KeyChord::new(key, Modifiers::ctrl()),
            command,
            "McpApprovals && !Modal",
        );
    }

    layer.bind(KeyChord::new("j", Modifiers::none()), Command::SelectNext);
    layer.bind(
        KeyChord::new("down", Modifiers::none()),
        Command::SelectNext,
    );
    layer.bind(KeyChord::new("k", Modifiers::none()), Command::SelectPrev);
    layer.bind(KeyChord::new("up", Modifiers::none()), Command::SelectPrev);
    layer.bind(KeyChord::new("g", Modifiers::none()), Command::SelectFirst);
    layer.bind(
        KeyChord::new("home", Modifiers::none()),
        Command::SelectFirst,
    );
    layer.bind(KeyChord::new("g", Modifiers::shift()), Command::SelectLast);
    layer.bind(KeyChord::new("end", Modifiers::none()), Command::SelectLast);

    #[cfg(feature = "mcp")]
    {
        layer.bind(
            KeyChord::new("a", Modifiers::none()),
            Command::ApproveExecution,
        );
        layer.bind(
            KeyChord::new("r", Modifiers::none()),
            Command::RejectExecution,
        );
    }

    layer.bind(KeyChord::new("enter", Modifiers::none()), Command::Execute);
    layer.bind(KeyChord::new("i", Modifiers::none()), Command::Execute);
    layer.bind_with_predicate(
        KeyChord::new("escape", Modifiers::none()),
        Command::Cancel,
        "McpApprovals && !Modal",
    );

    layer.bind(
        KeyChord::new("f5", Modifiers::none()),
        Command::RefreshSchema,
    );
    layer.bind(
        KeyChord::new("m", Modifiers::none()),
        Command::OpenPaneActions,
    );
    layer.bind(
        KeyChord::new("f10", Modifiers::shift()),
        Command::OpenPaneActions,
    );

    layer
}

fn settings_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::Settings);

    layer.bind(KeyChord::new("w", Modifiers::ctrl()), Command::CloseWindow);
    layer.bind(KeyChord::new("q", Modifiers::ctrl()), Command::CloseWindow);
    layer.bind(KeyChord::new("s", Modifiers::ctrl()), Command::SaveQuery);
    layer.bind(KeyChord::new("h", Modifiers::ctrl()), Command::FocusLeft);
    layer.bind(KeyChord::new("l", Modifiers::ctrl()), Command::FocusRight);

    // Keys of a section while it has the keyboard and no field is being
    // edited: the profile lists (proxies, SSH tunnels, auth profiles, hooks,
    // services, MCP) and the key bindings editor. The settings window hands
    // each command to the section as the key its handler takes.
    let section = "Settings && focus == section && !Input";
    let list_section = "Settings && focus == section && section != keybindings && !Input";
    let keybindings = "Settings && focus == section && section == keybindings && !Input";
    // `R` resets the focused item to its default: a key binding in the editor,
    // an accent color on the Appearance page.
    let resettable = "Settings && focus == section && (section == keybindings || section == appearance) && !Input";

    layer.bind_with_predicate(
        KeyChord::new("n", Modifiers::none()),
        Command::AddItem,
        section,
    );
    layer.bind_with_predicate(
        KeyChord::new("d", Modifiers::none()),
        Command::Delete,
        list_section,
    );
    layer.bind_with_predicate(
        KeyChord::new("i", Modifiers::none()),
        Command::ImportItems,
        section,
    );
    layer.bind_with_predicate(
        KeyChord::new("delete", Modifiers::none()),
        Command::Delete,
        keybindings,
    );
    layer.bind_with_predicate(
        KeyChord::new("backspace", Modifiers::none()),
        Command::Delete,
        keybindings,
    );
    layer.bind_with_predicate(
        KeyChord::new("r", Modifiers::none()),
        Command::ResetBinding,
        resettable,
    );
    layer.bind_with_predicate(
        KeyChord::new("r", Modifiers::shift()),
        Command::ResetAllBindings,
        keybindings,
    );

    layer.bind_with_predicate(
        KeyChord::new("p", Modifiers::none()),
        Command::EditBindingContext,
        keybindings,
    );
    layer.bind_with_predicate(
        KeyChord::new("c", Modifiers::none()),
        Command::FilterByContext,
        keybindings,
    );
    layer.bind_with_predicate(
        KeyChord::new("f", Modifiers::none()),
        Command::FocusSearch,
        keybindings,
    );

    layer
}

/// Keys of the key-value document. The document handles them itself; the
/// list keys stay out of the text fields inside it, and the console toggle
/// also works from the console input.
fn key_value_layer() -> KeymapLayer {
    let mut layer = KeymapLayer::new(ContextId::KeyValue);

    layer.bind_with_predicate(
        KeyChord::new("`", Modifiers::ctrl()),
        Command::ToggleConsole,
        "KeyValueView",
    );
    layer.bind(KeyChord::new("j", Modifiers::ctrl()), Command::LoadMore);
    layer.bind(KeyChord::new("t", Modifiers::none()), Command::EditExpiry);

    // Alt+L / Alt+H step the key type filter, or the mode of the open expiry
    // editor, also from its duration field. On macOS Option with a letter
    // types a character, so there they stay out of text fields.
    let panel_tab_predicate = if cfg!(target_os = "macos") {
        "KeyValueView && !Input"
    } else {
        "KeyValueView"
    };
    layer.bind_with_predicate(
        KeyChord::new("l", Modifiers::alt()),
        Command::NextPanelTab,
        panel_tab_predicate,
    );
    layer.bind_with_predicate(
        KeyChord::new("h", Modifiers::alt()),
        Command::PrevPanelTab,
        panel_tab_predicate,
    );

    layer
}
