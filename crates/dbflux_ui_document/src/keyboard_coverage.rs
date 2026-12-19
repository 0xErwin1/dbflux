//! Keyboard coverage registries of the document surfaces.
//!
//! Each registry maps the id of every clickable element a surface draws to
//! the keyboard path that runs the same action (see
//! `dbflux_ui_base::keyboard_coverage`). The coverage tests beside each
//! surface render it and check the frame against its registry, so a new
//! `.id(..).on_click(..)` element fails until it is listed here.

use dbflux_app::keymap::{Command, ContextId};
use dbflux_ui_base::keyboard_coverage::{KeyboardPath, SurfaceRegistry};

/// The code editor's toolbar and context bar. The pane actions menu (`m` in
/// the context bar, Shift+F10 in the editor) lists the toolbar.
pub(crate) const CODE_EDITOR_CHROME: SurfaceRegistry = SurfaceRegistry {
    name: "code editor chrome",
    contexts: &[ContextId::Editor, ContextId::ContextBar, ContextId::Results],
    entries: &[
        ("run-query-btn", KeyboardPath::Command(Command::RunQuery)),
        (
            "run-in-new-tab-btn",
            KeyboardPath::Command(Command::RunQueryInNewTab),
        ),
        (
            "toolbar-save-btn",
            KeyboardPath::Command(Command::SaveQuery),
        ),
        ("toolbar-history-btn", KeyboardPath::Menu("history")),
        ("toolbar-explain-btn", KeyboardPath::Menu("explain")),
        ("toolbar-chart-btn", KeyboardPath::Menu("chart")),
        (
            "toolbar-format-btn",
            KeyboardPath::Command(Command::FormatQuery),
        ),
        ("sql-refresh-action", KeyboardPath::Menu("refresh")),
        ("sql-auto-refresh.*", KeyboardPath::Menu("auto-refresh")),
        (
            "exec-context-pane-actions",
            KeyboardPath::Command(Command::OpenPaneActions),
        ),
        (
            "close-result-tab-*",
            KeyboardPath::Command(Command::CloseResultTab),
        ),
        (
            "result-tab-*",
            KeyboardPath::Command(Command::NextResultTab),
        ),
        (
            "toggle-maximize-results",
            KeyboardPath::Command(Command::ToggleResults),
        ),
        (
            "hide-results-panel",
            KeyboardPath::Command(Command::ToggleEditor),
        ),
        (
            "toggle-results-position",
            KeyboardPath::Menu("results-position"),
        ),
        // The mode bar of the results (Data, JSON, Chart): Shift+T shows the
        // next view, and the grid's Toolbar submenu lists them.
        (
            "seg-ctl-item-table",
            KeyboardPath::Command(Command::CycleResultView),
        ),
        (
            "seg-ctl-item-json",
            KeyboardPath::Command(Command::CycleResultView),
        ),
    ],
};

/// The Plan tab of the code editor: its view switch, its Estimate | Analyze
/// switch and the Analyze gate, the diagram's zoom
/// controls, the nodes and rows, and the buttons of its states. The view
/// switch, the zoom controls, Copy and the error buttons are entries of the
/// pane actions menu (`m` in the context bar, Shift+F10 in the editor) while
/// the tab is shown; the nodes and rows are selected with the arrow keys.
pub(crate) const QUERY_PLAN: SurfaceRegistry = SurfaceRegistry {
    name: "query plan",
    contexts: &[ContextId::Results, ContextId::Editor],
    entries: &[
        ("segmented-plan-view-*", KeyboardPath::Menu("plan-view-*")),
        (
            "segmented-plan-run-mode-*",
            KeyboardPath::Menu("plan-run-mode-*"),
        ),
        (
            "plan-analyze-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
        ("plan-analyze-run", KeyboardPath::Menu("plan-analyze-run")),
        ("plan-zoom-out", KeyboardPath::Menu("plan-zoom-out")),
        ("plan-zoom-in", KeyboardPath::Menu("plan-zoom-in")),
        ("plan-zoom-reset", KeyboardPath::Menu("plan-zoom-reset")),
        ("plan-fit", KeyboardPath::Menu("plan-fit")),
        ("plan-node-*", KeyboardPath::Command(Command::SelectNext)),
        (
            "plan-tree-row-*",
            KeyboardPath::Command(Command::SelectNext),
        ),
        (
            "plan-tree-toggle-*",
            KeyboardPath::Command(Command::ColumnRight),
        ),
        ("plan-raw-copy", KeyboardPath::Menu("plan-copy-raw")),
        ("plan-cancel", KeyboardPath::Command(Command::Cancel)),
        ("plan-retry", KeyboardPath::Menu("plan-retry")),
        ("plan-copy-error", KeyboardPath::Menu("plan-copy-error")),
        (
            "plan-view-in-audit",
            KeyboardPath::Menu("plan-view-in-audit"),
        ),
        (
            "plan-inspector-close",
            KeyboardPath::Command(Command::Cancel),
        ),
    ],
};

/// The Insert snippet picker over the code editor. It answers the history
/// modal's keys: Up and Down move through the rows and Enter inserts the
/// highlighted one, as a click on a row does.
pub(crate) const SNIPPET_PICKER: SurfaceRegistry = SurfaceRegistry {
    name: "snippet picker",
    contexts: &[ContextId::HistoryModal],
    entries: &[(
        "snippet-picker-row-*",
        KeyboardPath::Command(Command::Execute),
    )],
};

/// The Find table picker of the schema diagram. It answers the history
/// modal's keys: Up and Down move through the rows and Enter selects the
/// highlighted table, as a click on a row does.
pub(crate) const SCHEMA_TABLE_FINDER: SurfaceRegistry = SurfaceRegistry {
    name: "schema table finder",
    contexts: &[ContextId::HistoryModal],
    entries: &[("schema-find-row-*", KeyboardPath::Command(Command::Execute))],
};

/// The data grid: the table, its toolbar and footer, its menus and its side
/// islands. The table menu (`m`) ends with a Toolbar submenu that lists the
/// toolbar buttons shown (`DataGridPanel::toolbar_actions`).
pub(crate) const DATA_GRID: SurfaceRegistry = SurfaceRegistry {
    name: "data grid",
    contexts: &[
        ContextId::Results,
        ContextId::DataTable,
        ContextId::ContextMenu,
        ContextId::Inspector,
    ],
    entries: &[
        ("cell-*", KeyboardPath::Command(Command::SelectNext)),
        // The table menu of the column carries Copy column name, Order
        // ascending / descending and the Filter entries.
        (
            "header-col-*",
            KeyboardPath::Command(Command::OpenContextMenu),
        ),
        // The header menu's entries are the table menu's, for the active
        // cell's column (`m`).
        (
            "column-menu-action-*",
            KeyboardPath::Command(Command::OpenContextMenu),
        ),
        // Every row of the table menu and its submenus.
        ("context-menu.*", KeyboardPath::Command(Command::MenuSelect)),
        // The "Set value" trigger and the rows of its flyout.
        (
            "set-value-trigger",
            KeyboardPath::Command(Command::MenuSelect),
        ),
        (
            "set-value-entry-*",
            KeyboardPath::Command(Command::MenuSelect),
        ),
        // The ƒx editor and its suggestions: Ctrl+Shift+I flips the mode,
        // Up and Down step through the suggestions.
        (
            "cell-expression-*",
            KeyboardPath::Command(Command::ResultsToggleExpression),
        ),
        // The confirmation a save with expressions waits on: Escape declines
        // and Enter confirms.
        (
            "expression-cancel-btn",
            KeyboardPath::Command(Command::Cancel),
        ),
        (
            "expression-confirm-btn",
            KeyboardPath::Command(Command::Execute),
        ),
        // The drift modal a save opens when the table's key changed: Escape
        // cancels and Enter reloads the table.
        ("modal-close", KeyboardPath::Command(Command::Cancel)),
        ("drift-close", KeyboardPath::Command(Command::Cancel)),
        ("drift-reload", KeyboardPath::Command(Command::Execute)),
        ("export-menu.*", KeyboardPath::Command(Command::MenuSelect)),
        (
            "export-trigger",
            KeyboardPath::Command(Command::ExportResults),
        ),
        (
            "record-mode-toggle",
            KeyboardPath::Command(Command::ToggleRecordView),
        ),
        (
            "refresh-action",
            KeyboardPath::Command(Command::RefreshSchema),
        ),
        (
            "data-grid-auto-refresh.*",
            KeyboardPath::Menu("auto-refresh"),
        ),
        ("clear-filter", KeyboardPath::Command(Command::ClearFilter)),
        (
            "view-toggle-btn",
            KeyboardPath::Command(Command::CycleDocumentView),
        ),
        ("open-builder-btn", KeyboardPath::Menu("open-builder")),
        ("builder-notice-edit", KeyboardPath::Menu("open-builder")),
        ("builder-notice-reset", KeyboardPath::Menu("reset-builder")),
        (
            "nearest-neighbors-distance",
            KeyboardPath::Menu("nearest-neighbors-distance"),
        ),
        (
            "nearest-neighbors-clear",
            KeyboardPath::Menu("nearest-neighbors-clear"),
        ),
        (
            "nearest-neighbors-column.dropdown-trigger",
            KeyboardPath::Menu("nearest-neighbors-column"),
        ),
        ("footer-count-rows", KeyboardPath::Menu("count-rows")),
        ("footer-load-all-rows", KeyboardPath::Menu("load-all-rows")),
        ("toggle-maximize", KeyboardPath::Menu("maximize")),
        ("hide-panel", KeyboardPath::Menu("hide")),
        ("undo-btn", KeyboardPath::Command(Command::Undo)),
        ("redo-btn", KeyboardPath::Command(Command::Redo)),
        ("save-btn", KeyboardPath::Menu("save-changes")),
        ("revert-btn", KeyboardPath::Menu("revert-changes")),
        (
            "row-inspector-close",
            KeyboardPath::Command(Command::ToggleRowInspector),
        ),
        (
            "row-inspector-copy",
            KeyboardPath::Command(Command::ResultsCopyRow),
        ),
        (
            "row-inspector-edit",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "row-inspector-duplicate",
            KeyboardPath::Command(Command::ResultsDuplicateRow),
        ),
        (
            "row-inspector-delete",
            KeyboardPath::Command(Command::ResultsDeleteRow),
        ),
        ("row-inspector-pin", KeyboardPath::Menu("pin-row-inspector")),
        // The REFERENCES entries of the row inspector: a Toolbar entry of
        // the table menu.
        (
            "row-inspector-reference-*",
            KeyboardPath::Menu("go-to-referenced-row"),
        ),
        // The value panel's buttons are Toolbar entries of the table menu,
        // which `m` also opens from inside the panel.
        ("value-panel-format-*", KeyboardPath::Menu("value-format-*")),
        ("value-panel-wrap", KeyboardPath::Menu("value-wrap")),
        (
            "value-panel-format",
            KeyboardPath::Menu("value-pretty-print"),
        ),
        ("value-panel-compact", KeyboardPath::Menu("value-compact")),
        ("value-panel-revert", KeyboardPath::Menu("value-revert")),
        ("value-panel-save", KeyboardPath::Menu("value-save")),
        // The footer's view switch (Grid / JSON / Chart): Shift+T, and the
        // Toolbar submenu's Show entries.
        (
            "seg-ctl-item-result-view-*",
            KeyboardPath::Command(Command::CycleResultView),
        ),
        // The Tree / Table / JSON switch of a document collection.
        (
            "seg-ctl-item-tree",
            KeyboardPath::Command(Command::CycleDocumentView),
        ),
        (
            "seg-ctl-item-table",
            KeyboardPath::Command(Command::CycleDocumentView),
        ),
        (
            "seg-ctl-item-json",
            KeyboardPath::Command(Command::CycleDocumentView),
        ),
        // The Documents / Schema / Aggregate views of a document collection.
        (
            "seg-ctl-item-documents",
            KeyboardPath::Command(Command::NextResultTab),
        ),
        (
            "seg-ctl-item-schema",
            KeyboardPath::Command(Command::NextResultTab),
        ),
        (
            "seg-ctl-item-aggregate",
            KeyboardPath::Command(Command::NextResultTab),
        ),
        ("collection-find", KeyboardPath::Menu("find")),
        (
            "collection-builder-toggle",
            KeyboardPath::Menu("open-builder"),
        ),
        // The Data / Columns / Partitions views of a table whose connection
        // offers them.
        (
            "segmented-table-view-*",
            KeyboardPath::Command(Command::NextResultTab),
        ),
        // The column picker of a table's Data view.
        (
            "column-projection-trigger",
            KeyboardPath::Menu("column-picker"),
        ),
        (
            "column-projection-row-*",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        ("column-projection-select-all", KeyboardPath::TabStop),
        ("column-projection-select-none", KeyboardPath::TabStop),
        ("column-projection-apply", KeyboardPath::TabStop),
        // The Columns view of a table.
        (
            "column-profile-eye-*",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        (
            "column-profile-sort",
            KeyboardPath::Command(Command::CycleResultView),
        ),
        (
            "column-profile-filter",
            KeyboardPath::Command(Command::FocusSearch),
        ),
        (
            "column-profile-refresh",
            KeyboardPath::Command(Command::RefreshSchema),
        ),
        (
            "column-profile-sample",
            KeyboardPath::Menu("sample-profile"),
        ),
        // The Partitions view of a table.
        (
            "partition-list-refresh",
            KeyboardPath::Command(Command::RefreshSchema),
        ),
    ],
};

/// The SQL query builder rail. Every control on a rail row is a field of
/// that row (`QueryBuilderPanel::rail_rows`): J/K reach the row, H/L the
/// field, Enter works it, Space toggles, A / Shift+A add, X removes. The
/// header buttons are entries of the rail menu (`m`).
pub(crate) const QUERY_BUILDER: SurfaceRegistry = SurfaceRegistry {
    name: "SQL query builder",
    contexts: &[ContextId::QueryBuilder, ContextId::ContextMenu],
    entries: &[
        ("qb-run", KeyboardPath::Command(Command::RunQuery)),
        ("qb-hdr-save", KeyboardPath::Command(Command::SaveQuery)),
        ("qb-hdr-reset", KeyboardPath::Menu("reset")),
        ("qb-hdr-close", KeyboardPath::Menu("close")),
        ("qb-open-editor", KeyboardPath::Menu("open-in-editor")),
        ("qb-mode-*", KeyboardPath::Command(Command::NextPanelTab)),
        ("qb-rail-menu.*", KeyboardPath::Command(Command::MenuSelect)),
        ("qb-grp-add-grp", KeyboardPath::Command(Command::AddGroup)),
        (
            "qb-join-grp-add-grp",
            KeyboardPath::Command(Command::AddGroup),
        ),
        (
            "qb-add-first-group",
            KeyboardPath::Command(Command::AddGroup),
        ),
        (
            "qb-having-add-first-group",
            KeyboardPath::Command(Command::AddGroup),
        ),
        ("qb-*-rm*", KeyboardPath::Command(Command::Delete)),
        ("qb-rm-*", KeyboardPath::Command(Command::Delete)),
        ("qb-*-add*", KeyboardPath::Command(Command::AddItem)),
        ("qb-add-*", KeyboardPath::Command(Command::AddItem)),
        (
            "qb-all-columns",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        (
            "qb-col-toggle",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        (
            "qb-sortkey-dir",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        (
            "qb-assign-kind",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        (
            "qb-exec-mode*",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        (
            "seg-ctl-item-qb-*grp-op-*",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        // Dropdowns, chips and the banner on a row: Enter on the field.
        ("qb-pred-cmp-dd*", KeyboardPath::Command(Command::Execute)),
        (
            "qb-having-pred-cmp-dd*",
            KeyboardPath::Command(Command::Execute),
        ),
        ("qb-agg-fn-dd*", KeyboardPath::Command(Command::Execute)),
        ("qb-join-kind-dd*", KeyboardPath::Command(Command::Execute)),
        ("qb-join-cond-op*", KeyboardPath::Command(Command::Execute)),
        ("qb-sort-column*", KeyboardPath::Command(Command::Execute)),
        ("qb-col-chip*", KeyboardPath::Command(Command::Execute)),
        (
            "qb-dismiss-fk-banner",
            KeyboardPath::Command(Command::Execute),
        ),
    ],
};

/// The document builder rail, built like the SQL builder rail.
pub(crate) const DOCUMENT_BUILDER: SurfaceRegistry = SurfaceRegistry {
    name: "document builder",
    contexts: &[ContextId::DocumentBuilder, ContextId::ContextMenu],
    entries: &[
        ("doc-builder-find", KeyboardPath::Command(Command::RunQuery)),
        (
            "doc-builder-run-pipeline",
            KeyboardPath::Command(Command::RunQuery),
        ),
        (
            "doc-builder-save",
            KeyboardPath::Command(Command::SaveQuery),
        ),
        ("doc-builder-close", KeyboardPath::Menu("close")),
        (
            "doc-builder-open-editor",
            KeyboardPath::Menu("open-in-editor"),
        ),
        ("doc-builder-saved-toggle", KeyboardPath::Menu("saved")),
        (
            "doc-builder-mode-*",
            KeyboardPath::Command(Command::NextPanelTab),
        ),
        (
            "doc-builder-rail-menu.*",
            KeyboardPath::Command(Command::MenuSelect),
        ),
        (
            "doc-builder-add-group-*",
            KeyboardPath::Command(Command::AddGroup),
        ),
        ("doc-builder-*add*", KeyboardPath::Command(Command::AddItem)),
        (
            "doc-builder-*remove*",
            KeyboardPath::Command(Command::Delete),
        ),
        // The AND / OR switch of a group and Include / Exclude of the
        // projection flip with Space on their row.
        (
            "segmented-doc-builder-combinator-*",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        (
            "segmented-doc-builder-projection-mode-*",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        (
            "doc-builder-sort-dir-*",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        (
            "doc-builder-bool-*",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        (
            "doc-builder-match-edit",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        // The fields of a row: Enter on the field.
        (
            "doc-builder-field-*",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "doc-builder-operator-*",
            KeyboardPath::Command(Command::Execute),
        ),
        ("doc-builder-acc-*", KeyboardPath::Command(Command::Execute)),
        (
            "doc-builder-saved-*",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "doc-builder-conflict-*",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "doc-builder-use-oid-*",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "doc-builder-picker*",
            KeyboardPath::Command(Command::Execute),
        ),
    ],
};

/// A chart tab: its toolbar, axis bar and pickers. The pane actions menu
/// (`m`) lists the toolbar controls the chart keys do not reach.
pub(crate) const CHART: SurfaceRegistry = SurfaceRegistry {
    name: "chart",
    contexts: &[ContextId::Chart, ContextId::ContextMenu, ContextId::Modal],
    entries: &[
        // The name prompt of Save chart.
        ("confirm-save", KeyboardPath::Command(Command::Execute)),
        ("cancel-save", KeyboardPath::Command(Command::Cancel)),
        ("axis-pill-x", KeyboardPath::Menu("chart-axis-x")),
        ("axis-pill-y", KeyboardPath::Menu("chart-axis-y")),
        ("axis-pill-group", KeyboardPath::Menu("chart-axis-group")),
        ("axis-pill-agg", KeyboardPath::Menu("chart-axis-agg")),
        // The rows of an open axis picker: J and K move, Enter picks.
        ("axis-picker-*.*", KeyboardPath::Command(Command::Execute)),
        (
            "chart-toolbar-save",
            KeyboardPath::Command(Command::SaveQuery),
        ),
        ("chart-toolbar-stats", KeyboardPath::Menu("chart-stats")),
        (
            "chart-doc-refresh.*",
            KeyboardPath::Menu("chart-auto-refresh"),
        ),
        (
            "refresh-action",
            KeyboardPath::Command(Command::RefreshSchema),
        ),
        (
            "seg-ctl-item-chart-kind-*",
            KeyboardPath::Command(Command::NextPanelTab),
        ),
        (
            "seg-ctl-item-time-preset-*",
            KeyboardPath::Command(Command::NextTimeRange),
        ),
    ],
};

/// A dashboard tab: its header, panel chrome and the Configure popover. The
/// pane actions menu (`m`) lists the header controls; a panel's own actions
/// are dashboard keys on the selected panel.
pub(crate) const DASHBOARD: SurfaceRegistry = SurfaceRegistry {
    name: "dashboard",
    contexts: &[
        ContextId::Dashboard,
        ContextId::Chart,
        ContextId::ContextMenu,
        ContextId::Modal,
    ],
    entries: &[
        (
            "dash-add-panel-toolbar",
            KeyboardPath::Command(Command::AddItem),
        ),
        (
            "dashboard-refresh.*",
            KeyboardPath::Menu("dashboard-auto-refresh"),
        ),
        (
            "seg-ctl-item-dash-mode-*",
            KeyboardPath::Command(Command::NextPanelTab),
        ),
        (
            "dashboard-divider-*",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        // The panel menu: its entries are the selected panel's pane actions.
        (
            "panel-kebab-*",
            KeyboardPath::Command(Command::OpenPaneActions),
        ),
        // The Configure popover (C), a dialog that takes the chart keys.
        ("configure-apply", KeyboardPath::Command(Command::Execute)),
        ("configure-cancel", KeyboardPath::Command(Command::Cancel)),
        (
            "configure-kind-*",
            KeyboardPath::Command(Command::NextPanelTab),
        ),
        // Stats of the opened chart panel (Enter, then M).
        ("configure-stats", KeyboardPath::Menu("chart-stats")),
        // A chart panel's axis pills: C opens the Configure popover, where H
        // and L open the same pickers.
        (
            "panel-card-*.axis-pill-*",
            KeyboardPath::Command(Command::ConfigurePanel),
        ),
        // A chart panel draws the chart's toolbar; the dashboard owns its
        // refresh (F5 on the entered panel), and the pane actions of the
        // opened panel (Enter, then M) list the panel's own interval.
        (
            "panel-card-*.chart-doc-refresh.*",
            KeyboardPath::Menu("chart-auto-refresh"),
        ),
    ],
};

/// The key-value browser: key list, toolbar and value panel. Its `m` menu
/// (`KeyValueDocument::build_key_menu_items`) lists the toolbar and value
/// panel buttons; menu entry ids are the `KvMenuAction` names.
pub(crate) const KEY_VALUE: SurfaceRegistry = SurfaceRegistry {
    name: "key-value browser",
    contexts: &[
        ContextId::KeyValue,
        ContextId::Results,
        ContextId::ContextMenu,
    ],
    entries: &[
        ("kv-key-row-*", KeyboardPath::Command(Command::SelectNext)),
        (
            "kv-folder-row-*",
            KeyboardPath::Command(Command::SelectNext),
        ),
        ("kv-new-key", KeyboardPath::Command(Command::ResultsAddRow)),
        ("kv-rename-key", KeyboardPath::Command(Command::Rename)),
        ("kv-delete-key", KeyboardPath::Command(Command::Delete)),
        (
            "refresh-action",
            KeyboardPath::Command(Command::RefreshSchema),
        ),
        ("kv-auto-refresh.*", KeyboardPath::Menu("AutoRefresh")),
        ("kv-copy-key", KeyboardPath::Menu("CopyKey")),
        ("kv-copy-command", KeyboardPath::Menu("CopyAsCommand")),
        ("kv-edit-value", KeyboardPath::Menu("EditValue")),
        // Double click edits the value, as the Edit button does.
        ("kv-value-text", KeyboardPath::Menu("EditValue")),
        ("kv-reload-value", KeyboardPath::Menu("ReloadValue")),
        (
            "segmented-key-list-layout-*",
            KeyboardPath::Menu("ToggleListLayout"),
        ),
        // The string value's toolbar: its View as switch and decompression
        // list are entries of the value menu (`m` in the value panel).
        ("kv-compression.*", KeyboardPath::Menu("Decompression")),
        ("seg-ctl-item-auto", KeyboardPath::Menu("ViewAs(*")),
        ("seg-ctl-item-text", KeyboardPath::Menu("ViewAs(*")),
        ("seg-ctl-item-json", KeyboardPath::Menu("ViewAs(*")),
        ("seg-ctl-item-hex", KeyboardPath::Menu("ViewAs(*")),
        ("seg-ctl-item-msgpack", KeyboardPath::Menu("ViewAs(*")),
    ],
};

/// The native command console docked under a document (`crate::console`).
/// Ctrl+` toggles it (bound globally, and on the key-value document itself);
/// with the document focused, Enter runs a command waiting for confirmation
/// and Escape drops it, as the Run anyway and Cancel buttons do.
pub(crate) const NATIVE_CONSOLE: SurfaceRegistry = SurfaceRegistry {
    name: "native console",
    contexts: &[
        ContextId::KeyValue,
        ContextId::Global,
        ContextId::Results,
        ContextId::TextInput,
    ],
    entries: &[
        (
            "native-console-header",
            KeyboardPath::Command(Command::ToggleConsole),
        ),
        (
            "native-console-run-anyway",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "native-console-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
    ],
};

/// The object browser of a bucket: its listing, toolbar and preview. The
/// row menu (`m`) lists the row's actions and the listing's buttons; with no
/// row selected the same buttons are the pane actions. Row menu entry ids
/// are the `ObjectMenuAction` names.
pub(crate) const OBJECT_BROWSER: SurfaceRegistry = SurfaceRegistry {
    name: "object browser",
    contexts: &[ContextId::Results, ContextId::ContextMenu],
    entries: &[
        ("object-row-*", KeyboardPath::Command(Command::SelectNext)),
        (
            "object-browser-context-menu.*",
            KeyboardPath::Command(Command::MenuSelect),
        ),
        (
            "object-browser-refresh",
            KeyboardPath::Command(Command::RefreshSchema),
        ),
        // A breadcrumb segment: H goes up one level.
        (
            "object-path-copy",
            KeyboardPath::Menu("object-browser-copy-path"),
        ),
        ("object-path-*", KeyboardPath::Command(Command::ColumnLeft)),
        (
            "object-browser-upload",
            KeyboardPath::Menu("object-browser-upload"),
        ),
        (
            "object-browser-new-folder",
            KeyboardPath::Menu("object-browser-new-folder"),
        ),
        (
            "object-browser-load-more",
            KeyboardPath::Menu("object-browser-load-more"),
        ),
        (
            "seg-ctl-item-object-browser-mode-*",
            KeyboardPath::Menu("object-browser-toggle-tree"),
        ),
    ],
};

/// The bucket list of an object store. Its pane actions (`m`) list Browse,
/// Calculate size, New bucket and Refresh.
pub(crate) const BUCKETS: SurfaceRegistry = SurfaceRegistry {
    name: "bucket list",
    contexts: &[ContextId::Results, ContextId::ContextMenu],
    entries: &[
        ("bucket-row-*", KeyboardPath::Command(Command::SelectNext)),
        ("buckets-browse", KeyboardPath::Command(Command::Execute)),
        ("buckets-new", KeyboardPath::Command(Command::ResultsAddRow)),
        (
            "buckets-refresh",
            KeyboardPath::Command(Command::RefreshSchema),
        ),
        (
            "buckets-calculate-size",
            KeyboardPath::Menu("buckets-calculate-size"),
        ),
    ],
};

/// A secret tab: the ids only the tab draws. The sections of the secret are
/// the ones of the listing's details pane, so a test composes this registry
/// with [`SECRET_STORE`].
pub(crate) const SECRET_DOCUMENT: SurfaceRegistry = SurfaceRegistry {
    name: "secret document",
    contexts: &[ContextId::Results, ContextId::Modal],
    entries: &[
        (
            "secret-document-copy-arn",
            KeyboardPath::Command(Command::ResultsCopyCell),
        ),
        (
            "secret-document-refresh",
            KeyboardPath::Command(Command::RefreshSchema),
        ),
        (
            "secret-document-retry",
            KeyboardPath::Command(Command::RefreshSchema),
        ),
        (
            "secret-document-delete",
            KeyboardPath::Command(Command::Delete),
        ),
        (
            "secret-document-close",
            KeyboardPath::Menu("secret-document-close"),
        ),
    ],
};

/// A secret store tab: its listing and details pane. The pane actions (`m`)
/// list Retrieve value, the copy actions, Close details, Hide all, the error actions, Load
/// next page, Refresh and, on a hierarchical store, the path mode and Up; on
/// a region-capable driver also the region picker and the retry of a failed
/// region listing.
pub(crate) const SECRET_STORE: SurfaceRegistry = SurfaceRegistry {
    name: "secret store",
    contexts: &[ContextId::Results, ContextId::ContextMenu, ContextId::Modal],
    entries: &[
        ("secret-row-*", KeyboardPath::Command(Command::SelectNext)),
        (
            "secret-path-row-*",
            KeyboardPath::Command(Command::SelectNext),
        ),
        (
            "secret-load-more",
            KeyboardPath::Command(Command::ResultsNextPage),
        ),
        (
            "secret-refresh",
            KeyboardPath::Command(Command::RefreshSchema),
        ),
        // The region picker of a driver that can switch regions. The
        // clickable element is the dropdown's trigger, named by the path
        // suffix (`secret-region.dropdown-trigger`); the pane actions list an
        // entry that opens it.
        ("secret-region.*", KeyboardPath::Menu("secret-region")),
        (
            "secret-path-crumb-*",
            KeyboardPath::Command(Command::ColumnLeft),
        ),
        (
            "segmented-secret-path-mode-*",
            KeyboardPath::Command(Command::CycleDocumentView),
        ),
        (
            "segmented-secret-value-view-*",
            KeyboardPath::Command(Command::CycleResultView),
        ),
        (
            "secret-retrieve-value",
            KeyboardPath::Command(Command::ToggleValuePanel),
        ),
        (
            "secret-value-copy-all",
            KeyboardPath::Command(Command::ResultsCopyRow),
        ),
        (
            "secret-value-copy-error",
            KeyboardPath::Menu("secret-copy-error"),
        ),
        (
            "secret-value-view-in-audit",
            KeyboardPath::Menu("secret-view-in-audit"),
        ),
        (
            "secret-value-hide-all",
            KeyboardPath::Menu("secret-hide-all"),
        ),
        (
            "secret-value-reveal-*",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        // The editor of a plaintext value: Edit value opens it from the
        // pane actions, Save and Discard are its own entries while it is
        // open (Save also answers the SaveQuery command in the dispatch).
        ("secret-value-edit", KeyboardPath::Menu("secret-edit-value")),
        // The details pane's header: Copy name and Close are pane actions.
        (
            "secret-details-copy-name",
            KeyboardPath::Menu("secret-copy-name"),
        ),
        // The ARN row's copy button, in the pane and in the tab.
        (
            "secret-document-details-copy-arn",
            KeyboardPath::Command(Command::ResultsCopyCell),
        ),
        (
            "secret-details-close",
            KeyboardPath::Menu("secret-details-close"),
        ),
        // The pane's resize gutter takes focus and steps with the arrow keys.
        ("secret-details-grip", KeyboardPath::TabStop),
        // Open in tab, from the pane header and the row menu: the pane
        // action of the same id is the keyboard path of both.
        (
            "secret-details-expand",
            KeyboardPath::Menu("secret-open-in-tab"),
        ),
        (
            "secret-menu-open-in-tab-*",
            KeyboardPath::Menu("secret-open-in-tab"),
        ),
        (
            "secret-value-editor-save",
            KeyboardPath::Menu("secret-editor-save"),
        ),
        // The Formatted / Raw switch of a JSON value. The editor holds the
        // keyboard like a text buffer, so no bare key is bound there; the
        // pane action of the same name is its keyboard path.
        (
            "segmented-secret-editor-mode-*",
            KeyboardPath::Menu("secret-editor-mode"),
        ),
        // Find opens the editor component's find panel; Ctrl+F does the same
        // while the text has focus.
        (
            "secret-value-editor-find",
            KeyboardPath::Menu("secret-editor-find"),
        ),
        (
            "secret-value-editor-discard",
            KeyboardPath::Menu("secret-editor-discard"),
        ),
        // The version history: each row retrieves its version, and Back to
        // current replaces a historical value; both are pane actions.
        (
            "secret-version-row-*",
            KeyboardPath::Menu("secret-version-retrieve-*"),
        ),
        (
            "secret-version-back-to-current",
            KeyboardPath::Menu("secret-version-current"),
        ),
        // Roll back is a button on every earlier version, and the `b` key
        // opens the same confirmation for the most recent one; each button
        // also has a pane action.
        (
            "secret-version-rollback-*",
            KeyboardPath::Menu("secret-version-rollback-*"),
        ),
        // The dialogs the write actions open: Enter confirms and Escape
        // cancels, from wherever the keyboard is inside the dialog.
        (
            "secret-rollback-confirm",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "secret-rollback-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
        (
            "secret-delete-confirm",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "secret-delete-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
        // The recovery window of a scheduled deletion: each choice is a
        // button of the dialog, which keeps Tab inside it.
        ("secret-delete-window-*", KeyboardPath::TabStop),
        ("modal-close", KeyboardPath::Command(Command::Cancel)),
        // Delete is the `x` key on the selected secret, from the pane header
        // and the bottom bar alike; the row menu's entry runs the same
        // command. Edit value in the bar and Restore are pane actions.
        (
            "secret-details-delete",
            KeyboardPath::Command(Command::Delete),
        ),
        (
            "secret-action-delete",
            KeyboardPath::Command(Command::Delete),
        ),
        (
            "secret-action-edit-value",
            KeyboardPath::Menu("secret-edit-value"),
        ),
        ("secret-restore", KeyboardPath::Menu("secret-restore")),
        // Rotate now (the bar, the Rotation section, the row menu) and Edit
        // rotation are pane actions; the dialog's controls answer Enter and
        // Escape, and the checkbox is a stop of the dialog.
        (
            "secret-action-rotate-now",
            KeyboardPath::Menu("secret-rotate-now"),
        ),
        (
            "secret-rotation-rotate-now",
            KeyboardPath::Menu("secret-rotate-now"),
        ),
        (
            "secret-rotation-edit",
            KeyboardPath::Menu("secret-edit-rotation"),
        ),
        (
            "secret-rotation-confirm",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "secret-rotation-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
        ("secret-rotation-enabled", KeyboardPath::TabStop),
        (
            "secret-rotate-confirm",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "secret-rotate-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
        // Edit tags (the Tags section and the row menu) and Edit description
        // (the Details section, or the bottom bar) are pane actions; each
        // dialog's buttons answer Enter and Escape, and its row controls are
        // stops of the dialog.
        // New secret / New parameter is a pane action; its dialog's buttons
        // answer Enter and Escape, and the choices and tag rows are stops of
        // the dialog.
        ("secret-new", KeyboardPath::Menu("secret-new")),
        (
            "secret-create-confirm",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "secret-create-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
        ("secret-create-type-*", KeyboardPath::TabStop),
        ("secret-create-tier-*", KeyboardPath::TabStop),
        ("secret-create-tag-add", KeyboardPath::TabStop),
        ("secret-create-tag-remove-*", KeyboardPath::TabStop),
        ("secret-tags-edit", KeyboardPath::Menu("secret-edit-tags")),
        (
            "secret-details-edit",
            KeyboardPath::Menu("secret-edit-description"),
        ),
        (
            "secret-action-edit-description",
            KeyboardPath::Menu("secret-edit-description"),
        ),
        (
            "secret-tags-confirm",
            KeyboardPath::Command(Command::Execute),
        ),
        ("secret-tags-cancel", KeyboardPath::Command(Command::Cancel)),
        ("secret-tags-add", KeyboardPath::TabStop),
        ("secret-tags-remove-*", KeyboardPath::TabStop),
        (
            "secret-description-confirm",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "secret-description-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
        (
            "secret-value-copy-*",
            KeyboardPath::MouseOnly(
                "copies one field of the value; the copy key copies the whole value",
            ),
        ),
        // The entries of a row's right-click menu, each under its per-action
        // id: the copies the pane actions `m` reaches (Copy name has no
        // chord of its own; Copy ARN does, Ctrl+C on the selection), and the
        // entries the toolbar keys retrieve and refresh.
        (
            "secret-menu-retrieve-value-*",
            KeyboardPath::Command(Command::ToggleValuePanel),
        ),
        // The row menu's Edit value entry, dispatched to the editor the
        // details pane opens; the pane action of the same id is its second
        // keyboard path.
        (
            "secret-menu-edit-value-*",
            KeyboardPath::Menu("secret-edit-value"),
        ),
        (
            "secret-menu-delete-*",
            KeyboardPath::Command(Command::Delete),
        ),
        (
            "secret-menu-edit-tags-*",
            KeyboardPath::Menu("secret-edit-tags"),
        ),
        (
            "secret-menu-rotate-now-*",
            KeyboardPath::Menu("secret-rotate-now"),
        ),
        (
            "secret-menu-restore-*",
            KeyboardPath::Menu("secret-restore"),
        ),
        (
            "secret-menu-copy-name-*",
            KeyboardPath::Menu("secret-copy-name"),
        ),
        (
            "secret-menu-copy-arn-*",
            KeyboardPath::Command(Command::ResultsCopyCell),
        ),
        (
            "secret-menu-copy-path-*",
            KeyboardPath::Menu("secret-copy-path"),
        ),
        (
            "secret-menu-refresh-*",
            KeyboardPath::Command(Command::RefreshSchema),
        ),
    ],
};

/// An object editor tab. Its pane actions (`m`, once Escape leaves the
/// text) list Save, Discard, Find, the interpretation, Reload and Load
/// anyway.
pub(crate) const OBJECT_EDITOR: SurfaceRegistry = SurfaceRegistry {
    name: "object editor",
    contexts: &[
        ContextId::Results,
        ContextId::TextInput,
        ContextId::ContextMenu,
    ],
    entries: &[
        (
            "object-editor-save",
            KeyboardPath::Command(Command::SaveQuery),
        ),
        (
            "object-editor-discard",
            KeyboardPath::Menu("object-editor-discard"),
        ),
        (
            "object-editor-find",
            KeyboardPath::Menu("object-editor-find"),
        ),
    ],
};

/// A delimited file tab: the dialect toolbar, the table of the records
/// loaded so far, the control that loads the next page (`]`), the reload
/// (`f5`), the edit controls, and its dialogs. The pane actions list the
/// toolbar, insert above, add and rename a column, discard, the cancel of a
/// running load of the rest, and reload: each select entry opens its list
/// with the keyboard on it. Save is the table's save key. The rows stay in
/// file order, so the document does not sort and a column header click has
/// no action for a key to reach. The column prompt and the offer to load the
/// rest confirm with Enter and close with Escape, and the modal cell editor
/// saves with its save key and closes with Escape. `t` switches between the
/// table and the text view and `Shift+T` between raw and aligned text, in
/// the tab's context: in the text view, Escape first takes the keyboard out
/// of the text editor, whose context is `TextInput`.
pub(crate) const DELIMITED: SurfaceRegistry = SurfaceRegistry {
    name: "delimited file",
    contexts: &[
        ContextId::Results,
        ContextId::DataTable,
        ContextId::TextInput,
        ContextId::Modal,
        ContextId::CellEditorModal,
    ],
    entries: &[
        ("cell-*", KeyboardPath::Command(Command::SelectNext)),
        (
            "segmented-delimited-view-*",
            KeyboardPath::Command(Command::CycleDocumentView),
        ),
        // The Columns view of the file.
        (
            "column-profile-sort",
            KeyboardPath::Command(Command::CycleResultView),
        ),
        (
            "column-profile-filter",
            KeyboardPath::Command(Command::FocusSearch),
        ),
        (
            "column-profile-full-scan",
            KeyboardPath::Menu("delimited-profile-full-scan"),
        ),
        (
            "segmented-delimited-text-mode-*",
            KeyboardPath::Command(Command::CycleResultView),
        ),
        (
            "header-col-*",
            KeyboardPath::MouseOnly(
                "a header click has no action in this document: rows stay in file order, \
                 and renaming the column is in the pane actions menu",
            ),
        ),
        (
            "delimited-load-more",
            KeyboardPath::Command(Command::ResultsNextPage),
        ),
        (
            "delimited-delimiter.*",
            KeyboardPath::Menu("delimited-delimiter"),
        ),
        ("delimited-quote.*", KeyboardPath::Menu("delimited-quote")),
        (
            "delimited-encoding.*",
            KeyboardPath::Menu("delimited-encoding"),
        ),
        ("delimited-header", KeyboardPath::Menu("delimited-header")),
        (
            "delimited-dialect-reset",
            KeyboardPath::Menu("delimited-dialect-reset"),
        ),
        ("delimited-save", KeyboardPath::Command(Command::SaveRow)),
        ("delimited-discard", KeyboardPath::Menu("delimited-discard")),
        (
            "delimited-insert-above",
            KeyboardPath::Menu("delimited-insert-above"),
        ),
        (
            "delimited-reload",
            KeyboardPath::Command(Command::RefreshSchema),
        ),
        (
            "delimited-add-column",
            KeyboardPath::Menu("delimited-add-column"),
        ),
        (
            "delimited-load-rest-cancel",
            KeyboardPath::Menu("delimited-load-rest-cancel"),
        ),
        (
            "delimited-column-name-confirm",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "delimited-column-name-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
        (
            "delimited-load-rest-confirm",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "delimited-load-rest-dismiss",
            KeyboardPath::Command(Command::Cancel),
        ),
        (
            "cell-editor-save",
            KeyboardPath::Command(Command::SaveQuery),
        ),
        ("cell-editor-cancel", KeyboardPath::Command(Command::Cancel)),
        ("modal-close", KeyboardPath::Command(Command::Cancel)),
    ],
};

/// A Parquet file tab: the read-only table of the rows loaded so far, the
/// control that loads the next window (`]`) and the reload (`f5`). The rows
/// stay in file order, so the document does not sort and a column header
/// click has no action for a key to reach.
///
/// `t` switches between Data and Columns. In Data, `f` opens the column
/// picker with the keyboard on its list (`Dropdown`): Space toggles the
/// highlighted column, Enter applies, Escape discards and Tab reaches the
/// search, Select all, Select none and Apply. In Columns, Space toggles the
/// eye of the row under the cursor, `Shift+T` cycles the sort and `/` (or
/// `f`) focuses the filter.
///
/// An object read whole is downloaded after a prompt (`Modal`): Enter
/// downloads and Escape declines.
pub(crate) const PARQUET: SurfaceRegistry = SurfaceRegistry {
    name: "parquet file",
    contexts: &[
        ContextId::Results,
        ContextId::DataTable,
        ContextId::Dropdown,
        ContextId::Modal,
    ],
    entries: &[
        ("cell-*", KeyboardPath::Command(Command::SelectNext)),
        (
            "header-col-*",
            KeyboardPath::MouseOnly(
                "a header click has no action in this document: rows stay in file order",
            ),
        ),
        (
            "parquet-load-more",
            KeyboardPath::Command(Command::ResultsNextPage),
        ),
        (
            "parquet-reload",
            KeyboardPath::Command(Command::RefreshSchema),
        ),
        (
            "segmented-parquet-view-*",
            KeyboardPath::Command(Command::CycleDocumentView),
        ),
        (
            "column-projection-trigger",
            KeyboardPath::Command(Command::FocusToolbar),
        ),
        (
            "column-projection-row-*",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        ("column-projection-select-all", KeyboardPath::TabStop),
        ("column-projection-select-none", KeyboardPath::TabStop),
        ("column-projection-apply", KeyboardPath::TabStop),
        (
            "column-profile-eye-*",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        (
            "column-profile-sort",
            KeyboardPath::Command(Command::CycleResultView),
        ),
        (
            "column-profile-filter",
            KeyboardPath::Command(Command::FocusSearch),
        ),
        (
            "parquet-download-confirm",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "parquet-download-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
        ("modal-close", KeyboardPath::Command(Command::Cancel)),
    ],
};

/// The spreadsheet document: the table of the shown sheet, the sheet tabs
/// and the edit bar. Alt+L and Alt+H (`NextResultTab`, `PrevResultTab`) step
/// through the worksheets; a chart sheet's tab takes no click. Append row is
/// the table's add-row key (`a a`) and a pane action, and Save is the table's
/// save key.
///
/// For xls, Save as .xlsx is the table's save key (`SaveRow`) and a pane
/// action; its prompt (`Modal`) goes on with Enter and cancels with Escape.
///
/// An object read whole is downloaded after a prompt (`Modal`): Enter
/// downloads and Escape declines.
///
/// `t` switches between the table and the read-only text of the sheet, in
/// the tab's context: in the text view, Escape first takes the keyboard out
/// of the text editor, whose context is `TextInput`.
pub(crate) const SPREADSHEET: SurfaceRegistry = SurfaceRegistry {
    name: "spreadsheet file",
    contexts: &[
        ContextId::Results,
        ContextId::DataTable,
        ContextId::TextInput,
        ContextId::Modal,
    ],
    entries: &[
        ("cell-*", KeyboardPath::Command(Command::SelectNext)),
        (
            "segmented-spreadsheet-view-*",
            KeyboardPath::Command(Command::CycleDocumentView),
        ),
        (
            "header-col-*",
            KeyboardPath::MouseOnly(
                "a header click has no action in this document: rows stay in sheet order",
            ),
        ),
        (
            "spreadsheet-sheet-*",
            KeyboardPath::Command(Command::NextResultTab),
        ),
        (
            "spreadsheet-append-row",
            KeyboardPath::Command(Command::ResultsAddRow),
        ),
        ("spreadsheet-save", KeyboardPath::Command(Command::SaveRow)),
        (
            "spreadsheet-save-as",
            KeyboardPath::Command(Command::SaveRow),
        ),
        (
            "spreadsheet-save-as-confirm",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "spreadsheet-save-as-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
        (
            "spreadsheet-download-confirm",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "spreadsheet-download-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
        ("modal-close", KeyboardPath::Command(Command::Cancel)),
    ],
};

/// The audit viewer: its toolbar ring (`f`), filters, event rows and their
/// expanded details, and the row menu (`m`).
pub(crate) const AUDIT: SurfaceRegistry = SurfaceRegistry {
    name: "audit viewer",
    contexts: &[ContextId::Audit, ContextId::ContextMenu],
    entries: &[
        (
            "audit-event-*",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        ("audit-detail-copy-json", KeyboardPath::Menu("CopyJson")),
        (
            "audit-detail-filter-correlation",
            KeyboardPath::Menu("FilterByCorrelation"),
        ),
        (
            "audit-detail-open-approval",
            KeyboardPath::Menu("OpenApproval"),
        ),
        (
            "audit-export-trigger",
            KeyboardPath::Command(Command::ExportResults),
        ),
        (
            "seg-ctl-item-audit-view-*",
            KeyboardPath::Command(Command::NextPanelTab),
        ),
        (
            "refresh-action",
            KeyboardPath::Command(Command::RefreshSchema),
        ),
        // The toolbar ring (F, then H and L or the arrows, Enter or Space)
        // walks the time presets, the custom range, the timezone, the level,
        // category and outcome filters, the auto-refresh interval and Clear.
        (
            "seg-ctl-item-time-preset-*",
            KeyboardPath::Command(Command::FocusToolbar),
        ),
        (
            "audit-timestamp-mode.*",
            KeyboardPath::Command(Command::FocusToolbar),
        ),
        (
            "audit-level.*",
            KeyboardPath::Command(Command::FocusToolbar),
        ),
        (
            "audit-category.*",
            KeyboardPath::Command(Command::FocusToolbar),
        ),
        (
            "audit-outcome.*",
            KeyboardPath::Command(Command::FocusToolbar),
        ),
        (
            "audit-auto-refresh.*",
            KeyboardPath::Command(Command::FocusToolbar),
        ),
        (
            "audit-clear-btn",
            KeyboardPath::Command(Command::FocusToolbar),
        ),
    ],
};

/// The MCP approvals tab: the pending calls and the decision buttons.
#[cfg(feature = "mcp")]
pub(crate) const MCP_APPROVALS: SurfaceRegistry = SurfaceRegistry {
    name: "MCP approvals",
    contexts: &[ContextId::McpApprovals, ContextId::ContextMenu],
    entries: &[
        ("pending-*", KeyboardPath::Command(Command::SelectNext)),
        (
            "mcp-approval-approve",
            KeyboardPath::Command(Command::ApproveExecution),
        ),
        (
            "mcp-approval-reject",
            KeyboardPath::Command(Command::RejectExecution),
        ),
        (
            "mcp-approvals-refresh",
            KeyboardPath::Command(Command::RefreshSchema),
        ),
        (
            "approvals-filter-*",
            KeyboardPath::Menu("approval-filter-*"),
        ),
    ],
};

/// The schema diff tab. Every control is a field of a rail row
/// (`schema_diff::keyboard`): J and K reach the row, H and L the field,
/// Enter presses it and Space checks a change. The pane actions (`m`) list
/// Compute, Preview DDL, Apply and the modes.
pub(crate) const SCHEMA_DIFF: SurfaceRegistry = SurfaceRegistry {
    name: "schema diff",
    contexts: &[ContextId::Results, ContextId::ContextMenu],
    entries: &[
        ("mode-*", KeyboardPath::Command(Command::Execute)),
        ("ref-db-*", KeyboardPath::Command(Command::Execute)),
        ("ref-conn-*", KeyboardPath::Command(Command::Execute)),
        ("snap-*", KeyboardPath::Command(Command::Execute)),
        ("chk-*", KeyboardPath::Command(Command::ExpandCollapse)),
        (
            "compute-diff",
            KeyboardPath::Command(Command::RefreshSchema),
        ),
        ("preview-ddl", KeyboardPath::Menu("schema-diff-preview")),
        ("apply-ddl", KeyboardPath::Menu("schema-diff-apply")),
    ],
};

/// The migrate wizard: the step rail, each step's controls and the footer.
/// Alt+L / Alt+H continue and go back, and the pane actions (`m`) list the
/// footer buttons.
pub(crate) const MIGRATE_WIZARD: SurfaceRegistry = SurfaceRegistry {
    name: "migrate wizard",
    contexts: &[ContextId::MigrateWizard, ContextId::ContextMenu],
    entries: &[
        // The source and target trees: H and L switch tree, J and K move,
        // Enter chooses, Space checks a table.
        ("migrate-tree-*.*", KeyboardPath::Command(Command::Execute)),
        // Mapping rows: L moves to the Mode or Columns field, Enter opens it.
        ("migrate-mode-*.*", KeyboardPath::Command(Command::Execute)),
        (
            "migrate-transform-*",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "migrate-bulk-existing",
            KeyboardPath::Menu("migrate-set-all-existing"),
        ),
        (
            "migrate-bulk-truncate",
            KeyboardPath::Menu("migrate-set-all-truncate"),
        ),
        (
            "migrate-bulk-skip",
            KeyboardPath::Menu("migrate-set-all-skip"),
        ),
        (
            "migrate-wizard-continue",
            KeyboardPath::Command(Command::NextPanelTab),
        ),
        (
            "migrate-wizard-back",
            KeyboardPath::Command(Command::PrevPanelTab),
        ),
        (
            "migrate-wizard-cancel",
            KeyboardPath::Menu("migrate-cancel-run"),
        ),
        ("migrate-wizard-close", KeyboardPath::Menu("migrate-close")),
        // A finished step of the step rail: Alt+H steps back to it.
        (
            "wizard-rail-*",
            KeyboardPath::Command(Command::PrevPanelTab),
        ),
    ],
};

/// The import wizard, a dialog: every button is a Tab stop inside it, and
/// Escape closes it (the dialog chrome's close button). The dropdowns and
/// segments take no focus, so the `ImportWizard` context reaches them: J and
/// K move a cursor over the configure step's choices, L and H pick the next
/// or previous CSV delimiter and encoding, and Enter picks the next one or
/// opens the dropdown under the cursor. A SQL script's configure step has two
/// choices on the same cursor: L, H and Enter pick the other "On error"
/// segment, and Enter toggles the transaction checkbox, which is also a stop
/// of the dialog.
pub(crate) const IMPORT_WIZARD: SurfaceRegistry = SurfaceRegistry {
    name: "import wizard",
    contexts: &[ContextId::Modal, ContextId::ImportWizard],
    entries: &[
        ("import-wizard-choose-folder", KeyboardPath::TabStop),
        ("import-wizard-choose-file", KeyboardPath::TabStop),
        ("import-wizard-file-apply-target", KeyboardPath::TabStop),
        ("import-wizard-continue", KeyboardPath::TabStop),
        ("import-wizard-cancel", KeyboardPath::TabStop),
        ("import-wizard-cancel-confirm", KeyboardPath::TabStop),
        ("import-wizard-confirm-destructive", KeyboardPath::TabStop),
        ("import-wizard-run-script", KeyboardPath::TabStop),
        ("import-wizard-script-transaction", KeyboardPath::TabStop),
        ("import-wizard-cancel-run", KeyboardPath::TabStop),
        ("import-wizard-close", KeyboardPath::TabStop),
        ("import-apply-mapping-*", KeyboardPath::TabStop),
        // Enter on the cursor's row opens the dropdown.
        (
            "import-mode-*.dropdown-trigger",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "import-target-*.dropdown-trigger",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "import-source-*.dropdown-trigger",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "import-sheet.dropdown-trigger",
            KeyboardPath::Command(Command::Execute),
        ),
        // L picks the next segment (H the previous one).
        (
            "segmented-import-file-delimiter-*",
            KeyboardPath::Command(Command::ColumnRight),
        ),
        (
            "segmented-import-file-encoding-*",
            KeyboardPath::Command(Command::ColumnRight),
        ),
        (
            "segmented-import-script-on-error-*",
            KeyboardPath::Command(Command::ColumnRight),
        ),
    ],
};

/// The schema diagram and its Edit mode. The toolbar's view controls are
/// entries of the `m` menu (zoom and layout also have their own keys); the
/// View / Edit switch is `e`, and the edit bar's buttons are `n`, `a`, `f`
/// and Shift+D. The discard confirmation answers Enter and Escape. Dragging
/// from a column is the pointer path of `f`, which picks the columns with the
/// keyboard, so column rows carry no click of their own.
pub(crate) const SCHEMA_DESIGNER: SurfaceRegistry = SurfaceRegistry {
    name: "schema designer",
    contexts: &[ContextId::SchemaViz, ContextId::SchemaInspector],
    entries: &[
        ("schema-zoom-out", KeyboardPath::Command(Command::ZoomOut)),
        ("schema-zoom-in", KeyboardPath::Command(Command::ZoomIn)),
        ("schema-zoom-reset", KeyboardPath::Menu("reset-view")),
        ("schema-fit", KeyboardPath::Menu("fit")),
        ("schema-arrange", KeyboardPath::Menu("arrange")),
        (
            "schema-layout-select",
            KeyboardPath::Command(Command::LayoutLeftRight),
        ),
        ("schema-export", KeyboardPath::Menu("copy-as")),
        ("schema-viz-show-types", KeyboardPath::Menu("show-types")),
        (
            "schema-viz-show-indexes",
            KeyboardPath::Menu("show-indexes"),
        ),
        (
            "schema-viz-mode-*",
            KeyboardPath::Command(Command::SchemaToggleEdit),
        ),
        (
            "schema-edit-add-table",
            KeyboardPath::Command(Command::SchemaAddTable),
        ),
        (
            "schema-edit-create-first-table",
            KeyboardPath::Command(Command::SchemaAddTable),
        ),
        (
            "schema-edit-add-column",
            KeyboardPath::Command(Command::SchemaAddColumn),
        ),
        // The dashed row at the end of the selected table's node is the
        // pointer's `a`.
        (
            "schema-node-add-column-*",
            KeyboardPath::Command(Command::SchemaAddColumn),
        ),
        (
            "schema-edit-foreign-key",
            KeyboardPath::Command(Command::SchemaForeignKey),
        ),
        (
            "schema-edit-discard",
            KeyboardPath::Command(Command::SchemaDiscardChanges),
        ),
        (
            "schema-edit-discard-confirm",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "schema-edit-discard-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
        // The error chip selects the table its first problem is about. The
        // keyboard reaches that table with Find table (/), and the reason is on
        // the foreign key row of its inspector.
        (
            "schema-edit-errors",
            KeyboardPath::MouseOnly("the table is reached with Find table (/)"),
        ),
        // Review changes opens the panel under the canvas (Ctrl+Enter); with
        // it open Ctrl+Enter is Apply…, G switches the grouping, J / K move
        // between rows and Escape closes it.
        (
            "schema-edit-review",
            KeyboardPath::Command(Command::SchemaReviewChanges),
        ),
        (
            "schema-review-apply",
            KeyboardPath::Command(Command::SchemaReviewChanges),
        ),
        (
            "schema-review-group-*",
            KeyboardPath::Command(Command::SchemaReviewGroupBy),
        ),
        (
            "schema-review-close",
            KeyboardPath::Command(Command::Cancel),
        ),
        // A row of the list takes Enter while the panel holds the keyboard: it
        // jumps to the table and the column or constraint the change targets.
        (
            "schema-review-row-*",
            KeyboardPath::Command(Command::Execute),
        ),
        // The plan the driver runs for a table it rebuilds opens with Right on
        // the row under the cursor and closes with Left.
        (
            "schema-review-plan-*",
            KeyboardPath::Command(Command::PanRight),
        ),
        // The inspector of the selected table (Enter on the canvas moves the
        // keyboard into it): a cell is edited with Enter, a switch toggled
        // with Space, a row dropped with D or Delete (then confirmed with
        // Enter) or reverted with U, a column added with A and a constraint
        // with C, whose chooser and form answer J / K, Tab, Space, Enter and
        // Escape.
        (
            "schema-inspector-close",
            KeyboardPath::Command(Command::Cancel),
        ),
        (
            "schema-inspector-add-column",
            KeyboardPath::Command(Command::SchemaAddColumn),
        ),
        (
            "schema-inspector-add-constraint",
            KeyboardPath::Command(Command::SchemaAddConstraint),
        ),
        (
            "schema-inspector-table-name",
            KeyboardPath::Command(Command::SchemaRenameTable),
        ),
        (
            "schema-inspector-choose-*",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "schema-inspector-edit-*",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "schema-inspector-null-*",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        (
            "schema-inspector-key-*",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        (
            "schema-inspector-revert-*",
            KeyboardPath::Command(Command::SchemaRevertRow),
        ),
        (
            "schema-inspector-drop-confirm",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "schema-inspector-drop-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
        (
            "schema-inspector-drop-*",
            KeyboardPath::Command(Command::Delete),
        ),
        (
            "schema-inspector-form-column-*",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        (
            "schema-inspector-form-ref-column-*",
            KeyboardPath::Command(Command::ExpandCollapse),
        ),
        (
            "schema-inspector-form-table.*",
            KeyboardPath::Command(Command::SelectNext),
        ),
        (
            "schema-inspector-form-on-delete.*",
            KeyboardPath::Command(Command::SelectNext),
        ),
        (
            "schema-inspector-form-on-update.*",
            KeyboardPath::Command(Command::SelectNext),
        ),
        (
            "schema-inspector-form-stage",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "schema-inspector-form-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
        (
            "schema-inspector-form-drop",
            KeyboardPath::Command(Command::Delete),
        ),
    ],
};
