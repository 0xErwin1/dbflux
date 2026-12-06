//! GPUI tests of the designer's inspector: every edit goes through a designer
//! operation (so it shows as the marker the schema diff reports), capability
//! gating keeps controls in place with the reason, the keyboard reaches every
//! control, and the inspector's elements are covered by the keyboard registry.

use dbflux_core::{
    CodeGenCapabilities, ConstraintInfo, ConstraintKind, MutationPolicy, SchemaChange, TableChange,
    TableInfo, TableRef,
};
use dbflux_schema_viz::designer::PendingMarker;
use gpui::{AppContext as _, TestAppContext};

use super::super::tests::{FULL, Harness, customers, harness, orders};
use super::{CellField, ConstraintClass, EditInspector, RowTarget};
use crate::schema_viz::SchemaVizDocument;

/// The caps of the fixtures: everything the editor can change.
const EVERYTHING: CodeGenCapabilities = FULL
    .union(CodeGenCapabilities::ALTER_COLUMN)
    .union(CodeGenCapabilities::DROP_COLUMN);

/// What SQLite offers: columns can be added, renamed and dropped, nothing
/// else changes on an existing table, and a new table inlines its keys.
const SQLITE_LIKE: CodeGenCapabilities = CodeGenCapabilities::CRUD
    .union(CodeGenCapabilities::INDEXES)
    .union(CodeGenCapabilities::CREATE_TABLE)
    .union(CodeGenCapabilities::DROP_TABLE)
    .union(CodeGenCapabilities::ADD_COLUMN)
    .union(CodeGenCapabilities::DROP_COLUMN)
    .union(CodeGenCapabilities::RENAME_COLUMN)
    .union(CodeGenCapabilities::INLINE_FOREIGN_KEYS_ON_CREATE);

/// Edit mode on `tables` with `orders` selected (the second one).
fn editing(
    cx: &mut TestAppContext,
    caps: CodeGenCapabilities,
    tables: Vec<TableInfo>,
) -> Harness<'_> {
    let mut harness = harness(cx, MutationPolicy::Allowed, caps, tables);
    harness.enter_edit();
    harness.select(1);
    harness
}

fn with_check() -> TableInfo {
    let mut orders = orders();
    orders.constraints = Some(vec![ConstraintInfo {
        name: "orders_ref_check".to_owned(),
        kind: ConstraintKind::Check,
        columns: Vec::new(),
        check_clause: Some("ref <> ''".to_owned()),
    }]);
    orders
}

impl Harness<'_> {
    /// Runs `check` with the document and the app, which the gates read the
    /// connection from.
    fn gates<R>(&mut self, check: impl FnOnce(&SchemaVizDocument, &gpui::App) -> R) -> R {
        let document = self.document.clone();
        self.window.update(|_, cx| check(document.read(cx), cx))
    }

    fn model(&mut self) -> super::TableModel {
        self.read(|document| document.inspector_model().expect("a table is selected"))
    }

    fn column(&mut self, name: &str) -> super::model::ColumnRow {
        let name = name.to_owned();
        self.model()
            .column(&name)
            .cloned()
            .expect("the column is listed")
    }

    fn changes(&mut self) -> Vec<SchemaChange> {
        self.read(|document| {
            document
                .edit
                .designer
                .as_ref()
                .expect("designer")
                .changes()
                .expect("the renames are consistent")
                .into_iter()
                .flat_map(|change| match change {
                    TableChange::TableModified { changes, .. } => {
                        changes.into_iter().map(|risked| risked.change).collect()
                    }
                    _ => Vec::new(),
                })
                .collect()
        })
    }

    /// Opens the cell, types `text` and stages it; `false` when the cell did
    /// not open (the connection cannot change it) or the designer refused.
    fn edit_cell(&mut self, column: &str, field: CellField, text: &str) -> bool {
        let (column, text) = (column.to_owned(), text.to_owned());
        self.with(move |document, _, cx| {
            document.begin_cell_edit(&column, field, cx);
            if document.edit.inspector.editing.is_none() {
                return false;
            }
            document.set_cell_text(&text);
            document.commit_cell_edit(cx)
        })
    }

    fn stage_foreign_key(&mut self, column: &str, target: usize) {
        let column = column.to_owned();
        self.with(move |document, _, cx| {
            document.open_constraint_form(ConstraintClass::ForeignKey, None, cx);
            document.form_toggle_column(&column, cx);
            document.form_set_ref_table(target, cx);
            document.stage_form(cx);
        });
    }
}

#[gpui::test]
fn renaming_a_column_stages_a_rename_not_a_drop_and_add(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);

    assert!(harness.edit_cell("ref", CellField::Name, "reference"));

    let row = harness.column("reference");
    assert_eq!(row.renamed_from.as_deref(), Some("ref"));
    assert!(row.markers.contains(&PendingMarker::Renamed), "{row:?}");
    assert_eq!(harness.pending(), 1);
    assert!(matches!(
        harness.changes().as_slice(),
        [SchemaChange::ColumnRenamed { from, to }] if from == "ref" && to == "reference"
    ));
}

#[gpui::test]
fn a_refused_name_keeps_the_editor_open_with_the_designers_reason(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);

    assert!(!harness.edit_cell("ref", CellField::Name, "id"));

    let error = harness.read(|document| {
        document
            .edit
            .inspector
            .editing
            .as_ref()
            .and_then(|edit| edit.error.clone())
    });
    assert_eq!(
        error.as_deref(),
        Some("column id already exists in table orders")
    );
    assert_eq!(harness.pending(), 0, "a refused edit stages nothing");
}

#[gpui::test]
fn type_nullability_and_default_are_each_their_own_change(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);

    assert!(harness.edit_cell("ref", CellField::Type, "varchar(20)"));
    assert!(harness.edit_cell("ref", CellField::Default, "'n/a'"));
    harness.with(|document, _, cx| document.toggle_column_nullable("ref", cx));

    let row = harness.column("ref");
    assert_eq!(row.type_name, "varchar(20)");
    assert_eq!(row.default.as_deref(), Some("'n/a'"));
    assert!(!row.nullable);
    assert_eq!(harness.pending(), 3);
    let changes = harness.changes();
    assert!(
        changes
            .iter()
            .any(|change| matches!(change, SchemaChange::ColumnTypeChanged { .. }))
    );
    assert!(
        changes
            .iter()
            .any(|change| matches!(change, SchemaChange::DefaultChanged { .. }))
    );
    assert!(
        changes
            .iter()
            .any(|change| matches!(change, SchemaChange::NullabilityChanged { .. }))
    );

    assert!(harness.edit_cell("ref", CellField::Default, ""));
    assert_eq!(
        harness.column("ref").default,
        None,
        "empty clears the default"
    );
}

#[gpui::test]
fn an_unchanged_text_stages_nothing(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);

    assert!(harness.edit_cell("ref", CellField::Type, "text"));

    assert_eq!(harness.pending(), 0);
}

#[gpui::test]
fn the_primary_key_follows_the_order_columns_were_picked(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);

    harness.with(|document, _, cx| document.toggle_column_key("ref", cx));
    harness.with(|document, _, cx| document.toggle_column_key("customer_id", cx));

    let positions: Vec<(String, Option<usize>)> = harness
        .model()
        .columns
        .iter()
        .map(|column| (column.name.clone(), column.key_position))
        .collect();
    assert_eq!(
        positions,
        vec![
            ("id".to_owned(), Some(1)),
            ("ref".to_owned(), Some(2)),
            ("customer_id".to_owned(), Some(3)),
        ],
        "the key is id, ref, customer_id: key columns take the key's order"
    );

    harness.with(|document, _, cx| document.toggle_column_key("id", cx));
    let key = harness.read(|document| {
        document
            .edit
            .designer
            .as_ref()
            .expect("designer")
            .desired_tables()
            .into_iter()
            .find(|table| table.name == "orders")
            .and_then(|table| table.columns)
            .unwrap_or_default()
            .into_iter()
            .filter(|column| column.is_primary_key)
            .map(|column| column.name)
            .collect::<Vec<_>>()
    });
    assert_eq!(key, vec!["ref".to_owned(), "customer_id".to_owned()]);
    let row = harness
        .model()
        .constraints
        .iter()
        .find(|row| row.class == ConstraintClass::PrimaryKey)
        .cloned()
        .expect("the key is listed");
    assert_eq!(row.marker, Some(PendingMarker::Changed));
    assert_eq!(row.was.as_deref(), Some("id"));
}

#[gpui::test]
fn a_dropped_column_comes_back_with_revert(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);

    harness.with(|document, _, cx| {
        document.drop_column("ref", cx);
    });
    let row = harness.column("ref");
    assert!(row.dropped && row.markers.contains(&PendingMarker::Dropped));
    assert_eq!(harness.pending(), 1);

    harness.with(|document, _, cx| document.revert_column("ref", cx));
    assert!(!harness.column("ref").dropped);
    assert_eq!(harness.pending(), 0);

    harness.with(|document, _, cx| document.add_column(cx));
    assert!(harness.model().column("new_column").is_some());
    harness.with(|document, _, cx| document.revert_column("new_column", cx));
    assert!(harness.model().column("new_column").is_none());
    assert_eq!(harness.pending(), 0);
}

#[gpui::test]
fn a_new_column_opens_its_name_then_its_type_for_editing(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);

    harness.with(|document, _, cx| document.add_column(cx));

    let (editing, focused) = harness.read(|document| {
        (
            document.edit.inspector.editing.clone(),
            document.edit.inspector.focused,
        )
    });
    let editing = editing.expect("the new column's name is open");
    assert_eq!(
        (editing.column.as_str(), editing.field),
        ("new_column", CellField::Name)
    );
    assert!(focused, "the inspector takes the keyboard");

    harness.with(|document, _, cx| {
        document.set_cell_text("total");
        document.commit_cell_edit(cx);
    });
    let editing = harness
        .read(|document| document.edit.inspector.editing.clone())
        .expect("the type is next");
    assert_eq!(
        (editing.column.as_str(), editing.field),
        ("total", CellField::Type)
    );

    harness.with(|document, _, cx| {
        document.set_cell_text("numeric");
        document.commit_cell_edit(cx);
    });
    let row = harness.column("total");
    assert_eq!(row.type_name, "numeric");
    assert!(row.is_new);
    assert!(harness.read(|document| document.edit.inspector.editing.is_none()));
    assert_eq!(harness.pending(), 1, "one added column");
}

/// The inspector as the rail mounts it, so the cell editors are real inputs.
/// Lays the mounted inspector out inside the window, so it can be clicked.
fn seat_inspector_beside_the_diagram(harness: &mut Harness<'_>) {
    let host = harness.host.clone();
    harness.window.update(|_, cx| {
        host.update(cx, |host, cx| {
            host.beside = true;
            cx.notify();
        });
    });
    harness.window.run_until_parked();
}

fn mount_inspector(harness: &mut Harness<'_>) {
    let document = harness.document.clone();
    let host = harness.host.clone();
    harness.window.update(|_, cx| {
        let inspector = cx.new(|cx| EditInspector::new(document.downgrade(), cx));
        host.update(cx, |host, cx| {
            host.inspector = Some(inspector.into());
            cx.notify();
        });
    });
    harness.with(|document, _, cx| {
        document.open_schema_inspector(petgraph::graph::NodeIndex::new(1), cx)
    });
    harness.window.run_until_parked();
}

#[gpui::test]
fn the_type_editor_of_a_new_column_opens_on_its_type_not_its_name(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    mount_inspector(&mut harness);

    harness.with(|document, _, cx| document.add_column(cx));
    harness.window.run_until_parked();
    harness.window.simulate_input("total");
    harness.window.simulate_keystrokes("enter");
    harness.window.run_until_parked();

    let editing = harness
        .read(|document| document.edit.inspector.editing.clone())
        .expect("the type is next");
    assert_eq!(
        (editing.column.as_str(), editing.field),
        ("total", CellField::Type)
    );
    assert_eq!(
        editing.text, "text",
        "the editor holds the column's type, not the name just typed"
    );

    harness.window.simulate_keystrokes("enter");
    harness.window.run_until_parked();
    assert_eq!(harness.column("total").type_name, "text");
    assert_eq!(harness.pending(), 1, "one added column");
}

#[gpui::test]
fn a_refused_edit_keeps_its_reason_while_the_widget_syncs(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    mount_inspector(&mut harness);

    harness.with(|document, _, cx| document.begin_cell_edit("ref", CellField::Name, cx));
    harness.window.run_until_parked();
    harness.window.simulate_input("customer_id");
    harness.window.simulate_keystrokes("enter");
    harness.window.run_until_parked();

    let editing = harness
        .read(|document| document.edit.inspector.editing.clone())
        .expect("a refused name keeps the editor open");
    assert_eq!(editing.text, "customer_id");
    assert!(
        editing
            .error
            .as_deref()
            .is_some_and(|reason| !reason.is_empty()),
        "the designer's reason stays under the cell: {editing:?}"
    );
    assert_eq!(harness.pending(), 0, "nothing was staged");
}

#[gpui::test]
fn opening_a_cell_with_the_keyboard_gives_its_input_the_focus(cx: &mut TestAppContext) {
    use dbflux_app::keymap::{Command, ContextId};

    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    mount_inspector(&mut harness);

    harness.with(|document, _, cx| document.focus_inspector(cx));
    harness.window.run_until_parked();
    harness.with(|document, window, cx| {
        document.dispatch_inspector_command(Command::SelectNext, window, cx);
        document.dispatch_inspector_command(Command::SelectPrev, window, cx);
        document.dispatch_inspector_command(Command::Execute, window, cx);
    });
    harness.window.run_until_parked();
    assert_eq!(context(&mut harness), ContextId::TextInput);

    harness.window.simulate_input("x");
    harness.window.simulate_keystrokes("tab space");
    harness.window.run_until_parked();

    let (editing, cell, row) = harness.read(|document| {
        (
            document.edit.inspector.editing.clone(),
            document.edit.inspector.cell,
            document.edit.inspector.row,
        )
    });
    let editing = editing.expect("the cell is still open");
    assert_eq!(editing.field, CellField::Name);
    assert!(
        editing.text.starts_with('x') && editing.text.ends_with(' '),
        "typing, Tab and Space go to the input: {:?}",
        editing.text
    );
    assert_eq!((row, cell), (0, 0), "the grid cursor did not move");
}

#[gpui::test]
fn a_new_table_opens_its_name_for_editing_and_follows_a_rename(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    mount_inspector(&mut harness);

    harness.with(|document, _, cx| document.add_table(cx));
    harness.window.run_until_parked();

    let editing = harness
        .read(|document| document.edit.inspector.editing.clone())
        .expect("n opens the name of the new table");
    assert_eq!(
        (editing.field, editing.text.as_str()),
        (CellField::TableName, "new_table")
    );
    assert_eq!(
        context(&mut harness),
        dbflux_app::keymap::ContextId::TextInput
    );

    harness.window.simulate_input("teams");
    harness.window.simulate_keystrokes("enter");
    harness.window.run_until_parked();

    let (selected, inspected, editing, names) = harness.read(|document| {
        (
            document.selected_table_ref(),
            document.edit.inspector.table.clone(),
            document.edit.inspector.editing.clone(),
            document
                .edit
                .designer
                .as_ref()
                .expect("designer")
                .desired_tables()
                .into_iter()
                .map(|table| table.name)
                .collect::<Vec<_>>(),
        )
    });
    assert!(editing.is_none(), "the name is staged: {editing:?}");
    assert_eq!(selected.map(|table| table.name).as_deref(), Some("teams"));
    assert_eq!(inspected.map(|table| table.name).as_deref(), Some("teams"));
    assert!(names.contains(&"teams".to_owned()) && !names.contains(&"new_table".to_owned()));
    assert_eq!(harness.pending(), 1, "still one new table");
}

#[gpui::test]
fn a_refused_table_name_keeps_the_editor_open_with_the_reason(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    mount_inspector(&mut harness);
    harness.with(|document, _, cx| document.add_table(cx));
    harness.window.run_until_parked();

    harness.window.simulate_input("customers");
    harness.window.simulate_keystrokes("enter");
    harness.window.run_until_parked();

    let editing = harness
        .read(|document| document.edit.inspector.editing.clone())
        .expect("a refused name keeps the editor open");
    assert_eq!(editing.field, CellField::TableName);
    assert!(
        editing
            .error
            .as_deref()
            .is_some_and(|reason| reason.contains("already exists"))
    );
}

#[gpui::test]
fn an_existing_table_cannot_be_renamed_from_the_inspector(cx: &mut TestAppContext) {
    use dbflux_app::keymap::Command;

    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    mount_inspector(&mut harness);
    harness.with(|document, _, cx| document.focus_inspector(cx));
    harness.window.run_until_parked();

    let (editing, toast) = harness.with(|document, window, cx| {
        document.dispatch_inspector_command(Command::SchemaRenameTable, window, cx);
        (
            document.edit.inspector.editing.clone(),
            document.pending_toast.take().map(|toast| toast.message),
        )
    });
    assert!(editing.is_none());
    assert_eq!(
        toast.as_deref(),
        Some("renaming existing tables is not supported")
    );
    assert_eq!(harness.pending(), 0);
}

#[gpui::test]
fn the_pending_text_uses_the_right_plural(cx: &mut TestAppContext) {
    assert_eq!(
        crate::labels::schema_edit_pending_changes(1),
        "1 pending change"
    );
    assert_eq!(
        crate::labels::schema_edit_pending_changes(2),
        "2 pending changes"
    );
    assert_eq!(crate::labels::schema_edit_tables(1), "1 table");
    assert_eq!(crate::labels::schema_edit_tables(3), "3 tables");
    assert_eq!(
        crate::labels::schema_edit_discard_confirm(1),
        "Discard 1 pending change?"
    );
    assert_eq!(crate::labels::schema_edit_errors(1), "1 error");

    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    harness.with(|document, _, cx| document.toggle_column_nullable("ref", cx));
    let summary = harness.read(|document| {
        dbflux_i18n::t!(
            "document.schema_viz.edit.bar.pending",
            changes = crate::labels::schema_edit_pending_changes(document.edit.summary.pending),
            tables = crate::labels::schema_edit_tables(document.edit.summary.tables_touched)
        )
    });
    assert_eq!(summary, "1 pending change \u{b7} 1 table");
}

#[gpui::test]
fn a_foreign_key_form_stages_a_key_and_edits_it(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);

    harness.stage_foreign_key("customer_id", 0);

    let row = harness
        .model()
        .constraints
        .iter()
        .find(|row| row.class == ConstraintClass::ForeignKey)
        .cloned()
        .expect("the key is listed");
    assert_eq!(row.name, "orders_customer_id_fkey");
    assert_eq!(
        row.detail,
        "customer_id \u{2192} customers (id) \u{b7} ON DELETE NO ACTION"
    );
    assert_eq!(row.marker, Some(PendingMarker::New));
    assert!(
        harness.read(|document| document.edit.inspector.form.is_none()),
        "staging closes the form"
    );
    assert_eq!(harness.pending(), 1);
    assert_eq!(harness.edge_count(), 1, "the canvas draws the new edge");

    harness.with(|document, _, cx| {
        document.revert_constraint(ConstraintClass::ForeignKey, "orders_customer_id_fkey", cx);
    });
    assert_eq!(harness.pending(), 0, "reverting a new key removes it");
}

#[gpui::test]
fn an_existing_foreign_key_is_changed_through_the_form(cx: &mut TestAppContext) {
    let mut with_key = orders();
    with_key.foreign_keys = Some(vec![dbflux_core::ForeignKeyInfo {
        name: "orders_customer_id_fkey".to_owned(),
        columns: vec!["customer_id".to_owned()],
        referenced_table: "customers".to_owned(),
        referenced_schema: None,
        referenced_columns: vec!["id".to_owned()],
        on_delete: Some("CASCADE".to_owned()),
        on_update: None,
    }]);
    let mut harness = editing(cx, EVERYTHING, vec![customers(), with_key]);

    harness.with(|document, _, cx| {
        document.open_constraint_form(
            ConstraintClass::ForeignKey,
            Some("orders_customer_id_fkey"),
            cx,
        );
        document.form_set_action(true, 1, cx);
    });
    let (preview, accepted) = harness.read(|document| {
        let form = document.edit.inspector.form.as_ref().expect("form is open");
        (form.preview(), form.accepted())
    });
    assert_eq!(
        preview,
        "FOREIGN KEY (customer_id) REFERENCES customers (id) ON DELETE RESTRICT ON UPDATE NO ACTION"
    );
    assert!(accepted);

    harness.with(|document, _, cx| document.stage_form(cx));

    let row = harness
        .model()
        .constraints
        .iter()
        .find(|row| row.class == ConstraintClass::ForeignKey)
        .cloned()
        .expect("the key is listed");
    assert_eq!(row.marker, Some(PendingMarker::Changed));
    assert_eq!(
        row.was.as_deref(),
        Some("customer_id \u{2192} customers (id) \u{b7} ON DELETE CASCADE")
    );
    assert_eq!(harness.pending(), 1, "one Review row for a modified key");

    harness.with(|document, _, cx| {
        document.revert_constraint(ConstraintClass::ForeignKey, "orders_customer_id_fkey", cx);
    });
    assert_eq!(harness.pending(), 0);
}

#[gpui::test]
fn a_refused_foreign_key_stays_in_the_form_and_stages_nothing(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);

    harness.with(|document, _, cx| {
        document.open_constraint_form(ConstraintClass::ForeignKey, None, cx);
        document.form_toggle_column("ref", cx);
        document.form_set_ref_table(0, cx);
    });
    let verdict = harness
        .read(|document| {
            document
                .edit
                .inspector
                .form
                .as_ref()
                .and_then(|form| form.verdict.clone())
        })
        .expect("the designer answers");
    assert!(!verdict.accepted);
    assert_eq!(
        verdict.message,
        "text does not match bigint. Change the column type or pick another column."
    );

    harness.with(|document, _, cx| document.stage_form(cx));

    assert!(
        harness.read(|document| document.edit.inspector.form.is_some()),
        "the form stays open"
    );
    assert_eq!(harness.pending(), 0);
    assert_eq!(harness.edge_count(), 0);

    harness.with(|document, _, cx| document.form_toggle_column("ref", cx));
    let message = harness
        .read(|document| {
            document
                .edit
                .inspector
                .form
                .as_ref()
                .and_then(|form| form.verdict.clone())
        })
        .map(|verdict| verdict.message);
    assert_eq!(message.as_deref(), Some("Pick at least one column."));
}

#[gpui::test]
fn the_form_offers_the_five_standard_actions(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);

    harness.with(|document, _, cx| {
        document.open_constraint_form(ConstraintClass::ForeignKey, None, cx);
        document.form_toggle_column("customer_id", cx);
        document.form_set_ref_table(0, cx);
    });
    for (index, action) in [
        "NO ACTION",
        "RESTRICT",
        "CASCADE",
        "SET NULL",
        "SET DEFAULT",
    ]
    .into_iter()
    .enumerate()
    {
        harness.with(move |document, _, cx| document.form_set_action(false, index, cx));
        let (preview, accepted) = harness.read(|document| {
            let form = document.edit.inspector.form.as_ref().expect("form");
            (form.preview(), form.accepted())
        });
        assert!(
            preview.ends_with(&format!("ON UPDATE {action}")),
            "{preview}"
        );
        assert!(accepted, "{action} is accepted");
    }
    assert_eq!(dbflux_schema_viz::designer::REFERENTIAL_ACTIONS.len(), 5);
}

#[gpui::test]
fn unique_and_check_constraints_are_added_and_dropped(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);

    harness.with(|document, _, cx| {
        document.open_constraint_form(ConstraintClass::Unique, None, cx);
        document.form_toggle_column("ref", cx);
        document.stage_form(cx);
        document.open_constraint_form(ConstraintClass::Check, None, cx);
        document.form_set_text("ref <> ''", cx);
        document.stage_form(cx);
    });
    let rows = harness.model().constraints;
    let unique = rows
        .iter()
        .find(|row| row.class == ConstraintClass::Unique)
        .expect("unique listed");
    assert_eq!(
        (unique.name.as_str(), unique.detail.as_str()),
        ("orders_ref_key", "ref")
    );
    let check = rows
        .iter()
        .find(|row| row.class == ConstraintClass::Check)
        .expect("check listed");
    assert_eq!(
        (check.name.as_str(), check.detail.as_str()),
        ("orders_check", "ref <> ''")
    );
    assert_eq!(harness.pending(), 2);

    harness.with(|document, _, cx| {
        document.drop_constraint(ConstraintClass::Unique, "orders_ref_key", cx);
        document.drop_constraint(ConstraintClass::Check, "orders_check", cx);
    });
    assert_eq!(
        harness.pending(),
        0,
        "constraints added here vanish when dropped"
    );
    assert!(
        harness
            .model()
            .constraints
            .iter()
            .all(|row| row.class == ConstraintClass::PrimaryKey),
        "only the key the table started with is left"
    );
}

#[gpui::test]
fn a_check_expression_is_rewritten_by_a_rename_and_is_not_a_change(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), with_check()]);

    assert!(harness.edit_cell("ref", CellField::Name, "reference"));

    let check = harness
        .model()
        .constraints
        .into_iter()
        .find(|row| row.class == ConstraintClass::Check)
        .expect("the check is listed");
    assert_eq!(
        check.detail, "reference <> ''",
        "the expression follows the rename"
    );
    assert_eq!(check.marker, None, "the check is not a change");
    assert_eq!(harness.pending(), 1, "only the rename");

    harness.with(|document, _, cx| {
        document.open_constraint_form(ConstraintClass::Check, Some("orders_ref_check"), cx);
        document.form_set_text("reference <> 'x'", cx);
        document.stage_form(cx);
    });
    let check = harness
        .model()
        .constraints
        .into_iter()
        .find(|row| row.class == ConstraintClass::Check)
        .expect("the check is listed");
    assert_eq!(
        check.marker,
        Some(PendingMarker::Changed),
        "an edit of the text is a change"
    );
    assert_eq!(harness.pending(), 2);
}

#[gpui::test]
fn what_the_connection_cannot_change_is_gated_with_the_reason(cx: &mut TestAppContext) {
    let mut harness = editing(
        cx,
        CodeGenCapabilities::SQL_FULL,
        vec![customers(), orders()],
    );

    let existing = harness.column("ref");
    let (rename, drop_column, add_unique, new_table_unique) = harness.gates(|document, cx| {
        (
            document.column_gate(&existing, super::ColumnControl::Rename, cx),
            document.column_gate(&existing, super::ColumnControl::Drop, cx),
            document.constraint_gate(ConstraintClass::Unique, true, false, false, cx),
            document.constraint_gate(ConstraintClass::Unique, true, false, true, cx),
        )
    });
    assert_eq!(
        rename.unwrap_err(),
        "This driver cannot rename a column of an existing table."
    );
    assert_eq!(
        drop_column.unwrap_err(),
        "This driver cannot drop a column of an existing table."
    );
    assert_eq!(
        add_unique.unwrap_err(),
        "This driver cannot change constraints on an existing table. New tables can still declare their constraints."
    );
    assert!(
        new_table_unique.is_ok(),
        "a new table inlines its constraints"
    );

    assert!(
        !harness.edit_cell("ref", CellField::Name, "reference"),
        "the cell stays closed"
    );
    assert_eq!(harness.pending(), 0);
    harness.with(|document, _, cx| {
        document.open_constraint_form(ConstraintClass::Unique, None, cx);
    });
    assert!(harness.read(|document| document.edit.inspector.form.is_none()));
}

#[gpui::test]
fn a_sqlite_like_connection_edits_columns_but_only_new_tables_declare_keys(
    cx: &mut TestAppContext,
) {
    let mut harness = editing(cx, SQLITE_LIKE, vec![customers(), orders()]);

    assert!(
        harness.edit_cell("ref", CellField::Name, "reference"),
        "columns can be renamed"
    );
    assert!(!harness.edit_cell("reference", CellField::Type, "integer"));
    let reference = harness.column("reference");
    let (alter, key) = harness.gates(|document, cx| {
        (
            document.column_gate(&reference, super::ColumnControl::Alter, cx),
            document.key_gate(cx),
        )
    });
    assert_eq!(
        alter.unwrap_err(),
        "This driver cannot change the type, nullability or default of a column of an existing table."
    );
    assert_eq!(
        key.unwrap_err(),
        "This driver cannot change constraints on an existing table. New tables can still declare their constraints."
    );
    harness.with(|document, _, cx| document.toggle_column_key("customer_id", cx));
    assert_eq!(
        harness.column("customer_id").key_position,
        None,
        "the key of an existing table is not changed"
    );
    harness.with(|document, _, cx| {
        document.open_constraint_form(ConstraintClass::ForeignKey, None, cx);
    });
    assert!(harness.read(|document| document.edit.inspector.form.is_none()));

    harness.with(|document, _, cx| document.add_table(cx));
    harness.with(|document, _, cx| document.add_column(cx));
    harness.with(|document, _, cx| document.commit_cell_edit(cx));
    harness.with(|document, _, cx| document.cancel_cell_edit(cx));
    harness.with(|document, _, cx| document.toggle_column_key("new_column", cx));
    assert!(
        harness
            .model()
            .column("new_column")
            .is_some_and(|column| column.key_position == Some(1))
    );
    harness.with(|document, _, cx| {
        document.open_constraint_form(ConstraintClass::Unique, None, cx);
    });
    assert!(harness.read(|document| document.edit.inspector.form.is_some()));
}

/// What SQLite really offers: its planner rebuilds a table, so type,
/// nullability, default and drops of existing columns need no per-statement
/// capability.
const PLANNER_ONLY: CodeGenCapabilities = CodeGenCapabilities::CRUD
    .union(CodeGenCapabilities::CREATE_TABLE)
    .union(CodeGenCapabilities::ADD_COLUMN)
    .union(CodeGenCapabilities::INLINE_FOREIGN_KEYS_ON_CREATE);

#[gpui::test]
fn a_connection_with_a_table_alter_planner_alters_and_drops_existing_columns(
    cx: &mut TestAppContext,
) {
    let mut harness = editing(cx, PLANNER_ONLY, vec![customers(), orders()]);
    harness.with(|document, _, _| document.edit.planner_override = Some(true));

    assert!(harness.edit_cell("ref", CellField::Type, "integer"));
    assert!(harness.edit_cell("ref", CellField::Default, "'n/a'"));
    harness.with(|document, _, cx| document.toggle_column_nullable("ref", cx));
    harness.with(|document, _, cx| document.drop_column("customer_id", cx));
    assert_eq!(harness.pending(), 4);
    assert!(harness.column("customer_id").dropped);

    let ref_row = harness.column("ref");
    let (alter, drop, key) = harness.gates(|document, cx| {
        (
            document.column_gate(&ref_row, super::ColumnControl::Alter, cx),
            document.column_gate(&ref_row, super::ColumnControl::Drop, cx),
            document.key_gate(cx),
        )
    });
    assert_eq!(alter, Ok(()));
    assert_eq!(drop, Ok(()));
    assert!(
        key.is_err(),
        "constraints of an existing table stay gated on their own capabilities"
    );
    harness.with(|document, _, cx| {
        document.open_constraint_form(ConstraintClass::Unique, None, cx);
    });
    assert!(harness.read(|document| document.edit.inspector.form.is_none()));
}

#[gpui::test]
fn without_a_table_alter_planner_those_changes_stay_refused(cx: &mut TestAppContext) {
    let mut harness = editing(cx, PLANNER_ONLY, vec![customers(), orders()]);
    harness.with(|document, _, _| document.edit.planner_override = Some(false));

    assert!(!harness.edit_cell("ref", CellField::Type, "integer"));
    harness.with(|document, _, cx| document.drop_column("customer_id", cx));
    assert_eq!(harness.pending(), 0);
}

fn context(harness: &mut Harness<'_>) -> dbflux_app::keymap::ContextId {
    harness.read(|document| document.active_context())
}

#[gpui::test]
fn the_keyboard_reaches_every_inspector_control(cx: &mut TestAppContext) {
    use dbflux_app::keymap::ContextId;

    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    assert_eq!(context(&mut harness), ContextId::SchemaViz);

    harness.window.simulate_keystrokes("enter");
    assert_eq!(
        context(&mut harness),
        ContextId::SchemaInspector,
        "Enter moves in"
    );

    harness.window.simulate_keystrokes("j j");
    assert_eq!(harness.read(|document| document.edit.inspector.row), 2);
    harness.window.simulate_keystrokes("k");
    assert_eq!(harness.read(|document| document.edit.inspector.row), 1);

    harness.window.simulate_keystrokes("enter");
    assert_eq!(
        context(&mut harness),
        ContextId::TextInput,
        "Enter edits the name cell"
    );
    harness.window.simulate_keystrokes("escape");
    assert_eq!(
        context(&mut harness),
        ContextId::SchemaInspector,
        "Escape cancels the edit"
    );
    assert_eq!(harness.pending(), 0);

    harness.window.simulate_keystrokes("tab tab");
    assert_eq!(harness.read(|document| document.edit.inspector.cell), 2);
    harness.window.simulate_keystrokes("space");
    assert!(
        !harness.column("customer_id").nullable,
        "Space toggles Null"
    );
    harness.window.simulate_keystrokes("shift-tab tab tab tab");
    assert_eq!(harness.read(|document| document.edit.inspector.cell), 4);
    harness.window.simulate_keystrokes("space");
    assert_eq!(
        harness.column("customer_id").key_position,
        Some(2),
        "Space toggles the key"
    );

    harness.window.simulate_keystrokes("j d");
    assert!(harness.read(|document| document.edit.inspector.confirm_drop.is_some()));
    harness.window.simulate_keystrokes("escape");
    assert!(
        harness
            .model()
            .column("ref")
            .is_some_and(|column| !column.dropped)
    );
    harness.window.simulate_keystrokes("delete");
    assert!(
        harness.read(|document| document.edit.inspector.confirm_drop.is_some()),
        "Delete asks first"
    );
    harness.window.simulate_keystrokes("enter");
    assert!(harness.column("ref").dropped, "Enter confirms the drop");
    harness.window.simulate_keystrokes("u");
    assert!(!harness.column("ref").dropped, "U reverts the row");

    harness.window.simulate_keystrokes("a");
    assert_eq!(
        context(&mut harness),
        ContextId::TextInput,
        "A adds a column and edits its name"
    );
    harness.window.simulate_keystrokes("escape");

    harness.window.simulate_keystrokes("c");
    assert!(harness.read(|document| document.edit.inspector.chooser.is_some()));
    harness.window.simulate_keystrokes("j enter");
    assert!(
        harness.read(|document| document
            .edit
            .inspector
            .form
            .as_ref()
            .is_some_and(|form| form.class == ConstraintClass::Unique)),
        "C offers the kinds, J moves, Enter opens the form"
    );
    assert_eq!(
        harness.read(|document| document.edit.inspector.form.as_ref().map(|form| form.focus)),
        Some(super::FormField::Columns),
        "the form opens on the columns"
    );
    harness.window.simulate_keystrokes("space enter");
    assert!(
        harness
            .model()
            .constraint(ConstraintClass::Unique, "orders_id_key")
            .is_some(),
        "Space picks the chip, Enter stages"
    );

    harness.window.simulate_keystrokes("escape");
    assert_eq!(
        context(&mut harness),
        ContextId::SchemaViz,
        "Escape leaves the inspector"
    );
}

#[gpui::test]
fn the_inspector_is_covered_in_every_state(cx: &mut TestAppContext) {
    use crate::keyboard_coverage::SCHEMA_DESIGNER;
    use dbflux_ui_base::keyboard_coverage::{Coverage, FrameCapture};

    let mut harness = editing(cx, EVERYTHING, vec![customers(), with_check()]);
    let document = harness.document.clone();
    let host = harness.host.clone();
    harness.window.update(|_, cx| {
        let inspector = cx.new(|cx| EditInspector::new(document.downgrade(), cx));
        host.update(cx, |host, cx| {
            host.inspector = Some(inspector.into());
            cx.notify();
        });
    });
    harness.with(|document, _, cx| {
        document.open_schema_inspector(petgraph::graph::NodeIndex::new(1), cx)
    });
    harness.window.run_until_parked();

    let menu: Vec<&str> =
        crate::schema_viz::context_menu::SchemaVizContextMenuState::build_main_actions(
            true,
            crate::schema_viz::context_menu::ViewToggles {
                show_types: true,
                show_indexes: false,
            },
        )
        .iter()
        .filter_map(|action| action.coverage_id())
        .collect();
    let coverage = || Coverage::new(SCHEMA_DESIGNER).with_menu_entries(menu.iter().copied());
    let capture = FrameCapture::observe(harness.window);

    let checked = coverage().assert_covered(&capture.frame(harness.window));
    for id in [
        "schema-inspector-add-column",
        "schema-inspector-add-constraint",
        "schema-inspector-edit-0-name",
        "schema-inspector-null-1",
        "schema-inspector-key-0",
        "schema-inspector-drop-2",
        "schema-inspector-edit-constraint-1",
    ] {
        assert!(
            checked.iter().any(|checked| checked == id),
            "{id} in {checked:?}"
        );
    }

    harness.with(|document, _, cx| {
        document.drop_column("customer_id", cx);
        document.open_chooser(cx);
    });
    let checked = coverage().assert_covered(&capture.frame(harness.window));
    for id in ["schema-inspector-choose-fk", "schema-inspector-revert-2"] {
        assert!(
            checked.iter().any(|checked| checked == id),
            "{id} in {checked:?}"
        );
    }

    harness.with(|document, _, cx| {
        document.edit.inspector.chooser = None;
        document.request_drop(RowTarget::Column("ref".to_owned()), cx);
    });
    let checked = coverage().assert_covered(&capture.frame(harness.window));
    for id in [
        "schema-inspector-drop-confirm",
        "schema-inspector-drop-cancel",
    ] {
        assert!(
            checked.iter().any(|checked| checked == id),
            "{id} in {checked:?}"
        );
    }

    harness.with(|document, _, cx| {
        document.cancel_drop_row(cx);
        document.open_constraint_form(ConstraintClass::ForeignKey, None, cx);
        document.form_toggle_column("id", cx);
        document.form_set_ref_table(0, cx);
    });
    let checked = coverage().assert_covered(&capture.frame(harness.window));
    for id in [
        "schema-inspector-form-stage",
        "schema-inspector-form-cancel",
        "schema-inspector-form-column-0",
        "schema-inspector-form-ref-column-0",
    ] {
        assert!(
            checked.iter().any(|checked| checked == id),
            "{id} in {checked:?}"
        );
    }
}

/// A table added in the changeset, selected, with the inspector holding the
/// keyboard, a cell open and a constraint form open.
fn busy_on_a_new_table(harness: &mut Harness<'_>) {
    harness.with(|document, _, cx| document.add_table(cx));
    harness.with(|document, _, cx| document.focus_inspector(cx));
    harness.with(|document, _, cx| {
        document.open_constraint_form(ConstraintClass::Unique, None, cx);
    });
    assert!(harness.read(|document| document.edit.inspector.form.is_some()));
}

/// Every key that acts on a table, as the inspector and the canvas send it.
fn press_every_table_key(harness: &mut Harness<'_>) {
    for key in ["space", "d", "u", "a", "c", "enter", "escape", "j", "k"] {
        harness.window.simulate_keystrokes(key);
    }
    harness.with(|document, _, cx| {
        document.toggle_column_key("id", cx);
        document.toggle_column_nullable("id", cx);
        document.revert_column("id", cx);
        document.add_column(cx);
        document.open_constraint_form(ConstraintClass::Check, None, cx);
    });
}

fn assert_inspector_cleared(harness: &mut Harness<'_>) {
    let (selected, table, editing, form, focused) = harness.read(|document| {
        let inspector = &document.edit.inspector;
        (
            document.selected_node,
            inspector.table.clone(),
            inspector.editing.clone(),
            inspector.form.is_some(),
            inspector.focused,
        )
    });
    assert_eq!(selected, None, "the table is gone, so is the selection");
    assert_eq!(table, None);
    assert_eq!(editing, None);
    assert!(!form && !focused, "no form or keyboard left behind");
}

#[gpui::test]
fn undoing_the_selected_new_table_clears_the_inspector_and_keys_do_nothing(
    cx: &mut TestAppContext,
) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    busy_on_a_new_table(&mut harness);

    harness.with(|document, _, cx| document.undo_edit(cx));
    assert_inspector_cleared(&mut harness);

    press_every_table_key(&mut harness);
    assert_eq!(harness.pending(), 0, "no key re-created or edited anything");
    assert_eq!(harness.node_count(), 2);
}

#[gpui::test]
fn discarding_the_changes_clears_the_inspector_of_a_vanished_table(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    busy_on_a_new_table(&mut harness);

    harness.with(|document, _, cx| document.discard_changes(cx));
    assert_inspector_cleared(&mut harness);

    press_every_table_key(&mut harness);
    assert_eq!(harness.pending(), 0);
    assert_eq!(harness.node_count(), 2);
}

/// Counts the times the document asks the workspace to close the rail.
fn count_rail_closes(harness: &mut Harness<'_>) -> std::rc::Rc<std::cell::Cell<usize>> {
    let closes = std::rc::Rc::new(std::cell::Cell::new(0));
    let document = harness.document.clone();
    let seen = closes.clone();
    harness.window.update(|_, cx| {
        cx.subscribe(
            &document,
            move |_, event: &crate::handle::DocumentEvent, _| {
                if matches!(event, crate::handle::DocumentEvent::CloseInspector) {
                    seen.set(seen.get() + 1);
                }
            },
        )
        .detach();
    });
    closes
}

#[gpui::test]
fn the_inspector_island_closes_when_its_table_no_longer_exists(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    let closes = count_rail_closes(&mut harness);
    harness.with(|document, _, cx| document.add_table(cx));
    harness.with(|document, _, cx| document.focus_inspector(cx));
    assert!(
        harness.read(|document| document.schema_inspector_title.is_some()),
        "the island is open on the new table"
    );

    harness.with(|document, _, cx| document.undo_edit(cx));
    assert!(
        harness.read(|document| document.schema_inspector_title.is_none()),
        "undo removed the table, so the island has nothing to show"
    );
    assert_eq!(closes.get(), 1, "the workspace is asked to close the rail");
}

#[gpui::test]
fn the_inspector_island_closes_when_the_selection_is_gone_after_a_reload(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    let closes = count_rail_closes(&mut harness);
    harness.with(|document, _, cx| document.focus_inspector(cx));
    assert!(harness.read(|document| document.schema_inspector_title.is_some()));

    harness.with(|document, _, cx| {
        document.selected_node = None;
        document.close_orphaned_inspector(cx);
    });
    assert!(harness.read(|document| document.schema_inspector_title.is_none()));
    assert_eq!(closes.get(), 1);

    harness.with(|document, _, cx| document.close_orphaned_inspector(cx));
    assert_eq!(closes.get(), 1, "a closed island is not closed again");
}

#[gpui::test]
fn dropping_the_selected_new_table_clears_the_inspector(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    busy_on_a_new_table(&mut harness);

    harness.with(|document, _, cx| {
        let table = document.selected_table_ref().expect("the new table");
        document.designer_apply(
            dbflux_schema_viz::designer::DesignOperation::DropTable { table },
            None,
            cx,
        );
    });
    assert_inspector_cleared(&mut harness);

    press_every_table_key(&mut harness);
    assert_eq!(harness.pending(), 0);
}

#[gpui::test]
fn an_open_cell_never_lands_on_another_table_than_the_one_it_was_opened_on(
    cx: &mut TestAppContext,
) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    harness.with(|document, _, cx| document.focus_inspector(cx));
    harness.with(|document, _, cx| document.begin_cell_edit("id", CellField::Type, cx));
    harness.with(|document, _, _| document.set_cell_text("integer"));

    harness.select(0);
    harness.with(|document, _, cx| document.press_enter_in_text(cx));

    assert_eq!(harness.pending(), 0, "customers.id was not retyped");
    let open = harness.read(|document| document.edit.inspector.editing.clone());
    assert_eq!(open, None, "the stale edit is dropped");
}

#[gpui::test]
fn ctrl_l_moves_the_keyboard_to_the_inspector_and_ctrl_h_back_keeping_the_table(
    cx: &mut TestAppContext,
) {
    use dbflux_app::keymap::ContextId;

    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    assert_eq!(context(&mut harness), ContextId::SchemaViz);

    harness.window.simulate_keystrokes("ctrl-l");
    assert_eq!(context(&mut harness), ContextId::SchemaInspector);
    assert_eq!(
        harness.read(|document| document.edit.inspector.table.clone()),
        Some(dbflux_core::TableRef {
            schema: None,
            name: "orders".to_owned()
        })
    );

    harness.window.simulate_keystrokes("ctrl-h");
    assert_eq!(context(&mut harness), ContextId::SchemaViz);
    assert!(
        harness.read(|document| document.selected_node.is_some()),
        "the table stays selected"
    );
}

#[gpui::test]
fn ctrl_l_without_a_selected_table_stays_on_the_canvas(cx: &mut TestAppContext) {
    use dbflux_app::keymap::ContextId;

    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    harness.with(|document, _, cx| {
        document.selected_node = None;
        cx.notify();
    });

    harness.window.simulate_keystrokes("ctrl-l");
    assert_eq!(context(&mut harness), ContextId::SchemaViz);
}

/// 06 gives the picker one outcome: Enter stages the key and selects its
/// edge. Changing a key that exists is the inspector's edit path (Enter on
/// its row), which opens the form of 04 filled with the key.
#[gpui::test]
fn enter_on_an_existing_foreign_key_row_opens_the_prefilled_form_while_the_picker_stages(
    cx: &mut TestAppContext,
) {
    let mut with_key = orders();
    with_key.foreign_keys = Some(vec![dbflux_core::ForeignKeyInfo {
        name: "orders_customer_id_fkey".to_owned(),
        columns: vec!["customer_id".to_owned()],
        referenced_table: "customers".to_owned(),
        referenced_schema: None,
        referenced_columns: vec!["id".to_owned()],
        on_delete: Some("CASCADE".to_owned()),
        on_update: None,
    }]);
    let mut harness = editing(cx, EVERYTHING, vec![customers(), with_key]);

    harness.window.simulate_keystrokes("ctrl-l");
    let row = harness
        .model()
        .constraints
        .iter()
        .position(|row| row.class == ConstraintClass::ForeignKey)
        .expect("the key is listed")
        + harness.model().columns.len();
    harness.with(move |document, _, _| document.edit.inspector.row = row);
    harness.window.simulate_keystrokes("enter");

    let (existing, columns, on_delete, pending) = harness.read(|document| {
        let form = document.edit.inspector.form.as_ref().expect("form opens");
        (
            form.existing.clone(),
            form.columns.clone(),
            form.on_delete.clone(),
            document.edit.summary.pending,
        )
    });
    assert_eq!(existing.as_deref(), Some("orders_customer_id_fkey"));
    assert_eq!(columns, vec!["customer_id".to_owned()]);
    assert_eq!(on_delete.as_deref(), Some("CASCADE"));
    assert_eq!(pending, 0, "opening the form stages nothing");

    harness.window.simulate_keystrokes("escape ctrl-h");
    harness.window.simulate_keystrokes("f down enter enter");
    assert_eq!(
        harness.pending(),
        1,
        "the picker stages the key it creates directly"
    );
}

/// Every text the inspector's accessibility tree reports that holds `needle`,
/// by the element that reports it.
fn texts_with(frame: &gpui::AccessibilityFrame, needle: &str) -> Vec<(String, String)> {
    frame
        .nodes()
        .filter(|(_, node)| node.content_text().contains(needle))
        .map(|(_, node)| (node.path().to_string(), node.content_text().to_string()))
        .collect()
}

#[gpui::test]
fn a_refused_edit_shows_its_reason_once_full_width_and_without_the_schema(cx: &mut TestAppContext) {
    use dbflux_ui_base::keyboard_coverage::FrameCapture;

    let mut tables = vec![customers(), orders()];
    for table in &mut tables {
        table.schema = Some("main".to_owned());
    }
    let mut harness = editing(cx, EVERYTHING, tables);
    mount_inspector(&mut harness);
    let capture = FrameCapture::observe(harness.window);

    assert!(!harness.edit_cell("ref", CellField::Name, "id"));
    harness.window.run_until_parked();

    let reason = "column id already exists in table orders";
    let error = harness.read(|document| {
        document
            .edit
            .inspector
            .editing
            .as_ref()
            .and_then(|edit| edit.error.clone())
    });
    assert_eq!(
        error.as_deref(),
        Some(reason),
        "a diagram of one schema does not name it"
    );

    let frame = capture.frame(harness.window);
    let row = texts_with(&frame, "already exists")
        .into_iter()
        .find(|(path, _)| path.ends_with("schema-inspector-row-2"))
        .expect("the row of the edited column reports the reason");
    assert_eq!(
        row.1.matches("already exists").count(),
        1,
        "the reason is drawn once, not again inside the name cell: {row:?}"
    );
    let line = frame
        .nodes()
        .find(|(_, node)| node.path().ends_with("schema-inspector-row-error-2"))
        .map(|(_, node)| node.content_text().to_string());
    assert_eq!(
        line.as_deref(),
        Some(reason),
        "the full-width line under the row is where the reason is drawn"
    );
}

#[gpui::test]
fn a_dropped_last_row_does_not_touch_the_bottom_of_its_table(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    harness.with(|document, _, cx| document.drop_column("ref", cx));
    harness.window.run_until_parked();

    let node = harness
        .window
        .debug_bounds("schema-node-1")
        .expect("the table is drawn");
    let row = harness
        .window
        .debug_bounds("schema-col-1-ref")
        .expect("the dropped column keeps its row");
    assert!(
        node.bottom() - row.bottom() >= gpui::px(2.0),
        "the tinted row leaves room above the border: row {row:?} in node {node:?}"
    );
}

#[gpui::test]
fn a_connection_that_cannot_change_constraints_says_so_up_front(cx: &mut TestAppContext) {
    let mut harness = editing(cx, SQLITE_LIKE, vec![customers(), with_check()]);
    mount_inspector(&mut harness);

    let reason = "This driver cannot change constraints on an existing table. New tables can still declare their constraints.";
    assert_eq!(
        harness.gates(|document, cx| document.add_constraint_gate(cx)),
        Err(reason.to_owned()),
        "the gate says why"
    );
    assert!(
        harness
            .window
            .debug_bounds("schema-inspector-constraints-locked")
            .is_some(),
        "the constraints section carries the inline banner"
    );

    harness.with(|document, _, cx| document.open_chooser(cx));
    harness.window.run_until_parked();
    assert_eq!(
        harness.read(|document| document.edit.inspector.chooser),
        None,
        "no chooser opens just to fail afterwards"
    );
    assert!(
        harness.read(|document| document.pending_toast.is_none()),
        "and no toast: the banner already says why"
    );
}

#[gpui::test]
fn the_constraint_rows_of_an_existing_table_cannot_be_edited_when_the_connection_cannot_change_them(
    cx: &mut TestAppContext,
) {
    let mut harness = editing(cx, SQLITE_LIKE, vec![customers(), with_check()]);
    mount_inspector(&mut harness);
    let check_row = harness
        .model()
        .constraints
        .iter()
        .position(|row| row.class == ConstraintClass::Check)
        .expect("the check is listed")
        + harness.model().columns.len();

    harness.with(move |document, _, cx| {
        document.edit.inspector.row = check_row;
        document.activate_cursor(cx);
    });
    harness.window.run_until_parked();

    assert!(
        harness.read(|document| document.edit.inspector.form.is_none()),
        "Enter on a locked row opens no form"
    );
    assert!(harness.read(|document| document.pending_toast.is_none()));
    assert_eq!(harness.pending(), 0);
}

#[gpui::test]
fn add_constraint_stays_available_where_the_connection_can_change_constraints(
    cx: &mut TestAppContext,
) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), with_check()]);
    mount_inspector(&mut harness);

    assert_eq!(
        harness.gates(|document, cx| document.add_constraint_gate(cx)),
        Ok(())
    );
    assert!(
        harness
            .window
            .debug_bounds("schema-inspector-constraints-locked")
            .is_none(),
        "no banner when constraints can be changed"
    );
    harness.with(|document, _, cx| document.open_chooser(cx));
    assert_eq!(
        harness.read(|document| document.edit.inspector.chooser),
        Some(0)
    );
}

#[gpui::test]
fn a_new_table_keeps_add_constraint_on_a_connection_that_locks_existing_ones(
    cx: &mut TestAppContext,
) {
    let mut harness = editing(cx, SQLITE_LIKE, vec![customers(), orders()]);
    harness.with(|document, _, cx| document.add_table(cx));
    harness.with(|document, _, cx| document.commit_cell_edit(cx));
    mount_inspector_on_selection(&mut harness);

    assert_eq!(
        harness.gates(|document, cx| document.add_constraint_gate(cx)),
        Ok(()),
        "a new table declares its constraints in CREATE TABLE"
    );
    assert!(
        harness
            .window
            .debug_bounds("schema-inspector-constraints-locked")
            .is_none()
    );
}

fn mount_inspector_on_selection(harness: &mut Harness<'_>) {
    let document = harness.document.clone();
    let host = harness.host.clone();
    harness.window.update(|_, cx| {
        let inspector = cx.new(|cx| EditInspector::new(document.downgrade(), cx));
        host.update(cx, |host, cx| {
            host.inspector = Some(inspector.into());
            cx.notify();
        });
    });
    harness.with(|document, _, cx| {
        if let Some(node) = document.selected_node {
            document.open_schema_inspector(node, cx);
        }
    });
    harness.window.run_until_parked();
}

#[gpui::test]
fn the_edit_inspector_asks_the_rail_for_the_artboard_width(cx: &mut TestAppContext) {
    let harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    let document = harness.document.clone();
    let inspector: gpui::AnyView = harness.window.update(|_, cx| {
        cx.new(|cx| EditInspector::new(document.downgrade(), cx))
            .into()
    });

    assert_eq!(
        crate::schema_viz::inspector_min_width(&inspector),
        Some(gpui::px(460.0)),
        "03 draws the edit inspector 460 px wide"
    );

    let other: gpui::AnyView = harness
        .window
        .update(|_, cx| cx.new(|_| gpui::Empty).into());
    assert_eq!(
        crate::schema_viz::inspector_min_width(&other),
        None,
        "the rails of other documents keep their width"
    );
}

#[gpui::test]
fn a_foreign_key_that_no_longer_holds_says_why_at_the_key_and_in_the_error_chip(
    cx: &mut TestAppContext,
) {
    use dbflux_schema_viz::designer::DesignOperation;

    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    harness.stage_foreign_key("customer_id", 0);
    let customers_table = TableRef {
        schema: None,
        name: "customers".to_owned(),
    };
    harness.with(|document, _, cx| {
        document.designer_apply(
            DesignOperation::ChangeColumnType {
                table: customers_table,
                column: "id".to_owned(),
                type_name: "text".to_owned(),
            },
            None,
            cx,
        );
    });
    harness.window.run_until_parked();
    assert_eq!(
        harness.read(|document| document.edit.summary.errors),
        1,
        "the key no longer matches its target"
    );

    // The designer is looking at customers when the chip is clicked.
    harness.select(0);
    mount_inspector_on_selection(&mut harness);
    let chip = harness
        .window
        .debug_bounds("schema-edit-errors")
        .expect("the edit bar says there is an error");
    harness
        .window
        .simulate_click(chip.center(), gpui::Modifiers::none());
    harness.window.run_until_parked();

    assert_eq!(
        harness.read(|document| document.selected_table().map(|table| table.name)),
        Some("orders".to_owned()),
        "the chip selects the table the problem is about"
    );
    let model = harness.model();
    let reason = model
        .constraints
        .iter()
        .find_map(|row| row.issue.clone())
        .expect("the foreign key row carries the reason");
    assert_eq!(
        reason,
        "Foreign key column customer_id is bigint but referenced column id is text."
    );
    assert_eq!(
        model
            .column("customer_id")
            .and_then(|column| column.issue.clone()),
        Some(reason.clone()),
        "and so does the column it is about"
    );
    assert_eq!(
        harness.read(|document| document.edit.inspector.row),
        model.columns.len()
            + model
                .constraints
                .iter()
                .position(|row| row.class == ConstraintClass::ForeignKey)
                .expect("the foreign key is listed"),
        "the cursor is on the foreign key"
    );
    assert!(
        harness
            .window
            .debug_bounds("schema-inspector-constraint-issue-1")
            .is_some(),
        "the reason is drawn under the key"
    );
    assert!(
        harness
            .window
            .debug_bounds("schema-inspector-column-issue-1")
            .is_some(),
        "and under the column"
    );
    let lines = harness.read(|document| document.edit.summary.error_lines());
    assert_eq!(lines.len(), 1);
    assert!(
        lines[0].starts_with("orders \u{b7} ") && lines[0].ends_with(&reason),
        "the chip's tooltip names where and why: {lines:?}"
    );
}

#[gpui::test]
fn dropping_a_column_a_check_uses_is_refused_under_its_row_and_not_in_a_toast(
    cx: &mut TestAppContext,
) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), with_check()]);
    harness.select(1);
    mount_inspector_on_selection(&mut harness);
    harness.with(|document, _, cx| {
        document.request_drop(RowTarget::Column("ref".to_owned()), cx);
        document.confirm_drop_row(cx);
    });
    harness.window.run_until_parked();

    assert_eq!(harness.pending(), 0, "nothing was dropped");
    assert!(
        harness.read(|document| document.pending_toast.is_none()),
        "no toast covers the edit bar"
    );
    assert_eq!(
        harness.column("ref").issue.as_deref(),
        Some("Column ref of table orders is used by constraint orders_ref_check."),
        "a sentence, naming no schema"
    );
    let row = harness
        .window
        .debug_bounds("schema-inspector-column-issue-2")
        .expect("the reason is drawn under the row");
    assert!(
        row.size.width > gpui::px(100.0),
        "a full-width line: {row:?}"
    );

    harness.with(|document, _, cx| document.toggle_column_nullable("ref", cx));
    assert_eq!(
        harness.column("ref").issue,
        None,
        "the next thing the user does clears it"
    );
}

#[gpui::test]
fn the_header_and_the_badge_count_the_columns_the_table_will_have(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    harness.with(|document, _, cx| document.drop_column("ref", cx));
    let model = harness.model();
    assert_eq!(model.columns.len(), 3, "the dropped column stays listed");
    assert_eq!(
        model.live_column_count(),
        2,
        "but both the header and the badge count what remains"
    );
    assert_eq!(model.live_constraint_count(), model.constraints.len());
}

#[gpui::test]
fn the_type_cell_holds_the_common_types_whole(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    mount_inspector(&mut harness);
    assert!(harness.edit_cell("ref", CellField::Type, "DOUBLE PRECISION"));
    harness.window.run_until_parked();

    let cell = harness
        .window
        .debug_bounds("schema-inspector-edit-2-type")
        .expect("the type cell is drawn");
    // 16 characters of the editor's font at the row size, with the cell's
    // padding, need about 120 px; the old 72 px cell cut TIMESTAMP.
    assert!(
        cell.size.width >= gpui::px(120.0),
        "DOUBLE PRECISION fits its cell: {cell:?}"
    );
    let name = harness
        .window
        .debug_bounds("schema-inspector-edit-2-name")
        .expect("the name cell is drawn");
    assert!(
        name.size.width >= gpui::px(80.0),
        "the name keeps its minimum: {name:?}"
    );
}

#[gpui::test]
fn undo_closes_the_open_edit_it_undid(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    mount_inspector(&mut harness);
    assert!(harness.edit_cell("ref", CellField::Type, "integer"));
    assert_eq!(harness.pending(), 1);

    harness.with(|document, _, cx| document.begin_cell_edit("ref", CellField::Name, cx));
    assert!(harness.read(|document| document.edit.inspector.editing.is_some()));
    harness.with(|document, _, cx| document.undo_edit(cx));
    harness.window.run_until_parked();

    assert_eq!(harness.pending(), 0, "the change is undone");
    assert!(
        harness.read(|document| document.edit.inspector.editing.is_none()),
        "and no cell keeps its edit outline"
    );
}

/// Debug selectors are `'static`; a test leaks the few it builds.
fn leaked(name: String) -> &'static str {
    Box::leak(name.into_boxed_str())
}

fn payments() -> TableInfo {
    super::super::tests::table(
        "payments",
        &[("id", "bigint", true), ("customer_id", "bigint", false)],
    )
}

/// Two tables whose key to `customers` stops holding once its id is text.
fn two_broken_keys(cx: &mut TestAppContext) -> Harness<'_> {
    use dbflux_schema_viz::designer::DesignOperation;

    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders(), payments()]);
    harness.select(1);
    harness.stage_foreign_key("customer_id", 0);
    harness.select(2);
    harness.stage_foreign_key("customer_id", 0);
    harness.with(|document, _, cx| {
        document.designer_apply(
            DesignOperation::ChangeColumnType {
                table: TableRef {
                    schema: None,
                    name: "customers".to_owned(),
                },
                column: "id".to_owned(),
                type_name: "text".to_owned(),
            },
            None,
            cx,
        );
    });
    harness.window.run_until_parked();
    harness
}

#[gpui::test]
fn a_table_and_a_cell_with_a_designer_issue_are_ringed_red(cx: &mut TestAppContext) {
    let harness = two_broken_keys(cx);

    for node in [1, 2] {
        assert!(
            harness
                .window
                .debug_bounds(leaked(format!("schema-node-ring-{node}")))
                .is_some(),
            "07: the node with the issue is ringed in red (node {node})"
        );
        assert!(
            harness
                .window
                .debug_bounds(leaked(format!("schema-cell-ring-{node}-customer_id")))
                .is_some(),
            "and so is the cell the reason is about (node {node})"
        );
        assert!(
            harness
                .window
                .debug_bounds(leaked(format!("schema-cell-ring-{node}-id")))
                .is_none(),
            "a cell without a problem is not"
        );
    }
    assert!(
        harness.window.debug_bounds("schema-node-ring-0").is_none(),
        "a table without a problem has no red ring"
    );
}

#[gpui::test]
fn the_node_ring_covers_the_whole_table_and_is_not_zero_sized(cx: &mut TestAppContext) {
    let harness = two_broken_keys(cx);

    for node in [1, 2] {
        let card = harness
            .window
            .debug_bounds(leaked(format!("schema-node-{node}")))
            .expect("the table is drawn");
        let ring = harness
            .window
            .debug_bounds(leaked(format!("schema-node-ring-{node}")))
            .expect("the ring is drawn");
        assert_eq!(
            ring, card,
            "the ring is the card's own outline, so it must match its bounds (node {node})"
        );
    }
}

#[gpui::test]
fn the_error_chip_goes_through_the_tables_with_issues_one_per_click(cx: &mut TestAppContext) {
    let mut harness = two_broken_keys(cx);
    harness.select(0);

    let mut visited = Vec::new();
    for _ in 0..3 {
        let chip = harness
            .window
            .debug_bounds("schema-edit-errors")
            .expect("the edit bar says there are errors");
        harness
            .window
            .simulate_click(chip.center(), gpui::Modifiers::none());
        harness.window.run_until_parked();
        visited.push(harness.read(|document| document.selected_table().map(|table| table.name)));
    }

    assert_eq!(
        visited,
        [
            Some("orders".to_owned()),
            Some("payments".to_owned()),
            Some("orders".to_owned())
        ],
        "each activation moves to the next table with an issue and wraps around"
    );
}

#[gpui::test]
fn the_revert_and_drop_buttons_of_a_changed_row_stay_inside_the_inspector(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    mount_inspector(&mut harness);
    assert!(harness.edit_cell("ref", CellField::Name, "reference"));
    harness.window.run_until_parked();

    let inspector = harness
        .window
        .debug_bounds("schema-edit-inspector")
        .expect("the inspector is drawn");
    // A renamed row carries both buttons; the unchanged one only the drop.
    for (row, buttons) in [(2, 2), (1, 1)] {
        let actions = harness
            .window
            .debug_bounds(leaked(format!("schema-inspector-actions-{row}")))
            .expect("the row's actions are drawn");
        let drop = harness
            .window
            .debug_bounds(leaked(format!("schema-inspector-drop-box-{row}")))
            .expect("the drop button is drawn");
        assert!(
            drop.right() <= inspector.right(),
            "row {row}: the drop button ({drop:?}) is inside the inspector ({inspector:?})"
        );
        assert!(
            drop.right() <= actions.right() + gpui::px(0.5),
            "row {row}: the buttons fit their column: {drop:?} in {actions:?}"
        );
        if buttons == 2 {
            let revert = harness
                .window
                .debug_bounds(leaked(format!("schema-inspector-revert-box-{row}")))
                .expect("a changed row has a revert button");
            assert!(
                revert.right() <= drop.left() + gpui::px(0.5),
                "{revert:?} {drop:?}"
            );
            assert!(revert.left() >= actions.left(), "{revert:?} {actions:?}");
        }
    }
}

/// The display name the connection's own metadata gives its driver.
fn driver_name(harness: &mut Harness<'_>) -> String {
    harness.gates(|document, cx| {
        document
            .edit_connection(cx)
            .expect("the diagram has its connection")
            .metadata()
            .display_name
            .clone()
    })
}

#[gpui::test]
fn the_locked_constraints_card_says_what_the_connection_can_still_do(cx: &mut TestAppContext) {
    let mut harness = editing(cx, SQLITE_LIKE, vec![customers(), with_check()]);
    mount_inspector(&mut harness);

    // The driver is named from its metadata and the column actions from the
    // capability bits, so no driver is special-cased.
    let driver = driver_name(&mut harness);
    assert_eq!(
        harness.gates(|document, cx| document.constraints_locked_text(cx)),
        Some(format!(
            "Constraints on an existing table cannot be changed on {driver} yet. Columns can still be added, renamed and dropped."
        ))
    );
    assert!(
        harness
            .window
            .debug_bounds("schema-inspector-constraints-lock-icon")
            .is_some(),
        "07 draws the card with a lock icon"
    );
}

#[gpui::test]
fn the_locked_constraints_card_lists_only_the_column_actions_the_connection_has(
    cx: &mut TestAppContext,
) {
    let add_only = CodeGenCapabilities::CRUD
        .union(CodeGenCapabilities::CREATE_TABLE)
        .union(CodeGenCapabilities::ADD_COLUMN);
    let mut harness = editing(cx, add_only, vec![customers(), with_check()]);
    let driver = driver_name(&mut harness);
    assert_eq!(
        harness.gates(|document, cx| document.constraints_locked_text(cx)),
        Some(format!(
            "Constraints on an existing table cannot be changed on {driver} yet. Columns can still be added."
        ))
    );
}

#[gpui::test]
fn the_locked_constraints_card_says_only_the_lock_when_no_column_action_is_left(
    cx: &mut TestAppContext,
) {
    let mut harness = editing(
        cx,
        CodeGenCapabilities::CRUD.union(CodeGenCapabilities::CREATE_TABLE),
        vec![customers(), with_check()],
    );
    let driver = driver_name(&mut harness);
    assert_eq!(
        harness.gates(|document, cx| document.constraints_locked_text(cx)),
        Some(format!(
            "Constraints on an existing table cannot be changed on {driver} yet."
        ))
    );
}

#[gpui::test]
fn no_locked_card_text_where_constraints_can_change(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), with_check()]);
    assert_eq!(
        harness.gates(|document, cx| document.constraints_locked_text(cx)),
        None
    );
}

#[gpui::test]
fn the_inspector_footer_is_pinned_and_hints_the_way_back_to_the_canvas(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    mount_inspector(&mut harness);

    let inspector = harness
        .window
        .debug_bounds("schema-edit-inspector")
        .expect("the inspector is drawn");
    let footer = harness
        .window
        .debug_bounds("schema-inspector-footer")
        .expect("03: the footer is drawn");
    assert!(
        (inspector.bottom() - footer.bottom()).abs() < gpui::px(1.5),
        "03 pins the footer to the bottom of the inspector: {footer:?} in {inspector:?}"
    );
    let hint = harness
        .window
        .debug_bounds("schema-inspector-footer-hint")
        .expect("03 shows the key that goes back to the canvas");
    assert!(
        hint.left() >= footer.left() && hint.right() <= footer.right(),
        "{hint:?} in {footer:?}"
    );
    assert_eq!(
        harness.read(|_| {
            dbflux_ui_base::keymap::shortcut_label(
                dbflux_app::keymap::ContextId::SchemaInspector,
                dbflux_app::keymap::Command::FocusLeft,
            )
            .map(|label| label.to_string())
        }),
        Some("Ctrl H".to_owned()),
        "the hint is the binding the inspector answers"
    );
}

#[gpui::test]
fn the_foreign_key_form_words_its_verdicts_as_sentences(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);

    let verdict = |harness: &mut Harness<'_>| {
        harness.read(|document| {
            document
                .edit
                .inspector
                .form
                .as_ref()
                .and_then(|form| form.verdict.as_ref())
                .map(|verdict| (verdict.accepted, verdict.message.clone()))
        })
    };

    harness.with(|document, _, cx| {
        document.open_constraint_form(ConstraintClass::ForeignKey, None, cx);
    });
    assert_eq!(
        verdict(&mut harness),
        Some((false, "Pick at least one column.".to_owned())),
        "no column picked"
    );

    harness.with(|document, _, cx| {
        document.form_toggle_column("customer_id", cx);
        document.form_set_ref_table(0, cx);
        document.form_toggle_ref_column("id", cx);
    });
    assert_eq!(
        verdict(&mut harness),
        Some((
            false,
            "The foreign key has 1 column but references 0.".to_owned()
        )),
        "one column against none"
    );
}

#[gpui::test]
fn add_constraint_works_on_the_first_click_while_a_cell_input_is_focused(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    mount_inspector(&mut harness);
    seat_inspector_beside_the_diagram(&mut harness);
    harness.with(|document, _, cx| document.begin_cell_edit("ref", CellField::Type, cx));
    harness.window.run_until_parked();
    assert!(
        harness.read(|document| document.edit.inspector.editing.is_some()),
        "the type input is open"
    );

    let button = harness
        .window
        .debug_bounds("schema-inspector-add-constraint-box")
        .expect("Add constraint is drawn");
    harness
        .window
        .simulate_click(button.center(), gpui::Modifiers::none());
    harness.window.run_until_parked();

    assert!(
        harness.read(|document| document.edit.inspector.chooser.is_some()),
        "the first click opens the constraint chooser"
    );
}

#[gpui::test]
fn add_column_works_on_the_first_click_while_a_cell_input_is_focused(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    mount_inspector(&mut harness);
    seat_inspector_beside_the_diagram(&mut harness);
    let before = harness.column_names("orders").len();
    harness.with(|document, _, cx| document.begin_cell_edit("ref", CellField::Type, cx));
    harness.window.run_until_parked();

    let button = harness
        .window
        .debug_bounds("schema-inspector-add-column-box")
        .expect("Add column is drawn");
    harness
        .window
        .simulate_click(button.center(), gpui::Modifiers::none());
    harness.window.run_until_parked();

    assert_eq!(
        harness.column_names("orders").len(),
        before + 1,
        "the first click adds the column"
    );
}

#[gpui::test]
fn add_column_button_adds_a_column_when_no_input_is_open(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    mount_inspector(&mut harness);
    seat_inspector_beside_the_diagram(&mut harness);
    let before = harness.column_names("orders").len();

    let button = harness
        .window
        .debug_bounds("schema-inspector-add-column-box")
        .expect("Add column is drawn");
    harness
        .window
        .simulate_click(button.center(), gpui::Modifiers::none());
    harness.window.run_until_parked();

    assert_eq!(harness.column_names("orders").len(), before + 1);
}

#[gpui::test]
fn escape_in_the_type_input_cancels_the_edit_and_leaves_the_input(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    mount_inspector(&mut harness);
    seat_inspector_beside_the_diagram(&mut harness);
    harness.with(|document, _, cx| document.begin_cell_edit("ref", CellField::Type, cx));
    harness.window.run_until_parked();
    harness.window.simulate_input("integer");
    harness.window.run_until_parked();
    assert!(harness.read(|document| document.edit.inspector.editing.is_some()));

    harness.window.simulate_keystrokes("escape");
    harness.window.run_until_parked();

    assert!(
        harness.read(|document| document.edit.inspector.editing.is_none()),
        "Escape ends the edit"
    );
    assert_eq!(
        harness.column("ref").type_name,
        "text",
        "and what was typed is not staged"
    );
    assert_eq!(harness.pending(), 0, "nothing was staged");
}

#[gpui::test]
fn a_modified_table_gets_a_diamond_before_its_title_and_an_untouched_one_does_not(
    cx: &mut TestAppContext,
) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    assert!(harness.edit_cell("ref", CellField::Name, "reference"));
    harness.window.run_until_parked();

    assert!(
        harness
            .window
            .debug_bounds("schema-node-diamond-1")
            .is_some(),
        "02: the table with changes carries the diamond"
    );
    assert!(
        harness
            .window
            .debug_bounds("schema-node-diamond-0")
            .is_none(),
        "a table without changes does not"
    );
}

#[gpui::test]
fn the_changes_chip_sits_next_to_the_table_name_in_the_inspector_header(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    mount_inspector(&mut harness);
    assert!(harness.edit_cell("ref", CellField::Name, "reference"));
    harness.window.run_until_parked();

    let name = harness
        .window
        .debug_bounds("schema-inspector-table-name")
        .expect("the table name is drawn");
    let chip = harness
        .window
        .debug_bounds("schema-inspector-changes-chip")
        .expect("the changes chip is drawn");
    assert!(
        chip.left() >= name.right()
            && chip.left() - name.right()
                <= dbflux_components::tokens::SchemaInspectorMetrics::HEADER_GAP * 2.0,
        "03: the chip follows the name instead of sitting at the far edge: name {name:?}, chip {chip:?}"
    );
    assert!(
        name.size.width < gpui::px(100.0),
        "the name takes the room its text needs, not the rest of the row: {name:?}"
    );
}

#[test]
fn a_row_with_several_markers_is_tinted_by_the_strongest() {
    use crate::schema_viz::edit::leading_marker;

    assert_eq!(leading_marker(&[]), None);
    assert_eq!(
        leading_marker(&[PendingMarker::Changed, PendingMarker::Renamed]),
        Some(PendingMarker::Renamed)
    );
    assert_eq!(
        leading_marker(&[PendingMarker::New, PendingMarker::Changed]),
        Some(PendingMarker::New)
    );
    assert_eq!(
        leading_marker(&[PendingMarker::Dropped, PendingMarker::Changed]),
        Some(PendingMarker::Dropped)
    );
}

fn escape_with_the_inspector_open(
    harness: &mut Harness<'_>,
) -> std::rc::Rc<std::cell::Cell<usize>> {
    let closes = count_rail_closes(harness);
    harness.with(|document, _, cx| {
        let node = document.selected_node.expect("a table is selected");
        document.open_schema_inspector(node, cx);
    });
    assert!(harness.read(|document| document.schema_inspector_title.is_some()));

    harness.window.simulate_keystrokes("escape");
    closes
}

#[gpui::test]
fn escape_that_clears_the_selection_closes_the_view_inspector(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        EVERYTHING,
        vec![customers(), orders()],
    );
    harness.select(1);
    let closes = escape_with_the_inspector_open(&mut harness);

    assert_eq!(harness.read(|document| document.selected_node), None);
    assert_eq!(closes.get(), 1, "nothing selected leaves no inspector rail");
    assert!(harness.read(|document| document.schema_inspector_title.is_none()));
}

#[gpui::test]
fn escape_that_clears_the_selection_closes_the_edit_inspector(cx: &mut TestAppContext) {
    let mut harness = editing(cx, EVERYTHING, vec![customers(), orders()]);
    let closes = escape_with_the_inspector_open(&mut harness);

    assert_eq!(harness.read(|document| document.selected_node), None);
    assert_eq!(closes.get(), 1, "nothing selected leaves no inspector rail");
    assert!(harness.read(|document| document.schema_inspector_title.is_none()));
}
