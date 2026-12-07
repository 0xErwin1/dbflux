//! Keyboard access to the inspector. Entering it (Enter on the selected
//! table) gives it the keyboard: J / K move between rows, Tab between the
//! cells of a column, Enter edits the cell (and stages it), Space toggles,
//! A adds a column, C a constraint, D or Delete drops the row after a
//! confirmation, U reverts it and Escape ends an edit or leaves.

use dbflux_app::keymap::{Command, ContextId};
use gpui::{Context, Window};

use super::model::{ConstraintClass, RowRef};
use super::state::{CellField, RowTarget};
use crate::schema_viz::SchemaVizDocument;

/// The kinds the add-constraint chooser offers, in the order it lists them.
pub(in crate::schema_viz) const CHOOSER_KINDS: [ConstraintClass; 3] = [
    ConstraintClass::ForeignKey,
    ConstraintClass::Unique,
    ConstraintClass::Check,
];

impl SchemaVizDocument {
    /// The key context the inspector reports while it holds the keyboard.
    pub(in crate::schema_viz) fn inspector_context(&self) -> Option<ContextId> {
        if !self.is_editing() || !self.edit.inspector.focused || self.selected_node.is_none() {
            return None;
        }
        let inspector = &self.edit.inspector;
        let in_text = inspector.editing.is_some()
            || inspector
                .form
                .as_ref()
                .is_some_and(|form| form.focus.is_text());
        Some(if in_text {
            ContextId::TextInput
        } else {
            ContextId::SchemaInspector
        })
    }

    /// Opens the inspector on the selected table and gives it the keyboard.
    pub(in crate::schema_viz) fn focus_inspector(&mut self, cx: &mut Context<Self>) {
        let Some(node) = self.selected_node else {
            return;
        };
        self.open_schema_inspector(node, cx);
        self.review.focused = false;
        self.edit.inspector.focused = true;
        self.edit.inspector.pending_focus = true;
        cx.notify();
    }

    pub(in crate::schema_viz) fn leave_inspector(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let inspector = &mut self.edit.inspector;
        inspector.focused = false;
        inspector.editing = None;
        inspector.chooser = None;
        inspector.confirm_drop = None;
        inspector.form = None;
        inspector.text_serial += 1;
        self.focus_handle.focus(window, cx);
        cx.notify();
    }

    fn step_row(&mut self, delta: isize, cx: &mut Context<Self>) {
        let rows = self.inspector_model().map_or(0, |model| model.row_count());
        if rows == 0 {
            return;
        }
        let inspector = &mut self.edit.inspector;
        inspector.row = (inspector.row as isize + delta).clamp(0, rows as isize - 1) as usize;
        inspector.refusal = None;
        cx.notify();
    }

    fn step_cell(&mut self, delta: isize, cx: &mut Context<Self>) {
        let on_column = self
            .inspector_model()
            .is_some_and(|model| self.edit.inspector.row < model.columns.len());
        if !on_column {
            return;
        }
        let inspector = &mut self.edit.inspector;
        inspector.cell =
            (inspector.cell as isize + delta).clamp(0, CellField::ALL.len() as isize - 1) as usize;
        cx.notify();
    }

    /// What Enter does on the cursor's row and cell.
    pub(in crate::schema_viz) fn activate_cursor(&mut self, cx: &mut Context<Self>) {
        let Some(model) = self.inspector_model() else {
            return;
        };
        let cell = CellField::from_index(self.edit.inspector.cell);
        match model.row(self.edit.inspector.row) {
            Some(RowRef::Column(column)) => {
                let name = column.name.clone();
                if column.dropped {
                    self.revert_column(&name, cx);
                    return;
                }
                match cell {
                    CellField::Name | CellField::Type | CellField::Default => {
                        self.begin_cell_edit(&name, cell, cx);
                    }
                    CellField::Null => self.toggle_column_nullable(&name, cx),
                    CellField::Key => self.toggle_column_key(&name, cx),
                    CellField::TableName => {}
                }
            }
            Some(RowRef::Constraint(row)) => {
                let (class, name) = (row.class, row.name.clone());
                if row.dropped() {
                    self.revert_constraint(class, &name, cx);
                } else if class != ConstraintClass::PrimaryKey {
                    let is_new = model.is_new_table || row.marker.is_some();
                    if self.constraint_gate(class, true, true, is_new, cx).is_ok() {
                        self.open_constraint_form(class, Some(&name), cx);
                    }
                }
            }
            None => {}
        }
    }

    fn toggle_cursor_cell(&mut self, cx: &mut Context<Self>) {
        let Some(RowTarget::Column(name)) = self.cursor_target() else {
            return;
        };
        match CellField::from_index(self.edit.inspector.cell) {
            CellField::Null => self.toggle_column_nullable(&name, cx),
            CellField::Key => self.toggle_column_key(&name, cx),
            _ => {}
        }
    }

    pub(in crate::schema_viz) fn request_drop(
        &mut self,
        target: RowTarget,
        cx: &mut Context<Self>,
    ) {
        self.edit.inspector.confirm_drop = Some(target);
        self.edit.inspector.refusal = None;
        self.edit.inspector.focused = true;
        cx.notify();
    }

    pub(in crate::schema_viz) fn confirm_drop_row(&mut self, cx: &mut Context<Self>) {
        let Some(target) = self.edit.inspector.confirm_drop.take() else {
            return;
        };
        match target {
            RowTarget::Column(name) => {
                self.drop_column(&name, cx);
            }
            RowTarget::Constraint(class, name) => {
                self.drop_constraint(class, &name, cx);
            }
        }
        self.edit.inspector.pending_focus = true;
        cx.notify();
    }

    pub(in crate::schema_viz) fn cancel_drop_row(&mut self, cx: &mut Context<Self>) {
        if self.edit.inspector.confirm_drop.take().is_some() {
            cx.notify();
        }
    }

    pub(in crate::schema_viz) fn open_chooser(&mut self, cx: &mut Context<Self>) {
        if self.inspector_model().is_none() || self.add_constraint_gate(cx).is_err() {
            return;
        }
        self.edit.inspector.focused = true;
        self.edit.inspector.chooser = Some(0);
        self.edit.inspector.pending_focus = true;
        cx.notify();
    }

    pub(in crate::schema_viz) fn choose_constraint(
        &mut self,
        class: ConstraintClass,
        cx: &mut Context<Self>,
    ) {
        self.edit.inspector.chooser = None;
        self.open_constraint_form(class, None, cx);
    }

    /// The commands of the inspector, ahead of the canvas'. `None` leaves the
    /// command to the diagram.
    pub(in crate::schema_viz) fn dispatch_inspector_command(
        &mut self,
        command: Command,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<bool> {
        self.inspector_context()?;

        if self.edit.inspector.editing.is_some() {
            match command {
                Command::Cancel => self.cancel_cell_edit(cx),
                Command::Execute => {
                    self.commit_cell_edit(cx);
                }
                _ => {}
            }
            return Some(true);
        }

        if self.edit.inspector.form.is_some() {
            self.dispatch_form_command(command, cx);
            return Some(true);
        }

        if self.edit.inspector.confirm_drop.is_some() {
            match command {
                Command::Execute => self.confirm_drop_row(cx),
                Command::Cancel => self.cancel_drop_row(cx),
                _ => {}
            }
            return Some(true);
        }

        if let Some(chosen) = self.edit.inspector.chooser {
            let length = CHOOSER_KINDS.len();
            match command {
                Command::SelectNext => {
                    self.edit.inspector.chooser = Some((chosen + 1) % length);
                    cx.notify();
                }
                Command::SelectPrev => {
                    self.edit.inspector.chooser = Some((chosen + length - 1) % length);
                    cx.notify();
                }
                Command::Execute => {
                    if let Some(class) = CHOOSER_KINDS.get(chosen).copied() {
                        self.choose_constraint(class, cx);
                    }
                }
                Command::Cancel => {
                    self.edit.inspector.chooser = None;
                    cx.notify();
                }
                _ => {}
            }
            return Some(true);
        }

        match command {
            Command::SelectNext => self.step_row(1, cx),
            Command::SelectPrev => self.step_row(-1, cx),
            Command::ColumnRight => self.step_cell(1, cx),
            Command::ColumnLeft => self.step_cell(-1, cx),
            Command::Execute => self.activate_cursor(cx),
            Command::ExpandCollapse => self.toggle_cursor_cell(cx),
            Command::Delete => {
                if let Some(target) = self.cursor_target() {
                    self.request_drop(target, cx);
                }
            }
            Command::SchemaRevertRow => match self.cursor_target() {
                Some(RowTarget::Column(name)) => self.revert_column(&name, cx),
                Some(RowTarget::Constraint(class, name)) => {
                    self.revert_constraint(class, &name, cx)
                }
                None => {}
            },
            Command::SchemaAddColumn => self.add_column(cx),
            Command::SchemaRenameTable => self.begin_table_name_edit(cx),
            Command::SchemaAddConstraint => self.open_chooser(cx),
            Command::Undo => self.undo_edit(cx),
            Command::Cancel | Command::FocusLeft => self.leave_inspector(window, cx),
            _ => return None,
        }
        Some(true)
    }

    /// Enter inside a text field of the inspector: stages a cell, or moves
    /// on to the next field of the form.
    pub(in crate::schema_viz) fn press_enter_in_text(&mut self, cx: &mut Context<Self>) {
        if self.edit.inspector.editing.is_some() {
            self.commit_cell_edit(cx);
        } else if self.edit.inspector.form.is_some() {
            self.dispatch_form_command(Command::Execute, cx);
        }
    }

    /// A text field of the inspector lost the keyboard: an open cell is
    /// staged (or keeps the designer's reason if it is refused).
    pub(in crate::schema_viz) fn blur_text(&mut self, cx: &mut Context<Self>) {
        if self.edit.inspector.editing.is_some() {
            self.commit_cell_edit(cx);
        }
    }

    /// Whether the primary key of the selected table can be changed.
    pub(in crate::schema_viz) fn key_gate(&self, cx: &gpui::App) -> Result<(), String> {
        let is_new = self
            .selected_table_ref()
            .is_some_and(|table| self.is_new_table(&table));
        self.constraint_gate(ConstraintClass::PrimaryKey, true, true, is_new, cx)
    }
}
