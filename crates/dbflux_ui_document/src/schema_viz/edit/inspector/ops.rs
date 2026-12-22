//! The edits of the inspector, as designer operations. Each one checks the
//! connection's capabilities for what it changes on an existing table, then
//! hands the operation to the designer, which validates it; the inspector
//! never edits a table itself.

use dbflux_core::TableRef;
use dbflux_schema_viz::designer::{DesignOperation, NewColumn, PendingMarker};

use super::gating::ColumnControl;
use super::model::{ColumnRow, ConstraintClass, TableModel};
use super::state::{CellEdit, CellField, RowTarget};
use crate::schema_viz::SchemaVizDocument;

impl SchemaVizDocument {
    /// The rows of the selected table, as the designer has them.
    pub(in crate::schema_viz) fn inspector_model(&self) -> Option<TableModel> {
        if !self.inspector_target_is_selected() {
            return None;
        }
        let designer = self.edit.designer.as_ref()?;
        let table = self.selected_table_ref()?;
        let mut model = TableModel::build(designer, &self.edit.summary, &table)?;
        if let Some((target, message)) = &self.edit.inspector.refusal {
            model.show_refusal(target, message);
        }
        Some(model)
    }

    /// Whether the cursor and open edits of the inspector belong to the table
    /// that is selected now. They stop doing so when the selection moves to
    /// another table without going through the inspector.
    pub(in crate::schema_viz) fn inspector_target_is_selected(&self) -> bool {
        self.edit
            .inspector
            .table
            .as_ref()
            .is_none_or(|table| Some(table) == self.selected_table_ref().as_ref())
    }

    /// Forgets the cursor and open edits of a table that is no longer the
    /// selected one, so no key can stage them on another table.
    pub(in crate::schema_viz) fn sync_inspector_target(&mut self, cx: &mut gpui::Context<Self>) {
        if !self.inspector_target_is_selected() {
            self.reset_inspector();
            cx.notify();
        }
    }

    /// Applies one operation of the inspector and redraws the canvas from the
    /// designer. The designer's refusal comes back as text, for the place the
    /// edit was made to show.
    pub(in crate::schema_viz) fn apply_inspector_op(
        &mut self,
        operation: DesignOperation,
        select: Option<TableRef>,
        cx: &mut gpui::Context<Self>,
    ) -> Result<(), String> {
        if self.review.is_applying() {
            return Err(dbflux_i18n::t!("document.schema_viz.edit.review.locked"));
        }
        self.edit.inspector.refusal = None;
        let select = select.or_else(|| self.selected_table_ref());
        let show_schema = self.shows_schema_prefix();
        let designer = self.edit.designer.as_mut().ok_or_else(String::new)?;
        designer.apply(operation).map_err(|error| {
            if show_schema {
                error.to_string()
            } else {
                error.without_schema().to_string()
            }
        })?;
        self.refresh_edit_view(select.as_ref(), cx);
        self.clamp_inspector_cursor();
        cx.notify();
        Ok(())
    }

    fn inspector_op(&mut self, operation: DesignOperation, cx: &mut gpui::Context<Self>) -> bool {
        match self.apply_inspector_op(operation, None, cx) {
            Ok(()) => true,
            Err(message) => {
                self.toast(message, true, cx);
                false
            }
        }
    }

    /// Runs the drop of `target` and, when the designer or the connection
    /// refuses it, says why under that row instead of in a toast: the toast
    /// covers the edit bar, and the row is where the user is looking.
    fn drop_row_op(
        &mut self,
        target: RowTarget,
        operation: DesignOperation,
        cx: &mut gpui::Context<Self>,
    ) -> bool {
        match self.apply_inspector_op(operation, None, cx) {
            Ok(()) => true,
            Err(message) => {
                self.refuse_row(target, &message, cx);
                false
            }
        }
    }

    fn refuse_row(&mut self, target: RowTarget, reason: &str, cx: &mut gpui::Context<Self>) {
        self.edit.inspector.refusal = Some((
            target,
            crate::schema_viz::edit::review::text::sentence(reason),
        ));
        cx.notify();
    }

    pub(in crate::schema_viz) fn clamp_inspector_cursor(&mut self) {
        let rows = self.inspector_model().map_or(0, |model| model.row_count());
        let inspector = &mut self.edit.inspector;
        inspector.row = inspector.row.min(rows.saturating_sub(1));
    }

    fn selected_column(&self, name: &str) -> Option<(TableRef, ColumnRow)> {
        let model = self.inspector_model()?;
        let column = model.column(name)?.clone();
        Some((model.table, column))
    }

    /// Checks the control and returns the table and column to edit.
    fn column_for(
        &mut self,
        name: &str,
        control: ColumnControl,
        cx: &mut gpui::Context<Self>,
    ) -> Option<(TableRef, ColumnRow)> {
        let (table, column) = self.selected_column(name)?;
        if column.dropped {
            return None;
        }
        if let Err(reason) = self.column_gate(&column, control, cx) {
            self.toast(reason, true, cx);
            return None;
        }
        Some((table, column))
    }

    pub(in crate::schema_viz) fn inspector_rename_column(
        &mut self,
        from: &str,
        to: &str,
        cx: &mut gpui::Context<Self>,
    ) -> Result<(), String> {
        let Some((table, _)) = self.selected_column(from) else {
            return Ok(());
        };
        self.apply_inspector_op(
            DesignOperation::RenameColumn {
                table,
                from: from.to_string(),
                to: to.trim().to_string(),
            },
            None,
            cx,
        )
    }

    pub(in crate::schema_viz) fn inspector_change_type(
        &mut self,
        column: &str,
        type_name: &str,
        cx: &mut gpui::Context<Self>,
    ) -> Result<(), String> {
        let Some((table, _)) = self.selected_column(column) else {
            return Ok(());
        };
        self.apply_inspector_op(
            DesignOperation::ChangeColumnType {
                table,
                column: column.to_string(),
                type_name: type_name.trim().to_string(),
            },
            None,
            cx,
        )
    }

    /// An empty text clears the default.
    pub(in crate::schema_viz) fn inspector_set_default(
        &mut self,
        column: &str,
        text: &str,
        cx: &mut gpui::Context<Self>,
    ) -> Result<(), String> {
        let Some((table, _)) = self.selected_column(column) else {
            return Ok(());
        };
        let trimmed = text.trim();
        self.apply_inspector_op(
            DesignOperation::SetColumnDefault {
                table,
                column: column.to_string(),
                default_value: (!trimmed.is_empty()).then(|| trimmed.to_string()),
            },
            None,
            cx,
        )
    }

    pub(in crate::schema_viz) fn toggle_column_nullable(
        &mut self,
        column: &str,
        cx: &mut gpui::Context<Self>,
    ) {
        let Some((table, row)) = self.column_for(column, ColumnControl::Alter, cx) else {
            return;
        };
        self.inspector_op(
            DesignOperation::SetColumnNullable {
                table,
                column: column.to_string(),
                nullable: !row.nullable,
            },
            cx,
        );
    }

    /// Adds the column to the primary key, after the ones already in it, or
    /// takes it out.
    pub(in crate::schema_viz) fn toggle_column_key(
        &mut self,
        column: &str,
        cx: &mut gpui::Context<Self>,
    ) {
        let Some(model) = self.inspector_model() else {
            return;
        };
        let Some(row) = model.column(column).filter(|row| !row.dropped) else {
            return;
        };
        if let Err(reason) = self.constraint_gate(
            ConstraintClass::PrimaryKey,
            true,
            true,
            model.is_new_table,
            cx,
        ) {
            self.toast(reason, true, cx);
            return;
        }

        let mut keyed: Vec<(usize, String)> = model
            .columns
            .iter()
            .filter_map(|candidate| {
                candidate
                    .key_position
                    .map(|position| (position, candidate.name.clone()))
            })
            .collect();
        keyed.sort_by_key(|(position, _)| *position);
        let mut columns: Vec<String> = keyed.into_iter().map(|(_, name)| name).collect();
        if row.key_position.is_some() {
            columns.retain(|name| name != column);
        } else {
            columns.push(column.to_string());
        }
        self.inspector_op(
            DesignOperation::SetPrimaryKey {
                table: model.table,
                columns,
            },
            cx,
        );
    }

    pub(in crate::schema_viz) fn drop_column(
        &mut self,
        column: &str,
        cx: &mut gpui::Context<Self>,
    ) -> bool {
        let Some((table, row)) = self.selected_column(column) else {
            return false;
        };
        if row.dropped {
            return false;
        }
        let target = RowTarget::Column(column.to_string());
        if let Err(reason) = self.column_gate(&row, ColumnControl::Drop, cx) {
            self.refuse_row(target, &reason, cx);
            return false;
        }
        self.drop_row_op(
            target,
            DesignOperation::DropColumn {
                table,
                column: column.to_string(),
            },
            cx,
        )
    }

    /// Puts a column back as it was before the changes: a column added here
    /// is removed, a dropped one comes back, any other gets its name, type,
    /// nullability and default back.
    pub(in crate::schema_viz) fn revert_column(
        &mut self,
        column: &str,
        cx: &mut gpui::Context<Self>,
    ) {
        let Some((table, row)) = self.selected_column(column) else {
            return;
        };
        let original = self.edit.designer.as_ref().and_then(|designer| {
            designer
                .before()
                .iter()
                .find(|candidate| candidate.schema == table.schema && candidate.name == table.name)
                .and_then(|info| info.columns.as_ref())
                .and_then(|columns| {
                    let name = row.renamed_from.as_deref().unwrap_or(&row.name);
                    columns
                        .iter()
                        .find(|candidate| candidate.name == name)
                        .cloned()
                })
        });

        if row.is_new {
            self.drop_column(column, cx);
            return;
        }
        let Some(original) = original else {
            return;
        };

        let mut operations = Vec::new();
        if row.dropped {
            operations.push(DesignOperation::AddColumn {
                table: table.clone(),
                column: NewColumn {
                    name: original.name.clone(),
                    type_name: original.type_name.clone(),
                    nullable: original.nullable,
                    default_value: original.default_value.clone(),
                },
            });
        } else {
            if row.name != original.name {
                operations.push(DesignOperation::RenameColumn {
                    table: table.clone(),
                    from: row.name.clone(),
                    to: original.name.clone(),
                });
            }
            if row.type_name != original.type_name {
                operations.push(DesignOperation::ChangeColumnType {
                    table: table.clone(),
                    column: original.name.clone(),
                    type_name: original.type_name.clone(),
                });
            }
            if row.nullable != original.nullable {
                operations.push(DesignOperation::SetColumnNullable {
                    table: table.clone(),
                    column: original.name.clone(),
                    nullable: original.nullable,
                });
            }
            if row.default != original.default_value {
                operations.push(DesignOperation::SetColumnDefault {
                    table,
                    column: original.name.clone(),
                    default_value: original.default_value.clone(),
                });
            }
        }
        for operation in operations {
            if !self.inspector_op(operation, cx) {
                return;
            }
        }
    }

    pub(in crate::schema_viz) fn drop_constraint(
        &mut self,
        class: ConstraintClass,
        name: &str,
        cx: &mut gpui::Context<Self>,
    ) -> bool {
        let Some(model) = self.inspector_model() else {
            return false;
        };
        let is_new = model.is_new_table
            || model
                .constraint(class, name)
                .is_some_and(|row| row.marker == Some(PendingMarker::New));
        if let Err(reason) = self.constraint_gate(class, false, true, is_new, cx) {
            self.refuse_row(RowTarget::Constraint(class, name.to_string()), &reason, cx);
            return false;
        }
        let table = model.table;
        let operation = match class {
            ConstraintClass::PrimaryKey => DesignOperation::SetPrimaryKey {
                table,
                columns: Vec::new(),
            },
            ConstraintClass::ForeignKey => DesignOperation::DropForeignKey {
                table,
                name: name.to_string(),
            },
            ConstraintClass::Unique => DesignOperation::DropUnique {
                table,
                name: name.to_string(),
            },
            ConstraintClass::Check => DesignOperation::DropCheck {
                table,
                name: name.to_string(),
            },
        };
        self.drop_row_op(
            RowTarget::Constraint(class, name.to_string()),
            operation,
            cx,
        )
    }

    /// Puts a constraint back as it was before the changes.
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub(in crate::schema_viz) fn revert_constraint(
        &mut self,
        class: ConstraintClass,
        name: &str,
        cx: &mut gpui::Context<Self>,
    ) {
        let Some(model) = self.inspector_model() else {
            return;
        };
        let Some(row) = model.constraint(class, name).cloned() else {
            return;
        };
        let table = model.table.clone();
        let Some(before) = self.edit.designer.as_ref().and_then(|designer| {
            designer
                .before()
                .iter()
                .find(|candidate| candidate.schema == table.schema && candidate.name == table.name)
                .cloned()
        }) else {
            self.drop_constraint(class, name, cx);
            return;
        };

        let original_name = row.before_name.clone().unwrap_or_else(|| row.name.clone());
        let operation = match (class, row.marker) {
            (_, Some(PendingMarker::New)) => {
                self.drop_constraint(class, name, cx);
                return;
            }
            (ConstraintClass::PrimaryKey, _) => DesignOperation::SetPrimaryKey {
                table,
                columns: before
                    .columns
                    .iter()
                    .flatten()
                    .filter(|column| column.is_primary_key)
                    .map(|column| column.name.clone())
                    .collect(),
            },
            (ConstraintClass::ForeignKey, marker) => {
                let Some(key) = before
                    .foreign_keys
                    .iter()
                    .flatten()
                    .find(|key| key.name == original_name)
                    .cloned()
                else {
                    return;
                };
                if marker == Some(PendingMarker::Dropped) {
                    DesignOperation::AddForeignKey {
                        table,
                        foreign_key: key,
                    }
                } else {
                    DesignOperation::ModifyForeignKey {
                        table,
                        name: row.name.clone(),
                        foreign_key: key,
                    }
                }
            }
            (ConstraintClass::Unique | ConstraintClass::Check, marker) => {
                let Some(original) = before
                    .constraints
                    .iter()
                    .flatten()
                    .find(|candidate| candidate.name == original_name)
                    .cloned()
                else {
                    return;
                };
                let dropped = marker == Some(PendingMarker::Dropped);
                match (class, dropped) {
                    (ConstraintClass::Unique, true) => DesignOperation::AddUnique {
                        table,
                        unique: dbflux_schema_viz::designer::UniqueDefinition {
                            name: original.name,
                            columns: original.columns,
                        },
                    },
                    (ConstraintClass::Unique, false) => DesignOperation::ModifyUnique {
                        table,
                        name: row.name.clone(),
                        unique: dbflux_schema_viz::designer::UniqueDefinition {
                            name: original.name,
                            columns: original.columns,
                        },
                    },
                    (_, true) => DesignOperation::AddCheck {
                        table,
                        check: dbflux_schema_viz::designer::CheckDefinition {
                            name: original.name,
                            expression: original.check_clause.unwrap_or_default(),
                        },
                    },
                    (_, false) => DesignOperation::ModifyCheck {
                        table,
                        name: row.name.clone(),
                        check: dbflux_schema_viz::designer::CheckDefinition {
                            name: original.name,
                            expression: original.check_clause.unwrap_or_default(),
                        },
                    },
                }
            }
        };
        self.inspector_op(operation, cx);
    }

    // ── Text cells ────────────────────────────────────────────────────────

    /// Opens the editor of a text cell, committing the one open first.
    pub(in crate::schema_viz) fn begin_cell_edit(
        &mut self,
        column: &str,
        field: CellField,
        cx: &mut gpui::Context<Self>,
    ) {
        if self.edit.inspector.editing.is_some() && !self.commit_cell_edit(cx) {
            return;
        }
        let control = match field {
            CellField::Name => ColumnControl::Rename,
            CellField::Type | CellField::Default => ColumnControl::Alter,
            CellField::Null | CellField::Key | CellField::TableName => return,
        };
        let Some((_, row)) = self.column_for(column, control, cx) else {
            return;
        };
        let text = match field {
            CellField::Name => row.name.clone(),
            CellField::Type => row.type_name.clone(),
            _ => row.default.clone().unwrap_or_default(),
        };

        let rows = self.inspector_model();
        if let Some(index) = rows.as_ref().and_then(|model| {
            model
                .columns
                .iter()
                .position(|candidate| candidate.name == column)
        }) {
            self.edit.inspector.row = index;
        }
        self.edit.inspector.cell = field.index();
        self.edit.inspector.focused = true;
        self.edit.inspector.pending_focus = true;
        self.edit.inspector.text_serial += 1;
        self.edit.inspector.editing = Some(CellEdit {
            column: column.to_string(),
            field,
            text,
            error: None,
        });
        cx.notify();
    }

    /// Opens the name of the selected table for editing in the inspector
    /// header. Only a table created in this changeset has a name to change:
    /// the diff has no table rename.
    pub(in crate::schema_viz) fn begin_table_name_edit(&mut self, cx: &mut gpui::Context<Self>) {
        if self.edit.inspector.editing.is_some() && !self.commit_cell_edit(cx) {
            return;
        }
        let Some(table) = self.selected_table_ref() else {
            return;
        };
        if !self.is_new_table(&table) {
            let reason = dbflux_schema_viz::designer::DesignError::ExistingTableRename {
                table: table.clone(),
            }
            .to_string();
            self.toast(reason, true, cx);
            return;
        }
        if let Some(node) = self.selected_node {
            self.open_schema_inspector(node, cx);
        }
        self.edit.inspector.focused = true;
        self.edit.inspector.pending_focus = true;
        self.edit.inspector.text_serial += 1;
        self.edit.inspector.editing = Some(CellEdit {
            column: table.name.clone(),
            field: CellField::TableName,
            text: table.name,
            error: None,
        });
        cx.notify();
    }

    /// Stages the new name of the selected new table; the inspector follows
    /// the table to its new identity.
    fn rename_selected_table(
        &mut self,
        to: &str,
        cx: &mut gpui::Context<Self>,
    ) -> Result<(), String> {
        let table = self.selected_table_ref().ok_or_else(String::new)?;
        let renamed = TableRef {
            schema: table.schema.clone(),
            name: to.trim().to_string(),
        };
        let previous = self.edit.inspector.table.replace(renamed.clone());
        let result = self.apply_inspector_op(
            DesignOperation::RenameNewTable {
                table,
                to: to.to_string(),
            },
            Some(renamed),
            cx,
        );
        if result.is_err() {
            self.edit.inspector.table = previous;
        } else {
            self.remount_inspector(cx);
        }
        result
    }

    pub(in crate::schema_viz) fn set_cell_text(&mut self, text: &str) {
        if let Some(edit) = self.edit.inspector.editing.as_mut() {
            // The widget reports the text it was just given back; that is not
            // a new edit, and it must not wipe the designer's refusal.
            if edit.text != text {
                edit.text = text.to_string();
                edit.error = None;
            }
        }
    }

    pub(in crate::schema_viz) fn cancel_cell_edit(&mut self, cx: &mut gpui::Context<Self>) {
        if self.edit.inspector.editing.take().is_some() {
            self.edit.inspector.pending_focus = true;
            self.edit.inspector.text_serial += 1;
            cx.notify();
        }
    }

    /// Stages the text of the open cell. The designer's refusal keeps the
    /// editor open with the reason beside it; returns whether the edit is
    /// over.
    pub(in crate::schema_viz) fn commit_cell_edit(&mut self, cx: &mut gpui::Context<Self>) -> bool {
        self.sync_inspector_target(cx);
        let Some(edit) = self.edit.inspector.editing.clone() else {
            return true;
        };
        if edit.field == CellField::TableName {
            return self.commit_table_name(&edit, cx);
        }
        let current = self.selected_column(&edit.column).map(|(_, row)| row);
        let unchanged = current.as_ref().is_none_or(|row| match edit.field {
            CellField::Name => row.name == edit.text.trim(),
            CellField::Type => row.type_name == edit.text.trim(),
            CellField::Default => row.default.as_deref().unwrap_or("") == edit.text.trim(),
            _ => true,
        });

        let result = if unchanged {
            Ok(())
        } else {
            match edit.field {
                CellField::Name => self.inspector_rename_column(&edit.column, &edit.text, cx),
                CellField::Type => self.inspector_change_type(&edit.column, &edit.text, cx),
                CellField::Default => self.inspector_set_default(&edit.column, &edit.text, cx),
                _ => Ok(()),
            }
        };

        match result {
            Ok(()) => {
                self.edit.inspector.editing = None;
                self.edit.inspector.text_serial += 1;
                self.edit.inspector.pending_focus = true;
                let added = current.as_ref().is_some_and(|row| row.is_new);
                if edit.field == CellField::Name && added {
                    let name = if unchanged {
                        edit.column.clone()
                    } else {
                        edit.text.trim().to_string()
                    };
                    self.begin_cell_edit(&name, CellField::Type, cx);
                }
                cx.notify();
                true
            }
            Err(message) => {
                if let Some(open) = self.edit.inspector.editing.as_mut() {
                    open.error = Some(message);
                }
                cx.notify();
                false
            }
        }
    }

    fn commit_table_name(&mut self, edit: &CellEdit, cx: &mut gpui::Context<Self>) -> bool {
        let result = if edit.text.trim() == edit.column {
            Ok(())
        } else {
            self.rename_selected_table(&edit.text, cx)
        };
        match result {
            Ok(()) => {
                self.edit.inspector.editing = None;
                self.edit.inspector.text_serial += 1;
                self.edit.inspector.pending_focus = true;
                cx.notify();
                true
            }
            Err(message) => {
                if let Some(open) = self.edit.inspector.editing.as_mut() {
                    open.error = Some(message);
                }
                cx.notify();
                false
            }
        }
    }

    /// Where the cursor is, as the row it points at.
    pub(in crate::schema_viz) fn cursor_target(&self) -> Option<RowTarget> {
        let model = self.inspector_model()?;
        match model.row(self.edit.inspector.row)? {
            super::model::RowRef::Column(column) => Some(RowTarget::Column(column.name.clone())),
            super::model::RowRef::Constraint(row) => {
                Some(RowTarget::Constraint(row.class, row.name.clone()))
            }
        }
    }
}
