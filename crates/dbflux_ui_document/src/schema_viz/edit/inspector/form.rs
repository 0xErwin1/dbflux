//! The constraint form of the inspector: a foreign key (columns, referenced
//! table and columns, actions), a unique constraint or a check. It stages one
//! designer operation; what the designer would refuse is shown before it is
//! staged, by trying the operation on a copy.

use dbflux_app::keymap::Command;
use dbflux_core::{ForeignKeyInfo, TableRef};
use dbflux_schema_viz::designer::{
    CheckDefinition, DesignOperation, REFERENTIAL_ACTIONS, UniqueDefinition,
};

use super::super::foreign_key::{FkVerdict, refusal_message};
use super::super::unique_name;
use super::model::ConstraintClass;
use crate::schema_viz::SchemaVizDocument;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::schema_viz) enum FormField {
    Name,
    Columns,
    RefTable,
    RefColumns,
    OnDelete,
    OnUpdate,
    Expression,
}

impl FormField {
    pub(in crate::schema_viz) fn is_text(self) -> bool {
        matches!(self, Self::Name | Self::Expression)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::schema_viz) struct ConstraintForm {
    pub(in crate::schema_viz) class: ConstraintClass,
    /// The constraint being edited; `None` when adding one.
    pub(in crate::schema_viz) existing: Option<String>,
    pub(in crate::schema_viz) name: String,
    /// The name still follows the columns; typing in the field ends that.
    pub(in crate::schema_viz) name_touched: bool,
    /// Local columns, in the order they were picked.
    pub(in crate::schema_viz) columns: Vec<String>,
    pub(in crate::schema_viz) ref_table: Option<TableRef>,
    pub(in crate::schema_viz) ref_columns: Vec<String>,
    pub(in crate::schema_viz) on_delete: Option<String>,
    pub(in crate::schema_viz) on_update: Option<String>,
    pub(in crate::schema_viz) expression: String,
    pub(in crate::schema_viz) focus: FormField,
    /// Cursor over the chips of the focused columns field.
    pub(in crate::schema_viz) chip: usize,
    pub(in crate::schema_viz) verdict: Option<FkVerdict>,
    /// Bumped when the text widgets must take their text from the form.
    pub(in crate::schema_viz) focus_serial: u64,
}

impl ConstraintForm {
    pub(in crate::schema_viz) fn fields(class: ConstraintClass) -> &'static [FormField] {
        match class {
            ConstraintClass::ForeignKey => &[
                FormField::Name,
                FormField::Columns,
                FormField::RefTable,
                FormField::RefColumns,
                FormField::OnDelete,
                FormField::OnUpdate,
            ],
            ConstraintClass::Unique => &[FormField::Name, FormField::Columns],
            ConstraintClass::Check | ConstraintClass::PrimaryKey => {
                &[FormField::Name, FormField::Expression]
            }
        }
    }

    /// Where the form opens: the name follows the columns, so it starts on
    /// what the constraint covers.
    pub(in crate::schema_viz) fn first_field(class: ConstraintClass) -> FormField {
        match class {
            ConstraintClass::ForeignKey | ConstraintClass::Unique => FormField::Columns,
            ConstraintClass::Check | ConstraintClass::PrimaryKey => FormField::Expression,
        }
    }

    pub(in crate::schema_viz) fn accepted(&self) -> bool {
        self.verdict.as_ref().is_none_or(|verdict| verdict.accepted)
    }

    /// The constraint as SQL reads it, for the line under the fields.
    pub(in crate::schema_viz) fn preview(&self) -> String {
        match self.class {
            ConstraintClass::ForeignKey => {
                let table = self
                    .ref_table
                    .as_ref()
                    .map(|table| match &table.schema {
                        Some(schema) => format!("{schema}.{}", table.name),
                        None => table.name.clone(),
                    })
                    .unwrap_or_default();
                format!(
                    "FOREIGN KEY ({}) REFERENCES {table} ({}) ON DELETE {} ON UPDATE {}",
                    self.columns.join(", "),
                    self.ref_columns.join(", "),
                    self.on_delete.as_deref().unwrap_or("NO ACTION"),
                    self.on_update.as_deref().unwrap_or("NO ACTION"),
                )
            }
            ConstraintClass::Unique => format!("UNIQUE ({})", self.columns.join(", ")),
            ConstraintClass::Check | ConstraintClass::PrimaryKey => {
                format!("CHECK ({})", self.expression)
            }
        }
    }
}

/// Index of an action in the picker; an unset action reads as NO ACTION.
pub(in crate::schema_viz) fn action_index(action: Option<&str>) -> usize {
    let action = action.unwrap_or("NO ACTION");
    REFERENTIAL_ACTIONS
        .iter()
        .position(|candidate| candidate.eq_ignore_ascii_case(action))
        .unwrap_or(0)
}

fn set_action(slot: &mut Option<String>, index: usize) {
    let Some(chosen) = REFERENTIAL_ACTIONS.get(index) else {
        return;
    };
    if *chosen == "NO ACTION" && slot.is_none() {
        return;
    }
    *slot = Some((*chosen).to_string());
}

impl SchemaVizDocument {
    /// The tables a key can reference: every table of the desired schema.
    pub(in crate::schema_viz) fn form_tables(&self) -> Vec<TableRef> {
        self.edit
            .designer
            .as_ref()
            .map(|designer| {
                designer
                    .desired_tables()
                    .into_iter()
                    .map(|table| TableRef {
                        schema: table.schema,
                        name: table.name,
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Columns of a desired table, as `(name, type, is key)`.
    pub(in crate::schema_viz) fn form_table_columns(
        &self,
        table: &TableRef,
    ) -> Vec<(String, String, bool)> {
        self.edit
            .designer
            .as_ref()
            .and_then(|designer| {
                designer.desired_tables().into_iter().find(|candidate| {
                    candidate.schema == table.schema && candidate.name == table.name
                })
            })
            .and_then(|table| table.columns)
            .map(|columns| {
                columns
                    .into_iter()
                    .map(|column| (column.name, column.type_name, column.is_primary_key))
                    .collect()
            })
            .unwrap_or_default()
    }

    fn primary_key_of(&self, table: &TableRef) -> Vec<String> {
        self.form_table_columns(table)
            .into_iter()
            .filter(|(_, _, key)| *key)
            .map(|(name, _, _)| name)
            .collect()
    }

    fn constraint_names(&self, table: &TableRef) -> Vec<String> {
        self.edit
            .designer
            .as_ref()
            .and_then(|designer| {
                designer.desired_tables().into_iter().find(|candidate| {
                    candidate.schema == table.schema && candidate.name == table.name
                })
            })
            .map(|table| {
                let keys = table.foreign_keys.into_iter().flatten().map(|key| key.name);
                let others = table.constraints.into_iter().flatten().map(|c| c.name);
                keys.chain(others).collect()
            })
            .unwrap_or_default()
    }

    fn suggested_constraint_name(&self, class: ConstraintClass, columns: &[String]) -> String {
        let Some(table) = self.selected_table_ref() else {
            return String::new();
        };
        let suffix = match class {
            ConstraintClass::ForeignKey => "fkey",
            ConstraintClass::Unique => "key",
            ConstraintClass::Check | ConstraintClass::PrimaryKey => "check",
        };
        let base = if columns.is_empty() || class == ConstraintClass::Check {
            format!("{}_{suffix}", table.name)
        } else {
            format!("{}_{}_{suffix}", table.name, columns.join("_"))
        };
        unique_name(&base, &self.constraint_names(&table))
    }

    /// Opens the form to add a constraint, or to edit `existing`.
    pub(in crate::schema_viz) fn open_constraint_form(
        &mut self,
        class: ConstraintClass,
        existing: Option<&str>,
        cx: &mut gpui::Context<Self>,
    ) {
        if class == ConstraintClass::PrimaryKey {
            return;
        }
        let Some(model) = self.inspector_model() else {
            return;
        };
        let is_new = model.is_new_table
            || existing.is_some_and(|name| {
                model.constraint(class, name).is_some_and(|row| {
                    row.marker == Some(dbflux_schema_viz::designer::PendingMarker::New)
                })
            });
        if let Err(reason) = self.constraint_gate(class, true, existing.is_some(), is_new, cx) {
            self.toast(reason, true, cx);
            return;
        }

        let mut form = ConstraintForm {
            class,
            existing: existing.map(str::to_string),
            name: String::new(),
            name_touched: existing.is_some(),
            columns: Vec::new(),
            ref_table: None,
            ref_columns: Vec::new(),
            on_delete: None,
            on_update: None,
            expression: String::new(),
            focus: ConstraintForm::first_field(class),
            chip: 0,
            verdict: None,
            focus_serial: 0,
        };
        match existing {
            Some(name) => self.load_existing(&mut form, name),
            None => {
                form.name = self.suggested_constraint_name(class, &[]);
                if class == ConstraintClass::ForeignKey {
                    form.ref_table = self.form_tables().into_iter().next();
                    form.ref_columns = form
                        .ref_table
                        .as_ref()
                        .map(|table| self.primary_key_of(table))
                        .unwrap_or_default();
                }
            }
        }

        self.edit.inspector.focused = true;
        self.edit.inspector.chooser = None;
        self.edit.inspector.confirm_drop = None;
        self.edit.inspector.text_serial += 1;
        self.edit.inspector.form = Some(form);
        self.edit.inspector.pending_focus = true;
        self.refresh_form_verdict();
        cx.notify();
    }

    fn load_existing(&self, form: &mut ConstraintForm, name: &str) {
        let (Some(designer), Some(table)) = (&self.edit.designer, self.selected_table_ref()) else {
            return;
        };
        let Some(info) = designer
            .desired_tables()
            .into_iter()
            .find(|candidate| candidate.schema == table.schema && candidate.name == table.name)
        else {
            return;
        };
        form.name = name.to_string();
        match form.class {
            ConstraintClass::ForeignKey => {
                if let Some(key) = info
                    .foreign_keys
                    .iter()
                    .flatten()
                    .find(|key| key.name == name)
                {
                    form.columns = key.columns.clone();
                    form.ref_table = Some(TableRef {
                        schema: key
                            .referenced_schema
                            .clone()
                            .or_else(|| table.schema.clone()),
                        name: key.referenced_table.clone(),
                    });
                    form.ref_columns = key.referenced_columns.clone();
                    form.on_delete = key.on_delete.clone();
                    form.on_update = key.on_update.clone();
                }
            }
            ConstraintClass::Unique | ConstraintClass::Check => {
                if let Some(constraint) = info
                    .constraints
                    .iter()
                    .flatten()
                    .find(|constraint| constraint.name == name)
                {
                    form.columns = constraint.columns.clone();
                    form.expression = constraint.check_clause.clone().unwrap_or_default();
                }
            }
            ConstraintClass::PrimaryKey => {}
        }
    }

    /// The operation the form would stage.
    fn form_operation(&self) -> Option<(TableRef, DesignOperation)> {
        if !self.inspector_target_is_selected() {
            return None;
        }
        let form = self.edit.inspector.form.as_ref()?;
        let table = self.selected_table_ref()?;
        let operation = match form.class {
            ConstraintClass::ForeignKey => {
                let target = form.ref_table.as_ref();
                let foreign_key = ForeignKeyInfo {
                    name: form.name.clone(),
                    columns: form.columns.clone(),
                    referenced_table: target.map(|t| t.name.clone()).unwrap_or_default(),
                    referenced_schema: target.and_then(|t| t.schema.clone()),
                    referenced_columns: form.ref_columns.clone(),
                    on_delete: form.on_delete.clone(),
                    on_update: form.on_update.clone(),
                };
                match &form.existing {
                    Some(existing) => DesignOperation::ModifyForeignKey {
                        table: table.clone(),
                        name: existing.clone(),
                        foreign_key,
                    },
                    None => DesignOperation::AddForeignKey {
                        table: table.clone(),
                        foreign_key,
                    },
                }
            }
            ConstraintClass::Unique => {
                let unique = UniqueDefinition {
                    name: form.name.clone(),
                    columns: form.columns.clone(),
                };
                match &form.existing {
                    Some(existing) => DesignOperation::ModifyUnique {
                        table: table.clone(),
                        name: existing.clone(),
                        unique,
                    },
                    None => DesignOperation::AddUnique {
                        table: table.clone(),
                        unique,
                    },
                }
            }
            ConstraintClass::Check | ConstraintClass::PrimaryKey => {
                let check = CheckDefinition {
                    name: form.name.clone(),
                    expression: form.expression.clone(),
                };
                match &form.existing {
                    Some(existing) => DesignOperation::ModifyCheck {
                        table: table.clone(),
                        name: existing.clone(),
                        check,
                    },
                    None => DesignOperation::AddCheck {
                        table: table.clone(),
                        check,
                    },
                }
            }
        };
        Some((table, operation))
    }

    /// Asks the designer whether it would take the form as it is.
    pub(in crate::schema_viz) fn refresh_form_verdict(&mut self) {
        let Some((_, operation)) = self.form_operation() else {
            return;
        };
        let Some(designer) = self.edit.designer.as_ref() else {
            return;
        };
        let mut probe = designer.clone();
        let verdict = match probe.apply(operation) {
            Ok(()) => self.form_success_verdict(),
            Err(error) => Some(FkVerdict {
                accepted: false,
                message: refusal_message(&error),
            }),
        };
        if let Some(form) = self.edit.inspector.form.as_mut() {
            form.verdict = verdict;
        }
    }

    fn form_success_verdict(&self) -> Option<FkVerdict> {
        let form = self.edit.inspector.form.as_ref()?;
        if form.class != ConstraintClass::ForeignKey {
            return None;
        }
        let table = self.selected_table_ref()?;
        let local = self.form_table_columns(&table);
        let target = self.form_table_columns(form.ref_table.as_ref()?);
        let from = local
            .iter()
            .find(|(name, _, _)| Some(name) == form.columns.first())?;
        let to = target
            .iter()
            .find(|(name, _, _)| Some(name) == form.ref_columns.first())?;
        Some(FkVerdict {
            accepted: true,
            message: dbflux_i18n::t!(
                if to.2 {
                    "document.schema_viz.edit.fk.ok_primary_key"
                } else {
                    "document.schema_viz.edit.fk.ok_unique"
                },
                from = from.1,
                to = to.1,
                column = to.0
            ),
        })
    }

    fn after_form_change(&mut self, cx: &mut gpui::Context<Self>) {
        let suggested = self.edit.inspector.form.as_ref().and_then(|form| {
            (!form.name_touched).then(|| self.suggested_constraint_name(form.class, &form.columns))
        });
        if let (Some(name), Some(form)) = (suggested, self.edit.inspector.form.as_mut()) {
            form.name = name;
        }
        self.edit.inspector.text_serial += 1;
        self.refresh_form_verdict();
        cx.notify();
    }

    pub(in crate::schema_viz) fn form_toggle_column(
        &mut self,
        name: &str,
        cx: &mut gpui::Context<Self>,
    ) {
        let Some(form) = self.edit.inspector.form.as_mut() else {
            return;
        };
        match form.columns.iter().position(|column| column == name) {
            Some(position) => {
                form.columns.remove(position);
            }
            None => form.columns.push(name.to_string()),
        }
        self.after_form_change(cx);
    }

    pub(in crate::schema_viz) fn form_toggle_ref_column(
        &mut self,
        name: &str,
        cx: &mut gpui::Context<Self>,
    ) {
        let Some(form) = self.edit.inspector.form.as_mut() else {
            return;
        };
        match form.ref_columns.iter().position(|column| column == name) {
            Some(position) => {
                form.ref_columns.remove(position);
            }
            None => form.ref_columns.push(name.to_string()),
        }
        self.after_form_change(cx);
    }

    pub(in crate::schema_viz) fn form_set_ref_table(
        &mut self,
        index: usize,
        cx: &mut gpui::Context<Self>,
    ) {
        let Some(table) = self.form_tables().get(index).cloned() else {
            return;
        };
        let key = self.primary_key_of(&table);
        let Some(form) = self.edit.inspector.form.as_mut() else {
            return;
        };
        if form.ref_table.as_ref() == Some(&table) {
            return;
        }
        form.ref_table = Some(table);
        form.ref_columns = key;
        self.after_form_change(cx);
    }

    pub(in crate::schema_viz) fn form_set_action(
        &mut self,
        on_delete: bool,
        index: usize,
        cx: &mut gpui::Context<Self>,
    ) {
        let Some(form) = self.edit.inspector.form.as_mut() else {
            return;
        };
        set_action(
            if on_delete {
                &mut form.on_delete
            } else {
                &mut form.on_update
            },
            index,
        );
        self.after_form_change(cx);
    }

    /// The text of the focused text field changed.
    pub(in crate::schema_viz) fn form_set_text(
        &mut self,
        text: &str,
        cx: &mut gpui::Context<Self>,
    ) {
        let Some(form) = self.edit.inspector.form.as_mut() else {
            return;
        };
        match form.focus {
            FormField::Name => {
                form.name = text.to_string();
                form.name_touched = true;
            }
            FormField::Expression => form.expression = text.to_string(),
            _ => return,
        }
        self.refresh_form_verdict();
        cx.notify();
    }

    pub(in crate::schema_viz) fn form_focus_field(
        &mut self,
        field: FormField,
        cx: &mut gpui::Context<Self>,
    ) {
        if let Some(form) = self.edit.inspector.form.as_mut() {
            form.focus = field;
            form.chip = 0;
            form.focus_serial += 1;
        }
        self.edit.inspector.pending_focus = true;
        cx.notify();
    }

    fn form_step_field(&mut self, delta: isize, cx: &mut gpui::Context<Self>) {
        let Some(form) = self.edit.inspector.form.as_ref() else {
            return;
        };
        let fields = ConstraintForm::fields(form.class);
        let current = fields
            .iter()
            .position(|field| *field == form.focus)
            .unwrap_or(0);
        let next = (current as isize + delta).rem_euclid(fields.len() as isize) as usize;
        if let Some(field) = fields.get(next).copied() {
            self.form_focus_field(field, cx);
        }
    }

    /// The chips of the focused columns field, in the order they are drawn.
    fn form_chip_names(&self) -> Vec<String> {
        let Some(form) = self.edit.inspector.form.as_ref() else {
            return Vec::new();
        };
        let columns = match form.focus {
            FormField::Columns => self.selected_table_ref(),
            FormField::RefColumns => form.ref_table.clone(),
            _ => None,
        };
        columns
            .map(|table| {
                self.form_table_columns(&table)
                    .into_iter()
                    .map(|(name, _, _)| name)
                    .collect()
            })
            .unwrap_or_default()
    }

    fn form_step_value(&mut self, delta: isize, cx: &mut gpui::Context<Self>) {
        let Some(form) = self.edit.inspector.form.as_ref() else {
            return;
        };
        let step = |current: usize, length: usize| {
            if length == 0 {
                0
            } else {
                (current as isize + delta).rem_euclid(length as isize) as usize
            }
        };
        match form.focus {
            FormField::Columns | FormField::RefColumns => {
                let length = self.form_chip_names().len();
                if let Some(form) = self.edit.inspector.form.as_mut() {
                    form.chip = step(form.chip, length);
                }
                cx.notify();
            }
            FormField::RefTable => {
                let tables = self.form_tables();
                let current = form
                    .ref_table
                    .as_ref()
                    .and_then(|table| tables.iter().position(|candidate| candidate == table))
                    .unwrap_or(0);
                self.form_set_ref_table(step(current, tables.len()), cx);
            }
            FormField::OnDelete => {
                let next = step(
                    action_index(form.on_delete.as_deref()),
                    REFERENTIAL_ACTIONS.len(),
                );
                self.form_set_action(true, next, cx);
            }
            FormField::OnUpdate => {
                let next = step(
                    action_index(form.on_update.as_deref()),
                    REFERENTIAL_ACTIONS.len(),
                );
                self.form_set_action(false, next, cx);
            }
            FormField::Name | FormField::Expression => {}
        }
    }

    fn form_toggle_chip_at_cursor(&mut self, cx: &mut gpui::Context<Self>) {
        let Some(form) = self.edit.inspector.form.as_ref() else {
            return;
        };
        let focus = form.focus;
        let Some(name) = self.form_chip_names().get(form.chip).cloned() else {
            return;
        };
        match focus {
            FormField::Columns => self.form_toggle_column(&name, cx),
            FormField::RefColumns => self.form_toggle_ref_column(&name, cx),
            _ => {}
        }
    }

    pub(in crate::schema_viz) fn cancel_form(&mut self, cx: &mut gpui::Context<Self>) {
        if self.edit.inspector.form.take().is_some() {
            self.edit.inspector.pending_focus = true;
            self.edit.inspector.text_serial += 1;
            cx.notify();
        }
    }

    /// Stages the form. A refused form stays open with the designer's reason.
    pub(in crate::schema_viz) fn stage_form(&mut self, cx: &mut gpui::Context<Self>) {
        self.sync_inspector_target(cx);
        self.refresh_form_verdict();
        let Some(form) = self.edit.inspector.form.as_ref() else {
            return;
        };
        if !form.accepted() {
            cx.notify();
            return;
        }
        let Some((table, operation)) = self.form_operation() else {
            return;
        };
        if self.apply_inspector_op(operation, Some(table), cx).is_ok() {
            self.cancel_form(cx);
        }
    }

    /// Drops the constraint the form is editing.
    pub(in crate::schema_viz) fn drop_form_constraint(&mut self, cx: &mut gpui::Context<Self>) {
        let Some(form) = self.edit.inspector.form.as_ref() else {
            return;
        };
        let (class, Some(name)) = (form.class, form.existing.clone()) else {
            return;
        };
        if self.drop_constraint(class, &name, cx) {
            self.cancel_form(cx);
        }
    }

    /// Answers a command while the form is open.
    pub(in crate::schema_viz) fn dispatch_form_command(
        &mut self,
        command: Command,
        cx: &mut gpui::Context<Self>,
    ) -> bool {
        match command {
            Command::Cancel => self.cancel_form(cx),
            Command::ColumnRight => self.form_step_field(1, cx),
            Command::ColumnLeft => self.form_step_field(-1, cx),
            Command::SelectNext => self.form_step_value(1, cx),
            Command::SelectPrev => self.form_step_value(-1, cx),
            Command::ExpandCollapse => self.form_toggle_chip_at_cursor(cx),
            Command::Execute => {
                if self
                    .edit
                    .inspector
                    .form
                    .as_ref()
                    .is_some_and(|form| form.focus.is_text())
                {
                    self.form_step_field(1, cx);
                } else {
                    self.stage_form(cx);
                }
            }
            Command::Delete => self.drop_form_constraint(cx),
            _ => return false,
        }
        true
    }
}
