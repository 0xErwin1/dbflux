//! What the connection lets the inspector change, from capability bits.
//! A control the connection cannot run stays in place, disabled, with the
//! reason. A table created in this changeset and a column or constraint added
//! in it need none of these bits: `CREATE TABLE` and the add itself carry
//! them.

use dbflux_core::CodeGenCapabilities;

use super::super::EditCaps;
use super::model::{ColumnRow, ConstraintClass};
use crate::schema_viz::SchemaVizDocument;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::schema_viz) enum ColumnControl {
    Rename,
    Alter,
    Drop,
}

impl EditCaps {
    pub(in crate::schema_viz) fn can_rename_existing(self) -> bool {
        self.code_gen.contains(CodeGenCapabilities::RENAME_COLUMN)
    }

    /// Type, nullability and default of a column that already exists. A
    /// connection with a table-alter planner applies them by rebuilding the
    /// table, whatever its statement generator offers.
    pub(in crate::schema_viz) fn can_alter_existing(self) -> bool {
        self.table_alter_planner
            || self
                .code_gen
                .intersects(CodeGenCapabilities::ALTER_COLUMN | CodeGenCapabilities::ALTER_TABLE)
    }

    pub(in crate::schema_viz) fn can_drop_column_existing(self) -> bool {
        self.table_alter_planner || self.code_gen.contains(CodeGenCapabilities::DROP_COLUMN)
    }

    /// Whether constraints of `class` can be added to and dropped from an
    /// existing table, as asked.
    pub(in crate::schema_viz) fn can_change_constraint(
        self,
        class: ConstraintClass,
        adding: bool,
        dropping: bool,
    ) -> bool {
        let (add, drop) = match class {
            ConstraintClass::PrimaryKey => (
                CodeGenCapabilities::ADD_PRIMARY_KEY,
                CodeGenCapabilities::DROP_PRIMARY_KEY,
            ),
            ConstraintClass::ForeignKey => (
                CodeGenCapabilities::ADD_FOREIGN_KEY,
                CodeGenCapabilities::DROP_FOREIGN_KEY,
            ),
            ConstraintClass::Unique => (
                CodeGenCapabilities::ADD_UNIQUE,
                CodeGenCapabilities::DROP_UNIQUE,
            ),
            ConstraintClass::Check => (
                CodeGenCapabilities::ADD_CHECK,
                CodeGenCapabilities::DROP_CHECK,
            ),
        };
        (!adding || self.code_gen.contains(add)) && (!dropping || self.code_gen.contains(drop))
    }
}

impl SchemaVizDocument {
    pub(in crate::schema_viz) fn column_gate(
        &self,
        row: &ColumnRow,
        control: ColumnControl,
        cx: &gpui::App,
    ) -> Result<(), String> {
        let caps = self
            .edit_access(cx)
            .map_err(super::super::EditUnavailable::reason)?;
        if row.is_new {
            return Ok(());
        }
        let refusal = match control {
            ColumnControl::Rename if !caps.can_rename_existing() => {
                dbflux_i18n::t!("document.schema_viz.edit.unavailable.rename_existing")
            }
            ColumnControl::Alter if !caps.can_alter_existing() => {
                dbflux_i18n::t!("document.schema_viz.edit.unavailable.alter_existing")
            }
            ColumnControl::Drop if !caps.can_drop_column_existing() => {
                dbflux_i18n::t!("document.schema_viz.edit.unavailable.drop_column_existing")
            }
            _ => return Ok(()),
        };
        Err(refusal)
    }

    /// Whether the Add constraint control works on the selected table: it
    /// does on a table created in this changeset (the constraints are part of
    /// its `CREATE TABLE`) and on an existing table when the connection can
    /// add at least one of the kinds the chooser lists.
    pub(in crate::schema_viz) fn add_constraint_gate(&self, cx: &gpui::App) -> Result<(), String> {
        let caps = self
            .edit_access(cx)
            .map_err(super::super::EditUnavailable::reason)?;
        let is_new = self
            .selected_table_ref()
            .is_some_and(|table| self.is_new_table(&table));
        if is_new
            || super::keyboard::CHOOSER_KINDS
                .iter()
                .any(|class| caps.can_change_constraint(*class, true, false))
        {
            Ok(())
        } else {
            Err(dbflux_i18n::t!(
                "document.schema_viz.edit.unavailable.constraints_existing"
            ))
        }
    }

    /// What the card under Constraints says when the connection cannot change
    /// the constraints of an existing table (`None` when it can, or on a new
    /// table). The driver is named from its metadata and the column actions
    /// that remain come from the capability bits.
    pub(in crate::schema_viz) fn constraints_locked_text(&self, cx: &gpui::App) -> Option<String> {
        self.add_constraint_gate(cx).err()?;
        let caps = self.edit_access(cx).ok()?;
        let driver = self
            .edit_connection(cx)
            .map(|connection| connection.metadata().display_name.clone())
            .unwrap_or_default();

        let mut remaining: Vec<String> = Vec::new();
        if caps.can_add_column_to_existing() {
            remaining.push(dbflux_i18n::t!(
                "document.schema_viz.edit.inspector.locked.added"
            ));
        }
        if caps.can_rename_existing() {
            remaining.push(dbflux_i18n::t!(
                "document.schema_viz.edit.inspector.locked.renamed"
            ));
        }
        if caps.can_drop_column_existing() {
            remaining.push(dbflux_i18n::t!(
                "document.schema_viz.edit.inspector.locked.dropped"
            ));
        }

        let lock = dbflux_i18n::t!(
            "document.schema_viz.edit.inspector.locked.cannot",
            driver = driver.as_str()
        );
        let Some((last, rest)) = remaining.split_last() else {
            return Some(lock);
        };
        let actions = if rest.is_empty() {
            last.clone()
        } else {
            dbflux_i18n::t!(
                "document.schema_viz.edit.inspector.locked.join",
                list = rest.join(", ").as_str(),
                last = last.as_str()
            )
        };
        let can = dbflux_i18n::t!(
            "document.schema_viz.edit.inspector.locked.can",
            actions = actions.as_str()
        );
        Some(format!("{lock} {can}"))
    }

    /// `is_new` says the constraint itself, or its whole table, is new in this
    /// changeset.
    pub(in crate::schema_viz) fn constraint_gate(
        &self,
        class: ConstraintClass,
        adding: bool,
        dropping: bool,
        is_new: bool,
        cx: &gpui::App,
    ) -> Result<(), String> {
        let caps = self
            .edit_access(cx)
            .map_err(super::super::EditUnavailable::reason)?;
        if is_new || caps.can_change_constraint(class, adding, dropping) {
            Ok(())
        } else {
            Err(dbflux_i18n::t!(
                "document.schema_viz.edit.unavailable.constraints_existing"
            ))
        }
    }
}
