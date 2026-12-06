//! The inspector island of the schema designer: the columns and constraints of
//! the selected table, edited through designer operations. The document owns
//! the state (cursor, open edits, constraint form) so the keyboard and the
//! pointer drive the same thing; [`EditInspector`] draws it in the workspace
//! rail.

mod form;
mod gating;
mod keyboard;
mod model;
mod ops;
mod state;
mod view;

pub(in crate::schema_viz) use self::form::{ConstraintForm, FormField};
pub(in crate::schema_viz) use self::gating::ColumnControl;
pub(in crate::schema_viz) use self::model::{ConstraintClass, TableModel};
pub(in crate::schema_viz) use self::state::{CellField, InspectorState, RowTarget};
pub(in crate::schema_viz) use self::view::EditInspector;

#[cfg(test)]
mod tests;
