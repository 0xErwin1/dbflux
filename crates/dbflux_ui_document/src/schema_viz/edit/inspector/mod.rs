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

use gpui::{AnyView, Pixels, px};

/// The width artboard 03 gives the edit inspector, so the columns grid reads
/// without the name column being squeezed.
pub(in crate::schema_viz) const EDIT_INSPECTOR_WIDTH: Pixels = px(460.0);

/// The width the rail needs while `content` is the edit inspector; `None` for
/// any other content, whose rail keeps the width the user chose.
pub(in crate::schema_viz) fn min_width(content: &AnyView) -> Option<Pixels> {
    (content.entity_type() == std::any::TypeId::of::<EditInspector>())
        .then_some(EDIT_INSPECTOR_WIDTH)
}

#[cfg(test)]
mod tests;
