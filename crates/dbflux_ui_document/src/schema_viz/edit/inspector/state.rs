//! The cursor and the open edits of the inspector. The document owns them, so
//! the keyboard and the pointer drive the same state and the inspector entity
//! only draws it.

use dbflux_core::TableRef;
use gpui::{Entity, Subscription};

use super::form::ConstraintForm;
use super::model::ConstraintClass;
use super::view::EditInspector;

/// The cells of a column row, in Tab order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::schema_viz) enum CellField {
    Name,
    Type,
    Null,
    Default,
    Key,
    /// The name of a table created in this changeset, edited in the header.
    /// Not a cell of a column row, so it is not in the Tab order.
    TableName,
}

impl CellField {
    pub(in crate::schema_viz) const ALL: [CellField; 5] = [
        CellField::Name,
        CellField::Type,
        CellField::Null,
        CellField::Default,
        CellField::Key,
    ];

    pub(in crate::schema_viz) fn index(self) -> usize {
        Self::ALL
            .iter()
            .position(|field| *field == self)
            .unwrap_or(0)
    }

    pub(in crate::schema_viz) fn from_index(index: usize) -> Self {
        Self::ALL.get(index).copied().unwrap_or(CellField::Key)
    }

    pub(in crate::schema_viz) fn slug(self) -> &'static str {
        match self {
            Self::Name => "name",
            Self::Type => "type",
            Self::Null => "null",
            Self::Default => "default",
            Self::Key => "key",
            Self::TableName => "table-name",
        }
    }
}

/// A row, by what it is called, so it keeps its identity while the rows move.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::schema_viz) enum RowTarget {
    Column(String),
    Constraint(ConstraintClass, String),
}

/// A text cell being edited. The text lives here, not in the input, so a
/// commit never depends on what a widget holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::schema_viz) struct CellEdit {
    pub(in crate::schema_viz) column: String,
    pub(in crate::schema_viz) field: CellField,
    pub(in crate::schema_viz) text: String,
    /// The designer's refusal of the last attempt to stage the text.
    pub(in crate::schema_viz) error: Option<String>,
}

#[derive(Default)]
pub(in crate::schema_viz) struct InspectorState {
    /// The keyboard is in the inspector.
    pub(in crate::schema_viz) focused: bool,
    /// The inspector takes the keyboard focus at its next render.
    pub(in crate::schema_viz) pending_focus: bool,
    /// The table the cursor belongs to.
    pub(in crate::schema_viz) table: Option<TableRef>,
    pub(in crate::schema_viz) row: usize,
    pub(in crate::schema_viz) cell: usize,
    pub(in crate::schema_viz) editing: Option<CellEdit>,
    pub(in crate::schema_viz) confirm_drop: Option<RowTarget>,
    /// Why the last drop was refused, under the row it was asked of. Any
    /// other action on the inspector clears it.
    pub(in crate::schema_viz) refusal: Option<(RowTarget, String)>,
    /// The add-constraint chooser is open on this entry.
    pub(in crate::schema_viz) chooser: Option<usize>,
    pub(in crate::schema_viz) form: Option<ConstraintForm>,
    /// Bumped whenever the text widgets must take their text from here.
    pub(in crate::schema_viz) text_serial: u64,
    pub(in crate::schema_viz) content: Option<Entity<EditInspector>>,
    pub(in crate::schema_viz) subscription: Option<Subscription>,
}
