//! Desired-schema model of the schema designer.
//!
//! Pure data and rules, no UI: the designer drives [`SchemaDesigner`] with
//! [`DesignOperation`]s and reads back the desired tables, the rename map,
//! creation metadata and the changes of the shared schema diff.

mod apply;
mod error;
mod expression;
mod markers;
mod operation;
mod schema_designer;
mod state;
mod validate;

#[cfg(test)]
mod tests;

pub use error::{DesignError, DesignIssue};
pub use markers::{PendingMarker, PendingMarkers};
pub use operation::{CheckDefinition, DesignOperation, NewColumn, UniqueDefinition};
pub use schema_designer::SchemaDesigner;
pub use validate::REFERENTIAL_ACTIONS;
