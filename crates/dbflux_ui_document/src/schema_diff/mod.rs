//! Schema diff and DDL apply subsystem.
//!
//! `apply` executes the DDL statements generated for a reviewed schema diff.
//! The document, pane, and view live here as the subsystem grows.

pub mod apply;
pub mod apply_session;
pub mod changeset;
mod constraint_statements;
pub mod diff_source;
mod keyboard;
mod live_source;
pub mod pane;
pub mod view;

pub use diff_source::{DiffMode, RiskBadge, SourcePicker};
pub use view::SchemaDiffDocument;
