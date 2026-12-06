//! What the canvas draws for a designer session: the tables with the columns
//! and keys a change drops still shown, and the pending markers the schema
//! diff reports for them.

use dbflux_core::{SchemaChange, TableChange, TableInfo, TableRef};
use dbflux_schema_viz::designer::{PendingMarker, PendingMarkers, SchemaDesigner};

/// What is pending on a foreign key edge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::schema_viz) enum EdgeMark {
    New,
    /// Same relationship with another `ON DELETE` action; carries the old one.
    Changed {
        was: Option<String>,
    },
    Dropped,
}

/// The numbers and markers of one designer state, computed once per edit so
/// that rendering never runs the diff.
#[derive(Default)]
pub(in crate::schema_viz) struct EditSummary {
    pub(in crate::schema_viz) markers: PendingMarkers,
    pub(in crate::schema_viz) pending: usize,
    pub(in crate::schema_viz) tables_touched: usize,
    pub(in crate::schema_viz) errors: usize,
    invalid_tables: Vec<TableRef>,
    /// `(table, new name, old name)` of every renamed column.
    renamed: Vec<(TableRef, String, String)>,
    /// Changed columns and keys per modified table.
    changes_per_table: Vec<(TableRef, usize)>,
    edges: Vec<(TableRef, String, EdgeMark)>,
}

impl EditSummary {
    pub(in crate::schema_viz) fn compute(designer: &SchemaDesigner) -> Self {
        let mut summary = Self {
            markers: designer.markers(),
            ..Self::default()
        };

        match designer.changes() {
            Ok(changes) => summary.read_changes(&changes),
            Err(_) => summary.errors += 1,
        }

        for issue in designer.issues() {
            summary.errors += 1;
            if !summary.invalid_tables.contains(&issue.table) {
                summary.invalid_tables.push(issue.table);
            }
        }
        summary
    }

    fn read_changes(&mut self, changes: &[TableChange]) {
        self.tables_touched = changes.len();
        for change in changes {
            let TableChange::TableModified { table, changes } = change else {
                self.pending += 1;
                continue;
            };
            self.pending += changes.len();
            self.changes_per_table.push((table.clone(), changes.len()));
            for risked in changes {
                match &risked.change {
                    SchemaChange::ColumnRenamed { from, to } => {
                        self.renamed.push((table.clone(), to.clone(), from.clone()));
                    }
                    SchemaChange::ForeignKeyAdded(key) => {
                        self.edges
                            .push((table.clone(), key.name.clone(), EdgeMark::New));
                    }
                    SchemaChange::ForeignKeyRemoved(key) => {
                        self.edges
                            .push((table.clone(), key.name.clone(), EdgeMark::Dropped));
                    }
                    SchemaChange::ForeignKeyModified { before, after } => self.edges.push((
                        table.clone(),
                        after.name.clone(),
                        EdgeMark::Changed {
                            was: before.on_delete.clone(),
                        },
                    )),
                    _ => {}
                }
            }
        }
    }

    pub(in crate::schema_viz) fn table_marker(&self, table: &TableRef) -> Option<PendingMarker> {
        self.markers.table(table)
    }

    pub(in crate::schema_viz) fn changes_in(&self, table: &TableRef) -> usize {
        self.changes_per_table
            .iter()
            .find(|(candidate, _)| candidate == table)
            .map_or(0, |(_, count)| *count)
    }

    pub(in crate::schema_viz) fn renamed_from(
        &self,
        table: &TableRef,
        column: &str,
    ) -> Option<&str> {
        self.renamed
            .iter()
            .find(|(candidate, to, _)| candidate == table && to == column)
            .map(|(_, _, from)| from.as_str())
    }

    pub(in crate::schema_viz) fn is_invalid(&self, table: &TableRef) -> bool {
        self.invalid_tables.contains(table)
    }

    /// The mark of a foreign key edge. Every key of a new table is new.
    pub(in crate::schema_viz) fn edge_mark(
        &self,
        table: &TableRef,
        name: &str,
    ) -> Option<EdgeMark> {
        if self.markers.table(table) == Some(PendingMarker::New) {
            return Some(EdgeMark::New);
        }
        self.edges
            .iter()
            .find(|(candidate, key, _)| candidate == table && key == name)
            .map(|(_, _, mark)| mark.clone())
    }
}

/// The designer's desired tables, plus the columns and foreign keys the
/// changes drop, so the canvas can show them struck through until applied.
pub(in crate::schema_viz) fn display_tables(designer: &SchemaDesigner) -> Vec<TableInfo> {
    let markers = designer.markers();
    let mut tables = designer.desired_tables();

    for table in &mut tables {
        let reference = TableRef {
            schema: table.schema.clone(),
            name: table.name.clone(),
        };
        let Some(before) = designer
            .before()
            .iter()
            .find(|candidate| candidate.schema == table.schema && candidate.name == table.name)
        else {
            continue;
        };

        if let (Some(columns), Some(before_columns)) = (&mut table.columns, &before.columns) {
            for name in markers.dropped_columns(&reference) {
                if let Some(column) = before_columns.iter().find(|column| column.name == name) {
                    columns.push(column.clone());
                }
            }
        }
        if let (Some(keys), Some(before_keys)) = (&mut table.foreign_keys, &before.foreign_keys) {
            for key in before_keys {
                if !keys.iter().any(|current| current.name == key.name) {
                    keys.push(key.clone());
                }
            }
        }
    }
    tables
}
