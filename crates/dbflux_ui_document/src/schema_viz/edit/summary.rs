//! What the canvas draws for a designer session: the tables with the columns
//! and keys a change drops still shown, and the pending markers the schema
//! diff reports for them.

use dbflux_core::{SchemaChange, TableChange, TableInfo, TableRef};
use dbflux_schema_viz::designer::{DesignError, PendingMarker, PendingMarkers, SchemaDesigner};

use super::inspector::ConstraintClass;
use super::review::text::sentence;

/// A problem of the desired state, worded for the user and placed: the table
/// and the key or column it is about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::schema_viz) struct IssueNote {
    pub(in crate::schema_viz) table: TableRef,
    /// The foreign key that no longer holds.
    pub(in crate::schema_viz) constraint: String,
    /// The column of the table the reason is about, when it names one.
    pub(in crate::schema_viz) column: Option<String>,
    /// Why, as a sentence.
    pub(in crate::schema_viz) reason: String,
    /// Where, as the tooltip of the error chip names it.
    pub(in crate::schema_viz) place: String,
}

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

/// What is pending on a constraint of a table, for the inspector.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::schema_viz) struct ConstraintMark {
    pub(in crate::schema_viz) marker: PendingMarker,
    /// Name of the constraint before the change, for a modified one.
    pub(in crate::schema_viz) before_name: Option<String>,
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
    issues: Vec<IssueNote>,
    /// Why the renames cannot be turned into changes, when they cannot.
    changes_error: Option<String>,
    /// `(table, new name, old name)` of every renamed column.
    renamed: Vec<(TableRef, String, String)>,
    /// Changed columns and keys per modified table.
    changes_per_table: Vec<(TableRef, usize)>,
    edges: Vec<(TableRef, String, EdgeMark)>,
    constraint_marks: Vec<(TableRef, ConstraintClass, String, ConstraintMark)>,
}

impl EditSummary {
    /// `show_schema` is whether the diagram names the schema of its tables;
    /// the reasons are worded the way it does.
    pub(in crate::schema_viz) fn compute(designer: &SchemaDesigner, show_schema: bool) -> Self {
        let mut summary = Self {
            markers: designer.markers(),
            ..Self::default()
        };

        match designer.changes() {
            Ok(changes) => summary.read_changes(&changes),
            Err(error) => {
                summary.errors += 1;
                summary.changes_error = Some(sentence(&error.to_string()));
            }
        }

        for issue in designer.issues() {
            summary.errors += 1;
            let column = match &issue.error {
                DesignError::ForeignKeyTypeMismatch { column, .. } => Some(column.clone()),
                _ => None,
            };
            let table_label = match (&issue.table.schema, show_schema) {
                (Some(schema), true) => format!("{schema}.{}", issue.table.name),
                _ => issue.table.name.clone(),
            };
            let reason = if show_schema {
                issue.error.to_string()
            } else {
                issue.error.without_schema().to_string()
            };
            if !summary.invalid_tables.contains(&issue.table) {
                summary.invalid_tables.push(issue.table.clone());
            }
            summary.issues.push(IssueNote {
                place: format!("{table_label} \u{b7} {}", issue.constraint),
                table: issue.table,
                constraint: issue.constraint,
                column,
                reason: sentence(&reason),
            });
        }
        summary
    }

    /// The reason a foreign key of `table` no longer holds.
    pub(in crate::schema_viz) fn constraint_issue(
        &self,
        table: &TableRef,
        name: &str,
    ) -> Option<&str> {
        self.issues
            .iter()
            .find(|issue| &issue.table == table && issue.constraint == name)
            .map(|issue| issue.reason.as_str())
    }

    /// The reason a column of `table` is part of a problem.
    pub(in crate::schema_viz) fn column_issue(&self, table: &TableRef, name: &str) -> Option<&str> {
        self.issues
            .iter()
            .find(|issue| &issue.table == table && issue.column.as_deref() == Some(name))
            .map(|issue| issue.reason.as_str())
    }

    /// The table with a problem the error chip moves to after `current`: the
    /// next one in the order the problems were found, wrapping around, or the
    /// first one when `current` has none.
    pub(in crate::schema_viz) fn next_invalid_table(
        &self,
        current: Option<&TableRef>,
    ) -> Option<TableRef> {
        let after = current
            .and_then(|table| {
                self.invalid_tables
                    .iter()
                    .position(|invalid| invalid == table)
            })
            .map_or(0, |position| position + 1);
        self.invalid_tables
            .get(after % self.invalid_tables.len().max(1))
            .cloned()
    }

    /// Every problem, one per line, as the error chip's tooltip lists them.
    pub(in crate::schema_viz) fn error_lines(&self) -> Vec<String> {
        self.changes_error
            .iter()
            .cloned()
            .chain(
                self.issues
                    .iter()
                    .map(|issue| format!("{}: {}", issue.place, issue.reason)),
            )
            .collect()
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
                self.read_constraint_change(table, &risked.change);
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

    fn read_constraint_change(&mut self, table: &TableRef, change: &SchemaChange) {
        let mut note = |class: ConstraintClass,
                        name: &str,
                        marker: PendingMarker,
                        before_name: Option<&str>| {
            self.constraint_marks.push((
                table.clone(),
                class,
                name.to_string(),
                ConstraintMark {
                    marker,
                    before_name: before_name.map(str::to_string),
                },
            ));
        };
        match change {
            SchemaChange::PrimaryKeyChanged { before, after, .. } => {
                let marker = match (before.is_empty(), after.is_empty()) {
                    (true, _) => PendingMarker::New,
                    (_, true) => PendingMarker::Dropped,
                    _ => PendingMarker::Changed,
                };
                note(ConstraintClass::PrimaryKey, "", marker, None);
            }
            SchemaChange::ForeignKeyAdded(key) => {
                note(
                    ConstraintClass::ForeignKey,
                    &key.name,
                    PendingMarker::New,
                    None,
                );
            }
            SchemaChange::ForeignKeyRemoved(key) => {
                note(
                    ConstraintClass::ForeignKey,
                    &key.name,
                    PendingMarker::Dropped,
                    None,
                );
            }
            SchemaChange::ForeignKeyModified { before, after } => note(
                ConstraintClass::ForeignKey,
                &after.name,
                PendingMarker::Changed,
                Some(&before.name),
            ),
            SchemaChange::UniqueAdded(unique) => {
                note(
                    ConstraintClass::Unique,
                    &unique.name,
                    PendingMarker::New,
                    None,
                );
            }
            SchemaChange::UniqueRemoved(unique) => {
                note(
                    ConstraintClass::Unique,
                    &unique.name,
                    PendingMarker::Dropped,
                    None,
                );
            }
            SchemaChange::UniqueModified { before, after } => note(
                ConstraintClass::Unique,
                &after.name,
                PendingMarker::Changed,
                Some(&before.name),
            ),
            SchemaChange::CheckAdded(check) => {
                note(
                    ConstraintClass::Check,
                    &check.name,
                    PendingMarker::New,
                    None,
                );
            }
            SchemaChange::CheckRemoved(check) => {
                note(
                    ConstraintClass::Check,
                    &check.name,
                    PendingMarker::Dropped,
                    None,
                );
            }
            SchemaChange::CheckModified { before, after } => note(
                ConstraintClass::Check,
                &after.name,
                PendingMarker::Changed,
                Some(&before.name),
            ),
            _ => {}
        }
    }

    /// The mark of a constraint of `table`. Every constraint of a new table
    /// is new.
    pub(in crate::schema_viz) fn constraint_mark(
        &self,
        table: &TableRef,
        class: ConstraintClass,
        name: &str,
    ) -> Option<ConstraintMark> {
        if self.markers.table(table) == Some(PendingMarker::New) {
            return Some(ConstraintMark {
                marker: PendingMarker::New,
                before_name: None,
            });
        }
        self.constraint_marks
            .iter()
            .find(|(candidate, kind, key, _)| candidate == table && *kind == class && key == name)
            .map(|(_, _, _, mark)| mark.clone())
    }

    /// The constraints of `table` the changes drop, which the desired state
    /// no longer lists.
    pub(in crate::schema_viz) fn dropped_constraints(
        &self,
        table: &TableRef,
    ) -> Vec<(ConstraintClass, String)> {
        self.constraint_marks
            .iter()
            .filter(|(candidate, _, _, mark)| {
                candidate == table && mark.marker == PendingMarker::Dropped
            })
            .map(|(_, class, name, _)| (*class, name.clone()))
            .collect()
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
