use dbflux_core::{SchemaChange, TableChange, TableRef};

/// What is pending on a table or a column, for the canvas and inspector.
/// Whether the driver can apply it is decided later by the driver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingMarker {
    New,
    Renamed,
    Changed,
    Dropped,
}

/// Markers derived from the changes of the schema diff, never from a second
/// comparison.
#[derive(Debug, Clone, Default)]
pub struct PendingMarkers {
    tables: Vec<(TableRef, PendingMarker)>,
    columns: Vec<(TableRef, String, PendingMarker)>,
}

impl PendingMarkers {
    pub(super) fn from_changes(changes: &[TableChange]) -> Self {
        let mut markers = Self::default();
        for change in changes {
            match change {
                TableChange::TableAdded(info) => markers.tables.push((
                    TableRef {
                        schema: info.schema.clone(),
                        name: info.name.clone(),
                    },
                    PendingMarker::New,
                )),
                TableChange::TableRemoved(table) => {
                    markers.tables.push((table.clone(), PendingMarker::Dropped));
                }
                TableChange::TableModified { table, changes } => {
                    markers.tables.push((table.clone(), PendingMarker::Changed));
                    for risked in changes {
                        markers.record_column(table, &risked.change);
                    }
                }
            }
        }
        markers
    }

    fn record_column(&mut self, table: &TableRef, change: &SchemaChange) {
        let (column, marker) = match change {
            SchemaChange::ColumnAdded(column) => (&column.name, PendingMarker::New),
            SchemaChange::ColumnRemoved(column) => (&column.name, PendingMarker::Dropped),
            SchemaChange::ColumnRenamed { to, .. } => (to, PendingMarker::Renamed),
            SchemaChange::ColumnTypeChanged { after, .. } => (&after.name, PendingMarker::Changed),
            SchemaChange::NullabilityChanged { column, .. }
            | SchemaChange::DefaultChanged { column, .. } => (column, PendingMarker::Changed),
            _ => return,
        };
        self.columns.push((table.clone(), column.clone(), marker));
    }

    pub fn table(&self, table: &TableRef) -> Option<PendingMarker> {
        self.tables
            .iter()
            .find(|(candidate, _)| candidate == table)
            .map(|(_, marker)| *marker)
    }

    /// Markers of a column: a renamed column lists `Renamed` and, when it also
    /// changed, `Changed`. A column of a new table is `New`; a dropped column
    /// is listed under its original name.
    pub fn column(&self, table: &TableRef, column: &str) -> Vec<PendingMarker> {
        if self.table(table) == Some(PendingMarker::New) {
            return vec![PendingMarker::New];
        }
        let mut found: Vec<PendingMarker> = self
            .columns
            .iter()
            .filter(|(candidate, name, _)| candidate == table && name == column)
            .map(|(_, _, marker)| *marker)
            .collect();
        found.dedup();
        found
    }

    pub fn dropped_columns(&self, table: &TableRef) -> Vec<&str> {
        self.columns
            .iter()
            .filter(|(candidate, _, marker)| {
                candidate == table && *marker == PendingMarker::Dropped
            })
            .map(|(_, name, _)| name.as_str())
            .collect()
    }
}
