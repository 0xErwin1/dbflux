use std::collections::BTreeMap;

use dbflux_core::{
    ColumnRenameError, ColumnRenames, ConstraintKind, MetadataCompleteness, PrimaryKeySpec,
    SchemaRenames, TableChange, TableCreationMetadata, TableInfo, TableRef,
    diff_schema_with_renames,
};

use super::apply::apply_operation;
use super::error::{DesignError, DesignIssue};
use super::expression::rewrite_identifiers;
use super::markers::PendingMarkers;
use super::operation::DesignOperation;
use super::state::{DesignState, DesignTable};
use super::validate::foreign_key_issues;

/// The desired schema of one editing session: the `before` snapshot, the edits
/// applied to it, and everything derived from them.
///
/// Edits go through [`apply`](Self::apply), which validates and applies an
/// operation atomically and remembers the previous state for
/// [`undo`](Self::undo). The differences are never computed here: they come
/// from `dbflux_core::diff_schema_with_renames` over the desired tables and the
/// derived rename map.
#[derive(Debug, Clone)]
pub struct SchemaDesigner {
    before: Vec<TableInfo>,
    initial: DesignState,
    state: DesignState,
    undo_stack: Vec<DesignState>,
}

impl SchemaDesigner {
    /// Every table of `before` needs its columns, foreign keys and constraints
    /// loaded: a lazily unloaded list would read as "nothing there" and make
    /// the diff report constraints as added or removed.
    pub fn new(before: Vec<TableInfo>) -> Result<Self, DesignError> {
        let initial = DesignState::from_snapshot(&before)?;
        Ok(Self {
            before,
            state: initial.clone(),
            initial,
            undo_stack: Vec::new(),
        })
    }

    pub fn before(&self) -> &[TableInfo] {
        &self.before
    }

    /// Applies one edit. A refused edit leaves the state untouched.
    pub fn apply(&mut self, operation: DesignOperation) -> Result<(), DesignError> {
        let mut next = self.state.clone();
        apply_operation(&mut next, operation)?;
        self.undo_stack
            .push(std::mem::replace(&mut self.state, next));
        Ok(())
    }

    pub fn can_undo(&self) -> bool {
        !self.undo_stack.is_empty()
    }

    /// Reverts the last applied edit; `false` when there is none.
    pub fn undo(&mut self) -> bool {
        match self.undo_stack.pop() {
            Some(previous) => {
                self.state = previous;
                true
            }
            None => false,
        }
    }

    /// Re-anchors the session on the database as it is now, keeping the
    /// desired state, after a partly applied changeset changed it.
    ///
    /// A table the database now has stops being new, a column it now has under
    /// its desired name stops being a rename, and a table nobody asked to drop
    /// but that appeared meanwhile joins the session unchanged; what remains
    /// different is what is still pending. The undo history is dropped, since
    /// it refers to the old anchor, and Discard returns to the fresh snapshot.
    ///
    /// `fresh` needs every table with its details loaded, like
    /// [`new`](Self::new); a refused snapshot leaves the session untouched.
    /// A table that came from the database and is still desired but missing
    /// from `fresh` is refused with [`DesignError::TableVanished`]: recreating
    /// it would resurrect something that was dropped elsewhere.
    pub fn rebase(&mut self, fresh: Vec<TableInfo>) -> Result<(), DesignError> {
        let initial = DesignState::from_snapshot(&fresh)?;
        let known_before = |info: &TableInfo| {
            self.before
                .iter()
                .any(|table| table.schema == info.schema && table.name == info.name)
        };

        let mut next = self.state.clone();
        for table in &mut next.tables {
            let wanted = table.table_ref();
            let live = fresh
                .iter()
                .find(|info| info.schema == wanted.schema && info.name == wanted.name);
            let Some(live) = live else {
                if let Some(origin) = &table.origin {
                    return Err(DesignError::TableVanished {
                        table: origin.clone(),
                    });
                }
                continue;
            };
            if table.origin.is_none() {
                table.template = live.clone();
                table.identity = None;
            }
            table.origin = Some(wanted);
            table.indexes = live.indexes.clone();

            let live_columns = live.columns.as_deref().unwrap_or_default();
            let has_live = |name: &str| live_columns.iter().any(|column| column.name == name);
            for column in &mut table.columns {
                column.original = if has_live(&column.info.name) {
                    Some(column.info.name.clone())
                } else {
                    column.original.take().filter(|original| has_live(original))
                };
            }
        }

        for info in &fresh {
            let present = next.tables.iter().any(|table| {
                table.template.schema == info.schema && table.template.name == info.name
            });
            if !present && !known_before(info) {
                next.tables.push(DesignTable::from_snapshot(info)?);
            }
        }

        self.before = fresh;
        self.initial = initial;
        self.state = next;
        self.undo_stack.clear();
        Ok(())
    }

    /// Resets the desired state to the `before` snapshot.
    pub fn discard(&mut self) {
        self.state = self.initial.clone();
        self.undo_stack.clear();
    }

    /// Cheap: whether any edit was applied, even one that cancelled another.
    /// Use [`pending_count`](Self::pending_count) for what the diff reports.
    pub fn is_dirty(&self) -> bool {
        !self.undo_stack.is_empty()
    }

    /// Foreign keys of the desired state that no longer hold, for example
    /// after a column type changed on one side.
    pub fn issues(&self) -> Vec<DesignIssue> {
        foreign_key_issues(&self.state)
    }

    /// The desired tables, in `before` order followed by the added tables.
    /// Primary key columns appear in key order among the positions the key
    /// columns occupy, so the diff sees a reordered key.
    pub fn desired_tables(&self) -> Vec<TableInfo> {
        self.state.tables.iter().map(desired_table).collect()
    }

    /// Column renames keyed by the original table, collapsed to original ->
    /// current name. Added columns and tables carry none.
    pub fn renames(&self) -> SchemaRenames {
        let mut renames = SchemaRenames::new();
        for table in &self.state.tables {
            let Some(origin) = &table.origin else {
                continue;
            };
            let column_renames = column_renames(table);
            if !column_renames.is_empty() {
                renames.insert(origin.clone(), column_renames);
            }
        }
        renames
    }

    /// Creation metadata of every table added in this changeset: complete, no
    /// blockers, identity only when declared, key columns in declared order.
    pub fn creation_metadata(&self) -> Vec<TableCreationMetadata> {
        self.state
            .tables
            .iter()
            .filter(|table| table.origin.is_none())
            .map(|table| TableCreationMetadata {
                schema: table.template.schema.clone(),
                table: table.template.name.clone(),
                completeness: MetadataCompleteness::Complete,
                identity: table.identity.clone(),
                primary_key: (!table.primary_key.is_empty()).then(|| PrimaryKeySpec {
                    columns: table.primary_key.clone(),
                }),
                blockers: Vec::new(),
            })
            .collect()
    }

    pub fn changes(&self) -> Result<Vec<TableChange>, ColumnRenameError> {
        diff_schema_with_renames(
            &self.diff_baseline(),
            &self.desired_tables(),
            &self.renames(),
        )
    }

    /// Number of changes the diff reports: one per added or dropped table and
    /// one per change of a modified table.
    pub fn pending_count(&self) -> usize {
        self.changes().map_or(0, |changes| {
            changes
                .iter()
                .map(|change| match change {
                    TableChange::TableModified { changes, .. } => changes.len(),
                    _ => 1,
                })
                .sum()
        })
    }

    pub fn markers(&self) -> PendingMarkers {
        PendingMarkers::from_changes(&self.changes().unwrap_or_default())
    }

    pub fn is_new_table(&self, table: &TableRef) -> bool {
        self.state
            .table_index(table)
            .ok()
            .and_then(|index| self.state.tables.get(index))
            .is_some_and(|candidate| candidate.origin.is_none())
    }

    /// The `before` snapshot as the diff must see it. The engine rewrites a
    /// check expression when its column is renamed, so a renamed column is not
    /// a check change: the baseline carries the expressions as they read after
    /// the rename. An edit of the expression itself still differs from it.
    fn diff_baseline(&self) -> Vec<TableInfo> {
        let mut baseline = self.before.clone();
        for table in &self.state.tables {
            let Some(origin) = &table.origin else {
                continue;
            };
            let renames: BTreeMap<String, String> = column_renames(table)
                .iter()
                .map(|(from, to)| (from.to_string(), to.to_string()))
                .collect();
            if renames.is_empty() {
                continue;
            }
            let original = baseline
                .iter_mut()
                .find(|info| info.schema == origin.schema && info.name == origin.name);
            let checks = original.and_then(|info| info.constraints.as_mut());
            for constraint in checks.into_iter().flatten() {
                if constraint.kind == ConstraintKind::Check
                    && let Some(expression) = &constraint.check_clause
                {
                    constraint.check_clause = Some(rewrite_identifiers(expression, &renames));
                }
            }
        }
        baseline
    }
}

fn column_renames(table: &DesignTable) -> ColumnRenames {
    let mut renames = ColumnRenames::new();
    for column in &table.columns {
        if let Some(original) = &column.original
            && *original != column.info.name
        {
            renames.insert(original.clone(), column.info.name.clone());
        }
    }
    renames
}

fn desired_table(table: &DesignTable) -> TableInfo {
    let mut info = table.template.clone();
    let mut columns: Vec<_> = table
        .columns
        .iter()
        .map(|column| {
            let mut column_info = column.info.clone();
            column_info.is_primary_key = table.primary_key.contains(&column_info.name);
            column_info
        })
        .collect();

    let key_columns: Vec<_> = table
        .primary_key
        .iter()
        .filter_map(|name| columns.iter().find(|column| &column.name == name).cloned())
        .collect();
    let mut key_columns = key_columns.into_iter();
    for slot in columns.iter_mut().filter(|column| column.is_primary_key) {
        if let Some(next) = key_columns.next() {
            *slot = next;
        }
    }

    info.columns = Some(columns);
    info.foreign_keys = Some(table.foreign_keys.clone());
    info.constraints = Some(table.constraints.clone());
    info.indexes = table.indexes.clone();
    info
}
