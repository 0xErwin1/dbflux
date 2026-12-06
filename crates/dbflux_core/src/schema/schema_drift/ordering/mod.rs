//! Order of a multi-table changeset, so that a statement never references an
//! object that does not exist yet or that an earlier statement already dropped.
//!
//! The order is computed over the diff, not over SQL: each [`ApplyStep`] names
//! the change it comes from and the caller turns it into statements with the
//! driver's generators. That keeps the order pure, deterministic and the same
//! for every driver.
//!
//! Phases run in this order:
//!
//! 1. foreign key drops, in every table, including keys of unchanged tables that
//!    a later phase would break;
//! 2. primary key, unique and check drops;
//! 3. table drops;
//! 4. column and index work;
//! 5. table creation, in foreign key dependency order;
//! 6. primary key, unique and check adds;
//! 7. foreign key adds, including the keys of new tables and the keys dropped
//!    in phase 1 only to let other work run.
//!
//! No driver's `CREATE TABLE` generator inlines foreign keys, so a cycle between
//! new tables needs no special case: every key of a new table is added in the
//! last phase.

use std::collections::BTreeMap;

use crate::{ForeignKeyInfo, TableChange, TableInfo, TableRef};

use super::{ForeignKeySnapshot, SchemaChange};

/// Where a step runs. Phases run in declaration order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ApplyPhase {
    DropForeignKeys,
    DropConstraints,
    DropTables,
    ColumnWork,
    CreateTables,
    AddConstraints,
    AddForeignKeys,
}

/// Which half of a change a step carries. A change that replaces a constraint
/// has a `Drop` step and an `Add` step in different phases.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepPart {
    Whole,
    Drop,
    Add,
}

/// What a step does. Indexes are positions in the `changes` slice given to
/// [`plan_apply_order`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StepSource {
    /// The `change`-th change of the `TableModified` at `table_change`.
    Change { table_change: usize, change: usize },
    /// The `TableAdded` at `table_change`.
    CreateTable { table_change: usize },
    /// The `TableRemoved` at `table_change`.
    DropTable { table_change: usize },
    /// The `foreign_key`-th foreign key of the `TableAdded` at `table_change`.
    NewTableForeignKey {
        table_change: usize,
        foreign_key: usize,
    },
    /// A foreign key of the owning table that no change names but that other
    /// work would break: dropped before it, and re-added after it when the
    /// plan has an `Add` step for it. It is not a Review row. The snapshot
    /// already carries the post-rename column names.
    DependentForeignKey(Box<ForeignKeySnapshot>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplyStep {
    pub table: TableRef,
    pub phase: ApplyPhase,
    pub part: StepPart,
    pub source: StepSource,
}

/// One Review row: a table-level action or one change. A row is numbered by its
/// first step in apply order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReviewRow {
    pub table_change: usize,
    /// `None` for a whole-table create or drop.
    pub change: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ApplyPlan {
    pub steps: Vec<ApplyStep>,
}

impl ApplyPlan {
    /// The Review rows in apply order, each once. Foreign keys added with a new
    /// table belong to that table's row; dependent foreign keys have no row.
    pub fn review_rows(&self) -> Vec<ReviewRow> {
        let mut rows: Vec<ReviewRow> = Vec::new();
        for step in &self.steps {
            let row = match step.source {
                StepSource::Change {
                    table_change,
                    change,
                } => ReviewRow {
                    table_change,
                    change: Some(change),
                },
                StepSource::CreateTable { table_change }
                | StepSource::DropTable { table_change }
                | StepSource::NewTableForeignKey { table_change, .. } => ReviewRow {
                    table_change,
                    change: None,
                },
                StepSource::DependentForeignKey(_) => continue,
            };
            if !rows.contains(&row) {
                rows.push(row);
            }
        }
        rows
    }
}

/// A changeset that cannot be ordered safely.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyOrderError {
    /// A foreign key of a new table references a table that neither exists nor
    /// is created by the changeset.
    UnknownReferencedTable {
        table: TableRef,
        foreign_key: String,
        referenced: TableRef,
    },
}

impl std::fmt::Display for ApplyOrderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnknownReferencedTable {
                table,
                foreign_key,
                referenced,
            } => write!(
                f,
                "foreign key {foreign_key} of new table {} references {}, which does not exist and is not created by this changeset",
                qualified(table),
                qualified(referenced),
            ),
        }
    }
}

impl std::error::Error for ApplyOrderError {}

fn qualified(table: &TableRef) -> String {
    match &table.schema {
        Some(schema) => format!("{schema}.{}", table.name),
        None => table.name.clone(),
    }
}

type TableKey = (Option<String>, String);

fn key_of(table: &TableRef) -> TableKey {
    (table.schema.clone(), table.name.clone())
}

fn table_ref(info: &TableInfo) -> TableRef {
    TableRef {
        schema: info.schema.clone(),
        name: info.name.clone(),
    }
}

/// The table a foreign key of an owner points at; an unqualified reference
/// resolves in the owner's schema.
fn referenced_key(owner_schema: Option<&str>, fk: &ForeignKeyInfo) -> TableKey {
    (
        fk.referenced_schema
            .as_deref()
            .or(owner_schema)
            .map(str::to_string),
        fk.referenced_table.clone(),
    )
}

/// A step before sorting: `rank` orders steps inside one phase.
struct Draft {
    rank: usize,
    step: ApplyStep,
}

/// The phase, rank and part of every step one schema change produces.
fn change_parts(change: &SchemaChange) -> Vec<(ApplyPhase, usize, StepPart)> {
    use ApplyPhase::*;
    use StepPart::*;

    match change {
        SchemaChange::ColumnAdded(_)
        | SchemaChange::ColumnRemoved(_)
        | SchemaChange::ColumnRenamed { .. }
        | SchemaChange::ColumnTypeChanged { .. }
        | SchemaChange::NullabilityChanged { .. }
        | SchemaChange::DefaultChanged { .. }
        | SchemaChange::IndexAdded(_)
        | SchemaChange::IndexRemoved(_) => vec![(ColumnWork, 0, Whole)],
        SchemaChange::PrimaryKeyChanged { .. } => {
            vec![(DropConstraints, 0, Drop), (AddConstraints, 0, Add)]
        }
        SchemaChange::ForeignKeyAdded(_) => vec![(AddForeignKeys, 0, Add)],
        SchemaChange::ForeignKeyRemoved(_) => vec![(DropForeignKeys, 0, Drop)],
        SchemaChange::ForeignKeyModified { .. } => {
            vec![(DropForeignKeys, 0, Drop), (AddForeignKeys, 0, Add)]
        }
        SchemaChange::UniqueAdded(_) | SchemaChange::CheckAdded(_) => {
            vec![(AddConstraints, 1, Add)]
        }
        SchemaChange::UniqueRemoved(_) | SchemaChange::CheckRemoved(_) => {
            vec![(DropConstraints, 0, Drop)]
        }
        SchemaChange::UniqueModified { .. } | SchemaChange::CheckModified { .. } => {
            vec![(DropConstraints, 0, Drop), (AddConstraints, 1, Add)]
        }
    }
}

/// What the changeset does to each table, as far as foreign keys care.
#[derive(Default)]
struct TableFacts {
    dropped: bool,
    /// Columns other tables' keys can no longer rely on: removed, retyped, or
    /// part of a dropped or replaced key.
    invalidated_columns: Vec<String>,
    removed_columns: Vec<String>,
    renames: BTreeMap<String, String>,
    /// Names of foreign keys the changes already drop (and re-add if modified).
    handled_foreign_keys: Vec<String>,
}

fn collect_facts(changes: &[TableChange]) -> BTreeMap<TableKey, TableFacts> {
    let mut facts: BTreeMap<TableKey, TableFacts> = BTreeMap::new();

    for change in changes {
        match change {
            TableChange::TableRemoved(table) => {
                facts.entry(key_of(table)).or_default().dropped = true;
            }
            TableChange::TableAdded(_) => {}
            TableChange::TableModified { table, changes } => {
                let entry = facts.entry(key_of(table)).or_default();
                for risked in changes {
                    record_change(entry, &risked.change);
                }
            }
        }
    }

    facts
}

fn record_change(entry: &mut TableFacts, change: &SchemaChange) {
    match change {
        SchemaChange::ColumnRemoved(column) => {
            entry.invalidated_columns.push(column.name.clone());
            entry.removed_columns.push(column.name.clone());
        }
        SchemaChange::ColumnTypeChanged { before, .. } => {
            entry.invalidated_columns.push(before.name.clone());
        }
        SchemaChange::ColumnRenamed { from, to } => {
            entry.renames.insert(from.clone(), to.clone());
        }
        SchemaChange::PrimaryKeyChanged { before, .. } => {
            entry.invalidated_columns.extend(before.iter().cloned());
        }
        SchemaChange::UniqueRemoved(unique)
        | SchemaChange::UniqueModified { before: unique, .. } => {
            entry
                .invalidated_columns
                .extend(unique.columns.iter().cloned());
        }
        SchemaChange::ForeignKeyRemoved(fk)
        | SchemaChange::ForeignKeyModified { before: fk, .. } => {
            entry.handled_foreign_keys.push(fk.name.clone());
        }
        _ => {}
    }
}

fn renamed(columns: &[String], renames: &BTreeMap<String, String>) -> Vec<String> {
    columns
        .iter()
        .map(|column| renames.get(column).unwrap_or(column).clone())
        .collect()
}

fn intersects(columns: &[String], invalidated: &[String]) -> bool {
    columns.iter().any(|column| invalidated.contains(column))
}

/// Foreign keys that no change names but that the changeset would break: the
/// referenced table is dropped, a referenced column is removed, retyped or
/// loses its key, or (for an owner that stays) the key's own column goes away or
/// is retyped. Each is dropped in the first phase and, unless its target or a
/// column it needs is gone, added back in the last.
fn dependent_foreign_key_steps(
    before: &[TableInfo],
    facts: &BTreeMap<TableKey, TableFacts>,
) -> Vec<Draft> {
    let no_facts = TableFacts::default();
    let mut drafts = Vec::new();

    for owner in before {
        let owner_ref = table_ref(owner);
        let owner_facts = facts.get(&key_of(&owner_ref)).unwrap_or(&no_facts);

        for fk in owner.foreign_keys.as_deref().unwrap_or(&[]) {
            if owner_facts.handled_foreign_keys.contains(&fk.name) {
                continue;
            }

            let target_facts = facts
                .get(&referenced_key(owner.schema.as_deref(), fk))
                .unwrap_or(&no_facts);

            let target_dropped = target_facts.dropped;
            let target_breaks =
                intersects(&fk.referenced_columns, &target_facts.invalidated_columns);
            let owner_breaks = intersects(&fk.columns, &owner_facts.invalidated_columns);

            // An owner that is dropped takes its keys with it, unless the
            // table it points at is dropped too and could go first.
            let breaks =
                target_dropped || (!owner_facts.dropped && (target_breaks || owner_breaks));
            if !breaks {
                continue;
            }

            let mut snapshot = ForeignKeySnapshot::from(fk);
            snapshot.columns = renamed(&fk.columns, &owner_facts.renames);
            snapshot.referenced_columns = renamed(&fk.referenced_columns, &target_facts.renames);

            let columns_gone = intersects(&fk.referenced_columns, &target_facts.removed_columns)
                || intersects(&fk.columns, &owner_facts.removed_columns);
            let restore = !owner_facts.dropped && !target_dropped && !columns_gone;

            let snapshot = Box::new(snapshot);
            let step = |phase, part| ApplyStep {
                table: owner_ref.clone(),
                phase,
                part,
                source: StepSource::DependentForeignKey(snapshot.clone()),
            };
            drafts.push(Draft {
                rank: 0,
                step: step(ApplyPhase::DropForeignKeys, StepPart::Drop),
            });
            if restore {
                drafts.push(Draft {
                    rank: 0,
                    step: step(ApplyPhase::AddForeignKeys, StepPart::Add),
                });
            }
        }
    }

    drafts
}

/// The creation position of each added table, by index in `changes`: a table
/// comes after the new tables its foreign keys reference; ties and cycles keep
/// diff order.
fn creation_order(changes: &[TableChange]) -> BTreeMap<usize, usize> {
    let added: Vec<(usize, &TableInfo)> = changes
        .iter()
        .enumerate()
        .filter_map(|(index, change)| match change {
            TableChange::TableAdded(info) => Some((index, info)),
            _ => None,
        })
        .collect();

    let dependencies: Vec<Vec<usize>> = added
        .iter()
        .map(|(own_index, info)| {
            info.foreign_keys
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .filter_map(|fk| {
                    let target = referenced_key(info.schema.as_deref(), fk);
                    added.iter().find_map(|(index, candidate)| {
                        (index != own_index && key_of(&table_ref(candidate)) == target)
                            .then_some(*index)
                    })
                })
                .collect()
        })
        .collect();

    let mut placed: Vec<usize> = Vec::new();
    while placed.len() < added.len() {
        let ready = added.iter().enumerate().find(|(position, (index, _))| {
            !placed.contains(index)
                && dependencies
                    .get(*position)
                    .is_some_and(|needed| needed.iter().all(|index| placed.contains(index)))
        });
        let next = ready.or_else(|| {
            added
                .iter()
                .enumerate()
                .find(|(_, (index, _))| !placed.contains(index))
        });
        match next {
            Some((_, (index, _))) => placed.push(*index),
            None => break,
        }
    }

    placed
        .into_iter()
        .enumerate()
        .map(|(position, index)| (index, position))
        .collect()
}

fn ensure_new_table_references_exist(
    before: &[TableInfo],
    changes: &[TableChange],
    facts: &BTreeMap<TableKey, TableFacts>,
) -> Result<(), ApplyOrderError> {
    let created: Vec<TableKey> = changes
        .iter()
        .filter_map(|change| match change {
            TableChange::TableAdded(info) => Some(key_of(&table_ref(info))),
            _ => None,
        })
        .collect();

    for change in changes {
        let TableChange::TableAdded(info) = change else {
            continue;
        };
        for fk in info.foreign_keys.as_deref().unwrap_or(&[]) {
            let target = referenced_key(info.schema.as_deref(), fk);
            let survives = before
                .iter()
                .any(|existing| key_of(&table_ref(existing)) == target)
                && !facts.get(&target).is_some_and(|table| table.dropped);
            if !survives && !created.contains(&target) {
                return Err(ApplyOrderError::UnknownReferencedTable {
                    table: table_ref(info),
                    foreign_key: fk.name.clone(),
                    referenced: TableRef {
                        schema: target.0,
                        name: target.1,
                    },
                });
            }
        }
    }

    Ok(())
}

fn table_level_drafts(
    table_change: usize,
    change: &TableChange,
    creation: &BTreeMap<usize, usize>,
) -> Vec<Draft> {
    match change {
        TableChange::TableRemoved(table) => vec![Draft {
            rank: 0,
            step: ApplyStep {
                table: table.clone(),
                phase: ApplyPhase::DropTables,
                part: StepPart::Whole,
                source: StepSource::DropTable { table_change },
            },
        }],
        TableChange::TableAdded(info) => {
            let table = table_ref(info);
            let count = info.foreign_keys.as_deref().map_or(0, <[_]>::len);
            let mut drafts = vec![Draft {
                rank: creation.get(&table_change).copied().unwrap_or(0),
                step: ApplyStep {
                    table: table.clone(),
                    phase: ApplyPhase::CreateTables,
                    part: StepPart::Whole,
                    source: StepSource::CreateTable { table_change },
                },
            }];
            drafts.extend((0..count).map(|foreign_key| Draft {
                rank: 0,
                step: ApplyStep {
                    table: table.clone(),
                    phase: ApplyPhase::AddForeignKeys,
                    part: StepPart::Add,
                    source: StepSource::NewTableForeignKey {
                        table_change,
                        foreign_key,
                    },
                },
            }));
            drafts
        }
        TableChange::TableModified { table, changes } => changes
            .iter()
            .enumerate()
            .flat_map(|(index, risked)| {
                change_parts(&risked.change)
                    .into_iter()
                    .map(move |(phase, rank, part)| (index, phase, rank, part))
            })
            .map(|(index, phase, rank, part)| Draft {
                rank,
                step: ApplyStep {
                    table: table.clone(),
                    phase,
                    part,
                    source: StepSource::Change {
                        table_change,
                        change: index,
                    },
                },
            })
            .collect(),
    }
}

/// Orders `changes`, a diff (or a selection of one) against the `before`
/// snapshot, into steps that are safe to run in sequence.
///
/// The result is deterministic: steps sort by phase, then by rank inside the
/// phase, then by their position in `changes`. A single table keeps the order
/// it had on its own: constraint drops, column work, constraint adds.
pub fn plan_apply_order(
    before: &[TableInfo],
    changes: &[TableChange],
) -> Result<ApplyPlan, ApplyOrderError> {
    let facts = collect_facts(changes);
    ensure_new_table_references_exist(before, changes, &facts)?;
    let creation = creation_order(changes);

    let mut drafts: Vec<Draft> = changes
        .iter()
        .enumerate()
        .flat_map(|(table_change, change)| table_level_drafts(table_change, change, &creation))
        .collect();
    drafts.extend(dependent_foreign_key_steps(before, &facts));
    drafts.sort_by_key(|draft| (draft.step.phase, draft.rank));

    Ok(ApplyPlan {
        steps: drafts.into_iter().map(|draft| draft.step).collect(),
    })
}

#[cfg(test)]
mod tests;
