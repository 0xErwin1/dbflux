mod constraints;
mod ordering;

pub use ordering::{
    ApplyOrderError, ApplyPhase, ApplyPlan, ApplyStep, ReviewRow, StepPart, StepSource,
    plan_apply_order,
};

pub use constraints::{CheckSnapshot, ForeignKeySnapshot, UniqueSnapshot};

use crate::{
    IndexData, IndexInfo, OwnedDefaultSpec, TableAlterExpectedColumn, TableAlterOperation,
    TableAlterRequest, TableInfo, TableRef,
};

/// Snapshot of a column's schema-relevant properties.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnSnapshot {
    pub name: String,
    pub type_name: String,
    pub nullable: bool,
    pub is_primary_key: bool,
    pub default_value: Option<String>,
}

/// A diff between two column snapshots.
#[derive(Debug, Clone)]
pub struct ColumnDiff {
    pub column: String,
    pub before: ColumnSnapshot,
    pub after: ColumnSnapshot,
}

/// Snapshot of an index's schema-relevant properties, used to identify an
/// index across two `TableInfo` snapshots by name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexSnapshot {
    pub name: String,
    pub columns: Vec<String>,
    pub is_unique: bool,
}

impl From<&IndexInfo> for IndexSnapshot {
    fn from(info: &IndexInfo) -> Self {
        Self {
            name: info.name.clone(),
            columns: info.columns.clone(),
            is_unique: info.is_unique,
        }
    }
}

/// An individual schema change detected between two `TableInfo` snapshots.
#[derive(Debug, Clone)]
pub enum SchemaChange {
    ColumnAdded(ColumnSnapshot),
    ColumnRemoved(ColumnSnapshot),
    /// A column renamed in place. Only produced when the caller supplies an
    /// explicit rename map; any type, nullability or default change on the
    /// same column is reported separately under the new name.
    ColumnRenamed {
        from: String,
        to: String,
    },
    ColumnTypeChanged {
        before: ColumnSnapshot,
        after: ColumnSnapshot,
    },
    NullabilityChanged {
        column: String,
        before: bool,
        after: bool,
    },
    DefaultChanged {
        column: String,
        before: Option<String>,
        after: Option<String>,
    },
    /// The primary key columns changed. `constraint_name` is the name of the
    /// key before the change, taken from the primary index the driver
    /// introspected; `None` when the driver did not report one, in which case
    /// a generator that must name the key to drop it refuses.
    PrimaryKeyChanged {
        before: Vec<String>,
        after: Vec<String>,
        constraint_name: Option<String>,
    },
    /// A foreign key present only after the change. Foreign keys are matched
    /// by relationship (columns and referenced table/columns), never by name.
    ForeignKeyAdded(ForeignKeySnapshot),
    /// A foreign key present only before the change.
    ForeignKeyRemoved(ForeignKeySnapshot),
    /// The same relationship with a different `ON DELETE` / `ON UPDATE`
    /// action. Applied as one change: drop the old key, then add the new one.
    ForeignKeyModified {
        before: ForeignKeySnapshot,
        after: ForeignKeySnapshot,
    },
    /// A unique constraint present only after the change, identified by name.
    UniqueAdded(UniqueSnapshot),
    UniqueRemoved(UniqueSnapshot),
    /// A unique constraint of the same name over different columns.
    UniqueModified {
        before: UniqueSnapshot,
        after: UniqueSnapshot,
    },
    /// A check constraint present only after the change, identified by name.
    CheckAdded(CheckSnapshot),
    CheckRemoved(CheckSnapshot),
    /// A check constraint of the same name whose expression text differs. The
    /// expression is compared as opaque text.
    CheckModified {
        before: CheckSnapshot,
        after: CheckSnapshot,
    },
    /// Non-primary-key index added. Primary key indexes are tracked separately
    /// via `PrimaryKeyChanged`.
    IndexAdded(IndexSnapshot),
    /// Non-primary-key index removed. See `IndexAdded`.
    IndexRemoved(IndexSnapshot),
}

impl SchemaChange {
    /// Whether this is a primary key, foreign key, unique or check change.
    pub fn is_constraint_change(&self) -> bool {
        constraints::is_constraint_change(self)
    }

    /// The column names this change addresses as they must exist when it runs.
    ///
    /// With a rename map, a type, nullability or default change and every
    /// unique, key or index added or modified by the desired schema use the NEW
    /// name of a renamed column, so they only apply once its `ColumnRenamed`
    /// has. Removals and the `before` side of a modification keep the old name
    /// and are not listed. A check expression is opaque text, so it names no
    /// column. A foreign key into `owner` itself also lists its referenced
    /// columns, which are columns of the same table; a key into another table
    /// does not.
    pub fn columns_after_change(&self, owner: &TableRef) -> Vec<&str> {
        fn names(columns: &[String]) -> Vec<&str> {
            columns.iter().map(String::as_str).collect()
        }
        match self {
            SchemaChange::ColumnTypeChanged { after, .. } => vec![after.name.as_str()],
            SchemaChange::NullabilityChanged { column, .. }
            | SchemaChange::DefaultChanged { column, .. } => vec![column.as_str()],
            SchemaChange::PrimaryKeyChanged { after, .. } => names(after),
            SchemaChange::ForeignKeyAdded(key)
            | SchemaChange::ForeignKeyModified { after: key, .. } => {
                let mut columns = names(&key.columns);
                let self_referencing = key.referenced_table == owner.name
                    && key
                        .referenced_schema
                        .as_ref()
                        .is_none_or(|schema| owner.schema.as_ref() == Some(schema));
                if self_referencing {
                    columns.extend(names(&key.referenced_columns));
                }
                columns
            }
            SchemaChange::UniqueAdded(unique)
            | SchemaChange::UniqueModified { after: unique, .. } => names(&unique.columns),
            SchemaChange::IndexAdded(index) => names(&index.columns),
            SchemaChange::ColumnAdded(_)
            | SchemaChange::ColumnRemoved(_)
            | SchemaChange::ColumnRenamed { .. }
            | SchemaChange::ForeignKeyRemoved(_)
            | SchemaChange::UniqueRemoved(_)
            | SchemaChange::CheckAdded(_)
            | SchemaChange::CheckRemoved(_)
            | SchemaChange::CheckModified { .. }
            | SchemaChange::IndexRemoved(_) => Vec::new(),
        }
    }
}

/// A schema change annotated with its governance risk level.
#[derive(Debug, Clone)]
pub struct RiskedChange {
    pub change: SchemaChange,
    pub risk: dbflux_policy::ExecutionClassification,
}

/// A change detected at the table level between two schema snapshots.
#[derive(Debug, Clone)]
pub enum TableChange {
    TableAdded(TableInfo),
    TableRemoved(TableRef),
    TableModified {
        table: TableRef,
        changes: Vec<RiskedChange>,
    },
}

/// All changes detected for a specific table.
/// A fail-closed rejection raised while normalizing selected table deltas.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableAlterNormalizationError {
    pub reason: String,
}

impl TableAlterNormalizationError {
    fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

#[derive(Debug)]
struct SelectedColumnAlter {
    name: String,
    dropped: bool,
    new_type: Option<String>,
    nullable: Option<bool>,
    default: Option<OwnedDefaultSpec>,
    default_selected: bool,
    expected_type: Option<String>,
    expected_nullable: Option<bool>,
    expected_default: Option<Option<String>>,
}

impl SelectedColumnAlter {
    fn new(name: String) -> Self {
        Self {
            name,
            dropped: false,
            new_type: None,
            nullable: None,
            default: None,
            default_selected: false,
            expected_type: None,
            expected_nullable: None,
            expected_default: None,
        }
    }

    fn reject_if_dropped(&self) -> Result<(), TableAlterNormalizationError> {
        if self.dropped {
            return Err(TableAlterNormalizationError::new(format!(
                "column {} is selected for removal and alteration",
                self.name
            )));
        }
        Ok(())
    }
}

/// Normalize selected per-column differences into one complete table request.
///
/// The output only contains selected fields. Any duplicate, conflicting, missing,
/// or unsupported selected change rejects the entire request so callers cannot
/// execute a supported prefix of an incoherent table alteration.
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
pub fn normalize_selected_table_alter(
    table: TableRef,
    selected: &[SchemaChange],
) -> Result<TableAlterRequest, TableAlterNormalizationError> {
    validate_identifier(&table.name, "table")?;
    if selected.is_empty() {
        return Err(TableAlterNormalizationError::new(
            "at least one selected table alteration is required",
        ));
    }

    let mut columns = Vec::<SelectedColumnAlter>::new();
    let mut added = Vec::<&ColumnSnapshot>::new();
    let mut renamed = Vec::<(&String, &String)>::new();
    for change in selected {
        match change {
            SchemaChange::ColumnAdded(column) => {
                validate_identifier(&column.name, "column")?;
                if added.iter().any(|existing| existing.name == column.name) {
                    return Err(TableAlterNormalizationError::new(format!(
                        "column {} is selected for addition more than once",
                        column.name
                    )));
                }
                added.push(column);
            }
            SchemaChange::ColumnRenamed { from, to } => {
                validate_identifier(from, "column")?;
                validate_identifier(to, "column")?;
                if renamed
                    .iter()
                    .any(|(source, target)| *source == from || *target == to)
                {
                    return Err(TableAlterNormalizationError::new(format!(
                        "renaming column {from} to {to} duplicates another selected rename"
                    )));
                }
                renamed.push((from, to));
            }
            SchemaChange::PrimaryKeyChanged { .. }
            | SchemaChange::ForeignKeyAdded(_)
            | SchemaChange::ForeignKeyRemoved(_)
            | SchemaChange::ForeignKeyModified { .. }
            | SchemaChange::UniqueAdded(_)
            | SchemaChange::UniqueRemoved(_)
            | SchemaChange::UniqueModified { .. }
            | SchemaChange::CheckAdded(_)
            | SchemaChange::CheckRemoved(_)
            | SchemaChange::CheckModified { .. }
            | SchemaChange::IndexAdded(_)
            | SchemaChange::IndexRemoved(_) => {
                return unsupported_selected_change(
                    "selected index or constraint changes cannot be mixed into a table alteration request",
                );
            }
            SchemaChange::ColumnRemoved(before) => {
                validate_identifier(&before.name, "column")?;
                let column = selected_column(&mut columns, &before.name)?;
                if column.dropped
                    || column.new_type.is_some()
                    || column.nullable.is_some()
                    || column.default_selected
                {
                    return Err(TableAlterNormalizationError::new(format!(
                        "column {} has duplicate or conflicting selected changes",
                        before.name
                    )));
                }
                column.dropped = true;
                column.expected_type = Some(before.type_name.clone());
                column.expected_nullable = Some(before.nullable);
                column.expected_default = Some(before.default_value.clone());
            }
            SchemaChange::ColumnTypeChanged { before, after } => {
                validate_matching_column_names(before, after)?;
                let column = selected_column(&mut columns, &before.name)?;
                column.reject_if_dropped()?;
                if column.new_type.is_some() {
                    return Err(TableAlterNormalizationError::new(format!(
                        "column {} has duplicate selected type changes",
                        before.name
                    )));
                }
                column.new_type = Some(after.type_name.clone());
                column.expected_type = Some(before.type_name.clone());
            }
            SchemaChange::NullabilityChanged {
                column: name,
                before,
                after,
            } => {
                validate_identifier(name, "column")?;
                let column = selected_column(&mut columns, name)?;
                column.reject_if_dropped()?;
                if column.nullable.is_some() {
                    return Err(TableAlterNormalizationError::new(format!(
                        "column {name} has duplicate selected nullability changes"
                    )));
                }
                column.nullable = Some(*after);
                column.expected_nullable = Some(*before);
            }
            SchemaChange::DefaultChanged {
                column: name,
                before,
                after,
            } => {
                validate_identifier(name, "column")?;
                let column = selected_column(&mut columns, name)?;
                column.reject_if_dropped()?;
                if column.default_selected {
                    return Err(TableAlterNormalizationError::new(format!(
                        "column {name} has duplicate selected default changes"
                    )));
                }
                column.default = Some(match after {
                    Some(value) => OwnedDefaultSpec::Set(value.clone()),
                    None => OwnedDefaultSpec::Drop,
                });
                column.default_selected = true;
                column.expected_default = Some(before.clone());
            }
        }
    }

    let mut operations = Vec::with_capacity(columns.len() + added.len() + renamed.len());
    let mut expected_before = Vec::with_capacity(columns.len());
    let selected_names = columns
        .iter()
        .map(|column| (column.name.clone(), column.dropped))
        .collect::<Vec<_>>();
    for column in columns {
        let name = column.name.clone();
        if column.dropped {
            operations.push(TableAlterOperation::DropColumn { name });
        } else {
            operations.push(TableAlterOperation::AlterColumn {
                name,
                new_type: column.new_type,
                nullable: column.nullable,
                default: column.default,
            });
        }
        expected_before.push(TableAlterExpectedColumn {
            name: column.name,
            type_name: column.expected_type,
            nullable: column.expected_nullable,
            default: column.expected_default,
        });
    }

    for (from, to) in renamed {
        if selected_names
            .iter()
            .any(|(name, dropped)| *dropped && name == from)
        {
            return Err(TableAlterNormalizationError::new(format!(
                "column {from} is selected for removal and renaming"
            )));
        }
        if selected_names
            .iter()
            .any(|(name, dropped)| *dropped && name == to)
        {
            return Err(TableAlterNormalizationError::new(format!(
                "column {to} is selected for removal and is the target of renaming column {from}"
            )));
        }
        if added.iter().any(|column| &column.name == to) {
            return Err(TableAlterNormalizationError::new(format!(
                "column {to} is both added and the target of renaming column {from}"
            )));
        }
        operations.push(TableAlterOperation::RenameColumn {
            from: from.clone(),
            to: to.clone(),
        });
    }
    for column in added {
        if selected_names.iter().any(|(name, _)| name == &column.name) {
            return Err(TableAlterNormalizationError::new(format!(
                "column {} is selected for addition and for alteration or removal",
                column.name
            )));
        }
        operations.push(TableAlterOperation::AddColumn {
            name: column.name.clone(),
            type_name: column.type_name.clone(),
            nullable: column.nullable,
            default: column.default_value.clone(),
        });
    }

    Ok(TableAlterRequest {
        table,
        operations,
        expected_before,
    })
}

fn unsupported_selected_change<T>(
    reason: impl Into<String>,
) -> Result<T, TableAlterNormalizationError> {
    Err(TableAlterNormalizationError::new(reason))
}

fn selected_column<'a>(
    columns: &'a mut Vec<SelectedColumnAlter>,
    name: &str,
) -> Result<&'a mut SelectedColumnAlter, TableAlterNormalizationError> {
    if let Some(index) = columns.iter().position(|column| column.name == name) {
        return columns.get_mut(index).ok_or_else(|| {
            TableAlterNormalizationError::new("selected column was unavailable by index")
        });
    }

    columns.push(SelectedColumnAlter::new(name.to_string()));
    columns.last_mut().ok_or_else(|| {
        TableAlterNormalizationError::new("selected column was unavailable after insertion")
    })
}

fn validate_matching_column_names(
    before: &ColumnSnapshot,
    after: &ColumnSnapshot,
) -> Result<(), TableAlterNormalizationError> {
    validate_identifier(&before.name, "column")?;
    validate_identifier(&after.name, "column")?;
    if before.name != after.name {
        return Err(TableAlterNormalizationError::new(format!(
            "selected type change has mismatched columns {} and {}",
            before.name, after.name
        )));
    }
    Ok(())
}

fn validate_identifier(value: &str, kind: &str) -> Result<(), TableAlterNormalizationError> {
    if value.trim().is_empty() {
        return Err(TableAlterNormalizationError::new(format!(
            "selected {kind} identifier must not be empty"
        )));
    }
    Ok(())
}

/// Explicit column rename intent for one table: original column name -> new name.
///
/// A rename is never inferred from the two snapshots; the caller states it.
/// An entry whose source and target are equal is ignored.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ColumnRenames {
    renames: std::collections::BTreeMap<String, String>,
}

impl ColumnRenames {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record that `from` (a column of the before snapshot) becomes `to`.
    /// Recording the same `from` again replaces its target.
    pub fn insert(&mut self, from: impl Into<String>, to: impl Into<String>) {
        self.renames.insert(from.into(), to.into());
    }

    pub fn is_empty(&self) -> bool {
        self.renames.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.renames
            .iter()
            .map(|(from, to)| (from.as_str(), to.as_str()))
    }

    fn target_of<'a>(&'a self, name: &'a str) -> &'a str {
        self.renames.get(name).map_or(name, String::as_str)
    }
}

/// Column renames for several tables, keyed by the table's `(schema, name)`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SchemaRenames {
    tables: Vec<(TableRef, ColumnRenames)>,
}

impl SchemaRenames {
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the renames for `table`, replacing any previously recorded for it.
    pub fn insert(&mut self, table: TableRef, renames: ColumnRenames) {
        match self
            .tables
            .iter_mut()
            .find(|(existing, _)| *existing == table)
        {
            Some(entry) => entry.1 = renames,
            None => self.tables.push((table, renames)),
        }
    }

    fn for_table(&self, schema: Option<&str>, name: &str) -> Option<&ColumnRenames> {
        self.tables
            .iter()
            .find(|(table, _)| table.schema.as_deref() == schema && table.name == name)
            .map(|(_, renames)| renames)
    }
}

/// Why a rename map cannot be applied to a pair of snapshots.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnRenameError {
    /// The original column does not exist in the before snapshot.
    SourceColumnMissing { from: String },
    /// The new column does not exist in the after snapshot.
    TargetColumnMissing { from: String, to: String },
    /// Two before columns would end up with the same name in the after snapshot.
    DuplicateTarget { to: String },
    /// Renames were given for a table that is not present in both snapshots.
    UnknownTable { table: String },
}

impl std::fmt::Display for ColumnRenameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SourceColumnMissing { from } => {
                write!(
                    f,
                    "cannot rename column {from}: it does not exist before the change"
                )
            }
            Self::TargetColumnMissing { from, to } => write!(
                f,
                "cannot rename column {from} to {to}: {to} does not exist after the change"
            ),
            Self::DuplicateTarget { to } => write!(
                f,
                "more than one column would be named {to}: a rename target must be unique"
            ),
            Self::UnknownTable { table } => write!(
                f,
                "renames were given for table {table}, which is not present before and after"
            ),
        }
    }
}

impl std::error::Error for ColumnRenameError {}

fn column_snapshots(table: &TableInfo) -> Vec<ColumnSnapshot> {
    table
        .columns
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .map(|c| ColumnSnapshot {
            name: c.name.clone(),
            type_name: c.type_name.clone(),
            nullable: c.nullable,
            is_primary_key: c.is_primary_key,
            default_value: c.default_value.clone(),
        })
        .collect()
}

fn validate_renames(
    before_cols: &[ColumnSnapshot],
    after_cols: &[ColumnSnapshot],
    renames: &ColumnRenames,
) -> Result<(), ColumnRenameError> {
    for (from, to) in renames.iter() {
        if !before_cols.iter().any(|c| c.name == from) {
            return Err(ColumnRenameError::SourceColumnMissing {
                from: from.to_string(),
            });
        }
        if !after_cols.iter().any(|c| c.name == to) {
            return Err(ColumnRenameError::TargetColumnMissing {
                from: from.to_string(),
                to: to.to_string(),
            });
        }
    }

    let mut targets = std::collections::BTreeSet::new();
    for column in before_cols {
        let target = renames.target_of(&column.name);
        if !targets.insert(target) {
            return Err(ColumnRenameError::DuplicateTarget {
                to: target.to_string(),
            });
        }
    }

    Ok(())
}

/// Compute the list of schema changes between `before` and `after` for one table.
///
/// Both arguments are expected to have their `columns`, `foreign_keys` and
/// `constraints` fields populated (`Some`). A `None` `columns` is treated as an
/// empty set. A `None` `foreign_keys` or `constraints` on exactly one side means
/// "not loaded": that aspect is not compared, so it is never reported as added
/// or removed.
///
/// Columns are matched by name, so a renamed column is reported as a removal
/// plus an addition. Use [`diff_table_info_with_renames`] to state a rename.
pub fn diff_table_info(before: &TableInfo, after: &TableInfo) -> Vec<SchemaChange> {
    // An empty rename map names no column, so validation cannot fail.
    diff_table_info_with_renames(before, after, &ColumnRenames::new()).unwrap_or_default()
}

/// Like [`diff_table_info`], with explicit column renames.
///
/// A column listed in `renames` is matched to its new name, emits
/// [`SchemaChange::ColumnRenamed`] and has its type, nullability and default
/// compared against the new column; those changes carry the new name. A primary
/// key change caused only by renaming a key column is not reported.
///
/// The map is rejected when a source column is absent from `before`, a target
/// column is absent from `after`, or two columns would share a target name.
pub fn diff_table_info_with_renames(
    before: &TableInfo,
    after: &TableInfo,
    renames: &ColumnRenames,
) -> Result<Vec<SchemaChange>, ColumnRenameError> {
    diff_table_info_in_schema(before, after, renames, &SchemaRenames::new())
}

/// [`diff_table_info_with_renames`] for a table that is part of a schema whose
/// other tables may rename columns this table's foreign keys reference.
fn diff_table_info_in_schema(
    before: &TableInfo,
    after: &TableInfo,
    renames: &ColumnRenames,
    schema_renames: &SchemaRenames,
) -> Result<Vec<SchemaChange>, ColumnRenameError> {
    let mut changes = Vec::new();

    let before_cols = column_snapshots(before);
    let after_cols = column_snapshots(after);

    validate_renames(&before_cols, &after_cols, renames)?;

    // Detect removed, renamed and changed columns (iterate before).
    for bc in &before_cols {
        let target = renames.target_of(&bc.name);
        match after_cols.iter().find(|ac| ac.name == target) {
            None => changes.push(SchemaChange::ColumnRemoved(bc.clone())),
            Some(ac) => {
                if target != bc.name {
                    changes.push(SchemaChange::ColumnRenamed {
                        from: bc.name.clone(),
                        to: ac.name.clone(),
                    });
                }

                if ac.type_name != bc.type_name {
                    changes.push(SchemaChange::ColumnTypeChanged {
                        before: bc.clone(),
                        after: ac.clone(),
                    });
                }

                // A column can change both its type and its nullability at
                // once (e.g. `text NULL` -> `varchar NOT NULL`). These are
                // independent deltas: coupling them with `else if` would drop
                // the NOT NULL change whenever the type also changed, so the
                // apply plan would silently keep the column nullable.
                if ac.nullable != bc.nullable {
                    changes.push(SchemaChange::NullabilityChanged {
                        column: ac.name.clone(),
                        before: bc.nullable,
                        after: ac.nullable,
                    });
                }

                if ac.default_value != bc.default_value {
                    changes.push(SchemaChange::DefaultChanged {
                        column: ac.name.clone(),
                        before: bc.default_value.clone(),
                        after: ac.default_value.clone(),
                    });
                }
            }
        }
    }

    // Detect added columns (in after but not the target of a before column).
    for ac in &after_cols {
        if !before_cols
            .iter()
            .any(|bc| renames.target_of(&bc.name) == ac.name)
        {
            changes.push(SchemaChange::ColumnAdded(ac.clone()));
        }
    }

    // Detect primary key set changes, comparing before's key columns under
    // their new names so a rename alone never reads as a key change.
    let before_pks: Vec<String> = before_cols
        .iter()
        .filter(|c| c.is_primary_key)
        .map(|c| c.name.clone())
        .collect();
    let before_pks_renamed: Vec<&str> = before_pks
        .iter()
        .map(|name| renames.target_of(name))
        .collect();

    let after_pks: Vec<String> = after_cols
        .iter()
        .filter(|c| c.is_primary_key)
        .map(|c| c.name.clone())
        .collect();

    if !before_pks_renamed.iter().eq(after_pks.iter()) {
        changes.push(SchemaChange::PrimaryKeyChanged {
            before: before_pks,
            after: after_pks,
            constraint_name: constraints::primary_key_name(before),
        });
    }

    changes.extend(constraints::diff_foreign_keys(
        before,
        after,
        renames,
        schema_renames,
    ));
    changes.extend(constraints::diff_unique_constraints(before, after, renames));
    changes.extend(constraints::diff_check_constraints(before, after));

    // Detect non-primary-key index add/remove by name identity. Primary key
    // indexes are excluded since `PrimaryKeyChanged` already covers them, and
    // so are indexes that merely back a unique constraint, which
    // `UniqueAdded` / `UniqueRemoved` already cover.
    let backing = constraints::unique_constraint_names(before, after);
    let before_indexes = relational_indexes(before, &backing);
    let after_indexes = relational_indexes(after, &backing);

    for bi in &before_indexes {
        if !after_indexes.iter().any(|ai| ai.name == bi.name) {
            changes.push(SchemaChange::IndexRemoved(IndexSnapshot::from(*bi)));
        }
    }

    for ai in &after_indexes {
        if !before_indexes.iter().any(|bi| bi.name == ai.name) {
            changes.push(SchemaChange::IndexAdded(IndexSnapshot::from(*ai)));
        }
    }

    Ok(changes)
}

/// Indexes declared on `table` that are neither its primary key nor the index
/// backing one of its unique constraints, treating a missing/lazy or
/// document-shaped `indexes` field as an empty set (mirrors the columns and
/// foreign-key handling above).
fn relational_indexes<'a>(table: &'a TableInfo, backing: &[String]) -> Vec<&'a IndexInfo> {
    match table.indexes.as_ref() {
        Some(IndexData::Relational(indexes)) => indexes
            .iter()
            .filter(|idx| !idx.is_primary && !constraints::backs_unique_constraint(backing, idx))
            .collect(),
        _ => Vec::new(),
    }
}

/// Map a single detected `SchemaChange` onto the shared governance ladder in
/// `dbflux_policy`. A constraint is added with `AddConstraint` and removed with
/// `DropConstraint`; a change that does both (a modified constraint, or a
/// primary key replaced by another) classifies as the higher of the two.
fn classify_schema_change(change: &SchemaChange) -> dbflux_policy::ExecutionClassification {
    use dbflux_policy::{SchemaAlterKind, classify_schema_alter};

    let kind = match change {
        SchemaChange::ColumnAdded(column) => SchemaAlterKind::AddColumn {
            safe: column.nullable || column.default_value.is_some(),
        },
        SchemaChange::ColumnRemoved(_) => SchemaAlterKind::DropColumn,
        SchemaChange::ColumnRenamed { .. } => SchemaAlterKind::RenameColumn,
        SchemaChange::ColumnTypeChanged { .. } => SchemaAlterKind::AlterColumn,
        SchemaChange::NullabilityChanged { .. } => SchemaAlterKind::AlterColumn,
        SchemaChange::DefaultChanged { .. } => SchemaAlterKind::AlterColumn,
        SchemaChange::PrimaryKeyChanged { before, after, .. } => {
            return match (before.is_empty(), after.is_empty()) {
                (true, _) => classify_schema_alter(SchemaAlterKind::AddConstraint),
                (false, true) => classify_schema_alter(SchemaAlterKind::DropConstraint),
                (false, false) => replacement_risk(),
            };
        }
        SchemaChange::ForeignKeyAdded(_)
        | SchemaChange::UniqueAdded(_)
        | SchemaChange::CheckAdded(_) => SchemaAlterKind::AddConstraint,
        SchemaChange::ForeignKeyRemoved(_)
        | SchemaChange::UniqueRemoved(_)
        | SchemaChange::CheckRemoved(_) => SchemaAlterKind::DropConstraint,
        SchemaChange::ForeignKeyModified { .. }
        | SchemaChange::UniqueModified { .. }
        | SchemaChange::CheckModified { .. } => return replacement_risk(),
        SchemaChange::IndexAdded(_) => SchemaAlterKind::AddIndex,
        SchemaChange::IndexRemoved(_) => SchemaAlterKind::DropIndex,
    };

    classify_schema_alter(kind)
}

/// Risk of dropping a constraint and adding its replacement: the higher of the two.
fn replacement_risk() -> dbflux_policy::ExecutionClassification {
    use dbflux_policy::{SchemaAlterKind, classify_schema_alter};

    classify_schema_alter(SchemaAlterKind::DropConstraint)
        .max(classify_schema_alter(SchemaAlterKind::AddConstraint))
}

/// Risk classification for a whole-table `CREATE`, using the same
/// `dbflux_policy` governance ladder as `classify_schema_change` for
/// column/index changes. Exposed publicly (unlike `classify_schema_change`)
/// so callers outside `dbflux_core` — which may not depend on `dbflux_policy`
/// directly, e.g. non-`mcp` builds of `dbflux_ui_document` — can classify
/// `TableChange::TableAdded`/`TableRemoved` without a direct `dbflux_policy`
/// dependency.
pub fn classify_table_added() -> dbflux_policy::ExecutionClassification {
    use dbflux_policy::{SchemaAlterKind, classify_schema_alter};

    classify_schema_alter(SchemaAlterKind::AddTable)
}

/// Risk classification for a whole-table `DROP`. See `classify_table_added`.
pub fn classify_table_removed() -> dbflux_policy::ExecutionClassification {
    use dbflux_policy::{SchemaAlterKind, classify_schema_alter};

    classify_schema_alter(SchemaAlterKind::DropTable)
}

fn table_identity(table: &TableInfo) -> (Option<&str>, &str) {
    (table.schema.as_deref(), table.name.as_str())
}

/// Compute the list of table-level changes between two full schema snapshots.
///
/// Tables are matched by `(schema, name)` identity. A table present in `after`
/// but not `before` is `TableAdded`; the reverse is `TableRemoved`. A rename
/// is therefore reported as a removal of the old name plus an addition of the
/// new one, matching `diff_table_info`'s column-rename identity rule. Matched
/// tables are diffed via `diff_table_info`, with each resulting `SchemaChange`
/// classified into a `RiskedChange` via `classify_schema_change`. Identical
/// schemas yield an empty diff.
pub fn diff_schema(before: &[TableInfo], after: &[TableInfo]) -> Vec<TableChange> {
    // An empty rename set names no table or column, so validation cannot fail.
    diff_schema_with_renames(before, after, &SchemaRenames::new()).unwrap_or_default()
}

/// Like [`diff_schema`], with explicit per-table column renames.
///
/// Renames given for a table that is not present in both snapshots, or an
/// invalid map for a matched table, reject the whole diff. A foreign key of any
/// table that references a renamed column of another table follows the rename,
/// so it is not reported as removed and added. Only column renames exist: a
/// renamed referenced table is still a removal plus an addition.
pub fn diff_schema_with_renames(
    before: &[TableInfo],
    after: &[TableInfo],
    renames: &SchemaRenames,
) -> Result<Vec<TableChange>, ColumnRenameError> {
    for (table, _) in &renames.tables {
        let in_both = [before, after].iter().all(|side| {
            side.iter()
                .any(|info| table_identity(info) == (table.schema.as_deref(), table.name.as_str()))
        });
        if !in_both {
            return Err(ColumnRenameError::UnknownTable {
                table: table.name.clone(),
            });
        }
    }

    let no_renames = ColumnRenames::new();
    let mut table_changes = Vec::new();

    for before_table in before {
        let before_key = table_identity(before_table);
        match after
            .iter()
            .find(|after_table| table_identity(after_table) == before_key)
        {
            None => {
                table_changes.push(TableChange::TableRemoved(TableRef {
                    schema: before_table.schema.clone(),
                    name: before_table.name.clone(),
                }));
            }
            Some(after_table) => {
                let table_renames = renames
                    .for_table(before_table.schema.as_deref(), &before_table.name)
                    .unwrap_or(&no_renames);
                let raw_changes =
                    diff_table_info_in_schema(before_table, after_table, table_renames, renames)?;
                if raw_changes.is_empty() {
                    continue;
                }

                let risked_changes = raw_changes
                    .into_iter()
                    .map(|change| RiskedChange {
                        risk: classify_schema_change(&change),
                        change,
                    })
                    .collect();

                table_changes.push(TableChange::TableModified {
                    table: TableRef {
                        schema: before_table.schema.clone(),
                        name: before_table.name.clone(),
                    },
                    changes: risked_changes,
                });
            }
        }
    }

    for after_table in after {
        let after_key = table_identity(after_table);
        let existed_before = before
            .iter()
            .any(|before_table| table_identity(before_table) == after_key);

        if !existed_before {
            table_changes.push(TableChange::TableAdded(after_table.clone()));
        }
    }

    Ok(table_changes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ColumnInfo, ForeignKeyInfo, IndexData, IndexInfo, OwnedDefaultSpec, TableAlterOperation,
        TableInfo,
    };

    fn make_table(columns: Vec<ColumnInfo>) -> TableInfo {
        TableInfo {
            name: "users".to_string(),
            schema: Some("public".to_string()),
            columns: Some(columns),
            indexes: None,
            foreign_keys: None,
            constraints: None,
            sample_fields: None,
            presentation: Default::default(),
            child_items: None,
            storage_hints: None,
            pseudo_columns: Box::default(),
        }
    }

    fn make_table_named(name: &str, schema: Option<&str>, columns: Vec<ColumnInfo>) -> TableInfo {
        TableInfo {
            name: name.to_string(),
            schema: schema.map(str::to_string),
            columns: Some(columns),
            indexes: None,
            foreign_keys: None,
            constraints: None,
            sample_fields: None,
            presentation: Default::default(),
            child_items: None,
            storage_hints: None,
            pseudo_columns: Box::default(),
        }
    }

    fn make_table_with_indexes(columns: Vec<ColumnInfo>, indexes: Vec<IndexInfo>) -> TableInfo {
        TableInfo {
            indexes: Some(IndexData::Relational(indexes)),
            ..make_table(columns)
        }
    }

    fn col(name: &str, type_name: &str, nullable: bool, is_pk: bool) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            type_name: type_name.to_string(),
            nullable,
            is_primary_key: is_pk,
            default_value: None,
            enum_values: None,
        }
    }

    fn col_with_default(
        name: &str,
        type_name: &str,
        nullable: bool,
        is_pk: bool,
        default_value: Option<&str>,
    ) -> ColumnInfo {
        ColumnInfo {
            default_value: default_value.map(str::to_string),
            ..col(name, type_name, nullable, is_pk)
        }
    }

    fn index(name: &str, columns: &[&str], is_unique: bool, is_primary: bool) -> IndexInfo {
        IndexInfo {
            name: name.to_string(),
            columns: columns.iter().map(|c| c.to_string()).collect(),
            is_unique,
            is_primary,
        }
    }

    #[test]
    fn selected_type_delta_ignores_unselected_after_properties() {
        let before = ColumnSnapshot {
            name: "status".to_string(),
            type_name: "TEXT".to_string(),
            nullable: true,
            is_primary_key: false,
            default_value: None,
        };
        let after = ColumnSnapshot {
            name: "status".to_string(),
            type_name: "INTEGER".to_string(),
            nullable: false,
            is_primary_key: true,
            default_value: Some("'not-selected'".to_string()),
        };

        let request = normalize_selected_table_alter(
            TableRef::new("users"),
            &[SchemaChange::ColumnTypeChanged { before, after }],
        )
        .expect("a selected type change should normalize");

        assert_eq!(
            request.operations,
            vec![TableAlterOperation::AlterColumn {
                name: "status".to_string(),
                new_type: Some("INTEGER".to_string()),
                nullable: None,
                default: None,
            }]
        );
        assert_eq!(
            request.expected_before,
            vec![TableAlterExpectedColumn {
                name: "status".to_string(),
                type_name: Some("TEXT".to_string()),
                nullable: None,
                default: None,
            }]
        );
    }

    #[test]
    fn selected_deltas_coalesce_only_selected_column_properties() {
        let type_before = ColumnSnapshot {
            name: "status".to_string(),
            type_name: "TEXT".to_string(),
            nullable: true,
            is_primary_key: false,
            default_value: None,
        };
        let type_after = ColumnSnapshot {
            type_name: "INTEGER".to_string(),
            ..type_before.clone()
        };
        let request = normalize_selected_table_alter(
            TableRef::with_schema("main", "users"),
            &[
                SchemaChange::ColumnTypeChanged {
                    before: type_before,
                    after: type_after,
                },
                SchemaChange::NullabilityChanged {
                    column: "status".to_string(),
                    before: true,
                    after: false,
                },
                SchemaChange::DefaultChanged {
                    column: "status".to_string(),
                    before: None,
                    after: Some("NULL".to_string()),
                },
            ],
        )
        .expect("disjoint selected changes should normalize");

        assert_eq!(request.operations.len(), 1);
        assert_eq!(
            request.operations,
            vec![TableAlterOperation::AlterColumn {
                name: "status".to_string(),
                new_type: Some("INTEGER".to_string()),
                nullable: Some(false),
                default: Some(OwnedDefaultSpec::Set("NULL".to_string())),
            }]
        );
        assert_eq!(request.expected_before.len(), 1);
        assert_eq!(
            request.expected_before[0].type_name.as_deref(),
            Some("TEXT")
        );
        assert_eq!(request.expected_before[0].nullable, Some(true));
        assert_eq!(request.expected_before[0].default, Some(None));
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn selected_delta_normalizer_rejects_duplicate_conflicting_and_unsupported_changes() {
        let column = ColumnSnapshot {
            name: "status".to_string(),
            type_name: "TEXT".to_string(),
            nullable: true,
            is_primary_key: false,
            default_value: None,
        };
        let changed = ColumnSnapshot {
            type_name: "INTEGER".to_string(),
            ..column.clone()
        };
        let type_change = SchemaChange::ColumnTypeChanged {
            before: column.clone(),
            after: changed,
        };
        let nullable_change = SchemaChange::NullabilityChanged {
            column: "status".to_string(),
            before: true,
            after: false,
        };
        let default_change = SchemaChange::DefaultChanged {
            column: "status".to_string(),
            before: None,
            after: Some("'pending'".to_string()),
        };
        let missing_identifier = SchemaChange::ColumnTypeChanged {
            before: column.clone(),
            after: ColumnSnapshot {
                name: String::new(),
                type_name: "INTEGER".to_string(),
                nullable: true,
                is_primary_key: false,
                default_value: None,
            },
        };
        let index = IndexSnapshot {
            name: "idx_status".to_string(),
            columns: vec!["status".to_string()],
            is_unique: false,
        };

        let invalid_selections = [
            (
                "duplicate type",
                vec![type_change.clone(), type_change.clone()],
            ),
            (
                "duplicate nullability",
                vec![nullable_change.clone(), nullable_change.clone()],
            ),
            (
                "duplicate default",
                vec![default_change.clone(), default_change.clone()],
            ),
            (
                "drop followed by alter",
                vec![
                    SchemaChange::ColumnRemoved(column.clone()),
                    type_change.clone(),
                ],
            ),
            (
                "alter followed by drop",
                vec![type_change, SchemaChange::ColumnRemoved(column.clone())],
            ),
            (
                "add colliding with a drop of the same name",
                vec![
                    SchemaChange::ColumnRemoved(column.clone()),
                    SchemaChange::ColumnAdded(column.clone()),
                ],
            ),
            (
                "duplicate add",
                vec![
                    SchemaChange::ColumnAdded(column.clone()),
                    SchemaChange::ColumnAdded(column.clone()),
                ],
            ),
            (
                "rename of a dropped column",
                vec![
                    SchemaChange::ColumnRemoved(column.clone()),
                    SchemaChange::ColumnRenamed {
                        from: "status".to_string(),
                        to: "state".to_string(),
                    },
                ],
            ),
            (
                "rename onto an added column",
                vec![
                    SchemaChange::ColumnRenamed {
                        from: "old".to_string(),
                        to: "status".to_string(),
                    },
                    SchemaChange::ColumnAdded(column.clone()),
                ],
            ),
            (
                "drop of a rename target",
                vec![
                    SchemaChange::ColumnRemoved(ColumnSnapshot {
                        name: "full_name".to_string(),
                        ..column.clone()
                    }),
                    SchemaChange::ColumnRenamed {
                        from: "name".to_string(),
                        to: "full_name".to_string(),
                    },
                ],
            ),
            (
                "duplicate rename source",
                vec![
                    SchemaChange::ColumnRenamed {
                        from: "old".to_string(),
                        to: "a".to_string(),
                    },
                    SchemaChange::ColumnRenamed {
                        from: "old".to_string(),
                        to: "b".to_string(),
                    },
                ],
            ),
            (
                "mixed index",
                vec![
                    SchemaChange::ColumnRemoved(column.clone()),
                    SchemaChange::IndexAdded(index),
                ],
            ),
            (
                "mixed primary key constraint",
                vec![
                    SchemaChange::ColumnRemoved(column.clone()),
                    SchemaChange::PrimaryKeyChanged {
                        before: vec!["id".to_string()],
                        after: vec!["status".to_string()],
                        constraint_name: None,
                    },
                ],
            ),
            (
                "mixed foreign key constraint",
                vec![
                    SchemaChange::ColumnRemoved(column.clone()),
                    SchemaChange::ForeignKeyAdded(ForeignKeySnapshot {
                        name: "fk_org".to_string(),
                        columns: vec!["org_id".to_string()],
                        referenced_schema: None,
                        referenced_table: "orgs".to_string(),
                        referenced_columns: vec!["id".to_string()],
                        on_delete: None,
                        on_update: None,
                    }),
                ],
            ),
            ("missing column identifier", vec![missing_identifier]),
        ];

        for (description, selected) in invalid_selections {
            assert!(
                normalize_selected_table_alter(TableRef::new("users"), &selected).is_err(),
                "{description} must reject the selected table request: {selected:?}"
            );
        }
        assert!(
            normalize_selected_table_alter(TableRef::new("users"), &[]).is_err(),
            "an empty selected list must reject"
        );
        assert!(
            normalize_selected_table_alter(
                TableRef::new(""),
                &[SchemaChange::ColumnRemoved(column)],
            )
            .is_err(),
            "an empty table identifier must reject"
        );
    }

    #[test]
    fn columns_after_change_include_the_referenced_columns_of_a_self_referencing_key_only() {
        let key = |referenced_table: &str| {
            SchemaChange::ForeignKeyAdded(ForeignKeySnapshot {
                name: "fk_parent".to_string(),
                columns: vec!["parent_id".to_string()],
                referenced_schema: None,
                referenced_table: referenced_table.to_string(),
                referenced_columns: vec!["node_id".to_string()],
                on_delete: None,
                on_update: None,
            })
        };
        let owner = TableRef::new("nodes");

        assert_eq!(
            key("nodes").columns_after_change(&owner),
            vec!["parent_id", "node_id"]
        );
        assert_eq!(key("other").columns_after_change(&owner), vec!["parent_id"]);
    }

    #[test]
    fn selected_delta_normalizer_carries_an_add_next_to_a_managed_change() {
        let request = normalize_selected_table_alter(
            TableRef::new("users"),
            &[
                SchemaChange::ColumnAdded(ColumnSnapshot {
                    name: "nickname".to_string(),
                    type_name: "TEXT".to_string(),
                    nullable: false,
                    is_primary_key: false,
                    default_value: Some("'n/a'".to_string()),
                }),
                SchemaChange::NullabilityChanged {
                    column: "status".to_string(),
                    before: true,
                    after: false,
                },
            ],
        )
        .expect("an add next to an alteration must normalize");

        assert_eq!(
            request.operations,
            vec![
                TableAlterOperation::AlterColumn {
                    name: "status".to_string(),
                    new_type: None,
                    nullable: Some(false),
                    default: None,
                },
                TableAlterOperation::AddColumn {
                    name: "nickname".to_string(),
                    type_name: "TEXT".to_string(),
                    nullable: false,
                    default: Some("'n/a'".to_string()),
                },
            ]
        );
        assert_eq!(
            request.expected_before.len(),
            1,
            "an added column has no source values to expect"
        );
        assert_eq!(request.expected_before[0].name, "status");
    }

    #[test]
    fn selected_delta_normalizer_carries_a_rename_and_keeps_new_name_alterations() {
        let request = normalize_selected_table_alter(
            TableRef::new("users"),
            &[
                SchemaChange::ColumnRenamed {
                    from: "name".to_string(),
                    to: "full_name".to_string(),
                },
                SchemaChange::NullabilityChanged {
                    column: "full_name".to_string(),
                    before: true,
                    after: false,
                },
            ],
        )
        .expect("a rename next to an alteration of the renamed column must normalize");

        assert_eq!(
            request.operations,
            vec![
                TableAlterOperation::AlterColumn {
                    name: "full_name".to_string(),
                    new_type: None,
                    nullable: Some(false),
                    default: None,
                },
                TableAlterOperation::RenameColumn {
                    from: "name".to_string(),
                    to: "full_name".to_string(),
                },
            ]
        );
        assert_eq!(request.expected_before[0].name, "full_name");
    }

    #[test]
    fn selected_delta_normalizer_keeps_absent_default_distinct_from_sql_null_and_drop() {
        let absent_default = normalize_selected_table_alter(
            TableRef::new("users"),
            &[SchemaChange::DefaultChanged {
                column: "status".to_string(),
                before: Some("NULL".to_string()),
                after: None,
            }],
        )
        .expect("dropping a default should normalize");
        let explicit_null = normalize_selected_table_alter(
            TableRef::new("users"),
            &[SchemaChange::DefaultChanged {
                column: "status".to_string(),
                before: None,
                after: Some("NULL".to_string()),
            }],
        )
        .expect("an explicit SQL NULL default should normalize");

        assert_eq!(
            absent_default.operations,
            vec![TableAlterOperation::AlterColumn {
                name: "status".to_string(),
                new_type: None,
                nullable: None,
                default: Some(OwnedDefaultSpec::Drop),
            }]
        );
        assert_eq!(
            absent_default.expected_before[0].default,
            Some(Some("NULL".to_string()))
        );
        assert_eq!(
            explicit_null.operations[0],
            TableAlterOperation::AlterColumn {
                name: "status".to_string(),
                new_type: None,
                nullable: None,
                default: Some(OwnedDefaultSpec::Set("NULL".to_string())),
            }
        );
        assert_eq!(explicit_null.expected_before[0].default, Some(None));
    }

    #[test]
    fn no_changes_returns_empty() {
        let table = make_table(vec![col("id", "integer", false, true)]);
        assert!(diff_table_info(&table, &table).is_empty());
    }

    #[test]
    fn column_added_detected() {
        let before = make_table(vec![col("id", "integer", false, true)]);
        let after = make_table(vec![
            col("id", "integer", false, true),
            col("email", "text", false, false),
        ]);
        let changes = diff_table_info(&before, &after);
        assert!(
            changes
                .iter()
                .any(|c| matches!(c, SchemaChange::ColumnAdded(s) if s.name == "email"))
        );
    }

    #[test]
    fn column_removed_detected() {
        let before = make_table(vec![
            col("id", "integer", false, true),
            col("email", "text", false, false),
        ]);
        let after = make_table(vec![col("id", "integer", false, true)]);
        let changes = diff_table_info(&before, &after);
        assert!(
            changes
                .iter()
                .any(|c| matches!(c, SchemaChange::ColumnRemoved(s) if s.name == "email"))
        );
    }

    #[test]
    fn column_type_changed_detected() {
        let before = make_table(vec![col("id", "integer", false, true)]);
        let after = make_table(vec![col("id", "bigint", false, true)]);
        let changes = diff_table_info(&before, &after);
        assert!(changes.iter().any(|c| matches!(
            c,
            SchemaChange::ColumnTypeChanged { before, after }
            if before.type_name == "integer" && after.type_name == "bigint"
        )));
    }

    #[test]
    fn nullability_changed_detected() {
        let before = make_table(vec![col("email", "text", true, false)]);
        let after = make_table(vec![col("email", "text", false, false)]);
        let changes = diff_table_info(&before, &after);
        assert!(changes.iter().any(|c| matches!(
            c,
            SchemaChange::NullabilityChanged { column, before: b, after: a }
            if column == "email" && *b && !*a
        )));
    }

    #[test]
    fn combined_type_and_nullability_change_emits_both() {
        let before = make_table(vec![col("age", "text", true, false)]);
        let after = make_table(vec![col("age", "bigint", false, false)]);
        let changes = diff_table_info(&before, &after);

        assert!(
            changes.iter().any(|c| matches!(
                c,
                SchemaChange::ColumnTypeChanged { before, after }
                if before.type_name == "text" && after.type_name == "bigint"
            )),
            "expected a type change, got {changes:?}"
        );
        assert!(
            changes.iter().any(|c| matches!(
                c,
                SchemaChange::NullabilityChanged { column, before: b, after: a }
                if column == "age" && *b && !*a
            )),
            "expected the NOT NULL delta to survive alongside the type change, got {changes:?}"
        );
    }

    #[test]
    fn combined_type_and_default_change_emits_both() {
        let before = make_table(vec![col_with_default("age", "text", false, false, None)]);
        let after = make_table(vec![col_with_default(
            "age",
            "bigint",
            false,
            false,
            Some("0"),
        )]);
        let changes = diff_table_info(&before, &after);

        assert!(
            changes
                .iter()
                .any(|c| matches!(c, SchemaChange::ColumnTypeChanged { .. }))
        );
        assert!(changes.iter().any(|c| matches!(
            c,
            SchemaChange::DefaultChanged { column, after, .. }
            if column == "age" && after.as_deref() == Some("0")
        )));
    }

    #[test]
    fn combined_type_nullability_and_default_change_emits_all_three() {
        let before = make_table(vec![col_with_default("age", "text", true, false, None)]);
        let after = make_table(vec![col_with_default(
            "age",
            "bigint",
            false,
            false,
            Some("0"),
        )]);
        let changes = diff_table_info(&before, &after);

        assert!(
            changes
                .iter()
                .any(|c| matches!(c, SchemaChange::ColumnTypeChanged { .. })),
            "missing type change: {changes:?}"
        );
        assert!(
            changes
                .iter()
                .any(|c| matches!(c, SchemaChange::NullabilityChanged { .. })),
            "missing nullability change: {changes:?}"
        );
        assert!(
            changes
                .iter()
                .any(|c| matches!(c, SchemaChange::DefaultChanged { .. })),
            "missing default change: {changes:?}"
        );
    }

    #[test]
    fn primary_key_changed_detected() {
        let before = make_table(vec![
            col("id", "integer", false, true),
            col("name", "text", false, false),
        ]);
        let after = make_table(vec![
            col("id", "integer", false, false),
            col("name", "text", false, true),
        ]);
        let changes = diff_table_info(&before, &after);
        assert!(
            changes
                .iter()
                .any(|c| matches!(c, SchemaChange::PrimaryKeyChanged { .. }))
        );
    }

    #[test]
    fn foreign_key_added_detected() {
        let mut before = make_table(vec![col("id", "integer", false, true)]);
        before.foreign_keys = Some(Vec::new());
        let mut after = before.clone();
        after.foreign_keys = Some(vec![ForeignKeyInfo {
            name: "fk_org".to_string(),
            columns: vec!["org_id".to_string()],
            referenced_table: "orgs".to_string(),
            referenced_schema: None,
            referenced_columns: vec!["id".to_string()],
            on_delete: None,
            on_update: None,
        }]);
        let changes = diff_table_info(&before, &after);
        assert!(
            changes
                .iter()
                .any(|c| matches!(c, SchemaChange::ForeignKeyAdded(_)))
        );
    }

    #[test]
    fn foreign_key_set_reordered_is_not_reported_as_changed() {
        let fk_org = ForeignKeyInfo {
            name: "fk_org".to_string(),
            columns: vec!["org_id".to_string()],
            referenced_table: "orgs".to_string(),
            referenced_schema: None,
            referenced_columns: vec!["id".to_string()],
            on_delete: None,
            on_update: None,
        };
        let fk_team = ForeignKeyInfo {
            name: "fk_team".to_string(),
            columns: vec!["team_id".to_string()],
            referenced_table: "teams".to_string(),
            referenced_schema: None,
            referenced_columns: vec!["id".to_string()],
            on_delete: None,
            on_update: None,
        };

        let mut before = make_table(vec![col("id", "integer", false, true)]);
        before.foreign_keys = Some(vec![fk_org.clone(), fk_team.clone()]);

        let mut after = before.clone();
        after.foreign_keys = Some(vec![fk_team, fk_org]);

        let changes = diff_table_info(&before, &after);
        assert!(
            !changes.iter().any(|c| matches!(
                c,
                SchemaChange::ForeignKeyAdded(_)
                    | SchemaChange::ForeignKeyRemoved(_)
                    | SchemaChange::ForeignKeyModified { .. }
            )),
            "same FK set in a different order must not report a foreign key change, got {changes:?}"
        );
    }

    #[test]
    fn default_value_changed_detected() {
        let before = make_table(vec![col_with_default("status", "text", false, false, None)]);
        let after = make_table(vec![col_with_default(
            "status",
            "text",
            false,
            false,
            Some("'active'"),
        )]);
        let changes = diff_table_info(&before, &after);
        assert!(changes.iter().any(|c| matches!(
            c,
            SchemaChange::DefaultChanged { column, before: b, after: a }
            if column == "status" && b.is_none() && a.as_deref() == Some("'active'")
        )));
    }

    #[test]
    fn index_added_detected() {
        let before = make_table_with_indexes(vec![col("id", "integer", false, true)], vec![]);
        let after = make_table_with_indexes(
            vec![col("id", "integer", false, true)],
            vec![index("idx_users_email", &["email"], true, false)],
        );
        let changes = diff_table_info(&before, &after);
        assert!(changes.iter().any(|c| matches!(
            c,
            SchemaChange::IndexAdded(snapshot) if snapshot.name == "idx_users_email"
        )));
    }

    #[test]
    fn index_removed_detected() {
        let before = make_table_with_indexes(
            vec![col("id", "integer", false, true)],
            vec![index("idx_users_email", &["email"], true, false)],
        );
        let after = make_table_with_indexes(vec![col("id", "integer", false, true)], vec![]);
        let changes = diff_table_info(&before, &after);
        assert!(changes.iter().any(|c| matches!(
            c,
            SchemaChange::IndexRemoved(snapshot) if snapshot.name == "idx_users_email"
        )));
    }

    #[test]
    fn primary_key_index_excluded_from_index_diff() {
        let before = make_table_with_indexes(vec![col("id", "integer", false, true)], vec![]);
        let after = make_table_with_indexes(
            vec![col("id", "integer", false, true)],
            vec![index("users_pkey", &["id"], true, true)],
        );
        let changes = diff_table_info(&before, &after);
        assert!(
            !changes
                .iter()
                .any(|c| matches!(c, SchemaChange::IndexAdded(_)))
        );
    }

    #[test]
    fn diff_schema_identical_schemas_yield_empty_diff() {
        let before = make_table(vec![col("id", "integer", false, true)]);
        let after = make_table(vec![col("id", "integer", false, true)]);
        assert!(diff_schema(&[before], &[after]).is_empty());
    }

    #[test]
    fn diff_schema_table_added_detected() {
        let before = vec![make_table_named(
            "users",
            Some("public"),
            vec![col("id", "integer", false, true)],
        )];
        let after = vec![
            before[0].clone(),
            make_table_named(
                "orders",
                Some("public"),
                vec![col("id", "integer", false, true)],
            ),
        ];
        let changes = diff_schema(&before, &after);
        assert!(
            changes
                .iter()
                .any(|c| matches!(c, TableChange::TableAdded(t) if t.name == "orders"))
        );
    }

    #[test]
    fn diff_schema_table_removed_detected() {
        let users = make_table_named(
            "users",
            Some("public"),
            vec![col("id", "integer", false, true)],
        );
        let orders = make_table_named(
            "orders",
            Some("public"),
            vec![col("id", "integer", false, true)],
        );
        let before = vec![users.clone(), orders];
        let after = vec![users];
        let changes = diff_schema(&before, &after);
        assert!(changes.iter().any(|c| matches!(
            c,
            TableChange::TableRemoved(table_ref) if table_ref.name == "orders"
        )));
    }

    #[test]
    fn diff_schema_table_modified_reports_risked_changes() {
        use dbflux_policy::ExecutionClassification;

        let before = vec![make_table_named(
            "users",
            Some("public"),
            vec![col("id", "integer", false, true)],
        )];
        let after = vec![make_table_named(
            "users",
            Some("public"),
            vec![
                col("id", "integer", false, true),
                col("email", "text", true, false),
            ],
        )];
        let changes = diff_schema(&before, &after);
        let modified = changes
            .iter()
            .find_map(|c| match c {
                TableChange::TableModified { table, changes } if table.name == "users" => {
                    Some(changes)
                }
                _ => None,
            })
            .expect("expected a TableModified entry for users");

        assert!(modified.iter().any(|risked| matches!(
            &risked.change,
            SchemaChange::ColumnAdded(col) if col.name == "email"
        ) && risked.risk
            == ExecutionClassification::AdminSafe));
    }

    #[test]
    fn diff_schema_rename_is_drop_plus_add() {
        let before = vec![make_table_named(
            "legacy_users",
            Some("public"),
            vec![col("id", "integer", false, true)],
        )];
        let after = vec![make_table_named(
            "users",
            Some("public"),
            vec![col("id", "integer", false, true)],
        )];
        let changes = diff_schema(&before, &after);
        assert!(changes.iter().any(
            |c| matches!(c, TableChange::TableRemoved(table_ref) if table_ref.name == "legacy_users")
        ));
        assert!(
            changes
                .iter()
                .any(|c| matches!(c, TableChange::TableAdded(t) if t.name == "users"))
        );
    }

    #[test]
    fn classify_table_added_is_admin_safe() {
        use dbflux_policy::ExecutionClassification;

        assert_eq!(classify_table_added(), ExecutionClassification::AdminSafe);
    }

    #[test]
    fn classify_table_removed_is_admin_destructive() {
        use dbflux_policy::ExecutionClassification;

        assert_eq!(
            classify_table_removed(),
            ExecutionClassification::AdminDestructive
        );
    }

    fn renames(pairs: &[(&str, &str)]) -> ColumnRenames {
        let mut map = ColumnRenames::new();
        for (from, to) in pairs {
            map.insert(*from, *to);
        }
        map
    }

    #[test]
    fn rename_emits_column_renamed_not_drop_plus_add() {
        let before = make_table(vec![
            col("id", "integer", false, true),
            col("name", "text", true, false),
        ]);
        let after = make_table(vec![
            col("id", "integer", false, true),
            col("full_name", "text", true, false),
        ]);

        let changes =
            diff_table_info_with_renames(&before, &after, &renames(&[("name", "full_name")]))
                .expect("a valid rename map should diff");

        assert_eq!(changes.len(), 1);
        assert!(matches!(
            &changes[0],
            SchemaChange::ColumnRenamed { from, to } if from == "name" && to == "full_name"
        ));
    }

    #[test]
    fn rename_with_type_change_reports_type_change_under_new_name() {
        let before = make_table(vec![col("name", "text", true, false)]);
        let after = make_table(vec![col("full_name", "varchar(80)", false, false)]);

        let changes =
            diff_table_info_with_renames(&before, &after, &renames(&[("name", "full_name")]))
                .expect("a valid rename map should diff");

        assert!(matches!(&changes[0], SchemaChange::ColumnRenamed { .. }));
        assert!(changes.iter().any(|c| matches!(
            c,
            SchemaChange::ColumnTypeChanged { before, after }
                if before.name == "name" && after.name == "full_name"
        )));
        assert!(changes.iter().any(|c| matches!(
            c,
            SchemaChange::NullabilityChanged { column, .. } if column == "full_name"
        )));
        assert!(!changes.iter().any(|c| matches!(
            c,
            SchemaChange::ColumnAdded(_) | SchemaChange::ColumnRemoved(_)
        )));
    }

    #[test]
    fn rename_with_default_change_reports_default_under_new_name() {
        let before = make_table(vec![col("name", "text", true, false)]);
        let after = make_table(vec![col_with_default(
            "full_name",
            "text",
            true,
            false,
            Some("'x'"),
        )]);

        let changes =
            diff_table_info_with_renames(&before, &after, &renames(&[("name", "full_name")]))
                .expect("a valid rename map should diff");

        assert!(changes.iter().any(|c| matches!(
            c,
            SchemaChange::DefaultChanged { column, .. } if column == "full_name"
        )));
    }

    #[test]
    fn renaming_a_primary_key_column_is_not_a_primary_key_change() {
        let before = make_table(vec![
            col("id", "integer", false, true),
            col("a", "text", true, false),
        ]);
        let after = make_table(vec![
            col("user_id", "integer", false, true),
            col("a", "text", true, false),
        ]);

        let changes = diff_table_info_with_renames(&before, &after, &renames(&[("id", "user_id")]))
            .expect("a valid rename map should diff");

        assert_eq!(changes.len(), 1);
        assert!(matches!(&changes[0], SchemaChange::ColumnRenamed { .. }));
    }

    #[test]
    fn real_primary_key_change_is_still_reported_with_a_rename() {
        let before = make_table(vec![
            col("id", "integer", false, true),
            col("a", "text", false, false),
        ]);
        let after = make_table(vec![
            col("user_id", "integer", false, false),
            col("a", "text", false, true),
        ]);

        let changes = diff_table_info_with_renames(&before, &after, &renames(&[("id", "user_id")]))
            .expect("a valid rename map should diff");

        assert!(changes.iter().any(|c| matches!(
            c,
            SchemaChange::PrimaryKeyChanged { before, after, .. }
                if before == &["id".to_string()] && after == &["a".to_string()]
        )));
    }

    #[test]
    fn invalid_rename_maps_are_rejected_with_a_reason() {
        let before = make_table(vec![
            col("a", "text", true, false),
            col("b", "text", true, false),
        ]);
        let after = make_table(vec![
            col("c", "text", true, false),
            col("b", "text", true, false),
        ]);

        let missing_source =
            diff_table_info_with_renames(&before, &after, &renames(&[("zzz", "c")]))
                .expect_err("unknown source column must be rejected");
        assert_eq!(
            missing_source,
            ColumnRenameError::SourceColumnMissing { from: "zzz".into() }
        );
        assert!(missing_source.to_string().contains("zzz"));

        let missing_target =
            diff_table_info_with_renames(&before, &after, &renames(&[("a", "nope")]))
                .expect_err("unknown target column must be rejected");
        assert_eq!(
            missing_target,
            ColumnRenameError::TargetColumnMissing {
                from: "a".into(),
                to: "nope".into()
            }
        );

        let collides = diff_table_info_with_renames(&before, &after, &renames(&[("a", "b")]))
            .expect_err("renaming onto an existing column must be rejected");
        assert_eq!(
            collides,
            ColumnRenameError::DuplicateTarget { to: "b".into() }
        );

        let duplicate = diff_table_info_with_renames(
            &before,
            &make_table(vec![col("c", "text", true, false)]),
            &renames(&[("a", "c"), ("b", "c")]),
        )
        .expect_err("two columns renamed to one target must be rejected");
        assert_eq!(
            duplicate,
            ColumnRenameError::DuplicateTarget { to: "c".into() }
        );
    }

    #[test]
    fn empty_rename_map_matches_the_name_based_diff() {
        let before = make_table(vec![col("name", "text", true, false)]);
        let after = make_table(vec![col("full_name", "text", true, false)]);

        let changes = diff_table_info_with_renames(&before, &after, &ColumnRenames::new())
            .expect("an empty map is always valid");

        assert!(
            changes
                .iter()
                .any(|c| matches!(c, SchemaChange::ColumnRemoved(_)))
        );
        assert!(
            changes
                .iter()
                .any(|c| matches!(c, SchemaChange::ColumnAdded(_)))
        );
        assert_eq!(changes.len(), diff_table_info(&before, &after).len());
    }

    #[test]
    fn diff_schema_with_renames_classifies_rename_as_admin() {
        use dbflux_policy::ExecutionClassification;

        let before = vec![make_table(vec![col("name", "text", true, false)])];
        let after = vec![make_table(vec![col("full_name", "text", true, false)])];
        let mut schema_renames = SchemaRenames::new();
        schema_renames.insert(
            TableRef {
                schema: Some("public".to_string()),
                name: "users".to_string(),
            },
            renames(&[("name", "full_name")]),
        );

        let changes = diff_schema_with_renames(&before, &after, &schema_renames)
            .expect("a valid rename map should diff");

        let [TableChange::TableModified { changes, .. }] = changes.as_slice() else {
            panic!("expected one modified table");
        };
        assert_eq!(changes.len(), 1);
        assert!(matches!(
            changes[0].change,
            SchemaChange::ColumnRenamed { .. }
        ));
        assert_eq!(changes[0].risk, ExecutionClassification::Admin);
    }

    #[test]
    fn diff_schema_with_renames_rejects_renames_for_an_unknown_table() {
        let before = vec![make_table(vec![col("name", "text", true, false)])];
        let after = before.clone();
        let mut schema_renames = SchemaRenames::new();
        schema_renames.insert(TableRef::new("ghost"), renames(&[("a", "b")]));

        let error = diff_schema_with_renames(&before, &after, &schema_renames)
            .expect_err("renames for a table absent from the diff must be rejected");

        assert!(error.to_string().contains("ghost"));
    }
}
