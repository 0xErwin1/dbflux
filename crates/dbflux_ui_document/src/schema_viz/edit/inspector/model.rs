//! What the inspector lists for the selected table: its columns and
//! constraints as the designer's desired state has them, with the markers the
//! schema diff reports. Nothing here compares schemas; the markers come from
//! [`EditSummary`](super::super::EditSummary).

use dbflux_core::{ColumnInfo, ConstraintKind, ForeignKeyInfo, IndexData, TableInfo, TableRef};
use dbflux_schema_viz::designer::{PendingMarker, SchemaDesigner};

use super::super::EditSummary;
use super::state::RowTarget;

/// The kind of a row of the constraints list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::schema_viz) enum ConstraintClass {
    PrimaryKey,
    ForeignKey,
    Unique,
    Check,
}

impl ConstraintClass {
    pub(in crate::schema_viz) fn label(self) -> String {
        match self {
            Self::PrimaryKey => {
                dbflux_i18n::t!("document.schema_viz.edit.inspector.kind.primary_key")
            }
            Self::ForeignKey => {
                dbflux_i18n::t!("document.schema_viz.edit.inspector.kind.foreign_key")
            }
            Self::Unique => dbflux_i18n::t!("document.schema_viz.edit.inspector.kind.unique"),
            Self::Check => dbflux_i18n::t!("document.schema_viz.edit.inspector.kind.check"),
        }
    }

    pub(in crate::schema_viz) fn slug(self) -> &'static str {
        match self {
            Self::PrimaryKey => "pk",
            Self::ForeignKey => "fk",
            Self::Unique => "unique",
            Self::Check => "check",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::schema_viz) struct ColumnRow {
    pub(in crate::schema_viz) name: String,
    pub(in crate::schema_viz) type_name: String,
    pub(in crate::schema_viz) nullable: bool,
    pub(in crate::schema_viz) default: Option<String>,
    /// 1-based position in the primary key, in declared order.
    pub(in crate::schema_viz) key_position: Option<usize>,
    pub(in crate::schema_viz) markers: Vec<PendingMarker>,
    pub(in crate::schema_viz) renamed_from: Option<String>,
    /// The column is dropped by the pending changes; the row only offers
    /// Revert.
    pub(in crate::schema_viz) dropped: bool,
    /// Added in this changeset, or part of a table created in it.
    pub(in crate::schema_viz) is_new: bool,
    /// The reason shown under the row, as a sentence: why the desired state is
    /// invalid at this column (a foreign key over it no longer matches its
    /// target), or why the designer refused the last drop of it.
    pub(in crate::schema_viz) issue: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::schema_viz) struct ConstraintRow {
    pub(in crate::schema_viz) class: ConstraintClass,
    pub(in crate::schema_viz) name: String,
    /// `customer_id → customers (id) · ON DELETE RESTRICT`.
    pub(in crate::schema_viz) detail: String,
    pub(in crate::schema_viz) marker: Option<PendingMarker>,
    /// How the constraint read before a change, for a modified one.
    pub(in crate::schema_viz) was: Option<String>,
    /// Name before the change, for a modified one.
    pub(in crate::schema_viz) before_name: Option<String>,
    /// The reason shown under the row, as a sentence: why the constraint no
    /// longer holds, or why the designer refused the last drop of it.
    pub(in crate::schema_viz) issue: Option<String>,
}

impl ConstraintRow {
    pub(in crate::schema_viz) fn dropped(&self) -> bool {
        self.marker == Some(PendingMarker::Dropped)
    }
}

/// A row of the inspector, by position: the columns first, then the
/// constraints.
#[derive(Debug, Clone, Copy)]
pub(in crate::schema_viz) enum RowRef<'a> {
    Column(&'a ColumnRow),
    Constraint(&'a ConstraintRow),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::schema_viz) struct TableModel {
    pub(in crate::schema_viz) table: TableRef,
    pub(in crate::schema_viz) is_new_table: bool,
    pub(in crate::schema_viz) columns: Vec<ColumnRow>,
    pub(in crate::schema_viz) constraints: Vec<ConstraintRow>,
    pub(in crate::schema_viz) changes: usize,
}

impl TableModel {
    /// The columns the table has once the pending changes are applied: the
    /// ones a change drops are still listed, struck through, but are not
    /// counted. The header and the section badge both say this number.
    pub(in crate::schema_viz) fn live_column_count(&self) -> usize {
        self.columns.iter().filter(|column| !column.dropped).count()
    }

    /// The constraints the table has once the pending changes are applied.
    pub(in crate::schema_viz) fn live_constraint_count(&self) -> usize {
        self.constraints.iter().filter(|row| !row.dropped()).count()
    }

    /// Shows `message` under the row `target` names, in place of a problem the
    /// row had: a refusal is the newer thing the user is looking at.
    pub(in crate::schema_viz) fn show_refusal(&mut self, target: &RowTarget, message: &str) {
        match target {
            RowTarget::Column(name) => {
                if let Some(column) = self.columns.iter_mut().find(|row| &row.name == name) {
                    column.issue = Some(message.to_owned());
                }
            }
            RowTarget::Constraint(class, name) => {
                if let Some(row) = self
                    .constraints
                    .iter_mut()
                    .find(|row| row.class == *class && &row.name == name)
                {
                    row.issue = Some(message.to_owned());
                }
            }
        }
    }

    pub(in crate::schema_viz) fn row_count(&self) -> usize {
        self.columns.len() + self.constraints.len()
    }

    pub(in crate::schema_viz) fn row(&self, index: usize) -> Option<RowRef<'_>> {
        match self.columns.get(index) {
            Some(column) => Some(RowRef::Column(column)),
            None => self
                .constraints
                .get(index - self.columns.len())
                .map(RowRef::Constraint),
        }
    }

    pub(in crate::schema_viz) fn column(&self, name: &str) -> Option<&ColumnRow> {
        self.columns.iter().find(|column| column.name == name)
    }

    pub(in crate::schema_viz) fn constraint(
        &self,
        class: ConstraintClass,
        name: &str,
    ) -> Option<&ConstraintRow> {
        self.constraints
            .iter()
            .find(|row| row.class == class && row.name == name)
    }

    pub(in crate::schema_viz) fn build(
        designer: &SchemaDesigner,
        summary: &EditSummary,
        table: &TableRef,
    ) -> Option<Self> {
        let desired = designer
            .desired_tables()
            .into_iter()
            .find(|candidate| candidate.schema == table.schema && candidate.name == table.name)?;
        let before = designer
            .before()
            .iter()
            .find(|candidate| candidate.schema == table.schema && candidate.name == table.name);
        let is_new_table = designer.is_new_table(table);

        let desired_columns = desired.columns.clone().unwrap_or_default();
        let key_order: Vec<&str> = desired_columns
            .iter()
            .filter(|column| column.is_primary_key)
            .map(|column| column.name.as_str())
            .collect();

        let mut columns: Vec<ColumnRow> = desired_columns
            .iter()
            .map(|column| {
                let markers = summary.markers.column(table, &column.name);
                ColumnRow {
                    name: column.name.clone(),
                    type_name: column.type_name.clone(),
                    nullable: column.nullable,
                    default: column.default_value.clone(),
                    key_position: key_order
                        .iter()
                        .position(|name| *name == column.name)
                        .map(|position| position + 1),
                    is_new: is_new_table || markers.contains(&PendingMarker::New),
                    markers,
                    renamed_from: summary
                        .renamed_from(table, &column.name)
                        .map(str::to_string),
                    dropped: false,
                    issue: summary
                        .column_issue(table, &column.name)
                        .map(str::to_string),
                }
            })
            .collect();

        let before_columns = before
            .and_then(|info| info.columns.as_deref())
            .unwrap_or(&[]);
        for name in summary.markers.dropped_columns(table) {
            if let Some(original) = before_columns.iter().find(|column| column.name == name) {
                columns.push(dropped_column(original));
            }
        }

        Some(Self {
            table: table.clone(),
            is_new_table,
            columns,
            constraints: constraint_rows(&desired, before, summary, table),
            changes: summary.changes_in(table),
        })
    }
}

fn dropped_column(original: &ColumnInfo) -> ColumnRow {
    ColumnRow {
        name: original.name.clone(),
        type_name: original.type_name.clone(),
        nullable: original.nullable,
        default: original.default_value.clone(),
        key_position: None,
        markers: vec![PendingMarker::Dropped],
        renamed_from: None,
        dropped: true,
        is_new: false,
        issue: None,
    }
}

pub(in crate::schema_viz) fn foreign_key_detail(
    columns: &[String],
    referenced: &str,
    referenced_columns: &[String],
    on_delete: Option<&str>,
) -> String {
    format!(
        "{} \u{2192} {} ({}) \u{b7} ON DELETE {}",
        columns.join(", "),
        referenced,
        referenced_columns.join(", "),
        on_delete.unwrap_or("NO ACTION"),
    )
}

fn foreign_key_row_detail(key: &ForeignKeyInfo) -> String {
    foreign_key_detail(
        &key.columns,
        &key.referenced_table,
        &key.referenced_columns,
        key.on_delete.as_deref(),
    )
}

fn primary_key_name(info: &TableInfo) -> String {
    if let Some(IndexData::Relational(indexes)) = &info.indexes
        && let Some(index) = indexes.iter().find(|index| index.is_primary)
    {
        return index.name.clone();
    }
    format!("{}_pkey", info.name)
}

#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn constraint_rows(
    desired: &TableInfo,
    before: Option<&TableInfo>,
    summary: &EditSummary,
    table: &TableRef,
) -> Vec<ConstraintRow> {
    let mut rows = Vec::new();
    let marked = |class: ConstraintClass, name: &str| {
        summary
            .constraint_mark(table, class, name)
            .map(|mark| (mark.marker, mark.before_name))
    };

    let key_columns: Vec<String> = desired
        .columns
        .iter()
        .flatten()
        .filter(|column| column.is_primary_key)
        .map(|column| column.name.clone())
        .collect();
    let before_key: Vec<String> = before
        .and_then(|info| info.columns.as_ref())
        .into_iter()
        .flatten()
        .filter(|column| column.is_primary_key)
        .map(|column| column.name.clone())
        .collect();
    let key_name = before
        .map(primary_key_name)
        .unwrap_or_else(|| primary_key_name(desired));
    if !key_columns.is_empty() {
        let mark = marked(ConstraintClass::PrimaryKey, "");
        rows.push(ConstraintRow {
            class: ConstraintClass::PrimaryKey,
            name: key_name.clone(),
            detail: key_columns.join(", "),
            was: mark
                .as_ref()
                .filter(|(marker, _)| *marker == PendingMarker::Changed)
                .map(|_| before_key.join(", ")),
            marker: mark.map(|(marker, _)| marker),
            before_name: None,
            issue: None,
        });
    }

    for key in desired.foreign_keys.iter().flatten() {
        let mark = marked(ConstraintClass::ForeignKey, &key.name);
        let was = mark
            .as_ref()
            .and_then(|(_, before_name)| before_name.as_ref())
            .and_then(|name| {
                before
                    .and_then(|info| info.foreign_keys.as_ref())
                    .and_then(|keys| keys.iter().find(|candidate| &candidate.name == name))
            })
            .map(foreign_key_row_detail);
        rows.push(ConstraintRow {
            class: ConstraintClass::ForeignKey,
            name: key.name.clone(),
            detail: foreign_key_row_detail(key),
            was,
            before_name: mark.as_ref().and_then(|(_, name)| name.clone()),
            marker: mark.map(|(marker, _)| marker),
            issue: summary
                .constraint_issue(table, &key.name)
                .map(str::to_string),
        });
    }

    for (kind, class) in [
        (ConstraintKind::Unique, ConstraintClass::Unique),
        (ConstraintKind::Check, ConstraintClass::Check),
    ] {
        let originals = before.and_then(|info| info.constraints.as_ref());
        for constraint in desired
            .constraints
            .iter()
            .flatten()
            .filter(|constraint| constraint.kind == kind)
        {
            let mark = marked(class, &constraint.name);
            let detail_of = |columns: &[String], clause: Option<&str>| match class {
                ConstraintClass::Check => clause.unwrap_or_default().to_string(),
                _ => columns.join(", "),
            };
            let was = mark
                .as_ref()
                .and_then(|(_, before_name)| before_name.as_ref())
                .and_then(|name| {
                    originals.and_then(|list| {
                        list.iter()
                            .find(|candidate| candidate.kind == kind && &candidate.name == name)
                    })
                })
                .map(|original| detail_of(&original.columns, original.check_clause.as_deref()));
            rows.push(ConstraintRow {
                class,
                name: constraint.name.clone(),
                detail: detail_of(&constraint.columns, constraint.check_clause.as_deref()),
                was,
                before_name: mark.as_ref().and_then(|(_, name)| name.clone()),
                marker: mark.map(|(marker, _)| marker),
                issue: None,
            });
        }
    }

    for (class, name) in summary.dropped_constraints(table) {
        let dropped = match class {
            ConstraintClass::PrimaryKey => Some((key_name.clone(), before_key.join(", "))),
            ConstraintClass::ForeignKey => before
                .and_then(|info| info.foreign_keys.as_ref())
                .and_then(|keys| keys.iter().find(|key| key.name == name))
                .map(|key| (key.name.clone(), foreign_key_row_detail(key))),
            ConstraintClass::Unique | ConstraintClass::Check => before
                .and_then(|info| info.constraints.as_ref())
                .and_then(|list| list.iter().find(|candidate| candidate.name == name))
                .map(|original| {
                    let detail = if class == ConstraintClass::Check {
                        original.check_clause.clone().unwrap_or_default()
                    } else {
                        original.columns.join(", ")
                    };
                    (original.name.clone(), detail)
                }),
        };
        if let Some((name, detail)) = dropped {
            rows.push(ConstraintRow {
                class,
                name,
                detail,
                marker: Some(PendingMarker::Dropped),
                was: None,
                before_name: None,
                issue: None,
            });
        }
    }

    rows
}
