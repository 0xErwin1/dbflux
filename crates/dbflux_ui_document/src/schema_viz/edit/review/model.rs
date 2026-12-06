//! The rows of the Review panel, from a changeset analysis.
//!
//! Pure: no GPUI and no connection. Each row is one change the user staged
//! (a modified foreign key is one row carrying its drop and its add), a table
//! create or drop, a foreign key of a new table, or a foreign key the planner
//! adds around other work. Rows are numbered in the order the planner applies
//! them, and a row the driver refuses carries its reason instead of a number.

use std::collections::HashMap;

use dbflux_core::{
    ExecutionClassification, ForeignKeySnapshot, SchemaChange, StepPart, StepSource, TableChange,
    TableRef, classify_table_added, classify_table_removed,
};

use crate::schema_diff::apply::ExecutorError;
use crate::schema_diff::apply_session::{ManagedPreview, with_driver_plan_notes};
use crate::schema_diff::changeset::ChangesetAnalysis;
use crate::schema_diff::diff_source::RiskBadge;
use crate::schema_viz::edit::inspector::ConstraintClass;
use crate::schema_viz::edit::review::text::says_table_is_rebuilt;

/// A statement as it is shown: terminated by exactly one `;`, whether or not
/// the generator already ended it with one.
pub(in crate::schema_viz) fn terminated(statement: &str) -> String {
    let trimmed = statement.trim_end();
    if trimmed.ends_with(';') {
        trimmed.to_owned()
    } else {
        format!("{trimmed};")
    }
}

/// "Rebuild table orders · 5 statements (illustrative)": what a row says about
/// the plan the driver runs itself, in place of the plan.
pub(in crate::schema_viz) fn driver_plan_summary(table: &str, steps: usize) -> String {
    let key = if steps == 1 {
        "document.schema_viz.edit.review.driver_plan.summary.one"
    } else {
        "document.schema_viz.edit.review.driver_plan.summary.many"
    };
    dbflux_i18n::t!(key, table = table, count = steps)
}

/// The preview the confirmation shows: the statements that run as written,
/// then one comment line for each table the driver rebuilds through its own
/// planner, whose steps are illustrative and stay in the Review.
pub(in crate::schema_viz) fn confirm_preview(executable: &str, model: &ReviewModel) -> String {
    let plans: Vec<(String, usize)> = model
        .driver_plans()
        .into_iter()
        .map(|(table, steps)| (model.table_label(&table), steps))
        .collect();
    with_driver_plan_notes(executable, &plans)
}

/// A statement for display on one line: every run of whitespace, line breaks
/// included, becomes one space. It is for reading only; what runs is unchanged.
pub(in crate::schema_viz) fn single_line(statement: &str) -> String {
    statement.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// What a row points at in the inspector of its table: the change a user
/// follows from the Review to where it was made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::schema_viz) enum ReviewTarget {
    /// The table itself: its header and name.
    Table,
    Column(String),
    /// A constraint of the class; `None` names the table's only one of that
    /// class (a primary key has no name of its own in the diff).
    Constraint(ConstraintClass, Option<String>),
}

impl ReviewTarget {
    fn of(change: &SchemaChange) -> Self {
        let constraint = |class, name: &str| Self::Constraint(class, Some(name.to_owned()));
        match change {
            SchemaChange::ColumnAdded(column) | SchemaChange::ColumnRemoved(column) => {
                Self::Column(column.name.clone())
            }
            SchemaChange::ColumnRenamed { to, .. } => Self::Column(to.clone()),
            SchemaChange::ColumnTypeChanged { after, .. } => Self::Column(after.name.clone()),
            SchemaChange::NullabilityChanged { column, .. }
            | SchemaChange::DefaultChanged { column, .. } => Self::Column(column.clone()),
            SchemaChange::PrimaryKeyChanged { .. } => {
                Self::Constraint(ConstraintClass::PrimaryKey, None)
            }
            SchemaChange::ForeignKeyAdded(key)
            | SchemaChange::ForeignKeyRemoved(key)
            | SchemaChange::ForeignKeyModified { after: key, .. } => {
                constraint(ConstraintClass::ForeignKey, &key.name)
            }
            SchemaChange::UniqueAdded(unique)
            | SchemaChange::UniqueRemoved(unique)
            | SchemaChange::UniqueModified { after: unique, .. } => {
                constraint(ConstraintClass::Unique, &unique.name)
            }
            SchemaChange::CheckAdded(check)
            | SchemaChange::CheckRemoved(check)
            | SchemaChange::CheckModified { after: check, .. } => {
                constraint(ConstraintClass::Check, &check.name)
            }
            SchemaChange::IndexAdded(_) | SchemaChange::IndexRemoved(_) => Self::Table,
        }
    }
}

/// How the model words what it shows, and what the planner says about it.
#[derive(Debug, Clone, Default)]
pub(in crate::schema_viz) struct ReviewOptions {
    /// Table names carry their schema. False for a diagram whose tables all
    /// live in one schema, as on the canvas.
    pub(in crate::schema_viz) show_schema: bool,
    /// What the driver says about the tables it rebuilds itself; shown under
    /// the first row of each of those tables.
    /// The driver's notes of each table it rebuilds itself.
    pub(in crate::schema_viz) managed_notes: Vec<(TableRef, Vec<String>)>,
    /// The driver's own words about the plan of each table it rebuilds, kept
    /// as it said them for the plan behind the row's toggle.
    pub(in crate::schema_viz) plan_notes: Vec<(TableRef, Vec<String>)>,
}

/// A whole-table action, which marks its group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::schema_viz) enum WholeTable {
    Create,
    Drop,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::schema_viz) enum RowKind {
    /// Something the user staged.
    Staged,
    /// A foreign key the planner drops and adds again because other work in
    /// the changeset would break it. The user never staged it.
    Dependent,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::schema_viz) struct ReviewRow {
    pub(in crate::schema_viz) table: TableRef,
    pub(in crate::schema_viz) kind: RowKind,
    pub(in crate::schema_viz) whole_table: Option<WholeTable>,
    pub(in crate::schema_viz) description: String,
    pub(in crate::schema_viz) risk: ExecutionClassification,
    /// The DDL of the row, in the order it runs.
    pub(in crate::schema_viz) statements: Vec<String>,
    /// Why the driver refuses the row; such a row has no number.
    pub(in crate::schema_viz) refusal: Option<String>,
    /// The row is part of a table rebuild the driver runs as one unit; its
    /// plan is on the first row of that table.
    pub(in crate::schema_viz) shares_rebuild: bool,
    /// What the driver plans to do for a table it rebuilds itself, on the
    /// first row of that table. Its steps are illustrative lifecycle text the
    /// driver runs through its own planner, never SQL the apply submits, so
    /// they are not in `statements`.
    pub(in crate::schema_viz) driver_plan: Option<Vec<String>>,
    /// What the driver's planner says about its plan, verbatim; shown only
    /// inside the opened plan.
    pub(in crate::schema_viz) driver_plan_notes: Vec<String>,
    /// What the driver says about the table this row opens, as muted notes.
    pub(in crate::schema_viz) notes: Vec<String>,
    /// Where the change is made, in the inspector of its table.
    pub(in crate::schema_viz) target: ReviewTarget,
    /// Position in the apply order, from 1.
    pub(in crate::schema_viz) order: Option<usize>,
    table_change: usize,
}

impl ReviewRow {
    pub(in crate::schema_viz) fn badge(&self) -> RiskBadge {
        RiskBadge::from_classification(self.risk)
    }
}

/// The rows of one table, in apply order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::schema_viz) struct ReviewGroup {
    pub(in crate::schema_viz) table: TableRef,
    pub(in crate::schema_viz) whole_table: Option<WholeTable>,
    /// Indexes into [`ReviewModel::rows`].
    pub(in crate::schema_viz) rows: Vec<usize>,
}

/// Why Apply is not available.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::schema_viz) enum Blocked {
    /// A change is refused; the rest of the changeset is coherent only
    /// without it, so it has to be reverted first.
    Unsupported { count: usize, first_reason: String },
    /// The changes cannot be ordered or prepared together.
    Changeset(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(in crate::schema_viz) struct ReviewModel {
    rows: Vec<ReviewRow>,
    /// A refusal that belongs to the changeset, not to one row.
    changeset_refusal: Option<String>,
    show_schema: bool,
}

/// The risk of adding a foreign key, and of dropping one and adding it back,
/// as the shared diff classifies them. The core classifier is private; a test
/// pins these two to what the diff reports for the same key changes.
const FOREIGN_KEY_ADD_RISK: ExecutionClassification = ExecutionClassification::Admin;
const FOREIGN_KEY_REPLACEMENT_RISK: ExecutionClassification =
    ExecutionClassification::AdminDestructive;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum RowKey {
    Table(usize),
    Change(usize, usize),
    NewForeignKey(usize, usize),
    Dependent {
        schema: Option<String>,
        table: String,
        name: String,
    },
}

impl ReviewModel {
    /// `managed_previews` are the statements of each table the driver
    /// rebuilds itself; `prepare_error` is a refusal found while preparing the
    /// units, after every row was individually fine.
    pub(in crate::schema_viz) fn build(
        changes: &[TableChange],
        analysis: &ChangesetAnalysis,
        managed_previews: &[ManagedPreview],
        prepare_error: Option<&ExecutorError>,
        options: &ReviewOptions,
    ) -> Self {
        let mut builder = Builder {
            show_schema: options.show_schema,
            ..Builder::default()
        };

        for (step, outcome) in analysis.plan.steps.iter().zip(&analysis.steps) {
            let key = match &step.source {
                StepSource::CreateTable { table_change }
                | StepSource::DropTable { table_change } => RowKey::Table(*table_change),
                StepSource::Change {
                    table_change,
                    change,
                } => RowKey::Change(*table_change, *change),
                StepSource::NewTableForeignKey {
                    table_change,
                    foreign_key,
                } => RowKey::NewForeignKey(*table_change, *foreign_key),
                StepSource::DependentForeignKey(snapshot) => RowKey::Dependent {
                    schema: step.table.schema.clone(),
                    table: step.table.name.clone(),
                    name: snapshot.name.clone(),
                },
            };
            let index = builder.row_for(key, &step.table, &step.source, changes);
            if let StepSource::DependentForeignKey(_) = &step.source {
                builder.note_dependent_part(index, step.part);
            }
            if let Some(row) = builder.rows.get_mut(index) {
                match outcome {
                    Ok(statements) => row.statements.extend(statements.clone()),
                    Err(error) => {
                        row.refusal.get_or_insert_with(|| reason(error));
                    }
                }
            }
        }

        builder.add_unplanned(changes, analysis.plan_refusal.is_none());
        builder.apply_table_refusals(analysis);
        builder.attach_rebuilds(
            managed_previews,
            &options.managed_notes,
            &options.plan_notes,
        );
        builder.finish_dependent_descriptions();

        let rebuilt: Vec<&TableRef> = managed_previews.iter().map(|each| &each.table).collect();
        let mut model = Self {
            rows: in_execution_order(builder.rows, &rebuilt),
            changeset_refusal: analysis
                .plan_refusal
                .as_ref()
                .or(analysis.managed_foreign_key_refusal.as_ref())
                .or(prepare_error)
                .map(reason),
            show_schema: options.show_schema,
        };
        model.number_rows();
        model
    }

    fn number_rows(&mut self) {
        let mut next = 1;
        for row in &mut self.rows {
            row.order = if row.refusal.is_none() {
                let order = next;
                next += 1;
                Some(order)
            } else {
                None
            };
        }
        if self.changeset_refusal.is_some() && self.rows.iter().all(|row| row.statements.is_empty())
        {
            for row in &mut self.rows {
                row.order = None;
            }
        }
    }

    pub(in crate::schema_viz) fn rows(&self) -> &[ReviewRow] {
        &self.rows
    }

    pub(in crate::schema_viz) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// A table as the Review names it: with its schema only when the diagram
    /// shows more than one.
    pub(in crate::schema_viz) fn table_label(&self, table: &TableRef) -> String {
        table_label(table, self.show_schema)
    }

    /// The rows grouped by table, groups ordered by their first row.
    pub(in crate::schema_viz) fn groups(&self) -> Vec<ReviewGroup> {
        let mut groups: Vec<ReviewGroup> = Vec::new();
        for (index, row) in self.rows.iter().enumerate() {
            match groups.iter_mut().find(|group| group.table == row.table) {
                Some(group) => {
                    group.whole_table = group.whole_table.or(row.whole_table);
                    group.rows.push(index);
                }
                None => groups.push(ReviewGroup {
                    table: row.table.clone(),
                    whole_table: row.whole_table,
                    rows: vec![index],
                }),
            }
        }
        groups
    }

    /// What the user staged, as the apply counts it: dependent foreign keys
    /// are the planner's, not changes.
    pub(in crate::schema_viz) fn staged_count(&self) -> usize {
        self.rows
            .iter()
            .filter(|row| row.kind == RowKind::Staged)
            .count()
    }

    pub(in crate::schema_viz) fn to_apply_count(&self) -> usize {
        self.rows.iter().filter(|row| row.refusal.is_none()).count()
    }

    pub(in crate::schema_viz) fn unsupported_count(&self) -> usize {
        self.rows.iter().filter(|row| row.refusal.is_some()).count()
    }

    /// The statements the apply runs, the driver's planned steps included.
    pub(in crate::schema_viz) fn statement_count(&self) -> usize {
        self.rows
            .iter()
            .map(|row| {
                row.statements.len() + row.driver_plan.as_ref().map_or(0, std::vec::Vec::len)
            })
            .sum()
    }

    /// The tables whose plan the driver runs itself, in apply order, each
    /// with the number of steps it plans.
    pub(in crate::schema_viz) fn driver_plans(&self) -> Vec<(TableRef, usize)> {
        self.rows
            .iter()
            .filter_map(|row| {
                row.driver_plan
                    .as_ref()
                    .map(|plan| (row.table.clone(), plan.len()))
            })
            .collect()
    }

    pub(in crate::schema_viz) fn table_count(&self) -> usize {
        self.groups().len()
    }

    pub(in crate::schema_viz) fn destructive_count(&self) -> usize {
        self.rows
            .iter()
            .filter(|row| row.refusal.is_none() && row.badge() == RiskBadge::Destructive)
            .count()
    }

    pub(in crate::schema_viz) fn highest_risk(
        &self,
    ) -> impl Iterator<Item = ExecutionClassification> {
        self.rows.iter().map(|row| row.risk)
    }

    /// Why Apply is unavailable, or `None` when the whole set is coherent.
    /// Apply needs every row applicable: a refused change stays pending in the
    /// designer, so applying the rest would run a changeset nobody reviewed
    /// as a whole. The user reverts the refused change in the inspector.
    pub(in crate::schema_viz) fn blocked(&self) -> Option<Blocked> {
        let refused: Vec<&ReviewRow> = self
            .rows
            .iter()
            .filter(|row| row.refusal.is_some())
            .collect();
        if let Some(first) = refused.first() {
            return Some(Blocked::Unsupported {
                count: refused.len(),
                first_reason: first.refusal.clone().unwrap_or_default(),
            });
        }
        if let Some(refusal) = &self.changeset_refusal {
            return Some(Blocked::Changeset(refusal.clone()));
        }
        if self.rows.is_empty() {
            return Some(Blocked::Changeset(String::new()));
        }
        None
    }
}

/// The rows in the order the apply runs them. The apply runs the statements of
/// the changeset in plan order as one unit and then, one after another, each
/// table the driver rebuilds through its own planner, so the rows of a rebuilt
/// table come after every other row however early the plan reaches them.
fn in_execution_order(rows: Vec<ReviewRow>, rebuilt: &[&TableRef]) -> Vec<ReviewRow> {
    let in_rebuild = |row: &ReviewRow| row.kind == RowKind::Staged && rebuilt.contains(&&row.table);
    let (mut ordered, mut later): (Vec<ReviewRow>, Vec<ReviewRow>) =
        rows.into_iter().partition(|row| !in_rebuild(row));
    for table in rebuilt {
        let (mine, rest): (Vec<ReviewRow>, Vec<ReviewRow>) =
            later.into_iter().partition(|row| &&row.table == table);
        ordered.extend(mine);
        later = rest;
    }
    ordered.extend(later);
    ordered
}

fn reason(error: &ExecutorError) -> String {
    match error {
        ExecutorError::Generation(message) => message.clone(),
        other => other.to_string(),
    }
}

#[derive(Default)]
struct Builder {
    show_schema: bool,
    rows: Vec<ReviewRow>,
    index: HashMap<RowKey, usize>,
    dependent_parts: HashMap<usize, (bool, bool)>,
}

impl Builder {
    fn row_for(
        &mut self,
        key: RowKey,
        table: &TableRef,
        source: &StepSource,
        changes: &[TableChange],
    ) -> usize {
        if let Some(index) = self.index.get(&key) {
            return *index;
        }
        let row = describe(&key, table, source, changes, self.show_schema);
        self.rows.push(row);
        self.index.insert(key, self.rows.len() - 1);
        self.rows.len() - 1
    }

    fn note_dependent_part(&mut self, row: usize, part: StepPart) {
        let parts = self.dependent_parts.entry(row).or_default();
        match part {
            StepPart::Drop => parts.0 = true,
            StepPart::Add => parts.1 = true,
            StepPart::Whole => {}
        }
    }

    /// A change the plan has no step for still appears, refused, instead of
    /// disappearing from the Review. When the changes cannot be ordered at all
    /// the changeset's own refusal explains it, so the rows are not refused.
    fn add_unplanned(&mut self, changes: &[TableChange], plan_exists: bool) {
        for (table_change, change) in changes.iter().enumerate() {
            match change {
                TableChange::TableAdded(_) | TableChange::TableRemoved(_) => {
                    let key = RowKey::Table(table_change);
                    if !self.index.contains_key(&key) {
                        let table = table_of(change);
                        let source = StepSource::CreateTable { table_change };
                        let index = self.row_for(key, &table, &source, changes);
                        if let Some(row) = self.rows.get_mut(index).filter(|_| plan_exists) {
                            row.refusal = Some(not_planned());
                        }
                    }
                }
                TableChange::TableModified {
                    table,
                    changes: list,
                } => {
                    for position in 0..list.len() {
                        let key = RowKey::Change(table_change, position);
                        if !self.index.contains_key(&key) {
                            let source = StepSource::Change {
                                table_change,
                                change: position,
                            };
                            let index = self.row_for(key, table, &source, changes);
                            if let Some(row) = self.rows.get_mut(index).filter(|_| plan_exists) {
                                row.refusal = Some(not_planned());
                            }
                        }
                    }
                }
            }
        }
    }

    fn apply_table_refusals(&mut self, analysis: &ChangesetAnalysis) {
        for (table_change, error) in &analysis.table_refusals {
            for row in self
                .rows
                .iter_mut()
                .filter(|row| row.table_change == *table_change)
            {
                row.refusal.get_or_insert_with(|| reason(error));
            }
        }
    }

    /// The plan of a table the driver rebuilds in one unit belongs to the
    /// first of its rows; the others point at it.
    fn attach_rebuilds(
        &mut self,
        previews: &[ManagedPreview],
        notes: &[(TableRef, Vec<String>)],
        plan_notes: &[(TableRef, Vec<String>)],
    ) {
        for ManagedPreview {
            table,
            statements,
            driver_managed,
        } in previews
        {
            let mut rows = self
                .rows
                .iter_mut()
                .filter(|row| row.kind == RowKind::Staged && &row.table == table);
            if let Some(first) = rows.next() {
                first.statements.clear();
                if *driver_managed {
                    first.driver_plan = Some(statements.clone());
                } else {
                    first.statements = statements.iter().map(|each| terminated(each)).collect();
                }
                first.notes = notes
                    .iter()
                    .find(|(noted, _)| noted == table)
                    .map(|(_, notes)| notes.clone())
                    .unwrap_or_default();
                first.driver_plan_notes = plan_notes
                    .iter()
                    .find(|(noted, _)| noted == table)
                    .map(|(_, notes)| notes.clone())
                    .unwrap_or_default();
                if *driver_managed
                    && first
                        .driver_plan_notes
                        .iter()
                        .any(|note| says_table_is_rebuilt(note))
                {
                    first.notes.insert(
                        0,
                        dbflux_i18n::t!("document.schema_viz.edit.review.driver_plan.rebuilt"),
                    );
                }
            }
            for row in rows {
                row.shares_rebuild = true;
            }
        }
    }

    fn finish_dependent_descriptions(&mut self) {
        for (index, row) in self.rows.iter_mut().enumerate() {
            if row.kind != RowKind::Dependent {
                continue;
            }
            let (dropped, added) = self
                .dependent_parts
                .get(&index)
                .copied()
                .unwrap_or_default();
            let name = row.description.clone();
            let (description, risk) = match (dropped, added) {
                (true, true) => (
                    dbflux_i18n::t!(
                        "document.schema_viz.edit.review.dependent.recreate",
                        name = name.as_str()
                    ),
                    FOREIGN_KEY_REPLACEMENT_RISK,
                ),
                (true, false) => (
                    dbflux_i18n::t!(
                        "document.schema_viz.edit.review.dependent.drop",
                        name = name.as_str()
                    ),
                    FOREIGN_KEY_REPLACEMENT_RISK,
                ),
                _ => (
                    dbflux_i18n::t!(
                        "document.schema_viz.edit.review.dependent.add",
                        name = name.as_str()
                    ),
                    FOREIGN_KEY_ADD_RISK,
                ),
            };
            row.description = description;
            row.risk = risk;
        }
    }
}

fn not_planned() -> String {
    dbflux_i18n::t!("document.schema_viz.edit.review.not_planned")
}

fn table_of(change: &TableChange) -> TableRef {
    match change {
        TableChange::TableAdded(info) => TableRef {
            schema: info.schema.clone(),
            name: info.name.clone(),
        },
        TableChange::TableRemoved(table) | TableChange::TableModified { table, .. } => {
            table.clone()
        }
    }
}

fn table_label(table: &TableRef, show_schema: bool) -> String {
    match (&table.schema, show_schema) {
        (Some(schema), true) => format!("{schema}.{}", table.name),
        _ => table.name.clone(),
    }
}

fn describe(
    key: &RowKey,
    table: &TableRef,
    source: &StepSource,
    changes: &[TableChange],
    show_schema: bool,
) -> ReviewRow {
    let qualified = |table: &TableRef| table_label(table, show_schema);
    let base =
        |description: String, risk: ExecutionClassification, table_change: usize| ReviewRow {
            table: table.clone(),
            kind: RowKind::Staged,
            whole_table: None,
            description,
            risk,
            statements: Vec::new(),
            refusal: None,
            shares_rebuild: false,
            driver_plan: None,
            driver_plan_notes: Vec::new(),
            notes: Vec::new(),
            target: ReviewTarget::Table,
            order: None,
            table_change,
        };

    match (key, source) {
        (RowKey::Table(table_change), _) => match changes.get(*table_change) {
            Some(TableChange::TableAdded(info)) => ReviewRow {
                whole_table: Some(WholeTable::Create),
                ..base(
                    dbflux_i18n::t!(
                        "document.schema_diff.table_action.create",
                        table = qualified(&TableRef {
                            schema: info.schema.clone(),
                            name: info.name.clone(),
                        })
                    ),
                    classify_table_added(),
                    *table_change,
                )
            },
            Some(TableChange::TableRemoved(dropped)) => ReviewRow {
                whole_table: Some(WholeTable::Drop),
                ..base(
                    dbflux_i18n::t!(
                        "document.schema_diff.table_action.drop",
                        table = qualified(dropped)
                    ),
                    classify_table_removed(),
                    *table_change,
                )
            },
            _ => base(
                qualified(table),
                ExecutionClassification::Metadata,
                *table_change,
            ),
        },
        (RowKey::Change(table_change, position), _) => {
            let risked = match changes.get(*table_change) {
                Some(TableChange::TableModified { changes, .. }) => changes.get(*position),
                _ => None,
            };
            match risked {
                Some(risked) => ReviewRow {
                    target: ReviewTarget::of(&risked.change),
                    ..base(
                        crate::labels::schema_change_description(&risked.change),
                        risked.risk,
                        *table_change,
                    )
                },
                None => base(
                    qualified(table),
                    ExecutionClassification::Metadata,
                    *table_change,
                ),
            }
        }
        (RowKey::NewForeignKey(table_change, position), _) => {
            let key = match changes.get(*table_change) {
                Some(TableChange::TableAdded(info)) => info
                    .foreign_keys
                    .as_deref()
                    .and_then(|keys| keys.get(*position))
                    .map(ForeignKeySnapshot::from),
                _ => None,
            };
            let target = key.as_ref().map_or(ReviewTarget::Table, |key| {
                ReviewTarget::of(&SchemaChange::ForeignKeyAdded(key.clone()))
            });
            let description = key.map_or_else(
                || qualified(table),
                |key| crate::labels::schema_change_description(&SchemaChange::ForeignKeyAdded(key)),
            );
            ReviewRow {
                target,
                ..base(description, FOREIGN_KEY_ADD_RISK, *table_change)
            }
        }
        (RowKey::Dependent { name, .. }, _) => ReviewRow {
            kind: RowKind::Dependent,
            target: ReviewTarget::Constraint(ConstraintClass::ForeignKey, Some(name.clone())),
            ..base(name.clone(), FOREIGN_KEY_REPLACEMENT_RISK, usize::MAX)
        },
    }
}
