//! Driver-agnostic diff-source model and pure classification helpers for the
//! schema-diff document.
//!
//! Everything here is free of GPUI so it can be unit-tested directly: the
//! `SourcePicker`/`DiffMode` picker model, the risk-to-badge mapping, and the
//! partition that separates changes the driver can apply from the ones it must
//! surface as unsupported.

use std::collections::HashMap;

use dbflux_core::{
    CodeGenerator, DbSchemaInfo, DdlRejection, ExecutionClassification, RiskedChange, SchemaChange,
    TableAlterRequest, TableInfo, TableRef, classify_table_added, classify_table_removed,
    normalize_selected_table_alter,
};
use uuid::Uuid;

use super::apply::{TableLevelAction, build_statements_for_change};

/// Which pair of sources the picker compares. The default — and the primary
/// workflow — is two live connections; snapshot-to-live is the secondary mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum DiffMode {
    #[default]
    LiveVsLive,
    SnapshotVsLive,
}

/// Selection state for the source picker. `before` is the live target the DDL
/// applies to and `after` is the reference schema `before` is brought in line
/// with (for snapshot-to-live the snapshot is the reference `after`).
#[derive(Clone, Debug, Default)]
pub struct SourcePicker {
    pub mode: DiffMode,
    /// Snapshot chosen as the reference side in `SnapshotVsLive` mode.
    pub selected_snapshot: Option<Uuid>,
}

/// The reference side chosen in `LiveVsLive` mode. The reference is what the
/// live target is compared against and brought in line with. It can be either a
/// different database on the SAME connection as the target — the common case,
/// e.g. `atlas_dev` vs `atlas_test` under one server — or a different open
/// relational connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReferenceTarget {
    /// A different database on the same connection as the diff target.
    SameConnectionDatabase(String),
    /// A different open relational connection. `database` pins a specific
    /// database on that connection when set; otherwise its active database is
    /// used.
    OtherConnection {
        profile_id: Uuid,
        database: Option<String>,
    },
}

/// Live-vs-live readiness: a diff can only run once a reference has been chosen.
pub fn live_reference_ready(reference: &Option<ReferenceTarget>) -> bool {
    reference.is_some()
}

/// The other databases on the target's own connection that can serve as a
/// same-connection reference: every known database name except the target's
/// own. Pure so the picker's readiness can be unit-tested without GPUI.
pub fn same_connection_reference_databases(
    available: &[String],
    own_database: Option<&str>,
) -> Vec<String> {
    available
        .iter()
        .filter(|db| Some(db.as_str()) != own_database)
        .cloned()
        .collect()
}

/// Resolves the shallow table list for a same-connection reference database
/// from the connection's per-database schema cache.
///
/// A database whose schema has not been loaded yet is reported as an error
/// rather than silently treated as empty: an empty reference would make the
/// diff engine see every table as a drop, producing a bogus destructive plan.
/// This upholds the "no silently-incomplete metadata" invariant the deep
/// resolver already enforces for column detail.
pub fn resolve_same_connection_shallow(
    database_schemas: &HashMap<String, DbSchemaInfo>,
    database: &str,
) -> Result<Vec<TableInfo>, String> {
    match database_schemas.get(database) {
        Some(schema) => Ok(schema.tables.clone()),
        None => Err(dbflux_i18n::t!(
            "document.schema_diff.source.schema_not_loaded",
            database = database
        )),
    }
}

/// Three-level risk badge shown per change, derived from the shared governance
/// classification so the schema-diff surface stays consistent with MCP.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RiskBadge {
    Safe,
    Warning,
    Destructive,
}

impl RiskBadge {
    /// Collapses the seven-level `ExecutionClassification` ladder onto the three
    /// badge levels the diff list renders. Destructive/admin-destructive are red;
    /// write/admin (risky-but-recoverable DDL) are amber; everything safe is green.
    pub fn from_classification(classification: ExecutionClassification) -> Self {
        match classification {
            ExecutionClassification::Metadata
            | ExecutionClassification::Read
            | ExecutionClassification::AdminSafe => RiskBadge::Safe,
            ExecutionClassification::Write | ExecutionClassification::Admin => RiskBadge::Warning,
            ExecutionClassification::Destructive | ExecutionClassification::AdminDestructive => {
                RiskBadge::Destructive
            }
        }
    }

    /// Exhaustive by construction (no wildcard arm) so a new `RiskBadge`
    /// variant fails this crate's build until its catalog key is added here.
    pub fn label(self) -> String {
        match self {
            RiskBadge::Safe => dbflux_i18n::t!("document.schema_diff.source.risk.safe"),
            RiskBadge::Warning => dbflux_i18n::t!("document.schema_diff.source.risk.warning"),
            RiskBadge::Destructive => {
                dbflux_i18n::t!("document.schema_diff.source.risk.destructive")
            }
        }
    }
}

/// A change excluded from apply because the driver cannot express it, carrying
/// the reason (and optional follow-up reference, e.g. DBF-158) so the diff list
/// can show it explicitly rather than dropping it silently.
#[derive(Clone, Debug)]
pub struct UnsupportedChange {
    pub change: SchemaChange,
    pub risk: ExecutionClassification,
    pub reason: String,
    pub followup: Option<String>,
}

/// The result of splitting a table's changes into what the executor can apply
/// and what must be surfaced as unsupported.
#[derive(Clone, Debug, Default)]
pub struct PartitionedChanges {
    pub applicable: Vec<RiskedChange>,
    pub unsupported: Vec<UnsupportedChange>,
}

impl PartitionedChanges {
    pub fn is_empty(&self) -> bool {
        self.applicable.is_empty() && self.unsupported.is_empty()
    }
}

/// The execution route for the selected changes of one modified table.
///
/// A planner opt-in is deliberately the only eligibility signal. Drivers with
/// no planner retain their generated-SQL behavior, while a selected rebuild
/// candidate is normalized as one table-wide request before it can be prepared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SelectedTableAlterRoute {
    Legacy,
    Managed(TableAlterRequest),
}

/// Selects the driver-managed route for altered or dropped columns when the
/// connection opted in with a table-alter planner.
///
/// The normalizer receives every selected change for the table, not only the
/// rebuild candidates. Consequently, an add, index, or constraint selected
/// alongside a managed candidate rejects the complete table rather than
/// allowing an executable prefix. Pure legacy work remains on the SQL route.
pub fn select_table_alter_route(
    table: TableRef,
    selected: &[RiskedChange],
    has_table_alter_planner: bool,
) -> Result<SelectedTableAlterRoute, String> {
    let has_managed_candidate = selected.iter().any(|risked| {
        matches!(
            risked.change,
            SchemaChange::ColumnRemoved(_)
                | SchemaChange::ColumnTypeChanged { .. }
                | SchemaChange::NullabilityChanged { .. }
                | SchemaChange::DefaultChanged { .. }
        )
    });

    if !has_table_alter_planner || !has_managed_candidate {
        return Ok(SelectedTableAlterRoute::Legacy);
    }

    let selected_changes = selected
        .iter()
        .map(|risked| risked.change.clone())
        .collect::<Vec<_>>();
    normalize_selected_table_alter(table, &selected_changes)
        .map(SelectedTableAlterRoute::Managed)
        .map_err(|error| error.reason)
}

/// Splits `changes` for one table into the set the driver can generate DDL for
/// and the set it rejects, by probing each change through the same
/// `CodeGenerator` mapping the apply path uses.
///
/// This keeps the executor's all-or-nothing contract intact: only the
/// `applicable` half is ever handed to `DdlApplyExecutor`, and every rejection
/// (constraint changes, SQLite rebuild-only column changes, index ops a driver
/// cannot express) lands in `unsupported` with its reason preserved.
pub fn partition_table_changes_for_route(
    table: &TableRef,
    changes: &[RiskedChange],
    code_generator: &dyn CodeGenerator,
    has_table_alter_planner: bool,
) -> PartitionedChanges {
    let mut partitioned = PartitionedChanges::default();
    for risked in changes {
        if has_table_alter_planner && is_managed_table_alter_candidate(&risked.change) {
            partitioned.applicable.push(risked.clone());
            continue;
        }
        match build_statements_for_change(table, &risked.change, code_generator) {
            Ok(_) => partitioned.applicable.push(risked.clone()),
            Err(rejection) => partitioned.unsupported.push(UnsupportedChange {
                change: risked.change.clone(),
                risk: risked.risk,
                reason: rejection.reason,
                followup: rejection.followup.map(str::to_string),
            }),
        }
    }
    partitioned
}

/// Refuses a selection that keeps a change addressed to a renamed column's NEW
/// name while the rename itself stays deselected.
///
/// `deselected_renames` lists the table's `ColumnRenamed { from, to }` changes
/// that are not part of the selection. The check does not depend on the route:
/// the legacy statements and the managed request would both target a column
/// that does not exist until the rename has run.
pub fn refuse_changes_depending_on_deselected_renames(
    table: &TableRef,
    selected: &[RiskedChange],
    deselected_renames: &[(String, String)],
) -> Result<(), String> {
    for risked in selected {
        let columns = risked.change.columns_after_change(table);
        if let Some((from, to)) = deselected_renames
            .iter()
            .find(|(_, to)| columns.contains(&to.as_str()))
        {
            return Err(format!(
                "change to column {to} needs the rename of {from} to {to}, which is not selected; select the rename or deselect this change"
            ));
        }
    }
    Ok(())
}

fn is_managed_table_alter_candidate(change: &SchemaChange) -> bool {
    matches!(
        change,
        SchemaChange::ColumnRemoved(_)
            | SchemaChange::ColumnTypeChanged { .. }
            | SchemaChange::NullabilityChanged { .. }
            | SchemaChange::DefaultChanged { .. }
    )
}

pub fn partition_table_changes(
    table: &TableRef,
    changes: &[RiskedChange],
    code_generator: &dyn CodeGenerator,
) -> PartitionedChanges {
    let mut partitioned = PartitionedChanges::default();

    for risked in changes {
        match build_statements_for_change(table, &risked.change, code_generator) {
            Ok(_) => partitioned.applicable.push(risked.clone()),
            Err(rejection) => partitioned.unsupported.push(UnsupportedChange {
                change: risked.change.clone(),
                risk: risked.risk,
                reason: rejection.reason,
                followup: rejection.followup.map(|s| s.to_string()),
            }),
        }
    }

    partitioned
}

/// The result of classifying a whole-table add/remove: its governance risk,
/// and whether the driver's table-level generation seams (`"create_table"`
/// via `generate_code_with_creation_metadata`, `"drop_table"` via the legacy
/// `generate_code`) can express it. Table-level counterpart to
/// `PartitionedChanges` — a single item rather than a list, since
/// `TableChange::TableAdded`/`TableRemoved` each carry exactly one action.
#[derive(Clone, Debug)]
pub enum TableActionOutcome {
    Applicable {
        action: TableLevelAction,
        risk: ExecutionClassification,
    },
    Unsupported {
        is_create: bool,
        risk: ExecutionClassification,
        reason: String,
        followup: Option<String>,
    },
}

/// Risk-classifies a whole-table add/remove and folds in the outcome of
/// probing the driver's table-level generation seams (via
/// `build_statements_for_table_action`: `generate_code_with_creation_metadata`
/// for creates, legacy `generate_code("drop_table")` for drops).
/// The probe result is passed in rather than a live `Connection` so this stays
/// a pure, easily unit-tested classification step, mirroring
/// `partition_table_changes` for column/index changes.
pub fn classify_table_action(
    action: TableLevelAction,
    probe: Result<Vec<String>, DdlRejection>,
) -> TableActionOutcome {
    let is_create = matches!(action, TableLevelAction::Create(..));
    let risk = if is_create {
        classify_table_added()
    } else {
        classify_table_removed()
    };

    match probe {
        Ok(_) => TableActionOutcome::Applicable { action, risk },
        Err(rejection) => TableActionOutcome::Unsupported {
            is_create,
            risk,
            reason: rejection.reason,
            followup: rejection.followup.map(|s| s.to_string()),
        },
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use dbflux_core::{
        AddColumnRequest, AlterColumnRequest, CodeGenCapabilities, ColumnSnapshot, DdlRejection,
        DropColumnRequest,
    };

    fn table() -> TableRef {
        TableRef {
            schema: Some("public".to_string()),
            name: "users".to_string(),
        }
    }

    fn column(name: &str) -> ColumnSnapshot {
        ColumnSnapshot {
            name: name.to_string(),
            type_name: "text".to_string(),
            nullable: true,
            is_primary_key: false,
            default_value: None,
        }
    }

    fn risked(change: SchemaChange, risk: ExecutionClassification) -> RiskedChange {
        RiskedChange { change, risk }
    }

    /// Generates column DDL but rejects any ALTER COLUMN with a named reason —
    /// stands in for the SQLite rebuild rejection.
    struct RebuildRejectingGenerator;

    impl CodeGenerator for RebuildRejectingGenerator {
        fn capabilities(&self) -> CodeGenCapabilities {
            CodeGenCapabilities::ADD_COLUMN | CodeGenCapabilities::DROP_COLUMN
        }

        fn generate_add_column(
            &self,
            request: &AddColumnRequest,
        ) -> Result<Vec<String>, DdlRejection> {
            Ok(vec![format!(
                "ALTER TABLE {} ADD COLUMN {}",
                request.table_name, request.column_name
            )])
        }

        fn generate_drop_column(
            &self,
            request: &DropColumnRequest,
        ) -> Result<Vec<String>, DdlRejection> {
            Ok(vec![format!(
                "ALTER TABLE {} DROP COLUMN {}",
                request.table_name, request.column_name
            )])
        }

        fn generate_alter_column(
            &self,
            _request: &AlterColumnRequest,
        ) -> Result<Vec<String>, DdlRejection> {
            Err(DdlRejection {
                reason: "SQLite requires a table rebuild".to_string(),
                followup: Some("DBF-158"),
            })
        }
    }

    // -- RiskBadge mapping -----------------------------------------------------

    #[test]
    fn admin_safe_maps_to_safe_badge() {
        assert_eq!(
            RiskBadge::from_classification(ExecutionClassification::AdminSafe),
            RiskBadge::Safe
        );
    }

    #[test]
    fn admin_maps_to_warning_badge() {
        assert_eq!(
            RiskBadge::from_classification(ExecutionClassification::Admin),
            RiskBadge::Warning
        );
    }

    #[test]
    fn admin_destructive_maps_to_destructive_badge() {
        assert_eq!(
            RiskBadge::from_classification(ExecutionClassification::AdminDestructive),
            RiskBadge::Destructive
        );
        assert_eq!(
            RiskBadge::from_classification(ExecutionClassification::Destructive),
            RiskBadge::Destructive
        );
    }

    #[test]
    fn every_classification_maps_to_a_badge() {
        for classification in [
            ExecutionClassification::Metadata,
            ExecutionClassification::Read,
            ExecutionClassification::Write,
            ExecutionClassification::Destructive,
            ExecutionClassification::AdminSafe,
            ExecutionClassification::Admin,
            ExecutionClassification::AdminDestructive,
        ] {
            let badge = RiskBadge::from_classification(classification);
            assert!(!badge.label().is_empty());
        }
    }

    // -- Managed table-alter selection ----------------------------------------

    #[test]
    fn rename_alone_stays_on_the_generated_sql_route_with_a_planner() {
        let selected = vec![risked(
            SchemaChange::ColumnRenamed {
                from: "name".to_string(),
                to: "full_name".to_string(),
            },
            ExecutionClassification::Admin,
        )];

        let route = select_table_alter_route(table(), &selected, true).unwrap();

        assert_eq!(route, SelectedTableAlterRoute::Legacy);
    }

    #[test]
    fn rename_mixed_into_a_managed_alteration_routes_to_one_managed_request() {
        let selected = vec![
            risked(
                SchemaChange::ColumnRenamed {
                    from: "name".to_string(),
                    to: "full_name".to_string(),
                },
                ExecutionClassification::Admin,
            ),
            risked(
                SchemaChange::NullabilityChanged {
                    column: "full_name".to_string(),
                    before: true,
                    after: false,
                },
                ExecutionClassification::Admin,
            ),
        ];

        let SelectedTableAlterRoute::Managed(request) =
            select_table_alter_route(table(), &selected, true).unwrap()
        else {
            panic!("a rename next to a managed change must stay on the managed route");
        };

        assert_eq!(
            request.operations,
            vec![
                dbflux_core::TableAlterOperation::AlterColumn {
                    name: "full_name".to_string(),
                    new_type: None,
                    nullable: Some(false),
                    default: None,
                },
                dbflux_core::TableAlterOperation::RenameColumn {
                    from: "name".to_string(),
                    to: "full_name".to_string(),
                },
            ]
        );
    }

    fn renamed(from: &str, to: &str) -> (String, String) {
        (from.to_string(), to.to_string())
    }

    #[test]
    fn dependent_column_changes_are_refused_while_their_rename_is_deselected() {
        let deselected = [renamed("name", "full_name")];
        let dependents = [
            SchemaChange::ColumnTypeChanged {
                before: column("name"),
                after: ColumnSnapshot {
                    type_name: "integer".to_string(),
                    ..column("full_name")
                },
            },
            SchemaChange::NullabilityChanged {
                column: "full_name".to_string(),
                before: true,
                after: false,
            },
            SchemaChange::DefaultChanged {
                column: "full_name".to_string(),
                before: None,
                after: Some("'x'".to_string()),
            },
        ];

        for change in dependents {
            let selected = vec![risked(change, ExecutionClassification::Admin)];
            let reason =
                refuse_changes_depending_on_deselected_renames(&table(), &selected, &deselected)
                    .expect_err("a dependent change without its rename must be refused");
            assert!(
                reason.contains("column full_name")
                    && reason.contains("rename of name to full_name"),
                "{reason}"
            );
        }
    }

    #[test]
    fn constraint_changes_over_a_new_name_are_refused_while_their_rename_is_deselected() {
        use dbflux_core::{ForeignKeySnapshot, UniqueSnapshot};

        let deselected = [renamed("name", "full_name")];
        let constraints = [
            SchemaChange::UniqueAdded(UniqueSnapshot {
                name: "uq_full_name".to_string(),
                columns: vec!["full_name".to_string()],
            }),
            SchemaChange::PrimaryKeyChanged {
                before: vec!["id".to_string()],
                after: vec!["id".to_string(), "full_name".to_string()],
                constraint_name: None,
            },
            SchemaChange::ForeignKeyAdded(ForeignKeySnapshot {
                name: "fk_name".to_string(),
                columns: vec!["full_name".to_string()],
                referenced_schema: None,
                referenced_table: "people".to_string(),
                referenced_columns: vec!["name".to_string()],
                on_delete: None,
                on_update: None,
            }),
        ];

        for change in constraints {
            let selected = vec![risked(change, ExecutionClassification::AdminSafe)];
            assert!(
                refuse_changes_depending_on_deselected_renames(&table(), &selected, &deselected)
                    .is_err(),
                "{selected:?}"
            );
        }
    }

    #[test]
    fn a_self_referencing_key_over_a_renamed_column_is_refused_while_the_rename_is_deselected() {
        use dbflux_core::ForeignKeySnapshot;

        let selected = vec![risked(
            SchemaChange::ForeignKeyAdded(ForeignKeySnapshot {
                name: "fk_parent".to_string(),
                columns: vec!["parent_id".to_string()],
                referenced_schema: Some("public".to_string()),
                referenced_table: "users".to_string(),
                referenced_columns: vec!["full_name".to_string()],
                on_delete: None,
                on_update: None,
            }),
            ExecutionClassification::AdminSafe,
        )];

        assert!(
            refuse_changes_depending_on_deselected_renames(
                &table(),
                &selected,
                &[renamed("name", "full_name")]
            )
            .is_err()
        );
    }

    #[test]
    fn selected_rename_or_unrelated_changes_are_not_refused() {
        let dependent = risked(
            SchemaChange::NullabilityChanged {
                column: "full_name".to_string(),
                before: true,
                after: false,
            },
            ExecutionClassification::Admin,
        );
        let unrelated = risked(
            SchemaChange::NullabilityChanged {
                column: "status".to_string(),
                before: true,
                after: false,
            },
            ExecutionClassification::Admin,
        );

        assert!(
            refuse_changes_depending_on_deselected_renames(
                &table(),
                std::slice::from_ref(&dependent),
                &[]
            )
            .is_ok(),
            "with the rename selected nothing is deselected"
        );
        assert!(
            refuse_changes_depending_on_deselected_renames(
                &table(),
                &[unrelated],
                &[renamed("name", "full_name")]
            )
            .is_ok()
        );

        let rename = risked(
            SchemaChange::ColumnRenamed {
                from: "name".to_string(),
                to: "full_name".to_string(),
            },
            ExecutionClassification::Admin,
        );
        for has_planner in [false, true] {
            assert!(
                select_table_alter_route(
                    table(),
                    &[rename.clone(), dependent.clone()],
                    has_planner
                )
                .is_ok(),
                "the dependent change applies with its rename (planner: {has_planner})"
            );
        }
    }

    #[test]
    fn planner_opt_in_routes_selected_alter_to_a_normalized_managed_request() {
        let selected = vec![
            risked(
                SchemaChange::ColumnTypeChanged {
                    before: column("status"),
                    after: ColumnSnapshot {
                        type_name: "integer".to_string(),
                        ..column("status")
                    },
                },
                ExecutionClassification::Admin,
            ),
            risked(
                SchemaChange::DefaultChanged {
                    column: "status".to_string(),
                    before: Some("'draft'".to_string()),
                    after: None,
                },
                ExecutionClassification::Admin,
            ),
        ];

        let route = select_table_alter_route(table(), &selected, true).unwrap();

        let SelectedTableAlterRoute::Managed(request) = route else {
            panic!("planner opt-in must select the managed route");
        };
        assert_eq!(request.operations.len(), 1);
        assert_eq!(request.expected_before.len(), 1);
        assert_eq!(
            request.expected_before[0].default,
            Some(Some("'draft'".to_string()))
        );
        assert!(matches!(
            request.operations[0],
            dbflux_core::TableAlterOperation::AlterColumn {
                default: Some(dbflux_core::OwnedDefaultSpec::Drop),
                ..
            }
        ));
    }

    #[test]
    fn managed_default_set_preserves_an_absent_expected_default() {
        let selected = vec![risked(
            SchemaChange::DefaultChanged {
                column: "status".to_string(),
                before: None,
                after: Some("NULL".to_string()),
            },
            ExecutionClassification::Admin,
        )];

        let route = select_table_alter_route(table(), &selected, true).unwrap();

        let SelectedTableAlterRoute::Managed(request) = route else {
            panic!("planner opt-in must select the managed route");
        };
        assert_eq!(request.expected_before[0].default, Some(None));
        assert!(matches!(
            request.operations[0],
            dbflux_core::TableAlterOperation::AlterColumn {
                default: Some(dbflux_core::OwnedDefaultSpec::Set(ref value)),
                ..
            } if value == "NULL"
        ));
    }

    #[test]
    fn managed_candidate_mixed_with_an_add_routes_to_one_managed_request() {
        let selected = vec![
            risked(
                SchemaChange::ColumnRemoved(column("legacy")),
                ExecutionClassification::AdminDestructive,
            ),
            risked(
                SchemaChange::ColumnAdded(column("new_column")),
                ExecutionClassification::AdminSafe,
            ),
        ];

        let SelectedTableAlterRoute::Managed(request) =
            select_table_alter_route(table(), &selected, true).unwrap()
        else {
            panic!("an add next to a managed change must stay on the managed route");
        };

        assert!(matches!(
            request.operations[..],
            [
                dbflux_core::TableAlterOperation::DropColumn { .. },
                dbflux_core::TableAlterOperation::AddColumn { .. }
            ]
        ));
    }

    #[test]
    fn managed_candidate_mixed_with_an_index_still_rejects_the_whole_table() {
        let selected = vec![
            risked(
                SchemaChange::ColumnRemoved(column("legacy")),
                ExecutionClassification::AdminDestructive,
            ),
            risked(
                SchemaChange::IndexAdded(dbflux_core::IndexSnapshot {
                    name: "idx".to_string(),
                    columns: vec!["id".to_string()],
                    is_unique: false,
                }),
                ExecutionClassification::AdminSafe,
            ),
        ];

        let error = select_table_alter_route(table(), &selected, true)
            .expect_err("a managed candidate cannot execute a legacy prefix");

        assert!(error.contains("index or constraint"), "{error}");
    }

    #[test]
    fn no_planner_or_pure_legacy_selection_retains_the_legacy_route() {
        let alter = vec![risked(
            SchemaChange::ColumnRemoved(column("legacy")),
            ExecutionClassification::AdminDestructive,
        )];
        assert!(matches!(
            select_table_alter_route(table(), &alter, false),
            Ok(SelectedTableAlterRoute::Legacy)
        ));

        let add = vec![risked(
            SchemaChange::ColumnAdded(column("new_column")),
            ExecutionClassification::AdminSafe,
        )];
        assert!(matches!(
            select_table_alter_route(table(), &add, true),
            Ok(SelectedTableAlterRoute::Legacy)
        ));
    }

    // -- Partitioning ----------------------------------------------------------

    #[test]
    fn managed_candidates_remain_selectable_when_legacy_generation_rejects_them() {
        let changes = vec![risked(
            SchemaChange::ColumnTypeChanged {
                before: column("id"),
                after: ColumnSnapshot {
                    type_name: "bigint".to_string(),
                    ..column("id")
                },
            },
            ExecutionClassification::Admin,
        )];

        let partitioned =
            partition_table_changes_for_route(&table(), &changes, &RebuildRejectingGenerator, true);

        assert_eq!(partitioned.applicable.len(), 1);
        assert!(partitioned.unsupported.is_empty());
    }

    #[test]
    fn applicable_column_changes_are_kept_applicable() {
        let changes = vec![
            risked(
                SchemaChange::ColumnAdded(column("email")),
                ExecutionClassification::AdminSafe,
            ),
            risked(
                SchemaChange::ColumnRemoved(column("legacy")),
                ExecutionClassification::AdminDestructive,
            ),
        ];

        let partitioned = partition_table_changes(&table(), &changes, &RebuildRejectingGenerator);

        assert_eq!(partitioned.applicable.len(), 2);
        assert!(partitioned.unsupported.is_empty());
    }

    #[test]
    fn rebuild_rejected_change_lands_in_unsupported_with_followup() {
        let changes = vec![
            risked(
                SchemaChange::ColumnAdded(column("email")),
                ExecutionClassification::AdminSafe,
            ),
            risked(
                SchemaChange::ColumnTypeChanged {
                    before: column("id"),
                    after: ColumnSnapshot {
                        type_name: "bigint".to_string(),
                        ..column("id")
                    },
                },
                ExecutionClassification::Admin,
            ),
        ];

        let partitioned = partition_table_changes(&table(), &changes, &RebuildRejectingGenerator);

        assert_eq!(partitioned.applicable.len(), 1);
        assert_eq!(partitioned.unsupported.len(), 1);

        let unsupported = &partitioned.unsupported[0];
        assert!(unsupported.reason.contains("rebuild"));
        assert_eq!(unsupported.followup.as_deref(), Some("DBF-158"));
    }

    #[test]
    fn constraint_changes_a_driver_cannot_express_stay_unsupported_on_every_route() {
        let changes = vec![
            risked(
                SchemaChange::ForeignKeyAdded(dbflux_core::ForeignKeySnapshot {
                    name: "fk_org".to_string(),
                    columns: vec!["org_id".to_string()],
                    referenced_schema: None,
                    referenced_table: "orgs".to_string(),
                    referenced_columns: vec!["id".to_string()],
                    on_delete: None,
                    on_update: None,
                }),
                ExecutionClassification::Admin,
            ),
            risked(
                SchemaChange::UniqueAdded(dbflux_core::UniqueSnapshot {
                    name: "u".to_string(),
                    columns: vec!["a".to_string()],
                }),
                ExecutionClassification::Admin,
            ),
        ];

        for has_planner in [false, true] {
            let partitioned = partition_table_changes_for_route(
                &table(),
                &changes,
                &RebuildRejectingGenerator,
                has_planner,
            );

            assert!(partitioned.applicable.is_empty());
            assert_eq!(partitioned.unsupported.len(), 2);
        }
    }

    // -- Table-level action classification --------------------------------

    fn table_info() -> TableInfo {
        TableInfo {
            name: "orders".to_string(),
            schema: Some("public".to_string()),
            columns: None,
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

    #[test]
    fn table_added_probe_ok_is_applicable_with_admin_safe_risk() {
        let action = TableLevelAction::Create(Box::new(table_info()), None);

        let outcome = classify_table_action(action, Ok(vec!["CREATE TABLE orders ()".to_string()]));

        match outcome {
            TableActionOutcome::Applicable { risk, .. } => {
                assert_eq!(risk, ExecutionClassification::AdminSafe);
            }
            other => panic!("expected Applicable, got {other:?}"),
        }
    }

    #[test]
    fn table_removed_probe_ok_is_applicable_with_admin_destructive_risk() {
        let action = TableLevelAction::Drop(table());

        let outcome = classify_table_action(action, Ok(vec!["DROP TABLE users".to_string()]));

        match outcome {
            TableActionOutcome::Applicable { risk, .. } => {
                assert_eq!(risk, ExecutionClassification::AdminDestructive);
            }
            other => panic!("expected Applicable, got {other:?}"),
        }
    }

    #[test]
    fn table_added_probe_err_is_unsupported_with_reason_and_followup() {
        let action = TableLevelAction::Create(Box::new(table_info()), None);
        let probe = Err(DdlRejection {
            reason: "Code generator 'create_table' not supported".to_string(),
            followup: Some("DBF-999"),
        });

        let outcome = classify_table_action(action, probe);

        match outcome {
            TableActionOutcome::Unsupported {
                is_create,
                risk,
                reason,
                followup,
            } => {
                assert!(is_create);
                assert_eq!(risk, ExecutionClassification::AdminSafe);
                assert!(reason.contains("create_table"));
                assert_eq!(followup.as_deref(), Some("DBF-999"));
            }
            other => panic!("expected Unsupported, got {other:?}"),
        }
    }

    // -- Reference target model (same-connection vs other connection) ------

    fn db_schema_with_tables(name: &str, table_names: &[&str]) -> dbflux_core::DbSchemaInfo {
        dbflux_core::DbSchemaInfo {
            name: name.to_string(),
            tables: table_names
                .iter()
                .map(|t| TableInfo {
                    name: t.to_string(),
                    schema: Some("public".to_string()),
                    columns: None,
                    indexes: None,
                    foreign_keys: None,
                    constraints: None,
                    sample_fields: None,
                    presentation: Default::default(),
                    child_items: None,
                    storage_hints: None,
                    pseudo_columns: Box::default(),
                })
                .collect(),
            views: Vec::new(),
            custom_types: None,
        }
    }

    #[test]
    fn same_connection_databases_excludes_the_targets_own_database() {
        let available = vec![
            "atlas_dev".to_string(),
            "atlas_test".to_string(),
            "postgres".to_string(),
        ];

        let out = same_connection_reference_databases(&available, Some("atlas_dev"));

        assert_eq!(out, vec!["atlas_test".to_string(), "postgres".to_string()]);
    }

    #[test]
    fn same_connection_databases_keeps_all_when_target_database_is_unknown() {
        let available = vec!["atlas_dev".to_string(), "atlas_test".to_string()];

        let out = same_connection_reference_databases(&available, None);

        assert_eq!(out, available);
    }

    #[test]
    fn resolve_same_connection_shallow_returns_the_loaded_tables() {
        let mut schemas = std::collections::HashMap::new();
        schemas.insert(
            "atlas_test".to_string(),
            db_schema_with_tables("atlas_test", &["users", "orders"]),
        );

        let resolved = resolve_same_connection_shallow(&schemas, "atlas_test")
            .expect("a loaded database resolves to its cached tables");

        assert_eq!(resolved.len(), 2);
        assert_eq!(resolved[0].name, "users");
        assert_eq!(resolved[1].name, "orders");
    }

    #[test]
    fn resolve_same_connection_shallow_errors_when_the_database_is_not_loaded() {
        let schemas: std::collections::HashMap<String, dbflux_core::DbSchemaInfo> =
            std::collections::HashMap::new();

        let err = resolve_same_connection_shallow(&schemas, "atlas_test")
            .expect_err("an unloaded reference database must not silently resolve to empty");

        assert!(err.contains("atlas_test"));
        assert!(err.to_lowercase().contains("sidebar"));
    }

    #[test]
    fn live_reference_ready_only_when_a_reference_is_chosen() {
        assert!(!live_reference_ready(&None));
        assert!(live_reference_ready(&Some(
            ReferenceTarget::SameConnectionDatabase("atlas_test".to_string())
        )));
        assert!(live_reference_ready(&Some(
            ReferenceTarget::OtherConnection {
                profile_id: Uuid::nil(),
                database: None,
            }
        )));
    }

    #[test]
    fn table_removed_probe_err_is_unsupported_with_is_create_false() {
        let action = TableLevelAction::Drop(table());
        let probe = Err(DdlRejection {
            reason: "Code generator 'drop_table' not supported".to_string(),
            followup: None,
        });

        let outcome = classify_table_action(action, probe);

        match outcome {
            TableActionOutcome::Unsupported {
                is_create, risk, ..
            } => {
                assert!(!is_create);
                assert_eq!(risk, ExecutionClassification::AdminDestructive);
            }
            other => panic!("expected Unsupported, got {other:?}"),
        }
    }

    // ── i18n: RiskBadge::label / schema_not_loaded message ──────────────

    const RISK_BADGE_KEYS: &[&str] = &[
        "document.schema_diff.source.risk.destructive",
        "document.schema_diff.source.risk.safe",
        "document.schema_diff.source.risk.warning",
    ];

    #[test]
    fn risk_badge_label_covers_every_variant_and_keys_resolve_in_both_locales() {
        for badge in [RiskBadge::Safe, RiskBadge::Warning, RiskBadge::Destructive] {
            assert!(!badge.label().is_empty());
        }

        for key in RISK_BADGE_KEYS {
            for locale in ["en", "es"] {
                let value = dbflux_i18n::t!(*key, locale = locale);

                assert!(!value.is_empty(), "{key} resolved empty in {locale}");
                assert_ne!(value, *key, "{key} resolved to its own key in {locale}");
                assert_ne!(
                    value,
                    format!("{locale}.{key}"),
                    "{key} missing from {locale} catalog"
                );
            }
        }
    }

    #[test]
    fn risk_badge_label_differs_between_locales() {
        let en = dbflux_i18n::t!(
            "document.schema_diff.source.risk.destructive",
            locale = "en"
        );
        let es = dbflux_i18n::t!(
            "document.schema_diff.source.risk.destructive",
            locale = "es"
        );

        assert_eq!(RiskBadge::Destructive.label(), en);
        assert_eq!(en, "Destructive");
        assert_ne!(en, es);
    }

    #[test]
    fn schema_not_loaded_message_keys_resolve_in_both_locales_and_interpolates() {
        for locale in ["en", "es"] {
            let value = dbflux_i18n::t!(
                "document.schema_diff.source.schema_not_loaded",
                locale = locale
            );

            assert!(!value.is_empty(), "resolved empty in {locale}");
            assert_ne!(
                value, "document.schema_diff.source.schema_not_loaded",
                "resolved to its own key in {locale}"
            );
        }

        let mut schemas: HashMap<String, dbflux_core::DbSchemaInfo> = HashMap::new();
        let err = resolve_same_connection_shallow(&schemas, "atlas_test")
            .expect_err("an unloaded database must error");

        assert!(err.contains("atlas_test"));

        schemas.insert(
            "atlas_test".to_string(),
            db_schema_with_tables("atlas_test", &["users"]),
        );
        assert!(resolve_same_connection_shallow(&schemas, "atlas_test").is_ok());
    }

    #[test]
    fn schema_not_loaded_message_differs_between_locales() {
        let en = dbflux_i18n::t!(
            "document.schema_diff.source.schema_not_loaded",
            locale = "en"
        );
        let es = dbflux_i18n::t!(
            "document.schema_diff.source.schema_not_loaded",
            locale = "es"
        );

        assert_ne!(en, es);
    }
}
