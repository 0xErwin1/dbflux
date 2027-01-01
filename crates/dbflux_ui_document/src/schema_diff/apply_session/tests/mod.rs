use std::sync::{Arc, Mutex};

use dbflux_components::modals::MutationConfirmOutcome;
use dbflux_core::{
    AddColumnRequest, AddForeignKeyRequest, AlterColumnRequest, CodeGenCapabilities, CodeGenerator,
    ColumnInfo, Connection, DatabaseCategory, DbError, DbKind, DdlRejection, DefaultSqlDialect,
    DriverCapabilities, DriverMetadata, DriverMetadataBuilder, DropColumnRequest,
    DropForeignKeyRequest, ExecutionClassification, ForeignKeyInfo, FormattedError, MutationPolicy,
    PreparedTableAlter, QueryHandle, QueryLanguage, QueryRequest, QueryResult, ReadOnlyReason,
    SchemaLoadingStrategy, SchemaSnapshot, SqlDialect, TableAlterOutcome, TableAlterPlanner,
    TableAlterPreview, TableAlterRequest, TableAlterRoute, TableChange, TableInfo, TableRef,
    diff_schema,
};

mod sqlite;

use super::prepare::managed_rejection;
use super::{
    ApplyScope, ChangesetSelection, PolicyGate, PreparationBinding, apply_completion_disposition,
    binding_is_current, confirmation_binding_for_outcome, execute_prepared, highest_classification,
    policy_gate, prepare_changeset, read_only_toast_message, split_refusal,
};
use crate::schema_diff::apply::{DdlApplyDeps, ExecutorError};

struct Generator;

impl CodeGenerator for Generator {
    fn capabilities(&self) -> CodeGenCapabilities {
        CodeGenCapabilities::ADD_COLUMN
            | CodeGenCapabilities::ALTER_COLUMN
            | CodeGenCapabilities::DROP_COLUMN
            | CodeGenCapabilities::FOREIGN_KEYS
    }

    fn generate_add_column(&self, request: &AddColumnRequest) -> Result<Vec<String>, DdlRejection> {
        Ok(vec![format!(
            "ADD COLUMN {}.{}",
            request.table_name, request.column_name
        )])
    }

    fn generate_drop_column(
        &self,
        request: &DropColumnRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Ok(vec![format!(
            "DROP COLUMN {}.{}",
            request.table_name, request.column_name
        )])
    }

    fn generate_alter_column(
        &self,
        request: &AlterColumnRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Ok(vec![format!(
            "ALTER COLUMN {}.{}",
            request.table_name, request.column_name
        )])
    }

    fn generate_add_foreign_key(&self, request: &AddForeignKeyRequest) -> Option<String> {
        Some(format!(
            "ADD FK {} ON {}",
            request.constraint_name, request.table_name
        ))
    }

    fn generate_drop_foreign_key(&self, request: &DropForeignKeyRequest) -> Option<String> {
        Some(format!(
            "DROP FK {} ON {}",
            request.constraint_name, request.table_name
        ))
    }
}

type Calls = Arc<Mutex<Vec<String>>>;

struct Planner {
    calls: Calls,
    /// Prepares answered so far, so a later one can describe a different plan.
    prepares: std::sync::atomic::AtomicUsize,
    /// Whether every prepare after the first describes a changed plan.
    drifts: bool,
}

struct Prepared {
    calls: Calls,
    preview: TableAlterPreview,
}

impl TableAlterPlanner for Planner {
    fn prepare(&self, request: &TableAlterRequest) -> Result<Box<dyn PreparedTableAlter>, DbError> {
        record(&self.calls, &format!("PREPARE {}", request.table.name));
        let earlier = self
            .prepares
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let changed = if self.drifts && earlier > 0 {
            " (changed)"
        } else {
            ""
        };
        Ok(Box::new(Prepared {
            calls: Arc::clone(&self.calls),
            preview: TableAlterPreview {
                route: TableAlterRoute::Rebuild,
                statements: vec![format!("managed {}{changed}", request.table.name)],
                warnings: vec![
                    format!("note for {}", request.table.name),
                    "validated when execution begins".to_string(),
                ],
                table_atomic: true,
                driver_managed: true,
            },
        }))
    }
}

impl PreparedTableAlter for Prepared {
    fn preview(&self) -> &TableAlterPreview {
        &self.preview
    }

    fn execute(self: Box<Self>) -> Result<TableAlterOutcome, DbError> {
        record(&self.calls, "MANAGED EXECUTE");
        Ok(TableAlterOutcome {
            statement_count: 1,
            table_atomic: true,
        })
    }
}

fn record(calls: &Calls, entry: &str) {
    calls
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(entry.to_string());
}

struct Fake {
    meta: DriverMetadata,
    transactional: bool,
    calls: Calls,
    planner: Option<Planner>,
    fail_on: Option<&'static str>,
    /// The machine that ran every statement without an audit row, when the
    /// test says so.
    unaudited_on: Mutex<Option<String>>,
}

impl Fake {
    /// From now on every statement answers as run by `machine` without an
    /// audit row.
    fn stop_auditing_on(&self, machine: &str) {
        *self
            .unaudited_on
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(machine.to_string());
    }

    fn new(transactional: bool, with_planner: bool, fail_on: Option<&'static str>) -> Arc<Self> {
        Self::build(transactional, with_planner, fail_on, false)
    }

    /// A connection whose planner describes a different plan each time after
    /// the first, like a database another statement has changed.
    fn with_drifting_planner() -> Arc<Self> {
        Self::build(true, true, None, true)
    }

    fn build(
        transactional: bool,
        with_planner: bool,
        fail_on: Option<&'static str>,
        drifts: bool,
    ) -> Arc<Self> {
        let calls: Calls = Arc::default();
        Arc::new(Self {
            meta: DriverMetadataBuilder::new(
                "test",
                "Test",
                DatabaseCategory::Relational,
                QueryLanguage::Sql,
            )
            .capabilities(DriverCapabilities::TRANSACTIONS)
            .build(),
            transactional,
            planner: with_planner.then(|| Planner {
                calls: Arc::clone(&calls),
                prepares: std::sync::atomic::AtomicUsize::new(0),
                drifts,
            }),
            calls,
            fail_on,
            unaudited_on: Mutex::new(None),
        })
    }

    fn recorded(&self) -> Vec<String> {
        self.calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

impl Connection for Fake {
    fn metadata(&self) -> &DriverMetadata {
        &self.meta
    }

    fn ping(&self) -> Result<(), DbError> {
        Ok(())
    }

    fn close(&mut self) -> Result<(), DbError> {
        Ok(())
    }

    fn execute(&self, request: &QueryRequest) -> Result<QueryResult, DbError> {
        record(&self.calls, &request.sql);
        if let Some(needle) = self.fail_on
            && request.sql.contains(needle)
        {
            return Err(DbError::QueryFailed(FormattedError::new(
                "simulated failure",
            )));
        }
        let mut result = QueryResult::empty();
        if let Some(machine) = self
            .unaudited_on
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
        {
            result.set_audit_gap(Some(dbflux_core::AuditGap {
                machine,
                detail: "not written".to_string(),
            }));
        }
        Ok(result)
    }

    fn cancel(&self, _handle: &QueryHandle) -> Result<(), DbError> {
        Ok(())
    }

    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        Err(DbError::NotSupported("stub".to_string()))
    }

    fn kind(&self) -> DbKind {
        DbKind::Postgres
    }

    fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
        SchemaLoadingStrategy::SingleDatabase
    }

    fn dialect(&self) -> &dyn SqlDialect {
        &DefaultSqlDialect
    }

    fn code_generator(&self) -> &dyn CodeGenerator {
        &Generator
    }

    fn supports_transactional_ddl(&self) -> bool {
        self.transactional
    }

    fn table_alter_planner(&self) -> Option<&dyn TableAlterPlanner> {
        self.planner
            .as_ref()
            .map(|planner| planner as &dyn TableAlterPlanner)
    }

    fn generate_code(&self, generator_id: &str, table: &TableInfo) -> Result<String, DbError> {
        match generator_id {
            "drop_table" => Ok(format!("DROP TABLE {}", table.name)),
            other => Err(DbError::NotSupported(other.to_string())),
        }
    }

    fn generate_code_with_creation_metadata(
        &self,
        generator_id: &str,
        table: &TableInfo,
        _metadata: Option<&dbflux_core::TableCreationMetadata>,
    ) -> Result<String, DbError> {
        match generator_id {
            "create_table" => Ok(format!("CREATE TABLE {}", table.name)),
            other => Err(DbError::NotSupported(other.to_string())),
        }
    }
}

fn deps(connection: &Arc<Fake>) -> DdlApplyDeps {
    DdlApplyDeps {
        connection: Arc::clone(connection) as Arc<dyn Connection>,
        database: None,
        event_sink: None,
        connection_id: "connection".to_string(),
        driver_id: "test".to_string(),
        policy: MutationPolicy::Allowed,
        read_only_reason: None,
        notices: Default::default(),
    }
}

fn foreign_key(name: &str, column: &str, target: &str) -> ForeignKeyInfo {
    ForeignKeyInfo {
        name: name.to_string(),
        columns: vec![column.to_string()],
        referenced_table: target.to_string(),
        referenced_schema: Some("public".to_string()),
        referenced_columns: vec!["id".to_string()],
        on_delete: None,
        on_update: None,
    }
}

fn table(name: &str, columns: &[&str], keys: Vec<ForeignKeyInfo>) -> TableInfo {
    TableInfo {
        name: name.to_string(),
        schema: Some("public".to_string()),
        columns: Some(
            columns
                .iter()
                .enumerate()
                .map(|(position, name)| ColumnInfo {
                    name: name.to_string(),
                    type_name: "integer".to_string(),
                    nullable: true,
                    is_primary_key: position == 0,
                    default_value: None,
                    enum_values: None,
                })
                .collect(),
        ),
        indexes: None,
        foreign_keys: Some(keys),
        constraints: Some(Vec::new()),
        sample_fields: None,
        presentation: Default::default(),
        child_items: None,
        storage_hints: None,
        pseudo_columns: Box::default(),
    }
}

fn selection(changes: Vec<TableChange>) -> ChangesetSelection {
    ChangesetSelection {
        changes,
        creation_metadata: Vec::new(),
        copy_schema: None,
    }
}

fn position(calls: &[String], statement: &str) -> usize {
    calls
        .iter()
        .position(|call| call == statement)
        .unwrap_or_else(|| panic!("{statement} not run: {calls:?}"))
}

/// A new parent and a child with a key to it, plus a dropped table that a
/// kept table still references.
fn cross_table_before_and_changes() -> (Vec<TableInfo>, Vec<TableChange>) {
    let before = vec![
        table("legacy_parent", &["id"], Vec::new()),
        table(
            "legacy_child",
            &["id", "parent_id"],
            vec![foreign_key("legacy_child_fk", "parent_id", "legacy_parent")],
        ),
    ];
    let after = [
        table("legacy_child", &["id", "parent_id"], Vec::new()),
        table(
            "new_child",
            &["id", "parent_id"],
            vec![foreign_key("new_child_fk", "parent_id", "new_parent")],
        ),
        table("new_parent", &["id"], Vec::new()),
    ];
    let changes = diff_schema(&before, &after);
    (before, changes)
}

#[test]
fn an_apply_a_machine_could_not_audit_hands_each_gap_to_the_run_once() {
    let (before, changes) = cross_table_before_and_changes();
    let connection = Fake::new(true, false, None);
    connection.stop_auditing_on("vps-agents");
    let connection_dyn: Arc<dyn Connection> = connection.clone();
    let prepared = prepare_changeset(
        &connection_dyn,
        deps(&connection),
        &before,
        &selection(changes),
    )
    .unwrap();

    let outcome = execute_prepared(prepared).unwrap();

    assert_eq!(
        outcome.audit_gaps,
        vec![dbflux_core::AuditGap {
            machine: "vps-agents".to_string(),
            detail: "not written".to_string(),
        }],
        "BEGIN, every statement and COMMIT said it, and it is told once"
    );
}

#[test]
fn a_failed_apply_still_hands_over_the_gaps_of_what_ran() {
    let (before, changes) = cross_table_before_and_changes();
    let connection = Fake::new(true, false, Some("CREATE TABLE new_child"));
    connection.stop_auditing_on("vps-agents");
    let connection_dyn: Arc<dyn Connection> = connection.clone();
    let prepared = prepare_changeset(
        &connection_dyn,
        deps(&connection),
        &before,
        &selection(changes),
    )
    .unwrap();

    let failure = execute_prepared(prepared).err().unwrap();

    assert_eq!(failure.audit_gaps.len(), 1, "{failure:?}");
    assert_eq!(failure.audit_gaps[0].machine, "vps-agents");
}

#[test]
fn an_audited_apply_hands_no_gap_to_the_run() {
    let (before, changes) = cross_table_before_and_changes();
    let connection = Fake::new(true, false, None);
    let connection_dyn: Arc<dyn Connection> = connection.clone();
    let prepared = prepare_changeset(
        &connection_dyn,
        deps(&connection),
        &before,
        &selection(changes),
    )
    .unwrap();

    let outcome = execute_prepared(prepared).unwrap();

    assert!(outcome.audit_gaps.is_empty());
}

#[test]
fn a_cross_table_selection_runs_in_plan_order_as_one_transaction() {
    let (before, changes) = cross_table_before_and_changes();
    let connection = Fake::new(true, false, None);
    let connection_dyn: Arc<dyn Connection> = connection.clone();

    let prepared = prepare_changeset(
        &connection_dyn,
        deps(&connection),
        &before,
        &selection(changes),
    )
    .unwrap();
    assert!(prepared.atomic);
    assert_eq!(prepared.unit_count(), 1);
    assert_eq!(prepared.table_count(), 4);

    let outcome = execute_prepared(prepared).unwrap();

    let calls = connection.recorded();
    assert_eq!(calls.first().map(String::as_str), Some("BEGIN"));
    assert_eq!(calls.last().map(String::as_str), Some("COMMIT"));
    assert_eq!(calls.iter().filter(|call| *call == "BEGIN").count(), 1);
    assert!(
        position(&calls, "CREATE TABLE new_parent") < position(&calls, "CREATE TABLE new_child")
    );
    assert!(
        position(&calls, "CREATE TABLE new_child")
            < position(&calls, "ADD FK new_child_fk ON new_child")
    );
    assert!(
        position(&calls, "DROP FK legacy_child_fk ON legacy_child")
            < position(&calls, "DROP TABLE legacy_parent")
    );
    assert_eq!(outcome.statements_applied, 5);
    assert_eq!(outcome.tables_applied, 4);
}

#[test]
fn the_review_rows_follow_the_apply_order() {
    let (before, changes) = cross_table_before_and_changes();
    let connection = Fake::new(true, false, None);
    let connection_dyn: Arc<dyn Connection> = connection.clone();

    let prepared = prepare_changeset(
        &connection_dyn,
        deps(&connection),
        &before,
        &selection(changes.clone()),
    )
    .unwrap();

    let rows = prepared.review_rows();
    let tables_in_order: Vec<String> = rows
        .iter()
        .map(|row| match &changes[row.table_change] {
            TableChange::TableAdded(info) => format!("add {}", info.name),
            TableChange::TableRemoved(table) => format!("drop {}", table.name),
            TableChange::TableModified { table, .. } => format!("modify {}", table.name),
        })
        .collect();
    let parent = tables_in_order
        .iter()
        .position(|row| row == "add new_parent");
    let child = tables_in_order
        .iter()
        .position(|row| row == "add new_child");
    assert!(parent < child, "{tables_in_order:?}");
}

#[test]
fn only_the_selected_changes_reach_the_database() {
    let (before, changes) = cross_table_before_and_changes();
    let only_new_parent: Vec<TableChange> = changes
        .into_iter()
        .filter(
            |change| matches!(change, TableChange::TableAdded(info) if info.name == "new_parent"),
        )
        .collect();
    let connection = Fake::new(true, false, None);
    let connection_dyn: Arc<dyn Connection> = connection.clone();

    let prepared = prepare_changeset(
        &connection_dyn,
        deps(&connection),
        &before,
        &selection(only_new_parent),
    )
    .unwrap();
    assert_eq!(prepared.executable_preview(), "CREATE TABLE new_parent;");
    execute_prepared(prepared).unwrap();

    assert_eq!(
        connection.recorded(),
        ["BEGIN", "CREATE TABLE new_parent", "COMMIT"]
    );
}

#[test]
fn a_refusal_from_the_planner_runs_nothing() {
    let orphan = table(
        "orphan",
        &["id", "parent_id"],
        vec![foreign_key("orphan_fk", "parent_id", "missing")],
    );
    let changes = diff_schema(&[], &[orphan]);
    let connection = Fake::new(true, false, None);
    let connection_dyn: Arc<dyn Connection> = connection.clone();

    let refusal = prepare_changeset(&connection_dyn, deps(&connection), &[], &selection(changes))
        .err()
        .unwrap();

    assert!(
        matches!(&refusal, ExecutorError::Generation(reason) if reason.contains("missing")),
        "{refusal:?}"
    );
    assert!(connection.recorded().is_empty());
}

#[test]
fn a_managed_table_next_to_the_unit_makes_the_apply_non_atomic() {
    let parent = table("parent", &["id", "name"], Vec::new());
    let mut parent_after = parent.clone();
    if let Some(columns) = parent_after.columns.as_mut() {
        columns[1].type_name = "bigint".to_string();
    }
    let fresh = table("fresh", &["id"], Vec::new());
    let before = vec![parent];
    let changes = diff_schema(&before, &[parent_after, fresh]);
    let connection = Fake::new(true, true, None);
    let connection_dyn: Arc<dyn Connection> = connection.clone();

    let prepared = prepare_changeset(
        &connection_dyn,
        deps(&connection),
        &before,
        &selection(changes),
    )
    .unwrap();

    assert!(!prepared.atomic);
    assert_eq!(prepared.unit_count(), 2);
    assert!(
        prepared
            .warnings
            .iter()
            .any(|warning| warning.contains("not atomic")),
        "{:?}",
        prepared.warnings
    );

    let outcome = execute_prepared(prepared).unwrap();

    assert_eq!(
        connection.recorded(),
        [
            "PREPARE parent",
            "BEGIN",
            "CREATE TABLE fresh",
            "COMMIT",
            "PREPARE parent",
            "MANAGED EXECUTE"
        ],
        "the managed plan is prepared again after the legacy unit ran"
    );
    assert_eq!(outcome.tables_applied, 2);
}

#[test]
fn a_non_transactional_failure_counts_the_committed_table_and_names_the_failing_one() {
    let changes = diff_schema(
        &[],
        &[
            table("alpha", &["id"], Vec::new()),
            table("beta", &["id"], Vec::new()),
        ],
    );
    let connection = Fake::new(false, false, Some("CREATE TABLE beta"));
    let connection_dyn: Arc<dyn Connection> = connection.clone();

    let prepared =
        prepare_changeset(&connection_dyn, deps(&connection), &[], &selection(changes)).unwrap();
    let failure = execute_prepared(prepared).err().unwrap();

    assert_eq!(failure.statements_applied, 1);
    assert_eq!(failure.tables_applied, 1, "{failure:?}");
    assert!(failure.failed_table.contains("beta"), "{failure:?}");
    assert_eq!(failure.tables_remaining, 0);
}

#[test]
fn a_failure_before_a_managed_table_leaves_it_among_the_remaining() {
    let parent = table("parent", &["id", "name"], Vec::new());
    let mut parent_after = parent.clone();
    if let Some(columns) = parent_after.columns.as_mut() {
        columns[1].type_name = "bigint".to_string();
    }
    let before = vec![parent];
    let changes = diff_schema(
        &before,
        &[
            parent_after,
            table("fresh", &["id"], Vec::new()),
            table("other", &["id"], Vec::new()),
        ],
    );
    let connection = Fake::new(false, true, Some("CREATE TABLE other"));
    let connection_dyn: Arc<dyn Connection> = connection.clone();

    let prepared = prepare_changeset(
        &connection_dyn,
        deps(&connection),
        &before,
        &selection(changes),
    )
    .unwrap();
    let failure = execute_prepared(prepared).err().unwrap();

    assert_eq!(failure.total_tables, 3);
    assert_eq!(failure.tables_applied, 1);
    assert_eq!(failure.tables_remaining, 1);
    assert_eq!(failure.statements_applied, 1);
    assert_eq!(failure.failed_table, "public.other");
    assert!(
        !connection
            .recorded()
            .contains(&"MANAGED EXECUTE".to_string())
    );
}

#[test]
fn a_transactional_failure_reports_that_nothing_was_applied() {
    let changes = diff_schema(
        &[],
        &[
            table("alpha", &["id"], Vec::new()),
            table("beta", &["id"], Vec::new()),
        ],
    );
    let connection = Fake::new(true, false, Some("CREATE TABLE beta"));
    let connection_dyn: Arc<dyn Connection> = connection.clone();

    let prepared =
        prepare_changeset(&connection_dyn, deps(&connection), &[], &selection(changes)).unwrap();
    let failure = execute_prepared(prepared).err().unwrap();

    assert_eq!(failure.tables_applied, 0);
    assert_eq!(failure.statements_applied, 0);
    assert_eq!(failure.tables_remaining, 0);
    assert!(failure.message.contains("rolled back"), "{failure:?}");
    assert!(
        failure.message.contains("nothing of this unit was applied"),
        "{failure:?}"
    );
    assert_eq!(
        connection.recorded().last().map(String::as_str),
        Some("ROLLBACK")
    );
}

#[test]
fn a_table_only_touched_by_a_dependent_key_is_not_counted_as_applied() {
    let before = vec![
        table("parent", &["id"], Vec::new()),
        table(
            "child",
            &["id", "parent_id"],
            vec![foreign_key("child_parent_fk", "parent_id", "parent")],
        ),
    ];
    let drop_parent = vec![TableChange::TableRemoved(TableRef::with_schema(
        "public", "parent",
    ))];
    let connection = Fake::new(true, false, None);
    let connection_dyn: Arc<dyn Connection> = connection.clone();

    let prepared = prepare_changeset(
        &connection_dyn,
        deps(&connection),
        &before,
        &selection(drop_parent),
    )
    .unwrap();
    assert_eq!(prepared.table_count(), 1);
    let outcome = execute_prepared(prepared).unwrap();

    assert_eq!(outcome.statements_applied, 2);
    assert_eq!(outcome.tables_applied, 1);
    assert_eq!(
        connection.recorded(),
        [
            "BEGIN",
            "DROP FK child_parent_fk ON child",
            "DROP TABLE parent",
            "COMMIT"
        ]
    );
}

#[test]
fn a_single_table_unit_keeps_that_table_as_its_label() {
    let before = vec![table("users", &["id"], Vec::new())];
    let after = [table("users", &["id", "email"], Vec::new())];
    let changes = diff_schema(&before, &after);
    let connection = Fake::new(false, false, Some("ADD COLUMN"));
    let connection_dyn: Arc<dyn Connection> = connection.clone();

    let prepared = prepare_changeset(
        &connection_dyn,
        deps(&connection),
        &before,
        &selection(changes),
    )
    .unwrap();
    let failure = execute_prepared(prepared).err().unwrap();

    assert_eq!(failure.failed_table, "public.users");
    assert_eq!(failure.tables_applied, 0);
    assert_eq!(failure.tables_remaining, 0);
}

#[test]
fn the_policy_gate_refuses_read_only_and_defers_approval() {
    assert_eq!(
        policy_gate(MutationPolicy::Allowed, None),
        PolicyGate::Proceed
    );
    assert_eq!(
        policy_gate(
            MutationPolicy::ReadOnly,
            Some(ReadOnlyReason::ProfileSetting)
        ),
        PolicyGate::ReadOnly(read_only_toast_message(Some(
            ReadOnlyReason::ProfileSetting
        )))
    );
    assert_eq!(
        policy_gate(MutationPolicy::ReadOnly, None),
        PolicyGate::ReadOnly(read_only_toast_message(None))
    );
    assert_eq!(
        policy_gate(MutationPolicy::ApprovalRequired, None),
        PolicyGate::ApprovalRequired
    );
}

#[test]
fn approval_is_queued_under_the_highest_risk() {
    assert_eq!(
        highest_classification([
            ExecutionClassification::AdminSafe,
            ExecutionClassification::AdminDestructive,
            ExecutionClassification::Admin,
        ]),
        ExecutionClassification::AdminDestructive
    );
    assert_eq!(
        highest_classification([]),
        ExecutionClassification::AdminSafe
    );
}

#[test]
fn the_scope_gives_the_modal_its_counts_target_and_opt_in() {
    let scope = ApplyScope::new(3, Some("shop"), true);
    assert_eq!(scope.target_label, "shop");

    let request = scope.confirm_request("DROP TABLE a;".to_string());
    assert_eq!(request.summary, scope.summary());
    assert_eq!(request.type_to_confirm, "APPLY");
    assert_eq!(request.sql_preview, "DROP TABLE a;");
    assert!(request.require_opt_in);

    let safe = ApplyScope::new(1, None, false);
    assert!(!safe.confirm_request(String::new()).require_opt_in);
}

#[test]
fn a_binding_is_current_only_for_its_ticket_and_context() {
    assert!(binding_is_current(2, 2, &"ctx", Some(&"ctx")));
    assert!(!binding_is_current(3, 2, &"ctx", Some(&"ctx")));
    assert!(!binding_is_current(2, 2, &"ctx", Some(&"other")));
    assert!(!binding_is_current(2, 2, &"ctx", None));
}

#[test]
fn a_confirmation_outlives_neither_a_cancel_nor_a_context_change() {
    let binding = || PreparationBinding {
        ticket: 1,
        context: "ctx",
    };
    assert!(
        confirmation_binding_for_outcome(
            Some(binding()),
            &MutationConfirmOutcome::Cancelled,
            Some(&"ctx")
        )
        .is_none()
    );
    assert!(
        confirmation_binding_for_outcome(
            Some(binding()),
            &MutationConfirmOutcome::Confirmed,
            Some(&"changed")
        )
        .is_none()
    );
    assert_eq!(
        confirmation_binding_for_outcome(
            Some(binding()),
            &MutationConfirmOutcome::Confirmed,
            Some(&"ctx")
        ),
        Some(binding())
    );
}

#[test]
fn a_completion_publishes_only_for_the_active_binding_and_current_context() {
    let active = PreparationBinding {
        ticket: 1,
        context: "ctx",
    };
    let publishes = apply_completion_disposition(Some(&active), &active, Some(&"ctx"), false);
    assert!(publishes.releases_active_binding && publishes.publishes_document);

    let stale_context = apply_completion_disposition(Some(&active), &active, Some(&"new"), true);
    assert!(stale_context.releases_loading_state && !stale_context.publishes_document);
    assert!(stale_context.reports_error_globally);

    let newer = PreparationBinding {
        ticket: 2,
        context: "ctx",
    };
    let superseded = apply_completion_disposition(Some(&newer), &active, Some(&"ctx"), false);
    assert!(!superseded.releases_active_binding && !superseded.publishes_document);
}

#[test]
fn the_preview_terminates_every_statement_once() {
    let statements = vec![
        "CREATE TABLE a (id int);".to_string(),
        "CREATE TABLE b (id int)".to_string(),
    ];

    assert_eq!(
        super::prepare::preview_text(&statements),
        "CREATE TABLE a (id int);\n\nCREATE TABLE b (id int);"
    );
}

#[test]
fn a_managed_rejection_is_a_sentence_naming_the_table_and_the_cause() {
    let table = TableRef {
        schema: Some("main".to_string()),
        name: "orders".to_string(),
    };
    let error = DbError::NotSupported(
        "SQLite cannot validate the column additions on main.orders: no such table".to_string(),
    );

    let message = managed_rejection(&table, &error);
    let (sentence, details) = split_refusal(&message);

    assert_eq!(
        sentence,
        "main.orders can't be altered as requested: SQLite cannot validate the column additions on main.orders: no such table"
    );
    assert!(!sentence.contains("Operation not supported"));
    assert!(!sentence.contains("managed table alteration rejected"));
    let details = details.expect("the driver chain stays available");
    assert!(details.starts_with("main.orders: managed table alteration rejected: "));
    assert!(details.contains("Operation not supported"));
}

#[test]
fn a_refusal_without_a_driver_chain_is_only_a_sentence() {
    assert_eq!(
        split_refusal("cycle between a and b"),
        ("cycle between a and b", None)
    );
    assert_eq!(split_refusal("sentence\n  "), ("sentence", None));
}

#[test]
fn each_managed_table_keeps_the_warnings_its_own_planner_raised() {
    let alpha = table("alpha", &["id", "name"], Vec::new());
    let beta = table("beta", &["id", "name"], Vec::new());
    let mut alpha_after = alpha.clone();
    let mut beta_after = beta.clone();
    for after in [&mut alpha_after, &mut beta_after] {
        if let Some(columns) = after.columns.as_mut() {
            columns[1].type_name = "bigint".to_string();
        }
    }
    let before = vec![alpha, beta];
    let changes = diff_schema(&before, &[alpha_after, beta_after]);
    let connection = Fake::new(true, true, None);
    let connection_dyn: Arc<dyn Connection> = connection.clone();

    let prepared = prepare_changeset(
        &connection_dyn,
        deps(&connection),
        &before,
        &selection(changes),
    )
    .unwrap();

    let per_table: Vec<(String, Vec<String>)> = prepared
        .managed_warnings()
        .into_iter()
        .map(|(table, warnings)| (table.name, warnings))
        .collect();
    assert_eq!(
        per_table,
        [
            (
                "alpha".to_string(),
                vec![
                    "note for alpha".to_string(),
                    "validated when execution begins".to_string()
                ]
            ),
            (
                "beta".to_string(),
                vec![
                    "note for beta".to_string(),
                    "validated when execution begins".to_string()
                ]
            ),
        ]
    );
    assert_eq!(
        prepared.warnings[..4],
        [
            "note for alpha",
            "validated when execution begins",
            "note for beta",
            "validated when execution begins"
        ],
        "the flat list the schema diff shows keeps its order and content"
    );
    assert!(prepared.warnings[4].contains("not atomic"));
    assert_eq!(prepared.warnings.len(), 5);
}

fn parent_retyped_with_a_new_table() -> (Vec<TableInfo>, Vec<TableChange>) {
    let parent = table("parent", &["id", "name"], Vec::new());
    let mut parent_after = parent.clone();
    if let Some(columns) = parent_after.columns.as_mut() {
        columns[1].type_name = "bigint".to_string();
    }
    let before = vec![parent];
    let changes = diff_schema(
        &before,
        &[parent_after, table("fresh", &["id"], Vec::new())],
    );
    (before, changes)
}

#[test]
fn a_managed_plan_that_changed_since_the_confirmation_is_refused_before_it_runs() {
    let (before, changes) = parent_retyped_with_a_new_table();
    let connection = Fake::with_drifting_planner();
    let connection_dyn: Arc<dyn Connection> = connection.clone();
    let prepared = prepare_changeset(
        &connection_dyn,
        deps(&connection),
        &before,
        &selection(changes),
    )
    .unwrap();

    let failure = execute_prepared(prepared).err().unwrap();

    assert_eq!(
        connection.recorded(),
        [
            "PREPARE parent",
            "BEGIN",
            "CREATE TABLE fresh",
            "COMMIT",
            "PREPARE parent"
        ],
        "the changed plan never executes"
    );
    assert_eq!(failure.failed_table, "public.parent");
    assert_eq!(failure.tables_applied, 1, "the legacy unit stays applied");
    assert_eq!(failure.total_tables, 2);
    assert_eq!(failure.tables_remaining, 0);
    assert_eq!(failure.statements_applied, 1);
    assert!(
        failure
            .message
            .contains("no longer matches what was confirmed")
            && failure.message.contains("earlier steps of this apply"),
        "{}",
        failure.message
    );
}

#[test]
fn the_first_unit_is_never_prepared_again() {
    let parent = table("parent", &["id", "name"], Vec::new());
    let mut parent_after = parent.clone();
    if let Some(columns) = parent_after.columns.as_mut() {
        columns[1].type_name = "bigint".to_string();
    }
    let before = vec![parent];
    let changes = diff_schema(&before, &[parent_after]);
    let connection = Fake::with_drifting_planner();
    let connection_dyn: Arc<dyn Connection> = connection.clone();
    let prepared = prepare_changeset(
        &connection_dyn,
        deps(&connection),
        &before,
        &selection(changes),
    )
    .unwrap();

    execute_prepared(prepared).unwrap();

    assert_eq!(connection.recorded(), ["PREPARE parent", "MANAGED EXECUTE"]);
}

fn names(tables: &[TableRef]) -> Vec<&str> {
    tables.iter().map(|table| table.name.as_str()).collect()
}

#[test]
fn the_executable_preview_leaves_out_what_the_driver_plans_itself() {
    let (before, changes) = parent_retyped_with_a_new_table();
    let connection = Fake::new(true, true, None);
    let connection_dyn: Arc<dyn Connection> = connection.clone();
    let prepared = prepare_changeset(
        &connection_dyn,
        deps(&connection),
        &before,
        &selection(changes),
    )
    .unwrap();

    assert_eq!(prepared.executable_preview(), "CREATE TABLE fresh;");
    let managed = prepared.managed_previews();
    assert_eq!(managed.len(), 1);
    assert_eq!(managed[0].table.name, "parent");
    assert_eq!(managed[0].statements, ["managed parent"]);
    assert!(
        managed[0].driver_managed,
        "the planner's steps are illustrative"
    );
    assert_eq!(managed[0].route, dbflux_core::TableAlterRoute::Rebuild);
}

#[test]
fn the_confirm_preview_adds_one_note_line_per_rebuilt_table() {
    let (before, changes) = parent_retyped_with_a_new_table();
    let connection = Fake::new(true, true, None);
    let connection_dyn: Arc<dyn Connection> = connection.clone();
    let prepared = prepare_changeset(
        &connection_dyn,
        deps(&connection),
        &before,
        &selection(changes),
    )
    .unwrap();

    let preview = prepared.confirm_preview(|table| table.name.clone());

    assert!(
        preview.starts_with("CREATE TABLE fresh;\n\n--"),
        "{preview}"
    );
    assert_eq!(
        preview
            .lines()
            .filter(|line| line.starts_with("--"))
            .count(),
        1
    );
    assert!(preview.contains("parent"), "{preview}");
    assert!(!preview.contains("managed parent"), "{preview}");
}

#[test]
fn a_selection_without_a_rebuild_confirms_exactly_the_statements() {
    let (before, changes) = cross_table_before_and_changes();
    let connection = Fake::new(true, false, None);
    let connection_dyn: Arc<dyn Connection> = connection.clone();
    let prepared = prepare_changeset(
        &connection_dyn,
        deps(&connection),
        &before,
        &selection(changes),
    )
    .unwrap();

    assert_eq!(
        prepared.confirm_preview(|table| table.name.clone()),
        prepared.executable_preview()
    );
    assert!(!prepared.executable_preview().contains("--"));
}

fn two_new_tables() -> Vec<TableChange> {
    diff_schema(
        &[],
        &[
            table("alpha", &["id"], Vec::new()),
            table("beta", &["id"], Vec::new()),
        ],
    )
}

fn assert_lists_match_counts(failure: &super::ApplyRunFailure) {
    assert_eq!(failure.tables_applied, failure.applied.len(), "{failure:?}");
    assert_eq!(
        failure.tables_remaining,
        failure.not_attempted.len(),
        "{failure:?}"
    );
    assert_eq!(
        failure.applied.len()
            + usize::from(failure.failed.is_some())
            + failure.unfinished.len()
            + failure.not_attempted.len(),
        failure.total_tables,
        "{failure:?}"
    );
}

#[test]
fn a_transactional_failure_lists_the_whole_unit_as_not_applied() {
    let connection = Fake::new(true, false, Some("CREATE TABLE beta"));
    let connection_dyn: Arc<dyn Connection> = connection.clone();
    let prepared = prepare_changeset(
        &connection_dyn,
        deps(&connection),
        &[],
        &selection(two_new_tables()),
    )
    .unwrap();

    let failure = execute_prepared(prepared).err().unwrap();

    assert!(failure.applied.is_empty(), "{failure:?}");
    assert_eq!(failure.failed, None, "the transaction does not say which");
    assert_eq!(names(&failure.unfinished), ["alpha", "beta"]);
    assert!(failure.not_attempted.is_empty());
    assert_lists_match_counts(&failure);
}

#[test]
fn a_non_transactional_failure_mid_unit_splits_the_unit_by_statement() {
    let connection = Fake::new(false, false, Some("CREATE TABLE beta"));
    let connection_dyn: Arc<dyn Connection> = connection.clone();
    let prepared = prepare_changeset(
        &connection_dyn,
        deps(&connection),
        &[],
        &selection(two_new_tables()),
    )
    .unwrap();

    let failure = execute_prepared(prepared).err().unwrap();

    assert_eq!(names(&failure.applied), ["alpha"]);
    assert_eq!(
        failure.failed.as_ref().map(|t| t.name.as_str()),
        Some("beta")
    );
    assert!(failure.unfinished.is_empty());
    assert!(failure.not_attempted.is_empty());
    assert_lists_match_counts(&failure);
}

#[test]
fn a_non_transactional_failure_leaves_later_tables_and_managed_units_not_attempted() {
    let parent = table("parent", &["id", "name"], Vec::new());
    let mut parent_after = parent.clone();
    if let Some(columns) = parent_after.columns.as_mut() {
        columns[1].type_name = "bigint".to_string();
    }
    let before = vec![parent];
    let changes = diff_schema(
        &before,
        &[
            parent_after,
            table("alpha", &["id"], Vec::new()),
            table("beta", &["id"], Vec::new()),
            table("gamma", &["id"], Vec::new()),
        ],
    );
    let connection = Fake::new(false, true, Some("CREATE TABLE beta"));
    let connection_dyn: Arc<dyn Connection> = connection.clone();
    let prepared = prepare_changeset(
        &connection_dyn,
        deps(&connection),
        &before,
        &selection(changes),
    )
    .unwrap();

    let failure = execute_prepared(prepared).err().unwrap();

    assert_eq!(names(&failure.applied), ["alpha"]);
    assert_eq!(
        failure.failed.as_ref().map(|t| t.name.as_str()),
        Some("beta")
    );
    assert_eq!(names(&failure.not_attempted), ["gamma", "parent"]);
    assert_lists_match_counts(&failure);
}

#[test]
fn a_managed_unit_failure_names_that_table_and_what_committed_before_it() {
    let (before, changes) = parent_retyped_with_a_new_table();
    let connection = Fake::with_drifting_planner();
    let connection_dyn: Arc<dyn Connection> = connection.clone();
    let prepared = prepare_changeset(
        &connection_dyn,
        deps(&connection),
        &before,
        &selection(changes),
    )
    .unwrap();

    let failure = execute_prepared(prepared).err().unwrap();

    assert_eq!(names(&failure.applied), ["fresh"]);
    assert_eq!(
        failure.failed.as_ref().map(|table| table.name.as_str()),
        Some("parent")
    );
    assert!(failure.unfinished.is_empty());
    assert!(failure.not_attempted.is_empty());
    assert_lists_match_counts(&failure);
}

mod environment {
    use crate::schema_diff::apply_session::environment_allows_apply;
    use dbflux_core::{
        ConnectionEnvironment, ConnectionProfile, DbConfig, EnvironmentCatalog, EnvironmentRef,
        EnvironmentRule, ExecutionClassification,
    };
    use dbflux_ui_base::AppStateEntity;
    use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
    use gpui::{AppContext as _, Entity, TestAppContext};

    /// Asks the apply gate about `classification` in an environment with
    /// `rule`, and returns whether it may run and the last toast title.
    fn ask(
        cx: &mut TestAppContext,
        rule: Option<EnvironmentRule>,
        classification: ExecutionClassification,
    ) -> (bool, Option<String>) {
        cx.update(|cx| {
            let host = cx.new(|_| ToastHost::new());
            cx.set_global(ToastGlobal { host });
        });
        let mut profile = ConnectionProfile::new(
            "pg",
            DbConfig::SQLite {
                path: std::path::PathBuf::from(":memory:"),
                connection_id: None,
            },
        );
        profile.environment = Some(ConnectionEnvironment::Production);
        let profile_id = profile.id;
        let app_state: Entity<AppStateEntity> = cx.update(|cx| {
            cx.new(|_| {
                let runtime = dbflux_storage::bootstrap::StorageRuntime::in_memory()
                    .expect("in-memory storage");
                AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
            })
        });
        cx.update(|cx| {
            app_state.update(cx, |app, _| {
                let mut catalog = EnvironmentCatalog::default();
                if let Some(rule) = rule {
                    catalog.set_rule(
                        EnvironmentRef::BuiltIn(ConnectionEnvironment::Production),
                        rule,
                    );
                }
                app.set_environment_catalog(catalog);
                app.profiles_mut().push(profile);
            })
        });

        let allowed =
            cx.update(|cx| environment_allows_apply(&app_state, profile_id, classification, cx));
        let title = cx.update(|cx| cx.global::<ToastGlobal>().host.read(cx).last_toast_title());
        (allowed, title)
    }

    fn refused() -> Option<String> {
        Some(dbflux_i18n::t!("environment_safety.not_run_title"))
    }

    #[gpui::test]
    fn a_destructive_block_refuses_a_schema_apply_with_a_drop(cx: &mut TestAppContext) {
        let (allowed, title) = ask(
            cx,
            Some(EnvironmentRule::BlockDestructive),
            ExecutionClassification::AdminDestructive,
        );

        assert!(!allowed);
        assert_eq!(title, refused());
    }

    #[gpui::test]
    fn a_destructive_block_lets_a_safe_schema_apply_through(cx: &mut TestAppContext) {
        let (allowed, _) = ask(
            cx,
            Some(EnvironmentRule::BlockDestructive),
            ExecutionClassification::AdminSafe,
        );

        assert!(allowed);
    }

    #[gpui::test]
    fn the_schema_apply_dialog_asks_for_apply_not_the_name_so_typed_and_approval_rules_refuse(
        cx: &mut TestAppContext,
    ) {
        for rule in [
            EnvironmentRule::TypedConfirmation,
            EnvironmentRule::RequireApproval,
        ] {
            let (allowed, title) = ask(cx, Some(rule), ExecutionClassification::Admin);

            assert!(!allowed);
            assert_eq!(title, refused());
        }
    }

    #[gpui::test]
    fn a_warn_only_environment_warns_and_lets_a_schema_apply_run(cx: &mut TestAppContext) {
        let (allowed, title) = ask(
            cx,
            Some(EnvironmentRule::WarnOnly),
            ExecutionClassification::AdminDestructive,
        );

        assert!(allowed);
        assert!(
            title.is_some_and(|title| title != dbflux_i18n::t!("environment_safety.not_run_title"))
        );
    }

    #[gpui::test]
    fn an_environment_without_a_rule_lets_a_schema_apply_run_silently(cx: &mut TestAppContext) {
        let (allowed, title) = ask(cx, None, ExecutionClassification::AdminDestructive);

        assert!(allowed);
        assert_eq!(title, None);
    }
}
