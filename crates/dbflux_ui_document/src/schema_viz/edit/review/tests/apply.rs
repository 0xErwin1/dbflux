//! The Review panel on a connection that records what it runs: opening it,
//! what blocks Apply, the policy re-check, and what happens to the designer
//! after a successful or a partly failed apply.

use std::sync::{Arc, Mutex, MutexGuard};

use dbflux_app::keymap::Command;
use dbflux_components::modals::MutationConfirmOutcome;
use dbflux_core::{
    AddColumnRequest, AddForeignKeyRequest, AlterColumnRequest, CodeGenCapabilities, CodeGenerator,
    ColumnInfo, Connection, DatabaseCategory, DbError, DbKind, DbSchemaInfo, DdlRejection,
    DefaultSqlDialect, DriverCapabilities, DriverMetadata, DriverMetadataBuilder,
    DropColumnRequest, DropForeignKeyRequest, FormattedError, MutationPolicy, PreparedTableAlter,
    QueryHandle, QueryLanguage, QueryRequest, QueryResult, ReadOnlyReason, RenameColumnRequest,
    SchemaLoadingStrategy, SchemaSnapshot, SqlDialect, TableAlterOutcome, TableAlterPlanner,
    TableAlterPreview, TableAlterRequest, TableAlterRoute, TableCreationMetadata, TableInfo,
    TableRef,
};
use dbflux_schema_viz::designer::{DesignOperation, NewColumn};
use dbflux_test_support::fake_driver::FakeDriver;
use gpui::TestAppContext;

use crate::schema_viz::SchemaVizDocument;
use crate::schema_viz::edit::review::{ReviewPhase, model::Blocked};
use crate::schema_viz::edit::tests::{FULL, Harness, customers, harness_on, orders};

#[derive(Default)]
struct DbState {
    tables: Vec<TableInfo>,
    executed: Vec<String>,
    fail_on: Option<String>,
    details_error: Option<String>,
}

struct Generator {
    refuse_add_column: bool,
}

impl CodeGenerator for Generator {
    fn capabilities(&self) -> CodeGenCapabilities {
        FULL
    }

    fn generate_add_column(&self, request: &AddColumnRequest) -> Result<Vec<String>, DdlRejection> {
        if self.refuse_add_column {
            return Err(DdlRejection {
                reason: "this driver cannot add a column".to_string(),
                followup: None,
            });
        }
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
        request: &AlterColumnRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Ok(vec![format!(
            "ALTER TABLE {} ALTER COLUMN {}",
            request.table_name, request.column_name
        )])
    }

    fn generate_rename_column(
        &self,
        request: &RenameColumnRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Ok(vec![format!(
            "ALTER TABLE {} RENAME COLUMN {} TO {}",
            request.table_name, request.from_column, request.to_column
        )])
    }

    fn generate_add_foreign_key(&self, request: &AddForeignKeyRequest) -> Option<String> {
        Some(format!(
            "ALTER TABLE {} ADD CONSTRAINT {}",
            request.table_name, request.constraint_name
        ))
    }

    fn generate_drop_foreign_key(&self, request: &DropForeignKeyRequest) -> Option<String> {
        Some(format!(
            "ALTER TABLE {} DROP CONSTRAINT {}",
            request.table_name, request.constraint_name
        ))
    }
}

/// A driver planner that rebuilds a table in many illustrative steps, as
/// SQLite's does: the steps are lifecycle text, never SQL the apply submits.
struct RebuildPlanner {
    state: Arc<Mutex<DbState>>,
}

struct RebuildPlan {
    table: String,
    preview: TableAlterPreview,
    state: Arc<Mutex<DbState>>,
}

const REBUILD_STEPS: usize = 12;

impl TableAlterPlanner for RebuildPlanner {
    fn prepare(&self, request: &TableAlterRequest) -> Result<Box<dyn PreparedTableAlter>, DbError> {
        let statements = (0..REBUILD_STEPS)
            .map(|step| format!("INTENT: planner step {step} for {}", request.table.name))
            .collect();
        Ok(Box::new(RebuildPlan {
            table: request.table.name.clone(),
            preview: TableAlterPreview {
                route: TableAlterRoute::Rebuild,
                statements,
                warnings: vec![
                    "NOT EXECUTABLE: driver-managed illustrative lifecycle intent only."
                        .to_string(),
                ],
                table_atomic: true,
                driver_managed: true,
            },
            state: Arc::clone(&self.state),
        }))
    }
}

impl PreparedTableAlter for RebuildPlan {
    fn preview(&self) -> &TableAlterPreview {
        &self.preview
    }

    fn execute(self: Box<Self>) -> Result<TableAlterOutcome, DbError> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .executed
            .push(format!("REBUILD {}", self.table));
        Ok(TableAlterOutcome {
            statement_count: REBUILD_STEPS,
            table_atomic: true,
        })
    }
}

/// A relational connection that records the statements it runs and applies
/// the few it understands to its own tables, so a reload reads the result.
struct Db {
    meta: DriverMetadata,
    state: Arc<Mutex<DbState>>,
    generator: Generator,
    transactional: bool,
    planner: Option<RebuildPlanner>,
}

impl Db {
    fn lock(&self) -> MutexGuard<'_, DbState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }
}

fn column(name: &str, primary_key: bool) -> ColumnInfo {
    ColumnInfo {
        name: name.to_string(),
        type_name: "text".to_string(),
        nullable: !primary_key,
        is_primary_key: primary_key,
        default_value: None,
        enum_values: None,
    }
}

impl Connection for Db {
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
        let mut state = self.lock();
        state.executed.push(request.sql.clone());
        if let Some(needle) = &state.fail_on
            && request.sql.contains(needle.as_str())
        {
            return Err(DbError::QueryFailed(FormattedError::new(
                "simulated failure",
            )));
        }

        let words: Vec<&str> = request.sql.split_whitespace().collect();
        match words.as_slice() {
            ["CREATE", "TABLE", name] => {
                let mut table =
                    crate::schema_viz::edit::tests::table(name, &[("id", "text", true)]);
                table.schema = None;
                state.tables.push(table);
            }
            ["ALTER", "TABLE", name, "ADD", "COLUMN", added] => {
                if let Some(columns) = state
                    .tables
                    .iter_mut()
                    .find(|table| table.name == *name)
                    .and_then(|table| table.columns.as_mut())
                {
                    columns.push(column(added, false));
                }
            }
            _ => {}
        }
        Ok(QueryResult::empty())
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
        &self.generator
    }

    fn supports_transactional_ddl(&self) -> bool {
        self.transactional
    }

    fn table_alter_planner(&self) -> Option<&dyn TableAlterPlanner> {
        self.planner
            .as_ref()
            .map(|planner| planner as &dyn TableAlterPlanner)
    }

    fn table_details(
        &self,
        _database: &str,
        _schema: Option<&str>,
        table: &str,
    ) -> Result<TableInfo, DbError> {
        let state = self.lock();
        if let Some(message) = &state.details_error {
            return Err(DbError::connection_failed(message.clone()));
        }
        state
            .tables
            .iter()
            .find(|candidate| candidate.name == table)
            .cloned()
            .ok_or_else(|| DbError::object_not_found(format!("table {table} not found")))
    }

    fn schema_for_database(&self, database: &str) -> Result<DbSchemaInfo, DbError> {
        Ok(DbSchemaInfo {
            name: database.to_string(),
            tables: self.lock().tables.clone(),
            views: Vec::new(),
            custom_types: None,
        })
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
        _metadata: Option<&TableCreationMetadata>,
    ) -> Result<String, DbError> {
        match generator_id {
            "create_table" => Ok(format!("CREATE TABLE {}", table.name)),
            other => Err(DbError::NotSupported(other.to_string())),
        }
    }
}

struct Env<'a> {
    h: Harness<'a>,
    db: Arc<Mutex<DbState>>,
}

struct Options {
    policy: MutationPolicy,
    transactional: bool,
    refuse_add_column: bool,
    /// The connection has a table-alter planner that rebuilds tables itself.
    planner: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            policy: MutationPolicy::Allowed,
            transactional: false,
            refuse_add_column: false,
            planner: false,
        }
    }
}

fn env(cx: &mut TestAppContext, options: Options) -> Env<'_> {
    let mut tables = vec![customers(), orders()];
    for table in &mut tables {
        table.schema = None;
    }
    let db = Arc::new(Mutex::new(DbState {
        tables: tables.clone(),
        ..DbState::default()
    }));
    let shared = Arc::clone(&db);
    let shared_for_planner = Arc::clone(&db);
    let mut h = harness_on(
        cx,
        options.policy,
        FULL,
        tables,
        FakeDriver::new(DbKind::SQLite),
        move |_profile| {
            Arc::new(Db {
                meta: DriverMetadataBuilder::new(
                    "test",
                    "Test",
                    DatabaseCategory::Relational,
                    QueryLanguage::Sql,
                )
                .capabilities(DriverCapabilities::TRANSACTIONS | DriverCapabilities::FOREIGN_KEYS)
                .build(),
                state: shared,
                generator: Generator {
                    refuse_add_column: options.refuse_add_column,
                },
                transactional: options.transactional,
                planner: options.planner.then(|| RebuildPlanner {
                    state: Arc::clone(&shared_for_planner),
                }),
            })
        },
    );
    h.enter_edit();
    Env { h, db }
}

impl Env<'_> {
    fn state(&self) -> MutexGuard<'_, DbState> {
        self.db.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// What ran, without the transaction brackets.
    fn executed(&self) -> Vec<String> {
        self.state()
            .executed
            .iter()
            .filter(|sql| !matches!(sql.as_str(), "BEGIN" | "COMMIT" | "ROLLBACK"))
            .cloned()
            .collect()
    }

    fn stage_column(&mut self, table: &str, name: &str) {
        let table = TableRef {
            schema: None,
            name: table.to_string(),
        };
        let name = name.to_string();
        self.h.with(move |document, _, cx| {
            let staged = document.designer_apply(
                DesignOperation::AddColumn {
                    table,
                    column: NewColumn {
                        name,
                        type_name: "text".to_string(),
                        nullable: true,
                        default_value: None,
                    },
                },
                None,
                cx,
            );
            assert!(staged);
        });
        self.h.window.run_until_parked();
    }

    fn press(&mut self, keys: &str) {
        self.h.window.simulate_keystrokes(keys);
        self.h.window.run_until_parked();
    }

    fn phase(&mut self) -> ReviewPhase {
        self.h.read(|document| document.review.phase)
    }

    fn is_open(&mut self) -> bool {
        self.h.read(|document| document.review.open)
    }

    fn blocked(&mut self) -> Option<Blocked> {
        self.h.read(|document| {
            document
                .review
                .ready
                .as_ref()
                .and_then(|ready| ready.blocked())
        })
    }

    fn rows(&mut self) -> Vec<(Option<usize>, String, Vec<String>)> {
        self.h.read(|document| {
            document
                .review
                .ready
                .as_ref()
                .map(|ready| {
                    ready
                        .model
                        .rows()
                        .iter()
                        .map(|row| (row.order, row.description.clone(), row.statements.clone()))
                        .collect()
                })
                .unwrap_or_default()
        })
    }

    fn modal_open(&mut self) -> bool {
        self.h
            .read(|document| document.confirm_modal.clone())
            .pipe(|modal| self.h.window.update(|_, cx| modal.read(cx).is_visible()))
    }

    /// Presses Apply… the way the button does, and returns the toast it
    /// raised (read before any frame flushes it).
    fn request_apply(&mut self) -> Option<(String, bool)> {
        self.h.with(|document, window, cx| {
            document.request_review_apply(window, cx);
            document
                .pending_toast
                .take()
                .map(|toast| (toast.message, toast.is_error))
        })
    }

    /// Answers the confirmation the way the modal does: it closes itself, then
    /// reports the outcome.
    fn answer(&mut self, outcome: MutationConfirmOutcome) {
        self.h.with(|document, _, cx| {
            document
                .confirm_modal
                .update(cx, |modal, cx| modal.close(cx));
            document.on_review_confirm_outcome(outcome, cx)
        });
        self.h.window.run_until_parked();
    }

    fn confirm(&mut self) {
        self.answer(MutationConfirmOutcome::Confirmed);
    }

    fn set_policy(&mut self, policy: MutationPolicy, reason: Option<ReadOnlyReason>) {
        let profile_id = self.h.profile_id;
        let app_state = self.h.read(|document| document.app_state.clone());
        self.h.window.update(|_, cx| {
            app_state.update(cx, |state, _| {
                if let Some(connected) = state.connections_mut().get_mut(&profile_id) {
                    connected.mutation_policy = policy;
                    connected.read_only_reason = reason;
                }
            });
        });
    }
}

trait Pipe: Sized {
    fn pipe<R>(self, run: impl FnOnce(Self) -> R) -> R {
        run(self)
    }
}

impl<T> Pipe for T {}

fn pending(document: &SchemaVizDocument) -> usize {
    document.edit.summary.pending
}

#[gpui::test]
fn ctrl_enter_opens_the_review_with_the_changes_in_apply_order(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());

    env.press("ctrl-enter");
    assert!(
        !env.is_open(),
        "with nothing pending Ctrl+Enter reviews nothing"
    );

    env.stage_column("orders", "note");
    env.stage_column("customers", "tier");
    env.press("ctrl-enter");

    assert!(env.is_open());
    assert_eq!(env.phase(), ReviewPhase::Ready);
    assert_eq!(
        env.rows(),
        [
            (
                Some(1),
                "Add column tier text".to_string(),
                vec!["ALTER TABLE customers ADD COLUMN tier".to_string()]
            ),
            (
                Some(2),
                "Add column note text".to_string(),
                vec!["ALTER TABLE orders ADD COLUMN note".to_string()]
            ),
        ],
        "the numbers are the planner's order (the schema's table order), not the staging order"
    );
    assert!(env.blocked().is_none());
    assert!(
        env.executed().is_empty(),
        "reviewing runs nothing: {:?}",
        env.executed()
    );
}

#[gpui::test]
fn the_panel_navigates_switches_grouping_and_closes_from_the_keyboard(cx: &mut TestAppContext) {
    use crate::schema_viz::edit::review::ReviewGrouping;

    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.stage_column("customers", "tier");
    env.press("ctrl-enter");

    assert_eq!(env.h.read(|d| d.review.cursor), 0);
    env.press("j");
    assert_eq!(env.h.read(|d| d.review.cursor), 1);
    env.press("j");
    assert_eq!(
        env.h.read(|d| d.review.cursor),
        1,
        "the cursor stops at the end"
    );
    env.press("k");
    assert_eq!(env.h.read(|d| d.review.cursor), 0);

    assert_eq!(env.h.read(|d| d.review.grouping), ReviewGrouping::Table);
    env.press("g");
    assert_eq!(
        env.h.read(|d| d.review.grouping),
        ReviewGrouping::ApplyOrder
    );
    env.press("g");
    assert_eq!(env.h.read(|d| d.review.grouping), ReviewGrouping::Table);

    env.press("escape");
    assert!(!env.is_open(), "Esc closes the panel");
    assert_eq!(
        env.h.read(pending),
        2,
        "the diagram keeps its changes when the panel closes"
    );
}

#[gpui::test]
fn editing_while_the_panel_is_open_prepares_it_again(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.press("ctrl-enter");
    assert_eq!(env.rows().len(), 1);

    env.stage_column("customers", "tier");
    assert_eq!(env.phase(), ReviewPhase::Ready);
    assert_eq!(env.rows().len(), 2);

    env.press("ctrl-z");
    assert_eq!(env.rows().len(), 1, "undo is reviewed too");
}

#[gpui::test]
fn a_change_the_driver_refuses_blocks_apply_with_its_reason_until_it_is_reverted(
    cx: &mut TestAppContext,
) {
    let mut env = env(
        cx,
        Options {
            refuse_add_column: true,
            ..Options::default()
        },
    );
    env.stage_column("orders", "note");
    env.press("ctrl-enter");

    let rows = env.rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, None, "a refused change has no apply number");
    match env.blocked() {
        Some(Blocked::Unsupported { first_reason, .. }) => {
            assert!(
                first_reason.contains("this driver cannot add a column"),
                "{first_reason}"
            )
        }
        other => panic!("Apply must be blocked by the refused change: {other:?}"),
    }

    let toast = env.request_apply().expect("a toast says why");
    assert!(!env.modal_open(), "Apply does not open the confirmation");
    assert!(
        toast.1 && toast.0.contains("this driver cannot add a column"),
        "{toast:?}"
    );
    assert!(env.executed().is_empty());

    env.press("ctrl-z");
    assert_eq!(env.h.read(pending), 0);
    assert!(
        env.blocked().is_some_and(
            |blocked| matches!(blocked, Blocked::Changeset(reason) if reason.is_empty())
        ),
        "with the change reverted there is nothing to apply"
    );
}

#[gpui::test]
fn a_refused_change_next_to_a_good_one_still_blocks_the_whole_set(cx: &mut TestAppContext) {
    let mut env = env(
        cx,
        Options {
            refuse_add_column: true,
            ..Options::default()
        },
    );
    env.stage_column("orders", "note");
    let table = TableRef {
        schema: None,
        name: "customers".to_string(),
    };
    env.h.with(move |document, _, cx| {
        document.designer_apply(
            DesignOperation::DropColumn {
                table,
                column: "email".to_string(),
            },
            None,
            cx,
        )
    });
    env.press("ctrl-enter");

    let numbers: Vec<Option<usize>> = env.rows().into_iter().map(|row| row.0).collect();
    assert_eq!(numbers, [Some(1), None], "{numbers:?}");
    assert!(matches!(
        env.blocked(),
        Some(Blocked::Unsupported { count: 1, .. })
    ));
    let toast = env.request_apply().expect("the reason is toasted");
    assert!(toast.1);
    assert!(!env.modal_open());
    assert!(
        env.executed().is_empty(),
        "nothing runs while a change is refused"
    );
}

#[gpui::test]
fn apply_asks_for_the_hard_confirmation_and_runs_nothing_until_it_is_confirmed(
    cx: &mut TestAppContext,
) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.press("ctrl-enter");
    env.press("ctrl-enter");

    assert!(env.modal_open(), "Ctrl+Enter in the panel is Apply…");
    assert!(env.executed().is_empty());

    env.answer(MutationConfirmOutcome::Cancelled);
    assert!(env.executed().is_empty(), "cancelling runs nothing");
    assert_eq!(env.phase(), ReviewPhase::Ready);
    assert!(env.is_open());
}

#[gpui::test]
fn a_read_only_connection_refuses_apply_even_after_the_panel_opened(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.press("ctrl-enter");

    env.set_policy(
        MutationPolicy::ReadOnly,
        Some(ReadOnlyReason::ProfileSetting),
    );
    let toast = env.request_apply().expect("the refusal is reported");

    assert!(!env.modal_open());
    assert_eq!(
        toast,
        (
            crate::schema_diff::apply_session::read_only_toast_message(Some(
                ReadOnlyReason::ProfileSetting
            )),
            true
        )
    );
    assert!(env.executed().is_empty());
    assert_eq!(env.h.read(pending), 1, "the staged change is kept");
}

#[gpui::test]
fn a_confirmation_does_not_run_after_the_connection_became_read_only(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.press("ctrl-enter");
    env.press("ctrl-enter");
    assert!(env.modal_open());

    env.set_policy(MutationPolicy::ReadOnly, None);
    env.confirm();

    assert!(
        env.executed().is_empty(),
        "the policy is checked again at run time"
    );
    assert_eq!(env.phase(), ReviewPhase::Ready);
    assert_eq!(env.h.read(pending), 1);
}

#[gpui::test]
fn an_approval_required_connection_queues_the_changeset_instead_of_running_it(
    cx: &mut TestAppContext,
) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.press("ctrl-enter");
    env.set_policy(MutationPolicy::ApprovalRequired, None);

    let toast = env.request_apply().expect("the queue result is reported");

    assert!(!env.modal_open(), "approval replaces the confirmation");
    assert!(env.executed().is_empty());
    if cfg!(feature = "mcp") {
        assert_eq!(
            toast,
            (
                dbflux_i18n::t!("document.schema_diff.toast.approval_queued"),
                false
            )
        );
    } else {
        assert_eq!(
            toast,
            (
                dbflux_i18n::t!("document.schema_diff.toast.approval_unavailable"),
                true
            )
        );
    }
    assert_eq!(
        env.h.read(pending),
        1,
        "the tab keeps its staged edits until the approval is decided"
    );
    assert!(env.is_open());
}

#[gpui::test]
fn a_successful_apply_reloads_the_schema_and_leaves_edit_with_nothing_pending(
    cx: &mut TestAppContext,
) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.press("ctrl-enter");
    env.press("ctrl-enter");
    env.confirm();

    assert_eq!(env.executed(), ["ALTER TABLE orders ADD COLUMN note"]);
    assert!(!env.is_open(), "the panel closes");
    assert_eq!(env.h.read(pending), 0);
    assert!(env.h.read(|d| d.edit.editing), "Edit stays on");
    assert!(
        env.h.read(|d| d.edit.designer.is_some()),
        "the designer is rebuilt"
    );
    assert!(!env.h.read(|d| d.edit.loading));
    assert!(
        env.h.column_names("orders").contains(&"note".to_string()),
        "the designer shows what the database now has"
    );
    let anchored = env.h.read(|d| {
        d.edit
            .designer
            .as_ref()
            .map(|designer| {
                designer
                    .before()
                    .iter()
                    .find(|table| table.name == "orders")
                    .and_then(|table| table.columns.as_ref())
                    .is_some_and(|columns| columns.iter().any(|column| column.name == "note"))
            })
            .unwrap_or(false)
    });
    assert!(
        anchored,
        "the new designer's before is the database as it is now"
    );
}

#[gpui::test]
fn a_table_created_by_apply_is_still_on_the_diagram_after_the_reload(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    env.h.with(|document, window, cx| {
        document.add_table(cx);
        document.commit_cell_edit(cx);
        document.leave_inspector(window, cx);
    });
    env.h.window.run_until_parked();
    assert_eq!(env.h.read(pending), 1, "the new table is staged");

    env.press("ctrl-enter");
    env.press("ctrl-enter");
    env.confirm();

    assert_eq!(env.executed(), ["CREATE TABLE new_table"]);
    assert_eq!(env.h.read(pending), 0);
    let tables = env.h.read(|document| document.canvas_tables());
    assert!(
        tables.iter().any(|(_, name)| name == "new_table"),
        "the created table stays on the diagram: {tables:?}"
    );
    assert!(
        env.h
            .read(|d| d.edit.designer.as_ref().is_some_and(|designer| {
                designer
                    .before()
                    .iter()
                    .any(|table| table.name == "new_table")
            })),
        "the rebuilt designer knows it as an existing table"
    );
}

#[gpui::test]
fn the_reload_after_apply_keeps_the_tables_where_the_user_put_them(cx: &mut TestAppContext) {
    use gpui::Point;
    use petgraph::graph::NodeIndex;

    let mut env = env(cx, Options::default());
    let customers_at = Point::new(900.0_f32, 700.0_f32);
    let orders_at = Point::new(1500.0_f32, 40.0_f32);
    env.h.with(move |document, window, cx| {
        document
            .node_position_overrides
            .insert(NodeIndex::new(0), customers_at);
        document
            .node_position_overrides
            .insert(NodeIndex::new(1), orders_at);
        document.add_table(cx);
        document.commit_cell_edit(cx);
        document.leave_inspector(window, cx);
    });
    env.h.window.run_until_parked();

    env.press("ctrl-enter");
    env.press("ctrl-enter");
    env.confirm();
    assert_eq!(env.executed(), ["CREATE TABLE new_table"]);

    let origins = env.h.read(|document| document.table_origins());
    let origin = |name: &str| {
        origins
            .iter()
            .find(|(table, _)| table.name == name)
            .map(|(_, origin)| *origin)
            .unwrap_or_else(|| panic!("{name} is on the diagram: {origins:?}"))
    };
    assert_eq!(
        origin("customers"),
        customers_at,
        "kept by table, not by index"
    );
    assert_eq!(origin("orders"), orders_at);

    let (rects, layout_nodes, graph_nodes, relations, edges) = env.h.read(|document| {
        let graph = document.graph.as_ref().expect("graph");
        let layout = document.layout.as_ref().expect("layout");
        (
            graph
                .nodes()
                .filter_map(|(index, _)| document.node_rect(index))
                .collect::<Vec<_>>(),
            layout.nodes.len(),
            graph.node_count(),
            layout.edges.len(),
            graph.edge_count(),
        )
    });
    assert_eq!(
        layout_nodes, graph_nodes,
        "the table count is the diagram's"
    );
    assert_eq!(graph_nodes, 3, "the new table is on it");
    assert_eq!(relations, edges, "so is the relation count");
    for (position, (x, y, width, height)) in rects.iter().enumerate() {
        for (other, (ox, oy, owidth, oheight)) in rects.iter().enumerate().skip(position + 1) {
            let apart =
                x + width <= *ox || ox + owidth <= *x || y + height <= *oy || oy + oheight <= *y;
            assert!(apart, "tables {position} and {other} overlap: {rects:?}");
        }
    }
}

#[gpui::test]
fn apply_changes_from_the_palette_opens_the_review_and_then_asks_for_the_confirmation(
    cx: &mut TestAppContext,
) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    let run = |env: &mut Env<'_>| {
        env.h.with(|document, window, cx| {
            assert!(document.dispatch_command(Command::SchemaApplyChanges, window, cx));
        });
        env.h.window.run_until_parked();
    };

    run(&mut env);
    assert!(env.is_open(), "the first Apply changes… opens the Review");
    assert!(!env.modal_open());
    assert!(env.executed().is_empty(), "nothing ran");

    run(&mut env);
    assert!(env.modal_open(), "the second asks for the confirmation");
    assert!(env.executed().is_empty(), "nothing runs before the answer");
}

#[gpui::test]
fn apply_changes_does_nothing_in_view_mode(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.h
        .with(|document, _, cx| document.set_edit_mode(false, cx));
    env.h.window.run_until_parked();

    let handled = env.h.with(|document, window, cx| {
        document.dispatch_command(Command::SchemaApplyChanges, window, cx)
    });
    assert!(!handled, "the command is not the diagram's in View mode");
    assert!(!env.is_open());
}

#[gpui::test]
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn a_partly_failed_apply_keeps_the_designer_refreshes_before_and_names_the_failing_table(
    cx: &mut TestAppContext,
) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.stage_column("customers", "tier");
    env.state().fail_on = Some("orders".to_string());
    let toasts_before = env.h.window.update(|_, cx| {
        let host = cx
            .global::<dbflux_ui_base::toast::ToastGlobal>()
            .host
            .clone();
        host.read(cx).toast_count()
    });

    env.press("ctrl-enter");
    env.press("ctrl-enter");
    env.confirm();

    assert_eq!(
        env.executed(),
        [
            "ALTER TABLE customers ADD COLUMN tier",
            "ALTER TABLE orders ADD COLUMN note"
        ]
    );
    let failure = env
        .h
        .read(|d| d.review.failure.clone())
        .expect("the failure is kept");
    assert!(
        failure.reason.contains("simulated failure"),
        "says why: {}",
        failure.reason
    );
    let tables = failure.tables.clone();
    assert_eq!(tables.applied, ["customers"], "what committed");
    assert_eq!(tables.failed, ["orders"], "where it stopped");
    assert!(tables.not_attempted.is_empty());
    assert_eq!((failure.tables_applied, failure.tables_total), (1, 2));

    let callout = env
        .h
        .window
        .debug_bounds("schema-review-failure")
        .expect("the failure is a callout in the panel body");
    let rows = env
        .h
        .window
        .debug_bounds("schema-review-rows")
        .expect("the body is drawn");
    assert!(
        callout.left() >= rows.left() && callout.right() <= rows.right(),
        "the callout wraps inside the body: {callout:?} in {rows:?}"
    );
    let footer = env
        .h
        .window
        .debug_bounds("schema-review-footer-note")
        .expect("the footer note is drawn");
    assert!(
        footer.top() > callout.bottom() || footer.top() >= rows.bottom(),
        "the failure is not a line in the footer: {footer:?} below {callout:?}"
    );
    let toasts_after = env.h.window.update(|_, cx| {
        let host = cx
            .global::<dbflux_ui_base::toast::ToastGlobal>()
            .host
            .clone();
        host.read(cx).toast_count()
    });
    assert!(toasts_after > toasts_before, "the failure is toasted");

    assert!(
        env.h.read(|d| d.edit.designer.is_some()),
        "the designer is kept"
    );
    assert!(env.is_open(), "the panel stays for the retry");
    assert!(
        !env.h.read(|d| d.review.before_stale),
        "before was read again"
    );
    let before_has_tier = env.h.read(|d| {
        d.edit.designer.as_ref().is_some_and(|designer| {
            designer
                .before()
                .iter()
                .find(|table| table.name == "customers")
                .and_then(|table| table.columns.as_ref())
                .is_some_and(|columns| columns.iter().any(|column| column.name == "tier"))
        })
    });
    assert!(
        before_has_tier,
        "what the failed apply did commit is now in before"
    );
    assert_eq!(
        env.h.read(pending),
        1,
        "only the change that did not run is pending"
    );
    assert_eq!(
        env.rows().into_iter().map(|row| row.1).collect::<Vec<_>>(),
        ["Add column note text"]
    );

    env.state().fail_on = None;
    env.state().executed.clear();
    env.press("ctrl-enter");
    env.confirm();
    assert_eq!(
        env.executed(),
        ["ALTER TABLE orders ADD COLUMN note"],
        "the retry runs only what is left, not the column that already exists"
    );
    assert_eq!(env.h.read(pending), 0);
}

#[gpui::test]
fn a_failed_refresh_blocks_the_next_review_until_the_database_can_be_read(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.state().fail_on = Some("orders".to_string());
    env.state().details_error = Some("connection lost".to_string());

    env.press("ctrl-enter");
    // The refresh runs after a failed apply; here the reading fails first.
    env.h.with(|document, _, cx| document.refresh_before(cx));
    env.h.window.run_until_parked();

    assert!(env.h.read(|d| d.review.before_stale));
    assert!(
        matches!(env.blocked(), Some(Blocked::Changeset(reason)) if reason.contains("connection lost"))
    );

    env.state().details_error = None;
    env.press("escape");
    env.press("ctrl-enter");
    assert!(
        !env.h.read(|d| d.review.before_stale),
        "the next Review reads it again"
    );
    assert!(env.blocked().is_none());
    assert_eq!(env.rows().len(), 1);
}

#[gpui::test]
fn a_changeset_refusal_shows_as_a_callout_in_the_body_and_apply_stays_disabled(
    cx: &mut TestAppContext,
) {
    use dbflux_ui_base::keyboard_coverage::FrameCapture;

    let mut env = env(cx, Options::default());
    let capture = FrameCapture::observe(env.h.window);
    env.stage_column("orders", "note");
    env.press("ctrl-enter");
    assert!(
        env.h.window.debug_bounds("schema-review-refusal").is_none(),
        "a coherent changeset has no refusal callout"
    );

    env.h.with(|document, _, cx| {
        document.review.ready = document.review.ready.take().map(|ready| ready.with_error(
            "main.orders can't be altered as requested: the cause\nmain.orders: managed table alteration rejected: Operation not supported: the cause",
        ));
        cx.notify();
    });
    env.h.window.run_until_parked();

    let callout = env
        .h
        .window
        .debug_bounds("schema-review-refusal")
        .expect("the refusal is a callout in the panel body");
    let panel = env
        .h
        .window
        .debug_bounds("schema-review-rows")
        .expect("the body is drawn");
    assert!(
        callout.top() >= panel.top() && callout.bottom() <= panel.bottom() + callout.size.height,
        "the callout is inside the body: {callout:?} in {panel:?}"
    );
    assert!(
        callout.size.width <= panel.size.width,
        "{callout:?} {panel:?}"
    );

    let checked = designer_coverage().assert_covered(&capture.frame(env.h.window));
    assert!(
        !checked.iter().any(|id| id == "schema-review-apply"),
        "Apply… is disabled while the changeset is refused: {checked:?}"
    );
    assert!(matches!(env.blocked(), Some(Blocked::Changeset(_))));
}

#[gpui::test]
fn the_diagram_is_locked_while_statements_run(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.press("ctrl-enter");

    env.h
        .with(|document, _, _| document.review.phase = ReviewPhase::Applying);
    let nodes = env.h.node_count();
    env.press("n");
    assert_eq!(env.h.node_count(), nodes, "n adds nothing while applying");
    env.press("shift-d");
    assert!(!env.h.read(|d| d.edit.confirm_discard));
    env.press("escape");
    assert!(
        env.is_open(),
        "Esc does not cancel statements that already started"
    );
    assert_eq!(env.h.read(pending), 1);
    let document = env.h.document.clone();
    let gate = env
        .h
        .window
        .update(|_, cx| document.read(cx).review_button_gate(cx));
    assert!(
        gate.is_err(),
        "the edit bar's Review is disabled while applying"
    );
    env.h.with(|d, _, _| d.review.phase = ReviewPhase::Ready);
    env.press("escape");
    assert!(!env.is_open());
}

#[gpui::test]
fn a_renamed_column_is_one_change_in_the_review_whatever_its_checks_say(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    let table = TableRef {
        schema: None,
        name: "customers".to_string(),
    };
    env.h.with(move |document, _, cx| {
        document.designer_apply(
            DesignOperation::RenameColumn {
                table,
                from: "email".to_string(),
                to: "mail".to_string(),
            },
            None,
            cx,
        )
    });
    env.press("ctrl-enter");

    assert_eq!(
        env.rows(),
        [(
            Some(1),
            "Rename column email to mail".to_string(),
            vec!["ALTER TABLE customers RENAME COLUMN email TO mail".to_string()]
        )]
    );
}

/// The registry of the schema designer with the entries of the diagram's `m`
/// menu, which several toolbar controls name as their keyboard path.
fn designer_coverage() -> dbflux_ui_base::keyboard_coverage::Coverage {
    use crate::keyboard_coverage::SCHEMA_DESIGNER;
    use crate::schema_viz::context_menu::{SchemaVizContextMenuState, ViewToggles};

    let menu: Vec<&str> = SchemaVizContextMenuState::build_main_actions(
        true,
        ViewToggles {
            show_types: true,
            show_indexes: false,
        },
    )
    .iter()
    .filter_map(|action| action.coverage_id())
    .collect();
    dbflux_ui_base::keyboard_coverage::Coverage::new(SCHEMA_DESIGNER).with_menu_entries(menu)
}

#[gpui::test]
fn the_review_chrome_is_covered_in_every_state(cx: &mut TestAppContext) {
    use dbflux_ui_base::keyboard_coverage::FrameCapture;

    let mut env = env(
        cx,
        Options {
            refuse_add_column: true,
            ..Options::default()
        },
    );
    let capture = FrameCapture::observe(env.h.window);
    let covered =
        |env: &mut Env<'_>| designer_coverage().assert_covered(&capture.frame(env.h.window));

    let checked = covered(&mut env);
    assert!(
        !checked.iter().any(|id| id == "schema-edit-review"),
        "Review changes is disabled, so it takes no click, with nothing pending"
    );

    env.stage_column("orders", "note");
    let checked = covered(&mut env);
    assert!(
        checked.iter().any(|id| id == "schema-edit-review"),
        "{checked:?}"
    );

    env.press("ctrl-enter");
    let checked = covered(&mut env);
    for id in [
        "schema-review-close",
        "schema-review-group-table",
        "schema-review-group-order",
    ] {
        assert!(
            checked.iter().any(|checked| checked == id),
            "{id} in {checked:?}"
        );
    }
    assert!(
        !checked.iter().any(|id| id == "schema-review-apply"),
        "Apply… is disabled while a change is refused"
    );
}

#[gpui::test]
fn the_apply_button_is_covered_when_the_changeset_is_coherent(cx: &mut TestAppContext) {
    use dbflux_ui_base::keyboard_coverage::FrameCapture;

    let mut env = env(cx, Options::default());
    let capture = FrameCapture::observe(env.h.window);
    env.stage_column("orders", "note");
    env.press("ctrl-enter");

    let checked = designer_coverage().assert_covered(&capture.frame(env.h.window));
    assert!(
        checked.iter().any(|id| id == "schema-review-apply"),
        "{checked:?}"
    );
}

#[gpui::test]
fn a_table_dropped_elsewhere_between_attempts_blocks_the_retry(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.stage_column("customers", "tier");
    env.state().fail_on = Some("orders".to_string());
    env.press("ctrl-enter");
    env.press("ctrl-enter");
    env.confirm();
    env.state().tables.retain(|table| table.name != "orders");
    env.state().fail_on = None;
    env.state().executed.clear();
    env.h.with(|document, _, cx| {
        document.review.before_stale = true;
        document.refresh_before(cx);
    });
    env.h.window.run_until_parked();
    assert!(env.blocked().is_some(), "rows: {:?}", env.rows());
    env.press("ctrl-enter");
    if env.modal_open() {
        env.confirm();
    }
    assert!(
        !env.executed()
            .iter()
            .any(|sql| sql.starts_with("CREATE TABLE orders"))
    );
}

#[gpui::test]
fn leaving_edit_closes_the_review_and_ctrl_enter_applies_nothing(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.press("ctrl-enter");
    env.h
        .with(|document, _, cx| document.set_edit_mode(false, cx));
    env.h.window.run_until_parked();
    assert!(!env.is_open());
    env.press("ctrl-enter");
    assert!(!env.modal_open());
    assert!(env.executed().is_empty());
}

#[gpui::test]
fn a_reconnect_between_preview_and_confirm_runs_nothing(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.press("ctrl-enter");
    env.press("ctrl-enter");
    assert!(env.modal_open());

    let profile_id = env.h.profile_id;
    let app_state = env.h.read(|document| document.app_state.clone());
    let reconnected = Arc::new(Db {
        meta: DriverMetadataBuilder::new(
            "test",
            "Test",
            DatabaseCategory::Relational,
            QueryLanguage::Sql,
        )
        .capabilities(DriverCapabilities::TRANSACTIONS | DriverCapabilities::FOREIGN_KEYS)
        .build(),
        state: Arc::clone(&env.db),
        generator: Generator {
            refuse_add_column: false,
        },
        transactional: false,
        planner: None,
    });
    env.h.window.update(|_, cx| {
        app_state.update(cx, |state, _| {
            if let Some(connected) = state.connections_mut().get_mut(&profile_id) {
                connected.connection = reconnected;
            }
        });
    });
    env.confirm();

    assert!(
        env.executed().is_empty(),
        "nothing runs on the new connection"
    );
    assert_ne!(env.phase(), ReviewPhase::Applying);
}

#[gpui::test]
fn a_table_the_driver_rebuilds_is_one_line_in_the_review_and_in_the_confirmation(
    cx: &mut TestAppContext,
) {
    let mut env = env(
        cx,
        Options {
            planner: true,
            ..Options::default()
        },
    );
    env.stage_type("orders", "ref", "integer");
    env.press("ctrl-enter");

    let (summary, plan_steps, preview) = env.h.read(|document| {
        let ready = document.review.ready.as_ref().expect("the review is ready");
        let row = ready
            .model
            .rows()
            .iter()
            .find(|row| row.driver_plan.is_some())
            .expect("the driver rebuilds orders");
        (
            super::super::model::driver_plan_summary(
                &ready.model.table_label(&row.table),
                row.driver_plan.as_ref().map_or(0, Vec::len),
            ),
            row.driver_plan.clone().unwrap_or_default(),
            ready.preview.clone(),
        )
    });
    assert_eq!(summary, "Rebuild table orders \u{b7} 12 steps");
    assert_eq!(plan_steps.len(), REBUILD_STEPS);

    assert!(
        env.bounds("schema-review-plan-line-0").is_some(),
        "the row says what the driver does in one line"
    );
    assert!(
        env.bounds("schema-review-plan-steps-0").is_none(),
        "the steps stay behind the toggle"
    );
    let row = env.bounds("schema-review-row-0").expect("the row is drawn");
    assert!(
        row.size.height < gpui::px(140.0),
        "a collapsed rebuild is a short row, not twenty lines: {row:?}"
    );

    env.press("right");
    assert!(
        env.bounds("schema-review-plan-steps-0").is_some(),
        "Right opens the plan of the row under the cursor"
    );
    env.press("left");
    assert!(
        env.bounds("schema-review-plan-steps-0").is_none(),
        "Left closes it"
    );

    assert!(
        !preview.contains("INTENT") && !preview.contains("planner step"),
        "the confirmation lists only what runs: {preview}"
    );
    assert!(
        preview
            .lines()
            .any(|line| line.starts_with("--") && line.contains("orders")),
        "and one line for the rebuild: {preview}"
    );
}

impl Env<'_> {
    fn stage_type(&mut self, table: &str, column: &str, type_name: &str) {
        let (table, column, type_name) = (
            TableRef {
                schema: None,
                name: table.to_string(),
            },
            column.to_string(),
            type_name.to_string(),
        );
        self.h.with(move |document, _, cx| {
            let staged = document.designer_apply(
                DesignOperation::ChangeColumnType {
                    table,
                    column,
                    type_name,
                },
                None,
                cx,
            );
            assert!(staged);
        });
        self.h.window.run_until_parked();
    }

    fn bounds(&mut self, selector: &'static str) -> Option<gpui::Bounds<gpui::Pixels>> {
        self.h.window.debug_bounds(selector)
    }

    fn click(&mut self, selector: &'static str) {
        let bounds = self
            .bounds(selector)
            .unwrap_or_else(|| panic!("{selector} is not drawn"));
        self.h
            .window
            .simulate_click(bounds.center(), gpui::Modifiers::default());
        self.h.window.run_until_parked();
    }

    fn drop_column(&mut self, table: &str, column: &str) {
        let (table, column) = (
            TableRef {
                schema: None,
                name: table.to_string(),
            },
            column.to_string(),
        );
        self.h.with(move |document, _, cx| {
            assert!(document.designer_apply(
                DesignOperation::DropColumn { table, column },
                None,
                cx
            ));
        });
        self.h.window.run_until_parked();
    }

    /// Where the inspector is pointed: the selected table, the row under its
    /// cursor and whether it holds the keyboard.
    fn inspector_target(&mut self) -> (Option<TableRef>, usize, bool) {
        self.h.read(|document| {
            (
                document.selected_table(),
                document.edit.inspector.row,
                document.edit.inspector.focused,
            )
        })
    }
}

fn table_named(name: &str) -> TableRef {
    TableRef {
        schema: None,
        name: name.to_string(),
    }
}

#[gpui::test]
fn clicking_a_row_selects_its_table_and_opens_the_inspector_on_the_change(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.stage_column("customers", "tier");
    env.press("ctrl-enter");
    env.h.select(0);
    let panned = env.h.read(|document| document.pan_offset);

    // Row 1 of the apply order is the column added to orders.
    env.click("schema-review-row-1");

    let (table, row, focused) = env.inspector_target();
    assert_eq!(table, Some(table_named("orders")), "the table is selected");
    assert_eq!(
        row, 3,
        "the cursor is on the added column: id, customer_id, ref, note"
    );
    assert!(focused, "the inspector holds the keyboard");
    assert_ne!(
        env.h.read(|document| document.pan_offset),
        panned,
        "the canvas is centered on the table"
    );
    assert!(
        env.h
            .read(|document| document.schema_inspector_title.clone())
            == Some("orders".into()),
        "the inspector of the table is open"
    );
    assert!(env.is_open(), "the Review stays open");
}

#[gpui::test]
fn enter_on_the_row_under_the_cursor_does_the_same(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.stage_column("customers", "tier");
    env.press("ctrl-enter");

    env.press("enter");
    assert_eq!(
        env.inspector_target(),
        (Some(table_named("customers")), 2, true),
        "the first row is the column added to customers: id, email, tier"
    );

    env.press("escape");
    env.press("j");
    env.press("enter");
    assert_eq!(
        env.inspector_target(),
        (Some(table_named("orders")), 3, true)
    );
}

#[gpui::test]
fn a_dropped_column_row_points_at_the_dropped_column(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    env.drop_column("orders", "ref");
    env.press("ctrl-enter");

    env.click("schema-review-row-0");

    assert_eq!(
        env.inspector_target(),
        (Some(table_named("orders")), 2, true),
        "a dropped column is listed after the live ones: id, customer_id, then ref"
    );
}

#[gpui::test]
fn the_cursor_shows_only_while_the_panel_holds_the_keyboard(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.stage_column("customers", "tier");
    env.press("ctrl-enter");
    assert!(
        env.bounds("schema-review-cursor").is_some(),
        "opening the panel gives it the keyboard"
    );

    env.press("enter");
    assert!(
        env.bounds("schema-review-cursor").is_none(),
        "the keyboard went to the inspector"
    );

    env.press("escape");
    assert!(env.is_open(), "Esc left the inspector, not the Review");
    assert!(env.bounds("schema-review-cursor").is_none());

    env.press("j");
    assert!(
        env.bounds("schema-review-cursor").is_some(),
        "moving the cursor takes the keyboard back"
    );

    env.h.with(|document, _, cx| {
        document.review.focused = false;
        cx.notify();
    });
    env.h.window.run_until_parked();
    assert!(
        env.bounds("schema-review-cursor").is_none(),
        "a panel without the keyboard draws no cursor"
    );
}

#[gpui::test]
fn the_footer_is_one_line_and_the_panel_fits_its_rows(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.press("ctrl-enter");
    let note = env.bounds("schema-review-note").expect("the header note");
    let footer_note = env.bounds("schema-review-footer-note").expect("footer");
    let footer = env.bounds("schema-review-footer").expect("footer");
    let one_row_panel = env.bounds("schema-review-panel").expect("panel");
    let window = env.h.window.update(|window, _| window.viewport_size());

    assert!(
        one_row_panel.size.height <= window.height * 0.45,
        "the panel stays within its maximum: {one_row_panel:?} of {window:?}"
    );
    assert!(
        one_row_panel.size.height < gpui::px(260.0),
        "one row does not keep a tall panel: {one_row_panel:?}"
    );
    assert!(
        note.size.height < footer_note.size.height * 1.5,
        "the header note is one line like the footer's: {note:?} {footer_note:?}"
    );
    assert!(footer.size.height < footer_note.size.height * 3.0);

    env.drop_column("orders", "ref");
    let with_destructive = env.bounds("schema-review-footer").expect("footer");
    assert_eq!(
        with_destructive.size.height, footer.size.height,
        "the destructive count shares the footer's one line"
    );
    let footer_note = env.bounds("schema-review-footer-note").expect("footer");
    assert!(footer_note.size.height < note.size.height);
}

#[gpui::test]
fn a_long_changeset_scrolls_inside_the_panel_maximum(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    for name in ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l"] {
        env.stage_column("orders", name);
    }
    env.press("ctrl-enter");

    let panel = env.bounds("schema-review-panel").expect("panel");
    let window = env.h.window.update(|window, _| window.viewport_size());
    assert!(
        panel.size.height <= window.height * 0.45 + gpui::px(1.0),
        "{panel:?} of {window:?}"
    );
}

#[gpui::test]
fn unsupported_changes_get_the_callout_and_a_muted_one_line_footer(cx: &mut TestAppContext) {
    let mut env = env(
        cx,
        Options {
            refuse_add_column: true,
            ..Options::default()
        },
    );
    env.stage_column("orders", "note");
    env.press("ctrl-enter");

    assert!(matches!(env.blocked(), Some(Blocked::Unsupported { .. })));
    assert!(
        env.bounds("schema-review-unsupported").is_some(),
        "the same callout as the changeset's refusal"
    );
    assert!(
        env.bounds("schema-review-refusal").is_none(),
        "that one is for a refusal of the whole changeset"
    );
    let note = env.bounds("schema-review-footer-note").expect("footer");
    let note_line = env.bounds("schema-review-note").expect("header note");
    assert!(
        note.size.height < note_line.size.height,
        "one line: {note:?} {note_line:?}"
    );
}

#[gpui::test]
fn the_rows_of_the_review_are_covered_by_the_keyboard(cx: &mut TestAppContext) {
    use dbflux_ui_base::keyboard_coverage::FrameCapture;

    let mut env = env(cx, Options::default());
    let capture = FrameCapture::observe(env.h.window);
    env.stage_column("orders", "note");
    env.press("ctrl-enter");

    let checked = designer_coverage().assert_covered(&capture.frame(env.h.window));
    assert!(
        checked.iter().any(|id| id == "schema-review-row-0"),
        "{checked:?}"
    );
}

#[gpui::test]
fn the_cursor_bar_does_not_cover_the_apply_order_number(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.press("ctrl-enter");

    let bar = env
        .bounds("schema-review-cursor")
        .expect("the panel holds the keyboard, so the cursor is drawn");
    let number = env
        .bounds("schema-review-number-0")
        .expect("the row's number is drawn");
    assert!(
        bar.right() <= number.left(),
        "the bar ({bar:?}) ends before the number ({number:?}) starts"
    );
}

const REBUILD_NOTE: &str =
    "The driver rebuilds this table: it creates a copy, moves the rows and swaps it in.";

#[gpui::test]
fn the_planner_wording_stays_inside_the_plan_and_the_row_says_it_in_plain_words(
    cx: &mut TestAppContext,
) {
    let mut env = env(
        cx,
        Options {
            planner: true,
            ..Options::default()
        },
    );
    env.stage_type("orders", "ref", "integer");
    env.press("ctrl-enter");

    let (summary, notes, plan_notes, steps) = env.h.read(|document| {
        let ready = document.review.ready.as_ref().expect("the review is ready");
        let row = ready
            .model
            .rows()
            .iter()
            .find(|row| row.driver_plan.is_some())
            .expect("the driver rebuilds orders");
        (
            super::super::model::driver_plan_summary("orders", REBUILD_STEPS),
            row.notes.clone(),
            row.driver_plan_notes.clone(),
            row.driver_plan.clone().unwrap_or_default(),
        )
    });

    for shown in std::iter::once(&summary).chain(&notes) {
        for wording in ["NOT EXECUTABLE", "INTENT", "illustrative", "lifecycle"] {
            assert!(
                !shown.contains(wording),
                "{wording:?} is planner wording, not for the row: {shown}"
            );
        }
    }
    assert!(notes.iter().any(|note| note == REBUILD_NOTE), "{notes:?}");
    assert!(
        plan_notes
            .iter()
            .any(|note| note.starts_with("NOT EXECUTABLE")),
        "the driver's own text is kept for the plan: {plan_notes:?}"
    );
    assert!(steps.iter().all(|step| step.starts_with("INTENT")));
}

#[gpui::test]
fn the_plan_toggle_opens_the_plan_without_jumping_to_the_row(cx: &mut TestAppContext) {
    let mut env = env(
        cx,
        Options {
            planner: true,
            ..Options::default()
        },
    );
    env.stage_type("orders", "ref", "integer");
    env.press("ctrl-enter");
    env.h.select(0);

    env.click("schema-review-plan-toggle-0");

    assert!(
        env.bounds("schema-review-plan-steps-0").is_some(),
        "the click opened the plan"
    );
    assert_eq!(
        env.inspector_target().0,
        Some(table_named("customers")),
        "and did not select the table of the row"
    );
}

#[gpui::test]
fn the_plan_shows_the_drivers_own_text_only_when_opened(cx: &mut TestAppContext) {
    let mut env = env(
        cx,
        Options {
            planner: true,
            ..Options::default()
        },
    );
    env.stage_type("orders", "ref", "integer");
    env.press("ctrl-enter");
    assert!(env.bounds("schema-review-plan-notes-0").is_none());

    env.press("right");
    assert!(
        env.bounds("schema-review-plan-notes-0").is_some(),
        "the planner's text is part of the opened plan"
    );
}

#[gpui::test]
fn the_review_numbers_follow_the_order_the_apply_runs(cx: &mut TestAppContext) {
    let mut env = env(
        cx,
        Options {
            planner: true,
            ..Options::default()
        },
    );
    // customers is first in the plan but the driver rebuilds it, which runs
    // after the ordered statements; orders only needs a statement.
    env.stage_type("customers", "email", "integer");
    env.stage_column("orders", "note");
    env.press("ctrl-enter");

    let rows: Vec<(Option<usize>, String)> = env
        .rows()
        .into_iter()
        .map(|(order, description, _)| (order, description))
        .collect();
    let numbered = |needle: &str| {
        rows.iter()
            .find(|(_, description)| description.contains(needle))
            .and_then(|(order, _)| *order)
            .unwrap_or_else(|| panic!("no numbered row for {needle}: {rows:?}"))
    };
    assert_eq!(numbered("note"), 1, "the statement runs first: {rows:?}");
    assert_eq!(numbered("email"), 2, "the rebuild runs after it: {rows:?}");

    let (preview, in_order) = env.h.read(|document| {
        let ready = document.review.ready.as_ref().expect("the review is ready");
        (
            ready.preview.clone(),
            ready
                .model
                .rows()
                .iter()
                .map(|row| row.order)
                .collect::<Vec<_>>(),
        )
    });
    assert_eq!(
        in_order,
        [Some(1), Some(2)],
        "the list reads in apply order"
    );
    let statement = preview
        .find("ADD COLUMN")
        .expect("the statement is previewed");
    let rebuild = preview
        .find("-- customers")
        .expect("the rebuild note is previewed");
    assert!(statement < rebuild, "the confirmation agrees: {preview}");

    env.h
        .with(|document, window, cx| document.request_review_apply(window, cx));
    env.confirm();
    let ran = env.executed();
    let added = ran.iter().position(|sql| sql.contains("ADD COLUMN"));
    let rebuilt = ran.iter().position(|sql| sql == "REBUILD customers");
    assert!(
        matches!((added, rebuilt), (Some(added), Some(rebuilt)) if added < rebuilt),
        "what ran, in order: {ran:?}"
    );
}

impl Env<'_> {
    /// Puts one cached table's details on the connection, as the sidebar and
    /// the editors leave them, and reports how many the connection holds.
    fn cache_table_details(&mut self) {
        let profile_id = self.h.profile_id;
        let app_state = self.h.read(|document| document.app_state.clone());
        self.h.window.update(|_, cx| {
            app_state.update(cx, |state, _| {
                if let Some(connected) = state.connections_mut().get_mut(&profile_id) {
                    connected.table_details.insert(
                        ("main".to_string(), None, "orders".to_string()),
                        orders_details(),
                    );
                }
            });
        });
    }

    /// Records the schema changes the document announces from now on.
    fn record_schema_changes(&mut self) -> std::rc::Rc<std::cell::RefCell<Vec<Option<String>>>> {
        let seen = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let profile_id = self.h.profile_id;
        let document = self.h.document.clone();
        let sink = std::rc::Rc::clone(&seen);
        self.h.window.update(|_, cx| {
            cx.subscribe(
                &document,
                move |_, event: &crate::handle::DocumentEvent, _| {
                    if let crate::handle::DocumentEvent::SchemaChanged {
                        profile_id: changed,
                        database,
                    } = event
                    {
                        assert_eq!(*changed, profile_id);
                        sink.borrow_mut().push(database.clone());
                    }
                },
            )
            .detach();
        });
        seen
    }

    fn cached_table_details(&mut self) -> usize {
        let profile_id = self.h.profile_id;
        let app_state = self.h.read(|document| document.app_state.clone());
        self.h.window.update(|_, cx| {
            app_state
                .read(cx)
                .connections()
                .get(&profile_id)
                .map_or(0, |connected| connected.table_details.len())
        })
    }
}

fn orders_details() -> TableInfo {
    orders()
}

#[gpui::test]
fn a_successful_apply_drops_the_connections_cached_table_details(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.cache_table_details();
    assert_eq!(env.cached_table_details(), 1);

    env.press("ctrl-enter");
    env.h
        .with(|document, window, cx| document.request_review_apply(window, cx));
    env.confirm();

    assert!(env.executed().iter().any(|sql| sql.contains("ADD COLUMN")));
    assert_eq!(
        env.cached_table_details(),
        0,
        "the editors and the sidebar read the table as it is now, like after DDL from the SQL editor"
    );
}

#[gpui::test]
fn a_successful_apply_announces_the_schema_change(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    let seen = env.record_schema_changes();

    env.press("ctrl-enter");
    env.h
        .with(|document, window, cx| document.request_review_apply(window, cx));
    env.confirm();

    assert_eq!(seen.borrow().len(), 1, "one announcement per apply");
}

#[gpui::test]
fn a_partly_failed_apply_announces_the_schema_change_too(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    env.stage_column("customers", "tier");
    env.state().fail_on = Some("orders".to_string());
    let seen = env.record_schema_changes();

    env.press("ctrl-enter");
    env.press("ctrl-enter");
    env.confirm();

    assert_eq!(
        env.executed(),
        [
            "ALTER TABLE customers ADD COLUMN tier",
            "ALTER TABLE orders ADD COLUMN note"
        ]
    );
    assert_eq!(
        seen.borrow().len(),
        1,
        "customers committed before orders failed"
    );
}

#[gpui::test]
fn nothing_is_announced_before_an_apply_runs(cx: &mut TestAppContext) {
    let mut env = env(cx, Options::default());
    env.stage_column("orders", "note");
    let seen = env.record_schema_changes();

    env.press("ctrl-enter");

    assert!(
        seen.borrow().is_empty(),
        "opening the Review changes nothing"
    );
}

impl Env<'_> {
    fn wheel_over_rows(&mut self, delta_y: f32) {
        let rows = self
            .bounds("schema-review-rows")
            .expect("the body is drawn");
        self.h.window.simulate_event(gpui::ScrollEvent {
            position: rows.center(),
            delta: gpui::ScrollDelta::Pixels(gpui::point(gpui::px(0.0), gpui::px(delta_y))),
            ..Default::default()
        });
        self.h.window.run_until_parked();
    }

    fn review_offset(&mut self) -> gpui::Pixels {
        self.h.read(|document| document.review.scroll.offset().y)
    }

    /// The review list is taller than its panel.
    fn overflowing_review(cx: &mut TestAppContext, options: Options) -> Env<'_> {
        let mut env = env(cx, options);
        for index in 0..24 {
            env.stage_column("orders", &format!("note_{index}"));
        }
        env.press("ctrl-enter");
        assert!(
            env.h.read(|document| document.review.scroll.max_offset().y) > gpui::px(0.0),
            "the fixture must overflow the panel for scrolling to mean anything"
        );
        env
    }
}

#[gpui::test]
fn the_mouse_wheel_scrolls_the_review_list_and_the_offset_survives_renders(
    cx: &mut TestAppContext,
) {
    let mut env = Env::overflowing_review(cx, Options::default());
    assert_eq!(env.review_offset(), gpui::px(0.0));

    env.wheel_over_rows(-300.0);
    let scrolled = env.review_offset();
    assert!(
        scrolled <= gpui::px(-250.0),
        "the wheel moved the list well past the cursor row and nothing pulled it back: {scrolled:?}"
    );

    for _ in 0..3 {
        env.h.with(|_, _, cx| cx.notify());
        env.h.window.run_until_parked();
    }
    assert_eq!(
        env.review_offset(),
        scrolled,
        "a render must not pull the list back to the cursor"
    );
}

#[gpui::test]
fn moving_the_cursor_with_j_brings_it_into_view_after_a_wheel_scroll(cx: &mut TestAppContext) {
    let mut env = Env::overflowing_review(cx, Options::default());
    env.wheel_over_rows(-300.0);

    for _ in 0..12 {
        env.press("j");
    }

    let rows = env.bounds("schema-review-rows").expect("the body is drawn");
    let cursor = env
        .bounds("schema-review-cursor")
        .expect("the cursor row is drawn");
    assert!(
        cursor.top() >= rows.top() && cursor.bottom() <= rows.bottom(),
        "the cursor row {cursor:?} is inside the list {rows:?}"
    );
}

#[gpui::test]
fn toggling_a_plan_keeps_its_toggle_reachable(cx: &mut TestAppContext) {
    let mut env = Env::overflowing_review(
        cx,
        Options {
            planner: true,
            ..Options::default()
        },
    );
    env.stage_type("orders", "ref", "integer");
    env.press("ctrl-enter");
    env.wheel_over_rows(-4000.0);

    let table = TableRef {
        schema: None,
        name: "orders".to_string(),
    };
    env.h
        .with(move |document, _, cx| document.toggle_driver_plan(&table, cx));
    env.h.window.run_until_parked();

    let rows = env.bounds("schema-review-rows").expect("the body is drawn");
    let plan_row = env.h.read(|document| {
        document
            .review
            .ready
            .as_ref()
            .and_then(|ready| {
                ready
                    .model
                    .rows()
                    .iter()
                    .position(|row| row.driver_plan.is_some())
            })
            .expect("the driver rebuilds orders")
    });
    let selector: &'static str =
        Box::leak(format!("schema-review-plan-toggle-{plan_row}").into_boxed_str());
    let toggle = env.bounds(selector).expect("the plan toggle is drawn");
    assert!(
        toggle.top() >= rows.top() && toggle.bottom() <= rows.bottom(),
        "the toggle {toggle:?} stays inside the list {rows:?}"
    );
}
