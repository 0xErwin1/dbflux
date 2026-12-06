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
    DropColumnRequest, DropForeignKeyRequest, FormattedError, MutationPolicy, QueryHandle,
    QueryLanguage, QueryRequest, QueryResult, ReadOnlyReason, RenameColumnRequest,
    SchemaLoadingStrategy, SchemaSnapshot, SqlDialect, TableCreationMetadata, TableInfo, TableRef,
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

/// A relational connection that records the statements it runs and applies
/// the few it understands to its own tables, so a reload reads the result.
struct Db {
    meta: DriverMetadata,
    state: Arc<Mutex<DbState>>,
    generator: Generator,
    transactional: bool,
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
}

impl Default for Options {
    fn default() -> Self {
        Self {
            policy: MutationPolicy::Allowed,
            transactional: false,
            refuse_add_column: false,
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
        failure.contains("orders"),
        "names the failing table: {failure}"
    );
    assert!(
        failure.contains("1 of 2"),
        "names how far it got: {failure}"
    );
    assert!(failure.contains("simulated failure"), "{failure}");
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
