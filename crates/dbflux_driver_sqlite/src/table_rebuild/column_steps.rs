//! Column additions and renames that travel in the same request as a managed
//! alteration (a native DROP or a table rebuild).
//!
//! SQLite adds and renames a column natively, and the rebuild validates that
//! the replacement table equals the source plus the selected alterations, so
//! these steps never enter the rebuild. The managed part is planned against the
//! table as it is today, with renamed columns addressed by their old names, and
//! runs first; the native steps then run in one transaction of their own.
//! Consequently a request that combines both parts is not table-atomic, and the
//! preview says so.

use std::sync::{Arc, Mutex};

use dbflux_core::{
    AddColumnRequest, CodeGenerator, DbError, PreparedTableAlter, RenameColumnRequest,
    TableAlterExpectedColumn, TableAlterOperation, TableAlterOutcome, TableAlterPreview,
    TableAlterRequest, TableAlterRoute,
};
use rusqlite::Connection as RusqliteConnection;

use super::{native_error, quote_identifier, table_columns, table_source_sql};
use crate::driver::{SqliteCodeGenerator, SqliteConnectionState};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct AddedColumn {
    name: String,
    type_name: String,
    nullable: bool,
    default: Option<String>,
}

/// A request split into the part the managed planners already handle and the
/// native column steps.
#[derive(Debug)]
pub(super) struct SplitRequest {
    /// The managed operations, addressed by the column names that exist today.
    /// `None` when the request only adds and renames columns.
    pub(super) managed: Option<TableAlterRequest>,
    pub(super) steps: ColumnSteps,
}

#[derive(Debug, Default)]
pub(super) struct ColumnSteps {
    renames: Vec<(String, String)>,
    adds: Vec<AddedColumn>,
}

/// Splits `request`, or returns `None` when it has no add or rename.
pub(super) fn split_request(request: &TableAlterRequest) -> Result<Option<SplitRequest>, DbError> {
    let mut steps = ColumnSteps::default();
    for operation in &request.operations {
        match operation {
            TableAlterOperation::RenameColumn { from, to } => {
                steps.renames.push((from.clone(), to.clone()));
            }
            TableAlterOperation::AddColumn {
                name,
                type_name,
                nullable,
                default,
            } => steps.adds.push(AddedColumn {
                name: name.clone(),
                type_name: type_name.clone(),
                nullable: *nullable,
                default: default.clone(),
            }),
            _ => {}
        }
    }
    if steps.renames.is_empty() && steps.adds.is_empty() {
        return Ok(None);
    }

    let mut operations = Vec::new();
    for operation in &request.operations {
        match operation {
            TableAlterOperation::AddColumn { .. } | TableAlterOperation::RenameColumn { .. } => {}
            TableAlterOperation::AlterColumn {
                name,
                new_type,
                nullable,
                default,
            } => operations.push(TableAlterOperation::AlterColumn {
                name: steps.column_before_rename(name)?,
                new_type: new_type.clone(),
                nullable: *nullable,
                default: default.clone(),
            }),
            TableAlterOperation::DropColumn { name } => {
                if steps
                    .renames
                    .iter()
                    .any(|(_, to)| to.eq_ignore_ascii_case(name))
                {
                    return Err(DbError::NotSupported(format!(
                        "SQLite cannot drop column {name}: it is the target of a rename in the same request"
                    )));
                }
                operations.push(TableAlterOperation::DropColumn {
                    name: steps.column_before_rename(name)?,
                });
            }
            other @ TableAlterOperation::Unsupported { .. } => operations.push(other.clone()),
        }
    }
    let mut expected_before = Vec::with_capacity(request.expected_before.len());
    for expected in &request.expected_before {
        expected_before.push(TableAlterExpectedColumn {
            name: steps.column_before_rename(&expected.name)?,
            ..expected.clone()
        });
    }

    let managed = (!operations.is_empty()).then(|| TableAlterRequest {
        table: request.table.clone(),
        operations,
        expected_before,
    });
    Ok(Some(SplitRequest { managed, steps }))
}

impl ColumnSteps {
    /// The name a column has before the renames run. A managed operation names
    /// a renamed column by its new name; naming it by the old one is incoherent.
    fn column_before_rename(&self, name: &str) -> Result<String, DbError> {
        if let Some((from, _)) = self
            .renames
            .iter()
            .find(|(_, to)| to.eq_ignore_ascii_case(name))
        {
            return Ok(from.clone());
        }
        if self
            .renames
            .iter()
            .any(|(from, _)| from.eq_ignore_ascii_case(name))
        {
            return Err(DbError::NotSupported(format!(
                "SQLite table alteration targets column {name} by its old name while renaming it"
            )));
        }
        Ok(name.to_string())
    }

    /// Checks the steps against the table as it is now, without changing it.
    pub(super) fn validate(
        &self,
        connection: &RusqliteConnection,
        table: &str,
    ) -> Result<(), DbError> {
        let existing = table_columns(connection, table)?
            .into_iter()
            .map(|column| column.name.to_ascii_lowercase())
            .collect::<Vec<_>>();
        if existing.is_empty() {
            return Err(DbError::NotSupported(format!(
                "SQLite table main.{table} has no columns to alter or does not exist"
            )));
        }
        let has = |name: &str| {
            existing
                .iter()
                .any(|column| column == &name.to_ascii_lowercase())
        };

        let mut introduced = Vec::<String>::new();
        for (from, to) in &self.renames {
            if !has(from) {
                return Err(DbError::NotSupported(format!(
                    "SQLite cannot rename column {from}: main.{table} has no such column"
                )));
            }
            if (has(to) && !to.eq_ignore_ascii_case(from))
                || introduced.contains(&to.to_ascii_lowercase())
            {
                return Err(DbError::NotSupported(format!(
                    "SQLite cannot rename column {from} to {to}: that name is already in use on main.{table}"
                )));
            }
            introduced.push(to.to_ascii_lowercase());
        }
        for added in &self.adds {
            if has(&added.name) || introduced.contains(&added.name.to_ascii_lowercase()) {
                return Err(DbError::NotSupported(format!(
                    "SQLite cannot add column {}: that name is already in use on main.{table}",
                    added.name
                )));
            }
            introduced.push(added.name.to_ascii_lowercase());
        }
        self.probe(connection, table)
    }

    /// Replays the steps on a scratch copy of the real table so SQLite's own
    /// rules (STRICT types, constant defaults, NOT NULL on populated tables,
    /// generated columns, WITHOUT ROWID) refuse the request during planning,
    /// before the managed part has been applied.
    ///
    /// The scratch table is created from the table's own `sqlite_master`
    /// definition and holds one real row when the table has rows. A definition
    /// that cannot be replayed faithfully refuses the whole request.
    fn probe(&self, connection: &RusqliteConnection, table: &str) -> Result<(), DbError> {
        let refused = |detail: String| {
            DbError::NotSupported(format!(
                "SQLite cannot validate the column additions and renames on main.{table}: {detail}"
            ))
        };
        let source = table_source_sql(connection, table)?
            .ok_or_else(|| refused("the table definition is not available".to_string()))?;
        if source.trim_start()[..source.trim_start().len().min(14)]
            .eq_ignore_ascii_case("CREATE VIRTUAL")
        {
            return Err(refused("virtual tables cannot be copied".to_string()));
        }
        let scratch = RusqliteConnection::open_in_memory()
            .map_err(|error| refused(format!("the scratch database did not open: {error}")))?;
        // The scratch database holds only this table, so a foreign key would
        // point at a table that does not exist there. The probe validates the
        // column steps, not referential integrity.
        scratch
            .execute_batch("PRAGMA foreign_keys = OFF")
            .map_err(|error| refused(format!("the scratch database did not open: {error}")))?;
        scratch
            .execute_batch(&source)
            .map_err(|error| refused(format!("the definition could not be replayed: {error}")))?;
        copy_one_row(connection, &scratch, table).map_err(refused)?;
        for statement in self.statements(table)? {
            scratch
                .execute_batch(&statement)
                .map_err(|error| refused(format!("{statement}: {error}")))?;
        }
        Ok(())
    }

    pub(super) fn statements(&self, table: &str) -> Result<Vec<String>, DbError> {
        let generator = SqliteCodeGenerator;
        let mut statements = Vec::new();
        for (from, to) in &self.renames {
            statements.extend(
                generator
                    .generate_rename_column(&RenameColumnRequest {
                        table_name: table,
                        schema_name: Some("main"),
                        from_column: from,
                        to_column: to,
                    })
                    .map_err(|rejection| DbError::NotSupported(rejection.reason))?,
            );
        }
        for added in &self.adds {
            statements.extend(
                generator
                    .generate_add_column(&added.request(table, None))
                    .map_err(|rejection| DbError::NotSupported(rejection.reason))?,
            );
        }
        Ok(statements)
    }
}

impl AddedColumn {
    fn request<'a>(&'a self, table: &'a str, schema: Option<&'a str>) -> AddColumnRequest<'a> {
        AddColumnRequest {
            table_name: table,
            schema_name: schema,
            column_name: &self.name,
            type_name: &self.type_name,
            nullable: self.nullable,
            default: self.default.as_deref(),
        }
    }
}

/// Copies the first row of `table` into the same-named scratch table, when the
/// real table has one.
fn copy_one_row(
    source: &RusqliteConnection,
    scratch: &RusqliteConnection,
    table: &str,
) -> Result<(), String> {
    let columns = table_columns(source, table)
        .map_err(|error| error.to_string())?
        .into_iter()
        .filter(|column| column.hidden == 0)
        .map(|column| column.name)
        .collect::<Vec<_>>();
    let list = columns
        .iter()
        .map(|column| quote_identifier(column))
        .collect::<Vec<_>>()
        .join(", ");
    let mut select = source
        .prepare(&format!(
            "SELECT {list} FROM main.{} LIMIT 1",
            quote_identifier(table)
        ))
        .map_err(|error| error.to_string())?;
    let mut rows = select.query([]).map_err(|error| error.to_string())?;
    let Some(row) = rows.next().map_err(|error| error.to_string())? else {
        return Ok(());
    };
    let values = (0..columns.len())
        .map(|index| row.get::<_, rusqlite::types::Value>(index))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?;
    let placeholders = vec!["?"; columns.len()].join(", ");
    scratch
        .execute(
            &format!(
                "INSERT INTO {} ({list}) VALUES ({placeholders})",
                quote_identifier(table)
            ),
            rusqlite::params_from_iter(values),
        )
        .map_err(|error| format!("a sample row could not be copied: {error}"))?;
    Ok(())
}

/// A managed plan (or nothing) followed by native column steps.
pub(super) struct ColumnStepsPlan {
    pub(super) state: Arc<Mutex<SqliteConnectionState>>,
    pub(super) table: String,
    pub(super) managed: Option<Box<dyn PreparedTableAlter>>,
    pub(super) statements: Vec<String>,
    pub(super) preview: TableAlterPreview,
}

impl ColumnStepsPlan {
    pub(super) fn new(
        state: Arc<Mutex<SqliteConnectionState>>,
        table: String,
        managed: Option<Box<dyn PreparedTableAlter>>,
        statements: Vec<String>,
    ) -> Self {
        let preview = match &managed {
            Some(managed) => {
                let inner = managed.preview();
                let mut combined = inner.statements.clone();
                combined.extend(statements.iter().cloned());
                let mut warnings = inner.warnings.clone();
                warnings.push(
                    "Column additions and renames run after the table change in a separate transaction, so this request is not atomic: if they fail, the table change stays applied."
                        .to_string(),
                );
                TableAlterPreview {
                    route: inner.route,
                    statements: combined,
                    warnings,
                    table_atomic: false,
                    driver_managed: true,
                }
            }
            None => TableAlterPreview {
                route: TableAlterRoute::Native,
                statements: statements.clone(),
                warnings: vec![
                    "Statements are illustrative; the driver executes the prepared plan."
                        .to_string(),
                ],
                table_atomic: true,
                driver_managed: true,
            },
        };
        Self {
            state,
            table,
            managed,
            statements,
            preview,
        }
    }

    fn run_native_steps(&self) -> Result<(), DbError> {
        let mut state = SqliteConnectionState::lock_checked(&self.state)?;
        if !state.is_autocommit() {
            return Err(DbError::NotSupported(
                "SQLite table alteration execution requires an autocommit connection".to_string(),
            ));
        }
        state.execute_batch("BEGIN IMMEDIATE").map_err(|error| {
            native_error(
                &self.table,
                format!("SQLite could not begin the column transaction: {error}"),
            )
        })?;
        for statement in &self.statements {
            if let Err(error) = state.execute_batch(statement) {
                let primary =
                    native_error(&self.table, format!("SQLite rejected {statement}: {error}"));
                return Err(rollback(&mut state, primary));
            }
        }
        if let Err(error) = state.execute_batch("COMMIT") {
            let primary = native_error(
                &self.table,
                format!("SQLite could not commit the column steps: {error}"),
            );
            return Err(rollback(&mut state, primary));
        }
        Ok(())
    }
}

fn rollback(state: &mut SqliteConnectionState, primary: DbError) -> DbError {
    let rolled_back = state.execute_batch("ROLLBACK").is_ok() && state.is_autocommit();
    if rolled_back {
        return primary;
    }
    state.mark_unusable("column steps failed with an uncertain rollback");
    DbError::query_failed(format!(
        "{primary}; the rollback did not complete, reconnect and inspect the table before retrying"
    ))
}

impl PreparedTableAlter for ColumnStepsPlan {
    fn preview(&self) -> &TableAlterPreview {
        &self.preview
    }

    fn execute(self: Box<Self>) -> Result<TableAlterOutcome, DbError> {
        let managed = self.managed.is_some();
        let mut applied = 0;
        let plan = ColumnStepsPlan {
            managed: None,
            ..*self
        };
        if let Some(managed_plan) = self.managed {
            applied = managed_plan.execute()?.statement_count;
        }
        plan.run_native_steps().map_err(|error| {
            if managed {
                DbError::query_failed(format!(
                    "{error}; the table change on main.{} was already applied, only the column additions and renames were not",
                    plan.table
                ))
            } else {
                error
            }
        })?;
        Ok(TableAlterOutcome {
            statement_count: applied + plan.statements.len(),
            table_atomic: !managed,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use dbflux_core::{
        Connection, DbError, PreparedTableAlter, TableAlterExpectedColumn, TableAlterOperation,
        TableAlterRequest, TableAlterRoute, TableRef,
    };
    use rusqlite::Connection as RusqliteConnection;

    use crate::driver::{SqliteConnection, SqliteConnectionState};

    struct Fixture {
        state: Arc<Mutex<SqliteConnectionState>>,
        connection: SqliteConnection,
    }

    impl Fixture {
        fn new() -> Self {
            let state = Arc::new(Mutex::new(SqliteConnectionState::new(
                RusqliteConnection::open_in_memory().expect("in-memory SQLite should open"),
            )));
            state
                .lock()
                .expect("state mutex should not be poisoned")
                .execute_batch(
                    "CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT, obsolete TEXT);
                     INSERT INTO people (id, name, obsolete) VALUES (1, 'ada', 'x'), (2, 'grace', 'y');",
                )
                .expect("fixture table should be created");
            let connection = SqliteConnection::for_test(state.clone());
            Self { state, connection }
        }

        fn prepare(
            &self,
            operations: Vec<TableAlterOperation>,
            expected_before: Vec<TableAlterExpectedColumn>,
        ) -> Result<Box<dyn PreparedTableAlter>, DbError> {
            self.connection
                .table_alter_planner()
                .expect("SQLite must opt into the table-alter planner seam")
                .prepare(&TableAlterRequest {
                    table: TableRef::new("people"),
                    operations,
                    expected_before,
                })
        }

        /// `(name, declared type, not null, default)` for every column, in order.
        fn columns(&self) -> Vec<(String, String, bool, Option<String>)> {
            let state = self
                .state
                .lock()
                .expect("state mutex should not be poisoned");
            let mut statement = state
                .prepare(
                    "SELECT name, type, \"notnull\", dflt_value FROM pragma_table_info('people')",
                )
                .expect("table_info should prepare");
            statement
                .query_map([], |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get::<_, i64>(2)? == 1,
                        row.get(3)?,
                    ))
                })
                .expect("table_info should run")
                .collect::<Result<Vec<_>, _>>()
                .expect("table_info rows should decode")
        }

        fn names(&self) -> Vec<String> {
            self.columns().into_iter().map(|column| column.0).collect()
        }

        fn rows(&self, columns: &str) -> Vec<Vec<Option<String>>> {
            let state = self
                .state
                .lock()
                .expect("state mutex should not be poisoned");
            let width = columns.split(',').count();
            let casts = columns
                .split(',')
                .map(|column| format!("CAST({column} AS TEXT)"))
                .collect::<Vec<_>>()
                .join(", ");
            let mut statement = state
                .prepare(&format!("SELECT {casts} FROM people ORDER BY id"))
                .expect("select should prepare");
            statement
                .query_map([], |row| {
                    (0..width)
                        .map(|index| row.get::<_, Option<String>>(index))
                        .collect::<Result<Vec<_>, _>>()
                })
                .expect("select should run")
                .collect::<Result<Vec<_>, _>>()
                .expect("rows should decode")
        }
    }

    fn make_name_required() -> TableAlterOperation {
        TableAlterOperation::AlterColumn {
            name: "name".to_string(),
            new_type: None,
            nullable: Some(false),
            default: None,
        }
    }

    fn add_nickname() -> TableAlterOperation {
        TableAlterOperation::AddColumn {
            name: "nickname".to_string(),
            type_name: "TEXT".to_string(),
            nullable: true,
            default: Some("'none'".to_string()),
        }
    }

    fn expect_name_nullable() -> TableAlterExpectedColumn {
        TableAlterExpectedColumn {
            name: "name".to_string(),
            type_name: None,
            nullable: Some(true),
            default: None,
        }
    }

    #[test]
    fn add_next_to_a_rebuild_alteration_applies_in_one_request_without_losing_rows() {
        let fixture = Fixture::new();
        let plan = fixture
            .prepare(
                vec![make_name_required(), add_nickname()],
                vec![expect_name_nullable()],
            )
            .expect("an add next to a rebuild alteration must prepare");

        assert_eq!(plan.preview().route, TableAlterRoute::Rebuild);
        assert!(
            !plan.preview().table_atomic,
            "the add runs after the rebuild, so the request is not atomic"
        );
        assert!(
            plan.preview()
                .statements
                .iter()
                .any(|statement| statement.contains("ADD COLUMN \"nickname\"")),
            "{:?}",
            plan.preview().statements
        );
        assert!(
            plan.preview()
                .warnings
                .iter()
                .any(|warning| warning.contains("not atomic"))
        );
        assert!(
            !fixture.names().contains(&"nickname".to_string()),
            "prepare must stay read-only"
        );

        let outcome = plan.execute().expect("the prepared request must execute");

        assert!(!outcome.table_atomic);
        assert_eq!(fixture.names(), ["id", "name", "obsolete", "nickname"]);
        let columns = fixture.columns();
        assert!(columns[1].2, "name must now be NOT NULL: {columns:?}");
        assert_eq!(
            fixture.rows("id, name, obsolete, nickname"),
            vec![
                vec![
                    Some("1".into()),
                    Some("ada".into()),
                    Some("x".into()),
                    Some("none".into())
                ],
                vec![
                    Some("2".into()),
                    Some("grace".into()),
                    Some("y".into()),
                    Some("none".into())
                ],
            ]
        );
    }

    #[test]
    fn rename_next_to_an_alteration_of_the_renamed_column_applies_and_keeps_the_data() {
        let fixture = Fixture::new();
        let plan = fixture
            .prepare(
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
                ],
                vec![TableAlterExpectedColumn {
                    name: "full_name".to_string(),
                    ..expect_name_nullable()
                }],
            )
            .expect("an alteration of a renamed column must prepare against the old name");

        assert_eq!(plan.preview().route, TableAlterRoute::Rebuild);
        plan.execute().expect("the prepared request must execute");

        assert_eq!(fixture.names(), ["id", "full_name", "obsolete"]);
        assert!(fixture.columns()[1].2, "full_name must be NOT NULL");
        assert_eq!(
            fixture.rows("full_name"),
            vec![vec![Some("ada".into())], vec![Some("grace".into())]]
        );
    }

    #[test]
    fn drop_next_to_an_add_and_a_rename_applies() {
        let fixture = Fixture::new();
        let plan = fixture
            .prepare(
                vec![
                    TableAlterOperation::DropColumn {
                        name: "obsolete".to_string(),
                    },
                    TableAlterOperation::RenameColumn {
                        from: "name".to_string(),
                        to: "full_name".to_string(),
                    },
                    add_nickname(),
                ],
                Vec::new(),
            )
            .expect("drop, rename and add must prepare");
        plan.execute().expect("the prepared request must execute");

        assert_eq!(fixture.names(), ["id", "full_name", "nickname"]);
        assert_eq!(fixture.rows("id").len(), 2);
    }

    #[test]
    fn add_and_rename_alone_run_natively_in_one_atomic_transaction() {
        let fixture = Fixture::new();
        let plan = fixture
            .prepare(
                vec![
                    TableAlterOperation::RenameColumn {
                        from: "name".to_string(),
                        to: "full_name".to_string(),
                    },
                    add_nickname(),
                ],
                Vec::new(),
            )
            .expect("add and rename must prepare");

        assert_eq!(plan.preview().route, TableAlterRoute::Native);
        assert!(plan.preview().table_atomic);
        let outcome = plan.execute().expect("the prepared request must execute");

        assert_eq!(outcome.statement_count, 2);
        assert!(outcome.table_atomic);
        assert_eq!(fixture.names(), ["id", "full_name", "obsolete", "nickname"]);
    }

    #[test]
    fn requests_the_steps_cannot_honor_are_refused_whole_and_change_nothing() {
        let rejected: Vec<(&str, Vec<TableAlterOperation>)> = vec![
            (
                "add of an existing column",
                vec![
                    make_name_required(),
                    TableAlterOperation::AddColumn {
                        name: "NAME".to_string(),
                        type_name: "TEXT".to_string(),
                        nullable: true,
                        default: None,
                    },
                ],
            ),
            (
                "NOT NULL add without a default",
                vec![
                    make_name_required(),
                    TableAlterOperation::AddColumn {
                        name: "nickname".to_string(),
                        type_name: "TEXT".to_string(),
                        nullable: false,
                        default: None,
                    },
                ],
            ),
            (
                "non-constant default",
                vec![
                    make_name_required(),
                    TableAlterOperation::AddColumn {
                        name: "stamp".to_string(),
                        type_name: "TEXT".to_string(),
                        nullable: true,
                        default: Some("CURRENT_TIMESTAMP".to_string()),
                    },
                ],
            ),
            (
                "rename onto an existing column",
                vec![
                    make_name_required(),
                    TableAlterOperation::RenameColumn {
                        from: "obsolete".to_string(),
                        to: "id".to_string(),
                    },
                ],
            ),
            (
                "rename of a missing column",
                vec![
                    make_name_required(),
                    TableAlterOperation::RenameColumn {
                        from: "ghost".to_string(),
                        to: "spirit".to_string(),
                    },
                ],
            ),
            (
                "alteration by the old name of a renamed column",
                vec![
                    make_name_required(),
                    TableAlterOperation::RenameColumn {
                        from: "name".to_string(),
                        to: "full_name".to_string(),
                    },
                ],
            ),
            (
                "unsupported change next to an add",
                vec![
                    TableAlterOperation::Unsupported {
                        description: "index".to_string(),
                    },
                    add_nickname(),
                ],
            ),
        ];

        for (description, operations) in rejected {
            let fixture = Fixture::new();
            let before = fixture.columns();

            let outcome = fixture
                .prepare(operations, Vec::new())
                .map(|plan| plan.execute());

            assert!(
                matches!(outcome, Err(DbError::NotSupported(_))),
                "{description} must be refused whole at prepare, got {:?}",
                outcome.map(|_| ())
            );
            assert_eq!(
                fixture.columns(),
                before,
                "{description} must change nothing"
            );
        }
    }

    #[test]
    fn a_stale_expectation_refuses_the_request_before_the_add_runs() {
        let fixture = Fixture::new();
        let stale = TableAlterExpectedColumn {
            nullable: Some(false),
            ..expect_name_nullable()
        };

        let outcome = fixture.prepare(vec![make_name_required(), add_nickname()], vec![stale]);

        assert!(matches!(outcome, Err(DbError::NotSupported(_))));
        assert_eq!(fixture.names(), ["id", "name", "obsolete"]);
    }

    #[test]
    fn a_managed_part_that_fails_at_execution_leaves_the_table_and_the_add_untouched() {
        let fixture = Fixture::new();
        let plan = fixture
            .prepare(
                vec![make_name_required(), add_nickname()],
                vec![expect_name_nullable()],
            )
            .expect("the request prepares while the data still allows it");
        fixture
            .state
            .lock()
            .expect("state mutex should not be poisoned")
            .execute_batch("UPDATE people SET name = NULL WHERE id = 2")
            .expect("data change should apply");
        let before = fixture.columns();

        assert!(plan.execute().is_err());
        assert_eq!(fixture.columns(), before);
        assert_eq!(
            fixture.rows("name"),
            vec![vec![Some("ada".into())], vec![None]]
        );
    }

    fn strict_fixture() -> Fixture {
        let state = Arc::new(Mutex::new(SqliteConnectionState::new(
            RusqliteConnection::open_in_memory().expect("in-memory SQLite should open"),
        )));
        state
            .lock()
            .expect("state mutex should not be poisoned")
            .execute_batch(
                "CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT, obsolete TEXT) STRICT;
                 INSERT INTO people VALUES (1, 'ada', 'x');",
            )
            .expect("strict fixture should be created");
        let connection = SqliteConnection::for_test(state.clone());
        Fixture { state, connection }
    }

    #[test]
    fn an_add_a_strict_table_rejects_is_refused_before_the_managed_part_runs() {
        let fixture = strict_fixture();
        let before = fixture.columns();
        let outcome = fixture
            .prepare(
                vec![
                    TableAlterOperation::DropColumn {
                        name: "obsolete".to_string(),
                    },
                    TableAlterOperation::AddColumn {
                        name: "nick".to_string(),
                        type_name: "VARCHAR(10)".to_string(),
                        nullable: true,
                        default: None,
                    },
                ],
                Vec::new(),
            )
            .map(|plan| plan.execute());
        assert!(
            matches!(outcome, Err(DbError::NotSupported(_))),
            "{:?}",
            outcome.map(|_| ())
        );
        assert_eq!(fixture.columns(), before);
    }

    #[test]
    fn a_not_null_add_without_default_is_allowed_on_an_empty_table_only() {
        let not_null_add = || {
            vec![TableAlterOperation::AddColumn {
                name: "nick".to_string(),
                type_name: "TEXT".to_string(),
                nullable: false,
                default: None,
            }]
        };
        let fixture = Fixture::new();
        fixture
            .state
            .lock()
            .expect("state mutex should not be poisoned")
            .execute_batch("DELETE FROM people")
            .expect("rows should be deleted");
        fixture
            .prepare(not_null_add(), Vec::new())
            .expect("an empty table accepts a NOT NULL add")
            .execute()
            .expect("the add should apply");
        assert!(fixture.names().contains(&"nick".to_string()));

        let populated = Fixture::new();
        assert!(populated.prepare(not_null_add(), Vec::new()).is_err());
    }

    #[test]
    fn a_drop_of_a_rename_target_is_refused_and_changes_nothing() {
        let fixture = Fixture::new();
        let before = fixture.columns();
        let outcome = fixture
            .prepare(
                vec![
                    TableAlterOperation::DropColumn {
                        name: "full_name".to_string(),
                    },
                    TableAlterOperation::RenameColumn {
                        from: "name".to_string(),
                        to: "full_name".to_string(),
                    },
                ],
                Vec::new(),
            )
            .map(|plan| plan.execute());
        assert!(
            matches!(outcome, Err(DbError::NotSupported(_))),
            "{:?}",
            outcome.map(|_| ())
        );
        assert_eq!(fixture.columns(), before);
    }

    #[test]
    fn a_case_only_rename_is_accepted() {
        let fixture = Fixture::new();
        fixture
            .prepare(
                vec![TableAlterOperation::RenameColumn {
                    from: "name".to_string(),
                    to: "Name".to_string(),
                }],
                Vec::new(),
            )
            .expect("a case-only rename must prepare")
            .execute()
            .expect("a case-only rename must apply");
        assert_eq!(fixture.names(), ["id", "Name", "obsolete"]);
    }

    fn fixture_with(sql: &str) -> Fixture {
        let state = Arc::new(Mutex::new(SqliteConnectionState::new(
            RusqliteConnection::open_in_memory().expect("in-memory SQLite should open"),
        )));
        state
            .lock()
            .expect("state mutex should not be poisoned")
            .execute_batch(sql)
            .expect("fixture should be created");
        let connection = SqliteConnection::for_test(state.clone());
        Fixture { state, connection }
    }

    #[test]
    fn a_table_with_a_foreign_key_and_a_row_accepts_an_add_and_a_rename() {
        let fixture = fixture_with(
            "PRAGMA foreign_keys = ON;
             CREATE TABLE teams (id INTEGER PRIMARY KEY);
             CREATE TABLE people (
                 id INTEGER PRIMARY KEY,
                 name TEXT,
                 team_id INTEGER REFERENCES teams (id),
                 CHECK (length(name) < 50)
             );
             CREATE TRIGGER people_audit AFTER INSERT ON people
                 BEGIN UPDATE teams SET id = id WHERE id = new.team_id; END;
             CREATE VIEW people_names AS SELECT name FROM people;
             INSERT INTO teams VALUES (1);
             INSERT INTO people VALUES (1, 'ada', 1);
             PRAGMA foreign_keys = OFF;",
        );
        fixture
            .prepare(
                vec![
                    add_nickname(),
                    TableAlterOperation::RenameColumn {
                        from: "name".to_string(),
                        to: "full_name".to_string(),
                    },
                ],
                Vec::new(),
            )
            .expect("a foreign key to another table must not refuse the column steps")
            .execute()
            .expect("the steps should apply");
        assert_eq!(fixture.names(), ["id", "full_name", "team_id", "nickname"]);
    }

    #[test]
    fn the_probe_still_enforces_check_constraints_on_the_copied_row() {
        let fixture = fixture_with(
            "CREATE TABLE teams (id INTEGER PRIMARY KEY);
             CREATE TABLE people (
                 id INTEGER PRIMARY KEY,
                 name TEXT CHECK (length(name) > 0),
                 team_id INTEGER REFERENCES teams (id)
             ) STRICT;
             INSERT INTO people VALUES (1, 'ada', NULL);",
        );
        let outcome = fixture.prepare(
            vec![TableAlterOperation::AddColumn {
                name: "nick".to_string(),
                type_name: "VARCHAR(10)".to_string(),
                nullable: true,
                default: None,
            }],
            Vec::new(),
        );
        assert!(matches!(outcome, Err(DbError::NotSupported(_))));
    }
}
