//! The apply session against a real SQLite database: legacy units and managed
//! rebuilds in one apply, where the rebuild plan is prepared before the
//! earlier units change the catalog.

use std::path::PathBuf;
use std::sync::Arc;

use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, MutationPolicy, QueryRequest, TableChange, TableInfo,
    Value, diff_schema,
};
use dbflux_driver_sqlite::SqliteDriver;

use super::super::{ChangesetSelection, execute_prepared, prepare_changeset};
use crate::schema_diff::apply::DdlApplyDeps;

struct Database {
    connection: Arc<dyn dbflux_core::Connection>,
    path: PathBuf,
}

impl Drop for Database {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_file(&self.path) {
            log::warn!("test database cleanup failed: {error}");
        }
    }
}

fn database(setup: &str) -> Database {
    let path = std::env::temp_dir().join(format!("dbflux_apply_{}.db", uuid::Uuid::new_v4()));
    let profile = ConnectionProfile::new(
        "apply-sqlite",
        DbConfig::SQLite {
            path: path.clone(),
            connection_id: None,
        },
    );
    let connection: Arc<dyn dbflux_core::Connection> = Arc::from(
        SqliteDriver::new()
            .connect(&profile)
            .expect("the SQLite test database should open"),
    );
    connection
        .execute(&QueryRequest::new(setup))
        .expect("the test schema should be created");
    Database { connection, path }
}

fn deps(database: &Database) -> DdlApplyDeps {
    DdlApplyDeps {
        connection: Arc::clone(&database.connection),
        event_sink: None,
        connection_id: "connection".to_string(),
        driver_id: "sqlite".to_string(),
        policy: MutationPolicy::Allowed,
        read_only_reason: None,
    }
}

fn details(database: &Database, name: &str) -> TableInfo {
    database
        .connection
        .table_details("main", None, name)
        .expect("table details should load")
}

fn column_names(database: &Database, name: &str) -> Vec<String> {
    details(database, name)
        .columns
        .unwrap_or_default()
        .into_iter()
        .map(|column| column.name)
        .collect()
}

fn rows(database: &Database, sql: &str) -> Vec<Vec<Value>> {
    database
        .connection
        .execute(&QueryRequest::new(sql))
        .expect("the query should run")
        .rows
        .into_iter()
        .map(|row| row.into_iter().collect())
        .collect()
}

fn new_table(name: &str) -> TableInfo {
    let mut table = details_template();
    table.name = name.to_string();
    table
}

fn details_template() -> TableInfo {
    let scratch = database("CREATE TABLE template (id INTEGER PRIMARY KEY, label TEXT)");
    details(&scratch, "template")
}

/// The changes between `before` and the same tables edited by `edit`, plus
/// the tables in `added`.
fn changes(
    before: &[TableInfo],
    edit: impl Fn(&mut TableInfo),
    added: Vec<TableInfo>,
) -> Vec<TableChange> {
    let mut after: Vec<TableInfo> = before.to_vec();
    after.iter_mut().for_each(edit);
    after.extend(added);
    diff_schema(before, &after)
}

const SHOP: &str = "CREATE TABLE order_items (id INTEGER PRIMARY KEY, quantity INTEGER);
     CREATE TABLE orders (id INTEGER PRIMARY KEY, total INTEGER NOT NULL, note TEXT);
     INSERT INTO orders (id, total, note) VALUES (1, 10, 'first'), (2, 20, NULL);
     INSERT INTO order_items (id, quantity) VALUES (1, 3);";

fn shop_edit(table: &mut TableInfo) {
    let Some(columns) = table.columns.as_mut() else {
        return;
    };
    match table.name.as_str() {
        "order_items" => {
            let mut added = columns[1].clone();
            added.name = "unit_price".to_string();
            added.is_primary_key = false;
            columns.push(added);
        }
        "orders" => columns[1].type_name = "BIGINT".to_string(),
        _ => {}
    }
}

#[test]
fn a_legacy_unit_and_a_managed_rebuild_apply_in_one_run() {
    let database = database(SHOP);
    let before = vec![
        details(&database, "order_items"),
        details(&database, "orders"),
    ];
    let selection = ChangesetSelection {
        changes: changes(&before, shop_edit, vec![new_table("invoices")]),
        creation_metadata: Vec::new(),
    };

    let prepared = prepare_changeset(&database.connection, deps(&database), &before, &selection)
        .expect("the whole selection should prepare");
    assert_eq!(prepared.unit_count(), 2, "one legacy unit and one rebuild");

    let outcome = execute_prepared(prepared)
        .unwrap_or_else(|failure| panic!("the mixed apply should complete: {}", failure.message));

    assert_eq!(outcome.tables_applied, 3);
    assert_eq!(
        column_names(&database, "order_items"),
        ["id", "quantity", "unit_price"]
    );
    assert!(!column_names(&database, "invoices").is_empty());
    assert_eq!(
        details(&database, "orders").columns.unwrap_or_default()[1].type_name,
        "BIGINT"
    );
    assert_eq!(
        rows(&database, "SELECT id, total, note FROM orders ORDER BY id"),
        [
            vec![Value::Int(1), Value::Int(10), Value::Text("first".into())],
            vec![Value::Int(2), Value::Int(20), Value::Null],
        ]
    );
}

#[test]
fn a_plan_that_no_longer_matches_what_was_confirmed_runs_nothing_more() {
    let database = database(SHOP);
    let before = vec![
        details(&database, "order_items"),
        details(&database, "orders"),
    ];
    let selection = ChangesetSelection {
        changes: changes(&before, shop_edit, vec![new_table("invoices")]),
        creation_metadata: Vec::new(),
    };
    let prepared = prepare_changeset(&database.connection, deps(&database), &before, &selection)
        .expect("the whole selection should prepare");

    // Another session changes the very table that is about to be rebuilt
    // after the user confirmed.
    database
        .connection
        .execute(&QueryRequest::new(
            "ALTER TABLE orders ADD COLUMN extra TEXT",
        ))
        .expect("the concurrent change should apply");

    let failure = execute_prepared(prepared).expect_err("the rebuild must be refused");

    assert_eq!(failure.failed_table, "orders");
    assert_eq!(failure.tables_applied, 2, "{failure:?}");
    assert_eq!(failure.tables_remaining, 0);
    assert!(
        failure.message.contains("earlier steps"),
        "the refusal says earlier steps stay applied: {}",
        failure.message
    );
    assert_eq!(
        details(&database, "orders").columns.unwrap_or_default()[1].type_name,
        "INTEGER",
        "the refused rebuild must not have run"
    );
    assert!(!column_names(&database, "invoices").is_empty());
}
