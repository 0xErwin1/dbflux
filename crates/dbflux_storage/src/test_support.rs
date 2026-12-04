//! Raw access to the internal database for tests in other crates.
//!
//! Tests outside this crate sometimes need what no repository offers: a
//! parent row that satisfies a foreign key, a trigger that makes a write
//! fail, or a scalar read that proves what a write stored. These helpers run
//! that SQL without handing out a connection, so no other crate depends on
//! SQLite to test against the internal database.
//!
//! Every helper opens its own connection to the database file, so the SQL it
//! runs must not rely on connection-local state (`TEMP` objects, pragmas).

use std::path::Path;

use rusqlite::types::Value;
use rusqlite::{Connection, OptionalExtension, params_from_iter};

use crate::bootstrap::StorageRuntime;
use crate::error::StorageError;

/// A value bound to a `?N` placeholder.
#[derive(Debug, Clone, PartialEq)]
pub enum SqlValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
}

impl From<&str> for SqlValue {
    fn from(value: &str) -> Self {
        SqlValue::Text(value.to_string())
    }
}

impl From<String> for SqlValue {
    fn from(value: String) -> Self {
        SqlValue::Text(value)
    }
}

impl From<&String> for SqlValue {
    fn from(value: &String) -> Self {
        SqlValue::Text(value.clone())
    }
}

impl From<i64> for SqlValue {
    fn from(value: i64) -> Self {
        SqlValue::Integer(value)
    }
}

impl From<i32> for SqlValue {
    fn from(value: i32) -> Self {
        SqlValue::Integer(i64::from(value))
    }
}

impl From<f64> for SqlValue {
    fn from(value: f64) -> Self {
        SqlValue::Real(value)
    }
}

impl From<bool> for SqlValue {
    fn from(value: bool) -> Self {
        SqlValue::Integer(i64::from(value))
    }
}

impl<T: Into<SqlValue>> From<Option<T>> for SqlValue {
    fn from(value: Option<T>) -> Self {
        value.map_or(SqlValue::Null, Into::into)
    }
}

impl From<SqlValue> for Value {
    fn from(value: SqlValue) -> Self {
        match value {
            SqlValue::Null => Value::Null,
            SqlValue::Integer(integer) => Value::Integer(integer),
            SqlValue::Real(real) => Value::Real(real),
            SqlValue::Text(text) => Value::Text(text),
        }
    }
}

impl From<Value> for SqlValue {
    fn from(value: Value) -> Self {
        match value {
            Value::Null => SqlValue::Null,
            Value::Integer(integer) => SqlValue::Integer(integer),
            Value::Real(real) => SqlValue::Real(real),
            Value::Text(text) => SqlValue::Text(text),
            Value::Blob(bytes) => SqlValue::Text(String::from_utf8_lossy(&bytes).into_owned()),
        }
    }
}

/// Builds the parameter list of a helper call from mixed value types.
#[macro_export]
macro_rules! sql_values {
    ($($value:expr),* $(,)?) => {
        &[$($crate::test_support::SqlValue::from($value)),*]
    };
}

fn sqlite_error(path: &Path) -> impl Fn(rusqlite::Error) -> StorageError + '_ {
    move |source| StorageError::Sqlite {
        path: path.to_path_buf(),
        source,
    }
}

fn bound(values: &[SqlValue]) -> impl Iterator<Item = Value> + '_ {
    values.iter().cloned().map(Value::from)
}

fn open(path: &Path) -> Result<Connection, StorageError> {
    crate::sqlite::open_database(path)
}

/// Runs one or more statements against the database at `path`.
pub fn execute_batch_at(path: &Path, sql: &str) -> Result<(), StorageError> {
    open(path)?.execute_batch(sql).map_err(sqlite_error(path))
}

/// Runs one statement against the database at `path` and returns the number
/// of rows it changed.
pub fn execute_at(path: &Path, sql: &str, values: &[SqlValue]) -> Result<usize, StorageError> {
    open(path)?
        .execute(sql, params_from_iter(bound(values)))
        .map_err(sqlite_error(path))
}

/// Reads the first column of every row the query returns from the database
/// at `path`.
pub fn query_column_at(
    path: &Path,
    sql: &str,
    values: &[SqlValue],
) -> Result<Vec<SqlValue>, StorageError> {
    let connection = open(path)?;
    let mut statement = connection.prepare(sql).map_err(sqlite_error(path))?;

    let rows = statement
        .query_map(params_from_iter(bound(values)), |row| {
            row.get::<_, Value>(0)
        })
        .map_err(sqlite_error(path))?;

    rows.map(|row| row.map(SqlValue::from).map_err(sqlite_error(path)))
        .collect()
}

/// Reads the first column of the first row the query returns from the
/// database at `path`, or `None` when it returns no row.
pub fn query_value_at(
    path: &Path,
    sql: &str,
    values: &[SqlValue],
) -> Result<Option<SqlValue>, StorageError> {
    open(path)?
        .query_row(sql, params_from_iter(bound(values)), |row| {
            row.get::<_, Value>(0)
        })
        .optional()
        .map(|value| value.map(SqlValue::from))
        .map_err(sqlite_error(path))
}

/// Runs one or more statements against the runtime's database.
pub fn execute_batch(runtime: &StorageRuntime, sql: &str) -> Result<(), StorageError> {
    execute_batch_at(runtime.dbflux_db_path(), sql)
}

/// Runs one statement against the runtime's database and returns the number
/// of rows it changed.
pub fn execute(
    runtime: &StorageRuntime,
    sql: &str,
    values: &[SqlValue],
) -> Result<usize, StorageError> {
    execute_at(runtime.dbflux_db_path(), sql, values)
}

/// Reads the first column of every row the query returns.
pub fn query_column(
    runtime: &StorageRuntime,
    sql: &str,
    values: &[SqlValue],
) -> Result<Vec<SqlValue>, StorageError> {
    query_column_at(runtime.dbflux_db_path(), sql, values)
}

/// Reads the first column of the first row the query returns, or `None` when
/// it returns no row.
pub fn query_value(
    runtime: &StorageRuntime,
    sql: &str,
    values: &[SqlValue],
) -> Result<Option<SqlValue>, StorageError> {
    query_value_at(runtime.dbflux_db_path(), sql, values)
}

/// Reads an integer scalar, such as a `COUNT(*)`.
pub fn query_i64(
    runtime: &StorageRuntime,
    sql: &str,
    values: &[SqlValue],
) -> Result<i64, StorageError> {
    match query_value(runtime, sql, values)? {
        Some(SqlValue::Integer(integer)) => Ok(integer),
        other => Err(StorageError::Data(format!(
            "expected one integer from `{sql}`, got {other:?}"
        ))),
    }
}

/// Inserts the minimal `cfg_connection_profiles` row that lets a test store
/// rows whose foreign key points at a connection profile.
pub fn insert_connection_profile(
    runtime: &StorageRuntime,
    profile_id: &str,
    name: &str,
) -> Result<(), StorageError> {
    execute(
        runtime,
        "INSERT INTO cfg_connection_profiles (id, name) VALUES (?1, ?2)",
        &[profile_id.into(), name.into()],
    )
    .map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn runtime() -> StorageRuntime {
        StorageRuntime::in_memory().expect("test runtime")
    }

    #[test]
    fn inserted_profile_is_visible_to_the_runtime_repository() {
        let runtime = runtime();

        insert_connection_profile(&runtime, "profile-1", "fixture").expect("insert profile");

        let stored = runtime
            .connection_profiles()
            .get("profile-1")
            .expect("read profile");
        assert_eq!(stored.map(|profile| profile.name), Some("fixture".into()));
    }

    #[test]
    fn execute_binds_mixed_values_and_reports_changed_rows() {
        let runtime = runtime();
        execute_batch(
            &runtime,
            "CREATE TABLE fixture (label TEXT, amount INTEGER, note TEXT)",
        )
        .expect("create table");

        let changed = execute(
            &runtime,
            "INSERT INTO fixture (label, amount, note) VALUES (?1, ?2, ?3)",
            crate::sql_values!["first", 7_i64, None::<&str>],
        )
        .expect("insert row");

        assert_eq!(changed, 1);
        assert_eq!(
            query_i64(
                &runtime,
                "SELECT amount FROM fixture WHERE label = ?1",
                &["first".into()]
            )
            .expect("read amount"),
            7
        );
        assert_eq!(
            query_value(&runtime, "SELECT note FROM fixture", &[]).expect("read note"),
            Some(SqlValue::Null)
        );
    }

    #[test]
    fn query_value_is_none_without_a_row_and_query_column_lists_every_row() {
        let runtime = runtime();
        execute_batch(
            &runtime,
            "CREATE TABLE fixture (label TEXT); \
             INSERT INTO fixture VALUES ('a'); \
             INSERT INTO fixture VALUES ('b');",
        )
        .expect("seed table");

        assert_eq!(
            query_value(
                &runtime,
                "SELECT label FROM fixture WHERE label = 'missing'",
                &[]
            )
            .expect("read missing"),
            None
        );
        assert_eq!(
            query_column(&runtime, "SELECT label FROM fixture ORDER BY label", &[])
                .expect("read labels"),
            vec![SqlValue::from("a"), SqlValue::from("b")]
        );
    }

    #[test]
    fn query_i64_rejects_a_scalar_that_is_not_an_integer() {
        let runtime = runtime();

        let error = query_i64(&runtime, "SELECT 'text'", &[]).expect_err("text is not an integer");

        assert_eq!(
            error.to_string(),
            "storage data error: expected one integer from `SELECT 'text'`, got Some(Text(\"text\"))"
        );
    }

    #[test]
    fn a_failing_statement_reports_the_database_path() {
        let runtime = runtime();

        let error = execute_batch(&runtime, "INSERT INTO missing_table VALUES (1)")
            .expect_err("unknown table");

        assert!(
            matches!(&error, StorageError::Sqlite { path, .. } if path == runtime.dbflux_db_path()),
            "unexpected error: {error}"
        );
    }
}
