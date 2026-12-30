//! Stores a set of rows by writing only those that differ from what is there.
//!
//! The rows wanted are matched to the stored ones by the columns that tell them
//! apart. A matched row is updated only where SQLite itself finds a column
//! different, so it keeps its id; a row without a match is inserted, and a
//! stored row nothing matched is deleted. The caller holds the transaction.

use rusqlite::{Connection, params_from_iter, types::Value};

use crate::error::StorageError;

pub(crate) struct Table {
    pub name: &'static str,
    /// The condition on `?1` that selects the rows of one owner; empty when
    /// the rows are the whole table.
    pub owned_by: &'static str,
    /// The columns that tell the rows of one owner apart.
    pub key: &'static [&'static str],
    /// How the table records when a row was created and last changed, when it
    /// does.
    pub stamp: Option<Stamp>,
}

/// The format a table writes its timestamps in.
pub(crate) enum Stamp {
    /// SQLite's `datetime('now')`.
    Sqlite,
    /// RFC 3339, as the rows of the table were first written.
    Rfc3339,
}

/// The columns of one row. An `id` column is written only when the row is new.
pub(crate) type Row = Vec<(&'static str, Value)>;

/// What has to be written for the stored rows to become the wanted ones.
pub(crate) struct Changes<'a> {
    table: &'a Table,
    rows: &'a [Row],
    /// For each wanted row, the `rowid` and `id` of the stored row it matches.
    matched: Vec<Option<(i64, Value)>>,
    gone: Vec<i64>,
}

fn sqlite_error(source: rusqlite::Error) -> StorageError {
    StorageError::Sqlite {
        path: "dbflux.db".into(),
        source,
    }
}

fn column<'a>(row: &'a Row, name: &str) -> Option<&'a Value> {
    row.iter()
        .find(|(column, _)| *column == name)
        .map(|(_, value)| value)
}

/// Reads the stored rows and matches `rows` to them. `owner` is the value of
/// `?1` in [`Table::owned_by`].
pub(crate) fn compare<'a>(
    conn: &Connection,
    table: &'a Table,
    owner: Option<&str>,
    rows: &'a [Row],
) -> Result<Changes<'a>, StorageError> {
    let has_id = rows.iter().any(|row| column(row, "id").is_some());
    let mut sql = format!("SELECT rowid, {}", if has_id { "id" } else { "NULL" });
    for name in table.key {
        sql.push_str(", ");
        sql.push_str(name);
    }
    sql.push_str(" FROM ");
    sql.push_str(table.name);
    if !table.owned_by.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(table.owned_by);
    }

    let mut statement = conn.prepare(&sql).map_err(sqlite_error)?;
    let mut stored = statement
        .query_map(params_from_iter(owner), |row| {
            let key = (0..table.key.len())
                .map(|index| row.get::<_, Value>(index + 2))
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok((row.get::<_, i64>(0)?, row.get::<_, Value>(1)?, key))
        })
        .map_err(sqlite_error)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sqlite_error)?;

    let matched = rows
        .iter()
        .map(|row| {
            let position = stored.iter().position(|(_, _, key)| {
                table
                    .key
                    .iter()
                    .zip(key)
                    .all(|(name, value)| column(row, name) == Some(value))
            })?;
            let (rowid, id, _) = stored.swap_remove(position);
            Some((rowid, id))
        })
        .collect();

    Ok(Changes {
        table,
        rows,
        matched,
        gone: stored.into_iter().map(|(rowid, _, _)| rowid).collect(),
    })
}

impl Changes<'_> {
    pub(crate) fn delete_gone(&self, conn: &Connection) -> Result<(), StorageError> {
        let sql = format!("DELETE FROM {} WHERE rowid = ?1", self.table.name);
        for rowid in &self.gone {
            conn.execute(&sql, [rowid]).map_err(sqlite_error)?;
        }
        Ok(())
    }

    /// Inserts and updates in the order of the wanted rows. Returns the id each
    /// one has in the table, empty for a table without ids.
    pub(crate) fn write(&self, conn: &Connection) -> Result<Vec<String>, StorageError> {
        let mut ids = Vec::with_capacity(self.rows.len());

        for (row, matched) in self.rows.iter().zip(&self.matched) {
            let id = match matched {
                Some((rowid, id)) => {
                    self.update(conn, row, *rowid)?;
                    Some(id)
                }
                None => {
                    self.insert(conn, row)?;
                    column(row, "id")
                }
            };
            ids.push(match id {
                Some(Value::Text(id)) => id.clone(),
                _ => String::new(),
            });
        }

        Ok(ids)
    }

    fn insert(&self, conn: &Connection, row: &Row) -> Result<(), StorageError> {
        let mut columns: Vec<&str> = row.iter().map(|(name, _)| *name).collect();
        let mut values: Vec<String> = (1..=row.len()).map(|index| format!("?{index}")).collect();
        let mut parameters: Vec<Value> = row.iter().map(|(_, value)| value.clone()).collect();
        if self.table.stamp.is_some() {
            columns.extend(["created_at", "updated_at"]);
            let placeholder = match self.table.stamp {
                Some(Stamp::Sqlite) => "datetime('now')".to_string(),
                Some(Stamp::Rfc3339) => {
                    parameters.push(Value::Text(now_rfc3339()));
                    format!("?{}", parameters.len())
                }
                None => unreachable!("stamp was just checked"),
            };
            values.extend([placeholder.clone(), placeholder]);
        }

        let sql = format!(
            "INSERT INTO {} ({}) VALUES ({})",
            self.table.name,
            columns.join(", "),
            values.join(", ")
        );
        conn.execute(&sql, params_from_iter(parameters.iter()))
            .map_err(sqlite_error)?;
        Ok(())
    }

    fn update(&self, conn: &Connection, row: &Row, rowid: i64) -> Result<(), StorageError> {
        let columns: Vec<&(&str, Value)> = row.iter().filter(|(name, _)| *name != "id").collect();
        if columns.is_empty() {
            return Ok(());
        }

        let mut parameters: Vec<Value> = columns.iter().map(|(_, value)| value.clone()).collect();
        let mut assignments: Vec<String> = Vec::with_capacity(columns.len() + 1);
        let mut differences = Vec::with_capacity(columns.len());
        for (index, (name, _)) in columns.iter().enumerate() {
            assignments.push(format!("{name} = ?{}", index + 1));
            differences.push(format!("{name} IS NOT ?{}", index + 1));
        }
        match self.table.stamp {
            Some(Stamp::Sqlite) => assignments.push("updated_at = datetime('now')".to_string()),
            Some(Stamp::Rfc3339) => {
                parameters.push(Value::Text(now_rfc3339()));
                assignments.push(format!("updated_at = ?{}", parameters.len()));
            }
            None => {}
        }
        parameters.push(Value::Integer(rowid));

        let sql = format!(
            "UPDATE {} SET {} WHERE rowid = ?{} AND ({})",
            self.table.name,
            assignments.join(", "),
            parameters.len(),
            differences.join(" OR ")
        );
        conn.execute(&sql, params_from_iter(parameters.iter()))
            .map_err(sqlite_error)?;
        Ok(())
    }
}

fn now_rfc3339() -> String {
    chrono::Utc::now().to_rfc3339()
}

/// Makes the rows `owner` has in `table` be `rows`. Returns their ids, as
/// [`Changes::write`] does.
pub(crate) fn store(
    conn: &Connection,
    table: &Table,
    owner: &str,
    rows: &[Row],
) -> Result<Vec<String>, StorageError> {
    let changes = compare(conn, table, Some(owner), rows)?;
    changes.delete_gone(conn)?;
    changes.write(conn)
}

/// Whether the row `owner` of `table` is already stored.
pub(crate) fn exists(conn: &Connection, table: &Table, owner: &str) -> Result<bool, StorageError> {
    let sql = format!(
        "SELECT EXISTS (SELECT 1 FROM {} WHERE {})",
        table.name, table.owned_by
    );
    conn.query_row(&sql, [owner], |row| row.get::<_, i64>(0))
        .map(|found| found != 0)
        .map_err(sqlite_error)
}

/// Runs `write`, which stores rows that belong to the row `id` of `table`, and
/// dates that row when it changed any, unless the row was created just before
/// by the same save (`parent_existed` is false): its date is already now, and
/// dating it again would be a second write of the same row.
pub(crate) fn dating<T>(
    conn: &Connection,
    table: &Table,
    id: &str,
    parent_existed: bool,
    write: impl FnOnce() -> Result<T, StorageError>,
) -> Result<T, StorageError> {
    let before = conn.total_changes();
    let value = write()?;
    if parent_existed && conn.total_changes() != before {
        let sql = format!(
            "UPDATE {} SET updated_at = datetime('now') WHERE id = ?1",
            table.name
        );
        conn.execute(&sql, [id]).map_err(sqlite_error)?;
    }
    Ok(value)
}
