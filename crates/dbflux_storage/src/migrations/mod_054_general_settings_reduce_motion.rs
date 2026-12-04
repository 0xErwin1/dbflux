//! Migration 054: Add `reduce_motion` to `cfg_general_settings`.
//!
//! Whether the interface shows changes instantly instead of animating them.
//! The column is `NOT NULL DEFAULT 0`, so existing installations keep their
//! animations without a backfill.

use rusqlite::Transaction;

use crate::migrations::{Migration, MigrationError};

pub(crate) struct MigrationImpl;

impl Migration for MigrationImpl {
    fn name(&self) -> &str {
        "054_general_settings_reduce_motion"
    }

    fn run(&self, tx: &Transaction) -> Result<(), MigrationError> {
        let table_exists: bool = tx
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='cfg_general_settings'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map(|count| count > 0)
            .map_err(sqlite_err)?;

        if !table_exists {
            return Ok(());
        }

        let column_exists: bool = tx
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('cfg_general_settings') WHERE name = 'reduce_motion'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map(|count| count > 0)
            .map_err(sqlite_err)?;

        if !column_exists {
            tx.execute_batch(
                "ALTER TABLE cfg_general_settings ADD COLUMN reduce_motion INTEGER NOT NULL DEFAULT 0;",
            )
            .map_err(sqlite_err)?;
        }

        Ok(())
    }
}

fn sqlite_err(source: rusqlite::Error) -> MigrationError {
    MigrationError::Sqlite {
        path: std::path::PathBuf::from("<unknown>"),
        source,
    }
}

#[cfg(test)]
mod tests {
    use super::MigrationImpl;
    use crate::migrations::Migration;

    #[test]
    fn existing_row_keeps_motion_on_and_rerun_is_idempotent() {
        let mut connection = rusqlite::Connection::open_in_memory().expect("scratch database");
        connection
            .execute_batch(
                "CREATE TABLE cfg_general_settings (id INTEGER PRIMARY KEY);
                 INSERT INTO cfg_general_settings (id) VALUES (1);",
            )
            .expect("legacy table");

        for _ in 0..2 {
            let tx = connection.transaction().expect("transaction");
            MigrationImpl.run(&tx).expect("migration");
            tx.commit().expect("commit");
        }

        let value: i64 = connection
            .query_row(
                "SELECT reduce_motion FROM cfg_general_settings WHERE id = 1",
                [],
                |row| row.get(0),
            )
            .expect("column exists");
        assert_eq!(value, 0);
    }
}
