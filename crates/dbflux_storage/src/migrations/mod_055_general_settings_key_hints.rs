//! Migration 055: Add the key-hints settings to `cfg_general_settings`.
//!
//! Five columns configure the which-key style key hints: whether they show,
//! their style, delay, entry order and scope. Every column defaults to the
//! feature's default state, so existing installations get the hints enabled
//! without a backfill.

use rusqlite::Transaction;

use crate::migrations::{Migration, MigrationError};

pub(crate) struct MigrationImpl;

impl Migration for MigrationImpl {
    fn name(&self) -> &str {
        "055_general_settings_key_hints"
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

        for (column, ddl) in [
            (
                "key_hints_enabled",
                "ALTER TABLE cfg_general_settings ADD COLUMN key_hints_enabled INTEGER NOT NULL DEFAULT 1;",
            ),
            (
                "key_hints_style",
                "ALTER TABLE cfg_general_settings ADD COLUMN key_hints_style TEXT NOT NULL DEFAULT 'island';",
            ),
            (
                "key_hints_delay_ms",
                "ALTER TABLE cfg_general_settings ADD COLUMN key_hints_delay_ms INTEGER NOT NULL DEFAULT 200;",
            ),
            (
                "key_hints_order",
                "ALTER TABLE cfg_general_settings ADD COLUMN key_hints_order TEXT NOT NULL DEFAULT 'keymap';",
            ),
            (
                "key_hints_scope",
                "ALTER TABLE cfg_general_settings ADD COLUMN key_hints_scope TEXT NOT NULL DEFAULT 'leader_only';",
            ),
        ] {
            let column_exists: bool = tx
                .query_row(
                    "SELECT COUNT(*) FROM pragma_table_info('cfg_general_settings') WHERE name = ?1",
                    [column],
                    |row| row.get::<_, i64>(0),
                )
                .map(|count| count > 0)
                .map_err(sqlite_err)?;

            if !column_exists {
                tx.execute_batch(ddl).map_err(sqlite_err)?;
            }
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
    fn existing_row_gets_the_five_key_hints_defaults_and_rerun_is_idempotent() {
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

        let (enabled, style, delay, order, scope): (i64, String, i64, String, String) = connection
            .query_row(
                "SELECT key_hints_enabled, key_hints_style, key_hints_delay_ms, \
                 key_hints_order, key_hints_scope FROM cfg_general_settings WHERE id = 1",
                [],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .expect("columns exist");
        assert_eq!(enabled, 1);
        assert_eq!(style, "island");
        assert_eq!(delay, 200);
        assert_eq!(order, "keymap");
        assert_eq!(scope, "leader_only");
    }
}
