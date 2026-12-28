//! Migration 061: Add `error_toast_auto_dismiss_secs` to `cfg_general_settings`.
//!
//! Persists the auto-dismiss delay for Error toasts, in seconds. The column
//! defaults to `0`, which keeps them until the user dismisses them.

use rusqlite::Transaction;

use crate::migrations::{Migration, MigrationError};

pub(crate) struct MigrationImpl;

impl Migration for MigrationImpl {
    fn name(&self) -> &str {
        "061_general_settings_error_toast_timeout"
    }

    fn run(&self, tx: &Transaction) -> Result<(), MigrationError> {
        let table_exists: bool = tx
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='cfg_general_settings'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map(|n| n > 0)?;

        if !table_exists {
            return Ok(());
        }

        let column_exists: bool = tx
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('cfg_general_settings') WHERE name = 'error_toast_auto_dismiss_secs'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map(|n| n > 0)?;

        if !column_exists {
            tx.execute_batch(
                "ALTER TABLE cfg_general_settings ADD COLUMN error_toast_auto_dismiss_secs INTEGER NOT NULL DEFAULT 0;",
            )?;
        }

        Ok(())
    }
}
