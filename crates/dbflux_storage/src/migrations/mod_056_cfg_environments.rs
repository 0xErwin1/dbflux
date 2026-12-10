//! Migration 056: environment safety rules.
//!
//! Creates `cfg_environments`, one row per environment a profile can be
//! assigned to. The built-in development, staging and production rows are
//! seeded with no rule, so nothing changes until the user opts in. Custom
//! environments are added by the user with a display name.
//!
//! Adds two nullable columns to `cfg_connection_profiles`:
//! `custom_environment_id` (a custom environment the profile is assigned to,
//! taking precedence over `environment`) and `environment_rule_override` (a
//! profile rule that can only tighten the environment's rule).

use rusqlite::Transaction;

use crate::migrations::{Migration, MigrationError};

pub(crate) struct MigrationImpl;

impl Migration for MigrationImpl {
    fn name(&self) -> &str {
        "056_cfg_environments"
    }

    fn run(&self, tx: &Transaction) -> Result<(), MigrationError> {
        tx.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS cfg_environments (
                id         TEXT PRIMARY KEY,
                name       TEXT,
                tone       TEXT NOT NULL,
                rule       TEXT NOT NULL DEFAULT 'none',
                built_in   INTEGER NOT NULL DEFAULT 0,
                position   INTEGER NOT NULL,
                created_at TEXT NOT NULL DEFAULT (datetime('now'))
            );

            INSERT OR IGNORE INTO cfg_environments (id, name, tone, rule, built_in, position)
            VALUES
                ('development', NULL, 'info',    'none', 1, 0),
                ('staging',     NULL, 'warning', 'none', 1, 1),
                ('production',  NULL, 'danger',  'none', 1, 2);
            ",
        )
        .map_err(sqlite_err)?;

        if !table_exists(tx, "cfg_connection_profiles")? {
            return Ok(());
        }

        for column in ["custom_environment_id", "environment_rule_override"] {
            if !column_exists(tx, "cfg_connection_profiles", column)? {
                tx.execute_batch(&format!(
                    "ALTER TABLE cfg_connection_profiles ADD COLUMN {column} TEXT;"
                ))
                .map_err(sqlite_err)?;
            }
        }

        Ok(())
    }
}

fn table_exists(tx: &Transaction, table: &str) -> Result<bool, MigrationError> {
    tx.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
        [table],
        |row| row.get::<_, i64>(0),
    )
    .map(|count| count > 0)
    .map_err(sqlite_err)
}

fn column_exists(tx: &Transaction, table: &str, column: &str) -> Result<bool, MigrationError> {
    tx.query_row(
        "SELECT COUNT(*) FROM pragma_table_info(?1) WHERE name = ?2",
        [table, column],
        |row| row.get::<_, i64>(0),
    )
    .map(|count| count > 0)
    .map_err(sqlite_err)
}

fn sqlite_err(source: rusqlite::Error) -> MigrationError {
    MigrationError::Sqlite {
        path: std::path::PathBuf::from("<056_cfg_environments>"),
        source,
    }
}
