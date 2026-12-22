//! Migration 060: the CA file of an HTTPS proxy.

use rusqlite::Transaction;

use crate::migrations::{Migration, MigrationError};

pub(crate) struct MigrationImpl;

impl Migration for MigrationImpl {
    fn name(&self) -> &str {
        "060_cfg_proxy_ca_certificate"
    }

    fn run(&self, tx: &Transaction) -> Result<(), MigrationError> {
        if !table_exists(tx, "cfg_proxy_profiles")?
            || column_exists(tx, "cfg_proxy_profiles", "ca_certificate_path")?
        {
            return Ok(());
        }

        tx.execute_batch("ALTER TABLE cfg_proxy_profiles ADD COLUMN ca_certificate_path TEXT;")
            .map_err(sqlite_err)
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
        path: std::path::PathBuf::from("<060_cfg_proxy_ca_certificate>"),
        source,
    }
}
