//! Migration 054: Add `mssql_auth_method` and `mssql_server_spn` columns to
//! `cfg_connection_driver_configs`.
//!
//! SQL Server profiles now support Windows Kerberos integrated authentication
//! with an optional explicit Kerberos SPN override. Nullable TEXT columns keep
//! existing profiles on the default SQL Server username/password mode.

use rusqlite::Transaction;

use crate::migrations::{Migration, MigrationError};

pub(crate) struct MigrationImpl;

impl Migration for MigrationImpl {
    fn name(&self) -> &str {
        "054_mssql_auth_method"
    }

    fn run(&self, tx: &Transaction) -> Result<(), MigrationError> {
        let table_exists: bool = tx
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='cfg_connection_driver_configs'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map(|n| n > 0)
            .map_err(sqlite_err)?;

        if !table_exists {
            return Ok(());
        }

        for column in ["mssql_auth_method", "mssql_server_spn"] {
            let column_exists: bool = tx
                .query_row(
                    &format!(
                        "SELECT COUNT(*) FROM pragma_table_info('cfg_connection_driver_configs') WHERE name = '{column}'"
                    ),
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .map(|n| n > 0)
                .map_err(sqlite_err)?;

            if !column_exists {
                tx.execute_batch(&format!(
                    "ALTER TABLE cfg_connection_driver_configs ADD COLUMN {column} TEXT;"
                ))
                .map_err(sqlite_err)?;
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
