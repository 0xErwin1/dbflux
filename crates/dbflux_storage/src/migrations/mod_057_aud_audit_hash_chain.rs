//! Migration 057: hash chain over the audit log.
//!
//! The migration only adds the schema and records which rows predate the
//! chain. It does not hash them: chaining a large log takes tens of seconds
//! per million rows, and one transaction for all of it would keep every other
//! writer of the database waiting. The registry runs
//! `audit_chain::finish_backfill` after the migration committed, in batches
//! with their own transactions, and every audit writer finishes it first when
//! it is still pending.
//!
//! The hashes of the rows that existed here prove they have not changed since
//! the backfill; they cannot prove what happened before it.

use rusqlite::Transaction;

use crate::migrations::{Migration, MigrationError, aud_schema};

pub(crate) struct MigrationImpl;

impl Migration for MigrationImpl {
    fn name(&self) -> &str {
        "057_aud_audit_hash_chain"
    }

    fn run(&self, tx: &Transaction) -> Result<(), MigrationError> {
        let failed = |error: rusqlite::Error| MigrationError::Failed {
            name: self.name().to_string(),
            details: error.to_string(),
        };

        let table_exists: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master
                 WHERE type = 'table' AND name = 'aud_audit_events')",
                [],
                |row| row.get(0),
            )
            .map_err(failed)?;

        // A database without the audit table gets the chain columns from
        // `create_aud_audit_events` when the table is created.
        if !table_exists {
            return Ok(());
        }

        aud_schema::ensure_chain_schema(tx).map_err(failed)?;

        Ok(())
    }
}
