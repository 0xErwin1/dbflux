//! Migration 057: hash chain over the audit log.
//!
//! Adds `chain_seq`, `prev_hash` and `row_hash` to `aud_audit_events`, a
//! partial unique index over `chain_seq`, and the `aud_audit_chain_anchor`
//! table that records where the verifiable chain starts after a purge.
//!
//! Rows that exist when the migration runs are chained in `id` order from the
//! genesis anchor. Their hashes prove they have not changed since the
//! migration; they cannot prove what happened before it.

use rusqlite::Transaction;

use crate::migrations::{Migration, MigrationError, aud_schema};
use crate::repositories::audit_chain;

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

        aud_schema::ensure_chain_schema(tx).map_err(|error| MigrationError::Failed {
            name: self.name().to_string(),
            details: error.to_string(),
        })?;

        audit_chain::backfill_unchained(tx).map_err(|error| MigrationError::Failed {
            name: self.name().to_string(),
            details: error.to_string(),
        })?;

        Ok(())
    }
}
