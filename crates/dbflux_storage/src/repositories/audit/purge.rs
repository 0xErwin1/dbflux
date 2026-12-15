//! Removing audit events: purge and clear.

use rusqlite::TransactionBehavior;

use super::{AuditRepository, retry_while_locked};
use crate::error::RepositoryError;
use crate::repositories::audit_chain;

impl AuditRepository {
    /// Clears all audit events.
    ///
    /// The chain anchor moves to the head, so appends continue the chain.
    pub fn clear(&self) -> Result<(), RepositoryError> {
        let mut connection = self.locked_connection()?;

        retry_while_locked(|| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            audit_chain::clear_chain(&transaction)?;
            transaction.commit()?;
            Ok(())
        })
    }

    /// Deletes the oldest audit events older than the given cutoff timestamp.
    ///
    /// Only a prefix of the hash chain is deleted (the scan stops at the first
    /// row that is not old enough) and the chain anchor moves to the last
    /// deleted row, so [`AuditRepository::verify_chain`] keeps passing.
    ///
    /// ## Arguments
    ///
    /// * `cutoff_ms` - Unix timestamp in milliseconds
    /// * `limit` - Maximum number of events to delete
    ///
    /// ## Returns
    ///
    /// The number of events deleted.
    pub fn delete_older_than(&self, cutoff_ms: i64, limit: usize) -> Result<i64, RepositoryError> {
        let mut connection = self.locked_connection()?;

        retry_while_locked(|| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let deleted = audit_chain::purge_prefix(&transaction, cutoff_ms, limit)?;
            transaction.commit()?;

            Ok(deleted)
        })
    }

    /// Counts the events whose timestamp is before `cutoff_ms`.
    pub fn count_older_than(&self, cutoff_ms: i64) -> Result<i64, RepositoryError> {
        let connection = self.locked_connection()?;

        Ok(connection.query_row(
            "SELECT COUNT(*) FROM aud_audit_events WHERE created_at_epoch_ms < ?1",
            [cutoff_ms],
            |row| row.get(0),
        )?)
    }
}
