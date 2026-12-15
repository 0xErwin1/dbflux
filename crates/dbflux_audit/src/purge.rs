//! Purge logic for old audit events.
//!
//! This module provides functions for purging audit events based on retention policy.
//! Purge operations are performed in batches to avoid long write transactions.

use std::time::Duration;

use crate::AuditError;
use crate::store::sqlite::SqliteAuditStore;

/// Statistics from a purge operation.
#[derive(Debug, Clone)]
pub struct PurgeStats {
    /// Total number of events deleted.
    pub deleted_count: i64,
    /// Events older than the cutoff that are still stored because a newer
    /// row comes before them in the hash chain; `None` when counting them
    /// failed after the purge had committed (the failure is logged).
    pub held_back: Option<i64>,
    /// Number of batch iterations performed.
    pub batches: usize,
    /// Duration of the purge operation.
    pub duration_ms: u64,
}

/// Calculates the cutoff timestamp for retention policy.
///
/// ## Arguments
///
/// * `retention_days` - Number of days to retain events
///
/// ## Returns
///
/// The Unix timestamp in milliseconds representing the cutoff time.
pub fn calculate_cutoff_ms(retention_days: u32) -> i64 {
    calculate_cutoff_ms_at(std::time::SystemTime::now(), retention_days)
}

fn calculate_cutoff_ms_at(now: std::time::SystemTime, retention_days: u32) -> i64 {
    let now = now
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let retention_duration = Duration::from_secs(60 * 60 * 24 * retention_days as u64);
    let cutoff = now.saturating_sub(retention_duration);
    cutoff.as_millis() as i64
}

/// Purges old audit events from the store.
///
/// Only the oldest prefix of the hash chain is deleted, and every batch that
/// deletes rows appends a `system_audit_purge` event naming the new chain
/// anchor. `PurgeStats::held_back` counts the expired rows that stay because
/// a newer row comes before them.
///
/// ## Arguments
///
/// * `store` - The SQLite audit store
/// * `retention_days` - Number of days to retain events
/// * `batch_size` - Number of events to delete per batch
///
/// ## Returns
///
/// Statistics about the purge operation.
pub fn purge_old_events(
    store: &SqliteAuditStore,
    retention_days: u32,
    batch_size: usize,
) -> Result<PurgeStats, AuditError> {
    purge_with(store, retention_days, batch_size)
}

/// The two store operations a purge needs.
trait PurgeStore {
    fn delete_older_than(&self, cutoff_ms: i64, limit: usize) -> Result<i64, AuditError>;
    fn count_older_than(&self, cutoff_ms: i64) -> Result<i64, AuditError>;
}

impl PurgeStore for SqliteAuditStore {
    fn delete_older_than(&self, cutoff_ms: i64, limit: usize) -> Result<i64, AuditError> {
        SqliteAuditStore::delete_older_than(self, cutoff_ms, limit)
    }

    fn count_older_than(&self, cutoff_ms: i64) -> Result<i64, AuditError> {
        SqliteAuditStore::count_older_than(self, cutoff_ms)
    }
}

fn purge_with(
    store: &impl PurgeStore,
    retention_days: u32,
    batch_size: usize,
) -> Result<PurgeStats, AuditError> {
    let start = std::time::Instant::now();
    let cutoff_ms = calculate_cutoff_ms(retention_days);
    let batch_size = batch_size.max(1);

    let mut total_deleted = 0i64;
    let mut batches = 0usize;
    let mut more_to_delete = true;

    while more_to_delete {
        let deleted = store.delete_older_than(cutoff_ms, batch_size)?;
        total_deleted += deleted;
        batches += 1;

        // Continue if we deleted a full batch (there might be more)
        more_to_delete = deleted >= batch_size as i64;
    }

    // The purge deletes a prefix of the hash chain only, so an expired row
    // that follows a row that is still retained stays until that row expires.
    let held_back = match store.count_older_than(cutoff_ms) {
        Ok(count) => Some(count),
        Err(error) => {
            eprintln!(
                "[dbflux_audit] purge deleted {total_deleted} events but counting the held back ones failed: {error}"
            );
            None
        }
    };

    let duration_ms = start.elapsed().as_millis() as u64;

    Ok(PurgeStats {
        deleted_count: total_deleted,
        held_back,
        batches,
        duration_ms,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    struct DeletesThenCountFails {
        deleted: std::cell::Cell<bool>,
    }

    impl PurgeStore for DeletesThenCountFails {
        fn delete_older_than(&self, _cutoff_ms: i64, _limit: usize) -> Result<i64, AuditError> {
            Ok(if self.deleted.replace(true) { 0 } else { 3 })
        }

        fn count_older_than(&self, _cutoff_ms: i64) -> Result<i64, AuditError> {
            Err(AuditError::Sqlite("statistics read failed".to_string()))
        }
    }

    #[test]
    fn a_failed_statistics_read_keeps_the_committed_deletion_count() {
        let store = DeletesThenCountFails {
            deleted: std::cell::Cell::new(false),
        };

        let stats = purge_with(&store, 30, 3).expect("the purge itself succeeded");

        assert_eq!(stats.deleted_count, 3);
        assert_eq!(stats.held_back, None);
    }

    #[test]
    fn test_calculate_cutoff_ms() {
        let now = std::time::UNIX_EPOCH + Duration::from_secs(1700000000);
        let cutoff = calculate_cutoff_ms_at(now, 30);
        let expected = (now - Duration::from_secs(60 * 60 * 24 * 30))
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap();
        assert_eq!(cutoff, expected.as_millis() as i64);
    }

    #[test]
    fn test_calculate_cutoff_ms_one_day() {
        let now = std::time::UNIX_EPOCH + Duration::from_secs(1700000000);
        let cutoff = calculate_cutoff_ms_at(now, 1);
        let expected = (now - Duration::from_secs(60 * 60 * 24))
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap();
        assert_eq!(cutoff, expected.as_millis() as i64);
    }
}
