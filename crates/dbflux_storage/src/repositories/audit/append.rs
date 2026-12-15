//! Appending audit events: the chained insert, its lock retry and the panic path.

use std::time::{Duration, Instant};

use rusqlite::{Connection, TransactionBehavior, params};

use super::{AppendAuditEventExtended, AuditEventDto, AuditRepository};
use crate::error::RepositoryError;
use crate::repositories::audit_chain;

impl AuditRepository {
    /// Appends a new audit event with extended fields and returns the created record.
    pub fn append_extended(
        &self,
        event: AppendAuditEventExtended<'_>,
    ) -> Result<AuditEventDto, RepositoryError> {
        refuse_reserved_action(event.action)?;

        let mut connection = self.locked_connection()?;

        let id = retry_while_locked(|| append_chained(&mut connection, &event))?;

        Ok(AuditEventDto {
            id,
            actor_id: event.actor_id.to_string(),
            tool_id: event.tool_id.to_string(),
            decision: event.decision.to_string(),
            reason: event.reason.map(ToOwned::to_owned),
            profile_id: event.profile_id.map(ToOwned::to_owned),
            classification: event.classification.map(ToOwned::to_owned),
            duration_ms: event.duration_ms,
            created_at: chrono::Utc::now().to_rfc3339(),
            created_at_epoch_ms: event.created_at_epoch_ms,
            level: event.level.map(ToOwned::to_owned),
            category: event.category.map(ToOwned::to_owned),
            action: event.action.map(ToOwned::to_owned),
            outcome: event.outcome.map(ToOwned::to_owned),
            actor_type: event.actor_type.map(ToOwned::to_owned),
            source_id: event.source_id.map(ToOwned::to_owned),
            summary: event.summary.map(ToOwned::to_owned),
            connection_id: event.connection_id.map(ToOwned::to_owned),
            database_name: event.database_name.map(ToOwned::to_owned),
            driver_id: event.driver_id.map(ToOwned::to_owned),
            object_type: event.object_type.map(ToOwned::to_owned),
            object_id: event.object_id.map(ToOwned::to_owned),
            details_json: event.details_json.map(ToOwned::to_owned),
            error_code: event.error_code.map(ToOwned::to_owned),
            error_message: event.error_message.map(ToOwned::to_owned),
            session_id: event.session_id.map(ToOwned::to_owned),
            correlation_id: event.correlation_id.map(ToOwned::to_owned),
        })
    }

    /// Records a panic event using a non-blocking lock attempt.
    ///
    /// If the mutex cannot be acquired immediately (i.e., another thread holds it),
    /// this returns `Ok(None)` to indicate the fallback path should be used.
    /// If the lock is poisoned, logs and returns `Ok(None)`.
    ///
    /// # Arguments
    ///
    /// * `event` — The event to record (should be a `system_panic` event).
    /// * `panic_info_str` — A string describing the panic for the fallback log.
    ///
    /// # Returns
    ///
    /// `Ok(Some(_))` with the stored event ID on success.
    /// `Ok(None)` when the lock could not be acquired (caller should log fallback).
    /// `Err(_)` only on actual storage errors.
    pub fn try_record_panic(
        &self,
        event: AppendAuditEventExtended<'_>,
        panic_info_str: &str,
    ) -> Result<Option<i64>, RepositoryError> {
        use std::sync::TryLockError;

        refuse_reserved_action(event.action)?;

        // Arc<Mutex<T>>::try_lock returns Result<MutexGuard<'_, T>, TryLockError<MutexGuard<'_, T>>>
        match self.connection.try_lock() {
            Ok(mut connection) => {
                // Lock acquired — write the event inline
                let id = append_chained(&mut connection, &event)?;
                Ok(Some(id))
            }
            Err(TryLockError::WouldBlock) => {
                // Lock held by another thread — caller should log fallback
                Ok(None)
            }
            Err(TryLockError::Poisoned(_)) => {
                // Process is in bad state — log and continue
                eprintln!(
                    "[dbflux_audit] panic event (lock poisoned): {}",
                    panic_info_str
                );
                Ok(None)
            }
        }
    }
}

/// Refuses the actions only a purge or clear may write.
///
/// `system_audit_purge` and `system_audit_clear` events back the chain
/// anchor; one recorded through the public append path would make
/// verification report a break.
pub fn refuse_reserved_action(action: Option<&str>) -> Result<(), RepositoryError> {
    use dbflux_core::observability::actions::{SYSTEM_AUDIT_CLEAR, SYSTEM_AUDIT_PURGE};

    match action {
        Some(name)
            if name == SYSTEM_AUDIT_PURGE.as_str() || name == SYSTEM_AUDIT_CLEAR.as_str() =>
        {
            Err(RepositoryError::Validation(format!(
                "action `{name}` is reserved: only a purge or clear of the audit log may record it"
            )))
        }
        _ => Ok(()),
    }
}

/// Inserts the event and chains it after the head in one immediate
/// transaction, so concurrent writers serialize instead of forking the chain.
fn append_chained(
    connection: &mut Connection,
    event: &AppendAuditEventExtended<'_>,
) -> Result<i64, RepositoryError> {
    audit_chain::finish_backfill(connection)?;

    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;

    let id = insert_event(&transaction, event)?;

    audit_chain::seal_row(&transaction, id)?;
    transaction.commit()?;

    Ok(id)
}

/// How long an audit write keeps retrying a locked database. A connection's
/// own busy timeout gives up after five seconds, which a burst of writers or a
/// long write in another process can outlast; an audit row that is dropped
/// then is lost for good, so the write retries until this deadline.
const WRITE_LOCK_DEADLINE: Duration = Duration::from_secs(60);

const WRITE_LOCK_RETRY_PAUSE: Duration = Duration::from_millis(25);

/// Runs `attempt` again while the database is locked by another connection.
/// An attempt that fails leaves no transaction behind, so it is safe to rerun.
pub(crate) fn retry_while_locked<T>(
    mut attempt: impl FnMut() -> Result<T, RepositoryError>,
) -> Result<T, RepositoryError> {
    let started = Instant::now();

    loop {
        match attempt() {
            Err(error) if error.is_lock_contention() && started.elapsed() < WRITE_LOCK_DEADLINE => {
                std::thread::sleep(WRITE_LOCK_RETRY_PAUSE);
            }
            outcome => return outcome,
        }
    }
}

/// Inserts the event without chain columns and returns its id. Callers seal
/// the row in the same transaction.
pub(crate) fn insert_event(
    connection: &Connection,
    event: &AppendAuditEventExtended<'_>,
) -> Result<i64, RepositoryError> {
    connection.execute(
        r#"
        INSERT INTO aud_audit_events (
            actor_id, tool_id, decision, reason,
            profile_id, classification, duration_ms, created_at_epoch_ms,
            level, category, action, outcome, actor_type, source_id, summary,
            connection_id, database_name, driver_id, object_type, object_id,
            details_json, error_code, error_message, session_id, correlation_id
        ) VALUES (
            ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8,
            ?9, ?10, ?11, ?12, ?13, ?14, ?15,
            ?16, ?17, ?18, ?19, ?20,
            ?21, ?22, ?23, ?24, ?25
        )
        "#,
        params![
            event.actor_id,
            event.tool_id,
            event.decision,
            event.reason,
            event.profile_id,
            event.classification,
            event.duration_ms,
            event.created_at_epoch_ms,
            event.level,
            event.category,
            event.action,
            event.outcome,
            event.actor_type,
            event.source_id,
            event.summary,
            event.connection_id,
            event.database_name,
            event.driver_id,
            event.object_type,
            event.object_id,
            event.details_json,
            event.error_code,
            event.error_message,
            event.session_id,
            event.correlation_id,
        ],
    )?;

    Ok(connection.last_insert_rowid())
}
