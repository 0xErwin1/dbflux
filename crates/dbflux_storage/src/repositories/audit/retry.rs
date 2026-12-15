//! How long an audit write waits for a database another connection holds.

use std::time::{Duration, Instant};

use rusqlite::Connection;

use crate::error::RepositoryError;

/// The busy timeout every audit connection is opened with: one attempt waits
/// this long for the database lock before it reports `SQLITE_BUSY`.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

const RETRY_PAUSE: Duration = Duration::from_millis(25);

/// How long a repository keeps retrying a locked database when its caller did
/// not choose. It is no longer than the shortest bound a caller puts on one
/// write (the daemon gives a row six seconds, and reports the action undone
/// when the row is not written by then), so a write that outlives its caller
/// cannot commit after the caller gave up on it.
pub(crate) const DEFAULT_WRITE_DEADLINE: Duration = Duration::from_secs(6);

/// The deadline of a write that no caller bounds: the migration's backfill, one
/// batch at a time.
pub(crate) const UNBOUNDED_WRITE_WAIT: Duration = Duration::from_secs(60);

/// The error a write returns when its deadline has passed. It reads as lock
/// contention, which it is: the database never became free in time.
pub(crate) fn deadline_elapsed(waiting_for: &str) -> RepositoryError {
    RepositoryError::Sqlite {
        source: rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
            Some(format!(
                "gave up waiting for the database lock ({waiting_for}): the write deadline passed"
            )),
        ),
    }
}

/// Runs `attempt` again while the database is locked by another connection,
/// until `deadline`. An attempt that fails leaves no transaction behind, so it
/// is safe to rerun.
///
/// No attempt starts once `deadline` has passed, and the connection's busy
/// timeout is cut to the time left, so the write is committed before the
/// deadline or not at all: the caller that gave up on it at the deadline never
/// sees a row appear later. The busy timeout the connection had is restored
/// afterwards.
///
/// Logs once when the first attempt finds the database locked, naming
/// `waiting_for`, and once when it gives up.
pub(crate) fn retry_while_locked<T>(
    connection: &Connection,
    deadline: Instant,
    waiting_for: &str,
    mut attempt: impl FnMut() -> Result<T, RepositoryError>,
) -> Result<T, RepositoryError> {
    let original: Duration = connection
        .query_row("PRAGMA busy_timeout", [], |row| row.get::<_, i64>(0))
        .ok()
        .and_then(|milliseconds| u64::try_from(milliseconds).ok())
        .map_or(BUSY_TIMEOUT, Duration::from_millis);
    let started = Instant::now();
    let mut waiting = false;

    let outcome = loop {
        let remaining = deadline.saturating_duration_since(Instant::now());

        if remaining.is_zero() {
            break Err(deadline_elapsed(waiting_for));
        }

        if let Err(error) = connection.busy_timeout(remaining.min(original)) {
            break Err(error.into());
        }

        match attempt() {
            Err(error) if error.is_lock_contention() => {
                if !waiting {
                    waiting = true;
                    log::warn!(
                        "audit write waiting for the database lock: {waiting_for} \
                         (retrying for up to {}ms)",
                        remaining.as_millis()
                    );
                }

                std::thread::sleep(RETRY_PAUSE.min(remaining));
            }
            outcome => break outcome,
        }
    };

    if let Err(error) = connection.busy_timeout(original) {
        log::warn!("could not restore the audit connection's busy timeout: {error}");
    }

    if outcome
        .as_ref()
        .is_err_and(RepositoryError::is_lock_contention)
    {
        log::warn!(
            "audit write gave up waiting for the database lock after {}ms: {waiting_for}",
            started.elapsed().as_millis()
        );
    }

    outcome
}
