//! Hash chain over `aud_audit_events`.
//!
//! Every row carries `chain_seq`, `prev_hash` and `row_hash`:
//!
//! ```text
//! row_hash = SHA-256( encoding(prev_hash, chain_seq, every stored column) )
//! ```
//!
//! The encoding is fixed and length-prefixed (see [`encode_row`]), so no JSON
//! key order or text normalization is involved: the hash covers the values
//! exactly as SQLite stores them, with their storage class.
//!
//! The chain starts at an anchor. A fresh log starts at the genesis anchor
//! (`seq 0`, [`GENESIS_HASH`]); retention purge and `clear` delete a prefix of
//! the chain and move the anchor to the last deleted row, so verification
//! starts at the purge boundary instead of at a missing row.
//!
//! Appends run inside one `BEGIN IMMEDIATE` transaction that reads the head
//! and inserts, so two writers (threads or processes) cannot fork the chain.
//! A partial unique index on `chain_seq` is the last line of defence.

mod verify;

#[cfg(test)]
mod tests;

use rusqlite::types::ValueRef;
use rusqlite::{Connection, OptionalExtension, Row};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use dbflux_core::observability::AuditAction;
use dbflux_core::observability::actions;

use crate::error::RepositoryError;
use crate::repositories::audit::{
    AppendAuditEventExtended, UNBOUNDED_WRITE_WAIT, insert_event, retry_while_locked,
};

pub(crate) use verify::verify_chain_rows;
pub use verify::{ChainBreak, ChainBreakKind, ChainVerification, ChainVerifyError};

/// Hash of the genesis anchor: 32 zero bytes, hex encoded.
pub const GENESIS_HASH: &str = "0000000000000000000000000000000000000000000000000000000000000000";

/// Domain tag at the start of every encoded row. A change of the encoding or
/// of [`HASHED_COLUMNS`] needs a new tag.
const ENCODING_TAG: &[u8] = b"dbflux.audit.chain.v2";

/// Every stored column of `aud_audit_events` except the three chain columns
/// and `profile_id`, in the order they are hashed.
///
/// `profile_id` is a foreign key with `ON DELETE SET NULL`: deleting a
/// connection profile rewrites it without touching the hash, so covering it
/// would report a legitimate deletion as an edit. `connection_id` and
/// `object_id` carry the identity the log needs and are covered.
pub(crate) const HASHED_COLUMNS: [&str; 26] = [
    "id",
    "actor_id",
    "tool_id",
    "decision",
    "reason",
    "classification",
    "duration_ms",
    "created_at",
    "created_at_epoch_ms",
    "level",
    "category",
    "action",
    "outcome",
    "actor_type",
    "source_id",
    "summary",
    "connection_id",
    "database_name",
    "driver_id",
    "object_type",
    "object_id",
    "details_json",
    "error_code",
    "error_message",
    "session_id",
    "correlation_id",
];

/// A position in the chain: a sequence number and the hash of the row there
/// (or of the anchor).
///
/// Export the head hash after a purge or on a schedule and keep it outside
/// the database: it is the only thing that detects a truncated tail.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainHead {
    pub seq: i64,
    pub hash: String,
}

impl ChainHead {
    pub fn genesis() -> Self {
        Self {
            seq: 0,
            hash: GENESIS_HASH.to_string(),
        }
    }
}

pub(crate) fn hashed_select_list() -> String {
    HASHED_COLUMNS.join(", ")
}

fn push_length_prefixed(output: &mut Vec<u8>, bytes: &[u8]) {
    output.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
    output.extend_from_slice(bytes);
}

/// Canonical encoding of one row, the exact input of the hash.
///
/// ```text
/// u64 BE len | "dbflux.audit.chain.v2"
/// 32 bytes   | prev_hash
/// i64 BE     | chain_seq
/// u32 BE     | number of columns
/// per column, in HASHED_COLUMNS order:
///   0x00                            NULL
///   0x01 | i64 BE                   INTEGER
///   0x02 | f64 bits BE              REAL
///   0x03 | u64 BE len | bytes       TEXT (UTF-8)
///   0x04 | u64 BE len | bytes       BLOB
/// ```
///
/// `row` must expose the [`HASHED_COLUMNS`] as its first columns.
pub(crate) fn encode_row(
    prev_hash: &[u8],
    chain_seq: i64,
    row: &Row<'_>,
) -> rusqlite::Result<Vec<u8>> {
    let mut encoded = Vec::with_capacity(512);

    push_length_prefixed(&mut encoded, ENCODING_TAG);
    encoded.extend_from_slice(prev_hash);
    encoded.extend_from_slice(&chain_seq.to_be_bytes());
    encoded.extend_from_slice(&(HASHED_COLUMNS.len() as u32).to_be_bytes());

    for index in 0..HASHED_COLUMNS.len() {
        match row.get_ref(index)? {
            ValueRef::Null => encoded.push(0x00),
            ValueRef::Integer(value) => {
                encoded.push(0x01);
                encoded.extend_from_slice(&value.to_be_bytes());
            }
            ValueRef::Real(value) => {
                encoded.push(0x02);
                encoded.extend_from_slice(&value.to_bits().to_be_bytes());
            }
            ValueRef::Text(bytes) => {
                encoded.push(0x03);
                push_length_prefixed(&mut encoded, bytes);
            }
            ValueRef::Blob(bytes) => {
                encoded.push(0x04);
                push_length_prefixed(&mut encoded, bytes);
            }
        }
    }

    Ok(encoded)
}

pub(crate) fn decode_hash(hash_hex: &str) -> Result<Vec<u8>, RepositoryError> {
    let bytes = hex::decode(hash_hex).map_err(|error| {
        RepositoryError::Validation(format!("malformed chain hash {hash_hex:?}: {error}"))
    })?;

    if bytes.len() != 32 {
        return Err(RepositoryError::Validation(format!(
            "malformed chain hash {hash_hex:?}: {} bytes, expected 32",
            bytes.len()
        )));
    }

    Ok(bytes)
}

fn digest_row(prev_hash: &[u8], chain_seq: i64, row: &Row<'_>) -> rusqlite::Result<Vec<u8>> {
    let encoded = encode_row(prev_hash, chain_seq, row)?;

    Ok(Sha256::digest(&encoded).to_vec())
}

pub(crate) fn hash_row(
    prev_hash_hex: &str,
    chain_seq: i64,
    row: &Row<'_>,
) -> Result<String, RepositoryError> {
    let previous_hash = decode_hash(prev_hash_hex)?;

    Ok(hex::encode(digest_row(&previous_hash, chain_seq, row)?))
}

pub(crate) fn read_anchor(connection: &Connection) -> Result<ChainHead, RepositoryError> {
    let anchor = connection
        .query_row(
            "SELECT anchor_seq, anchor_hash FROM aud_audit_chain_anchor WHERE id = 1",
            [],
            |row| {
                Ok(ChainHead {
                    seq: row.get(0)?,
                    hash: row.get(1)?,
                })
            },
        )
        .optional()?;

    Ok(anchor.unwrap_or_else(ChainHead::genesis))
}

fn write_anchor(connection: &Connection, anchor: &ChainHead) -> Result<(), RepositoryError> {
    connection.execute(
        "INSERT INTO aud_audit_chain_anchor (id, anchor_seq, anchor_hash, updated_at_epoch_ms)
         VALUES (1, ?1, ?2, CAST(strftime('%s', 'now') AS INTEGER) * 1000)
         ON CONFLICT(id) DO UPDATE SET
             anchor_seq = excluded.anchor_seq,
             anchor_hash = excluded.anchor_hash,
             updated_at_epoch_ms = excluded.updated_at_epoch_ms",
        rusqlite::params![anchor.seq, anchor.hash],
    )?;

    Ok(())
}

fn has_rows(connection: &Connection, condition: &str) -> Result<bool, RepositoryError> {
    Ok(connection.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM aud_audit_events WHERE {condition})"),
        [],
        |row| row.get(0),
    )?)
}

/// The current head: the last chained row, or the anchor when none is left.
///
/// One statement, so the chained row and the fallback anchor come from the
/// same snapshot: a purge or backfill committed by another connection between
/// two reads could otherwise pair a stale anchor with the current rows.
pub(crate) fn read_head(connection: &Connection) -> Result<ChainHead, RepositoryError> {
    let (sequence, hash): (Option<i64>, Option<String>) = connection.query_row(
        "SELECT COALESCE(last.chain_seq, anchor.anchor_seq),
                COALESCE(last.row_hash, anchor.anchor_hash)
         FROM (SELECT 1)
         LEFT JOIN (
             SELECT chain_seq, row_hash FROM aud_audit_events
             WHERE chain_seq IS NOT NULL ORDER BY chain_seq DESC LIMIT 1
         ) AS last
         LEFT JOIN aud_audit_chain_anchor AS anchor ON anchor.id = 1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;

    match (sequence, hash) {
        (Some(seq), Some(hash)) => Ok(ChainHead { seq, hash }),
        _ => Ok(ChainHead::genesis()),
    }
}

/// The sequence number after `sequence`, or a validation error when the
/// stored sequence leaves no room for one. A damaged log can hold a sequence
/// at the limit; the chain must stop there instead of wrapping.
fn next_sequence(sequence: i64) -> Result<i64, RepositoryError> {
    sequence.checked_add(1).ok_or_else(|| {
        RepositoryError::Validation(format!(
            "the audit chain cannot advance past seq {sequence}: the sequence number is at its \
             limit; run verify_chain and see Downgrades in docs/AUDIT.md"
        ))
    })
}

/// Chains the row `id` after the current head. Call inside the transaction
/// that inserted the row.
pub(crate) fn seal_row(connection: &Connection, id: i64) -> Result<(), RepositoryError> {
    let head = read_head(connection)?;
    let sequence = next_sequence(head.seq)?;

    let select = format!(
        "SELECT {} FROM aud_audit_events WHERE id = ?1",
        hashed_select_list()
    );
    let row_hash =
        connection.query_row(&select, [id], |row| Ok(hash_row(&head.hash, sequence, row)))??;

    connection.execute(
        "UPDATE aud_audit_events SET chain_seq = ?1, prev_hash = ?2, row_hash = ?3 WHERE id = ?4",
        rusqlite::params![sequence, head.hash, row_hash, id],
    )?;

    Ok(())
}

/// Rows chained per batch of [`finish_backfill`]. A batch is one write
/// transaction, so it bounds how long a writer in another process waits.
const BACKFILL_BATCH: usize = 5_000;

/// Pause between two batches. SQLite's busy handler polls a locked database
/// at most every 100 ms and has no queue, so a shorter pause lets the next
/// batch take the lock again before a waiting writer polls (measured: waits of
/// two to three seconds at 10 ms, with a 150 ms batch).
const BACKFILL_PAUSE: std::time::Duration = std::time::Duration::from_millis(100);

/// Whether rows that predate the chain still wait to be chained.
///
/// The `aud_audit_chain_backfill` row exists from the moment the chain
/// columns are added to a table that held rows until the last of those rows
/// is chained. Rows written afterwards without chain columns (by an older
/// build) are not part of it: they stay unchained and verification reports
/// them as inserted.
pub(crate) fn backfill_pending(connection: &Connection) -> Result<bool, RepositoryError> {
    Ok(connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM aud_audit_chain_backfill)",
        [],
        |row| row.get(0),
    )?)
}

/// Like [`backfill_pending`], for a database that may not have the table yet.
pub(crate) fn backfill_in_progress(connection: &Connection) -> Result<bool, RepositoryError> {
    let table_exists: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master
         WHERE type = 'table' AND name = 'aud_audit_chain_backfill')",
        [],
        |row| row.get(0),
    )?;

    if !table_exists {
        return Ok(false);
    }

    backfill_pending(connection)
}

/// Chains the rows that predate the chain, in `id` order after the current
/// head, one write transaction per batch.
///
/// Resumable: the state row records the last row chained, so a process that
/// stops halfway, or another process that finds the backfill pending, goes on
/// from there. The head is read again under the lock of every batch, which is
/// what keeps the chain continuous when several processes take turns.
///
/// With `deadline`, the whole backfill must finish by then, or it stops with a
/// lock error after the batch that was running, and the next call resumes;
/// without one, only each batch waits for the write lock, up to a minute.
pub(crate) fn finish_backfill(
    connection: &Connection,
    deadline: Option<std::time::Instant>,
) -> Result<(), RepositoryError> {
    if !backfill_pending(connection)? {
        return Ok(());
    }

    loop {
        let batch_deadline =
            deadline.unwrap_or_else(|| std::time::Instant::now() + UNBOUNDED_WRITE_WAIT);

        let more = retry_while_locked(
            connection,
            batch_deadline,
            "a batch of the audit chain backfill",
            || backfill_batch(connection),
        )?;

        if !more {
            return Ok(());
        }

        std::thread::sleep(BACKFILL_PAUSE);
    }
}

/// Chains one batch. Returns whether more rows wait.
fn backfill_batch(connection: &Connection) -> Result<bool, RepositoryError> {
    let transaction =
        rusqlite::Transaction::new_unchecked(connection, rusqlite::TransactionBehavior::Immediate)?;

    let state: Option<(i64, i64)> = transaction
        .query_row(
            "SELECT through_id, cursor_id FROM aud_audit_chain_backfill WHERE id = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;

    let Some((through_id, cursor_id)) = state else {
        return Ok(false);
    };

    let head = read_head(&transaction)?;
    let mut previous_hash = decode_hash(&head.hash)?;
    let mut sequence = head.seq;
    let mut sealed: Vec<(i64, i64, String, String)> = Vec::with_capacity(BACKFILL_BATCH);

    {
        let select = format!(
            "SELECT {} FROM aud_audit_events
             WHERE id > ?1 AND id <= ?2 AND chain_seq IS NULL ORDER BY id LIMIT {BACKFILL_BATCH}",
            hashed_select_list()
        );
        let mut statement = transaction.prepare_cached(&select)?;
        let mut rows = statement.query([cursor_id, through_id])?;

        while let Some(row) = rows.next()? {
            sequence = next_sequence(sequence)?;

            let digest = digest_row(&previous_hash, sequence, row)?;
            sealed.push((
                row.get(0)?,
                sequence,
                hex::encode(&previous_hash),
                hex::encode(&digest),
            ));

            previous_hash = digest;
        }
    }

    {
        let mut update = transaction.prepare_cached(
            "UPDATE aud_audit_events SET chain_seq = ?1, prev_hash = ?2, row_hash = ?3
             WHERE id = ?4",
        )?;

        for (row_id, row_sequence, previous_hex, hash_hex) in &sealed {
            update.execute(rusqlite::params![
                row_sequence,
                previous_hex,
                hash_hex,
                row_id
            ])?;
        }
    }

    let finished = sealed.len() < BACKFILL_BATCH;

    match sealed.last() {
        Some((last_id, ..)) if !finished => {
            transaction.execute(
                "UPDATE aud_audit_chain_backfill SET cursor_id = ?1 WHERE id = 1",
                [last_id],
            )?;
        }
        _ => {
            transaction.execute("DELETE FROM aud_audit_chain_backfill", [])?;
        }
    }

    transaction.commit()?;

    Ok(!finished)
}

/// Deletes the oldest chained rows whose timestamp is before `cutoff_ms`,
/// at most `limit` of them, and moves the anchor to the last one deleted.
/// Call [`finish_backfill`] before the transaction that runs it.
///
/// Only a prefix of the chain is deleted: the scan stops at the first row
/// that is not old enough, even when a later row carries an older timestamp.
/// The anchor update and the delete happen in the caller's transaction.
pub(crate) fn purge_prefix(
    connection: &Connection,
    cutoff_ms: i64,
    limit: usize,
) -> Result<i64, RepositoryError> {
    let mut boundary_sequence: Option<i64> = None;

    {
        let mut statement = connection.prepare(
            "SELECT chain_seq, created_at_epoch_ms FROM aud_audit_events
             WHERE chain_seq IS NOT NULL ORDER BY chain_seq ASC LIMIT ?1",
        )?;
        let mut rows = statement.query([limit as i64])?;

        while let Some(row) = rows.next()? {
            let timestamp: i64 = row.get(1)?;

            if timestamp >= cutoff_ms {
                break;
            }

            boundary_sequence = Some(row.get(0)?);
        }
    }

    let Some(boundary_sequence) = boundary_sequence else {
        return Ok(0);
    };

    let boundary = validated_boundary(connection, boundary_sequence)?;

    let deleted = connection.execute(
        "DELETE FROM aud_audit_events WHERE chain_seq IS NOT NULL AND chain_seq <= ?1",
        [boundary.seq],
    )? as i64;

    write_anchor(connection, &boundary)?;
    append_anchor_event(connection, &actions::SYSTEM_AUDIT_PURGE, &boundary, deleted)?;

    Ok(deleted)
}

/// The row at `sequence` as a new anchor, after checking that it can be one:
/// its hash is well formed and matches its columns, and the row after it, if
/// any, continues from that hash. A boundary that fails would be committed as
/// an anchor no later verification can accept, with the evidence behind it
/// deleted; the purge stops instead, leaving the rows and the anchor as they
/// are for `verify_chain` to report.
fn validated_boundary(
    connection: &Connection,
    sequence: i64,
) -> Result<ChainHead, RepositoryError> {
    let invalid = |detail: &str| {
        RepositoryError::Validation(format!(
            "purge stopped: the chain row at seq {sequence} cannot become the anchor ({detail}); \
             run verify_chain and see Downgrades in docs/AUDIT.md"
        ))
    };

    let select = format!(
        "SELECT {}, chain_seq, prev_hash, row_hash FROM aud_audit_events WHERE chain_seq = ?1",
        hashed_select_list()
    );
    let (stored_hash, stored_previous, computed) =
        connection.query_row(&select, [sequence], |row| {
            let stored_previous: Option<String> = row.get(HASHED_COLUMNS.len() + 1)?;
            let stored_hash: Option<String> = row.get(HASHED_COLUMNS.len() + 2)?;
            let computed = stored_previous
                .as_deref()
                .map(|previous| hash_row(previous, sequence, row).ok())
                .unwrap_or_default();

            Ok((stored_hash, stored_previous, computed))
        })?;

    let Some(stored_hash) = stored_hash.filter(|hash| decode_hash(hash).is_ok()) else {
        return Err(invalid("its hash is not a SHA-256 hex digest"));
    };

    if stored_previous.is_none() || computed.as_deref() != Some(stored_hash.as_str()) {
        return Err(invalid("it no longer matches its hash"));
    }

    // The first row after the boundary, not the row at `sequence + 1`: a
    // missing sequence number must stop the purge too, not read as the end of
    // the chain.
    let next: Option<(i64, Option<String>)> = connection
        .query_row(
            "SELECT chain_seq, prev_hash FROM aud_audit_events
             WHERE chain_seq > ?1 ORDER BY chain_seq ASC LIMIT 1",
            [sequence],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;

    if let Some((next_sequence_found, previous)) = next {
        if sequence.checked_add(1) != Some(next_sequence_found) {
            return Err(invalid("the next row is not the one after it"));
        }

        if previous.as_deref() != Some(stored_hash.as_str()) {
            return Err(invalid("the next row does not continue from it"));
        }
    }

    Ok(ChainHead {
        seq: sequence,
        hash: stored_hash,
    })
}

/// Deletes every row and moves the anchor to the head, so the chain goes on
/// from where it was. Does nothing when the log is empty.
pub(crate) fn clear_chain(connection: &Connection) -> Result<(), RepositoryError> {
    let head = read_head(connection)?;
    let deleted = connection.execute("DELETE FROM aud_audit_events", [])? as i64;

    if deleted == 0 {
        return Ok(());
    }

    write_anchor(connection, &head)?;
    append_anchor_event(connection, &actions::SYSTEM_AUDIT_CLEAR, &head, deleted)?;

    Ok(())
}

/// Appends the chained event that backs a moved anchor, in the transaction
/// that moved it. Verification accepts a stored anchor only when the latest
/// such event names it, so moving the anchor needs an append that changes the
/// head.
fn append_anchor_event(
    connection: &Connection,
    action: &AuditAction,
    anchor: &ChainHead,
    deleted: i64,
) -> Result<(), RepositoryError> {
    let details = serde_json::json!({
        "anchor_seq": anchor.seq,
        "anchor_hash": anchor.hash,
        "deleted": deleted,
    })
    .to_string();
    let summary = format!(
        "Audit log {}: {deleted} row(s) removed up to chain seq {}",
        if *action == actions::SYSTEM_AUDIT_CLEAR {
            "cleared"
        } else {
            "purged"
        },
        anchor.seq
    );

    let event = AppendAuditEventExtended {
        actor_id: "system",
        tool_id: action.as_str(),
        decision: "success",
        reason: None,
        profile_id: None,
        classification: None,
        duration_ms: None,
        created_at_epoch_ms: chrono::Utc::now().timestamp_millis(),
        level: Some("info"),
        category: Some("system"),
        action: Some(action.as_str()),
        outcome: Some("success"),
        actor_type: Some("system"),
        source_id: Some("local"),
        summary: Some(&summary),
        connection_id: None,
        database_name: None,
        driver_id: None,
        object_type: Some("audit_chain"),
        object_id: Some("anchor"),
        details_json: Some(&details),
        error_code: None,
        error_message: None,
        session_id: None,
        correlation_id: None,
    };

    let id = insert_event(connection, &event)?;

    seal_row(connection, id)
}

#[cfg(test)]
pub(crate) fn tests_support_table_columns(connection: &Connection) -> Vec<String> {
    let mut statement = connection
        .prepare("SELECT name FROM pragma_table_info('aud_audit_events') ORDER BY cid")
        .expect("table info");

    statement
        .query_map([], |row| row.get::<_, String>(0))
        .expect("columns")
        .filter_map(Result::ok)
        .filter(|name| {
            !["chain_seq", "prev_hash", "row_hash", "profile_id"].contains(&name.as_str())
        })
        .collect()
}
