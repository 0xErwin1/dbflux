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
use crate::repositories::audit::{AppendAuditEventExtended, insert_event};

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
    /// The anchor of a log that never held a chained row.
    pub fn genesis() -> Self {
        Self {
            seq: 0,
            hash: GENESIS_HASH.to_string(),
        }
    }
}

/// `SELECT` list that reads the hashed columns, in hash order.
pub(crate) fn hashed_select_list() -> String {
    HASHED_COLUMNS.join(", ")
}

fn push_length_prefixed(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
    out.extend_from_slice(bytes);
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
    let mut out = Vec::with_capacity(512);

    push_length_prefixed(&mut out, ENCODING_TAG);
    out.extend_from_slice(prev_hash);
    out.extend_from_slice(&chain_seq.to_be_bytes());
    out.extend_from_slice(&(HASHED_COLUMNS.len() as u32).to_be_bytes());

    for index in 0..HASHED_COLUMNS.len() {
        match row.get_ref(index)? {
            ValueRef::Null => out.push(0x00),
            ValueRef::Integer(value) => {
                out.push(0x01);
                out.extend_from_slice(&value.to_be_bytes());
            }
            ValueRef::Real(value) => {
                out.push(0x02);
                out.extend_from_slice(&value.to_bits().to_be_bytes());
            }
            ValueRef::Text(bytes) => {
                out.push(0x03);
                push_length_prefixed(&mut out, bytes);
            }
            ValueRef::Blob(bytes) => {
                out.push(0x04);
                push_length_prefixed(&mut out, bytes);
            }
        }
    }

    Ok(out)
}

/// Decodes a stored hash and rejects anything that is not 32 bytes.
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

/// Raw SHA-256 of a row given the raw hash of its predecessor.
fn digest_row(prev_hash: &[u8], chain_seq: i64, row: &Row<'_>) -> rusqlite::Result<Vec<u8>> {
    let encoded = encode_row(prev_hash, chain_seq, row)?;

    Ok(Sha256::digest(&encoded).to_vec())
}

/// Hex hash of a row given the hex hash of its predecessor.
pub(crate) fn hash_row(
    prev_hash_hex: &str,
    chain_seq: i64,
    row: &Row<'_>,
) -> Result<String, RepositoryError> {
    let prev = decode_hash(prev_hash_hex)?;

    Ok(hex::encode(digest_row(&prev, chain_seq, row)?))
}

/// Reads the anchor, or the genesis anchor when none was recorded.
pub(crate) fn read_anchor(conn: &Connection) -> Result<ChainHead, RepositoryError> {
    let anchor = conn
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

fn write_anchor(conn: &Connection, anchor: &ChainHead) -> Result<(), RepositoryError> {
    conn.execute(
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

fn anchor_recorded(conn: &Connection) -> Result<bool, RepositoryError> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM aud_audit_chain_anchor WHERE id = 1)",
        [],
        |row| row.get(0),
    )?)
}

fn has_rows(conn: &Connection, condition: &str) -> Result<bool, RepositoryError> {
    Ok(conn.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM aud_audit_events WHERE {condition})"),
        [],
        |row| row.get(0),
    )?)
}

/// The current head: the last chained row, or the anchor when none is left.
pub(crate) fn read_head(conn: &Connection) -> Result<ChainHead, RepositoryError> {
    let last = conn
        .query_row(
            "SELECT chain_seq, row_hash FROM aud_audit_events
             WHERE chain_seq IS NOT NULL ORDER BY chain_seq DESC LIMIT 1",
            [],
            |row| {
                Ok(ChainHead {
                    seq: row.get(0)?,
                    hash: row.get(1)?,
                })
            },
        )
        .optional()?;

    match last {
        Some(head) => Ok(head),
        None => read_anchor(conn),
    }
}

/// Chains the row `id` after the current head. Call inside the transaction
/// that inserted the row.
pub(crate) fn seal_row(conn: &Connection, id: i64) -> Result<(), RepositoryError> {
    let head = read_head(conn)?;
    let seq = head.seq + 1;

    let select = format!(
        "SELECT {} FROM aud_audit_events WHERE id = ?1",
        hashed_select_list()
    );
    let row_hash = conn.query_row(&select, [id], |row| Ok(hash_row(&head.hash, seq, row)))??;

    conn.execute(
        "UPDATE aud_audit_events SET chain_seq = ?1, prev_hash = ?2, row_hash = ?3 WHERE id = ?4",
        rusqlite::params![seq, head.hash, row_hash, id],
    )?;

    Ok(())
}

/// Rows read, hashed and written per round of [`backfill_unchained`].
const BACKFILL_CHUNK: usize = 5_000;

/// Chains every row that has no chain columns yet, in `id` order, after the
/// current head.
///
/// One ordered pass: the previous hash stays in memory, the statements are
/// prepared once, and rows are read in keyset chunks by `id` so no cursor is
/// open on the table while it is updated.
///
/// Migration 057 runs it over the rows that exist when the chain is
/// introduced (the genesis anchor), and [`prepare_append`] runs it for a
/// database whose schema was reconciled without that migration.
pub(crate) fn backfill_unchained(conn: &Connection) -> Result<u64, RepositoryError> {
    let head = read_head(conn)?;
    let mut prev = decode_hash(&head.hash)?;
    let mut seq = head.seq;
    let mut last_id = i64::MIN;
    let mut total = 0_u64;

    let select = format!(
        "SELECT {} FROM aud_audit_events WHERE chain_seq IS NULL AND id > ?1
         ORDER BY id LIMIT {BACKFILL_CHUNK}",
        hashed_select_list()
    );

    loop {
        let mut sealed: Vec<(i64, i64, String, String)> = Vec::with_capacity(BACKFILL_CHUNK);

        {
            let mut statement = conn.prepare_cached(&select)?;
            let mut rows = statement.query([last_id])?;

            while let Some(row) = rows.next()? {
                let id: i64 = row.get(0)?;
                seq += 1;

                let digest = digest_row(&prev, seq, row)?;
                sealed.push((id, seq, hex::encode(&prev), hex::encode(&digest)));

                prev = digest;
                last_id = id;
            }
        }

        if sealed.is_empty() {
            return Ok(total);
        }

        let mut update = conn.prepare_cached(
            "UPDATE aud_audit_events SET chain_seq = ?1, prev_hash = ?2, row_hash = ?3
             WHERE id = ?4",
        )?;

        for (id, row_seq, prev_hex, hash_hex) in &sealed {
            update.execute(rusqlite::params![row_seq, prev_hex, hash_hex, id])?;
        }

        total += sealed.len() as u64;
    }
}

/// Brings a log that predates the chain under it before the first append.
///
/// Once the chain has a row or an anchor, rows without chain columns are not
/// legacy rows any more: they are insertions, and verification reports them.
pub(crate) fn prepare_append(conn: &Connection) -> Result<(), RepositoryError> {
    if has_rows(conn, "chain_seq IS NOT NULL")? || anchor_recorded(conn)? {
        return Ok(());
    }

    if has_rows(conn, "chain_seq IS NULL")? {
        backfill_unchained(conn)?;
    }

    Ok(())
}

/// Deletes the oldest chained rows whose timestamp is before `cutoff_ms`,
/// at most `limit` of them, and moves the anchor to the last one deleted.
///
/// Only a prefix of the chain is deleted: the scan stops at the first row
/// that is not old enough, even when a later row carries an older timestamp.
/// The anchor update and the delete happen in the caller's transaction.
pub(crate) fn purge_prefix(
    conn: &Connection,
    cutoff_ms: i64,
    limit: usize,
) -> Result<i64, RepositoryError> {
    prepare_append(conn)?;

    let mut last_purged: Option<ChainHead> = None;

    {
        let mut statement = conn.prepare(
            "SELECT chain_seq, row_hash, created_at_epoch_ms FROM aud_audit_events
             WHERE chain_seq IS NOT NULL ORDER BY chain_seq ASC LIMIT ?1",
        )?;
        let mut rows = statement.query([limit as i64])?;

        while let Some(row) = rows.next()? {
            let timestamp: i64 = row.get(2)?;

            if timestamp >= cutoff_ms {
                break;
            }

            last_purged = Some(ChainHead {
                seq: row.get(0)?,
                hash: row.get(1)?,
            });
        }
    }

    let Some(boundary) = last_purged else {
        return Ok(0);
    };

    let deleted = conn.execute(
        "DELETE FROM aud_audit_events WHERE chain_seq IS NOT NULL AND chain_seq <= ?1",
        [boundary.seq],
    )? as i64;

    write_anchor(conn, &boundary)?;
    append_anchor_event(conn, &actions::SYSTEM_AUDIT_PURGE, &boundary, deleted)?;

    Ok(deleted)
}

/// Deletes every row and moves the anchor to the head, so the chain goes on
/// from where it was. Does nothing when the log is empty.
pub(crate) fn clear_chain(conn: &Connection) -> Result<(), RepositoryError> {
    prepare_append(conn)?;

    let head = read_head(conn)?;
    let deleted = conn.execute("DELETE FROM aud_audit_events", [])? as i64;

    if deleted == 0 {
        return Ok(());
    }

    write_anchor(conn, &head)?;
    append_anchor_event(conn, &actions::SYSTEM_AUDIT_CLEAR, &head, deleted)?;

    Ok(())
}

/// Appends the chained event that backs a moved anchor, in the transaction
/// that moved it. Verification accepts a stored anchor only when the latest
/// such event names it, so moving the anchor needs an append that changes the
/// head.
fn append_anchor_event(
    conn: &Connection,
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

    let id = insert_event(conn, &event)?;

    seal_row(conn, id)
}

/// Column names of `aud_audit_events` in table order, without the chain
/// columns. Lets a test pin them against [`HASHED_COLUMNS`].
#[cfg(test)]
pub(crate) fn tests_support_table_columns(conn: &Connection) -> Vec<String> {
    let mut statement = conn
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
