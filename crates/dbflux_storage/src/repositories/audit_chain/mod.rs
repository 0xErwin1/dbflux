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

use crate::error::RepositoryError;

pub(crate) use verify::verify_chain_rows;
pub use verify::{ChainBreak, ChainBreakKind, ChainVerification, ChainVerifyError};

/// Hash of the genesis anchor: 32 zero bytes, hex encoded.
pub const GENESIS_HASH: &str = "0000000000000000000000000000000000000000000000000000000000000000";

/// Domain tag at the start of every encoded row. A change of the encoding or
/// of [`HASHED_COLUMNS`] needs a new tag.
const ENCODING_TAG: &[u8] = b"dbflux.audit.chain.v1";

/// Every stored column of `aud_audit_events` except the three chain columns,
/// in the order they are hashed.
pub(crate) const HASHED_COLUMNS: [&str; 27] = [
    "id",
    "actor_id",
    "tool_id",
    "decision",
    "reason",
    "profile_id",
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
/// u64 BE len | "dbflux.audit.chain.v1"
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

/// Hex hash of a row given the hex hash of its predecessor.
pub(crate) fn hash_row(
    prev_hash_hex: &str,
    chain_seq: i64,
    row: &Row<'_>,
) -> Result<String, RepositoryError> {
    let prev = hex::decode(prev_hash_hex).map_err(|error| {
        RepositoryError::Validation(format!("malformed chain hash {prev_hash_hex:?}: {error}"))
    })?;

    let encoded = encode_row(&prev, chain_seq, row)?;

    Ok(hex::encode(Sha256::digest(&encoded)))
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

/// Chains every row that has no chain columns yet, in `id` order, after the
/// current head.
///
/// Migration 057 runs it over the rows that exist when the chain is
/// introduced (the genesis anchor), and [`prepare_append`] runs it for a
/// database whose schema was reconciled without that migration.
pub(crate) fn backfill_unchained(conn: &Connection) -> Result<u64, RepositoryError> {
    let ids = {
        let mut statement =
            conn.prepare("SELECT id FROM aud_audit_events WHERE chain_seq IS NULL ORDER BY id")?;
        statement
            .query_map([], |row| row.get::<_, i64>(0))?
            .collect::<rusqlite::Result<Vec<i64>>>()?
    };

    for id in &ids {
        seal_row(conn, *id)?;
    }

    Ok(ids.len() as u64)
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
    )?;

    write_anchor(conn, &boundary)?;

    Ok(deleted as i64)
}

/// Deletes every row and moves the anchor to the head, so the chain goes on
/// from where it was.
pub(crate) fn clear_chain(conn: &Connection) -> Result<(), RepositoryError> {
    prepare_append(conn)?;

    let head = read_head(conn)?;

    conn.execute("DELETE FROM aud_audit_events", [])?;
    write_anchor(conn, &head)?;

    Ok(())
}
