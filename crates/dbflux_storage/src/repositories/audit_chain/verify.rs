//! Verification of the audit hash chain.

use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::{ChainHead, HASHED_COLUMNS, has_rows, hash_row, hashed_select_list};
use crate::error::RepositoryError;
use rusqlite::types::ValueRef;

/// Why verification stopped at a sequence number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChainBreakKind {
    /// A stored column, `prev_hash` or `row_hash` no longer matches the hash.
    Edited,
    /// A sequence number is absent: a row was deleted.
    Missing,
    /// Row ids do not grow with the sequence numbers: rows were swapped or
    /// renumbered.
    Reordered,
    /// A row that is not part of the chain: it has no chain columns or
    /// repeats a sequence number.
    Inserted,
    /// The row is self-consistent but follows a different predecessor than
    /// the one in the chain: the neighbours were rewritten or spliced.
    LinkBroken,
    /// The chain ends before the head the caller expected: the tail was
    /// deleted.
    Truncated,
    /// The row at the expected head's sequence number has another hash.
    HeadMismatch,
    /// The recorded anchor is malformed or does not continue into the first
    /// row.
    AnchorInvalid,
    /// The stored anchor is not the one named by the latest chained purge or
    /// clear event (or by none, for the genesis anchor): the anchor was moved
    /// without a recorded purge.
    AnchorUnbacked,
    /// A purge or clear event is malformed, names an anchor that is not older
    /// than the event, or names an older anchor than an event before it.
    AnchorEventInvalid,
    /// The expected head is older than the anchor, so purge removed what it
    /// would be compared with. Not tampering; the head cannot be confirmed.
    HeadPurged,
}

/// The first place where the chain does not hold.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainBreak {
    /// The first broken sequence number. For a row without a sequence number
    /// it is the position the row occupies by `id`.
    pub seq: i64,
    pub row_id: Option<i64>,
    pub kind: ChainBreakKind,
    pub detail: String,
}

#[derive(Debug, Error)]
pub enum ChainVerifyError {
    #[error("audit chain broken at seq {}: {:?}: {}", .0.seq, .0.kind, .0.detail)]
    Broken(ChainBreak),

    /// Rows that predate the chain are still being chained (migration 057 or
    /// the first audit write after it). Verify again when it finishes.
    #[error("the audit hash chain backfill is in progress; verify again when it finishes")]
    BackfillInProgress,

    #[error(transparent)]
    Storage(#[from] RepositoryError),
}

impl From<rusqlite::Error> for ChainVerifyError {
    fn from(source: rusqlite::Error) -> Self {
        ChainVerifyError::Storage(RepositoryError::from(source))
    }
}

/// What a successful verification covers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainVerification {
    /// Where the verified range starts: the genesis anchor, or the purge
    /// boundary. Rows up to `anchor.seq` were purged and are not covered.
    pub anchor: ChainHead,
    /// First and last verified sequence numbers; `None` when no row is left.
    pub first_seq: Option<i64>,
    pub last_seq: Option<i64>,
    pub verified_rows: u64,
    /// The head at the end of the verified range (the anchor when empty).
    pub head: ChainHead,
    /// Whether the head was compared with a head the caller supplied. A
    /// truncated tail is only detectable when it was.
    pub head_confirmed: bool,
    /// Sequence number of the latest purge or clear event, which backs the
    /// anchor; `None` while the anchor is the genesis anchor.
    pub anchor_event_seq: Option<i64>,
    /// Rows without chain columns in a log whose chain was never started.
    pub unchained_rows: u64,
}

const SEQ_COLUMN: usize = HASHED_COLUMNS.len();
const PREV_COLUMN: usize = SEQ_COLUMN + 1;
const HASH_COLUMN: usize = SEQ_COLUMN + 2;
const CATEGORY_COLUMN: usize = 10;
const ACTION_COLUMN: usize = 11;
const DETAILS_COLUMN: usize = 21;

// The indexes above name columns of `HASHED_COLUMNS`; reordering that list
// without updating them must fail the build, not misread events.
const _: () = assert!(names_column(CATEGORY_COLUMN, "category"));
const _: () = assert!(names_column(ACTION_COLUMN, "action"));
const _: () = assert!(names_column(DETAILS_COLUMN, "details_json"));

const fn names_column(index: usize, name: &str) -> bool {
    nth_column_is(&HASHED_COLUMNS, index, name.as_bytes())
}

const fn nth_column_is(columns: &[&str], index: usize, name: &[u8]) -> bool {
    match columns {
        [] => false,
        [first, rest @ ..] => {
            if index == 0 {
                bytes_equal(first.as_bytes(), name)
            } else {
                nth_column_is(rest, index - 1, name)
            }
        }
    }
}

const fn bytes_equal(left: &[u8], right: &[u8]) -> bool {
    match (left, right) {
        ([], []) => true,
        ([left_first, left_rest @ ..], [right_first, right_rest @ ..]) => {
            *left_first == *right_first && bytes_equal(left_rest, right_rest)
        }
        _ => false,
    }
}

struct Walk {
    expected_seq: i64,
    expected_prev: String,
    last_id: Option<i64>,
    verified_rows: u64,
    first_seq: Option<i64>,
    /// The latest purge or clear event seen: its own sequence number and the
    /// anchor it names.
    latest_anchor_event: Option<(i64, ChainHead)>,
}

fn broken(seq: i64, row_id: Option<i64>, kind: ChainBreakKind, detail: String) -> ChainVerifyError {
    ChainVerifyError::Broken(ChainBreak {
        seq,
        row_id,
        kind,
        detail,
    })
}

/// The hash column as text. A NULL or a value of another storage class is
/// returned as `None`, so it fails the comparison and is reported as an edit
/// at its sequence number instead of surfacing as a storage error.
fn stored_hash_text(row: &Row<'_>, index: usize) -> Result<Option<String>, ChainVerifyError> {
    match row.get_ref(index)? {
        ValueRef::Text(bytes) => Ok(std::str::from_utf8(bytes).ok().map(ToOwned::to_owned)),
        _ => Ok(None),
    }
}

fn check_row(conn: &Connection, walk: &mut Walk, row: &Row<'_>) -> Result<(), ChainVerifyError> {
    let id: i64 = row.get(0)?;
    let ValueRef::Integer(seq) = row.get_ref(SEQ_COLUMN)? else {
        return Err(broken(
            walk.expected_seq,
            Some(id),
            ChainBreakKind::Edited,
            format!("row {id} does not store its sequence number as an integer"),
        ));
    };
    let stored_prev = stored_hash_text(row, PREV_COLUMN)?;
    let stored_hash = stored_hash_text(row, HASH_COLUMN)?;

    if seq < walk.expected_seq {
        return Err(broken(
            seq,
            Some(id),
            ChainBreakKind::Inserted,
            format!(
                "row {id} repeats sequence number {seq}; the next expected is {}",
                walk.expected_seq
            ),
        ));
    }

    if seq > walk.expected_seq {
        return Err(broken(
            walk.expected_seq,
            Some(id),
            ChainBreakKind::Missing,
            format!(
                "sequence {} is absent; row {id} carries {seq}; {MISSING_HINT}",
                walk.expected_seq
            ),
        ));
    }

    if walk.last_id.is_some_and(|last| id <= last) {
        return Err(broken(
            seq,
            Some(id),
            ChainBreakKind::Reordered,
            format!("row id {id} does not follow the previous row's id in sequence order"),
        ));
    }

    let computed = hash_row(&walk.expected_prev, seq, row)?;

    if stored_hash.as_deref() != Some(computed.as_str())
        || stored_prev.as_deref() != Some(walk.expected_prev.as_str())
    {
        return Err(classify_mismatch(
            conn,
            walk,
            row,
            id,
            seq,
            stored_prev.as_deref(),
        )?);
    }

    check_anchor_event(walk, row, seq)?;

    walk.first_seq.get_or_insert(seq);
    walk.verified_rows += 1;
    walk.expected_seq = next_seq(seq, id)?;
    walk.expected_prev = computed;
    walk.last_id = Some(id);

    Ok(())
}

fn next_seq(seq: i64, row_id: i64) -> Result<i64, ChainVerifyError> {
    seq.checked_add(1).ok_or_else(|| {
        broken(
            seq,
            Some(row_id),
            ChainBreakKind::Edited,
            format!("row {row_id} carries the largest sequence number, which cannot be followed"),
        )
    })
}

const OLDER_BUILD_HINT: &str =
    "an older DBFlux build may have written to this log; see Downgrades in docs/AUDIT.md";

const MISSING_HINT: &str = "rows were deleted outside a recorded purge, or an older DBFlux build purged this log; see Downgrades in docs/AUDIT.md";

/// The anchor a purge or clear event names in its `details_json`.
fn named_anchor(details: Option<&str>) -> Option<ChainHead> {
    let value: serde_json::Value = serde_json::from_str(details?).ok()?;
    let hash = value.get("anchor_hash")?.as_str()?.to_string();

    Some(ChainHead {
        seq: value.get("anchor_seq")?.as_i64()?,
        hash,
    })
}

/// Records the anchor a purge or clear event names and checks it is well
/// formed, older than the event and not older than the previous event's.
fn check_anchor_event(walk: &mut Walk, row: &Row<'_>, seq: i64) -> Result<(), ChainVerifyError> {
    let category: Option<String> = row.get(CATEGORY_COLUMN)?;
    let action: Option<String> = row.get(ACTION_COLUMN)?;

    let is_anchor_event = category.as_deref() == Some("system")
        && matches!(
            action.as_deref(),
            Some("system_audit_purge" | "system_audit_clear")
        );

    if !is_anchor_event {
        return Ok(());
    }

    let id: i64 = row.get(0)?;
    let details: Option<String> = row.get(DETAILS_COLUMN)?;
    let invalid =
        |detail: String| broken(seq, Some(id), ChainBreakKind::AnchorEventInvalid, detail);

    let Some(named) = named_anchor(details.as_deref()) else {
        return Err(invalid(format!(
            "row {id} is a purge or clear event that does not name an anchor"
        )));
    };

    if named.seq >= seq || named.seq < 0 || super::decode_hash(&named.hash).is_err() {
        return Err(invalid(format!(
            "row {id} names anchor seq {}, which is not a valid anchor before it",
            named.seq
        )));
    }

    if walk
        .latest_anchor_event
        .as_ref()
        .is_some_and(|(_, previous)| named.seq < previous.seq)
    {
        return Err(invalid(format!(
            "row {id} names anchor seq {}, older than the anchor an earlier event named",
            named.seq
        )));
    }

    walk.latest_anchor_event = Some((seq, named));

    Ok(())
}

/// The stored anchor must be the one the latest purge or clear event names,
/// or the genesis anchor when there is none.
fn check_anchor_backed(anchor: &ChainHead, walk: &Walk) -> Result<(), ChainVerifyError> {
    let backed = match &walk.latest_anchor_event {
        Some((_, named)) => named == anchor,
        None => *anchor == ChainHead::genesis(),
    };

    if backed {
        return Ok(());
    }

    Err(broken(
        anchor.seq,
        None,
        ChainBreakKind::AnchorUnbacked,
        format!(
            "the stored anchor (seq {}) is not the one named by the latest purge or clear event; \
             it was moved without a recorded purge",
            anchor.seq
        ),
    ))
}

fn classify_mismatch(
    conn: &Connection,
    walk: &Walk,
    row: &Row<'_>,
    id: i64,
    seq: i64,
    stored_prev: Option<&str>,
) -> Result<ChainVerifyError, ChainVerifyError> {
    // Appends hand out ids and sequence numbers in the same order, so a later
    // sequence number on an earlier id means rows were swapped or renumbered.
    let inverted: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM aud_audit_events WHERE chain_seq > ?1 AND id < ?2)",
        rusqlite::params![seq, id],
        |found| found.get(0),
    )?;

    if inverted {
        return Ok(broken(
            seq,
            Some(id),
            ChainBreakKind::Reordered,
            format!(
                "row {id} sits before rows with a lower id: sequence order and id order disagree"
            ),
        ));
    }

    let self_consistent_elsewhere = stored_prev
        .filter(|prev| *prev != walk.expected_prev)
        .and_then(|prev| hash_row(prev, seq, row).ok())
        .zip(row.get::<_, Option<String>>(HASH_COLUMN).ok().flatten())
        .is_some_and(|(recomputed, stored)| recomputed == stored);

    Ok(if self_consistent_elsewhere {
        broken(
            seq,
            Some(id),
            ChainBreakKind::LinkBroken,
            format!(
                "row {id} does not continue the hash of sequence {}",
                seq - 1
            ),
        )
    } else {
        broken(
            seq,
            Some(id),
            ChainBreakKind::Edited,
            format!("row {id} no longer matches its hash"),
        )
    })
}

/// Position an unchained row occupies by `id`, as a sequence number.
fn unchained_position(
    conn: &Connection,
    id: i64,
    anchor: &ChainHead,
) -> Result<i64, ChainVerifyError> {
    let preceding: Option<i64> = conn.query_row(
        "SELECT MAX(chain_seq) FROM aud_audit_events
         WHERE typeof(chain_seq) = 'integer' AND id < ?1",
        [id],
        |row| row.get(0),
    )?;

    Ok(preceding.unwrap_or(anchor.seq).saturating_add(1))
}

fn check_unchained(conn: &Connection, anchor: &ChainHead) -> Result<(), ChainVerifyError> {
    let first_id: Option<i64> = conn.query_row(
        "SELECT MIN(id) FROM aud_audit_events WHERE chain_seq IS NULL",
        [],
        |row| row.get(0),
    )?;

    let Some(id) = first_id else {
        return Ok(());
    };

    let seq = unchained_position(conn, id, anchor)?;

    Err(broken(
        seq,
        Some(id),
        ChainBreakKind::Inserted,
        format!("row {id} has no chain columns inside a chained log; {OLDER_BUILD_HINT}"),
    ))
}

fn walk_chain(
    conn: &Connection,
    anchor: &ChainHead,
    expected_head: Option<&ChainHead>,
) -> Result<(Walk, Option<String>), ChainVerifyError> {
    let mut walk = Walk {
        expected_seq: anchor.seq.saturating_add(1),
        expected_prev: anchor.hash.clone(),
        last_id: None,
        verified_rows: 0,
        first_seq: None,
        latest_anchor_event: None,
    };
    let mut hash_at_expected_head: Option<String> = None;

    let select = format!(
        "SELECT {}, chain_seq, prev_hash, row_hash FROM aud_audit_events
         WHERE chain_seq IS NOT NULL ORDER BY chain_seq ASC, id ASC",
        hashed_select_list()
    );
    let mut statement = conn.prepare(&select)?;
    let mut rows = statement.query([])?;

    while let Some(row) = rows.next()? {
        check_row(conn, &mut walk, row)?;

        if expected_head.is_some_and(|head| head.seq == walk.expected_seq - 1) {
            hash_at_expected_head = Some(walk.expected_prev.clone());
        }
    }

    Ok((walk, hash_at_expected_head))
}

fn check_expected_head(
    expected: &ChainHead,
    anchor: &ChainHead,
    head: &ChainHead,
    hash_at_expected: Option<&str>,
) -> Result<(), ChainVerifyError> {
    if expected.seq < anchor.seq {
        return Err(broken(
            expected.seq,
            None,
            ChainBreakKind::HeadPurged,
            format!(
                "the expected head (seq {}) is older than the anchor (seq {}); it was purged",
                expected.seq, anchor.seq
            ),
        ));
    }

    if expected.seq > head.seq {
        return Err(broken(
            head.seq.saturating_add(1),
            None,
            ChainBreakKind::Truncated,
            format!(
                "the chain ends at seq {} but a head at seq {} was expected",
                head.seq, expected.seq
            ),
        ));
    }

    let actual = if expected.seq == anchor.seq {
        Some(anchor.hash.as_str())
    } else {
        hash_at_expected
    };

    if actual != Some(expected.hash.as_str()) {
        return Err(broken(
            expected.seq,
            None,
            ChainBreakKind::HeadMismatch,
            format!(
                "the hash at seq {} differs from the expected head",
                expected.seq
            ),
        ));
    }

    Ok(())
}

fn first_break_by_seq(first: ChainVerifyError, second: ChainVerifyError) -> ChainVerifyError {
    match (&first, &second) {
        (ChainVerifyError::Broken(a), ChainVerifyError::Broken(b)) if b.seq < a.seq => second,
        _ => first,
    }
}

/// The stored anchor, or the genesis anchor when none was recorded. An anchor
/// whose columns hold another storage class than the chain writes is a break,
/// not a storage failure.
fn read_stored_anchor(conn: &Connection) -> Result<ChainHead, ChainVerifyError> {
    let stored = conn
        .query_row(
            "SELECT anchor_seq, anchor_hash FROM aud_audit_chain_anchor WHERE id = 1",
            [],
            |row| {
                Ok(match (row.get_ref(0)?, row.get_ref(1)?) {
                    (ValueRef::Integer(seq), ValueRef::Text(hash)) => {
                        std::str::from_utf8(hash).ok().map(|hash| ChainHead {
                            seq,
                            hash: hash.to_owned(),
                        })
                    }
                    _ => None,
                })
            },
        )
        .optional()?;

    match stored {
        None => Ok(ChainHead::genesis()),
        Some(Some(anchor)) => Ok(anchor),
        Some(None) => Err(broken(
            0,
            None,
            ChainBreakKind::AnchorInvalid,
            "the recorded anchor does not store an integer sequence number and a text hash"
                .to_string(),
        )),
    }
}

fn verify_in_transaction(
    conn: &Connection,
    expected_head: Option<&ChainHead>,
) -> Result<ChainVerification, ChainVerifyError> {
    let anchor = read_stored_anchor(conn)?;

    if hex::decode(&anchor.hash).map_or(true, |bytes| bytes.len() != 32) {
        return Err(broken(
            anchor.seq,
            None,
            ChainBreakKind::AnchorInvalid,
            "the recorded anchor hash is not a SHA-256 hex digest".to_string(),
        ));
    }

    if anchor.seq < 0 || anchor.seq == i64::MAX {
        return Err(broken(
            anchor.seq,
            None,
            ChainBreakKind::AnchorInvalid,
            "the recorded anchor sequence number is out of range".to_string(),
        ));
    }

    let chained = has_rows(conn, "chain_seq IS NOT NULL")?;

    if chained && super::backfill_in_progress(conn)? {
        return Err(ChainVerifyError::BackfillInProgress);
    }

    let anchored = anchor.seq != 0 || anchor.hash != super::GENESIS_HASH;

    if !chained && !anchored {
        if let Some(expected) = expected_head.filter(|expected| expected.seq > anchor.seq) {
            return Err(broken(
                anchor.seq.saturating_add(1),
                None,
                ChainBreakKind::Truncated,
                format!(
                    "the log is empty but a head at seq {} was expected",
                    expected.seq
                ),
            ));
        }

        if let Some(expected) = expected_head {
            check_expected_head(expected, &anchor, &anchor, None)?;
        }

        let unchained_rows: i64 =
            conn.query_row("SELECT COUNT(*) FROM aud_audit_events", [], |row| {
                row.get(0)
            })?;

        return Ok(ChainVerification {
            head: anchor.clone(),
            anchor,
            first_seq: None,
            last_seq: None,
            verified_rows: 0,
            head_confirmed: expected_head.is_some(),
            anchor_event_seq: None,
            unchained_rows: u64::try_from(unchained_rows).unwrap_or_default(),
        });
    }

    let walked = walk_chain(conn, &anchor, expected_head);
    let unchained = check_unchained(conn, &anchor);

    let (walk, hash_at_expected) = match (walked, unchained) {
        (Err(chain_break), Err(unchained_break)) => {
            return Err(first_break_by_seq(chain_break, unchained_break));
        }
        (Err(chain_break), Ok(())) => return Err(chain_break),
        (Ok(_), Err(unchained_break)) => return Err(unchained_break),
        (Ok(walked), Ok(())) => walked,
    };

    check_anchor_backed(&anchor, &walk)?;

    let head = ChainHead {
        seq: walk.expected_seq - 1,
        hash: walk.expected_prev.clone(),
    };

    if let Some(expected) = expected_head {
        check_expected_head(expected, &anchor, &head, hash_at_expected.as_deref())?;
    }

    Ok(ChainVerification {
        first_seq: walk.first_seq,
        last_seq: walk.first_seq.map(|_| head.seq),
        verified_rows: walk.verified_rows,
        head,
        anchor,
        head_confirmed: expected_head.is_some(),
        anchor_event_seq: walk.latest_anchor_event.as_ref().map(|(seq, _)| *seq),
        unchained_rows: 0,
    })
}

/// Verifies the whole chain of the database behind `conn` in one read
/// transaction.
///
/// `expected_head` is a head the caller recorded earlier and kept outside the
/// database. Without it a truncated tail cannot be told from a log that never
/// had those rows.
pub(crate) fn verify_chain_rows(
    conn: &mut Connection,
    expected_head: Option<&ChainHead>,
) -> Result<ChainVerification, ChainVerifyError> {
    let transaction = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;

    verify_in_transaction(&transaction, expected_head)
}
