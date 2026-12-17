//! Paged results: the first page of a statement's rows goes out with the
//! reply, the rest stays in the daemon behind a cursor.
//!
//! # The approach: retain, never re-run
//!
//! A later page is never produced by running the statement again with an
//! `OFFSET`: a second run can see different rows (or run a write twice), and
//! only some drivers have a cursor that stays stable between calls. Instead
//! the statement runs once, asking the driver for at most
//! [`MAX_RETAINED_ROWS`] rows, and the daemon keeps the rows after the first
//! page in the session until they are fetched or dropped. That makes the
//! memory a client can hold in the daemon the thing to bound:
//!
//! - one result keeps at most [`MAX_RETAINED_ROWS`] rows and
//!   [`MAX_RETAINED_BYTES`] serialized bytes; a longer result is cut there and
//!   [`PageInfo::truncated_at_hard_cap`] says so, and
//!   [`PageInfo::truncated_by`] says which limit it was;
//! - a session holds at most [`MAX_CURSORS_PER_SESSION`] results (more than
//!   one only when statements of the session run at the same time);
//! - all sessions together share [`RETAINED_BYTES_BUDGET`] bytes, and one
//!   protocol connection may hold at most its share of them (the budget divided by
//!   the connection cap); a result
//!   that does not fit keeps its first page only and reports
//!   `cursor_unavailable`.
//!
//! # Cursors
//!
//! A cursor is 128 random bits, opaque, held in the session that ran the
//! statement, so another session or connection can neither use nor probe it:
//! an unknown, spent, expired or dropped cursor all answer
//! `cursor_not_found`. It is single-use: fetching a page spends the cursor and
//! issues the next page's. A cursor lives [`DEFAULT_CURSOR_TTL`] after it was
//! issued; expired ones are refused when fetched and swept on the session's
//! next paging activity (or any session's, when a reservation finds no room), and everything a session holds goes when the
//! statement after it starts, the session closes or its connection ends.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::time::{Duration, Instant};

use dbflux_core::Value;
use dbflux_ipc::daemon_socket::{
    MAX_PAGE_BYTES, MAX_RETAINED_BYTES, MAX_RETAINED_ROWS, PageInfo, TruncatedBy, error_code,
};
use dbflux_ipc::driver_protocol::QueryResultSetsDto;

use super::sessions::OperatorSession;
use super::{ChannelError, OperatorServer, lock_or_recover, random_token};

/// How long a cursor stays good after it is issued.
pub(super) const DEFAULT_CURSOR_TTL: Duration = Duration::from_secs(300);

/// How many results one session may keep at once.
pub(super) const MAX_CURSORS_PER_SESSION: usize = 4;

/// The serialized bytes all sessions together may keep.
pub(super) const RETAINED_BYTES_BUDGET: usize = 128 * 1024 * 1024;

type Row = Vec<Value>;

/// A row and its serialized size, counted once when the result is split.
type SizedRow = (usize, Row);

#[derive(Debug, Default)]
struct BudgetUse {
    total: usize,
    per_connection: HashMap<u64, usize>,
}

/// The bytes the daemon keeps for retained results, across every session, and
/// the share of them each protocol connection may hold: the budget split by the
/// most connections the daemon admits, so every admitted connection can still
/// keep a cursor however much the others hold.
#[derive(Debug)]
pub(super) struct RetainedBudget {
    used: StdMutex<BudgetUse>,
    limit: usize,
    connection_share: usize,
}

impl RetainedBudget {
    pub(super) fn new(limit: usize, max_connections: usize) -> Arc<Self> {
        Arc::new(Self {
            used: StdMutex::new(BudgetUse::default()),
            limit,
            connection_share: limit / max_connections.max(1),
        })
    }

    fn try_reserve(self: &Arc<Self>, connection: u64, bytes: usize) -> Option<Reservation> {
        let mut used = lock_or_recover(&self.used);
        let total = used.total.checked_add(bytes).filter(|t| *t <= self.limit)?;
        let held = used.per_connection.get(&connection).copied().unwrap_or(0);
        let for_connection = held
            .checked_add(bytes)
            .filter(|t| *t <= self.connection_share)?;
        used.per_connection.insert(connection, for_connection);
        used.total = total;
        Some(Reservation {
            budget: Arc::clone(self),
            connection,
            bytes,
        })
    }

    fn release(&self, connection: u64, bytes: usize) {
        let mut used = lock_or_recover(&self.used);
        used.total = used.total.saturating_sub(bytes);
        if let Some(held) = used.per_connection.get_mut(&connection) {
            *held = held.saturating_sub(bytes);
            if *held == 0 {
                used.per_connection.remove(&connection);
            }
        }
    }

    #[cfg(test)]
    pub(super) fn used(&self) -> usize {
        lock_or_recover(&self.used).total
    }
}

/// Bytes held against the budget, returned when it drops: a cursor that is
/// spent, expired, cleared or goes away with its session cannot leak them.
#[derive(Debug)]
pub(super) struct Reservation {
    budget: Arc<RetainedBudget>,
    connection: u64,
    bytes: usize,
}

impl Reservation {
    fn shrink(&mut self, bytes: usize) {
        let released = bytes.min(self.bytes);
        self.bytes -= released;
        self.budget.release(self.connection, released);
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget.release(self.connection, self.bytes);
    }
}

/// The rows of one result that are still to be fetched.
struct RetainedResult {
    rows: VecDeque<SizedRow>,
    /// How many rows of the result precede `rows`.
    offset: u64,
    /// How many rows the daemon kept of the result in all.
    total: u64,
    truncated: Option<TruncatedBy>,
    page_size: u32,
    expires_at: Instant,
    reservation: Reservation,
}

/// What a session keeps for its cursors.
#[derive(Default)]
pub(super) struct CursorStore {
    cursors: HashMap<String, RetainedResult>,
}

impl CursorStore {
    /// Drops every cursor: the session's next statement is starting.
    pub(super) fn clear(&mut self) {
        self.cursors.clear();
    }

    fn sweep(&mut self, now: Instant) {
        self.cursors.retain(|_, result| result.expires_at > now);
    }
}

/// A result cut into the page that goes out now and the rows kept for later.
struct Split {
    rest: VecDeque<SizedRow>,
    page_rows: u32,
    total: u64,
    truncated: Option<TruncatedBy>,
}

/// The serialized size of one row, counted without keeping the bytes.
fn row_bytes(row: &Row) -> usize {
    struct Counter(usize);
    impl std::io::Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.saturating_add(bytes.len());
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter(0);
    // A row that cannot serialize is counted as nothing here; the reply that
    // carries it fails on its own write.
    let _counted = serde_json::to_writer(&mut counter, row);
    counter.0
}

/// Takes the next page off the front of `rows`: at most `page_size` rows and
/// at most [`MAX_PAGE_BYTES`] serialized, but always one row, so a row wider
/// than the budget still goes out (alone) instead of blocking the result.
fn take_page(rows: &mut VecDeque<SizedRow>, page_size: u32) -> Vec<SizedRow> {
    let mut page = Vec::new();
    let mut bytes = 0usize;
    while page.len() < page_size as usize {
        let Some((size, _)) = rows.front() else { break };
        if !page.is_empty() && bytes.saturating_add(*size) > MAX_PAGE_BYTES {
            break;
        }
        bytes = bytes.saturating_add(*size);
        if let Some(row) = rows.pop_front() {
            page.push(row);
        }
    }
    page
}

/// Cuts the primary set of `results` into its first page and the rest, and
/// the additional sets to the page size.
fn split_first_page(results: &mut QueryResultSetsDto, page_size: u32) -> Split {
    let all_rows = std::mem::take(&mut results.primary.result.rows);
    let mut kept: VecDeque<SizedRow> = VecDeque::new();
    let mut kept_bytes = 0usize;
    let mut cut = None;
    for row in all_rows {
        let size = row_bytes(&row);
        let over_rows = kept.len() >= MAX_RETAINED_ROWS as usize;
        let over_bytes = !kept.is_empty() && kept_bytes.saturating_add(size) > MAX_RETAINED_BYTES;
        if over_rows || over_bytes {
            cut = Some(if over_rows {
                TruncatedBy::Rows
            } else {
                TruncatedBy::Bytes
            });
            break;
        }
        kept_bytes = kept_bytes.saturating_add(size);
        kept.push_back((size, row));
    }
    let total = kept.len() as u64;
    // Reaching the row cap exactly cannot be told from a cut at it: the
    // driver was asked for no more than the cap.
    let truncated = cut
        .or_else(|| (total >= u64::from(MAX_RETAINED_ROWS)).then_some(TruncatedBy::Rows))
        .or_else(|| {
            results
                .primary
                .rows_truncated
                .then_some(TruncatedBy::Driver)
        });

    let page = take_page(&mut kept, page_size);
    let page_rows = page.len() as u32;
    results.primary.result.rows = page.into_iter().map(|(_, row)| row).collect();
    results.primary.rows_truncated = truncated.is_some();

    // Only the first set pages; the others are cut to the page size and say
    // so, instead of growing the frame past what a page may hold.
    for additional in &mut results.additional {
        if additional.result.rows.len() > page_size as usize {
            additional.result.rows.truncate(page_size as usize);
            additional.rows_truncated = true;
        }
    }
    Split {
        rest: kept,
        page_rows,
        total,
        truncated,
    }
}

impl OperatorServer {
    /// Cuts a statement's results into their first page, keeping the rest
    /// behind a cursor when the session and the daemon have room for it.
    pub(super) fn page_first_results(
        &self,
        session: &OperatorSession,
        results: &mut QueryResultSetsDto,
        page_size: u32,
    ) -> PageInfo {
        let split = split_first_page(results, page_size);
        let mut info = PageInfo {
            page_size,
            rows_in_page: split.page_rows,
            rows_before: 0,
            rows_retained: split.total,
            truncated_at_hard_cap: split.truncated.is_some(),
            truncated_by: split.truncated,
            next_cursor: None,
            cursor_unavailable: None,
        };
        if split.rest.is_empty() {
            return info;
        }

        let now = Instant::now();
        // Reserved before the session's store is locked: making room sweeps
        // every session's store, this one included.
        let bytes: usize = split.rest.iter().map(|(size, _)| *size).sum();
        let Some(reservation) = self.reserve_retained(session.owner, bytes, now) else {
            info.cursor_unavailable = Some("memory_budget".to_string());
            return info;
        };
        let mut store = lock_or_recover(&session.cursors);
        store.sweep(now);
        if store.cursors.len() >= MAX_CURSORS_PER_SESSION {
            info.cursor_unavailable = Some("too_many_cursors".to_string());
            return info;
        }
        let Some(token) = random_token() else {
            info.cursor_unavailable = Some("internal".to_string());
            return info;
        };
        store.cursors.insert(
            token.clone(),
            RetainedResult {
                rows: split.rest,
                offset: u64::from(split.page_rows),
                total: split.total,
                truncated: split.truncated,
                page_size,
                expires_at: now + self.cursor_ttl,
                reservation,
            },
        );
        info.next_cursor = Some(token);
        info
    }

    /// Reserves `bytes` for `connection`. When the daemon's budget or the connection's share
    /// has no room, the cursors that expired in any session are dropped first
    /// (an idle session never pages again to sweep its own), then it asks once
    /// more.
    fn reserve_retained(&self, connection: u64, bytes: usize, now: Instant) -> Option<Reservation> {
        if let Some(reservation) = self.retained_budget.try_reserve(connection, bytes) {
            return Some(reservation);
        }
        let sessions: Vec<Arc<OperatorSession>> =
            lock_or_recover(&self.sessions).values().cloned().collect();
        for session in sessions {
            lock_or_recover(&session.cursors).sweep(now);
        }
        self.retained_budget.try_reserve(connection, bytes)
    }

    /// Serves one later page, spending the cursor and issuing the next.
    pub(super) fn fetch_page(
        &self,
        connection_id: u64,
        session_id: &str,
        cursor: &str,
    ) -> Result<(Vec<Row>, PageInfo), ChannelError> {
        let session = self.session_of(connection_id, session_id)?;
        let now = Instant::now();
        let mut store = lock_or_recover(&session.cursors);
        store.sweep(now);
        let Some(mut result) = store.cursors.remove(cursor) else {
            return Err(ChannelError::new(
                error_code::CURSOR_NOT_FOUND,
                "no such cursor on this session: it was already used, expired, or dropped by \
                 the session's next statement",
            ));
        };

        let page = take_page(&mut result.rows, result.page_size);
        let released: usize = page.iter().map(|(size, _)| *size).sum();
        result.reservation.shrink(released);
        let rows_before = result.offset;
        result.offset += page.len() as u64;
        let mut info = PageInfo {
            page_size: result.page_size,
            rows_in_page: page.len() as u32,
            rows_before,
            rows_retained: result.total,
            truncated_at_hard_cap: result.truncated.is_some(),
            truncated_by: result.truncated,
            next_cursor: None,
            cursor_unavailable: None,
        };
        if !result.rows.is_empty() {
            let token = random_token().ok_or_else(|| {
                ChannelError::new(
                    error_code::INTERNAL,
                    "cannot draw a cursor; the result was dropped",
                )
            })?;
            result.expires_at = now + self.cursor_ttl;
            store.cursors.insert(token.clone(), result);
            info.next_cursor = Some(token);
        }
        Ok((page.into_iter().map(|(_, row)| row).collect(), info))
    }
}
