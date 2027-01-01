//! Bounded auditing of refused agent connections (C2', C11).
//!
//! A peer the identity map does not know is refused and audited, which is the
//! point. A peer that retries in a loop, or an agent user whose session keeps
//! reconnecting with a stale uid, would otherwise write an audit row per attempt
//! and grow the audit table without bound — the refusal itself is cheap, the row
//! is not.
//!
//! Each uid therefore gets an allowance of rows per window. Refusals past the
//! allowance are counted, and when the window closes one aggregated row says how
//! many were suppressed, so the operator still sees the shape of the loop without
//! the log becoming one.
//!
//! The window closes lazily: the aggregated row is written by the first refusal of
//! the next window, or by the flush the accept loop runs when it stops. That needs
//! no timer per connection, and a daemon that exits still reports what it
//! suppressed instead of dropping the count with the process.

use std::collections::HashMap;
use std::time::{Duration, Instant, SystemTime};

/// Rows one uid may write per window for one refusal reason.
pub(crate) const REFUSAL_AUDIT_ROWS_PER_WINDOW: usize = 5;
/// How long an allowance lasts.
pub(crate) const REFUSAL_AUDIT_WINDOW: Duration = Duration::from_secs(60);

/// What to write for one refusal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RefusalRecord {
    /// Write this refusal's own row.
    Row,
    /// Past the allowance: only count it.
    Suppressed,
    /// The previous window closed with suppressed refusals; write one aggregate
    /// per link identity for them, then this refusal's own row.
    RowAndSuppressed(Vec<RefusalWindowClosed>),
}

/// A window the audit stopped writing refusal rows for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RefusalWindowClosed {
    pub suppressed: usize,
    pub opened_at: SystemTime,
    pub closed_at: SystemTime,
    /// The trusted client when this count came through an operator link.
    pub operator_link: Option<String>,
}

/// Suppressed refusals still unsaid when the accept loop stops.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SuppressedRefusals {
    pub uid: u32,
    pub reason: &'static str,
    pub closed: RefusalWindowClosed,
}

/// The refusal audit's per-uid, per-reason allowance.
#[derive(Debug)]
pub(crate) struct RefusalAudit {
    max_rows: usize,
    window: Duration,
    windows: HashMap<(u32, &'static str), RefusalWindow>,
}

#[derive(Debug)]
struct RefusalWindow {
    opened: Instant,
    /// When the window opened on the wall clock, so the aggregated row can say
    /// which period it covers.
    opened_at: SystemTime,
    rows: usize,
    /// Suppressed counts split by link client (`None` on the agent socket), so
    /// different clients stay distinguishable while rows share the uid allowance.
    suppressed: HashMap<Option<String>, usize>,
}

impl RefusalAudit {
    pub(crate) fn new(max_rows: usize, window: Duration) -> Self {
        Self {
            max_rows,
            window,
            windows: HashMap::new(),
        }
    }

    /// The allowance the daemon runs with.
    pub(crate) fn production() -> Self {
        Self::new(REFUSAL_AUDIT_ROWS_PER_WINDOW, REFUSAL_AUDIT_WINDOW)
    }

    /// Decides what to write for one refusal of `uid` for `reason` at `now`,
    /// with the link client when it came through an operator link.
    pub(crate) fn decide_scoped(
        &mut self,
        uid: u32,
        reason: &'static str,
        operator_link: Option<&str>,
        now: Instant,
    ) -> RefusalRecord {
        let max_rows = self.max_rows;
        let window = self.window;
        let entry = self
            .windows
            .entry((uid, reason))
            .or_insert_with(|| RefusalWindow {
                opened: now,
                opened_at: SystemTime::now(),
                rows: 0,
                suppressed: HashMap::new(),
            });

        if now >= entry.opened + window {
            let opened_at = entry.opened_at;
            let closed_at = opened_at + now.duration_since(entry.opened);
            let suppressed = std::mem::take(&mut entry.suppressed);
            let mut closed: Vec<RefusalWindowClosed> = suppressed
                .into_iter()
                .filter(|(_, count)| *count > 0)
                .map(|(operator_link, count)| RefusalWindowClosed {
                    suppressed: count,
                    opened_at,
                    closed_at,
                    operator_link,
                })
                .collect();
            closed.sort_by(|left, right| left.operator_link.cmp(&right.operator_link));
            entry.opened = now;
            entry.opened_at = SystemTime::now();
            entry.rows = 1;
            return if closed.is_empty() {
                RefusalRecord::Row
            } else {
                RefusalRecord::RowAndSuppressed(closed)
            };
        }

        if entry.rows < max_rows {
            entry.rows += 1;
            RefusalRecord::Row
        } else {
            *entry
                .suppressed
                .entry(operator_link.map(str::to_string))
                .or_insert(0) += 1;
            RefusalRecord::Suppressed
        }
    }

    /// Decides for the agent socket, with no link identity.
    pub(crate) fn decide(&mut self, uid: u32, reason: &'static str, now: Instant) -> RefusalRecord {
        self.decide_scoped(uid, reason, None, now)
    }

    /// The suppressed counts that have not been reported yet, clearing them.
    ///
    /// Called when the accept loop stops: without it, the last window's counted
    /// refusals would never reach the audit log, because the aggregated row is
    /// written by the first refusal of the next window.
    pub(crate) fn flush(&mut self) -> Vec<SuppressedRefusals> {
        let mut flushed = Vec::new();
        for ((uid, reason), window) in self.windows.iter_mut() {
            let suppressed = std::mem::take(&mut window.suppressed);
            let closed_at = window.opened_at + window.opened.elapsed();
            for (operator_link, count) in suppressed {
                if count == 0 {
                    continue;
                }
                flushed.push(SuppressedRefusals {
                    uid: *uid,
                    reason,
                    closed: RefusalWindowClosed {
                        suppressed: count,
                        opened_at: window.opened_at,
                        closed_at,
                        operator_link,
                    },
                });
            }
        }
        flushed.sort_by(|left, right| {
            left.uid
                .cmp(&right.uid)
                .then(left.reason.cmp(right.reason))
                .then(left.closed.operator_link.cmp(&right.closed.operator_link))
        });
        flushed
    }
}
