//! The operator channel's allowances (C11): how many sessions one connection
//! and one uid may hold open, and how fast one uid may send requests.
//!
//! The statement admission cap and the per-uid connection cap live beside the
//! things they bound; these are the two the protocol's own objects need: a
//! session is a registry entry nobody else limits, and a request is work the
//! connection cap alone does not bound.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use dbflux_ipc::daemon_socket::OperatorOp;

/// How many sessions one protocol connection may hold open at once.
///
/// A session is a cursor, not a connection: a desktop that works on a few
/// profiles at a time needs a handful, so eight is generous for one person and
/// small for a loop that opens sessions without closing them.
pub const MAX_SESSIONS_PER_CONNECTION: usize = 8;

/// How many sessions one operator uid may hold open across all of its
/// connections.
pub const MAX_SESSIONS_PER_UID: usize = 16;

/// The most requests one uid can send in a burst: the token bucket's
/// capacity. A fresh bucket is full, so a desktop that loads its profiles and
/// opens a few sessions in one go is never limited.
pub const REQUEST_BURST: u32 = 100;

/// How many requests per second a uid's bucket refills with once the burst is
/// spent: the sustained rate one operator may keep up.
pub const REQUESTS_PER_SECOND: u32 = 50;

/// The most cancels one uid can send in a burst, drawn from a bucket of their
/// own so ordinary traffic cannot starve the request that stops a statement.
pub const CANCEL_BURST: u32 = 10;

/// How many cancels per second the cancel bucket refills with.
pub const CANCELS_PER_SECOND: u32 = 5;

/// One uid's tokens and when they were last topped up.
#[derive(Debug)]
struct Bucket {
    tokens: f64,
    refilled_at: Instant,
}

/// A token bucket per operator uid: every request takes one token, the bucket
/// refills at a fixed rate up to its capacity, and an empty bucket refuses.
#[derive(Debug)]
pub(super) struct RequestRates {
    capacity: f64,
    per_second: f64,
    buckets: HashMap<u32, Bucket>,
}

impl RequestRates {
    pub(super) fn new(capacity: u32, per_second: u32) -> Self {
        Self {
            capacity: f64::from(capacity),
            per_second: f64::from(per_second),
            buckets: HashMap::new(),
        }
    }

    /// The limit the operator socket runs with.
    pub(super) fn production() -> Self {
        Self::new(REQUEST_BURST, REQUESTS_PER_SECOND)
    }

    /// Takes one token for `uid` at `now`, or reports that the bucket is
    /// empty.
    pub(super) fn try_take(&mut self, uid: u32, now: Instant) -> bool {
        let capacity = self.capacity;
        let per_second = self.per_second;
        let bucket = self.buckets.entry(uid).or_insert(Bucket {
            tokens: capacity,
            refilled_at: now,
        });
        let elapsed = now.saturating_duration_since(bucket.refilled_at);
        bucket.tokens = (bucket.tokens + elapsed.as_secs_f64() * per_second).min(capacity);
        bucket.refilled_at = now;
        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            true
        } else {
            false
        }
    }

    /// How long until `uid` has a token again, for the refusal's message.
    pub(super) fn retry_after(&self, uid: u32) -> Duration {
        let tokens = self.buckets.get(&uid).map_or(0.0, |bucket| bucket.tokens);
        let missing = (1.0 - tokens).max(0.0);
        Duration::from_secs_f64(missing / self.per_second.max(1.0))
    }
}

/// Which allowance a request draws on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RequestKind {
    Ordinary,
    Cancel,
}

impl RequestKind {
    pub(super) fn of(op: &OperatorOp) -> Self {
        match op {
            OperatorOp::CancelStatement { .. }
            | OperatorOp::CancelSsoLogin { .. }
            | OperatorOp::CancelProfileTest { .. } => Self::Cancel,
            OperatorOp::DriverRequest { body, .. } if super::tunnel::is_control(body) => {
                Self::Cancel
            }
            _ => Self::Ordinary,
        }
    }
}

/// The request allowances of every uid: the ordinary bucket, and a separate
/// small one for cancels, so a uid that drained the first can still stop the
/// statement it is running.
#[derive(Debug)]
pub(super) struct UidRates {
    ordinary: RequestRates,
    cancel: RequestRates,
}

impl UidRates {
    pub(super) fn new(ordinary: RequestRates, cancel: RequestRates) -> Self {
        Self { ordinary, cancel }
    }

    /// The limits the operator socket runs with.
    pub(super) fn production() -> Self {
        Self::new(
            RequestRates::production(),
            RequestRates::new(CANCEL_BURST, CANCELS_PER_SECOND),
        )
    }

    pub(super) fn try_take(&mut self, uid: u32, kind: RequestKind, now: Instant) -> bool {
        self.rates_of(kind).try_take(uid, now)
    }

    pub(super) fn retry_after(&mut self, uid: u32, kind: RequestKind) -> Duration {
        self.rates_of(kind).retry_after(uid)
    }

    fn rates_of(&mut self, kind: RequestKind) -> &mut RequestRates {
        match kind {
            RequestKind::Ordinary => &mut self.ordinary,
            RequestKind::Cancel => &mut self.cancel,
        }
    }
}

/// The wait a refusal advertises, in whole milliseconds rounded up so a retry
/// after it finds its token, and never zero.
pub(super) fn retry_millis(wait: Duration) -> u128 {
    wait.as_nanos().div_ceil(1_000_000).max(1)
}
