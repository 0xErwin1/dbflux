//! How much one pull may ask, keep and take.

use std::time::{Duration, Instant};

use dbflux_sync_protocol::{Commit, IdentityEntry, IdentityOp, SpaceEntry};

/// Which bound stopped a pull. One pull asks for at most 10 000 pages, holds at
/// most 1 GiB of messages by its own estimate, and starts no page after an hour.
/// A space at every limit of a server fits. Nothing is stored past a bound: a
/// copy is loaded whole, so what one pull cannot hold a copy could not either.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bound {
    Requests,
    Bytes,
    Time,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Budget {
    /// Pages asked for.
    pub(crate) requests: u64,
    /// Estimated memory of the messages held until they are stored.
    pub(crate) bytes: u64,
    pub(crate) time: Duration,
}

impl Default for Budget {
    fn default() -> Self {
        Self {
            requests: 10_000,
            bytes: 1 << 30,
            time: Duration::from_secs(3600),
        }
    }
}

/// What a pull has used of its budget so far.
pub(crate) struct Meter {
    budget: Budget,
    started: Instant,
    requests: u64,
    bytes: u64,
}

impl Meter {
    pub(crate) fn new(budget: Budget) -> Self {
        Self {
            budget,
            started: Instant::now(),
            requests: 0,
            bytes: 0,
        }
    }

    /// Before a page is asked for.
    pub(crate) fn ask(&mut self) -> Result<(), Bound> {
        if self.started.elapsed() >= self.budget.time {
            return Err(Bound::Time);
        }
        if self.requests >= self.budget.requests {
            return Err(Bound::Requests);
        }

        self.requests += 1;
        Ok(())
    }

    /// Before the messages of a page are verified and held.
    pub(crate) fn hold<T: Weighed>(&mut self, page: &[T]) -> Result<(), Bound> {
        self.hold_bytes(page.iter().map(Weighed::weight).sum())
    }

    pub(crate) fn hold_bytes(&mut self, bytes: u64) -> Result<(), Bound> {
        self.bytes += bytes;

        if self.bytes > self.budget.bytes {
            return Err(Bound::Bytes);
        }

        Ok(())
    }
}

/// A message of a chain, with about what it takes in memory.
pub(crate) trait Weighed {
    fn seq(&self) -> u64;
    fn weight(&self) -> u64;
}

impl Weighed for IdentityEntry {
    fn seq(&self) -> u64 {
        self.seq
    }

    fn weight(&self) -> u64 {
        let cutoffs = match &self.op {
            IdentityOp::RevokeDevice { cutoffs, .. } => cutoffs.len() as u64,
            _ => 0,
        };

        256 + 128 * cutoffs
    }
}

impl Weighed for SpaceEntry {
    fn seq(&self) -> u64 {
        self.seq
    }

    fn weight(&self) -> u64 {
        256
    }
}

impl Weighed for Commit {
    fn seq(&self) -> u64 {
        self.seq
    }

    fn weight(&self) -> u64 {
        256 + 64 * self.records.len() as u64
    }
}
