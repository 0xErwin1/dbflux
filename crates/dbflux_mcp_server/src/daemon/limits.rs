//! The per-uid connection cap (C11).
//!
//! One agent user must not be able to hold every connection slot: a runaway
//! client, or an agent that retries in a loop, would otherwise lock the other
//! users out of the daemon. The cap counts accepted connections per uid and
//! refuses the next one; the slot is handed back when the connection ends,
//! including when its task fails or is cancelled.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Live connections per uid, with the cap they are counted against.
#[derive(Debug, Clone)]
pub struct ConnectionBudget {
    max_connections_per_uid: usize,
    live: Arc<Mutex<HashMap<u32, usize>>>,
}

impl ConnectionBudget {
    pub fn new(max_connections_per_uid: usize) -> Self {
        Self {
            max_connections_per_uid,
            live: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Takes one connection slot for `uid`, or `None` when the uid is at its cap.
    ///
    /// The returned slot is the only thing that returns it, so a connection that
    /// is dropped by any path gives its slot back exactly once.
    pub fn acquire(&self, uid: u32) -> Option<ConnectionSlot> {
        let mut live = match self.live.lock() {
            Ok(live) => live,
            Err(poisoned) => poisoned.into_inner(),
        };
        let count = live.entry(uid).or_insert(0);
        if *count >= self.max_connections_per_uid {
            return None;
        }
        *count += 1;
        Some(ConnectionSlot {
            uid,
            live: Arc::clone(&self.live),
        })
    }
}

/// One accepted connection's claim on its uid's budget.
#[derive(Debug)]
pub struct ConnectionSlot {
    uid: u32,
    live: Arc<Mutex<HashMap<u32, usize>>>,
}

impl Drop for ConnectionSlot {
    fn drop(&mut self) {
        let mut live = match self.live.lock() {
            Ok(live) => live,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Some(count) = live.get_mut(&self.uid) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                live.remove(&self.uid);
            }
        }
    }
}
