use std::collections::HashMap;
use std::hash::Hash;
use std::time::Instant;

use crate::tokens::Motion;

/// Remembers when each key of a virtualized list was first rendered, so a row
/// animates its entrance once and not again when scrolled back into view.
pub struct FirstSeen<K> {
    seen: HashMap<K, Instant>,
}

impl<K: Eq + Hash> FirstSeen<K> {
    pub fn new() -> Self {
        Self {
            seen: HashMap::new(),
        }
    }

    /// Records the first sighting of `key` and reports whether it is still
    /// inside [`Motion::FIRST_SEEN_WINDOW`] of it.
    pub fn is_entering(&mut self, key: K, now: Instant) -> bool {
        let first = *self.seen.entry(key).or_insert(now);
        now.saturating_duration_since(first) < Motion::FIRST_SEEN_WINDOW
    }

    /// Forgets every key `keep` rejects, so a row that returns enters again.
    pub fn retain(&mut self, mut keep: impl FnMut(&K) -> bool) {
        self.seen.retain(|key, _| keep(key));
    }

    pub fn clear(&mut self) {
        self.seen.clear();
    }
}

impl<K: Eq + Hash> Default for FirstSeen<K> {
    fn default() -> Self {
        Self::new()
    }
}
