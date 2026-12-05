//! `SnippetManager` — SQLite-backed manager for code snippets.
//!
//! Wraps `SnippetRepo` from `dbflux_storage` and caches the full snippet list.
//! In production the repository is only called off the foreground, through
//! [`crate::snippets`]: the cache is warmed once after startup and every write
//! comes back with the fresh list. [`Self::all`] and
//! [`Self::snippets_for_language`] read the cache and never the repository; a
//! cache that is not loaded yet reads as empty.
//!
//! Every background operation takes a sequence number when it is requested
//! and a [`WriteTurn`], so the repository sees them in that order. The list
//! an operation read describes the repository right after it, and the cache
//! only moves forward: a list older than the one it holds is dropped. That is
//! how a warm-up that lands after a newer write cannot lose it, and a late
//! write cannot undo a newer list.
//!
//! The synchronous methods (`load`, `create`, `update`, `delete`) call the
//! repository on the caller's thread and have no production caller; they stay
//! for tests. A synchronous write that committed succeeds even when the
//! re-read of the list fails: the cache is then marked not loaded and the next
//! read request retries.

use std::sync::Arc;

use dbflux_storage::{SnippetDraft, SnippetError, SnippetRecord, SnippetRepo};

use crate::write_turn::{WriteQueue, WriteTurn};

/// A place in the line of background operations: the turn to wait for before
/// the repository call, and the sequence number the result is applied under.
pub struct Operation {
    pub turn: WriteTurn,
    pub sequence: u64,
}

/// Where the cache stands. `Cold` is "never requested" (the startup hook asks
/// for it); only a `Failed` one is retried when a snippet list is read.
/// `Done` means the cache holds a list read from the repository.
#[derive(Clone, Copy, PartialEq, Eq)]
enum WarmUp {
    Cold,
    InFlight,
    Failed,
    Done,
}

/// Code snippets of every language.
pub struct SnippetManager {
    repo: Arc<SnippetRepo>,
    cache: Vec<SnippetRecord>,
    applied_sequence: u64,
    next_sequence: u64,
    write_queue: WriteQueue,
    warm_up: WarmUp,
}

impl SnippetManager {
    pub fn new(repo: Arc<SnippetRepo>) -> Self {
        Self {
            repo,
            cache: Vec::new(),
            applied_sequence: 0,
            next_sequence: 0,
            write_queue: WriteQueue::default(),
            warm_up: WarmUp::Cold,
        }
    }

    /// A clone of the repository handle, for a step that runs off the
    /// foreground.
    pub fn repo(&self) -> Arc<SnippetRepo> {
        Arc::clone(&self.repo)
    }

    /// Takes the next place in the line of background operations.
    pub fn next_operation(&mut self) -> Operation {
        self.next_sequence += 1;

        Operation {
            turn: self.write_queue.next_turn(),
            sequence: self.next_sequence,
        }
    }

    /// Whether the cache holds a list read from the repository.
    pub fn is_loaded(&self) -> bool {
        self.warm_up == WarmUp::Done
    }

    /// Whether the last attempt to load the cache failed and none is in
    /// flight.
    pub fn needs_warm_up(&self) -> bool {
        self.warm_up == WarmUp::Failed
    }

    /// The place for a warm-up, or `None` while one is in flight or the
    /// cache is already loaded.
    pub fn next_warm_up(&mut self) -> Option<Operation> {
        if matches!(self.warm_up, WarmUp::InFlight | WarmUp::Done) {
            return None;
        }
        self.warm_up = WarmUp::InFlight;

        Some(self.next_operation())
    }

    /// The warm-up failed: the next read request starts a new one. Returns
    /// whether that left the cache not loaded; a newer operation may already
    /// have loaded it.
    pub fn warm_up_failed(&mut self) -> bool {
        if self.warm_up == WarmUp::InFlight {
            self.warm_up = WarmUp::Failed;

            return true;
        }

        false
    }

    /// Adopts `rows` as the cache unless it already holds a list from a later
    /// operation. Returns whether it was adopted.
    pub fn apply_rows(&mut self, sequence: u64, rows: Vec<SnippetRecord>) -> bool {
        if self.applied_sequence >= sequence {
            return false;
        }

        self.applied_sequence = sequence;
        self.cache = rows;
        self.warm_up = WarmUp::Done;

        true
    }

    /// Marks the cache as not loaded after a committed write whose re-read
    /// failed: it reads as empty until a warm-up fills it. Ignored when the
    /// cache already holds a list from a later operation.
    pub fn mark_unloaded(&mut self, sequence: u64) -> bool {
        if self.applied_sequence >= sequence {
            return false;
        }

        self.applied_sequence = sequence;
        self.cache.clear();
        self.warm_up = WarmUp::Failed;

        true
    }

    /// Every snippet, ordered by language then prefix, from the cache only.
    /// Empty while the cache is not loaded.
    pub fn all(&self) -> Vec<SnippetRecord> {
        self.cache.clone()
    }

    /// The snippets of one language, ordered by prefix, from the cache only.
    /// Empty while the cache is not loaded.
    pub fn snippets_for_language(&self, language: &str) -> Vec<SnippetRecord> {
        let language = language.trim().to_lowercase();

        self.cache
            .iter()
            .filter(|snippet| snippet.language == language)
            .cloned()
            .collect()
    }

    /// Reads the list from the repository on the caller's thread. Production
    /// code warms the cache through [`crate::snippets::warm`] instead.
    pub fn load(&mut self) -> Result<(), SnippetError> {
        self.next_sequence += 1;
        let sequence = self.next_sequence;
        let rows = self.repo.list_all()?;
        self.apply_rows(sequence, rows);

        Ok(())
    }

    pub fn create(&mut self, draft: &SnippetDraft) -> Result<SnippetRecord, SnippetError> {
        let record = self.repo.insert(draft)?;
        self.reload_after_write();

        Ok(record)
    }

    pub fn update(
        &mut self,
        id: &str,
        draft: &SnippetDraft,
    ) -> Result<SnippetRecord, SnippetError> {
        let record = self.repo.update(id, draft)?;
        self.reload_after_write();

        Ok(record)
    }

    /// Deletes snippet `id`. Returns whether it existed.
    pub fn delete(&mut self, id: &str) -> Result<bool, SnippetError> {
        let deleted = self.repo.delete(id)?;
        self.reload_after_write();

        Ok(deleted)
    }

    /// Rebuilds the cache after a committed write. On failure the cache is
    /// marked not loaded, so the next read request asks the repository again.
    fn reload_after_write(&mut self) {
        self.next_sequence += 1;
        let sequence = self.next_sequence;

        match self.repo.list_all() {
            Ok(rows) => {
                self.apply_rows(sequence, rows);
            }
            Err(error) => {
                log::warn!("snippets could not be reloaded after a write: {error}");
                self.mark_unloaded(sequence);
            }
        }
    }
}

#[cfg(test)]
mod tests;
