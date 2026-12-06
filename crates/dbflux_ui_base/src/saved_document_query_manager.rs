//! `SavedDocumentQueryManager` — SQLite-backed manager for queries saved from
//! the document query builder.
//!
//! Wraps `DocumentQueryRepo` from `dbflux_storage` and caches the list of each
//! collection scope for synchronous reads. In production the repository is
//! only called off the foreground, through [`crate::saved_document_queries`]:
//! the cache is warmed after startup, a failed warm-up is retried when a list
//! is asked for, and every write comes back with the fresh list of its scope. [`Self::cached`] reads the cache and never the
//! repository; a scope that is not loaded yet reads as empty.
//!
//! Every background operation takes a sequence number when it is requested
//! and a [`WriteTurn`], so the repository sees them in that order. The list
//! an operation read describes the repository right after it, and a scope's
//! cache only moves forward: a list older than the one it holds is dropped.
//! That is how a warm-up that lands after a newer write cannot lose it, and a
//! late write cannot undo a newer list.
//!
//! The synchronous methods (`list`, `load`, `save`, `delete`) call the
//! repository on the caller's thread and have no production caller; they stay
//! for tests.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use dbflux_core::DocumentQuerySpec;
use dbflux_storage::error::StorageError;
use dbflux_storage::{
    DocumentQueryRepo, DocumentQueryScope, SavedDocumentQuery, SavedDocumentQuerySummary,
};

use crate::write_turn::{WriteQueue, WriteTurn};

/// A place in the line of background operations: the turn to wait for before
/// the repository call, and the sequence number the result is applied under.
pub struct Operation {
    pub turn: WriteTurn,
    pub sequence: u64,
}

/// The name a saved document query is stored under: trimmed, never empty.
pub fn validated_name(name: &str) -> Result<&str, StorageError> {
    let name = name.trim();
    if name.is_empty() {
        return Err(StorageError::Data(
            "a saved document query needs a name".to_string(),
        ));
    }

    Ok(name)
}

/// Where the warm-up stands. `Cold` is "never requested" (the startup hook
/// asks for it); only a `Failed` one is retried when a saved list is asked
/// for.
#[derive(Clone, Copy, PartialEq, Eq)]
enum WarmUp {
    Cold,
    InFlight,
    Failed,
    Done,
}

/// Saved document queries, listed per collection.
pub struct SavedDocumentQueryManager {
    repo: Arc<DocumentQueryRepo>,
    cache: HashMap<DocumentQueryScope, Vec<SavedDocumentQuerySummary>>,
    applied_sequence: HashMap<DocumentQueryScope, u64>,
    next_sequence: u64,
    write_queue: WriteQueue,
    warm_up: WarmUp,
    /// Scopes whose list is unknown because a committed write could not
    /// re-read it. The flag says a re-read of the scope is in flight.
    unloaded: HashMap<DocumentQueryScope, bool>,
}

impl SavedDocumentQueryManager {
    pub fn new(repo: Arc<DocumentQueryRepo>) -> Self {
        Self {
            repo,
            cache: HashMap::new(),
            applied_sequence: HashMap::new(),
            next_sequence: 0,
            write_queue: WriteQueue::default(),
            warm_up: WarmUp::Cold,
            unloaded: HashMap::new(),
        }
    }

    /// A clone of the repository handle, for a step that runs off the
    /// foreground.
    pub fn repo(&self) -> Arc<DocumentQueryRepo> {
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

    /// Whether the last warm-up failed and none is in flight.
    pub fn needs_warm_up(&self) -> bool {
        self.warm_up == WarmUp::Failed
    }

    /// The place for a warm-up, or `None` while one is in flight or the
    /// cache is already warmed.
    pub fn next_warm_up(&mut self) -> Option<Operation> {
        if matches!(self.warm_up, WarmUp::InFlight | WarmUp::Done) {
            return None;
        }
        self.warm_up = WarmUp::InFlight;

        Some(self.next_operation())
    }

    /// The warm-up failed: the next request for a saved list starts a new one.
    pub fn warm_up_failed(&mut self) {
        if self.warm_up == WarmUp::InFlight {
            self.warm_up = WarmUp::Failed;
        }
    }

    /// Marks `scope` as not loaded after a committed write whose re-read
    /// failed: it reads as empty until [`Self::next_scope_reload`] fills it.
    /// Ignored when the scope already holds a list from a later operation.
    pub fn mark_unloaded(&mut self, sequence: u64, scope: &DocumentQueryScope) -> bool {
        let applied = self.applied_sequence.get(scope).copied().unwrap_or(0);
        if applied >= sequence {
            return false;
        }

        self.applied_sequence.insert(scope.clone(), sequence);
        self.cache.remove(scope);
        // A re-read of this scope may already be running: keep its flag so a
        // second one is not started beside it.
        self.unloaded.entry(scope.clone()).or_insert(false);

        true
    }

    /// The place for a re-read of `scope`, or `None` when the scope is loaded
    /// or a re-read of it is already in flight.
    pub fn next_scope_reload(&mut self, scope: &DocumentQueryScope) -> Option<Operation> {
        let in_flight = self.unloaded.get_mut(scope)?;
        if std::mem::replace(in_flight, true) {
            return None;
        }

        Some(self.next_operation())
    }

    /// The re-read of `scope` failed: the next request may start another.
    pub fn scope_reload_failed(&mut self, scope: &DocumentQueryScope) {
        if let Some(in_flight) = self.unloaded.get_mut(scope) {
            *in_flight = false;
        }
    }

    /// Saved queries of `scope`, most recently saved first, from the cache
    /// only. Empty while the scope is not loaded.
    pub fn cached(&self, scope: &DocumentQueryScope) -> Vec<SavedDocumentQuerySummary> {
        self.cache.get(scope).cloned().unwrap_or_default()
    }

    /// Adopts `rows` as the list of `scope` unless the scope already holds a
    /// list from a later operation. Returns whether it was adopted.
    pub fn apply_scope(
        &mut self,
        sequence: u64,
        scope: &DocumentQueryScope,
        rows: Vec<SavedDocumentQuerySummary>,
    ) -> bool {
        let applied = self.applied_sequence.get(scope).copied().unwrap_or(0);
        if applied >= sequence {
            return false;
        }

        self.applied_sequence.insert(scope.clone(), sequence);
        self.cache.insert(scope.clone(), rows);
        self.unloaded.remove(scope);

        true
    }

    /// Adopts the rows of every collection, read in one go, under the
    /// warm-up's sequence number. A cached scope the rows do not mention was
    /// emptied, so it becomes empty, unless a later operation already
    /// updated it.
    pub fn apply_warm_up(&mut self, sequence: u64, rows: Vec<SavedDocumentQuerySummary>) {
        let mut by_scope: HashMap<DocumentQueryScope, Vec<SavedDocumentQuerySummary>> =
            HashMap::new();
        for row in rows {
            by_scope.entry(row.scope.clone()).or_default().push(row);
        }

        let known: HashSet<DocumentQueryScope> = self
            .cache
            .keys()
            .chain(self.unloaded.keys())
            .cloned()
            .collect();
        for scope in known {
            by_scope.entry(scope).or_default();
        }

        for (scope, rows) in by_scope {
            self.apply_scope(sequence, &scope, rows);
        }
        self.warm_up = WarmUp::Done;
    }

    /// Saved queries of `scope`, most recently saved first. Read from the
    /// repository on the caller's thread the first time, from the cache
    /// afterwards. Production code reads [`Self::cached`] instead.
    pub fn list(
        &mut self,
        scope: &DocumentQueryScope,
    ) -> Result<Vec<SavedDocumentQuerySummary>, StorageError> {
        if let Some(cached) = self.cache.get(scope) {
            return Ok(cached.clone());
        }

        let rows = self.repo.list_for_scope(scope)?;
        self.cache.insert(scope.clone(), rows.clone());

        Ok(rows)
    }

    /// The saved query `id` of `scope` with its spec, or `None` when it no
    /// longer exists there.
    pub fn load(
        &self,
        id: &str,
        scope: &DocumentQueryScope,
    ) -> Result<Option<SavedDocumentQuery>, StorageError> {
        self.repo.get(id, scope)
    }

    /// Saves `spec` as `name` in `scope`, replacing a query of that name.
    /// The name is trimmed and must not be empty.
    pub fn save(
        &mut self,
        scope: &DocumentQueryScope,
        name: &str,
        spec: &DocumentQuerySpec,
    ) -> Result<SavedDocumentQuerySummary, StorageError> {
        let name = validated_name(name)?;

        let summary = self.repo.upsert_by_name(scope, name, spec)?;
        self.reload_after_write(scope);

        Ok(summary)
    }

    /// Deletes the saved query `id` of `scope`. Returns whether it existed.
    pub fn delete(&mut self, id: &str, scope: &DocumentQueryScope) -> Result<bool, StorageError> {
        let deleted = self.repo.delete(id, scope)?;
        self.reload_after_write(scope);

        Ok(deleted)
    }

    /// Rebuilds the cache of `scope` after a committed write. On failure the
    /// scope stays uncached, so the next `list` reads the repository again.
    fn reload_after_write(&mut self, scope: &DocumentQueryScope) {
        self.next_sequence += 1;
        let sequence = self.next_sequence;
        self.cache.remove(scope);
        self.applied_sequence.remove(scope);

        match self.repo.list_for_scope(scope) {
            Ok(rows) => {
                self.apply_scope(sequence, scope, rows);
            }
            Err(error) => log::warn!(
                "saved document queries of {}.{} could not be reloaded after a write: {error}",
                scope.database,
                scope.collection
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

    use super::*;
    use dbflux_core::DocumentQueryMode;
    use dbflux_storage::bootstrap::StorageRuntime;
    use dbflux_storage::test_support;

    fn manager() -> SavedDocumentQueryManager {
        manager_and_runtime().0
    }

    fn manager_and_runtime() -> (SavedDocumentQueryManager, StorageRuntime) {
        let runtime = StorageRuntime::in_memory().expect("runtime");
        let repositories = runtime.shared_repositories().expect("repositories");
        let manager = SavedDocumentQueryManager::new(Arc::new(repositories.document_queries));
        (manager, runtime)
    }

    fn scope() -> DocumentQueryScope {
        DocumentQueryScope::new("profile-1", "shop", "orders")
    }

    fn spec(limit: u64) -> DocumentQuerySpec {
        DocumentQuerySpec {
            limit: Some(limit),
            ..DocumentQuerySpec::default()
        }
    }

    #[test]
    fn a_save_shows_in_the_list_of_its_scope_only() {
        let mut manager = manager();
        assert!(manager.list(&scope()).unwrap().is_empty());

        manager.save(&scope(), "  recent  ", &spec(10)).unwrap();

        let list = manager.list(&scope()).unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].name, "recent", "the name is trimmed");
        assert_eq!(list[0].mode, DocumentQueryMode::Find);

        let elsewhere = DocumentQueryScope::new("profile-1", "shop", "customers");
        assert!(manager.list(&elsewhere).unwrap().is_empty());
    }

    #[test]
    fn a_blank_name_is_refused_and_nothing_is_written() {
        let mut manager = manager();

        assert!(matches!(
            manager.save(&scope(), "   ", &spec(10)),
            Err(StorageError::Data(_))
        ));
        assert!(manager.list(&scope()).unwrap().is_empty());
    }

    #[test]
    fn load_returns_the_saved_spec() {
        let mut manager = manager();
        let summary = manager.save(&scope(), "recent", &spec(10)).unwrap();

        let saved = manager
            .load(&summary.id, &scope())
            .unwrap()
            .expect("exists");
        assert_eq!(saved.spec, spec(10));
        assert_eq!(manager.load("missing", &scope()).unwrap(), None);
    }

    #[test]
    fn delete_updates_the_cached_list() {
        let mut manager = manager();
        let summary = manager.save(&scope(), "recent", &spec(10)).unwrap();
        manager.save(&scope(), "older", &spec(5)).unwrap();
        assert_eq!(manager.list(&scope()).unwrap().len(), 2);

        assert!(manager.delete(&summary.id, &scope()).unwrap());

        let names: Vec<String> = manager
            .list(&scope())
            .unwrap()
            .into_iter()
            .map(|summary| summary.name)
            .collect();
        assert_eq!(names, vec!["older".to_string()]);
    }

    #[test]
    fn a_committed_write_succeeds_when_the_list_cannot_be_reloaded() {
        let (mut manager, runtime) = manager_and_runtime();
        let kept = manager.save(&scope(), "kept", &spec(1)).unwrap();

        test_support::execute_batch(
            &runtime,
            "INSERT INTO qry_saved_document_queries
                     (id, profile_id, database_name, collection_name, name, mode,
                      format_version, spec_json, created_at, updated_at)
                 VALUES ('unlistable', 'profile-1', 'shop', 'orders', 'unlistable', 'find', 1,
                         '{}', 1, 'not a timestamp')",
        )
        .unwrap();
        assert!(manager.repo.list_for_scope(&scope()).is_err());

        let saved = manager.save(&scope(), "recent", &spec(10));
        assert_eq!(
            saved.map(|summary| summary.name).ok(),
            Some("recent".to_string())
        );

        assert!(matches!(manager.delete(&kept.id, &scope()), Ok(true)));
        assert!(
            manager.list(&scope()).is_err(),
            "the next list reads the repository again"
        );
    }
}
