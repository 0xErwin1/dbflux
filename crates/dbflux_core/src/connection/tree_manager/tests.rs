use super::*;
use std::sync::{Arc, Mutex};

use crate::DbError;

struct RecordingTreeStore {
    loaded_tree: ConnectionTree,
    should_fail_load: bool,
    saved_trees: Arc<Mutex<Vec<ConnectionTree>>>,
}

impl RecordingTreeStore {
    fn successful(tree: ConnectionTree, saved_trees: Arc<Mutex<Vec<ConnectionTree>>>) -> Self {
        Self {
            loaded_tree: tree,
            should_fail_load: false,
            saved_trees,
        }
    }

    fn failing(saved_trees: Arc<Mutex<Vec<ConnectionTree>>>) -> Self {
        Self {
            loaded_tree: ConnectionTree::new(),
            should_fail_load: true,
            saved_trees,
        }
    }
}

impl TreeStore for RecordingTreeStore {
    fn load(&self) -> Result<TreeLoadResult, DbError> {
        if self.should_fail_load {
            Err(DbError::query_failed("load failed"))
        } else {
            Ok(TreeLoadResult {
                tree: self.loaded_tree.clone(),
                recovered_from_error: false,
            })
        }
    }

    #[expect(
        clippy::unwrap_in_result,
        reason = "test fixture: a poisoned saved-trees mutex means an earlier test step already panicked; failing loudly is the poison contract"
    )]
    fn save(&self, tree: &ConnectionTree) -> Result<(), DbError> {
        self.saved_trees
            .lock()
            .expect("saved trees lock")
            .push(tree.clone());
        Ok(())
    }
}

#[test]
fn sync_with_profiles_persists_changes_after_successful_load() {
    let saved_trees = Arc::new(Mutex::new(Vec::new()));
    let store = RecordingTreeStore::successful(ConnectionTree::new(), saved_trees.clone());
    let mut manager = ConnectionTreeManager::with_store(Box::new(store));

    manager.sync_with_profiles(&[Uuid::new_v4()]);

    assert_eq!(saved_trees.lock().expect("saved trees lock").len(), 1);
}

#[test]
fn sync_with_profiles_skips_persisting_fallback_tree_after_load_failure() {
    let saved_trees = Arc::new(Mutex::new(Vec::new()));
    let store = RecordingTreeStore::failing(saved_trees.clone());
    let mut manager = ConnectionTreeManager::with_store(Box::new(store));

    manager.sync_with_profiles(&[Uuid::new_v4()]);

    assert!(saved_trees.lock().expect("saved trees lock").is_empty());
    assert_eq!(manager.tree.nodes.len(), 1);
}

struct RecoveredTreeStore {
    tree: ConnectionTree,
    saved_trees: Arc<Mutex<Vec<ConnectionTree>>>,
}

impl TreeStore for RecoveredTreeStore {
    fn load(&self) -> Result<TreeLoadResult, DbError> {
        Ok(TreeLoadResult {
            tree: self.tree.clone(),
            recovered_from_error: true,
        })
    }

    #[expect(
        clippy::unwrap_in_result,
        reason = "test fixture: a poisoned saved-trees mutex means an earlier test step already panicked; failing loudly is the poison contract"
    )]
    fn save(&self, tree: &ConnectionTree) -> Result<(), DbError> {
        self.saved_trees
            .lock()
            .expect("saved trees lock")
            .push(tree.clone());
        Ok(())
    }
}

#[test]
fn sync_with_profiles_skips_persisting_fallback_tree_after_recovered_load() {
    let saved_trees = Arc::new(Mutex::new(Vec::new()));
    let store = RecoveredTreeStore {
        tree: ConnectionTree::new(),
        saved_trees: saved_trees.clone(),
    };
    let mut manager = ConnectionTreeManager::with_store(Box::new(store));

    manager.sync_with_profiles(&[Uuid::new_v4()]);

    assert!(saved_trees.lock().expect("saved trees lock").is_empty());
    assert_eq!(manager.tree.nodes.len(), 1);
}

#[derive(Default)]
struct RecordingSink {
    snapshots: Mutex<Vec<ConnectionTree>>,
}

impl RecordingSink {
    fn count(&self) -> usize {
        self.snapshots.lock().expect("snapshots lock").len()
    }

    fn last(&self) -> ConnectionTree {
        self.snapshots
            .lock()
            .expect("snapshots lock")
            .last()
            .cloned()
            .expect("at least one snapshot")
    }
}

impl TreeSnapshotSink for RecordingSink {
    fn submit(&self, tree: ConnectionTree) {
        self.snapshots.lock().expect("snapshots lock").push(tree);
    }
}

fn synchronous_manager() -> (ConnectionTreeManager, Arc<Mutex<Vec<ConnectionTree>>>) {
    let saved_trees = Arc::new(Mutex::new(Vec::new()));
    let store = RecordingTreeStore::successful(ConnectionTree::new(), saved_trees.clone());

    (
        ConnectionTreeManager::with_store(Box::new(store)),
        saved_trees,
    )
}

fn deferred_manager() -> (
    ConnectionTreeManager,
    Arc<Mutex<Vec<ConnectionTree>>>,
    Arc<RecordingSink>,
) {
    let (mut manager, saved_trees) = synchronous_manager();
    let sink = Arc::new(RecordingSink::default());
    manager.defer_saves(sink.clone());

    (manager, saved_trees, sink)
}

fn saved_count(saved_trees: &Arc<Mutex<Vec<ConnectionTree>>>) -> usize {
    saved_trees.lock().expect("saved trees lock").len()
}

#[test]
fn synchronous_mutators_save_once_and_keep_their_results() {
    let (mut manager, saved_trees) = synchronous_manager();

    let folder = manager.create_folder("Work", None);
    assert_eq!(saved_count(&saved_trees), 1);
    assert_eq!(
        manager.tree.find_by_id(folder).map(|n| n.name.as_str()),
        Some("Work")
    );

    assert!(manager.rename_folder(folder, "Office"));
    assert_eq!(saved_count(&saved_trees), 2);

    let other = manager.create_folder("Other", None);
    assert!(manager.move_node(other, Some(folder)));
    assert!(manager.move_node_to_position(other, None, Some(folder)));
    manager.set_folder_collapsed(folder, true);
    assert_eq!(manager.toggle_folder_collapsed(folder), Some(false));
    assert_eq!(saved_count(&saved_trees), 7);

    let profile_id = Uuid::new_v4();
    manager.add_profile_node(profile_id, Some(folder));
    manager.remove_profile_node(profile_id);
    assert_eq!(saved_count(&saved_trees), 9);

    let moved = manager.delete_folder(folder);
    assert!(moved.is_empty());
    assert_eq!(saved_count(&saved_trees), 10);
    assert!(manager.tree.find_by_id(folder).is_none());
}

#[test]
fn deferred_mutators_hand_out_snapshots_and_leave_the_store_alone() {
    let (mut manager, saved_trees, sink) = deferred_manager();

    let folder = manager.create_folder("Work", None);
    assert_eq!(sink.count(), 1);
    assert_eq!(saved_count(&saved_trees), 0);
    assert_eq!(
        sink.last().find_by_id(folder).map(|n| n.name.clone()),
        Some("Work".to_string())
    );

    assert!(manager.rename_folder(folder, "Office"));
    let other = manager.create_folder("Other", None);
    assert!(manager.move_node(other, Some(folder)));
    assert!(manager.move_node_to_position(other, None, Some(folder)));
    manager.set_folder_collapsed(folder, true);
    assert_eq!(manager.toggle_folder_collapsed(folder), Some(false));
    let profile_id = Uuid::new_v4();
    manager.add_profile_node(profile_id, Some(folder));
    manager.remove_profile_node(profile_id);
    assert!(
        manager.delete_folder(folder).contains(&other) || manager.tree.find_by_id(other).is_some()
    );

    assert_eq!(sink.count(), 10);
    assert_eq!(saved_count(&saved_trees), 0);
    assert!(sink.last().find_by_id(folder).is_none());
}

#[test]
fn deferred_mutators_that_change_nothing_hand_out_nothing() {
    let (mut manager, _saved_trees, sink) = deferred_manager();
    let folder = manager.create_folder("Work", None);
    let before = sink.count();

    assert!(!manager.rename_folder(Uuid::new_v4(), "ghost"));
    assert!(!manager.move_node(folder, Some(folder)));
    manager.remove_profile_node(Uuid::new_v4());
    let profile_id = Uuid::new_v4();
    manager.add_profile_node(profile_id, None);
    let after_add = sink.count();
    manager.add_profile_node(profile_id, None);

    assert_eq!(after_add, before + 1);
    assert_eq!(sink.count(), after_add);
}

#[test]
fn deferred_save_hands_out_the_current_tree_for_non_ui_callers_too() {
    let (mut manager, saved_trees, sink) = deferred_manager();
    manager
        .tree
        .add_node(ConnectionTreeNode::new_folder("Direct", None, 1000));

    manager.save();

    assert_eq!(sink.count(), 1);
    assert_eq!(sink.last().nodes.len(), 1);
    assert_eq!(saved_count(&saved_trees), 0);
}

#[test]
fn deferred_sync_with_profiles_skips_a_degraded_tree() {
    let saved_trees = Arc::new(Mutex::new(Vec::new()));
    let mut manager =
        ConnectionTreeManager::with_store(Box::new(RecordingTreeStore::failing(saved_trees)));
    let sink = Arc::new(RecordingSink::default());
    manager.defer_saves(sink.clone());

    manager.sync_with_profiles(&[Uuid::new_v4()]);

    assert_eq!(sink.count(), 0);
    assert_eq!(manager.tree.nodes.len(), 1);
}

#[test]
fn deferred_sync_with_profiles_hands_out_a_healthy_tree() {
    let (mut manager, saved_trees, sink) = deferred_manager();

    manager.sync_with_profiles(&[Uuid::new_v4()]);

    assert_eq!(sink.count(), 1);
    assert_eq!(saved_count(&saved_trees), 0);
}
