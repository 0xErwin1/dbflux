use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use dbflux_core::{ConnectionTree, DbError, TreeLoadResult, TreeStore};
use dbflux_storage::bootstrap::StorageRuntime;
use gpui::{AppContext as _, Entity, TestAppContext};
use uuid::Uuid;

use super::{ConnectionTreeWriter, start_with_store};
use crate::app_state_entity::{AppStateEntity, AppStateGlobal};
use crate::toast::{ToastGlobal, ToastHost};

#[derive(Default)]
struct FakeStore {
    stored: Mutex<Vec<ConnectionTree>>,
    fail: AtomicBool,
}

impl FakeStore {
    fn stored(&self) -> Vec<ConnectionTree> {
        self.stored.lock().expect("stored lock").clone()
    }
}

impl TreeStore for FakeStore {
    fn load(&self) -> Result<TreeLoadResult, DbError> {
        Ok(TreeLoadResult {
            tree: ConnectionTree::new(),
            recovered_from_error: false,
        })
    }

    #[expect(
        clippy::unwrap_in_result,
        reason = "test fixture: a poisoned stored-trees mutex means an earlier test step already panicked"
    )]
    fn save(&self, tree: &ConnectionTree) -> Result<(), DbError> {
        if self.fail.load(Ordering::SeqCst) {
            return Err(DbError::query_failed("disk is full"));
        }
        self.stored.lock().expect("stored lock").push(tree.clone());
        Ok(())
    }
}

struct Fixture {
    app_state: Entity<AppStateEntity>,
    store: Arc<FakeStore>,
    writer: Arc<ConnectionTreeWriter>,
}

fn fixture(cx: &mut TestAppContext) -> Fixture {
    let app_state = cx.update(|cx| {
        cx.new(|_| {
            AppStateEntity::new_with_storage_runtime(
                StorageRuntime::in_memory().expect("isolated storage runtime"),
            )
            .expect("test storage setup")
        })
    });
    let store = Arc::new(FakeStore::default());
    let writer = cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host });
        cx.set_global(AppStateGlobal {
            entity: app_state.clone(),
        });
        start_with_store(&app_state, store.clone(), cx)
    });

    Fixture {
        app_state,
        store,
        writer,
    }
}

fn create_folder(fixture: &Fixture, name: &str, cx: &mut TestAppContext) -> Uuid {
    cx.update(|cx| {
        fixture
            .app_state
            .update(cx, |state, _| state.create_folder(name, None))
    })
}

fn memory_tree(fixture: &Fixture, cx: &mut TestAppContext) -> ConnectionTree {
    cx.update(|cx| fixture.app_state.read(cx).connection_tree().clone())
}

fn error_count(fixture: &Fixture, cx: &mut TestAppContext) -> u32 {
    cx.update(|cx| fixture.app_state.read(cx).unread_error_count)
}

fn folder_names(tree: &ConnectionTree) -> Vec<String> {
    let mut names: Vec<String> = tree.folders().iter().map(|n| n.name.clone()).collect();
    names.sort();
    names
}

/// The edit is visible in memory at once and its id is returned unchanged,
/// but the store is untouched until the executor runs.
#[gpui::test]
fn an_edit_reaches_the_store_only_after_the_executor_runs(cx: &mut TestAppContext) {
    let fixture = fixture(cx);

    let folder = create_folder(&fixture, "Work", cx);

    assert!(memory_tree(&fixture, cx).find_by_id(folder).is_some());
    assert!(fixture.store.stored().is_empty());

    cx.run_until_parked();

    let stored = fixture.store.stored();
    assert_eq!(stored.len(), 1);
    assert!(stored[0].find_by_id(folder).is_some());
}

/// Edits made before the first write lands collapse into the final tree,
/// and no intermediate tree is stored after it.
#[gpui::test]
fn edits_before_the_first_write_store_the_final_tree_once(cx: &mut TestAppContext) {
    let fixture = fixture(cx);

    let first = create_folder(&fixture, "One", cx);
    create_folder(&fixture, "Two", cx);
    cx.update(|cx| {
        fixture.app_state.update(cx, |state, _| {
            assert!(state.rename_folder(first, "Uno"));
            state.set_folder_collapsed(first, true);
        })
    });
    cx.run_until_parked();

    let stored = fixture.store.stored();
    assert_eq!(stored.len(), 1);
    assert_eq!(folder_names(&stored[0]), vec!["Two", "Uno"]);
    assert_eq!(
        stored[0].find_by_id(first).map(|node| node.collapsed),
        Some(true)
    );
}

/// An edit after a write finished is a write of its own, and the last stored
/// tree is always the current one.
#[gpui::test]
fn a_later_edit_stores_the_whole_current_tree(cx: &mut TestAppContext) {
    let fixture = fixture(cx);

    create_folder(&fixture, "One", cx);
    cx.run_until_parked();
    create_folder(&fixture, "Two", cx);
    cx.run_until_parked();

    let stored = fixture.store.stored();
    assert_eq!(stored.len(), 2);
    assert_eq!(folder_names(&stored[1]), vec!["One", "Two"]);
    assert_eq!(folder_names(&memory_tree(&fixture, cx)), vec!["One", "Two"]);
}

/// A failed write is reported once, and the next edit stores the whole tree,
/// including the edit whose write failed.
#[gpui::test]
fn a_failed_write_is_reported_once_and_the_next_edit_stores_everything(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    fixture.store.fail.store(true, Ordering::SeqCst);

    create_folder(&fixture, "Lost", cx);
    cx.run_until_parked();

    assert!(fixture.store.stored().is_empty());
    assert_eq!(error_count(&fixture, cx), 1);

    fixture.store.fail.store(false, Ordering::SeqCst);
    create_folder(&fixture, "Kept", cx);
    cx.run_until_parked();

    let stored = fixture.store.stored();
    assert_eq!(stored.len(), 1);
    assert_eq!(folder_names(&stored[0]), vec!["Kept", "Lost"]);
    assert_eq!(error_count(&fixture, cx), 1);
}

/// Edits that coalesce into one failing write produce one report, not one
/// per edit.
#[gpui::test]
fn edits_coalesced_into_one_failing_write_report_once(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    fixture.store.fail.store(true, Ordering::SeqCst);

    let folder = create_folder(&fixture, "Work", cx);
    cx.update(|cx| {
        fixture.app_state.update(cx, |state, _| {
            for collapsed in [true, false, true, false] {
                state.set_folder_collapsed(folder, collapsed);
            }
        })
    });
    cx.run_until_parked();

    assert_eq!(error_count(&fixture, cx), 1);
}

/// Quitting writes the pending snapshot on the spot.
#[gpui::test]
fn the_quit_flush_stores_a_pending_snapshot(cx: &mut TestAppContext) {
    let fixture = fixture(cx);

    let folder = create_folder(&fixture, "Work", cx);
    cx.update(|cx| fixture.writer.flush(cx));

    let stored = fixture.store.stored();
    assert_eq!(stored.len(), 1);
    assert!(stored[0].find_by_id(folder).is_some());

    cx.run_until_parked();
    assert_eq!(fixture.store.stored().len(), 1, "nothing is written twice");
}

/// A snapshot the drain already took is written by the quit flush, and the
/// drain's late write of the same snapshot skips itself.
#[gpui::test]
fn the_quit_flush_stores_a_snapshot_already_taken_by_the_drain(cx: &mut TestAppContext) {
    let fixture = fixture(cx);

    create_folder(&fixture, "Work", cx);
    let taken = fixture.writer.begin_next().expect("the drain takes it");
    cx.update(|cx| fixture.writer.flush(cx));

    assert_eq!(fixture.store.stored().len(), 1);
    assert!(fixture.writer.write_guarded(&taken).is_ok());
    assert_eq!(fixture.store.stored().len(), 1);
}

/// An older snapshot never lands after a newer one.
#[gpui::test]
fn a_stale_snapshot_never_lands_after_a_newer_one(cx: &mut TestAppContext) {
    let fixture = fixture(cx);

    create_folder(&fixture, "Old", cx);
    let stale = fixture.writer.begin_next().expect("the drain takes it");
    create_folder(&fixture, "New", cx);
    cx.update(|cx| fixture.writer.flush(cx));

    assert!(fixture.writer.write_guarded(&stale).is_ok());

    let stored = fixture.store.stored();
    assert_eq!(stored.len(), 1);
    assert_eq!(folder_names(&stored[0]), vec!["New", "Old"]);
    assert_eq!(error_count(&fixture, cx), 0);
}

/// A tree that failed to load is not written by the automatic sync, so no
/// snapshot is handed to the writer for it.
#[gpui::test]
fn a_degraded_tree_hands_the_writer_nothing(cx: &mut TestAppContext) {
    use dbflux_core::{ConnectionTreeManager, TreeSnapshotSink};

    struct FailingLoad;
    impl TreeStore for FailingLoad {
        fn load(&self) -> Result<TreeLoadResult, DbError> {
            Err(DbError::query_failed("load failed"))
        }
        fn save(&self, _tree: &ConnectionTree) -> Result<(), DbError> {
            Ok(())
        }
    }

    let fixture = fixture(cx);
    let mut manager = ConnectionTreeManager::with_store(Box::new(FailingLoad));
    manager.defer_saves(fixture.writer.clone() as Arc<dyn TreeSnapshotSink>);

    manager.sync_with_profiles(&[Uuid::new_v4()]);
    cx.update(|cx| fixture.writer.flush(cx));
    cx.run_until_parked();

    assert!(fixture.store.stored().is_empty());
}

/// Production starts the writer once: starting it again leaves the first one
/// in place.
#[gpui::test]
fn starting_the_writer_twice_keeps_the_first(cx: &mut TestAppContext) {
    let fixture = fixture(cx);

    cx.update(|cx| super::persist_connection_tree_in_background(&fixture.app_state, cx));
    create_folder(&fixture, "Work", cx);
    cx.run_until_parked();

    assert_eq!(fixture.store.stored().len(), 1);
}

/// The production writer stores the tree in `dbflux.db`, where the next
/// launch loads it with the node ids it had.
#[gpui::test]
fn the_production_writer_stores_the_tree_in_the_database(cx: &mut TestAppContext) {
    let app_state = cx.update(|cx| {
        cx.new(|_| {
            AppStateEntity::new_with_storage_runtime(
                StorageRuntime::in_memory().expect("isolated storage runtime"),
            )
            .expect("test storage setup")
        })
    });
    cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host });
        cx.set_global(AppStateGlobal {
            entity: app_state.clone(),
        });
        super::persist_connection_tree_in_background(&app_state, cx);
    });

    let folder = cx.update(|cx| app_state.update(cx, |state, _| state.create_folder("Work", None)));
    cx.run_until_parked();

    let db_path = cx.update(|cx| {
        app_state
            .read(cx)
            .storage_runtime()
            .dbflux_db_path()
            .to_path_buf()
    });
    let loaded = dbflux_storage::sqlite_tree_store::SqliteTreeStore::new(db_path)
        .load()
        .expect("load stored tree");
    assert!(loaded.tree.find_by_id(folder).is_some());
}

#[gpui::test]
fn quitting_the_app_stores_a_pending_snapshot(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let folder = create_folder(&fixture, "Work", cx);

    cx.quit();

    let stored = fixture.store.stored();
    assert_eq!(stored.len(), 1);
    assert!(stored[0].find_by_id(folder).is_some());
}

#[gpui::test]
fn a_profile_added_into_a_folder_is_stored_in_that_folder(cx: &mut TestAppContext) {
    let app_state = cx.update(|cx| {
        cx.new(|_| {
            AppStateEntity::new_with_storage_runtime(
                StorageRuntime::in_memory().expect("isolated storage runtime"),
            )
            .expect("test storage setup")
        })
    });
    cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host });
        cx.set_global(AppStateGlobal {
            entity: app_state.clone(),
        });
        super::persist_connection_tree_in_background(&app_state, cx);
    });

    let profile =
        dbflux_core::ConnectionProfile::new("db", dbflux_core::DbConfig::default_postgres());
    let profile_id = profile.id;
    cx.update(|cx| {
        app_state.update(cx, |state, _| {
            let folder = state.create_folder("Work", None);
            state.add_profile_in_folder(profile, Some(folder));
        })
    });
    cx.run_until_parked();

    let db_path = cx.update(|cx| {
        app_state
            .read(cx)
            .storage_runtime()
            .dbflux_db_path()
            .to_path_buf()
    });
    let loaded = dbflux_storage::sqlite_tree_store::SqliteTreeStore::new(db_path)
        .load()
        .expect("load the stored tree");
    let node = loaded
        .tree
        .find_by_profile(profile_id)
        .expect("the profile node is stored");
    assert!(node.parent_id.is_some(), "the node stays in its folder");
}

/// The counterpart of the test above with the profile row written in the
/// background too: a tree snapshot can be stored before the row, which skips
/// the node, and the tree is stored again once the row is.
fn app_with_both_writers(
    cx: &mut TestAppContext,
) -> (Entity<AppStateEntity>, Arc<ConnectionTreeWriter>) {
    let app_state = cx.update(|cx| {
        cx.new(|_| {
            AppStateEntity::new_with_storage_runtime(
                StorageRuntime::in_memory().expect("isolated storage runtime"),
            )
            .expect("test storage setup")
        })
    });
    let writer = cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host });
        cx.set_global(AppStateGlobal {
            entity: app_state.clone(),
        });
        // The order the workspace starts them in: the access writer first, so
        // its quit flush runs before the tree writer's.
        crate::access_writer::persist_access_writes_in_background(&app_state, cx);
        let db_path = app_state
            .read(cx)
            .storage_runtime()
            .dbflux_db_path()
            .to_path_buf();
        start_with_store(
            &app_state,
            Arc::new(dbflux_storage::sqlite_tree_store::SqliteTreeStore::new(
                db_path,
            )),
            cx,
        )
    });

    (app_state, writer)
}

fn stored_tree(app_state: &Entity<AppStateEntity>, cx: &mut TestAppContext) -> ConnectionTree {
    let db_path = cx.update(|cx| {
        app_state
            .read(cx)
            .storage_runtime()
            .dbflux_db_path()
            .to_path_buf()
    });

    dbflux_storage::sqlite_tree_store::SqliteTreeStore::new(db_path)
        .load()
        .expect("load the stored tree")
        .tree
}

fn add_profile_in_new_folder(
    app_state: &Entity<AppStateEntity>,
    cx: &mut TestAppContext,
) -> (Uuid, Uuid) {
    let profile =
        dbflux_core::ConnectionProfile::new("db", dbflux_core::DbConfig::default_postgres());
    let profile_id = profile.id;
    let folder = cx.update(|cx| {
        app_state.update(cx, |state, _| {
            let folder = state.create_folder("Work", None);
            state.add_profile_in_folder(profile, Some(folder));
            folder
        })
    });

    (profile_id, folder)
}

/// The snapshot goes to the store while the row write is still waiting, so
/// the node is skipped; the completion of the row write hands the tree over
/// again and the node is stored in its folder.
#[gpui::test]
fn a_tree_stored_before_the_profile_row_is_stored_again_once_the_row_lands(
    cx: &mut TestAppContext,
) {
    let (app_state, tree_writer) = app_with_both_writers(cx);
    let (profile_id, folder) = add_profile_in_new_folder(&app_state, cx);

    cx.update(|cx| tree_writer.flush(cx));
    assert!(
        stored_tree(&app_state, cx)
            .find_by_profile(profile_id)
            .is_none(),
        "the row does not exist yet, so the node is skipped"
    );

    cx.run_until_parked();

    let tree = stored_tree(&app_state, cx);
    let node = tree
        .find_by_profile(profile_id)
        .expect("the profile node is stored once the row is");
    assert_eq!(node.parent_id, Some(folder), "the node stays in its folder");
}

#[gpui::test]
fn a_profile_added_into_a_folder_is_stored_in_that_folder_when_its_row_is_written_later(
    cx: &mut TestAppContext,
) {
    let (app_state, _tree_writer) = app_with_both_writers(cx);

    let (profile_id, folder) = add_profile_in_new_folder(&app_state, cx);
    cx.run_until_parked();

    let tree = stored_tree(&app_state, cx);
    let node = tree
        .find_by_profile(profile_id)
        .expect("the profile node is stored");
    assert_eq!(node.parent_id, Some(folder), "the node stays in its folder");
}

/// Quitting before either background write ran: the quit flush of the access
/// writer stores the row first, then the tree writer's stores the tree with
/// the node in it.
#[gpui::test]
fn quitting_stores_the_new_profile_and_its_folder_placement(cx: &mut TestAppContext) {
    let (app_state, _tree_writer) = app_with_both_writers(cx);
    let (profile_id, folder) = add_profile_in_new_folder(&app_state, cx);

    cx.quit();

    let tree = stored_tree(&app_state, cx);
    let node = tree
        .find_by_profile(profile_id)
        .expect("the profile node is stored at quit");
    assert_eq!(node.parent_id, Some(folder));
}
