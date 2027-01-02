// The double implements a trait whose methods return a large `Result`.
#![allow(clippy::unwrap_in_result, clippy::result_large_err)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, RwLock};

use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{DbError, SecretStore, ssh_tunnel_secret_ref};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::repositories::ssh_tunnel_profiles::SshTunnelProfileDto;
use dbflux_storage::{
    ChangeTracking, GateState, RemoteBatch, RemoteOp, SyncCollection, test_support,
};
use uuid::Uuid;

use super::{move_tunnel_secrets, save_tunnel_secret};

const SPACE: &str = "space-a";
const SECRET: &str = "correct-horse-battery";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    Get,
    Set,
    Delete,
}

#[derive(Default)]
struct Ring {
    entries: BTreeMap<String, String>,
    failing: Option<Step>,
    missing: bool,
}

/// Its clones are the same keyring.
#[derive(Clone, Default)]
pub(crate) struct TestStore(Arc<Mutex<Ring>>);

impl TestStore {
    pub(crate) fn fail(&self, step: Option<Step>) {
        self.0.lock().expect("ring").failing = step;
    }

    pub(crate) fn missing(&self, missing: bool) {
        self.0.lock().expect("ring").missing = missing;
    }

    pub(crate) fn put(&self, id: Uuid, value: &str) {
        let mut ring = self.0.lock().expect("ring");
        ring.entries
            .insert(ssh_tunnel_secret_ref(&id), value.to_owned());
    }

    pub(crate) fn held(&self) -> Vec<(String, String)> {
        let ring = self.0.lock().expect("ring");
        ring.entries.clone().into_iter().collect()
    }

    fn step<T>(&self, step: Step, run: impl FnOnce(&mut Ring) -> T) -> Result<T, DbError> {
        let mut ring = self.0.lock().expect("ring");
        match ring.failing {
            Some(failing) if failing == step => Err(DbError::Timeout),
            _ => Ok(run(&mut ring)),
        }
    }
}

impl SecretStore for TestStore {
    fn is_available(&self) -> bool {
        !self.0.lock().expect("ring").missing
    }

    // As the store of the application: without a keyring it answers as if
    // every call had worked.
    fn get(&self, secret_ref: &str) -> Result<Option<SecretString>, DbError> {
        if !self.is_available() {
            return Ok(None);
        }
        self.step(Step::Get, |ring| {
            ring.entries
                .get(secret_ref)
                .map(|value| SecretString::from(value.clone()))
        })
    }

    fn set(&self, secret_ref: &str, value: &SecretString) -> Result<(), DbError> {
        if !self.is_available() {
            return Ok(());
        }
        self.step(Step::Set, |ring| {
            ring.entries
                .insert(secret_ref.to_owned(), value.expose_secret().to_owned());
        })
    }

    fn delete(&self, secret_ref: &str) -> Result<(), DbError> {
        if !self.is_available() {
            return Ok(());
        }
        self.step(Step::Delete, |ring| {
            ring.entries.remove(secret_ref);
        })
    }
}

struct Device {
    tracking: ChangeTracking,
    runtime: StorageRuntime,
    directory: tempfile::TempDir,
}

fn id(number: u128) -> Uuid {
    Uuid::from_u128(number)
}

fn entry(number: u128, value: &str) -> (String, String) {
    (ssh_tunnel_secret_ref(&id(number)), value.to_owned())
}

impl Device {
    /// A desktop with the synced tunnel `1`.
    fn new() -> Self {
        let directory = tempfile::tempdir().expect("directory");
        let runtime =
            StorageRuntime::for_path(directory.path().join("dbflux.db")).expect("runtime");
        runtime.sync_gate().set(GateState::Open);
        let tracking = runtime.change_tracking().expect("tracking");
        tracking
            .enable(SPACE, SyncCollection::SshTunnel, 0)
            .expect("enable");
        let tunnel = SshTunnelProfileDto::new(id(1), "work".into(), "b".into(), 22, "me".into());
        runtime.ssh_tunnels().upsert(&tunnel, None).expect("save");

        Self {
            tracking,
            runtime,
            directory,
        }
    }

    fn rename(&self, from: u128, to: u128) {
        let resolved = self.tracking.snapshot(&[]).expect("snapshot").pending;
        self.tracking
            .apply(&RemoteBatch {
                space_id: SPACE.into(),
                operations: vec![RemoteOp::Rename {
                    collection: SyncCollection::SshTunnel,
                    from: id(from).to_string(),
                    to: id(to).to_string(),
                }],
                resolved,
                ..RemoteBatch::default()
            })
            .expect("rename");
    }

    fn waiting(&self) -> usize {
        self.tracking.secret_moves().expect("moves").len()
    }

    fn save_secret(&self, store: &TestStore, number: u128, value: &str) {
        let store: RwLock<Box<dyn SecretStore>> = RwLock::new(Box::new(store.clone()));
        save_tunnel_secret(&self.runtime, &store, &id(number), &value.to_owned().into())
            .expect("save the secret");
    }

    fn sql(&self, sql: &str) {
        test_support::execute_batch(&self.runtime, sql).expect("sql");
    }

    fn moves(&self, store: &TestStore) {
        move_tunnel_secrets(&self.tracking, store).expect("move");
    }
}

#[test]
fn the_secret_follows_the_tunnel_to_its_new_id() {
    let device = Device::new();
    let store = TestStore::default();
    store.put(id(1), SECRET);
    device.rename(1, 2);

    device.moves(&store);

    assert_eq!(store.held(), [entry(2, SECRET)]);
    assert_eq!(device.waiting(), 0);
}

#[test]
fn a_tunnel_without_a_secret_leaves_nothing_waiting() {
    let device = Device::new();
    let store = TestStore::default();
    device.rename(1, 2);

    device.moves(&store);

    assert_eq!(store.held(), []);
    assert_eq!(device.waiting(), 0);
}

#[test]
fn a_move_cut_after_any_step_is_finished_by_the_next_one() {
    for failing in [Step::Get, Step::Set, Step::Delete] {
        let device = Device::new();
        let store = TestStore::default();
        store.put(id(1), SECRET);
        device.rename(1, 2);
        store.fail(Some(failing));

        move_tunnel_secrets(&device.tracking, &store).expect_err("the keyring refuses");

        assert_eq!(device.waiting(), 1, "{failing:?}");
        assert!(store.held().iter().any(|(_, value)| value == SECRET));
        store.fail(None);
        device.moves(&store);
        assert_eq!(store.held(), [entry(2, SECRET)], "{failing:?}");
        assert_eq!(device.waiting(), 0);
    }
}

#[test]
fn a_row_that_cannot_be_forgotten_is_moved_again_without_losing_the_secret() {
    let device = Device::new();
    let store = TestStore::default();
    store.put(id(1), SECRET);
    device.rename(1, 2);
    device.sql(
        "CREATE TRIGGER refuse BEFORE UPDATE ON syn_renames
         BEGIN SELECT RAISE(ABORT, 'no'); END",
    );

    move_tunnel_secrets(&device.tracking, &store).expect_err("the row stays");

    assert_eq!(device.waiting(), 1);
    device.sql("DROP TRIGGER refuse");
    device.moves(&store);
    assert_eq!(store.held(), [entry(2, SECRET)]);
    assert_eq!(device.waiting(), 0);
}

#[test]
fn without_a_keyring_the_secret_waits() {
    let device = Device::new();
    let store = TestStore::default();
    store.put(id(1), SECRET);
    device.rename(1, 2);
    store.missing(true);

    device.moves(&store);

    assert_eq!(device.waiting(), 1);
    store.missing(false);
    device.moves(&store);
    assert_eq!(store.held(), [entry(2, SECRET)]);
}

#[test]
fn a_chain_of_renames_is_moved_in_order() {
    let device = Device::new();
    let store = TestStore::default();
    store.put(id(1), SECRET);
    device.rename(1, 2);
    device.rename(2, 3);
    store.fail(Some(Step::Set));

    move_tunnel_secrets(&device.tracking, &store).expect_err("the keyring refuses");
    assert_eq!(device.waiting(), 2);

    store.fail(None);
    device.moves(&store);
    assert_eq!(store.held(), [entry(3, SECRET)]);
    assert_eq!(device.waiting(), 0);
}

#[test]
fn the_secret_that_moves_replaces_one_under_the_new_id() {
    let device = Device::new();
    let store = TestStore::default();
    store.put(id(1), SECRET);
    store.put(id(2), "older");
    device.rename(1, 2);

    device.moves(&store);

    assert_eq!(store.held(), [entry(2, SECRET)]);
}

#[test]
fn a_password_saved_under_the_new_id_survives_a_retried_move() {
    for failing in [Step::Get, Step::Set, Step::Delete] {
        let device = Device::new();
        let store = TestStore::default();
        store.put(id(1), SECRET);
        device.rename(1, 2);
        store.fail(Some(failing));
        move_tunnel_secrets(&device.tracking, &store).expect_err("the keyring refuses");
        store.fail(None);

        device.save_secret(&store, 2, "typed");
        device.moves(&store);

        assert_eq!(store.held(), [entry(2, "typed")], "{failing:?}");
        assert_eq!(device.waiting(), 0);
    }
}

#[test]
fn a_password_saved_in_the_middle_of_a_chain_is_the_one_that_follows_it() {
    let device = Device::new();
    let store = TestStore::default();
    store.put(id(1), SECRET);
    device.rename(1, 2);
    device.save_secret(&store, 2, "typed");
    device.rename(2, 3);

    device.moves(&store);

    assert_eq!(store.held(), [entry(3, "typed")]);
}

#[test]
fn a_password_saved_under_an_id_that_came_back_stays_there() {
    let device = Device::new();
    let store = TestStore::default();
    store.put(id(1), SECRET);
    device.rename(1, 2);
    device.rename(2, 1);
    device.save_secret(&store, 1, "typed");

    device.moves(&store);

    assert_eq!(store.held(), [entry(1, "typed")]);
    assert_eq!(device.waiting(), 0);
}

#[test]
fn a_password_that_was_not_saved_leaves_the_move_waiting() {
    let device = Device::new();
    let store = TestStore::default();
    store.put(id(1), SECRET);
    device.rename(1, 2);
    store.fail(Some(Step::Set));
    let locked: RwLock<Box<dyn SecretStore>> = RwLock::new(Box::new(store.clone()));
    save_tunnel_secret(&device.runtime, &locked, &id(2), &"typed".to_owned().into())
        .expect_err("the keyring refuses");
    store.fail(None);

    device.moves(&store);

    assert_eq!(store.held(), [entry(2, SECRET)]);
}

#[test]
fn a_password_that_cannot_be_recorded_as_the_newer_one_is_not_saved() {
    let device = Device::new();
    let store = TestStore::default();
    store.put(id(1), SECRET);
    device.rename(1, 2);
    device.sql(
        "CREATE TRIGGER refuse BEFORE UPDATE ON syn_renames
         BEGIN SELECT RAISE(ABORT, 'refused'); END",
    );
    let locked: RwLock<Box<dyn SecretStore>> = RwLock::new(Box::new(store.clone()));
    save_tunnel_secret(&device.runtime, &locked, &id(2), &"typed".to_owned().into())
        .expect_err("the database refuses");

    assert_eq!(store.held(), [entry(1, SECRET)]);
    device.sql("DROP TRIGGER refuse");
    device.moves(&store);
    assert_eq!(store.held(), [entry(2, SECRET)]);
}

#[test]
fn a_password_of_another_tunnel_under_the_former_id_stays_there() {
    let device = Device::new();
    let store = TestStore::default();
    store.put(id(1), SECRET);
    device.rename(1, 2);
    device.sql(&format!(
        "INSERT INTO cfg_ssh_tunnel_profiles (id, name, host, port, user, auth_method, save_secret)
         VALUES ('{}', 'other', 'c', 22, 'me', 'password', 1)",
        id(1)
    ));
    device.save_secret(&store, 1, "typed");

    device.moves(&store);

    assert_eq!(store.held(), [entry(1, "typed")]);
    assert_eq!(device.waiting(), 0);
}

#[test]
fn a_password_saved_under_a_former_id_that_nobody_has_follows_the_tunnel() {
    let device = Device::new();
    let store = TestStore::default();
    store.put(id(1), SECRET);
    device.rename(1, 2);
    device.save_secret(&store, 1, "typed");

    device.moves(&store);

    assert_eq!(store.held(), [entry(2, "typed")]);
}

#[test]
fn no_secret_reaches_the_database() {
    let device = Device::new();
    let store = TestStore::default();
    store.put(id(1), SECRET);
    device.rename(1, 2);

    device.moves(&store);

    assert_eq!(store.held(), [entry(2, SECRET)]);
    for file in std::fs::read_dir(device.directory.path()).expect("read") {
        let path = file.expect("entry").path();
        if path.is_dir() {
            continue;
        }
        let bytes = std::fs::read(path).expect("bytes");
        let holds = bytes
            .windows(SECRET.len())
            .any(|window| window == SECRET.as_bytes());
        assert!(!holds);
    }
}
