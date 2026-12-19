#![cfg_attr(not(unix), allow(dead_code))]
#![cfg_attr(not(test), allow(dead_code))]
#![allow(clippy::expect_used)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use dbflux_core::{DbError, SecretStore};
use secrecy::{ExposeSecret, SecretString};

use crate::pin::PinStore;
use crate::record::{
    DEFAULT_REMOTE_SOCKET, EnrollmentState, MachineRecord, MachineStore, NewMachine, StoreError,
};

#[derive(Default)]
pub(crate) struct FakeKeyring {
    entries: Mutex<HashMap<String, String>>,
    unavailable: AtomicBool,
    refuse_writes: AtomicBool,
    refuse_deletes: AtomicBool,
}

impl FakeKeyring {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn guard(&self) -> MutexGuard<'_, HashMap<String, String>> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn set_unavailable(&self, unavailable: bool) {
        self.unavailable.store(unavailable, Ordering::SeqCst);
    }

    pub(crate) fn set_refuse_writes(&self, refuse: bool) {
        self.refuse_writes.store(refuse, Ordering::SeqCst);
    }

    pub(crate) fn set_refuse_deletes(&self, refuse: bool) {
        self.refuse_deletes.store(refuse, Ordering::SeqCst);
    }

    pub(crate) fn entry(&self, name: &str) -> Option<String> {
        self.guard().get(name).cloned()
    }

    pub(crate) fn overwrite(&self, name: &str, value: &str) {
        self.guard().insert(name.to_string(), value.to_string());
    }

    pub(crate) fn remove(&self, name: &str) {
        self.guard().remove(name);
    }

    pub(crate) fn len(&self) -> usize {
        self.guard().len()
    }
}

impl SecretStore for FakeKeyring {
    fn is_available(&self) -> bool {
        !self.unavailable.load(Ordering::SeqCst)
    }

    fn get(&self, secret_ref: &str) -> Result<Option<SecretString>, DbError> {
        Ok(self
            .guard()
            .get(secret_ref)
            .map(|value| SecretString::from(value.clone())))
    }

    fn set(&self, secret_ref: &str, value: &SecretString) -> Result<(), DbError> {
        if self.refuse_writes.load(Ordering::SeqCst) {
            return Err(DbError::IoError(std::io::Error::other("keyring locked")));
        }
        self.guard()
            .insert(secret_ref.to_string(), value.expose_secret().to_string());
        Ok(())
    }

    fn delete(&self, secret_ref: &str) -> Result<(), DbError> {
        if self.refuse_deletes.load(Ordering::SeqCst) {
            return Err(DbError::IoError(std::io::Error::other("keyring locked")));
        }
        self.guard().remove(secret_ref);
        Ok(())
    }
}

pub(crate) fn new_pin_store(directory: std::path::PathBuf, keyring: Arc<FakeKeyring>) -> PinStore {
    PinStore::new(directory, keyring).expect("a test pin directory is safe for ssh")
}

#[derive(Default)]
pub(crate) struct MemoryStore {
    machines: Mutex<Vec<MachineRecord>>,
    fail_record_pin: AtomicBool,
    fail_upsert: AtomicBool,
    fail_delete: AtomicBool,
}

impl MemoryStore {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn guard(&self) -> MutexGuard<'_, Vec<MachineRecord>> {
        self.machines.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn fail_upsert(&self, fail: bool) {
        self.fail_upsert.store(fail, Ordering::SeqCst);
    }

    pub(crate) fn fail_delete(&self, fail: bool) {
        self.fail_delete.store(fail, Ordering::SeqCst);
    }

    pub(crate) fn fail_record_pin(&self, fail: bool) {
        self.fail_record_pin.store(fail, Ordering::SeqCst);
    }
}

impl MachineStore for MemoryStore {
    fn list(&self) -> Result<Vec<MachineRecord>, StoreError> {
        Ok(self.guard().clone())
    }

    fn get(&self, id: &str) -> Result<Option<MachineRecord>, StoreError> {
        Ok(self
            .guard()
            .iter()
            .find(|machine| machine.id() == id)
            .cloned())
    }

    fn upsert(&self, machine: &MachineRecord) -> Result<(), StoreError> {
        if self.fail_upsert.load(Ordering::SeqCst) {
            return Err(StoreError("disk full".to_string()));
        }
        let mut machines = self.guard();
        match machines
            .iter_mut()
            .find(|stored| stored.id() == machine.id())
        {
            Some(stored) => {
                let pin = stored.pinned_fingerprint().map(str::to_string);
                let enrollment = stored.enrollment();
                *stored = MachineRecord::restore(
                    machine.id().to_string(),
                    new_machine_of(machine),
                    pin,
                    enrollment,
                )
                .map_err(|error| StoreError(error.to_string()))?;
            }
            None => machines.push(machine.clone()),
        }
        Ok(())
    }

    fn record_pin(&self, id: &str, fingerprint: &str) -> Result<bool, StoreError> {
        if self.fail_record_pin.load(Ordering::SeqCst) {
            return Err(StoreError("disk full".to_string()));
        }
        let mut machines = self.guard();
        let Some(index) = machines.iter().position(|machine| machine.id() == id) else {
            return Ok(false);
        };
        let machine = machines.remove(index).with_pin(fingerprint.to_string());
        machines.insert(index, machine);
        Ok(true)
    }

    fn delete(&self, id: &str) -> Result<bool, StoreError> {
        if self.fail_delete.load(Ordering::SeqCst) {
            return Err(StoreError("disk full".to_string()));
        }
        let mut machines = self.guard();
        let before = machines.len();
        machines.retain(|machine| machine.id() != id);
        Ok(machines.len() != before)
    }
}

fn new_machine_of(machine: &MachineRecord) -> NewMachine {
    NewMachine {
        display_name: machine.display_name().to_string(),
        host: machine.host().to_string(),
        port: machine.port(),
        user: machine.user().to_string(),
        identity_file: machine.identity_file().map(std::path::Path::to_path_buf),
        remote_socket_path: machine.remote_socket_path().to_string(),
    }
}

pub(crate) fn sample_fields() -> NewMachine {
    NewMachine {
        display_name: "Production VPS".to_string(),
        host: "vps.example.com".to_string(),
        port: 22,
        user: "operator".to_string(),
        identity_file: None,
        remote_socket_path: DEFAULT_REMOTE_SOCKET.to_string(),
    }
}

pub(crate) fn sample_machine() -> MachineRecord {
    MachineRecord::restore(
        "machine-1".to_string(),
        sample_fields(),
        None,
        EnrollmentState::Unenrolled,
    )
    .expect("valid sample machine")
}

/// `/keys/id` is rooted but not absolute on Windows, so fixtures that must pass
/// the absolute-path check get a drive there.
pub(crate) fn native_path(path: &str) -> String {
    if cfg!(windows) {
        format!("C:{path}")
    } else {
        path.to_string()
    }
}
