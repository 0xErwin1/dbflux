//! A machines host over in-memory fakes, for the dialogs' tests: a scanner
//! that presents a fixed key, a connector that never connects and a keyring
//! that is never locked.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use dbflux_app::machine_links::MachinesHost;
use dbflux_core::secrecy::{ExposeSecret as _, SecretString};
use dbflux_core::{DbError, SecretStore};
use dbflux_machine_link::{
    Connector, EnrollmentState, ExitReport, HostKey, HostKeyScanner, LinkConfig, MachineLinks,
    MachineRecord, MachineStore, NewMachine, PinStore, ScanError, StoreError, TokioClock,
    Transport, TransportProcess,
};

/// An `ssh-ed25519` key, and its fingerprint as `ssh-keygen -lf` prints it.
pub(crate) const KEY_BASE64: &str =
    "AAAAC3NzaC1lZDI1NTE5AAAAIAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8g";
pub(crate) const KEY_FINGERPRINT: &str = "SHA256:mKqU+0K8OhKmA8bBQi9Rz0Q5l7/g160hIP+rJYSTNj4";

#[derive(Default)]
pub(crate) struct MemoryKeyring {
    entries: Mutex<HashMap<String, String>>,
}

impl MemoryKeyring {
    fn entries(&self) -> std::sync::MutexGuard<'_, HashMap<String, String>> {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl SecretStore for MemoryKeyring {
    fn is_available(&self) -> bool {
        true
    }

    fn get(&self, secret_ref: &str) -> Result<Option<SecretString>, DbError> {
        Ok(self
            .entries()
            .get(secret_ref)
            .map(|value| SecretString::from(value.clone())))
    }

    fn set(&self, secret_ref: &str, value: &SecretString) -> Result<(), DbError> {
        self.entries()
            .insert(secret_ref.to_string(), value.expose_secret().to_string());
        Ok(())
    }

    fn delete(&self, secret_ref: &str) -> Result<(), DbError> {
        self.entries().remove(secret_ref);
        Ok(())
    }
}

#[derive(Default)]
struct MemoryStore(Mutex<Vec<MachineRecord>>);

impl MemoryStore {
    fn machines(&self) -> std::sync::MutexGuard<'_, Vec<MachineRecord>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl MachineStore for MemoryStore {
    fn list(&self) -> Result<Vec<MachineRecord>, StoreError> {
        Ok(self.machines().clone())
    }

    fn get(&self, id: &str) -> Result<Option<MachineRecord>, StoreError> {
        Ok(self
            .machines()
            .iter()
            .find(|machine| machine.id() == id)
            .cloned())
    }

    fn upsert(&self, machine: &MachineRecord) -> Result<(), StoreError> {
        let mut machines = self.machines();
        machines.retain(|existing| existing.id() != machine.id());
        machines.push(machine.clone());
        Ok(())
    }

    fn record_pin(&self, id: &str, fingerprint: &str) -> Result<bool, StoreError> {
        let mut machines = self.machines();
        let Some(position) = machines.iter().position(|machine| machine.id() == id) else {
            return Ok(false);
        };
        let current = &machines[position];
        let pinned = MachineRecord::restore(
            current.id().to_string(),
            NewMachine {
                display_name: current.display_name().to_string(),
                host: current.host().to_string(),
                port: current.port(),
                user: current.user().to_string(),
                identity_file: current.identity_file().map(Path::to_path_buf),
                remote_socket_path: current.remote_socket_path().to_string(),
            },
            Some(fingerprint.to_string()),
            EnrollmentState::Pinned,
        )
        .map_err(|error| StoreError(error.to_string()))?;
        machines[position] = pinned;
        Ok(true)
    }

    fn delete(&self, id: &str) -> Result<bool, StoreError> {
        let mut machines = self.machines();
        let before = machines.len();
        machines.retain(|machine| machine.id() != id);
        Ok(machines.len() != before)
    }
}

struct FixedScanner;

#[async_trait]
impl HostKeyScanner for FixedScanner {
    async fn scan(&self, _host: &str, _port: u16) -> Result<HostKey, ScanError> {
        HostKey::from_base64(KEY_BASE64).map_err(|_| ScanError::NoEd25519Key)
    }
}

/// How the fake connector answers a link.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Behavior {
    /// `ssh` cannot be started: the link is unreachable.
    Unreachable,
    /// `ssh` ends refusing the host key: the link stops on a pin mismatch.
    HostKeyRefused,
}

struct Refused;

#[async_trait]
impl TransportProcess for Refused {
    async fn finish(self: Box<Self>) -> Option<ExitReport> {
        Some(ExitReport {
            code: Some(255),
            stderr: "Host key verification failed.".to_string(),
        })
    }
}

struct FakeConnector(Behavior);

#[async_trait]
impl Connector for FakeConnector {
    async fn open(&self, _machine: &MachineRecord, _pin_file: &Path) -> Result<Transport, String> {
        match self.0 {
            Behavior::Unreachable => Err("no transport in tests".to_string()),
            Behavior::HostKeyRefused => Ok(Transport {
                reader: Box::new(tokio::io::empty()),
                writer: Box::new(tokio::io::sink()),
                process: Box::new(Refused),
            }),
        }
    }
}

/// The host and the directory holding its pins, which must outlive it.
pub(crate) fn test_host() -> (Arc<MachinesHost>, tempfile::TempDir) {
    let (host, directory, _keyring) = test_host_with(Behavior::Unreachable);
    (host, directory)
}

/// A host whose links behave as `behavior` says, and its keyring.
pub(crate) fn test_host_with(
    behavior: Behavior,
) -> (Arc<MachinesHost>, tempfile::TempDir, Arc<MemoryKeyring>) {
    test_host_with_connector(Arc::new(FakeConnector(behavior)))
}

/// A host whose links open through `connector`, and its keyring.
pub(crate) fn test_host_with_connector(
    connector: Arc<dyn Connector>,
) -> (Arc<MachinesHost>, tempfile::TempDir, Arc<MemoryKeyring>) {
    let directory = tempfile::tempdir().expect("temp dir");
    let keyring = Arc::new(MemoryKeyring::default());
    let pins = PinStore::new(directory.path().join("pins"), keyring.clone())
        .expect("a test pin directory is safe for ssh");
    let links = MachineLinks::new(
        Arc::new(MemoryStore::default()),
        Arc::new(pins),
        Arc::new(FixedScanner),
        connector,
        Arc::new(TokioClock),
        LinkConfig::default(),
    );
    let host = MachinesHost::new(Arc::new(links)).expect("host");
    (Arc::new(host), directory, keyring)
}

/// Adds a machine and pins the fixed key for it, the way the wizard does.
pub(crate) fn enrolled_machine(
    host: &MachinesHost,
    window: &mut gpui::VisualTestContext,
) -> MachineRecord {
    let machine = host
        .add_machine(NewMachine {
            display_name: "vps-agents".to_string(),
            host: "203.0.113.42".to_string(),
            port: 22,
            user: "dbflux-operator".to_string(),
            identity_file: None,
            remote_socket_path: dbflux_machine_link::DEFAULT_REMOTE_SOCKET.to_string(),
        })
        .expect("add");
    window.executor().allow_parking();
    let executor = window.foreground_executor();
    let pending = executor
        .block_test(host.begin_enrollment(machine.id()))
        .expect("the scan task ran")
        .expect("the scan found the key");
    executor
        .block_test(host.confirm_enrollment(pending, KEY_FINGERPRINT.to_string()))
        .expect("the confirm task ran")
        .expect("the fingerprint matches")
}

/// Lets the host's runtime and the background tasks finish: they wake this
/// test from other threads, so the executor must be allowed to wait.
pub(crate) fn wait_until(
    window: &mut gpui::VisualTestContext,
    mut done: impl FnMut(&mut gpui::VisualTestContext) -> bool,
) {
    window.executor().allow_parking();
    for _ in 0..500 {
        window.run_until_parked();
        if done(window) {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    panic!("the dialog did not settle");
}
