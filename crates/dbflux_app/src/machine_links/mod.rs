//! The desktop's linked machines: [`MachinesHost`] owns the machine records,
//! the pin store and one supervised SSH link per enrolled machine, and runs
//! them on a Tokio runtime of its own, because the UI executor is not one.
//!
//! Everything here is GPUI-free. A view calls the blocking methods
//! ([`MachinesHost::machines`], [`MachinesHost::add_machine`],
//! [`MachinesHost::unlink`]) from a background task, awaits the handles of
//! the async ones, and subscribes to a link's state with
//! [`MachinesHost::subscribe`]; a `watch` receiver wakes on any executor.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use dbflux_core::SecretStore;
use dbflux_ipc::daemon_socket::{OperatorOp, OperatorReply};
pub use dbflux_machine_link::LinkState;
use dbflux_machine_link::{
    EnrollmentError, LinkError, LinksError, MachineLink, MachineLinks, MachineRecord, NewMachine,
    PendingEnrollment,
};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::watch;
use tokio::task::JoinHandle;

mod confirmations;
mod health;
mod remote;
mod transport;

pub use confirmations::{PendingConfirmation, RemoteConfirmations};
pub use dbflux_machine_link::{PinProblem, UnreachableReason};
pub use health::{MachineHealth, MachineHealthWatch};
pub use remote::{RemoteProfileEntry, RemoteProfiles};
pub use transport::MachineTransport;

#[cfg(test)]
mod tests;

/// The directory under the database's directory that holds the pin files.
const PIN_DIRECTORY: &str = "machine-pins";

/// How long a link waits for the requests in flight before it is released.
const RETIRE_STEP: std::time::Duration = std::time::Duration::from_millis(100);
const RETIRE_ATTEMPTS: u32 = 100;

struct LiveLink {
    /// `None` once the link was shut down on purpose. Shared with the
    /// requests in flight, so a statement never holds the registry's lock.
    link: Option<Arc<MachineLink>>,
    state: watch::Receiver<LinkState>,
}

/// Why the host could not be built.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostUnavailable(pub String);

impl std::fmt::Display for HostUnavailable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

impl std::error::Error for HostUnavailable {}

pub struct MachinesHost {
    links: Arc<MachineLinks>,
    runtime: Option<Runtime>,
    live: Mutex<HashMap<String, LiveLink>>,
    /// Held across every start, restart, stop and removal of a link, so an
    /// unlink cannot interleave with a reconnect that is still replacing the
    /// link it removes.
    lifecycle: Mutex<()>,
}

impl MachinesHost {
    /// The production wiring: records in the database at `database`, pins in
    /// a `machine-pins` directory beside it, their integrity copies in
    /// `keyring`.
    pub fn production(
        database: &Path,
        keyring: Arc<dyn SecretStore>,
    ) -> Result<Self, HostUnavailable> {
        let directory = database
            .parent()
            .map(|parent| parent.join(PIN_DIRECTORY))
            .ok_or_else(|| HostUnavailable("the database has no directory".to_string()))?;
        let links = MachineLinks::production(database.to_path_buf(), directory, keyring)
            .map_err(|error| HostUnavailable(error.to_string()))?;
        Self::new(Arc::new(links))
    }

    pub fn new(links: Arc<MachineLinks>) -> Result<Self, HostUnavailable> {
        let runtime = Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("dbflux-machine-links")
            .enable_all()
            .build()
            .map_err(|error| HostUnavailable(error.to_string()))?;
        Ok(Self {
            links,
            runtime: Some(runtime),
            live: Mutex::new(HashMap::new()),
            lifecycle: Mutex::new(()),
        })
    }

    fn runtime(&self) -> &Runtime {
        #[expect(clippy::expect_used, reason = "the runtime is only taken out in Drop")]
        self.runtime.as_ref().expect("the runtime lives until drop")
    }

    fn live(&self) -> std::sync::MutexGuard<'_, HashMap<String, LiveLink>> {
        self.live.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn lifecycle(&self) -> std::sync::MutexGuard<'_, ()> {
        self.lifecycle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Every linked machine. Blocks on the database.
    pub fn machines(&self) -> Result<Vec<MachineRecord>, LinksError> {
        self.links.list()
    }

    /// Saves a new, unenrolled machine. Blocks on the database.
    pub fn add_machine(&self, machine: NewMachine) -> Result<MachineRecord, LinksError> {
        self.links.add_machine(machine)
    }

    /// Starts the link of every enrolled machine that has none. Returns the
    /// machines whose link could not start.
    pub fn start_links(&self, machines: &[MachineRecord]) -> Vec<(String, LinksError)> {
        let mut failures = Vec::new();
        for machine in machines {
            if machine.pinned_fingerprint().is_none() || self.live().contains_key(machine.id()) {
                continue;
            }
            if let Err(error) = self.connect(machine.id()) {
                failures.push((machine.id().to_string(), error));
            }
        }
        failures
    }

    /// Starts the supervised link of an enrolled machine.
    pub fn connect(&self, id: &str) -> Result<(), LinksError> {
        let _lifecycle = self.lifecycle();
        self.connect_locked(id)
    }

    fn connect_locked(&self, id: &str) -> Result<(), LinksError> {
        let _entered = self.runtime().enter();
        let link = self.links.connect(id)?;
        let state = link.subscribe();
        self.live().insert(
            id.to_string(),
            LiveLink {
                link: Some(Arc::new(link)),
                state,
            },
        );
        Ok(())
    }

    /// Ends a link. A statement still in flight holds the link, so it is
    /// given a moment to finish; after that the link is released and ends
    /// with the last request that holds it.
    fn retire(&self, link: Arc<MachineLink>) {
        self.runtime().block_on(async move {
            let mut link = link;
            for _ in 0..RETIRE_ATTEMPTS {
                match Arc::try_unwrap(link) {
                    Ok(owned) => return owned.shutdown().await,
                    Err(shared) => link = shared,
                }
                tokio::time::sleep(RETIRE_STEP).await;
            }
            log::warn!("a machine link is still serving a request and ends when it finishes");
        });
    }

    /// Sends one operator request on a machine's link. The handle resolves on
    /// the host's runtime and can be awaited from any executor.
    pub fn request(
        &self,
        machine_id: &str,
        op: OperatorOp,
    ) -> JoinHandle<Result<OperatorReply, LinkError>> {
        let link = self
            .live()
            .get(machine_id)
            .and_then(|live| live.link.clone());
        self.runtime().spawn(async move {
            match link {
                Some(link) => link.request(op).await,
                None => Err(LinkError::NotConnected),
            }
        })
    }

    /// Closes the machine's link, if it has one, and starts a new one, so the
    /// backoff restarts. Used by Connect on an unreachable machine and by
    /// Check again after a pin problem stopped the link. Blocks until the old
    /// link has ended.
    pub fn reconnect(&self, id: &str) -> Result<(), LinksError> {
        let _lifecycle = self.lifecycle();
        let link = self.live().get_mut(id).and_then(|live| live.link.take());
        if let Some(link) = link {
            self.retire(link);
        }
        self.connect_locked(id)
    }

    /// Closes a machine's link. Its state stays observable as `Stopped`.
    pub fn disconnect(&self, id: &str) {
        let _lifecycle = self.lifecycle();
        let link = self.live().get_mut(id).and_then(|live| live.link.take());
        if let Some(link) = link {
            let runtime = self.runtime().handle().clone();
            runtime.spawn(async move {
                let mut link = link;
                for _ in 0..RETIRE_ATTEMPTS {
                    match Arc::try_unwrap(link) {
                        Ok(owned) => return owned.shutdown().await,
                        Err(shared) => link = shared,
                    }
                    tokio::time::sleep(RETIRE_STEP).await;
                }
            });
        }
    }

    /// The state of a machine's link, `None` when it has never had one.
    pub fn link_state(&self, id: &str) -> Option<LinkState> {
        self.live().get(id).map(|live| live.state.borrow().clone())
    }

    /// A receiver that wakes on every state change of a machine's link.
    pub fn subscribe(&self, id: &str) -> Option<watch::Receiver<LinkState>> {
        self.live().get(id).map(|live| live.state.clone())
    }

    /// Fetches the machine's host key for the user to compare. Nothing is
    /// written. The handle resolves on the host's runtime.
    pub fn begin_enrollment(&self, id: &str) -> JoinHandle<Result<PendingEnrollment, LinksError>> {
        let links = self.links.clone();
        let id = id.to_string();
        self.runtime()
            .spawn(async move { links.begin_enrollment(&id).await })
    }

    /// Fetches the host key of a machine that is not stored. Nothing is saved
    /// until the pending enrollment is confirmed, which stores the record and
    /// the pin together.
    pub fn begin_new_enrollment(
        &self,
        machine: NewMachine,
    ) -> JoinHandle<Result<PendingEnrollment, LinksError>> {
        let links = self.links.clone();
        self.runtime()
            .spawn(async move { links.begin_new_enrollment(machine).await })
    }

    /// Pins the key for the fingerprint the user typed back, and starts the
    /// machine's link.
    pub fn confirm_enrollment(
        &self,
        pending: PendingEnrollment,
        typed_fingerprint: String,
    ) -> JoinHandle<Result<MachineRecord, EnrollmentError>> {
        self.runtime()
            .spawn(async move { pending.confirm(&typed_fingerprint).await })
    }

    /// Forgets a machine: closes its link, then removes its pin and record
    /// together. Blocks on the file system, the keyring and the database.
    /// When the removal fails the machine is still linked, so its link is
    /// started again, or its stopped entry put back when it was stopped on
    /// purpose.
    pub fn unlink(&self, id: &str) -> Result<bool, LinksError> {
        let _lifecycle = self.lifecycle();
        let (link, stopped_state) = match self.live().remove(id) {
            Some(LiveLink {
                link: Some(link), ..
            }) => (Some(link), None),
            Some(LiveLink { link: None, state }) => (None, Some(state)),
            None => (None, None),
        };
        let had_link = link.is_some();
        if let Some(link) = link {
            self.retire(link);
        }
        let result = self.links.unlink(id);
        if result.is_err() {
            if had_link {
                if let Err(error) = self.connect_locked(id) {
                    log::warn!(
                        "machine {id} could not be unlinked and its link did not restart: {error}"
                    );
                }
            } else if let Some(state) = stopped_state {
                self.live()
                    .insert(id.to_string(), LiveLink { link: None, state });
            }
        }
        result
    }
}

impl Drop for MachinesHost {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}
