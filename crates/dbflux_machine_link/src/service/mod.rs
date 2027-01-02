//! The one object the UI holds: machines, enrollment and live links.
//!
//! It wires the store, the pin store, the scanner and the connector together
//! and exposes the operations a "link a machine" flow needs, so a view never
//! touches a pin file, a keyring or `ssh` itself. Store and pin operations
//! block (SQLite, the keyring, the file system): call them from a background
//! task, never from the UI thread.

use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use dbflux_core::SecretStore;

use crate::agent_session::{AgentSessionError, AgentStream};
use crate::argv::UnsafeSshPath;
use crate::backoff::{Clock, TokioClock};
use crate::connector::{Connector, SshConnector};
use crate::enrollment::{EnrollmentError, HostKeyScanner, KeyscanProcess, PendingEnrollment};
use crate::pin::{PinStore, PinWriteError};
use crate::record::{
    EnrollmentState, InvalidRecord, MachineRecord, MachineStore, NewMachine, StoreError,
};
use crate::store::SqliteMachineStore;
use crate::supervisor::{LinkConfig, LinkDeps, MachineLink};

/// Why a machine operation failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinksError {
    Invalid(InvalidRecord),
    Store(StoreError),
    UnknownMachine,
    /// The machine has no confirmed pin, so it cannot connect.
    NotEnrolled,
    /// The machine already has a supervised link that has not stopped.
    AlreadyConnected,
    Enrollment(EnrollmentError),
    Pin(PinWriteError),
}

impl fmt::Display for LinksError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(error) => write!(formatter, "{error}"),
            Self::Store(error) => write!(formatter, "{error}"),
            Self::UnknownMachine => write!(formatter, "the machine does not exist"),
            Self::NotEnrolled => write!(
                formatter,
                "the machine's host key is not pinned yet; enroll it first"
            ),
            Self::AlreadyConnected => write!(
                formatter,
                "the machine already has a link; shut it down before connecting again"
            ),
            Self::Enrollment(error) => write!(formatter, "{error}"),
            Self::Pin(error) => write!(formatter, "{error}"),
        }
    }
}

impl std::error::Error for LinksError {}

pub struct MachineLinks {
    store: Arc<dyn MachineStore>,
    pins: Arc<PinStore>,
    scanner: Arc<dyn HostKeyScanner>,
    connector: Arc<dyn Connector>,
    clock: Arc<dyn Clock>,
    config: LinkConfig,
    /// One entry per machine that was connected: alive while its supervisor
    /// task runs, so a second `connect` cannot start a second SSH process.
    links: Mutex<HashMap<String, Weak<()>>>,
}

impl MachineLinks {
    pub fn new(
        store: Arc<dyn MachineStore>,
        pins: Arc<PinStore>,
        scanner: Arc<dyn HostKeyScanner>,
        connector: Arc<dyn Connector>,
        clock: Arc<dyn Clock>,
        config: LinkConfig,
    ) -> Self {
        Self {
            store,
            pins,
            scanner,
            connector,
            clock,
            config,
            links: Mutex::new(HashMap::new()),
        }
    }

    /// The real wiring: records in `database`, pins in `pin_directory` with
    /// their integrity copy in `keyring`, the system `ssh`. A pin directory
    /// OpenSSH could misread is refused here, not at the first connection.
    pub fn production(
        database: PathBuf,
        pin_directory: PathBuf,
        keyring: Arc<dyn SecretStore>,
    ) -> Result<Self, UnsafeSshPath> {
        Ok(Self::new(
            Arc::new(SqliteMachineStore::new(database)),
            Arc::new(PinStore::new(pin_directory, keyring)?),
            Arc::new(KeyscanProcess::new()),
            Arc::new(SshConnector::new()),
            Arc::new(TokioClock),
            LinkConfig::default(),
        ))
    }

    pub fn list(&self) -> Result<Vec<MachineRecord>, LinksError> {
        self.store.list().map_err(LinksError::Store)
    }

    pub fn get(&self, id: &str) -> Result<Option<MachineRecord>, LinksError> {
        self.store.get(id).map_err(LinksError::Store)
    }

    /// Adds a machine. It starts unenrolled and cannot connect until its
    /// fingerprint is confirmed.
    pub fn add_machine(&self, machine: NewMachine) -> Result<MachineRecord, LinksError> {
        let record = MachineRecord::new(machine).map_err(LinksError::Invalid)?;
        self.store.upsert(&record).map_err(LinksError::Store)?;
        Ok(record)
    }

    /// Fetches the machine's host key and returns it for the user to compare.
    /// Nothing is written until [`PendingEnrollment::confirm`].
    pub async fn begin_enrollment(&self, id: &str) -> Result<PendingEnrollment, LinksError> {
        let machine = self.get(id)?.ok_or(LinksError::UnknownMachine)?;
        PendingEnrollment::begin(
            machine,
            self.scanner.as_ref(),
            self.store.clone(),
            self.pins.clone(),
        )
        .await
        .map_err(LinksError::Enrollment)
    }

    /// Fetches the host key of a machine that is not stored yet. The fields
    /// are validated first; the record and the pin are stored together by
    /// [`PendingEnrollment::confirm`], and nothing is stored before it.
    pub async fn begin_new_enrollment(
        &self,
        machine: NewMachine,
    ) -> Result<PendingEnrollment, LinksError> {
        let record = MachineRecord::new(machine).map_err(LinksError::Invalid)?;
        PendingEnrollment::begin_new(
            record,
            self.scanner.as_ref(),
            self.store.clone(),
            self.pins.clone(),
        )
        .await
        .map_err(LinksError::Enrollment)
    }

    /// Starts the supervised connection to an enrolled machine. Must run
    /// inside a Tokio runtime.
    pub fn connect(&self, id: &str) -> Result<MachineLink, LinksError> {
        let machine = self.get(id)?.ok_or(LinksError::UnknownMachine)?;
        if machine.enrollment() != EnrollmentState::Pinned {
            return Err(LinksError::NotEnrolled);
        }
        let mut links = self.links.lock().unwrap_or_else(PoisonError::into_inner);
        links.retain(|_, running| running.strong_count() > 0);
        if links.contains_key(id) {
            return Err(LinksError::AlreadyConnected);
        }
        let link = MachineLink::spawn(
            machine,
            LinkDeps {
                pins: self.pins.clone(),
                connector: self.connector.clone(),
                clock: self.clock.clone(),
            },
            self.config.clone(),
        );
        links.insert(id.to_string(), link.running());
        Ok(link)
    }

    /// Opens a connection of its own to an enrolled machine and turns it into
    /// `agent`'s MCP stream. It neither needs nor disturbs the supervised link,
    /// which may belong to another process.
    pub async fn open_agent_session(
        &self,
        id: &str,
        agent: &str,
    ) -> Result<AgentStream, AgentSessionError> {
        let store = self.store.clone();
        let pins = self.pins.clone();
        let id = id.to_string();
        // SQLite and the keyring block, the latter for seconds.
        let checked = tokio::task::spawn_blocking(move || {
            let machine = store
                .get(&id)
                .map_err(LinksError::Store)
                .and_then(|machine| machine.ok_or(LinksError::UnknownMachine))
                .map_err(AgentSessionError::Machine)?;
            if machine.enrollment() != EnrollmentState::Pinned {
                return Err(AgentSessionError::Machine(LinksError::NotEnrolled));
            }
            let pin = pins.verify(&machine).map_err(AgentSessionError::Pin)?;
            Ok((machine, pin))
        })
        .await;
        let (machine, pin) = checked.map_err(|error| {
            AgentSessionError::Machine(LinksError::Store(StoreError(error.to_string())))
        })??;

        AgentStream::open(
            &machine,
            pin,
            self.connector.as_ref(),
            &self.config.client,
            agent,
        )
        .await
    }

    /// Forgets a machine: its pin, the keyring copy and its record. Linking it
    /// again starts a new enrollment, which is how a changed server key is
    /// accepted after the user compares the new fingerprint.
    ///
    /// The pin file and the record go together: a failure removing the file
    /// leaves both in place for a retry, and a failure deleting the record
    /// puts the pin file back. The keyring copy is removed last and
    /// a failure there is logged, not returned, because by then the machine is
    /// already gone and a retry would find nothing; the leftover is a digest
    /// under the machine's own id, which no later enrollment reuses (a new
    /// link gets a new id), so it cannot vouch for anything.
    pub fn unlink(&self, id: &str) -> Result<bool, LinksError> {
        let _exclusive = self.pins.exclusive().map_err(LinksError::Pin)?;
        let aside = self.pins.set_aside(id).map_err(LinksError::Pin)?;
        let deleted = match self.store.delete(id) {
            Ok(deleted) => deleted,
            Err(error) => {
                if aside.is_some()
                    && let Err(restore_error) = self.pins.restore_aside(id)
                {
                    log::error!(
                        "machine {id} could not be unlinked and its pin file could not be put back: {restore_error}"
                    );
                }
                return Err(LinksError::Store(error));
            }
        };
        // Also without a pin file of its own: an unlink interrupted after moving
        // the pin aside leaves only the moved file for the retry to find.
        if let Err(error) = self.pins.discard_aside(id) {
            log::warn!("machine {id} was unlinked but its moved-aside pin file remains: {error}");
        }
        if let Err(error) = self.pins.remove_keyring_copy(id) {
            log::warn!(
                "machine {id} was unlinked but its keyring copy of the pin remains: {error}"
            );
        }
        Ok(deleted)
    }
}

#[cfg(test)]
mod tests;
