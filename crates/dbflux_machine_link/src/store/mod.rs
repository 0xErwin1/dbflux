//! The machine records in `dbflux.db`, through `dbflux_storage`'s repository.
//!
//! The repository holds a SQLite connection that never leaves its thread, and
//! machine operations are rare, so each call opens its own: the store is
//! `Send + Sync` and carries only a path.

use std::path::{Path, PathBuf};

use dbflux_storage::repositories::linked_machines::{LinkedMachineDto, LinkedMachinesRepository};

use crate::record::{EnrollmentState, MachineRecord, MachineStore, NewMachine, StoreError};

pub struct SqliteMachineStore {
    database: PathBuf,
}

impl SqliteMachineStore {
    /// A store over the database at `database`, which must already be migrated
    /// (opening the app's `StorageRuntime` does that).
    pub fn new(database: PathBuf) -> Self {
        Self { database }
    }

    fn repository(&self) -> Result<LinkedMachinesRepository, StoreError> {
        LinkedMachinesRepository::open_at(&self.database).map_err(store_error)
    }
}

fn store_error(error: dbflux_storage::error::StorageError) -> StoreError {
    StoreError(error.to_string())
}

fn to_dto(machine: &MachineRecord) -> LinkedMachineDto {
    LinkedMachineDto {
        id: machine.id().to_string(),
        display_name: machine.display_name().to_string(),
        host: machine.host().to_string(),
        port: machine.port(),
        user: machine.user().to_string(),
        identity_file: machine
            .identity_file()
            .map(|path| path.to_string_lossy().into_owned()),
        remote_socket_path: machine.remote_socket_path().to_string(),
        pinned_fingerprint: machine.pinned_fingerprint().map(str::to_string),
        enrollment: machine.enrollment().as_str().to_string(),
    }
}

/// Rebuilds a record from a row, revalidating it: a row that fails is not safe
/// to put on a command line.
fn from_dto(row: LinkedMachineDto) -> Result<MachineRecord, StoreError> {
    let enrollment = match (
        EnrollmentState::parse(&row.enrollment),
        &row.pinned_fingerprint,
    ) {
        (Some(EnrollmentState::Pinned), Some(_)) => EnrollmentState::Pinned,
        _ => EnrollmentState::Unenrolled,
    };
    let pinned_fingerprint = match enrollment {
        EnrollmentState::Pinned => row.pinned_fingerprint,
        EnrollmentState::Unenrolled => None,
    };
    MachineRecord::restore(
        row.id,
        NewMachine {
            display_name: row.display_name,
            host: row.host,
            port: row.port,
            user: row.user,
            identity_file: row.identity_file.map(PathBuf::from),
            remote_socket_path: row.remote_socket_path,
        },
        pinned_fingerprint,
        enrollment,
    )
    .map_err(|error| StoreError(error.to_string()))
}

impl MachineStore for SqliteMachineStore {
    fn list(&self) -> Result<Vec<MachineRecord>, StoreError> {
        let rows = self.repository()?.list().map_err(store_error)?;
        let mut machines = Vec::with_capacity(rows.len());
        for row in rows {
            let id = row.id.clone();
            match from_dto(row) {
                Ok(machine) => machines.push(machine),
                Err(error) => log::warn!("skipping linked machine {id}: {error}"),
            }
        }
        Ok(machines)
    }

    fn get(&self, id: &str) -> Result<Option<MachineRecord>, StoreError> {
        self.repository()?
            .get(id)
            .map_err(store_error)?
            .map(from_dto)
            .transpose()
    }

    fn upsert(&self, machine: &MachineRecord) -> Result<(), StoreError> {
        self.repository()?
            .upsert(&to_dto(machine))
            .map_err(store_error)
    }

    fn record_pin(&self, id: &str, fingerprint: &str) -> Result<bool, StoreError> {
        self.repository()?
            .record_pin(id, fingerprint)
            .map_err(store_error)
    }

    fn delete(&self, id: &str) -> Result<bool, StoreError> {
        self.repository()?.delete(id).map_err(store_error)
    }
}

impl SqliteMachineStore {
    /// The database this store reads.
    pub fn database(&self) -> &Path {
        &self.database
    }
}

#[cfg(test)]
mod tests;
