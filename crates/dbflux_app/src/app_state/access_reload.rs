//! Reading the SSH tunnels again after they changed outside this state.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use dbflux_core::SshTunnelProfile;
use dbflux_core::access::AccessKind;
use dbflux_storage::error::StorageError;
use uuid::Uuid;

use super::AppState;
use crate::config_loader::load_ssh_access_at;

/// What tells whether a read of the database is older than the lists.
#[derive(Default)]
pub(super) struct AccessWriteMarks {
    /// Grows with every write handed to the sink and every one that ends.
    changes: u64,
    /// Writes of the sink that have not ended.
    pending: usize,
}

impl AccessWriteMarks {
    pub(super) fn submitted(&mut self) {
        self.changes += 1;
        self.pending += 1;
    }

    pub(super) fn finished(&mut self, by_sink: bool) {
        self.changes += 1;
        if by_sink {
            self.pending = self.pending.saturating_sub(1);
        }
    }
}

/// A read of the SSH tunnels still to be made, on any thread.
pub struct SshAccessReload {
    database: PathBuf,
    changes: u64,
}

/// What [`SshAccessReload::read`] found.
pub struct SshAccessRead {
    tunnels: Vec<SshTunnelProfile>,
    /// The tunnel of each connection that dials through one.
    connections: HashMap<Uuid, Uuid>,
    changes: u64,
}

impl SshAccessReload {
    pub fn read(self) -> Result<SshAccessRead, StorageError> {
        let (tunnels, connections) = load_ssh_access_at(&self.database)?;

        Ok(SshAccessRead {
            tunnels,
            connections,
            changes: self.changes,
        })
    }
}

impl AppState {
    pub fn ssh_access_reload(&self) -> SshAccessReload {
        SshAccessReload {
            database: self.storage_runtime.dbflux_db_path().to_path_buf(),
            changes: self.access_write_marks.changes,
        }
    }

    /// Takes the tunnels of `read`, and the tunnel each connection names in
    /// it. A connection that is not stored yet keeps the tunnel chosen for it if
    /// there is one. Open connections are left as they are. `false` when a write of
    /// this state is not in `read`: read again.
    pub fn apply_ssh_access(&mut self, read: SshAccessRead) -> bool {
        let marks = &self.access_write_marks;
        if marks.pending > 0 || marks.changes != read.changes {
            return false;
        }

        let known: HashSet<Uuid> = read.tunnels.iter().map(|tunnel| tunnel.id).collect();
        self.facade.ssh_tunnels.items = read.tunnels;
        for profile in &mut self.facade.profiles.profiles {
            if let Some(AccessKind::Ssh {
                ssh_tunnel_profile_id,
            }) = &mut profile.access_kind
                && let Some(stored) = read.connections.get(&profile.id)
                && !(known.contains(ssh_tunnel_profile_id)
                    && self.access_writes.dirty_profiles.contains(&profile.id))
            {
                *ssh_tunnel_profile_id = *stored;
            }
        }

        true
    }
}
