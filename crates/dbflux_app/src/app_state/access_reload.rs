//! Reading the SSH tunnels again after they changed outside this state.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use dbflux_core::access::AccessKind;
use dbflux_core::{ConnectionProfile, SshTunnelProfile};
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
    /// Reads started, and the newest one adopted.
    started: u64,
    adopted: u64,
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
    place: u64,
}

/// What [`SshAccessReload::read`] found.
pub struct SshAccessRead {
    tunnels: Vec<SshTunnelProfile>,
    /// The tunnel of each connection that dials through one.
    connections: HashMap<Uuid, Uuid>,
    changes: u64,
    place: u64,
}

impl SshAccessReload {
    pub fn read(self) -> Result<SshAccessRead, StorageError> {
        let (tunnels, connections) = load_ssh_access_at(&self.database)?;

        Ok(SshAccessRead {
            tunnels,
            connections,
            changes: self.changes,
            place: self.place,
        })
    }
}

impl AppState {
    /// Leads `profile` to the tunnel it means when it was filled in before sync
    /// gave that tunnel another id.
    pub(super) fn follow_renamed_tunnel(&self, profile: &mut ConnectionProfile) {
        let Some(AccessKind::Ssh {
            ssh_tunnel_profile_id: named,
        }) = &mut profile.access_kind
        else {
            return;
        };
        if self.facade.ssh_tunnels.items.iter().any(|t| t.id == *named) {
            return;
        }

        let renamed = self
            .storage_runtime
            .change_tracking()
            .and_then(|tracking| tracking.renamed_tunnel(&named.to_string()));
        match renamed {
            Ok(Some(id)) => *named = Uuid::parse_str(&id).unwrap_or(*named),
            Ok(None) => {}
            Err(error) => log::warn!("Could not look for the new id of a tunnel: {error}"),
        }
    }

    pub fn ssh_access_reload(&mut self) -> SshAccessReload {
        self.access_write_marks.started += 1;

        SshAccessReload {
            database: self.storage_runtime.dbflux_db_path().to_path_buf(),
            changes: self.access_write_marks.changes,
            place: self.access_write_marks.started,
        }
    }

    /// Takes the tunnels of `read`, and the tunnel each connection names in
    /// it. A connection that is not stored yet keeps the tunnel chosen for it if
    /// there is one. Open connections are left as they are. `false` when a write of
    /// this state is not in `read`: read again. A read that started before the
    /// one adopted last changes nothing.
    pub fn apply_ssh_access(&mut self, read: SshAccessRead) -> bool {
        let marks = &mut self.access_write_marks;
        if read.place < marks.adopted {
            return true;
        }
        if marks.pending > 0 || marks.changes != read.changes {
            return false;
        }
        marks.adopted = read.place;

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
