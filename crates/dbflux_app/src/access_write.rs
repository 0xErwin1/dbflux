//! The storage writes of proxy profiles and SSH tunnel profiles.
//!
//! `AppState` changes its in-memory lists exactly as before and describes the
//! storage side of each change as one [`AccessWrite`]: save this one profile,
//! or delete this id. Until a sink is installed the write runs on the calling
//! thread, which is what bootstrap and non-UI callers rely on. With a sink
//! installed, the write is handed over to run elsewhere, and the writer calls
//! `AppState::finish_access_write` with the outcome when it is done.
//!
//! This crate has no GPUI, so the queue and the executor live in the UI base
//! crate; this module only holds what both sides share.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use dbflux_core::observability::AuditAction;
use dbflux_core::{ProxyProfile, SshTunnelProfile};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::error::StorageError;
use uuid::Uuid;

use crate::config_loader::{
    delete_proxy_profile, delete_proxy_profile_at, delete_ssh_tunnel, delete_ssh_tunnel_at,
    save_proxy_profile, save_proxy_profile_at, save_ssh_tunnel, save_ssh_tunnel_at,
};

/// Takes the writes `AppState` would otherwise run on the calling thread.
pub trait AccessWriteSink: Send + Sync {
    /// Accepts one write. Writes reach storage in the order they are
    /// submitted.
    fn submit(&self, write: AccessWrite);
}

/// What one write stores.
#[derive(Debug, Clone)]
pub enum AccessWriteKind {
    SaveProxy(ProxyProfile),
    DeleteProxy(Uuid),
    SaveSshTunnel(SshTunnelProfile),
    DeleteSshTunnel(Uuid),
}

/// The audit event a write records once its outcome is known.
#[derive(Debug, Clone)]
pub(crate) struct AccessWriteAudit {
    pub action: AuditAction,
    pub object_type: &'static str,
    pub object_id: String,
    pub summary: String,
}

/// One storage write of a proxy or SSH tunnel profile, with the audit event
/// it records.
#[derive(Debug, Clone)]
pub struct AccessWrite {
    kind: AccessWriteKind,
    audit: AccessWriteAudit,
}

impl AccessWrite {
    pub(crate) fn new(kind: AccessWriteKind, audit: AccessWriteAudit) -> Self {
        Self { kind, audit }
    }

    pub fn kind(&self) -> &AccessWriteKind {
        &self.kind
    }

    /// Whether the write is for an SSH tunnel profile rather than a proxy.
    pub fn is_ssh_tunnel(&self) -> bool {
        matches!(
            self.kind,
            AccessWriteKind::SaveSshTunnel(_) | AccessWriteKind::DeleteSshTunnel(_)
        )
    }

    /// Whether the write stores a profile, as opposed to deleting one.
    pub fn is_save(&self) -> bool {
        matches!(
            self.kind,
            AccessWriteKind::SaveProxy(_) | AccessWriteKind::SaveSshTunnel(_)
        )
    }

    pub(crate) fn audit(&self) -> &AccessWriteAudit {
        &self.audit
    }

    /// Runs the write through the repository connections of `runtime`.
    pub(crate) fn apply(&self, runtime: &StorageRuntime) -> Result<(), StorageError> {
        match &self.kind {
            AccessWriteKind::SaveProxy(proxy) => save_proxy_profile(runtime, proxy),
            AccessWriteKind::DeleteProxy(id) => delete_proxy_profile(runtime, *id),
            AccessWriteKind::SaveSshTunnel(tunnel) => save_ssh_tunnel(runtime, tunnel),
            AccessWriteKind::DeleteSshTunnel(id) => delete_ssh_tunnel(runtime, *id),
        }
    }

    /// Runs the write over a connection of its own to the database at
    /// `db_path`, so it can run on any thread.
    pub fn apply_at(&self, db_path: &std::path::Path) -> Result<(), StorageError> {
        match &self.kind {
            AccessWriteKind::SaveProxy(proxy) => save_proxy_profile_at(db_path, proxy),
            AccessWriteKind::DeleteProxy(id) => delete_proxy_profile_at(db_path, *id),
            AccessWriteKind::SaveSshTunnel(tunnel) => save_ssh_tunnel_at(db_path, tunnel),
            AccessWriteKind::DeleteSshTunnel(id) => delete_ssh_tunnel_at(db_path, *id),
        }
    }
}

/// What `AppState` tracks about deferred access writes.
#[derive(Default)]
pub(crate) struct AccessWriteState {
    pub sink: Option<Arc<dyn AccessWriteSink>>,
    /// Saves handed to the sink whose outcome has not come back yet.
    pub outstanding_saves: usize,
    /// A connection profile save was asked for while a save was outstanding.
    /// Connection profiles hold foreign keys to proxy and tunnel rows, so the
    /// profiles are saved once the rows they may point at are stored.
    pub profiles_save_waiting: AtomicBool,
}
