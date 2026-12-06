//! The storage writes of proxy profiles, SSH tunnel profiles and auth
//! profiles.
//!
//! `AppState` changes its in-memory lists exactly as before and describes the
//! storage side of each change as one [`AccessWrite`]: save this one profile,
//! or delete this id. Until a sink is installed the write runs on the calling
//! thread, which is what bootstrap and non-UI callers rely on. With a sink
//! installed, the write is handed over to run elsewhere, and the writer calls
//! `AppState::finish_access_write` with the outcome when it is done.
//!
//! An auth profile also has secret fields that live in the OS keyring. An
//! [`AccessWrite`] never carries their values: it crosses threads and is
//! printed in audit and debug output. `AppState` keeps the values on the
//! foreground, keyed by the write's [`AuthWriteTicket`], and runs the keyring
//! steps that depend on the row write when the write completes.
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
    AuthProfileRow, delete_auth_profile, delete_auth_profile_at, delete_proxy_profile,
    delete_proxy_profile_at, delete_ssh_tunnel, delete_ssh_tunnel_at, save_auth_profile,
    save_auth_profile_at, save_proxy_profile, save_proxy_profile_at, save_ssh_tunnel,
    save_ssh_tunnel_at,
};

/// Takes the writes `AppState` would otherwise run on the calling thread.
pub trait AccessWriteSink: Send + Sync {
    /// Accepts one write. Writes reach storage in the order they are
    /// submitted.
    fn submit(&self, write: AccessWrite);
}

/// Names an auth profile write whose keyring steps are waiting for it on the
/// foreground. It carries no secret.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AuthWriteTicket(pub(crate) u64);

/// What one write stores.
#[derive(Debug, Clone)]
pub enum AccessWriteKind {
    SaveProxy(ProxyProfile),
    DeleteProxy(Uuid),
    SaveSshTunnel(SshTunnelProfile),
    DeleteSshTunnel(Uuid),
    /// The row and the names of the secret fields of an auth profile, never
    /// the secret values.
    SaveAuthProfile {
        row: AuthProfileRow,
        ticket: AuthWriteTicket,
    },
    DeleteAuthProfile {
        id: Uuid,
        ticket: AuthWriteTicket,
    },
}

/// Which kind of profile a write is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessWriteSubject {
    Proxy,
    SshTunnel,
    AuthProfile,
}

/// What an auth profile save came to, once the row write has an outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthWriteOutcome {
    /// The row write failed; no secret was written, and the failure is
    /// reported by whoever ran the write.
    RowNotStored,
    /// The row is stored. `secrets_persisted` is `false` when at least one
    /// secret field could not be written to the keyring (vacuously `true` for
    /// a profile without secret fields).
    Stored { secrets_persisted: bool },
}

impl AuthWriteOutcome {
    /// Whether every secret of the profile is in the keyring: `false` when
    /// the row was not stored.
    pub fn secrets_persisted(self) -> bool {
        matches!(
            self,
            Self::Stored {
                secrets_persisted: true
            }
        )
    }
}

/// What `AppState::add_auth_profile` and `update_auth_profile` hand back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthProfileSave {
    /// No sink is installed: the write ran on the calling thread.
    Finished(AuthWriteOutcome),
    /// The write went to the sink. The outcome arrives through the
    /// [`AuthWriteCompletion`] that `finish_access_write` returns for this
    /// ticket.
    Deferred(AuthWriteTicket),
}

/// The outcome of a deferred auth profile save.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthWriteCompletion {
    pub ticket: AuthWriteTicket,
    pub outcome: AuthWriteOutcome,
}

/// The audit event a write records once its outcome is known.
#[derive(Debug, Clone)]
pub(crate) struct AccessWriteAudit {
    pub action: AuditAction,
    pub object_type: &'static str,
    pub object_id: String,
    pub summary: String,
}

/// One storage write of a proxy, SSH tunnel or auth profile, with the audit
/// event it records.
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

    /// Which kind of profile the write is for.
    pub fn subject(&self) -> AccessWriteSubject {
        match self.kind {
            AccessWriteKind::SaveProxy(_) | AccessWriteKind::DeleteProxy(_) => {
                AccessWriteSubject::Proxy
            }
            AccessWriteKind::SaveSshTunnel(_) | AccessWriteKind::DeleteSshTunnel(_) => {
                AccessWriteSubject::SshTunnel
            }
            AccessWriteKind::SaveAuthProfile { .. } | AccessWriteKind::DeleteAuthProfile { .. } => {
                AccessWriteSubject::AuthProfile
            }
        }
    }

    /// Whether the write stores a profile, as opposed to deleting one.
    pub fn is_save(&self) -> bool {
        matches!(
            self.kind,
            AccessWriteKind::SaveProxy(_)
                | AccessWriteKind::SaveSshTunnel(_)
                | AccessWriteKind::SaveAuthProfile { .. }
        )
    }

    /// Whether a connection profile save must wait for this write. Connection
    /// profiles hold foreign keys to proxy and tunnel rows; they hold none to
    /// auth profile rows, so an auth write never holds a profile save back.
    pub(crate) fn holds_back_profile_saves(&self) -> bool {
        matches!(
            self.kind,
            AccessWriteKind::SaveProxy(_) | AccessWriteKind::SaveSshTunnel(_)
        )
    }

    /// The ticket of the keyring steps waiting for this write, for an auth
    /// profile write.
    pub(crate) fn auth_ticket(&self) -> Option<AuthWriteTicket> {
        match &self.kind {
            AccessWriteKind::SaveAuthProfile { ticket, .. }
            | AccessWriteKind::DeleteAuthProfile { ticket, .. } => Some(*ticket),
            _ => None,
        }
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
            AccessWriteKind::SaveAuthProfile { row, .. } => save_auth_profile(runtime, row),
            AccessWriteKind::DeleteAuthProfile { id, .. } => delete_auth_profile(runtime, *id),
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
            AccessWriteKind::SaveAuthProfile { row, .. } => save_auth_profile_at(db_path, row),
            AccessWriteKind::DeleteAuthProfile { id, .. } => delete_auth_profile_at(db_path, *id),
        }
    }
}

/// What an auth profile write leaves for its completion. Foreground only: it
/// holds secret values, so it never goes into an [`AccessWrite`]. It is taken
/// out when the write completes, whatever the outcome, which drops (and
/// zeroizes) the values.
pub(crate) enum PendingAuthWrite {
    Save {
        /// The values of the secret fields as the save asked for them.
        values: std::collections::HashMap<String, dbflux_core::secrecy::SecretString>,
        /// Fields the previous version of the profile had and this one does
        /// not. Their keyring entries are deleted once the row is stored.
        orphaned_fields: Vec<String>,
        profile_id: Uuid,
    },
    Delete {
        /// The secret fields of the removed profile.
        fields: Vec<String>,
        profile_id: Uuid,
    },
}

/// What `AppState` tracks about deferred access writes.
#[derive(Default)]
pub(crate) struct AccessWriteState {
    /// The keyring steps waiting for an auth profile write, by ticket.
    pub pending_auth: std::collections::HashMap<AuthWriteTicket, PendingAuthWrite>,
    pub next_auth_ticket: u64,
    /// Names (never values) of keyring fields an update dropped from the
    /// profile but whose row write failed, by profile id. The stored row
    /// still references them, so they are kept; the next stored update or
    /// the removal of the profile deletes them. Memory only: after a restart
    /// the stored row is the truth and nothing is orphaned.
    pub unconfirmed_orphans: std::collections::HashMap<Uuid, std::collections::BTreeSet<String>>,
    pub sink: Option<Arc<dyn AccessWriteSink>>,
    /// Saves handed to the sink whose outcome has not come back yet.
    pub outstanding_saves: usize,
    /// A connection profile save was asked for while a save was outstanding.
    /// Connection profiles hold foreign keys to proxy and tunnel rows, so the
    /// profiles are saved once the rows they may point at are stored.
    pub profiles_save_waiting: AtomicBool,
}
