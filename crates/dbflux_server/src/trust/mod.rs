//! `dbflux-server trust-client`: registering an agent's client id as a trusted
//! client on a host with no desktop (C2').
//!
//! The daemon maps an agent's kernel uid to a client id, and governance then
//! denies every call of an id no trusted-client row names. The desktop adds that
//! row from Settings → MCP → Clients; a headless host has no window, so this
//! command writes the same row through the same repository
//! (`GovernanceSettingsRepository`), and audits the change as a `Config` event
//! naming the object.
//!
//! # Running next to the daemon
//!
//! The command opens the daemon's own `dbflux.db` (the path comes from
//! `XDG_DATA_HOME`, exactly as the daemon's does), so it runs as the `dbflux`
//! user, and it refuses to run as root: a root-owned database file or `-wal`
//! sidecar would stop the daemon from opening its own storage.
//!
//! Two `trust-client` commands at once would each read the list, change their
//! copy and replace the whole list, and the later write would undo the earlier
//! one. Every change therefore holds an exclusive lock on a sidecar file next to
//! the database ([`TrustLock`]) from before it reads until after its audit row.
//!
//! A daemon that is running does not have to stop first. SQLite in WAL mode
//! admits one writer at a time and the storage layer waits up to five seconds
//! for it, so the two processes cannot corrupt each other. What the daemon does
//! not do is notice the change: it reads the trusted clients once, at start. A
//! registration therefore takes effect at the daemon's next start, and the
//! command says so.

use std::fmt;
use std::io::Write;
use std::path::{Path, PathBuf};

use dbflux_audit::AuditService;
use dbflux_core::observability::actions;
use dbflux_core::observability::types::{EventCategory, EventOutcome, EventRecord, EventSeverity};
use dbflux_core::observability::{EventOrigin, EventSink};
use dbflux_ipc::daemon_socket::UidIdentityMap;
use dbflux_storage::StorageRuntime;
use dbflux_storage::repositories::governance_settings::{
    GovernanceSettingsDto, GovernanceSettingsRepository, TrustedClientDto,
};

use crate::args::{TrustClientAddArgs, TrustClientCommand, TrustClientRemoveArgs};

/// The object type the audit rows of this command name.
const OBJECT_TYPE: &str = "trusted_client";

/// What the operator is told after a change, because the daemon reads its
/// trusted clients once, when it starts.
const RESTART_NOTE: &str = "A running daemon reads its trusted clients when it starts: \
     restart it (systemctl restart dbflux-server.service) for this to take effect, \
     then unlock the store again.";

pub fn run(command: TrustClientCommand) -> i32 {
    let result = refuse_root(effective_uid()).and_then(|()| match command {
        TrustClientCommand::Add(arguments) => add(&arguments),
        TrustClientCommand::List => list(),
        TrustClientCommand::Remove(arguments) => remove(&arguments),
    });
    match result {
        Ok(()) => 0,
        Err(error) => {
            // Nothing is left to report to when stderr itself is closed.
            writeln!(std::io::stderr(), "dbflux-server: {error}").ok();
            2
        }
    }
}

#[derive(Debug)]
pub(crate) enum TrustError {
    /// The command was started as root.
    RunningAsRoot,
    /// The client id is not one the daemon would accept.
    InvalidClientId { problem: String },
    /// `remove` named a client that is not registered.
    NotTrusted { client_id: String },
    /// The database could not be located, opened or written.
    Storage {
        context: &'static str,
        reason: String,
    },
    /// The lock that serializes `trust-client` commands could not be taken.
    Lock { reason: String },
    /// The change was undone because its audit row could not be written.
    AuditFailed { reason: String, restored: bool },
}

impl fmt::Display for TrustError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RunningAsRoot => write!(
                formatter,
                "refusing to run as root: it would create a root-owned dbflux.db that the \
                 daemon (user dbflux) could not open; run it as that user, for example \
                 `runuser -u dbflux -- env XDG_DATA_HOME=/var/lib dbflux-server trust-client ...`"
            ),
            Self::InvalidClientId { problem } => {
                write!(formatter, "not a usable client id: {problem}")
            }
            Self::NotTrusted { client_id } => {
                write!(formatter, "'{client_id}' is not a trusted client")
            }
            Self::Storage { context, reason } => write!(formatter, "{context}: {reason}"),
            Self::Lock { reason } => write!(formatter, "cannot lock the trusted clients: {reason}"),
            Self::AuditFailed { reason, restored } => write!(
                formatter,
                "the audit row could not be written ({reason}); {}",
                if *restored {
                    "the change was undone"
                } else {
                    "the change could NOT be undone: check `trust-client list`"
                }
            ),
        }
    }
}

impl std::error::Error for TrustError {}

fn storage_error(
    context: &'static str,
) -> impl FnOnce(dbflux_storage::error::StorageError) -> TrustError {
    move |error| TrustError::Storage {
        context,
        reason: error.to_string(),
    }
}

#[expect(unsafe_code, reason = "`geteuid` takes no argument and cannot fail")]
fn effective_uid() -> u32 {
    // SAFETY: `geteuid` reads the process's credentials and has no preconditions.
    unsafe { libc::geteuid() }
}

pub(crate) fn refuse_root(uid: u32) -> Result<(), TrustError> {
    if uid == 0 {
        Err(TrustError::RunningAsRoot)
    } else {
        Ok(())
    }
}

/// Whether the daemon would accept this id for an agent. The daemon's identity
/// map owns the rule, so the probe registers the id in an empty one.
pub(crate) fn check_client_id(client_id: &str) -> Result<(), TrustError> {
    UidIdentityMap::default()
        .register(1, client_id)
        .map_err(|error| TrustError::InvalidClientId {
            problem: error.to_string(),
        })
}

/// What `add` did.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum AddOutcome {
    Created,
    Updated,
    Unchanged,
}

fn database_path() -> Result<PathBuf, TrustError> {
    dbflux_storage::paths::dbflux_db_path().map_err(storage_error("cannot locate dbflux.db"))
}

fn open_runtime(path: &Path) -> Result<StorageRuntime, TrustError> {
    StorageRuntime::for_path(path.to_path_buf()).map_err(storage_error("cannot open dbflux.db"))
}

/// An exclusive advisory lock on `<database>.trust.lock`, released when dropped
/// (or when the process ends). Only `trust-client` takes it: the desktop writes
/// through its own process and is not serialized by it.
pub(crate) struct TrustLock {
    _file: std::fs::File,
}

impl TrustLock {
    pub(crate) fn acquire(database: &Path) -> Result<Self, TrustError> {
        let mut name = database.as_os_str().to_owned();
        name.push(".trust.lock");
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(PathBuf::from(name))
            .map_err(|error| TrustError::Lock {
                reason: error.to_string(),
            })?;
        file.lock().map_err(|error| TrustError::Lock {
            reason: error.to_string(),
        })?;
        Ok(Self { _file: file })
    }
}

fn add(arguments: &TrustClientAddArgs) -> Result<(), TrustError> {
    check_client_id(&arguments.client_id)?;
    let path = database_path()?;
    let runtime = open_runtime(&path)?;
    let audit = AuditService::new_sqlite(&path).map_err(|error| TrustError::Storage {
        context: "cannot open the audit log",
        reason: error.to_string(),
    })?;

    let lock = TrustLock::acquire(&path)?;
    let outcome = add_trusted_client(
        &runtime.governance_settings(),
        &audit,
        &arguments.client_id,
        arguments.name.as_deref(),
        effective_uid(),
    )?;
    drop(lock);

    let mut stdout = std::io::stdout().lock();
    let line = match outcome {
        AddOutcome::Created => format!(
            "trusted client '{}' registered in {}\n{RESTART_NOTE}",
            arguments.client_id,
            path.display()
        ),
        AddOutcome::Updated => format!(
            "trusted client '{}' updated in {}\n{RESTART_NOTE}",
            arguments.client_id,
            path.display()
        ),
        AddOutcome::Unchanged => format!(
            "trusted client '{}' is already registered in {}; nothing changed",
            arguments.client_id,
            path.display()
        ),
    };
    writeln!(stdout, "{line}").map_err(|error| TrustError::Storage {
        context: "cannot write to stdout",
        reason: error.to_string(),
    })
}

fn list() -> Result<(), TrustError> {
    let path = database_path()?;
    if !path.exists() {
        return Ok(());
    }
    let runtime = open_runtime(&path)?;
    let clients = runtime
        .governance_settings()
        .get_trusted_clients()
        .map_err(storage_error("cannot read the trusted clients"))?;

    let mut stdout = std::io::stdout().lock();
    for client in clients {
        let state = if client.active != 0 {
            "active"
        } else {
            "inactive"
        };
        writeln!(stdout, "{}\t{state}\t{}", client.client_id, client.name).map_err(|error| {
            TrustError::Storage {
                context: "cannot write to stdout",
                reason: error.to_string(),
            }
        })?;
    }
    Ok(())
}

fn remove(arguments: &TrustClientRemoveArgs) -> Result<(), TrustError> {
    let path = database_path()?;
    if !path.exists() {
        return Err(TrustError::NotTrusted {
            client_id: arguments.client_id.clone(),
        });
    }
    let runtime = open_runtime(&path)?;
    let audit = AuditService::new_sqlite(&path).map_err(|error| TrustError::Storage {
        context: "cannot open the audit log",
        reason: error.to_string(),
    })?;

    let lock = TrustLock::acquire(&path)?;
    remove_trusted_client(
        &runtime.governance_settings(),
        &audit,
        &arguments.client_id,
        effective_uid(),
    )?;
    drop(lock);

    writeln!(
        std::io::stdout().lock(),
        "trusted client '{}' removed from {}\n{RESTART_NOTE}",
        arguments.client_id,
        path.display()
    )
    .map_err(|error| TrustError::Storage {
        context: "cannot write to stdout",
        reason: error.to_string(),
    })
}

/// Registers `client_id`, or updates its name or its active flag, and records
/// the change. The row and its audit event stand together: when the event
/// cannot be written the previous list is restored.
pub(crate) fn add_trusted_client(
    repository: &GovernanceSettingsRepository,
    sink: &dyn EventSink,
    client_id: &str,
    name: Option<&str>,
    uid: u32,
) -> Result<AddOutcome, TrustError> {
    ensure_settings_row(repository)?;
    let before = repository
        .get_trusted_clients()
        .map_err(storage_error("cannot read the trusted clients"))?;

    let mut after = before.clone();
    let outcome = match after
        .iter_mut()
        .find(|client| client.client_id == client_id)
    {
        Some(existing) => {
            let renamed = name.is_some_and(|name| name != existing.name);
            let reactivated = existing.active == 0;
            if !renamed && !reactivated {
                return Ok(AddOutcome::Unchanged);
            }
            if let Some(name) = name {
                existing.name = name.to_string();
            }
            existing.active = 1;
            AddOutcome::Updated
        }
        None => {
            after.push(TrustedClientDto {
                id: uuid::Uuid::new_v4().to_string(),
                governance_id: 1,
                client_id: client_id.to_string(),
                name: name.unwrap_or(client_id).to_string(),
                issuer: None,
                active: 1,
            });
            AddOutcome::Created
        }
    };

    repository
        .replace_trusted_clients(&after)
        .map_err(storage_error("cannot write the trusted clients"))?;

    let (action, verb) = match outcome {
        AddOutcome::Created => (actions::CONFIG_CREATE, "registered"),
        AddOutcome::Updated => (actions::CONFIG_UPDATE, "updated"),
        AddOutcome::Unchanged => return Ok(outcome),
    };
    let event = change_event(action, client_id, uid, verb, name);
    record_or_restore(repository, sink, event, &before)?;
    Ok(outcome)
}

/// Removes `client_id` and records the removal, restoring the list when the
/// audit event cannot be written.
pub(crate) fn remove_trusted_client(
    repository: &GovernanceSettingsRepository,
    sink: &dyn EventSink,
    client_id: &str,
    uid: u32,
) -> Result<(), TrustError> {
    let before = repository
        .get_trusted_clients()
        .map_err(storage_error("cannot read the trusted clients"))?;
    if !before.iter().any(|client| client.client_id == client_id) {
        return Err(TrustError::NotTrusted {
            client_id: client_id.to_string(),
        });
    }
    let after: Vec<TrustedClientDto> = before
        .iter()
        .filter(|client| client.client_id != client_id)
        .cloned()
        .collect();

    repository
        .replace_trusted_clients(&after)
        .map_err(storage_error("cannot write the trusted clients"))?;

    let event = change_event(actions::CONFIG_DELETE, client_id, uid, "removed", None);
    record_or_restore(repository, sink, event, &before)
}

/// The foreign key of a trusted-client row points at the governance settings
/// row, which a fresh database does not have yet. The existing flag is kept.
fn ensure_settings_row(repository: &GovernanceSettingsRepository) -> Result<(), TrustError> {
    let existing = repository
        .get()
        .map_err(storage_error("cannot read the governance settings"))?;
    if existing.is_some() {
        return Ok(());
    }
    repository
        .upsert(&GovernanceSettingsDto {
            id: 1,
            mcp_enabled_by_default: 0,
            updated_at: String::new(),
        })
        .map_err(storage_error("cannot create the governance settings"))
}

fn record_or_restore(
    repository: &GovernanceSettingsRepository,
    sink: &dyn EventSink,
    event: EventRecord,
    before: &[TrustedClientDto],
) -> Result<(), TrustError> {
    match sink.record(event) {
        Ok(_recorded) => Ok(()),
        Err(error) => {
            let restored = repository.replace_trusted_clients(before).is_ok();
            Err(TrustError::AuditFailed {
                reason: error.to_string(),
                restored,
            })
        }
    }
}

fn change_event(
    action: dbflux_core::observability::AuditAction,
    client_id: &str,
    uid: u32,
    verb: &str,
    name: Option<&str>,
) -> EventRecord {
    EventRecord::new(
        chrono::Utc::now().timestamp_millis(),
        EventSeverity::Info,
        EventCategory::Config,
        EventOutcome::Success,
    )
    .with_action(action.as_str())
    .with_origin(EventOrigin::local())
    .with_actor_id(format!("cli-uid-{uid}"))
    .with_object_ref(OBJECT_TYPE, client_id)
    .with_summary(format!(
        "Trusted client '{client_id}' {verb} with dbflux-server trust-client by uid {uid}"
    ))
    .with_details_json(
        serde_json::json!({
            "client_id": client_id,
            "name": name,
        })
        .to_string(),
    )
}

#[cfg(test)]
mod tests;
