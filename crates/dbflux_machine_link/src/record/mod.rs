//! Machine records: what the desktop remembers about a linked machine.
//!
//! A record is the SSH destination, the remote operator socket and the
//! fingerprint the user confirmed. It carries no key and no secret; the pin
//! file and its keyring copy are the trust anchor (see [`crate::pin`]).
//!
//! Every field that reaches the `ssh` command line is validated here, once, so
//! the argv builder never has to wonder whether a host starts with `-` or a
//! socket path carries a space the remote shell would split.

use std::fmt;
use std::net::IpAddr;
use std::path::{Path, PathBuf};

use crate::argv::check_ssh_path;

/// Where the operator socket lives on a server set up by the packaging.
pub const DEFAULT_REMOTE_SOCKET: &str = "/run/dbflux/operator.sock";

/// The command the desktop sends, matching the server's forced command: the
/// operator's `authorized_keys` entry runs `dbflux-agent --socket
/// /run/dbflux/operator.sock` whatever the client asks for, so sshd ignores
/// this request on a correctly set up server. On a server whose key is not
/// forced it runs the same forwarder and nothing else.
pub const REMOTE_COMMAND: &str = "dbflux-agent";

const MAX_DISPLAY_NAME: usize = 80;
const MAX_HOST: usize = 253;
const MAX_USER: usize = 32;
const MAX_SOCKET_PATH: usize = 107;

/// Whether a machine's host key has been enrolled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnrollmentState {
    /// No pin exists: the machine cannot connect until the user confirms its
    /// fingerprint.
    Unenrolled,
    /// The user confirmed a fingerprint and the pin file holds its key.
    Pinned,
}

impl EnrollmentState {
    /// The value stored in `cfg_linked_machines.enrollment`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unenrolled => "unenrolled",
            Self::Pinned => "pinned",
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        match value {
            "unenrolled" => Some(Self::Unenrolled),
            "pinned" => Some(Self::Pinned),
            _ => None,
        }
    }
}

/// A rejected field of a machine record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidRecord {
    pub field: &'static str,
    pub reason: &'static str,
}

impl fmt::Display for InvalidRecord {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "the machine's {}: {}", self.field, self.reason)
    }
}

impl std::error::Error for InvalidRecord {}

/// The fields a user supplies to link a machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewMachine {
    pub display_name: String,
    pub host: String,
    pub port: u16,
    pub user: String,
    pub identity_file: Option<PathBuf>,
    pub remote_socket_path: String,
}

/// A linked machine, validated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MachineRecord {
    id: String,
    display_name: String,
    host: String,
    port: u16,
    user: String,
    identity_file: Option<PathBuf>,
    remote_socket_path: String,
    pinned_fingerprint: Option<String>,
    enrollment: EnrollmentState,
}

impl MachineRecord {
    /// Validates the user's fields and assigns the machine a new id.
    pub fn new(machine: NewMachine) -> Result<Self, InvalidRecord> {
        Self::restore(
            uuid::Uuid::new_v4().to_string(),
            machine,
            None,
            EnrollmentState::Unenrolled,
        )
    }

    /// Rebuilds a record from storage, re-validating every field: a database
    /// row is not trusted to hold something safe to put on a command line.
    pub fn restore(
        id: String,
        machine: NewMachine,
        pinned_fingerprint: Option<String>,
        enrollment: EnrollmentState,
    ) -> Result<Self, InvalidRecord> {
        validate_id(&id)?;
        validate_display_name(&machine.display_name)?;
        validate_host(&machine.host)?;
        validate_port(machine.port)?;
        validate_user(&machine.user)?;
        if let Some(path) = &machine.identity_file {
            validate_identity_file(path)?;
        }
        validate_socket_path(&machine.remote_socket_path)?;

        Ok(Self {
            id,
            display_name: machine.display_name,
            host: machine.host,
            port: machine.port,
            user: machine.user,
            identity_file: machine.identity_file,
            remote_socket_path: machine.remote_socket_path,
            pinned_fingerprint,
            enrollment,
        })
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn display_name(&self) -> &str {
        &self.display_name
    }

    pub fn host(&self) -> &str {
        &self.host
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn user(&self) -> &str {
        &self.user
    }

    pub fn identity_file(&self) -> Option<&Path> {
        self.identity_file.as_deref()
    }

    pub fn remote_socket_path(&self) -> &str {
        &self.remote_socket_path
    }

    /// The `SHA256:` fingerprint the user confirmed, once enrolled.
    pub fn pinned_fingerprint(&self) -> Option<&str> {
        self.pinned_fingerprint.as_deref()
    }

    pub fn enrollment(&self) -> EnrollmentState {
        self.enrollment
    }

    /// The command line the server runs, as the one argument `ssh` sends.
    /// Every part is validated to need no quoting.
    pub fn remote_command(&self) -> String {
        format!("{REMOTE_COMMAND} --socket {}", self.remote_socket_path)
    }

    /// The `known_hosts` host pattern OpenSSH looks a key up under: the bare
    /// host on port 22 and `[host]:port` otherwise.
    pub fn known_hosts_pattern(&self) -> String {
        if self.port == 22 {
            self.host.clone()
        } else {
            format!("[{}]:{}", self.host, self.port)
        }
    }

    pub(crate) fn with_pin(mut self, fingerprint: String) -> Self {
        self.pinned_fingerprint = Some(fingerprint);
        self.enrollment = EnrollmentState::Pinned;
        self
    }
}

fn invalid(field: &'static str, reason: &'static str) -> InvalidRecord {
    InvalidRecord { field, reason }
}

fn validate_id(id: &str) -> Result<(), InvalidRecord> {
    let well_formed = !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-');
    if well_formed {
        Ok(())
    } else {
        Err(invalid("id", "must be 1 to 64 letters, digits or dashes"))
    }
}

fn validate_display_name(name: &str) -> Result<(), InvalidRecord> {
    if name.trim().is_empty() {
        return Err(invalid("display name", "must not be empty"));
    }
    if name.chars().count() > MAX_DISPLAY_NAME {
        return Err(invalid("display name", "is longer than 80 characters"));
    }
    if name.chars().any(char::is_control) {
        return Err(invalid(
            "display name",
            "must not contain control characters",
        ));
    }
    Ok(())
}

fn validate_host(host: &str) -> Result<(), InvalidRecord> {
    if host.is_empty() || host.len() > MAX_HOST {
        return Err(invalid("host", "must be 1 to 253 characters"));
    }
    if host.parse::<IpAddr>().is_ok() {
        return Ok(());
    }
    let first_is_alphanumeric = host
        .bytes()
        .next()
        .is_some_and(|byte| byte.is_ascii_alphanumeric());
    let charset_ok = host
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'));
    if first_is_alphanumeric && charset_ok {
        Ok(())
    } else {
        Err(invalid(
            "host",
            "must be an IP address or a name of letters, digits, dots, dashes and underscores that does not start with a dash",
        ))
    }
}

fn validate_port(port: u16) -> Result<(), InvalidRecord> {
    if port == 0 {
        Err(invalid("port", "must not be 0"))
    } else {
        Ok(())
    }
}

fn validate_user(user: &str) -> Result<(), InvalidRecord> {
    let first_is_safe = user
        .bytes()
        .next()
        .is_some_and(|byte| byte.is_ascii_alphanumeric() || byte == b'_');
    let charset_ok = user
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'));
    if user.len() <= MAX_USER && first_is_safe && charset_ok {
        Ok(())
    } else {
        Err(invalid(
            "user",
            "must be 1 to 32 letters, digits, dots, dashes or underscores and not start with a dash",
        ))
    }
}

fn validate_identity_file(path: &Path) -> Result<(), InvalidRecord> {
    if !path.is_absolute() {
        return Err(invalid("identity file", "must be an absolute path"));
    }
    check_ssh_path("identity file", path).map_err(|error| invalid("identity file", error.reason))
}

fn validate_socket_path(path: &str) -> Result<(), InvalidRecord> {
    if !path.starts_with('/') || path.len() > MAX_SOCKET_PATH {
        return Err(invalid(
            "remote socket path",
            "must be an absolute path of at most 107 characters",
        ));
    }
    let charset_ok = path
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'.' | b'-' | b'_'));
    if !charset_ok {
        return Err(invalid(
            "remote socket path",
            "may contain only letters, digits, slashes, dots, dashes and underscores",
        ));
    }
    if path.split('/').any(|part| part == "..") {
        return Err(invalid("remote socket path", "must not contain '..'"));
    }
    Ok(())
}

/// Persistence of machine records. The production implementation is
/// [`crate::SqliteMachineStore`]; tests use an in-memory one.
pub trait MachineStore: Send + Sync {
    fn list(&self) -> Result<Vec<MachineRecord>, StoreError>;
    fn get(&self, id: &str) -> Result<Option<MachineRecord>, StoreError>;
    /// Inserts or edits a machine's destination. Never touches the pin.
    fn upsert(&self, machine: &MachineRecord) -> Result<(), StoreError>;
    /// Records the fingerprint the user confirmed. Called only by the
    /// enrollment flow.
    fn record_pin(&self, id: &str, fingerprint: &str) -> Result<bool, StoreError>;
    fn delete(&self, id: &str) -> Result<bool, StoreError>;
}

/// A store that could not read or write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreError(pub String);

impl fmt::Display for StoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "machine store: {}", self.0)
    }
}

impl std::error::Error for StoreError {}

#[cfg(test)]
mod tests;
