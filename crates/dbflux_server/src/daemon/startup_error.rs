//! Why the daemon refuses to start, typed so a test can name each refusal and an
//! operator can read it.

use std::fmt;
use std::path::PathBuf;

use dbflux_ipc::daemon_socket::DaemonSocketError;

use super::config::AutoUnlock;

/// A daemon configuration the daemon refuses to start with (C2', C4).
#[derive(Debug)]
#[non_exhaustive]
pub enum DaemonStartupError {
    ConfigUnreadable {
        path: PathBuf,
        source: std::io::Error,
    },
    ConfigInvalid {
        path: PathBuf,
        message: String,
    },
    AgentUidIsOperatorUid {
        uid: u32,
    },
    AgentUidIsDaemonUid {
        uid: u32,
    },
    IdentityMap {
        source: DaemonSocketError,
    },
    AgentUidIsRoot,
    /// The daemon itself runs as uid 0: nothing separates it from the host,
    /// and every uid check it makes would prove nothing.
    DaemonIsRoot,
    /// The agent socket and the operator socket share one group, so a member
    /// of either group could reach both.
    SharedSocketGroup {
        gid: u32,
    },
    /// The unit passed no agent socket descriptor.
    MissingAgentListener,
    /// The unit passed no operator socket descriptor.
    MissingOperatorListener,
    /// The operator uid is the daemon's own uid (C4, T3a extended): the
    /// operator socket would admit the daemon itself.
    OperatorUidIsDaemonUid {
        uid: u32,
    },
    /// The operator uid is root: nothing separates root from the daemon or
    /// the host, so the daemon refuses to start (C4).
    OperatorUidIsRoot,
    ZeroConnectionCap,
    ZeroAgentStreamCap,
    ZeroIdleTimeout,
    MissingAgentGroup,
    AmbiguousAgentGroup,
    UnknownAgentGroup {
        source: DaemonSocketError,
    },
    /// The unit did not name the group it gave the operator socket (C10').
    MissingOperatorGroup,
    /// Both a name and a number name the operator socket's group.
    AmbiguousOperatorGroup,
    /// The configured operator socket group does not exist.
    UnknownOperatorGroup {
        source: DaemonSocketError,
    },
    /// The unit's store credential did not unlock the store (C9').
    StoreUnlock {
        source: crate::store::StoreError,
    },
    /// `auto_unlock = "credential-file"` is declared and the unit provides no
    /// usable credential.
    DeclaredCredentialUnusable {
        source: crate::store::StoreError,
    },
    /// `auto_unlock = "credential-file"` is declared and there is no store.
    DeclaredStoreMissing {
        path: PathBuf,
    },
    /// A profile resolves a secret through a value source daemon mode refuses
    /// (C5).
    ForbiddenValueSource {
        source: crate::store::ForbiddenValueSource,
    },
    /// `telemetry` names a level the daemon does not have.
    UnknownTelemetryLevel {
        value: String,
    },
    /// `egress` names a mode the daemon does not have.
    UnknownEgressMode {
        value: String,
    },
    /// `auto_unlock` names a value the daemon does not know (C9').
    UnknownAutoUnlock {
        value: String,
    },
    /// The unit passes a store credential and the configuration does not
    /// declare `auto_unlock` (C9'): the credential is refused instead of
    /// being ignored, because a credential nobody declared is a unit that
    /// believes the store unlocks itself.
    UndeclaredStoreCredential {
        path: PathBuf,
    },
    /// An RPC secret provider is registered under the id the encrypted store
    /// uses, which the daemon refuses to replace silently.
    StoreProviderConflict {
        message: String,
    },
    /// `proxy_ca_file` cannot be read or holds no certificate: an HTTPS
    /// proxy would be verified against a trust anchor the operator did not
    /// mean.
    ProxyCaFile {
        path: PathBuf,
        message: String,
    },
}

impl fmt::Display for DaemonStartupError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ConfigUnreadable { .. }
            | Self::ConfigInvalid { .. }
            | Self::AgentUidIsOperatorUid { .. }
            | Self::AgentUidIsDaemonUid { .. }
            | Self::IdentityMap { .. }
            | Self::AgentUidIsRoot
            | Self::DaemonIsRoot
            | Self::SharedSocketGroup { .. } => self.fmt_configuration(formatter),
            Self::MissingAgentListener
            | Self::MissingOperatorListener
            | Self::OperatorUidIsDaemonUid { .. }
            | Self::OperatorUidIsRoot
            | Self::ZeroConnectionCap
            | Self::ZeroAgentStreamCap
            | Self::ZeroIdleTimeout
            | Self::MissingAgentGroup
            | Self::AmbiguousAgentGroup
            | Self::MissingOperatorGroup => self.fmt_identities(formatter),
            Self::AmbiguousOperatorGroup
            | Self::UnknownAgentGroup { .. }
            | Self::UnknownOperatorGroup { .. }
            | Self::StoreUnlock { .. }
            | Self::DeclaredCredentialUnusable { .. }
            | Self::DeclaredStoreMissing { .. }
            | Self::ForbiddenValueSource { .. }
            | Self::UnknownAutoUnlock { .. }
            | Self::UnknownTelemetryLevel { .. }
            | Self::UnknownEgressMode { .. }
            | Self::UndeclaredStoreCredential { .. }
            | Self::StoreProviderConflict { .. }
            | Self::ProxyCaFile { .. } => self.fmt_store(formatter),
        }
    }
}

/// The messages are split by the part of the startup they refuse; `fmt` routes
/// every variant to exactly one of these, so the catch-all arms are never taken; if a
/// routing mistake reaches one, it prints the variant instead of nothing.
impl DaemonStartupError {
    fn fmt_configuration(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ConfigUnreadable { path, source } => write!(
                formatter,
                "cannot read the daemon configuration {}: {source}",
                path.display()
            ),
            Self::ConfigInvalid { path, message } => write!(
                formatter,
                "the daemon configuration {} is not valid: {message}",
                path.display()
            ),
            Self::AgentUidIsOperatorUid { uid } => write!(
                formatter,
                "agent uid {uid} is also the operator uid; an agent must never be able to act as \
                 the operator, so the daemon refuses to start"
            ),
            Self::AgentUidIsDaemonUid { uid } => write!(
                formatter,
                "agent uid {uid} is the daemon's own uid; an agent that runs as the daemon proves \
                 nothing about its identity and could open dbflux.db itself, so the daemon refuses \
                 to start"
            ),
            Self::IdentityMap { source } => write!(
                formatter,
                "the daemon's uid to client-id map is refused: {source}"
            ),
            Self::AgentUidIsRoot => write!(
                formatter,
                "an agent is uid 0 (root); nothing separates root from the daemon, the operator or \
                 the host, so the daemon refuses to start"
            ),
            Self::DaemonIsRoot => write!(
                formatter,
                "the daemon runs as uid 0 (root); it must run as its own unprivileged user, so \
                 the daemon refuses to start"
            ),
            Self::SharedSocketGroup { gid } => write!(
                formatter,
                "agents_gid and operator_gid are both {gid}; the agent and operator sockets must \
                 have different groups, so the daemon refuses to start"
            ),
            other => write!(formatter, "{other:?}"),
        }
    }

    fn fmt_identities(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingAgentListener => write!(
                formatter,
                "the unit passed no agent socket descriptor (socket activation named none); the \
                 daemon refuses to start"
            ),
            Self::MissingOperatorListener => write!(
                formatter,
                "the unit passed no operator socket descriptor (socket activation named none); \
                 the daemon refuses to start"
            ),
            Self::OperatorUidIsDaemonUid { uid } => write!(
                formatter,
                "the operator uid {uid} is the daemon's own uid; the operator socket would admit \
                 the daemon itself and prove nothing about who is operating it, so the daemon \
                 refuses to start"
            ),
            Self::OperatorUidIsRoot => write!(
                formatter,
                "the operator is uid 0 (root); nothing separates root from the daemon or the \
                 host, so the daemon refuses to start"
            ),
            Self::ZeroConnectionCap => write!(
                formatter,
                "max_connections_per_uid is 0, which would refuse every agent the configuration \
                 registers; the daemon refuses to start"
            ),
            Self::ZeroAgentStreamCap => write!(
                formatter,
                "max_agent_streams_per_uid is 0, which would refuse every agent stream the \
                 configuration allows; the daemon refuses to start"
            ),
            Self::ZeroIdleTimeout => write!(
                formatter,
                "idle_timeout_seconds is 0, which would cut every agent connection immediately; \
                 the daemon refuses to start"
            ),
            Self::MissingAgentGroup => write!(
                formatter,
                "agents_group (or agents_gid) is required: adoption must check the group the unit \
                 gave the socket instead of trusting the socket file"
            ),
            Self::AmbiguousAgentGroup => write!(
                formatter,
                "agents_group and agents_gid are both set, and they could disagree; set one of them"
            ),
            Self::MissingOperatorGroup => write!(
                formatter,
                "operator_group (or operator_gid) is required: adoption must check the group the \
                 unit gave the operator socket instead of trusting the socket file"
            ),
            other => write!(formatter, "{other:?}"),
        }
    }

    fn fmt_store(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AmbiguousOperatorGroup => write!(
                formatter,
                "operator_group and operator_gid are both set, and they could disagree; set one \
                 of them"
            ),
            Self::UnknownAgentGroup { source } => {
                write!(formatter, "the agent socket group is refused: {source}")
            }
            Self::UnknownOperatorGroup { source } => {
                write!(formatter, "the operator socket group is refused: {source}")
            }
            Self::StoreUnlock { source } => write!(
                formatter,
                "the unit's store credential did not unlock the secret store: {source}"
            ),
            Self::DeclaredCredentialUnusable { source } => write!(
                formatter,
                "auto_unlock = \"{}\" declares a store credential the daemon cannot use: \
                 {source}",
                AutoUnlock::CREDENTIAL_FILE
            ),
            Self::DeclaredStoreMissing { path } => write!(
                formatter,
                "auto_unlock = \"{}\" is declared but there is no secret store at {}; create it \
                 with dbflux-server store init --from-credential",
                AutoUnlock::CREDENTIAL_FILE,
                path.display()
            ),
            Self::ForbiddenValueSource { source } => {
                write!(formatter, "a profile is refused in daemon mode: {source}")
            }
            Self::UnknownTelemetryLevel { value } => write!(
                formatter,
                "telemetry = \"{value}\" is not a level the daemon knows; use \"basic\", \"minimal\" or \"off\""
            ),
            Self::UnknownEgressMode { value } => write!(
                formatter,
                "egress = \"{value}\" is not a mode the daemon knows; use \"strict\" or \"relaxed\""
            ),
            Self::UnknownAutoUnlock { value } => write!(
                formatter,
                "auto_unlock = \"{value}\" is not a declaration the daemon knows; use \"{}\", \
                 for a TPM the operator controls physically (a vTPM counts as no TPM), or \
                 \"{}\", for a passphrase file the server's administrator provides",
                AutoUnlock::PHYSICAL_TPM,
                AutoUnlock::CREDENTIAL_FILE
            ),
            Self::UndeclaredStoreCredential { path } => write!(
                formatter,
                "the unit provides the store credential {} but the configuration does not \
                 declare auto_unlock; declare \"{}\" only on a physical TPM, sealed with \
                 LoadCredentialEncrypted=, or \"{}\" for a passphrase file the server's \
                 administrator provides, or remove the credential and unlock the store over \
                 the operator channel",
                path.display(),
                AutoUnlock::PHYSICAL_TPM,
                AutoUnlock::CREDENTIAL_FILE
            ),
            Self::StoreProviderConflict { message } => write!(formatter, "{message}"),
            Self::ProxyCaFile { path, message } => write!(
                formatter,
                "proxy_ca_file {} is refused: {message}",
                path.display()
            ),
            other => write!(formatter, "{other:?}"),
        }
    }
}

impl std::error::Error for DaemonStartupError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ConfigUnreadable { source, .. } => Some(source),
            Self::IdentityMap { source }
            | Self::UnknownAgentGroup { source }
            | Self::UnknownOperatorGroup { source } => Some(source),
            Self::StoreUnlock { source } | Self::DeclaredCredentialUnusable { source } => {
                Some(source)
            }
            Self::ForbiddenValueSource { source } => Some(source),
            _ => None,
        }
    }
}
