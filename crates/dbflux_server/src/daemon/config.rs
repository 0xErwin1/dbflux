//! The daemon's configuration file (C2', C4, C11).
//!
//! The daemon needs three things no other DBFlux process has:
//!
//! - Which OS user stands for which trusted client. The trusted clients
//!   themselves live in `dbflux.db` (`cfg_trusted_clients`), but a uid is an
//!   operating-system fact the database does not know, and giving one database
//!   column an OS meaning would tie a portable `dbflux.db` to one machine. The map
//!   therefore lives in the daemon's own declarative file.
//! - Which uid is the operator, so an agent can never be it (C4).
//! - The connection limits (C11) and whether commands the operator copied in as
//!   hooks may run (M7).
//!
//! Everything is refused unless it is exactly one uid to exactly one client id,
//! and the refusals are typed so a test can name them and an operator can read
//! them.

use std::fmt;
use std::path::{Path, PathBuf};

use dbflux_core::DaemonEgressMode;
use dbflux_ipc::daemon_socket::{
    AdoptedSocketSpec, DaemonSocketError, UidIdentityMap, current_uid, resolve_group_gid,
};
use dbflux_mcp_server::daemon::DaemonLimits;
use serde::Deserialize;

/// The socket directory C10' fixes when the configuration does not name one.
pub(crate) const DEFAULT_SOCKET_DIRECTORY: &str = "/run/dbflux";
/// The tmpfs directory the TLS files a connection carries are written under
/// when the configuration does not name one (C5). The unit's
/// `dbflux-server.tmpfiles.conf` declares it.
pub(crate) const DEFAULT_CARRIED_DIRECTORY: &str = "/run/dbflux-carried";
/// One agent user opens what its client needs; the cap is small on purpose.
pub(crate) const DEFAULT_MAX_CONNECTIONS_PER_UID: usize = 2;
/// Fifteen minutes of silence ends an agent connection (C11).
pub(crate) const DEFAULT_IDLE_TIMEOUT_SECONDS: u64 = 900;

/// A store auto-unlock the daemon's configuration declares (C9').
///
/// The daemon only reads the credential in `$CREDENTIALS_DIRECTORY` when the
/// configuration declares it, because the credential is the passphrase of the
/// store: the operator says where it comes from, and a credential that appears
/// there by accident must not quietly become the key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AutoUnlock {
    /// The unit supplies the store passphrase from a credential sealed to a
    /// TPM the operator controls physically (bare metal), loaded with
    /// `LoadCredentialEncrypted=` so it only exists decrypted inside the
    /// unit.
    PhysicalTpm,
    /// The unit supplies the store passphrase from a file the server's
    /// administrator provides, loaded with `LoadCredential=`. Whoever can read
    /// that file can open the store.
    CredentialFile,
}

impl AutoUnlock {
    /// The declarations as the configuration writes them.
    pub const PHYSICAL_TPM: &'static str = "physical-tpm";
    pub const CREDENTIAL_FILE: &'static str = "credential-file";

    fn parse(value: &str) -> Result<Self, DaemonStartupError> {
        match value {
            Self::PHYSICAL_TPM => Ok(Self::PhysicalTpm),
            Self::CREDENTIAL_FILE => Ok(Self::CredentialFile),
            other => Err(DaemonStartupError::UnknownAutoUnlock {
                value: other.to_string(),
            }),
        }
    }
}

/// How this daemon was started, which decides part of what it must refuse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DaemonMode {
    /// Production: systemd's socket activation created the socket, the daemon
    /// runs as its own user and adopts the descriptor (C10).
    SocketActivated,
    /// Development and tests: the daemon binds the socket itself as the calling
    /// user, which is never how production runs.
    Development { socket_directory: PathBuf },
}

impl DaemonMode {
    /// Whether an agent may run as the daemon's own user.
    ///
    /// It never may in production: the point of one OS user per agent is that the
    /// kernel-attested uid separates agents from the daemon and from each other.
    /// A development machine has one user, so the development mode accepts its own
    /// uid and says so where it is enabled.
    fn allows_agent_as_daemon_uid(&self) -> bool {
        matches!(self, Self::Development { .. })
    }

    /// Whether the operator may be the daemon's own user, with the same
    /// reasoning as [`Self::allows_agent_as_daemon_uid`]: never in
    /// production, where the operator uid must be a separate user the
    /// daemon's uid cannot impersonate (C4); a development machine has one
    /// user, so its tests run this way.
    fn allows_operator_as_daemon_uid(&self) -> bool {
        matches!(self, Self::Development { .. })
    }
}

/// The validated settings a daemon starts with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonSettings {
    socket_directory: PathBuf,
    identities: UidIdentityMap,
    limits: DaemonLimits,
    hooks_enabled: bool,
    /// Where the daemon's encrypted secret store lives (S4).
    store_path: PathBuf,
    /// Where carried TLS files are written (C5); it must be on tmpfs.
    carried_directory: PathBuf,
    /// The group the unit must have given the agent socket (C10'). It is resolved
    /// once here, so adoption checks a number instead of reading whatever the
    /// socket file happens to say.
    agents_gid: Option<u32>,
    /// The operator uid, which the operator socket's allowlist is (C4).
    operator_uid: u32,
    /// The group the unit must have given the operator socket (C10'),
    /// resolved the same way as the agent socket's.
    operator_gid: Option<u32>,
    /// Whether the unit's credential may unlock the store (C9').
    auto_unlock: Option<AutoUnlock>,
    /// The PEM certificate authority(ies) of `egress_ca_file`, read and checked
    /// at start: trusted besides the web PKI roots by the drivers that verify
    /// their service's certificate themselves (the AWS SDK drivers).
    egress_authority_pem: Option<Vec<u8>>,
    /// Extra CA certificates (PEM) trusted for HTTPS proxies, beside the
    /// public web roots. Never a way to switch verification off.
    proxy_ca_file: Option<PathBuf>,
    /// How much the daemon reports about itself to the project's collector.
    telemetry: crate::telemetry::TelemetryLevel,
    /// Where the daemon's connections may go; only this file chooses it.
    egress_mode: DaemonEgressMode,
}

impl DaemonSettings {
    /// Reads and validates the configuration file.
    ///
    /// The daemon's own uid is compared against the map here, before any socket
    /// is bound and before `dbflux.db` is opened: a refused configuration must
    /// leave nothing behind (C4).
    pub fn load(path: &Path, mode: &DaemonMode) -> Result<Self, DaemonStartupError> {
        Self::load_for(path, mode, current_uid())
    }

    /// [`Self::load`] with the daemon's uid supplied by the caller, so a test
    /// can validate the uid rules against a fixed identity instead of the
    /// test runner's own — which is root under some CI runners, and root is
    /// refused for its own reasons.
    pub(crate) fn load_for(
        path: &Path,
        mode: &DaemonMode,
        daemon_uid: u32,
    ) -> Result<Self, DaemonStartupError> {
        let text = std::fs::read_to_string(path).map_err(|source| {
            DaemonStartupError::ConfigUnreadable {
                path: path.to_path_buf(),
                source,
            }
        })?;
        let raw: RawDaemonConfig =
            toml::from_str(&text).map_err(|source| DaemonStartupError::ConfigInvalid {
                path: path.to_path_buf(),
                message: source.to_string(),
            })?;

        if daemon_uid == 0 {
            return Err(DaemonStartupError::DaemonIsRoot);
        }

        let socket_directory = match mode {
            DaemonMode::SocketActivated => raw.socket_directory,
            DaemonMode::Development { socket_directory } => socket_directory.clone(),
        };

        // Identity and limits first, so a configuration that is wrong about who may
        // connect says so before anything about the socket is resolved.
        let settings = Self::validate(
            socket_directory,
            raw.operator_uid,
            raw.agents,
            raw.limits,
            mode,
            daemon_uid,
        )?;
        let agents_gid = agent_group(raw.agents_group, raw.agents_gid, mode)?;
        let operator_gid = operator_group(raw.operator_group, raw.operator_gid, mode)?;
        if let (Some(agents), Some(operator)) = (agents_gid, operator_gid)
            && agents == operator
        {
            return Err(DaemonStartupError::SharedSocketGroup { gid: agents });
        }

        if !raw.carried_directory.is_absolute() {
            return Err(DaemonStartupError::ConfigInvalid {
                path: path.to_path_buf(),
                message: format!(
                    "carried_directory must be an absolute path, got {}",
                    raw.carried_directory.display()
                ),
            });
        }

        let telemetry =
            crate::telemetry::TelemetryLevel::parse(&raw.telemetry).ok_or_else(|| {
                DaemonStartupError::UnknownTelemetryLevel {
                    value: raw.telemetry.clone(),
                }
            })?;

        let egress_mode = match raw.egress.as_deref() {
            None => DaemonEgressMode::default(),
            Some(value) => DaemonEgressMode::parse(value).ok_or_else(|| {
                DaemonStartupError::UnknownEgressMode {
                    value: value.to_string(),
                }
            })?,
        };

        let auto_unlock = raw
            .auto_unlock
            .as_deref()
            .map(AutoUnlock::parse)
            .transpose()?;

        let egress_authority_pem = raw
            .egress_ca_file
            .as_deref()
            .map(read_egress_authority)
            .transpose()?;

        Ok(settings
            .with_egress_authority_pem(egress_authority_pem)
            .with_agents_gid(agents_gid)
            .with_operator_gid(operator_gid)
            .with_store_path(raw.store_path)
            .with_carried_directory(raw.carried_directory)
            .with_auto_unlock(auto_unlock)
            .with_proxy_ca_file(raw.proxy_ca_file)
            .with_telemetry(telemetry)
            .with_egress_mode(egress_mode))
    }

    /// The part of [`Self::load`] that has no filesystem in it: every uid-collapse
    /// refusal the daemon makes at startup.
    fn validate(
        socket_directory: PathBuf,
        operator_uid: u32,
        agents: Vec<RawAgent>,
        limits: RawDaemonLimits,
        mode: &DaemonMode,
        daemon_uid: u32,
    ) -> Result<Self, DaemonStartupError> {
        if agents.is_empty() {
            return Err(DaemonStartupError::EmptyIdentityMap);
        }

        let mut identities = UidIdentityMap::default();
        for agent in agents {
            if agent.uid == 0 {
                return Err(DaemonStartupError::AgentUidIsRoot);
            }
            if agent.uid == operator_uid {
                return Err(DaemonStartupError::AgentUidIsOperatorUid { uid: agent.uid });
            }
            if agent.uid == daemon_uid && !mode.allows_agent_as_daemon_uid() {
                return Err(DaemonStartupError::AgentUidIsDaemonUid { uid: agent.uid });
            }
            identities
                .register(agent.uid, agent.client_id)
                .map_err(|source| DaemonStartupError::IdentityMap { source })?;
        }

        // The operator socket's uid allowlist is the operator uid alone, so an
        // operator that is the daemon itself proves nothing about separation
        // and could open the daemon's storage: refused in production (C4,
        // T3a extended to the operator config). An operator that is an agent
        // is refused above, per agent entry.
        if operator_uid == daemon_uid && !mode.allows_operator_as_daemon_uid() {
            return Err(DaemonStartupError::OperatorUidIsDaemonUid { uid: operator_uid });
        }
        if operator_uid == 0 {
            return Err(DaemonStartupError::OperatorUidIsRoot);
        }

        if limits.max_connections_per_uid == 0 {
            return Err(DaemonStartupError::ZeroConnectionCap);
        }
        if limits.idle_timeout_seconds == 0 {
            return Err(DaemonStartupError::ZeroIdleTimeout);
        }

        let max_connections_per_uid = limits.max_connections_per_uid;
        let idle_timeout = std::time::Duration::from_secs(limits.idle_timeout_seconds);

        Ok(Self {
            socket_directory,
            identities,
            limits: DaemonLimits::new(max_connections_per_uid, idle_timeout),
            hooks_enabled: limits.hooks,
            store_path: PathBuf::from(crate::store::DEFAULT_STORE_PATH),
            carried_directory: PathBuf::from(DEFAULT_CARRIED_DIRECTORY),
            agents_gid: None,
            operator_uid,
            operator_gid: None,
            auto_unlock: None,
            egress_authority_pem: None,
            proxy_ca_file: None,
            telemetry: crate::telemetry::TelemetryLevel::Basic,
            egress_mode: DaemonEgressMode::Strict,
        })
    }

    fn with_egress_mode(mut self, egress_mode: DaemonEgressMode) -> Self {
        self.egress_mode = egress_mode;
        self
    }

    pub fn egress_mode(&self) -> DaemonEgressMode {
        self.egress_mode
    }

    fn with_telemetry(mut self, telemetry: crate::telemetry::TelemetryLevel) -> Self {
        self.telemetry = telemetry;
        self
    }

    /// The configured telemetry level; `DBFLUX_TELEMETRY=off` is applied on top
    /// of it where the daemon starts.
    pub fn telemetry(&self) -> crate::telemetry::TelemetryLevel {
        self.telemetry
    }

    fn with_agents_gid(mut self, agents_gid: Option<u32>) -> Self {
        self.agents_gid = agents_gid;
        self
    }

    fn with_operator_gid(mut self, operator_gid: Option<u32>) -> Self {
        self.operator_gid = operator_gid;
        self
    }

    fn with_store_path(mut self, store_path: PathBuf) -> Self {
        self.store_path = store_path;
        self
    }

    fn with_proxy_ca_file(mut self, proxy_ca_file: Option<PathBuf>) -> Self {
        self.proxy_ca_file = proxy_ca_file;
        self
    }

    /// The CA bundle HTTPS proxies are verified against besides the public
    /// roots, when the configuration names one.
    pub fn proxy_ca_file(&self) -> Option<&Path> {
        self.proxy_ca_file.as_deref()
    }

    fn with_carried_directory(mut self, carried_directory: PathBuf) -> Self {
        self.carried_directory = carried_directory;
        self
    }

    fn with_egress_authority_pem(mut self, egress_authority_pem: Option<Vec<u8>>) -> Self {
        self.egress_authority_pem = egress_authority_pem;
        self
    }

    /// The certificate authority(ies) `egress_ca_file` names, as PEM.
    pub fn egress_authority_pem(&self) -> Option<&[u8]> {
        self.egress_authority_pem.as_deref()
    }

    fn with_auto_unlock(mut self, auto_unlock: Option<AutoUnlock>) -> Self {
        self.auto_unlock = auto_unlock;
        self
    }

    /// Whether the unit's credential may unlock the store (C9'): only when
    /// the configuration declares it.
    pub fn auto_unlock(&self) -> Option<AutoUnlock> {
        self.auto_unlock
    }

    /// What adoption must find on the inherited agent socket (C10').
    ///
    /// `None` when no group was configured, which only a development run allows:
    /// production refuses such a configuration at load time.
    pub fn adopted_spec(&self, owner_uid: u32) -> Option<AdoptedSocketSpec> {
        self.agents_gid
            .map(|gid| AdoptedSocketSpec::new(super::AGENT_SOCKET_NAME, owner_uid, gid))
    }

    /// What adoption must find on the inherited operator socket (C10'), with
    /// the same reasoning as [`Self::adopted_spec`].
    pub fn adopted_operator_spec(&self, owner_uid: u32) -> Option<AdoptedSocketSpec> {
        self.operator_gid.map(|gid| {
            AdoptedSocketSpec::new(
                dbflux_ipc::daemon_socket::OPERATOR_SOCKET_NAME,
                owner_uid,
                gid,
            )
        })
    }

    /// The operator uid: the operator socket's whole allowlist (C4).
    pub fn operator_uid(&self) -> u32 {
        self.operator_uid
    }

    /// The operator socket's peer policy: exactly the operator uid.
    pub fn operator_policy(&self) -> dbflux_ipc::daemon_socket::PeerPolicy {
        dbflux_ipc::daemon_socket::PeerPolicy::from_uids([self.operator_uid])
    }

    pub fn socket_directory(&self) -> &Path {
        &self.socket_directory
    }

    /// The directory carried TLS files are written under (C5).
    pub fn carried_directory(&self) -> &Path {
        &self.carried_directory
    }

    /// The one place a peer uid becomes a client id.
    pub fn identities(&self) -> &UidIdentityMap {
        &self.identities
    }

    pub fn limits(&self) -> &DaemonLimits {
        &self.limits
    }

    /// Whether profiles copied into the daemon may run their hooks (M7).
    pub fn hooks_enabled(&self) -> bool {
        self.hooks_enabled
    }

    /// Where the daemon's encrypted secret store lives (S4).
    pub fn store_path(&self) -> &Path {
        &self.store_path
    }
}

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
    EmptyIdentityMap,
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
            | Self::EmptyIdentityMap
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
            | Self::ZeroIdleTimeout
            | Self::MissingAgentGroup
            | Self::AmbiguousAgentGroup
            | Self::MissingOperatorGroup => self.fmt_identities(formatter),
            Self::AmbiguousOperatorGroup
            | Self::UnknownAgentGroup { .. }
            | Self::UnknownOperatorGroup { .. }
            | Self::StoreUnlock { .. }
            | Self::DeclaredCredentialUnusable { .. }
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
            Self::EmptyIdentityMap => write!(
                formatter,
                "the daemon configuration maps no agent uid to a client id, so no agent could ever \
                 connect; refusing to start"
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

/// The configuration file as it is written, before any check.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDaemonConfig {
    /// Kept so an operator does not have to edit the file for a development run.
    #[serde(default = "default_socket_directory")]
    socket_directory: PathBuf,
    /// Where the daemon's encrypted secret store lives (S4).
    #[serde(default = "default_store_path")]
    store_path: PathBuf,
    /// The tmpfs directory for the TLS files a connection carries (C5). The
    /// daemon writes nothing there unless it is owned by the daemon's user
    /// and closed to group and others, and never falls back to `/tmp`.
    #[serde(default = "default_carried_directory")]
    carried_directory: PathBuf,
    /// Declares that the unit's `dbflux-store.passphrase` credential unlocks
    /// the store (C9'): `"physical-tpm"` or `"credential-file"`.
    ///
    /// `"credential-file"` is loaded with `LoadCredential=` from a file the
    /// administrator provides. For `"physical-tpm"` the credential must be
    /// sealed to the TPM and loaded with `LoadCredentialEncrypted=`, never
    /// `LoadCredential=` or `SetCredential=`, so its plaintext exists only
    /// inside the unit's credentials directory. Declare it only for a TPM the
    /// operator controls physically: a vTPM's state lives in the hoster's snapshots, so every
    /// VPS leaves it out and unlocks the store over the operator channel.
    /// Without this key a credential that is present is refused at startup,
    /// never silently ignored.
    auto_unlock: Option<String>,
    /// A PEM file with the certificate authority(ies) the AWS SDK drivers
    /// trust besides the bundled web PKI roots, for an AWS-compatible endpoint
    /// whose certificate a private authority signs (an on-prem S3, MinIO, a
    /// TLS front for an emulator). Absolute path; an unreadable file, an empty
    /// one or one with no valid certificate stops the daemon. It applies to
    /// the whole daemon, never to one profile, so no profile can name a
    /// trust anchor.
    egress_ca_file: Option<PathBuf>,
    /// A PEM bundle of CA certificates trusted for HTTPS proxies, in
    /// addition to the public web roots.
    #[serde(default)]
    proxy_ca_file: Option<PathBuf>,
    /// `"basic"` (default), `"minimal"` or `"off"`.
    #[serde(default = "default_telemetry")]
    telemetry: String,
    /// `"strict"` (default) or `"relaxed"`.
    egress: Option<String>,
    operator_uid: u32,
    /// The group the unit gave the agent socket, by name (`SocketGroup=`).
    agents_group: Option<String>,
    /// The same group as a number, for a unit that names it that way.
    agents_gid: Option<u32>,
    /// The group the unit gave the operator socket
    /// (`SocketGroup=dbflux-operator`).
    operator_group: Option<String>,
    /// The operator socket's group as a number.
    operator_gid: Option<u32>,
    #[serde(default)]
    limits: RawDaemonLimits,
    #[serde(default)]
    agents: Vec<RawAgent>,
}

/// The telemetry level a daemon configured by `path` runs with, for a command
/// that announces it without loading the whole configuration. No file yet
/// means the default.
pub(crate) fn configured_telemetry(
    path: &Path,
) -> Result<crate::telemetry::TelemetryLevel, String> {
    #[derive(Deserialize)]
    struct TelemetryKey {
        #[serde(default = "default_telemetry")]
        telemetry: String,
    }

    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(error) => return Err(error.to_string()),
    };
    let key: TelemetryKey = toml::from_str(&text).map_err(|error| error.to_string())?;
    crate::telemetry::TelemetryLevel::parse(&key.telemetry)
        .ok_or_else(|| format!("telemetry = \"{}\" is not a level", key.telemetry))
}

fn default_telemetry() -> String {
    crate::telemetry::TelemetryLevel::Basic.as_str().to_string()
}

/// Reads the configured certificate authority file and checks every
/// certificate in it the way the drivers will use it.
fn read_egress_authority(path: &Path) -> Result<Vec<u8>, DaemonStartupError> {
    let invalid = |message: String| DaemonStartupError::ConfigInvalid {
        path: path.to_path_buf(),
        message: format!("egress_ca_file: {message}"),
    };
    if !path.is_absolute() {
        return Err(invalid(format!(
            "must be an absolute path, got {}",
            path.display()
        )));
    }
    let pem = std::fs::read(path).map_err(|source| DaemonStartupError::ConfigUnreadable {
        path: path.to_path_buf(),
        source,
    })?;
    dbflux_egress_http::check_authorities(&pem).map_err(|error| invalid(error.to_string()))?;
    Ok(pem)
}

fn default_socket_directory() -> PathBuf {
    PathBuf::from(DEFAULT_SOCKET_DIRECTORY)
}

fn default_carried_directory() -> PathBuf {
    PathBuf::from(DEFAULT_CARRIED_DIRECTORY)
}

fn default_store_path() -> PathBuf {
    PathBuf::from(crate::store::DEFAULT_STORE_PATH)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDaemonLimits {
    #[serde(default = "default_max_connections_per_uid")]
    max_connections_per_uid: usize,
    #[serde(default = "default_idle_timeout_seconds")]
    idle_timeout_seconds: u64,
    /// Hooks are commands, so they stay off unless the operator writes `true`
    /// (M7).
    #[serde(default)]
    hooks: bool,
}

impl Default for RawDaemonLimits {
    fn default() -> Self {
        Self {
            max_connections_per_uid: default_max_connections_per_uid(),
            idle_timeout_seconds: default_idle_timeout_seconds(),
            hooks: false,
        }
    }
}

/// The group adoption pins the agent socket to (C10').
///
/// A production daemon always has one: the unit gives the socket a dedicated group,
/// and the daemon must check that group rather than believe the socket file. The
/// name is resolved here so a unit and a configuration that disagree fail at
/// startup instead of at the first connection.
fn agent_group(
    name: Option<String>,
    gid: Option<u32>,
    mode: &DaemonMode,
) -> Result<Option<u32>, DaemonStartupError> {
    let resolved = match (name, gid) {
        (Some(_), Some(_)) => return Err(DaemonStartupError::AmbiguousAgentGroup),
        (Some(name), None) => Some(
            resolve_group_gid(&name)
                .map_err(|source| DaemonStartupError::UnknownAgentGroup { source })?,
        ),
        (None, Some(gid)) => Some(gid),
        (None, None) => {
            if matches!(mode, DaemonMode::SocketActivated) {
                return Err(DaemonStartupError::MissingAgentGroup);
            }
            None
        }
    };

    // A name and a number that disagree cannot both be right; the name is
    // resolved, so only the "both set" case is ambiguous, refused above.
    Ok(resolved)
}

/// The group adoption pins the operator socket to (C10'), mirroring
/// [`agent_group`].
fn operator_group(
    name: Option<String>,
    gid: Option<u32>,
    mode: &DaemonMode,
) -> Result<Option<u32>, DaemonStartupError> {
    let resolved = match (name, gid) {
        (Some(_), Some(_)) => return Err(DaemonStartupError::AmbiguousOperatorGroup),
        (Some(name), None) => Some(
            resolve_group_gid(&name)
                .map_err(|source| DaemonStartupError::UnknownOperatorGroup { source })?,
        ),
        (None, Some(gid)) => Some(gid),
        (None, None) => {
            if matches!(mode, DaemonMode::SocketActivated) {
                return Err(DaemonStartupError::MissingOperatorGroup);
            }
            None
        }
    };

    Ok(resolved)
}

fn default_max_connections_per_uid() -> usize {
    DEFAULT_MAX_CONNECTIONS_PER_UID
}

fn default_idle_timeout_seconds() -> u64 {
    DEFAULT_IDLE_TIMEOUT_SECONDS
}

/// One agent user and the single trusted client it stands for.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawAgent {
    uid: u32,
    client_id: String,
}
