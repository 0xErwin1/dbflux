use dbflux_storage::error::StorageError;
use uuid::Uuid;

/// What the GUI would have asked the user for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromptKind {
    Password,
    SshPassphrase,
    Login,
}

impl std::fmt::Display for PromptKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Password => write!(f, "a password"),
            Self::SshPassphrase => write!(f, "an SSH key passphrase"),
            Self::Login => write!(f, "an interactive login"),
        }
    }
}

/// Why a headless operation failed. No variant carries a secret value.
#[derive(Debug)]
pub enum HeadlessError {
    Storage(Box<StorageError>),
    ProfileNotFound { query: String },
    AmbiguousProfile { query: String, ids: Vec<Uuid> },
    PromptRequired(PromptKind),
    Prepare(String),
    KeyringUnavailable,
    Runtime(String),
    Connect(String),
    HookAborted(String),
}

impl HeadlessError {
    /// True when the caller can fix the failure by changing its input or
    /// configuration; false when the connect itself ran and failed.
    pub fn is_configuration_error(&self) -> bool {
        matches!(
            self,
            Self::Storage(_)
                | Self::ProfileNotFound { .. }
                | Self::AmbiguousProfile { .. }
                | Self::PromptRequired(_)
                | Self::Prepare(_)
                | Self::KeyringUnavailable
        )
    }

    /// True when the failure belongs in the audit trail as a failed connect.
    pub(super) fn is_audited_connect_failure(&self) -> bool {
        matches!(
            self,
            Self::Connect(_)
                | Self::HookAborted(_)
                | Self::PromptRequired(PromptKind::SshPassphrase)
        )
    }
}

impl std::fmt::Display for HeadlessError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Storage(error) => write!(f, "Could not open DBFlux storage: {error}"),
            Self::ProfileNotFound { query } => {
                write!(f, "No saved connection profile matches '{query}'")
            }
            Self::AmbiguousProfile { query, ids } => {
                let ids = ids
                    .iter()
                    .map(Uuid::to_string)
                    .collect::<Vec<_>>()
                    .join(", ");
                write!(
                    f,
                    "More than one connection profile is named '{query}'; use one of these ids: {ids}"
                )
            }
            Self::PromptRequired(kind) => write!(
                f,
                "The connection needs {kind}, which a non-interactive run cannot ask for"
            ),
            Self::Prepare(message) => write!(f, "Could not prepare the connection: {message}"),
            Self::KeyringUnavailable => write!(
                f,
                "The OS keyring did not answer in time (it is probably locked), and a \
                 non-interactive run cannot unlock it"
            ),
            Self::Runtime(message) => write!(f, "Could not start the async runtime: {message}"),
            Self::Connect(message) => write!(f, "Connection failed: {message}"),
            Self::HookAborted(message) => write!(f, "Connection aborted by a hook: {message}"),
        }
    }
}

impl std::error::Error for HeadlessError {}
