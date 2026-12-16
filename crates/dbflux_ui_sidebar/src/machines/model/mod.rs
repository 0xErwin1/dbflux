//! What a machine row shows and offers, derived from the machine record and
//! the state of its link (06, 08). Pure, so every state is testable without a
//! window; the row's text is the link's own message, never a UI paraphrase.

use dbflux_machine_link::{EnrollmentState, LinkState, MachineRecord, PinProblem};

#[cfg(test)]
mod tests;

/// The state a machine row reads in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RowState {
    NotEnrolled,
    Connecting {
        attempt: u32,
    },
    Connected {
        server_version: String,
    },
    Disconnected,
    Unreachable {
        detail: String,
        attempt: u32,
        retry_in_seconds: u64,
    },
    HostKeyChanged {
        detail: String,
    },
    NoEd25519Key {
        detail: String,
    },
    KeyringLocked {
        detail: String,
    },
    PinAltered {
        detail: String,
    },
    PinFileUnsafe {
        detail: String,
    },
}

/// Red means the key or the pin may be hostile; amber means DBFlux could not
/// check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RowTone {
    Connected,
    Busy,
    Warning,
    Danger,
    Idle,
}

/// What a row or its menu can do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MachineAction {
    Enroll,
    Connect,
    Disconnect,
    /// Opens the hard-stop dialog of a pin problem.
    Details,
    /// Starts a new link once the cause of an amber state is fixed.
    CheckAgain,
    Unlink,
}

impl MachineAction {
    /// The element id suffix of the action's button or menu entry.
    pub(crate) fn id(self) -> &'static str {
        match self {
            Self::Enroll => "enroll",
            Self::Connect => "connect",
            Self::Disconnect => "disconnect",
            Self::Details => "details",
            Self::CheckAgain => "check-again",
            Self::Unlink => "unlink",
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct MachineRow {
    pub(crate) id: String,
    pub(crate) name: String,
    /// `user@host:port`.
    pub(crate) address: String,
    pub(crate) state: RowState,
}

impl MachineRow {
    /// A pinned machine with no link yet reads as disconnected: the host
    /// starts a link for each enrolled machine, so the gap is short.
    pub(crate) fn new(record: &MachineRecord, link: Option<LinkState>) -> Self {
        let state = match (record.enrollment(), link) {
            (EnrollmentState::Unenrolled, _) => RowState::NotEnrolled,
            (EnrollmentState::Pinned, None) => RowState::Disconnected,
            (EnrollmentState::Pinned, Some(link)) => RowState::from_link(link),
        };

        Self {
            id: record.id().to_string(),
            name: record.display_name().to_string(),
            address: format!("{}@{}:{}", record.user(), record.host(), record.port()),
            state,
        }
    }

    pub(crate) fn tone(&self) -> RowTone {
        match self.state {
            RowState::Connected { .. } => RowTone::Connected,
            RowState::Connecting { .. } => RowTone::Busy,
            RowState::Disconnected => RowTone::Idle,
            RowState::NotEnrolled
            | RowState::Unreachable { .. }
            | RowState::KeyringLocked { .. }
            | RowState::PinFileUnsafe { .. } => RowTone::Warning,
            RowState::HostKeyChanged { .. }
            | RowState::NoEd25519Key { .. }
            | RowState::PinAltered { .. } => RowTone::Danger,
        }
    }

    /// The second line of a row: the link's own message, when it has one.
    pub(crate) fn detail(&self) -> Option<String> {
        match &self.state {
            RowState::Unreachable { detail, .. }
            | RowState::HostKeyChanged { detail }
            | RowState::NoEd25519Key { detail }
            | RowState::KeyringLocked { detail }
            | RowState::PinAltered { detail }
            | RowState::PinFileUnsafe { detail } => Some(detail.clone()),
            _ => None,
        }
    }

    /// The buttons drawn on the row under its detail. A connected or
    /// connecting machine acts through its menu alone, and an unreachable one
    /// has no retry button because the retry is already scheduled.
    pub(crate) fn inline_actions(&self) -> Vec<MachineAction> {
        match &self.state {
            RowState::NotEnrolled => vec![MachineAction::Enroll, MachineAction::Unlink],
            RowState::Disconnected => vec![MachineAction::Connect, MachineAction::Unlink],
            RowState::Connecting { .. } | RowState::Connected { .. } => Vec::new(),
            RowState::Unreachable { .. } | RowState::NoEd25519Key { .. } => {
                vec![MachineAction::Unlink]
            }
            RowState::HostKeyChanged { .. } | RowState::PinAltered { .. } => {
                vec![MachineAction::Details, MachineAction::Unlink]
            }
            RowState::KeyringLocked { .. } | RowState::PinFileUnsafe { .. } => {
                vec![MachineAction::CheckAgain, MachineAction::Unlink]
            }
        }
    }

    /// The entries of the machine's menu: only what its state allows (08).
    pub(crate) fn menu_actions(&self) -> Vec<MachineAction> {
        match &self.state {
            RowState::NotEnrolled => vec![MachineAction::Enroll, MachineAction::Unlink],
            RowState::Connecting { .. } | RowState::Connected { .. } => {
                vec![MachineAction::Disconnect, MachineAction::Unlink]
            }
            RowState::Disconnected | RowState::Unreachable { .. } => {
                vec![MachineAction::Connect, MachineAction::Unlink]
            }
            RowState::HostKeyChanged { .. } | RowState::PinAltered { .. } => {
                vec![MachineAction::Details, MachineAction::Unlink]
            }
            RowState::KeyringLocked { .. } | RowState::PinFileUnsafe { .. } => {
                vec![MachineAction::CheckAgain, MachineAction::Unlink]
            }
            RowState::NoEd25519Key { .. } => vec![MachineAction::Unlink],
        }
    }
}

impl RowState {
    fn from_link(link: LinkState) -> Self {
        match link {
            LinkState::Connecting { attempt } => Self::Connecting { attempt },
            LinkState::Connected { server_version, .. } => Self::Connected { server_version },
            LinkState::Stopped => Self::Disconnected,
            LinkState::Unreachable {
                reason,
                attempt,
                retry_in,
            } => Self::Unreachable {
                detail: reason.to_string(),
                attempt,
                retry_in_seconds: retry_in.as_millis().div_ceil(1000) as u64,
            },
            LinkState::PinMismatch(problem) => Self::from_pin_problem(&problem),
        }
    }

    fn from_pin_problem(problem: &PinProblem) -> Self {
        let detail = problem.to_string();
        match problem {
            PinProblem::NotEnrolled => Self::NotEnrolled,
            PinProblem::HostKeyRejected => Self::HostKeyChanged { detail },
            PinProblem::HostKeyTypeUnsupported => Self::NoEd25519Key { detail },
            PinProblem::KeyringUnavailable => Self::KeyringLocked { detail },
            PinProblem::KeyringMismatch | PinProblem::KeyringEntryMissing => {
                Self::PinAltered { detail }
            }
            PinProblem::FileInsecure(_)
            | PinProblem::FileUnreadable(_)
            | PinProblem::FileMalformed(_)
            | PinProblem::RecordDisagrees => Self::PinFileUnsafe { detail },
        }
    }

    /// The i18n key of the state's badge text.
    pub(crate) fn label_key(&self) -> &'static str {
        match self {
            Self::NotEnrolled => "machines.state.not_enrolled",
            Self::Connecting { .. } => "machines.state.connecting",
            Self::Connected { .. } => "machines.state.connected",
            Self::Disconnected => "machines.state.disconnected",
            Self::Unreachable { .. } => "machines.state.unreachable",
            Self::HostKeyChanged { .. } => "machines.state.host_key_changed",
            Self::NoEd25519Key { .. } => "machines.state.no_ed25519_key",
            Self::KeyringLocked { .. } => "machines.state.keyring_locked",
            Self::PinAltered { .. } => "machines.state.pin_altered",
            Self::PinFileUnsafe { .. } => "machines.state.pin_file_unsafe",
        }
    }
}
