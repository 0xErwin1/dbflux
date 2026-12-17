//! What a machine row shows and offers, derived from the machine record and
//! the state of its link (06, 08). Pure, so every state is testable without a
//! window; the row's text is the link's own message, never a UI paraphrase.

use dbflux_components::icons::AppIcon;
use dbflux_machine_link::{EnrollmentState, LinkState, MachineRecord, PinProblem};

#[cfg(test)]
mod tests;

/// The state a machine row reads in.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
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

/// Red means the link failed or the key or the pin may be hostile; amber
/// means the machine waits for something the user can do (06).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RowTone {
    Connected,
    Busy,
    Warning,
    Danger,
    Idle,
}

/// What a row or its menu can do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MachineAction {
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
    pub(crate) fn label_key(self, menu: bool) -> &'static str {
        match (self, menu) {
            (Self::Enroll, false) => "machines.action.enroll",
            (Self::Connect, false) => "machines.action.connect",
            (Self::Disconnect, false) => "machines.action.disconnect",
            (Self::Details, false) => "machines.action.details",
            (Self::CheckAgain, false) => "machines.action.check_again",
            (Self::Unlink, false) => "machines.action.unlink",
            (Self::Enroll, true) => "machines.menu.enroll",
            (Self::Connect, true) => "machines.menu.connect",
            (Self::Disconnect, true) => "machines.menu.disconnect",
            (Self::Details, true) => "machines.menu.details",
            (Self::CheckAgain, true) => "machines.menu.check_again",
            (Self::Unlink, true) => "machines.menu.unlink",
        }
    }

    pub(crate) fn icon(self) -> AppIcon {
        match self {
            Self::Enroll => AppIcon::FingerprintPattern,
            Self::Connect | Self::Disconnect => AppIcon::Plug,
            Self::Details => AppIcon::Info,
            Self::CheckAgain => AppIcon::RefreshCcw,
            Self::Unlink => AppIcon::Trash2,
        }
    }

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

/// A profile the machine reported, as the tree lists it under the machine.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct RemoteProfileRow {
    /// The id the desktop gave the profile, which names its tree node.
    pub(crate) local_id: uuid::Uuid,
    pub(crate) name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct MachineRow {
    pub(crate) id: String,
    pub(crate) name: String,
    /// `user@host:port`.
    pub(crate) address: String,
    pub(crate) state: RowState,
    /// What the machine listed when its link connected, in the machine's own
    /// order. Shown only while the link is connected.
    pub(crate) profiles: Vec<RemoteProfileRow>,
    /// What the machine answered when its profiles were asked for and it could
    /// not list them, unchanged. The link is up, so the row keeps its version
    /// and its dot; the failure is the block under it.
    pub(crate) listing_failure: Option<String>,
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
            profiles: Vec::new(),
            listing_failure: None,
        }
    }

    pub(crate) fn with_listing_failure(mut self, failure: Option<String>) -> Self {
        self.listing_failure = failure;
        self
    }

    /// Whether the block under the row reports that the profiles could not be
    /// listed: only a connected link has asked for them.
    fn lists_failed(&self) -> bool {
        self.is_connected() && self.listing_failure.is_some()
    }

    /// How many leading lines of the block are its title.
    pub(crate) fn detail_title_lines(&self) -> usize {
        usize::from(self.lists_failed())
    }

    /// The tone of the block under the row. The row's own dot keeps the link's
    /// tone: a machine whose list failed is still connected.
    pub(crate) fn block_tone(&self) -> RowTone {
        if self.lists_failed() {
            RowTone::Danger
        } else {
            self.tone()
        }
    }

    pub(crate) fn with_profiles(mut self, profiles: Vec<RemoteProfileRow>) -> Self {
        self.profiles = profiles;
        self
    }

    pub(crate) fn is_connected(&self) -> bool {
        matches!(self.state, RowState::Connected { .. })
    }

    /// The profiles the tree nests under the machine: only a connected link
    /// can open a session, so only then are they offered.
    pub(crate) fn visible_profiles(&self) -> &[RemoteProfileRow] {
        if self.is_connected() {
            &self.profiles
        } else {
            &[]
        }
    }

    /// The supervisor publishes the backoff once, when it starts waiting, so
    /// the panel passes what is left of it as the clock runs down.
    pub(crate) fn with_retry_remaining(mut self, remaining: std::time::Duration) -> Self {
        if let RowState::Unreachable {
            retry_in_seconds, ..
        } = &mut self.state
        {
            *retry_in_seconds = whole_seconds(remaining);
        }
        self
    }

    pub(crate) fn tone(&self) -> RowTone {
        match self.state {
            RowState::Connected { .. } => RowTone::Connected,
            RowState::Connecting { .. } => RowTone::Busy,
            RowState::Disconnected => RowTone::Idle,
            RowState::NotEnrolled
            | RowState::NoEd25519Key { .. }
            | RowState::KeyringLocked { .. } => RowTone::Warning,
            RowState::Unreachable { .. }
            | RowState::HostKeyChanged { .. }
            | RowState::PinAltered { .. }
            | RowState::PinFileUnsafe { .. } => RowTone::Danger,
        }
    }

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

    /// Whether the name reads muted: the machine has no live link to speak of.
    pub(crate) fn is_dimmed(&self) -> bool {
        matches!(self.state, RowState::NotEnrolled | RowState::Disconnected)
    }

    /// The text after the name: the server version once connected, the
    /// state's own word otherwise.
    pub(crate) fn badge_text(&self) -> String {
        match &self.state {
            RowState::Connected { server_version } => format!("v{server_version}"),
            other => dbflux_i18n::t!(other.label_key()),
        }
    }

    /// What the block under the row says: the link's own message and, for an
    /// unreachable machine, the attempt and the countdown to the next one.
    pub(crate) fn detail_text(&self) -> Option<String> {
        match &self.state {
            RowState::NotEnrolled => Some(dbflux_i18n::t!("machines.hint.not_enrolled")),
            RowState::Disconnected => Some(dbflux_i18n::t!("machines.hint.disconnected")),
            RowState::Connecting { attempt } => {
                Some(dbflux_i18n::t!("machines.row.attempt", attempt = attempt))
            }
            RowState::Connected { .. } => self.listing_failure.as_ref().map(|cause| {
                format!(
                    "{}\n{}",
                    dbflux_i18n::t!(
                        "machines.profiles.listing_failed",
                        machine = self.name.clone()
                    ),
                    dbflux_i18n::t!(
                        "machines.profiles.list_failed_detail",
                        cause = cause.clone()
                    )
                )
            }),
            RowState::Unreachable {
                detail,
                attempt,
                retry_in_seconds,
            } => Some(format!(
                "{detail}\n{}",
                dbflux_i18n::t!(
                    "machines.row.attempt_retry",
                    attempt = attempt,
                    seconds = retry_in_seconds
                )
            )),
            _ => self.detail(),
        }
    }

    /// Whether a block hangs under the row: it has something to say or a
    /// button to offer.
    pub(crate) fn has_block(&self) -> bool {
        self.detail_text().is_some() || !self.inline_actions().is_empty()
    }

    pub(crate) fn primary_action(&self) -> Option<MachineAction> {
        match &self.state {
            RowState::NotEnrolled => Some(MachineAction::Enroll),
            RowState::Disconnected | RowState::Unreachable { .. } => Some(MachineAction::Connect),
            RowState::HostKeyChanged { .. } | RowState::PinAltered { .. } => {
                Some(MachineAction::Details)
            }
            RowState::KeyringLocked { .. } | RowState::PinFileUnsafe { .. } => {
                Some(MachineAction::CheckAgain)
            }
            RowState::Connecting { .. }
            | RowState::Connected { .. }
            | RowState::NoEd25519Key { .. } => None,
        }
    }

    /// The buttons drawn on the row under its detail. A connected or
    /// connecting machine acts through its menu alone, and an unreachable one
    /// has no retry button because the retry is already scheduled.
    pub(crate) fn inline_actions(&self) -> Vec<MachineAction> {
        match &self.state {
            RowState::NotEnrolled => vec![MachineAction::Enroll, MachineAction::Unlink],
            RowState::Disconnected => vec![MachineAction::Connect, MachineAction::Unlink],
            RowState::Connecting { .. } => Vec::new(),
            RowState::Connected { .. } if self.lists_failed() => vec![MachineAction::CheckAgain],
            RowState::Connected { .. } => Vec::new(),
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
            RowState::Connected { .. } if self.lists_failed() => vec![
                MachineAction::CheckAgain,
                MachineAction::Disconnect,
                MachineAction::Unlink,
            ],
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

fn whole_seconds(duration: std::time::Duration) -> u64 {
    duration.as_millis().div_ceil(1000) as u64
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
                retry_in_seconds: whole_seconds(retry_in),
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

    /// The glyph before the state's word. A connected machine draws the
    /// status diamond instead.
    pub(crate) fn icon(&self) -> Option<AppIcon> {
        match self {
            Self::Connected { .. } => None,
            Self::NotEnrolled => Some(AppIcon::FingerprintPattern),
            Self::Connecting { .. } => Some(AppIcon::Loader),
            Self::Disconnected => Some(AppIcon::CircleX),
            Self::NoEd25519Key { .. } => Some(AppIcon::KeyRound),
            Self::KeyringLocked { .. } => Some(AppIcon::Lock),
            Self::Unreachable { .. }
            | Self::HostKeyChanged { .. }
            | Self::PinAltered { .. }
            | Self::PinFileUnsafe { .. } => Some(AppIcon::TriangleAlert),
        }
    }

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
