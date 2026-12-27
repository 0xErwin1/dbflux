//! A linked machine as the copy dialog lists it as a destination (03): what
//! its row says now, whether a copy can go there, and the one action that
//! would change that. Pure, so every state is testable without a window.

use dbflux_components::icons::AppIcon;

use crate::machines::model::{EgressKind, MachineAction, MachineRow, RowState, RowTone, StoreKind};

#[cfg(test)]
mod tests;

/// What a destination offers instead of a copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DestinationAction {
    Unlock,
    CheckAgain,
    Enroll,
    Connect,
}

impl DestinationAction {
    /// The machine action it runs: the same one the machine's own row runs.
    pub(crate) fn machine_action(self) -> MachineAction {
        match self {
            Self::Unlock => MachineAction::Unlock,
            Self::CheckAgain => MachineAction::CheckAgain,
            Self::Enroll => MachineAction::Enroll,
            Self::Connect => MachineAction::Connect,
        }
    }

    pub(crate) fn label_key(self) -> &'static str {
        match self {
            Self::Unlock => "machines.copy.action.unlock",
            Self::CheckAgain => "machines.action.check_again",
            Self::Enroll => "machines.copy.action.enroll",
            Self::Connect => "machines.action.connect",
        }
    }

    pub(crate) fn id(self) -> &'static str {
        match self {
            Self::Unlock => "unlock",
            Self::CheckAgain => "check-again",
            Self::Enroll => "enroll",
            Self::Connect => "connect",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Destination {
    pub(crate) id: String,
    pub(crate) name: String,
    /// The machine's host.
    pub(crate) address: String,
    /// The mode the machine reported; `None` when it reports none.
    pub(crate) egress_mode: Option<EgressKind>,
    /// The version of a machine that is ready, else the state's own word.
    pub(crate) badge: String,
    /// Why a copy cannot go there, in the link's own words where it has any.
    pub(crate) reason: Option<String>,
    pub(crate) tone: RowTone,
    pub(crate) icon: Option<AppIcon>,
    /// Whether it can be picked: its link is up and it takes copies. A locked
    /// store can be picked, because unlocking it is the way forward.
    pub(crate) selectable: bool,
    /// Whether a copy would be sent as it stands: connected, taking copies
    /// and with an open store.
    pub(crate) ready: bool,
    /// Whether the machine takes an auth profile with a copy.
    pub(crate) takes_auth_profile: bool,
    pub(crate) takes_managed_access: bool,
    pub(crate) action: Option<DestinationAction>,
}

impl Destination {
    pub(crate) fn from_row(row: &MachineRow) -> Self {
        let address = row
            .address
            .rsplit_once('@')
            .map_or(row.address.as_str(), |(_, host)| host)
            .rsplit_once(':')
            .map_or_else(|| row.address.clone(), |(host, _)| host.to_string());
        let mut destination = Self {
            id: row.id.clone(),
            name: row.name.clone(),
            address,
            egress_mode: row.egress_mode,
            badge: dbflux_i18n::t!(row.state.label_key()),
            reason: None,
            tone: row.tone(),
            icon: row.state.icon(),
            selectable: false,
            ready: false,
            takes_auth_profile: row.takes_auth_profile,
            takes_managed_access: row.takes_managed_access,
            action: None,
        };

        match &row.state {
            RowState::Connected { server_version } => destination.connected(row, server_version),
            RowState::NotEnrolled => {
                destination.reason = Some(dbflux_i18n::t!("machines.hint.not_enrolled"));
                destination.action = Some(DestinationAction::Enroll);
            }
            RowState::Disconnected => {
                destination.reason = Some(dbflux_i18n::t!("machines.hint.disconnected"));
                destination.action = Some(DestinationAction::Connect);
            }
            RowState::Connecting { attempt } => {
                destination.reason = Some(dbflux_i18n::t!(
                    "machines.copy.reason.dialing",
                    attempt = attempt
                ));
            }
            RowState::Unreachable {
                detail,
                attempt,
                retry_in_seconds,
            } => {
                destination.reason = Some(dbflux_i18n::t!(
                    "machines.copy.reason.retry",
                    detail = detail,
                    attempt = attempt,
                    seconds = retry_in_seconds
                ));
            }
            RowState::KeyringLocked { detail } => {
                destination.reason = Some(detail.clone());
                destination.action = Some(DestinationAction::CheckAgain);
            }
            RowState::PinFileUnsafe { detail } => {
                destination.reason = Some(detail.clone());
                destination.action = Some(DestinationAction::CheckAgain);
            }
            RowState::HostKeyChanged { detail }
            | RowState::NoEd25519Key { detail }
            | RowState::PinAltered { detail } => destination.reason = Some(detail.clone()),
        }
        destination
    }

    fn connected(&mut self, row: &MachineRow, version: &str) {
        self.icon = None;
        self.badge = format!("v{version}");
        let store = row.store.map(|facet| facet.state);
        if !row.receives_copies {
            self.badge = dbflux_i18n::t!("machines.copy.state.cannot_receive");
            self.reason = Some(dbflux_i18n::t!("machines.copy.reason.cannot_receive"));
            self.tone = RowTone::Warning;
            self.icon = Some(AppIcon::TriangleAlert);
            return;
        }
        match store {
            Some(StoreKind::Locked) => {
                self.badge = dbflux_i18n::t!("machines.copy.state.secrets_locked");
                self.reason = Some(dbflux_i18n::t!("machines.copy.reason.secrets_locked"));
                self.tone = RowTone::Warning;
                self.icon = Some(AppIcon::Lock);
                self.action = Some(DestinationAction::Unlock);
                self.selectable = true;
            }
            Some(StoreKind::NotInitialized) => {
                self.badge = dbflux_i18n::t!("machines.copy.state.no_store");
                self.reason = Some(dbflux_i18n::t!("machines.copy.reason.no_store"));
                self.tone = RowTone::Warning;
                self.icon = Some(AppIcon::KeyRound);
            }
            Some(StoreKind::Unlocked) | None => {
                self.selectable = true;
                self.ready = true;
            }
        }
    }
}
