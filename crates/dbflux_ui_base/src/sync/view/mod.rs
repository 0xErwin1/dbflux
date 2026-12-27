//! What a screen shows for a state of the worker.

use chrono::{DateTime, Local};
use dbflux_app::sync::worker::{
    DeviceInfo, FlowKind, Revocation, Status, StoppedReason, SyncState,
};
use dbflux_components::icons::AppIcon;
use dbflux_storage::SyncCollection;
use dbflux_sync_client::Notice;

use super::{DeviceId, KeyringError, KindState, Signer, Waiting};

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncTone {
    Success,
    Progress,
    Warning,
    Danger,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncAction {
    SyncNow,
    /// Opens the review of the first sync of the kinds that wait.
    Review,
    Retry,
    CheckAgain,
    ViewInAudit,
    /// Closes the thing told at this place of [`ViewInput::notices`].
    Dismiss(usize),
    Discard(FlowKind),
    Continue(FlowKind),
    CloseApproval,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncBanner {
    pub tone: SyncTone,
    pub icon: AppIcon,
    pub title: String,
    pub detail: Option<String>,
    /// The line under the banner.
    pub note: Option<String>,
    /// The text of the "?" after the title.
    pub help: Option<String>,
    /// Each with whether it can be used now.
    pub actions: Vec<(SyncAction, bool)>,
}

pub struct ViewInput<'a> {
    pub state: &'a SyncState,
    /// The devices the account had before this one was revoked.
    pub former_devices: &'a [DeviceInfo],
    pub notices: &'a [Waiting],
    pub now: DateTime<Local>,
    /// This device became a member and the state does not say it yet.
    pub joined: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SectionView {
    pub banners: Vec<SyncBanner>,
    /// The three ways to turn sync on.
    pub turn_on: bool,
    /// Devices, what is synced, the 24 words and this device.
    pub account: bool,
    /// An approval that was not finished.
    pub approval: Option<SyncBanner>,
    /// What the person is told once, each with its Close.
    pub notices: Vec<SyncBanner>,
}

impl SyncBanner {
    fn new(tone: SyncTone, icon: AppIcon, title: impl Into<String>) -> Self {
        Self {
            tone,
            icon,
            title: title.into(),
            detail: None,
            note: None,
            help: None,
            actions: Vec::new(),
        }
    }

    fn detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    fn actions(mut self, actions: impl IntoIterator<Item = SyncAction>) -> Self {
        self.actions = actions.into_iter().map(|action| (action, true)).collect();
        self
    }
}

pub fn section_view(input: &ViewInput<'_>) -> SectionView {
    let state = input.state;
    let revoked = matches!(state.status, Status::Revoked(_));
    let approval_waits = state.unfinished.contains(&FlowKind::Approval);
    let keys_are_out_of_reach = matches!(
        state.status,
        Status::Stopped(StoppedReason::Keyring(_) | StoppedReason::KeysGone)
    );

    let mut banners: Vec<SyncBanner> = status_banner(input).into_iter().collect();
    banners.extend(
        state
            .unfinished
            .iter()
            .filter_map(|kind| unfinished_banner(*kind, state.unfinished_may_exist)),
    );
    // What the state says of being off or revoked is from before the join.
    let joining = input.joined
        && state.account.is_none()
        && matches!(state.status, Status::Off | Status::Revoked(_));
    if joining {
        banners = vec![syncing_banner()];
    }

    let approval = state
        .unfinished_approval
        .filter(|_| approval_waits)
        .map(approval_banner);
    let notices = input
        .notices
        .iter()
        .enumerate()
        .flat_map(|(index, told)| notice_banners(input, index, told))
        .collect();

    SectionView {
        // An unfinished flow comes first: the worker refuses another one.
        turn_on: !joining
            && (revoked || (state.status == Status::Off && state.unfinished.is_empty())),
        account: state.account.is_some() && !revoked && !keys_are_out_of_reach,
        banners,
        approval,
        notices,
    }
}

fn status_banner(input: &ViewInput<'_>) -> Option<SyncBanner> {
    let state = input.state;
    let banner = match &state.status {
        Status::Off => return None,
        Status::Starting => syncing_banner(),
        Status::Syncing => deleting_banner(state).unwrap_or_else(syncing_banner),
        Status::OtherProcess => SyncBanner::new(
            SyncTone::Progress,
            AppIcon::Loader,
            dbflux_i18n::t!("sync.state.other_process"),
        ),
        Status::UpToDate => deleting_banner(state).unwrap_or_else(|| up_to_date_banner(input)),
        Status::Offline => offline_banner(input),
        Status::ServerError(status) => server_error_banner(*status),
        Status::Stopped(reason) => stopped_banner(*reason),
        Status::Revoked(revocation) => revoked_banner(revocation, input.former_devices),
    };

    Some(banner)
}

fn syncing_banner() -> SyncBanner {
    let mut banner = SyncBanner::new(
        SyncTone::Progress,
        AppIcon::Loader,
        dbflux_i18n::t!("sync.state.syncing"),
    );
    banner.actions = vec![(SyncAction::SyncNow, false)];

    banner
}

fn deleting_banner(state: &SyncState) -> Option<SyncBanner> {
    state.kinds.iter().find_map(|kind| {
        let KindState::Deleting { left } = kind.state else {
            return None;
        };
        let title = match kind.kind {
            SyncCollection::SavedSqlQuery => dbflux_i18n::t!("sync.state.deleting_queries"),
            SyncCollection::Snippet => dbflux_i18n::t!("sync.state.deleting_snippets"),
        };

        Some(
            SyncBanner::new(SyncTone::Progress, AppIcon::Loader, title)
                .detail(dbflux_i18n::t!("sync.state.left", count = left)),
        )
    })
}

fn up_to_date_banner(input: &ViewInput<'_>) -> SyncBanner {
    let state = input.state;

    if state.space_full {
        return SyncBanner::new(
            SyncTone::Warning,
            AppIcon::TriangleAlert,
            dbflux_i18n::t!("sync.state.space_full"),
        )
        .actions([SyncAction::SyncNow]);
    }

    let waiting: Vec<String> = not_synced_here(state).map(kind_label).collect();
    if !waiting.is_empty() {
        return SyncBanner::new(
            SyncTone::Warning,
            AppIcon::TriangleAlert,
            dbflux_i18n::t!("sync.state.not_synced"),
        )
        .detail(waiting.join(", "))
        .actions([SyncAction::Review]);
    }

    let last_sync = state.last_sync.map(|at| {
        dbflux_i18n::t!(
            "sync.state.last_sync",
            when = ago(DateTime::<Local>::from(at), input.now)
        )
    });
    let server = state.account.as_ref().map(|account| account.server.clone());
    let line: Vec<String> = last_sync.into_iter().chain(server).collect();

    let mut banner = SyncBanner::new(
        SyncTone::Success,
        AppIcon::CircleCheck,
        dbflux_i18n::t!("sync.state.up_to_date"),
    )
    .actions([SyncAction::SyncNow]);
    banner.detail = (!line.is_empty()).then(|| line.join(" \u{b7} "));

    banner
}

/// The kinds the account has on that wait for their first sync here.
fn not_synced_here(state: &SyncState) -> impl Iterator<Item = SyncCollection> {
    // One whose first sync was just accepted is said to wait for a round more.
    state
        .kinds
        .iter()
        .filter(|kind| kind.waiting && kind.state == KindState::Off)
        .map(|kind| kind.kind)
}

fn offline_banner(input: &ViewInput<'_>) -> SyncBanner {
    let mut banner = SyncBanner::new(
        SyncTone::Warning,
        AppIcon::CircleSlash,
        dbflux_i18n::t!("sync.state.offline"),
    )
    .actions([SyncAction::Retry]);
    banner.help = Some(dbflux_i18n::t!("sync.help.offline"));
    banner.detail = input.state.last_sync.map(|at| {
        dbflux_i18n::t!(
            "sync.state.last_sync",
            when = clock(DateTime::<Local>::from(at), input.now)
        )
    });

    banner
}

fn server_error_banner(status: Option<u16>) -> SyncBanner {
    let mut banner = SyncBanner::new(
        SyncTone::Danger,
        AppIcon::CircleAlert,
        dbflux_i18n::t!("sync.state.server_error"),
    )
    .actions([SyncAction::ViewInAudit, SyncAction::Retry]);
    banner.detail =
        status.map(|status| dbflux_i18n::t!("sync.state.server_answered", status = status));

    banner
}

fn stopped_banner(reason: StoppedReason) -> SyncBanner {
    use SyncAction::{CheckAgain, ViewInAudit};

    let stopped = |title: String| SyncBanner::new(SyncTone::Danger, AppIcon::ShieldAlert, title);
    let general = || stopped(dbflux_i18n::t!("sync.state.stopped"));
    let keys_gone = || {
        stopped(dbflux_i18n::t!("sync.state.keys_gone"))
            .detail(dbflux_i18n::t!("sync.state.keys_gone_detail"))
            .actions([CheckAgain])
    };

    match reason {
        StoppedReason::Keyring(KeyringError::Unavailable) => {
            stopped(dbflux_i18n::t!("sync.state.no_keyring")).actions([CheckAgain])
        }
        StoppedReason::Keyring(KeyringError::Locked) => {
            stopped(dbflux_i18n::t!("sync.state.keyring_locked")).actions([CheckAgain])
        }
        StoppedReason::Keyring(KeyringError::NotFound) | StoppedReason::KeysGone => keys_gone(),
        StoppedReason::BadData => general()
            .detail(dbflux_i18n::t!("sync.state.bad_data"))
            .actions([ViewInAudit]),
        StoppedReason::NewerChoice => SyncBanner::new(
            SyncTone::Warning,
            AppIcon::CircleSlash,
            dbflux_i18n::t!("sync.state.newer"),
        )
        .detail(dbflux_i18n::t!("sync.state.update_this_one")),
        // Nobody is left to ask: only a new process helps.
        StoppedReason::Crashed => general()
            .detail(dbflux_i18n::t!("sync.state.restart"))
            .actions([ViewInAudit]),
        StoppedReason::Keyring(KeyringError::Failed)
        | StoppedReason::Storage
        | StoppedReason::OtherChannel
        | StoppedReason::Refused => general().actions([ViewInAudit, CheckAgain]),
    }
}

fn revoked_banner(revocation: &Revocation, former: &[DeviceInfo]) -> SyncBanner {
    let by = revocation.by.as_ref().map(|by| {
        let date = DateTime::from_timestamp_millis(by.at_ms)
            .map(|at| at.with_timezone(&Local).format("%Y-%m-%d").to_string())
            .unwrap_or_default();
        (&by.signer, date)
    });

    let (title, advice) = match by {
        Some((Signer::Device { device_id }, date)) => {
            let device = former
                .iter()
                .find(|device| device.id == *device_id)
                .and_then(|device| device.name.clone())
                .unwrap_or_else(|| short_id(*device_id));
            (
                dbflux_i18n::t!("sync.revoked.by", device = device, date = date),
                None,
            )
        }
        Some((Signer::Recovery, date)) => (
            dbflux_i18n::t!("sync.revoked.words", date = date),
            Some(dbflux_i18n::t!("sync.revoked.words_detail")),
        ),
        None => (dbflux_i18n::t!("sync.revoked.unknown"), None),
    };

    let lines: Vec<String> = deleted_line(revocation).into_iter().chain(advice).collect();
    let mut banner = SyncBanner::new(SyncTone::Danger, AppIcon::CircleAlert, title);
    banner.detail = (!lines.is_empty()).then(|| lines.join(" "));

    banner
}

/// What the revocation deleted here, if anything.
fn deleted_line(revocation: &Revocation) -> Option<String> {
    let counted: Vec<(SyncCollection, usize)> = revocation
        .deleted
        .iter()
        .map(|(kind, count)| (*kind, *count))
        .filter(|(_, count)| *count > 0)
        .collect();
    let items = |(kind, count): (SyncCollection, usize)| match (kind, count) {
        (SyncCollection::SavedSqlQuery, 1) => {
            dbflux_i18n::t!("sync.revoked.queries_one", count = count)
        }
        (SyncCollection::SavedSqlQuery, _) => {
            dbflux_i18n::t!("sync.revoked.queries_many", count = count)
        }
        (SyncCollection::Snippet, 1) => {
            dbflux_i18n::t!("sync.revoked.snippets_one", count = count)
        }
        (SyncCollection::Snippet, _) => {
            dbflux_i18n::t!("sync.revoked.snippets_many", count = count)
        }
    };

    match counted.as_slice() {
        [] => None,
        [only @ (_, 1)] => Some(dbflux_i18n::t!(
            "sync.revoked.deleted_one",
            items = items(*only)
        )),
        [only] => Some(dbflux_i18n::t!(
            "sync.revoked.deleted_many",
            items = items(*only)
        )),
        [first, second, ..] => Some(dbflux_i18n::t!(
            "sync.revoked.deleted_both",
            queries = items(*first),
            snippets = items(*second)
        )),
    }
}

/// `None` for an approval, which sits with the devices.
fn unfinished_banner(kind: FlowKind, may_exist: bool) -> Option<SyncBanner> {
    let (title, note) = match kind {
        FlowKind::Creating => (
            "sync.unfinished.creating",
            Some("sync.unfinished.may_exist"),
        ),
        FlowKind::Joining => (
            "sync.unfinished.joining",
            Some("sync.unfinished.may_be_added"),
        ),
        FlowKind::Recovering => (
            "sync.unfinished.recovering",
            Some("sync.unfinished.may_be_added"),
        ),
        FlowKind::ChangingWords => (
            "sync.unfinished.changing_words",
            Some("sync.unfinished.keep_words"),
        ),
        FlowKind::Revocation => ("sync.unfinished.revocation", None),
        // The worker tries a rotation again by itself.
        FlowKind::Rotation | FlowKind::Approval => return None,
    };
    let enrols = matches!(
        kind,
        FlowKind::Creating | FlowKind::Joining | FlowKind::Recovering
    );

    let mut banner = SyncBanner::new(
        SyncTone::Warning,
        AppIcon::TriangleAlert,
        dbflux_i18n::t!(title),
    );
    banner.note = note
        .filter(|_| may_exist || !enrols)
        .map(|note| dbflux_i18n::t!(note));

    Some(if enrols || kind == FlowKind::Revocation {
        banner.actions([SyncAction::Discard(kind), SyncAction::Continue(kind)])
    } else {
        banner.actions([SyncAction::Continue(kind)])
    })
}

/// One banner for each device a notice names, or one for the notice. The kind
/// of round that changed items is told as a toast instead.
fn notice_banners(input: &ViewInput<'_>, index: usize, told: &Waiting) -> Vec<SyncBanner> {
    let named = |device: DeviceId| {
        let device = device_name(input, device);
        dbflux_i18n::t!("sync.told.may_be_in_account", device = device)
    };
    let titles = match told {
        Waiting::MayBeInAccount(device) => vec![named(*device)],
        Waiting::Account(Notice::ApprovalExpired { device_id, .. }) => vec![named(*device_id)],
        Waiting::Account(Notice::AnsweredByOther {
            device_id, also, ..
        }) => [Some(*device_id), *also]
            .into_iter()
            .flatten()
            .map(named)
            .collect(),
        Waiting::Account(Notice::JoinDropped { .. } | Notice::RecoveryAbandoned { .. }) => {
            vec![dbflux_i18n::t!("sync.unfinished.may_be_added")]
        }
        Waiting::Account(Notice::LeftListed { .. }) => {
            vec![dbflux_i18n::t!("sync.told.left_listed")]
        }
        Waiting::Account(Notice::KeysNotOpened { .. }) => {
            vec![dbflux_i18n::t!("sync.told.keys_not_opened")]
        }
        Waiting::Account(Notice::AddedMeanwhile { device_id, .. }) => {
            let device = device_name(input, *device_id);
            vec![dbflux_i18n::t!(
                "sync.told.added_meanwhile",
                device = device
            )]
        }
        Waiting::Account(Notice::RevocationLeft { device_id, .. }) => {
            let device = device_name(input, *device_id);
            vec![dbflux_i18n::t!(
                "sync.told.revocation_left",
                device = device
            )]
        }
        Waiting::Account(Notice::ApprovalLeft { device_id, .. }) => {
            let device = device_name(input, *device_id);
            vec![dbflux_i18n::t!("sync.told.approval_left", device = device)]
        }
        // The state says it for as long as it holds.
        Waiting::Account(Notice::Revoked { .. }) => Vec::new(),
    };

    titles
        .into_iter()
        .map(|title| {
            SyncBanner::new(SyncTone::Warning, AppIcon::TriangleAlert, title)
                .actions([SyncAction::Dismiss(index)])
        })
        .collect()
}

fn device_name(input: &ViewInput<'_>, device: DeviceId) -> String {
    input
        .state
        .devices
        .iter()
        .chain(input.former_devices)
        .find(|known| known.id == device)
        .and_then(|known| known.name.clone())
        .unwrap_or_else(|| short_id(device))
}

fn approval_banner(device: DeviceId) -> SyncBanner {
    SyncBanner::new(
        SyncTone::Warning,
        AppIcon::TriangleAlert,
        dbflux_i18n::t!("sync.unfinished.approval", device = short_id(device)),
    )
    .actions([
        SyncAction::CloseApproval,
        SyncAction::Continue(FlowKind::Approval),
    ])
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusItem {
    Synced,
    /// A kind of the account waits for its first sync here.
    Review,
    Syncing,
    Offline,
    Error,
}

/// `None` without an account.
pub fn status_item(state: &SyncState) -> Option<StatusItem> {
    let member = state.account.is_some();

    match state.status {
        Status::Off | Status::Revoked(_) => None,
        // Only a device with an account fails or stops, even before it is read.
        Status::Offline => Some(StatusItem::Offline),
        Status::ServerError(_) | Status::Stopped(_) => Some(StatusItem::Error),
        _ if !member => None,
        Status::UpToDate if state.space_full => Some(StatusItem::Error),
        Status::UpToDate if not_synced_here(state).next().is_some() => Some(StatusItem::Review),
        Status::UpToDate => Some(StatusItem::Synced),
        Status::Starting | Status::Syncing | Status::OtherProcess => Some(StatusItem::Syncing),
    }
}

/// The first eight characters of the id, as `3f9a-c21e`.
pub fn short_id(device: DeviceId) -> String {
    let id = device.to_string();

    match (id.get(..4), id.get(4..8)) {
        (Some(first), Some(second)) => format!("{first}-{second}"),
        _ => id,
    }
}

/// The day a device was added, empty if it is not known.
pub fn added_label(device: &DeviceInfo) -> String {
    device
        .added_ms
        .and_then(DateTime::from_timestamp_millis)
        .map(|at| at.with_timezone(&Local).format("%Y-%m-%d").to_string())
        .unwrap_or_default()
}

/// This device is here now; the server says it of the others, or nothing.
pub fn last_seen_label(device: &DeviceInfo, now: DateTime<Local>) -> String {
    if device.this_device {
        return dbflux_i18n::t!("sync.devices.now");
    }

    device
        .last_seen_ms
        .and_then(DateTime::from_timestamp_millis)
        .map(|at| ago(at.with_timezone(&Local), now))
        .unwrap_or_default()
}

pub fn kind_label(kind: SyncCollection) -> String {
    match kind {
        SyncCollection::SavedSqlQuery => dbflux_i18n::t!("sync.kinds.queries"),
        SyncCollection::Snippet => dbflux_i18n::t!("sync.kinds.snippets"),
    }
}

/// How long ago, in the words the application uses for the last update check.
fn ago(then: DateTime<Local>, now: DateTime<Local>) -> String {
    let elapsed = now.signed_duration_since(then);

    if elapsed.num_minutes() < 1 {
        dbflux_i18n::t!("updates.ago.just_now")
    } else if elapsed.num_hours() < 1 {
        dbflux_i18n::t!("updates.ago.minutes", count = elapsed.num_minutes())
    } else if elapsed.num_days() < 1 {
        dbflux_i18n::t!("updates.ago.hours", count = elapsed.num_hours())
    } else {
        dbflux_i18n::t!("updates.ago.days", count = elapsed.num_days())
    }
}

/// The time of day, with the date when it is not today's.
fn clock(at: DateTime<Local>, now: DateTime<Local>) -> String {
    let format = if at.date_naive() == now.date_naive() {
        "%H:%M"
    } else {
        "%Y-%m-%d %H:%M"
    };

    at.format(format).to_string()
}
