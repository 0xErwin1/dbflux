//! The sync worker of the graphical application, seen from the foreground.
//!
//! [`start`] makes the one [`Worker`] of the process and the [`SyncHandle`]
//! that the screens read, observe and send requests through. What the worker
//! tells crosses to the foreground through a channel, in order.
//!
//! An [`Answer`] or a [`FlowStep`] is emitted once as [`SyncNews`] and kept
//! nowhere: a step holds secrets, so it reaches who listens and is dropped
//! otherwise. What the person has to be told once waits in the handle.

use std::{
    collections::{BTreeSet, VecDeque},
    ffi::OsStr,
    sync::Arc,
};

use dbflux_app::sync::worker::{
    Answer, DeviceInfo, FlowKind, FlowStep, Request, RequestId, SyncEvent, SyncState, Worker,
    WorkerConfig, WorkerGone,
};
use dbflux_storage::SyncCollection;
use dbflux_sync_client::Keyring;
use dbflux_sync_protocol::DeviceName;
use futures::StreamExt as _;
use futures::channel::{mpsc, oneshot};
use gpui::{App, AppContext as _, Context, Entity, EventEmitter, Global, Task};

use crate::app_state_entity::AppStateEntity;
use crate::user_error::{ErrorKind, UserFacingError, report_error};

mod read_only;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
mod toast;
mod view;

#[cfg(test)]
mod tests;

pub use dbflux_sync::{Choice, Difference, FirstSyncCounts, Held, HeldWhy, KindState};
pub use dbflux_sync_client::{
    KeyringError, Notice as AccountNotice, flow::change::Words, flow::leave::RevokedBy,
};
pub use dbflux_sync_protocol::{DeviceId, DeviceSystem, Signer};
pub use read_only::{SyncReadOnly, read_only, read_only_banner, read_only_line};
pub use view::{
    SectionView, Starting, StatusItem, SyncAction, SyncBanner, SyncTone, ViewInput, added_label,
    kind_label, last_seen_label, section_view, short_id, status_item,
};

/// How much is kept for the screens; the last ones win.
const MAX_WAITING: usize = 64;

/// The name of a device that has no host name.
const NAMELESS_DEVICE: &str = "DBFlux";

/// A dialog a screen asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncDialog {
    CreateAccount,
    AddThisDevice,
    Recover,
    /// Approve a new device.
    AddDevice,
    Revoke(DeviceId),
    ChangeWords,
    TurnOff,
    /// Goes on with something unfinished.
    Continue(FlowKind),
    Kind {
        kind: SyncCollection,
        turn_on: bool,
    },
}

/// What is told to whoever listens at that moment.
#[derive(Debug)]
pub enum SyncNews {
    /// Each request is answered once.
    Answer(RequestId, Answer),
    /// The step the flow of this request is on.
    Flow(RequestId, FlowStep),
}

/// Something the person has to be told once, and closes when they have read
/// it. What a round did to their items is a toast instead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Waiting {
    Account(dbflux_sync_client::Notice),
    /// A device that may be in the account although its flow was dropped.
    MayBeInAccount(DeviceId),
}

#[derive(Debug, Clone, Copy)]
struct FirstSync {
    /// The box that was ticked, `None` for every kind that waits.
    kind: Option<SyncCollection>,
    accepted: bool,
}

/// The worker as the interface holds it. Observe it to hear the state change.
pub struct SyncHandle {
    app_state: Entity<AppStateEntity>,
    /// `None` once it was asked to stop.
    worker: Option<Worker>,
    state: SyncState,
    /// Requests with no answer yet.
    open: BTreeSet<RequestId>,
    held: Vec<dbflux_sync::Held>,
    waiting: VecDeque<Waiting>,
    /// Lines the person closed of notices that still have others.
    closed_lines: Vec<(Waiting, String)>,
    /// A first sync asked for, from the request until the state shows it.
    first_sync: Option<FirstSync>,
    /// Devices that have left the list, to name them in what is still told.
    departed: Vec<DeviceInfo>,
    #[cfg(any(test, feature = "test-support"))]
    sent: Vec<(RequestId, Request)>,
}

impl EventEmitter<SyncNews> for SyncHandle {}

impl SyncHandle {
    pub fn state(&self) -> &SyncState {
        &self.state
    }

    /// Returns at once: what comes of the request is emitted as [`SyncNews`].
    pub fn send(&mut self, request: Request) -> Result<RequestId, WorkerGone> {
        #[cfg(any(test, feature = "test-support"))]
        let asked = request.clone();
        let id = self.worker.as_ref().ok_or(WorkerGone)?.send(request)?;
        self.open.insert(id);
        #[cfg(any(test, feature = "test-support"))]
        self.sent.push((id, asked));

        Ok(id)
    }

    /// The request was sent and is not answered.
    pub fn is_open(&self, id: RequestId) -> bool {
        self.open.contains(&id)
    }

    /// Devices that left the list of the account in this run.
    pub fn departed(&self) -> &[DeviceInfo] {
        &self.departed
    }

    /// What waits for the person, which stays until it is closed.
    pub fn waiting(&self) -> Vec<Waiting> {
        self.waiting.iter().cloned().collect()
    }

    /// The person closed what they were told. A notice of the client is marked
    /// as shown, so that it is not told again.
    pub fn dismiss(&mut self, told: &Waiting) {
        self.waiting.retain(|waiting| waiting != told);
        self.closed_lines.retain(|(notice, _)| notice != told);

        if let Waiting::Account(notice) = told
            && let Err(error) = self.send(Request::NoticeShown(notice.clone()))
        {
            log::warn!("sync: {error}");
        }
    }

    /// Closes one line of a notice that says more than this one.
    pub fn close_line(&mut self, told: Waiting, line: String) {
        self.closed_lines.push((told, line));
    }

    pub fn closed_lines(&self) -> &[(Waiting, String)] {
        &self.closed_lines
    }

    /// The person ticked a kind, or with `None` asked to review what waits.
    pub fn ask_first_sync(&mut self, kind: Option<SyncCollection>, cx: &mut Context<Self>) {
        self.first_sync = Some(FirstSync {
            kind,
            accepted: false,
        });
        cx.notify();
    }

    /// The first sync that was asked for was accepted.
    pub fn accept_first_sync(&mut self, cx: &mut Context<Self>) {
        if let Some(first) = &mut self.first_sync {
            first.accepted = true;
        }
        self.forget_shown_first_sync();
        cx.notify();
    }

    /// What was asked for and not accepted is not going on any more.
    pub fn drop_first_sync(&mut self, cx: &mut Context<Self>) {
        if self.first_sync.is_some_and(|first| !first.accepted) {
            self.first_sync = None;
            cx.notify();
        }
    }

    /// The kind the person ticked, while the state does not show it.
    pub fn ticked_kind(&self) -> Option<SyncCollection> {
        self.first_sync.and_then(|first| first.kind)
    }

    /// What the screens say is under way before the state does.
    pub fn starting(&self) -> Option<Starting> {
        self.first_sync.map(|first| {
            if first.accepted || first.kind.is_some() {
                Starting::GoingOn
            } else {
                Starting::Reviewing
            }
        })
    }

    /// Drops what was accepted once the state shows it.
    fn forget_shown_first_sync(&mut self) {
        let Some(first) = self.first_sync.filter(|first| first.accepted) else {
            return;
        };
        let still_off = self.state.account.is_some()
            && self.state.kinds.iter().any(|held| {
                first.kind.map_or(held.waiting, |kind| held.kind == kind)
                    && held.state == KindState::Off
            });
        if !still_off {
            self.first_sync = None;
        }
    }

    /// Every request that was sent, in order.
    #[cfg(any(test, feature = "test-support"))]
    pub fn sent(&self) -> &[(RequestId, Request)] {
        &self.sent
    }

    /// Tells the handle what the worker would.
    #[cfg(any(test, feature = "test-support"))]
    pub fn tell(&mut self, event: SyncEvent, cx: &mut Context<Self>) {
        self.apply(event, cx);
    }

    /// Local changes that stay on this device for now.
    pub fn held(&self) -> &[dbflux_sync::Held] {
        &self.held
    }

    /// What waits for the person. Given once.
    pub fn take_waiting(&mut self) -> Vec<Waiting> {
        self.waiting.drain(..).collect()
    }

    fn apply(&mut self, event: SyncEvent, cx: &mut Context<Self>) {
        match event {
            SyncEvent::State(state) => self.take_state(state),
            SyncEvent::ItemsChanged(kinds) => return self.read_again(kinds, cx),
            SyncEvent::Notices(notices) => return toast::tell_round(&self.app_state, notices, cx),
            SyncEvent::Held(mut held) => {
                held.drain(..held.len().saturating_sub(MAX_WAITING));
                self.held = held;
            }
            SyncEvent::AccountNotices(notices) => {
                self.wait(notices.into_iter().map(Waiting::Account));
            }
            SyncEvent::AccountNoticesDropped(dropped) => self.waiting.retain(
                |waiting| !matches!(waiting, Waiting::Account(notice) if dropped.contains(notice)),
            ),
            SyncEvent::MayBeInAccount(device) => self.wait([Waiting::MayBeInAccount(device)]),
            SyncEvent::Answer(id, answer) => {
                self.open.remove(&id);
                return cx.emit(SyncNews::Answer(id, answer));
            }
            SyncEvent::Flow(id, step) => return cx.emit(SyncNews::Flow(id, step)),
        }
        cx.notify();
    }

    fn take_state(&mut self, state: SyncState) {
        // A device leaves the list of an account only by being revoked. An empty
        // list is of no account, and says nothing.
        if !state.devices.is_empty() {
            let before = &self.state.devices;
            self.waiting.retain(|waiting| {
                let Waiting::MayBeInAccount(device) = waiting else {
                    return true;
                };
                let listed =
                    |devices: &[DeviceInfo]| devices.iter().any(|known| known.id == *device);
                !listed(before) || listed(&state.devices)
            });
            let gone = self
                .state
                .devices
                .iter()
                .filter(|known| state.devices.iter().all(|held| held.id != known.id))
                .cloned();
            self.departed.extend(gone);
        }
        self.state = state;
        self.forget_shown_first_sync();
    }

    fn wait(&mut self, told: impl IntoIterator<Item = Waiting>) {
        self.waiting.extend(told);
        let extra = self.waiting.len().saturating_sub(MAX_WAITING);
        self.waiting.drain(..extra);
    }

    fn read_again(&self, kinds: BTreeSet<SyncCollection>, cx: &mut App) {
        for kind in kinds {
            match kind {
                SyncCollection::SavedSqlQuery => {
                    crate::saved_items::reload_saved_sql_queries(
                        &self.app_state,
                        cx,
                        |error, cx| {
                            report_load_failed(
                                dbflux_i18n::t!(
                                    "document.collection.builder.saved.error.list_failed"
                                )
                                .to_string(),
                                error.to_string(),
                                cx,
                            );
                        },
                    );
                }
                SyncCollection::Snippet => {
                    crate::snippets::reload(&self.app_state, cx, |error, cx| {
                        report_load_failed(
                            dbflux_i18n::t!("settings.snippets.error.load").to_string(),
                            error.to_string(),
                            cx,
                        );
                    });
                }
            }
        }
    }
}

fn report_load_failed(summary: String, cause: String, cx: &mut App) {
    report_error(
        UserFacingError::new(ErrorKind::Storage, summary).with_cause(cause),
        cx,
    );
}

struct SyncGlobal(Entity<SyncHandle>);

impl Global for SyncGlobal {}

type EventSender = Box<dyn Fn(SyncEvent) + Send>;

/// A handle with no worker yet, and where what one tells goes.
fn listen(app_state: Entity<AppStateEntity>, cx: &mut App) -> (Entity<SyncHandle>, EventSender) {
    let sync = cx.new(|_| SyncHandle {
        app_state,
        worker: None,
        state: SyncState::default(),
        open: BTreeSet::new(),
        held: Vec::new(),
        waiting: VecDeque::new(),
        closed_lines: Vec::new(),
        first_sync: None,
        departed: Vec::new(),
        #[cfg(any(test, feature = "test-support"))]
        sent: Vec::new(),
    });
    let (sender, mut events) = mpsc::unbounded();

    cx.spawn({
        let sync = sync.clone();
        async move |cx| {
            while let Some(event) = events.next().await {
                sync.update(cx, |sync, cx| sync.apply(event, cx));
            }
        }
    })
    .detach();

    let sender = move |event| {
        // The application is quitting if nobody receives.
        if let Err(error) = sender.unbounded_send(event) {
            log::debug!("sync: an event was not taken: {error}");
        }
    };

    (sync, Box::new(sender))
}

/// The variable that asks for sync, with `1`.
pub const ENABLE_VARIABLE: &str = "DBFLUX_SYNC";

/// Whether the application starts sync. No server is offered yet, so it is only
/// for who asks for it. A database with something of sync saved has it always:
/// its synced items would be read-only without a worker.
pub fn is_wanted(asked: Option<&OsStr>, app_state: &Entity<AppStateEntity>, cx: &App) -> bool {
    if asked.is_some_and(|asked| asked == "1") {
        return true;
    }

    match app_state.read(cx).storage_runtime().has_sync_state() {
        Ok(saved) => saved,
        // The worker finds the same error and tells it to the person.
        Err(error) => {
            log::error!("whether sync is in use could not be read: {error}");
            true
        }
    }
}

/// Starts syncing the database of `app_state`. Only the graphical application
/// calls it, and a second call does nothing.
pub fn start(app_state: &Entity<AppStateEntity>, keyring: Arc<dyn Keyring>, cx: &mut App) {
    if cx.has_global::<SyncGlobal>() {
        return;
    }

    let (sync, events) = listen(app_state.clone(), cx);
    let name = device_name(gethostname::gethostname().into_string().ok());

    match worker(app_state, keyring, name, events, cx) {
        Ok(worker) => {
            sync.update(cx, |sync, _| sync.worker = Some(worker));
            cx.set_global(SyncGlobal(sync));
        }
        Err(error) => log::error!("sync could not start: {error}"),
    }
}

/// A worker on the database of `app_state`. [`start`] and the double of the
/// tests make theirs here.
fn worker(
    app_state: &Entity<AppStateEntity>,
    keyring: Arc<dyn Keyring>,
    device_name: String,
    events: EventSender,
    cx: &App,
) -> std::io::Result<Worker> {
    let state = app_state.read(cx);
    let runtime = state.storage_runtime();

    Worker::start(WorkerConfig {
        database: runtime.dbflux_db_path().to_path_buf(),
        gate: runtime.sync_gate(),
        keyring,
        device_name,
        audit: Arc::new(state.audit_service().clone()),
        events,
    })
}

/// `None` outside the graphical application, and if the worker could not start.
pub fn handle(cx: &App) -> Option<Entity<SyncHandle>> {
    cx.try_global::<SyncGlobal>().map(|sync| sync.0.clone())
}

/// Asks the worker to end. The task completes when it did, or when it was left
/// at work after [`Worker::stop`] gave up waiting.
pub fn stop(cx: &mut App) -> Task<()> {
    let Some(worker) = handle(cx).and_then(|sync| sync.update(cx, |sync, _| sync.worker.take()))
    else {
        return Task::ready(());
    };

    // A thread of its own: the wait blocks, and the executors must not.
    let (done, ended) = oneshot::channel();
    let waiting = std::thread::Builder::new()
        .name("dbflux-sync-stop".to_owned())
        .spawn(move || {
            if !worker.stop() {
                log::warn!("sync is still at work and is left behind");
            }
            // Nobody waits if the application quit meanwhile.
            done.send(()).ok();
        });

    // The worker was dropped with the closure, which also asks it to end.
    if let Err(error) = waiting {
        log::warn!("sync could not be waited for: {error}");
    }

    cx.spawn(async move |_| {
        // An error means there is nothing left to wait for.
        ended.await.ok();
    })
}

/// What a form proposes as the name of this device.
pub fn default_device_name() -> String {
    device_name(gethostname::gethostname().into_string().ok())
}

/// The host name as far as a [`DeviceName`] takes it.
fn device_name(host: Option<String>) -> String {
    let mut name = String::new();
    let mut prefix = String::new();

    for character in host.unwrap_or_default().trim().chars() {
        prefix.push(character);
        let candidate = prefix.trim_end();
        if candidate.len() == prefix.len() && DeviceName::new(candidate).is_err() {
            break;
        }
        candidate.clone_into(&mut name);
    }

    if name.is_empty() {
        NAMELESS_DEVICE.to_owned()
    } else {
        name
    }
}
