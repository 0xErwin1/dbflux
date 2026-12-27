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
    Answer, FlowStep, Request, RequestId, SyncEvent, SyncState, Worker, WorkerConfig, WorkerGone,
};
use dbflux_storage::SyncCollection;
use dbflux_sync_client::Keyring;
use dbflux_sync_protocol::{DeviceId, DeviceName};
use futures::StreamExt as _;
use futures::channel::{mpsc, oneshot};
use gpui::{App, AppContext as _, Context, Entity, EventEmitter, Global, Task};

use crate::app_state_entity::AppStateEntity;
use crate::user_error::{ErrorKind, UserFacingError, report_error};

#[cfg(test)]
mod tests;

/// How much is kept for the screens; the last ones win.
const MAX_WAITING: usize = 64;

/// The name of a device that has no host name.
const NAMELESS_DEVICE: &str = "DBFlux";

/// What is told to whoever listens at that moment.
#[derive(Debug)]
pub enum SyncNews {
    /// Each request is answered once.
    Answer(RequestId, Answer),
    /// The step the flow of this request is on.
    Flow(RequestId, FlowStep),
}

/// Something the person has to be told once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Waiting {
    Round(dbflux_sync::Notice),
    Account(dbflux_sync_client::Notice),
    /// A device that may be in the account although its flow was dropped.
    MayBeInAccount(DeviceId),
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
}

impl EventEmitter<SyncNews> for SyncHandle {}

impl SyncHandle {
    pub fn state(&self) -> &SyncState {
        &self.state
    }

    /// Returns at once: what comes of the request is emitted as [`SyncNews`].
    pub fn send(&mut self, request: Request) -> Result<RequestId, WorkerGone> {
        let id = self.worker.as_ref().ok_or(WorkerGone)?.send(request)?;
        self.open.insert(id);

        Ok(id)
    }

    /// The request was sent and is not answered.
    pub fn is_open(&self, id: RequestId) -> bool {
        self.open.contains(&id)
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
            SyncEvent::State(state) => self.state = state,
            SyncEvent::ItemsChanged(kinds) => return self.read_again(kinds, cx),
            SyncEvent::Notices(notices) => self.wait(notices.into_iter().map(Waiting::Round)),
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

    let state = app_state.read(cx);
    let runtime = state.storage_runtime();
    let database = runtime.dbflux_db_path().to_path_buf();
    let gate = runtime.sync_gate();
    let audit = Arc::new(state.audit_service().clone());
    let (sync, events) = listen(app_state.clone(), cx);

    let config = WorkerConfig {
        database,
        gate,
        keyring,
        device_name: device_name(gethostname::gethostname().into_string().ok()),
        audit,
        events,
    };

    match Worker::start(config) {
        Ok(worker) => {
            sync.update(cx, |sync, _| sync.worker = Some(worker));
            cx.set_global(SyncGlobal(sync));
        }
        Err(error) => log::error!("sync could not start: {error}"),
    }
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
