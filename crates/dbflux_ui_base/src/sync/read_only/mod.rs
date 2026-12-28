//! Which synced items cannot be changed now, for the screens that show them.

use std::sync::{Arc, Mutex, PoisonError};

use dbflux_components::composites::{PopoverState, help};
// Bolt's own: the artboards draw no icon here, and the product's adds one.
use bolt::primitives::{BannerBlock, BannerVariant, TitleLook};
use dbflux_storage::{ChangeTracking, GateReason, SyncCollection, SyncGate};
use futures::StreamExt as _;
use futures::channel::mpsc;
use gpui::{App, AppContext as _, Context, ElementId, Entity, Global, Subscription, Task};

use super::{KindState, SyncHandle};
use crate::app_state_entity::AppStateEntity;

#[cfg(test)]
mod tests;

/// The sync gate, narrowed to the kinds the database tracks.
pub struct SyncReadOnly {
    app_state: Entity<AppStateEntity>,
    gate: SyncGate,
    tracked: Vec<SyncCollection>,
    /// Read off the interface thread. `None` until it opens.
    tracking: Option<Arc<Mutex<ChangeTracking>>>,
    /// What the worker last said of each kind: it starts and stops tracking
    /// one without moving the gate.
    kinds: Vec<(SyncCollection, KindState)>,
    /// The read under way. A newer one replaces it.
    reading: Option<Task<()>>,
    _sync_changes: Option<Subscription>,
}

impl SyncReadOnly {
    /// Why the synced items of `kind` cannot be changed, `None` when they can.
    pub fn reason(&self, kind: SyncCollection) -> Option<GateReason> {
        self.gate
            .state()
            .closes(kind)
            .filter(|_| self.tracked.contains(&kind))
    }

    fn open_tracking(&mut self, cx: &App) {
        if self.tracking.is_some() {
            return;
        }
        self.tracking = self
            .app_state
            .read(cx)
            .storage_runtime()
            .change_tracking()
            .inspect_err(|error| log::warn!("sync: the synced kinds cannot be read: {error}"))
            .ok()
            .map(|tracking| Arc::new(Mutex::new(tracking)));
    }

    fn reload(&mut self, cx: &mut Context<Self>) {
        self.open_tracking(cx);
        let Some(tracking) = self.tracking.clone() else {
            return;
        };
        let read = cx.background_executor().spawn(async move {
            let tracking = tracking.lock().unwrap_or_else(PoisonError::into_inner);
            tracking.enabled()
        });

        self.reading = Some(cx.spawn(async move |this, cx| {
            let enabled = read.await;
            let taken = this.update(cx, |this, cx| match enabled {
                Ok(enabled) => {
                    let tracked: Vec<SyncCollection> =
                        enabled.iter().map(|kind| kind.collection).collect();
                    if tracked != this.tracked {
                        this.tracked = tracked;
                        cx.notify();
                    }
                }
                // What was last read stays: the write itself is still refused.
                Err(error) => log::warn!("sync: the synced kinds could not be read: {error}"),
            });
            if let Err(error) = taken {
                log::debug!("sync: the synced kinds are no longer watched: {error}");
            }
        }));
    }

    fn worker_said(&mut self, kinds: Vec<(SyncCollection, KindState)>, cx: &mut Context<Self>) {
        if kinds != self.kinds {
            self.kinds = kinds;
            self.reload(cx);
        }
    }
}

struct ReadOnlyGlobal(Entity<SyncReadOnly>);

impl Global for ReadOnlyGlobal {}

fn kinds_of(sync: &SyncHandle) -> Vec<(SyncCollection, KindState)> {
    sync.state()
        .kinds
        .iter()
        .map(|kind| (kind.kind, kind.state))
        .collect()
}

/// The one watcher of the application.
pub fn read_only(app_state: &Entity<AppStateEntity>, cx: &mut App) -> Entity<SyncReadOnly> {
    if let Some(watcher) = cx.try_global::<ReadOnlyGlobal>() {
        return watcher.0.clone();
    }

    let gate = app_state.read(cx).storage_runtime().sync_gate();
    let (sender, mut changes) = mpsc::unbounded();
    gate.watch(move || {
        // The application is quitting if nobody receives.
        if let Err(error) = sender.unbounded_send(()) {
            log::debug!("sync: a change of the gate was not taken: {error}");
        }
    });

    let sync = super::handle(cx);
    let watcher = cx.new(|cx| {
        let kinds = sync
            .as_ref()
            .map(|sync| kinds_of(sync.read(cx)))
            .unwrap_or_default();
        let mut watcher = SyncReadOnly {
            app_state: app_state.clone(),
            gate,
            tracked: Vec::new(),
            tracking: None,
            kinds,
            reading: None,
            _sync_changes: sync.map(|sync| {
                cx.observe(&sync, |this: &mut SyncReadOnly, sync, cx| {
                    let kinds = kinds_of(sync.read(cx));
                    this.worker_said(kinds, cx);
                })
            }),
        };
        watcher.reload(cx);
        watcher
    });

    cx.spawn({
        let watcher = watcher.downgrade();
        async move |cx| {
            // The gate tells only its changes.
            while changes.next().await.is_some() {
                let told = watcher.update(cx, |watcher, cx| {
                    cx.notify();
                    watcher.reload(cx);
                });
                if let Err(error) = told {
                    log::debug!("sync: the gate is no longer watched: {error}");
                    break;
                }
            }
        }
    })
    .detach();

    cx.set_global(ReadOnlyGlobal(watcher.clone()));
    watcher
}

/// The line that says why, `None` while sync starts, which takes a moment.
pub fn read_only_line(reason: GateReason) -> Option<String> {
    Some(match reason {
        GateReason::NotStarted => return None,
        GateReason::Offline => dbflux_i18n::t!("sync.read_only.offline"),
        // The server has no read-only account.
        GateReason::Stopped | GateReason::ReadOnlyAccount => {
            dbflux_i18n::t!("sync.read_only.stopped")
        }
        GateReason::OtherProcess => dbflux_i18n::t!("sync.read_only.other_process"),
    })
}

/// The line with its "?", for the screens that show read-only items.
pub fn read_only_banner(
    id: impl Into<ElementId>,
    help_id: impl Into<ElementId>,
    help_state: Entity<PopoverState>,
    reason: GateReason,
    focused: bool,
) -> Option<BannerBlock> {
    let line = read_only_line(reason)?;

    Some(
        BannerBlock::new(BannerVariant::Warning, line)
            .title_look(TitleLook::Accent)
            .id(id)
            .with_title_adornment(
                help(
                    help_id,
                    help_state,
                    dbflux_i18n::t!("sync.read_only.help_label"),
                    dbflux_i18n::t!("sync.read_only.help"),
                )
                .focused(focused),
            ),
    )
}
