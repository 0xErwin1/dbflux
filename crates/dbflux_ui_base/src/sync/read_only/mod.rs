//! Which synced items cannot be changed now, for the screens that show them.

use dbflux_components::composites::{PopoverState, help};
// Bolt's own: the artboards draw no icon here, and the product's adds one.
use bolt::primitives::{BannerBlock, BannerVariant, TitleLook};
use dbflux_storage::{GateReason, SyncCollection, SyncGate};
use futures::StreamExt as _;
use futures::channel::mpsc;
use gpui::{App, AppContext as _, Context, ElementId, Entity, Global, Subscription};

use crate::app_state_entity::AppStateEntity;

#[cfg(test)]
mod tests;

/// The sync gate, narrowed to the kinds the database tracks.
pub struct SyncReadOnly {
    app_state: Entity<AppStateEntity>,
    gate: SyncGate,
    tracked: Vec<SyncCollection>,
    /// The worker starts and stops tracking a kind without moving the gate.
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

    fn reload(&mut self, cx: &mut Context<Self>) {
        let enabled = self
            .app_state
            .read(cx)
            .storage_runtime()
            .change_tracking()
            .and_then(|tracking| tracking.enabled());

        // What was last read stays: the write itself is still refused.
        match enabled {
            Ok(enabled) => {
                self.tracked = enabled.iter().map(|kind| kind.collection).collect();
            }
            Err(error) => log::warn!("sync: the synced kinds could not be read: {error}"),
        }
        cx.notify();
    }
}

struct ReadOnlyGlobal(Entity<SyncReadOnly>);

impl Global for ReadOnlyGlobal {}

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
        let mut watcher = SyncReadOnly {
            app_state: app_state.clone(),
            gate,
            tracked: Vec::new(),
            _sync_changes: sync
                .map(|sync| cx.observe(&sync, |this: &mut SyncReadOnly, _, cx| this.reload(cx))),
        };
        watcher.reload(cx);
        watcher
    });

    cx.spawn({
        let watcher = watcher.downgrade();
        async move |cx| {
            while changes.next().await.is_some() {
                if let Err(error) = watcher.update(cx, |watcher, cx| watcher.reload(cx)) {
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
) -> Option<BannerBlock> {
    let line = read_only_line(reason)?;

    Some(
        BannerBlock::new(BannerVariant::Warning, line)
            .title_look(TitleLook::Accent)
            .id(id)
            .with_title_adornment(help(
                help_id,
                help_state,
                dbflux_i18n::t!("sync.read_only.help_label"),
                dbflux_i18n::t!("sync.read_only.help"),
            )),
    )
}
