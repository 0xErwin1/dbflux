//! Settings › Sync: what the worker says, and the requests that need no dialog.

use std::collections::{BTreeMap, BTreeSet};

use dbflux_app::keymap::Modifiers;
use dbflux_app::sync::worker::{
    Answer, FlowKind, Reason, Refused, Request, RequestId, Status, SyncState,
};
use dbflux_components::composites::PopoverState;
use dbflux_core::chrono::Local;
use dbflux_storage::SyncCollection;
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::keymap::key_chord_from_gpui;
use dbflux_ui_base::sync::AccountNotice;
use dbflux_ui_base::sync::{
    self, KindState, SectionView, Starting, SyncAction, SyncDialog, SyncHandle, SyncNews,
    ViewInput, Waiting,
};
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::prelude::*;
use gpui::*;

use super::section_trait::SectionFocusEvent;
use super::{SettingsSection, SettingsSectionId};
use dialog::{DialogEvent, DialogKind, FlowDialog};

mod dialog;
mod render;
#[cfg(test)]
pub(super) mod tests;

/// A stop of the keyboard cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SyncItem {
    TitleHelp,
    OfflineHelp,
    KindsHelp,
    Act(SyncAction),
    Open(SyncDialog),
}

/// A first sync asked for, from the request until the state shows it.
#[derive(Debug, Clone, Copy)]
struct FirstSync {
    /// The box that was ticked, `None` for every kind that waits.
    kind: Option<SyncCollection>,
    accepted: bool,
}

/// The one line of a request that failed.
fn report_failure(cx: &mut App) {
    report_line(dbflux_i18n::t!("sync.state.server_error"), cx);
}

fn report_line(line: String, cx: &mut App) {
    report_error(UserFacingError::new(ErrorKind::Network, line), cx);
}

pub(super) struct SyncSection {
    app_state: Entity<AppStateEntity>,
    /// `None` if the application does not sync.
    sync: Option<Entity<SyncHandle>>,
    title_help: Entity<PopoverState>,
    offline_help: Entity<PopoverState>,
    kinds_help: Entity<PopoverState>,
    dialog: Option<Entity<FlowDialog>>,
    _dialog_events: Vec<Subscription>,
    /// This device became a member: the first sync is reviewed as the next
    /// step, once the worker says that kinds wait.
    review_due: bool,
    /// This device became a member and the state does not say it yet.
    joined: bool,
    starting: Option<FirstSync>,
    /// Turning sync on found no keyring to use.
    needs_keyring: bool,
    /// What the last dialog was opened from, where the cursor goes back to.
    opener: Option<SyncItem>,
    /// Requests of this section with no answer yet.
    asked: BTreeSet<RequestId>,
    /// Requests of a dialog that closed before their answer, with what their
    /// failure says.
    left: BTreeMap<RequestId, String>,
    /// What is being discarded, which is not asked twice.
    discarding: BTreeMap<RequestId, FlowKind>,
    content_focused: bool,
    cursor: usize,
    /// The stops as they were last drawn.
    stops: Vec<SyncItem>,
    _subscriptions: Vec<Subscription>,
}

impl EventEmitter<SectionFocusEvent> for SyncSection {}

impl SyncSection {
    pub(super) fn new(
        app_state: Entity<AppStateEntity>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let sync = sync::handle(cx);
        let subscriptions = sync
            .iter()
            .flat_map(|sync| {
                [
                    cx.observe_in(sync, window, |this, _, window, cx| {
                        this.joined &= this.state(cx).account.is_none();
                        this.needs_keyring &= this.state(cx).account.is_none();
                        this.forget_shown_start(cx);
                        this.review_if_due(window, cx);
                        cx.notify();
                    }),
                    cx.subscribe(sync, |this, _, news: &SyncNews, cx| this.hear(news, cx)),
                ]
            })
            .collect();

        Self {
            app_state,
            sync,
            title_help: cx.new(PopoverState::help),
            offline_help: cx.new(PopoverState::help),
            kinds_help: cx.new(PopoverState::help),
            dialog: None,
            _dialog_events: Vec::new(),
            review_due: false,
            joined: false,
            opener: None,
            starting: None,
            needs_keyring: false,
            asked: BTreeSet::new(),
            left: BTreeMap::new(),
            discarding: BTreeMap::new(),
            content_focused: false,
            cursor: 0,
            stops: Vec::new(),
            _subscriptions: subscriptions,
        }
    }

    /// What the person is to be told, each with a Close. A revocation is not
    /// among them: the state says it.
    fn told(&self, cx: &App) -> Vec<Waiting> {
        let waiting = self
            .sync
            .as_ref()
            .map(|sync| sync.read(cx).waiting())
            .unwrap_or_default();

        waiting
            .into_iter()
            .filter(|told| !matches!(told, Waiting::Account(AccountNotice::Revoked { .. })))
            .collect()
    }

    fn hear(&mut self, news: &SyncNews, cx: &mut Context<Self>) {
        let SyncNews::Answer(id, answer) = news else {
            return;
        };

        if self.discarding.remove(id).is_some() {
            cx.notify();
        }
        if let Some(line) = self.left.remove(id) {
            // Without an account there was nothing to turn off.
            if !matches!(answer, Answer::Done | Answer::Refused(Refused::NoAccount)) {
                log::warn!("sync: a request of a closed dialog ended with {answer:?}");
                report_line(line, cx);
            }
            return;
        }
        if !self.asked.remove(id) || *answer == Answer::Done {
            return;
        }
        log::warn!("sync: a request of the settings ended with {answer:?}");
        match answer {
            // Discarding a revocation that the server may have already.
            Answer::Failed(Reason::StillRevoking) => {
                report_line(dbflux_i18n::t!("sync.dialog.revoke_still"), cx);
            }
            _ => report_failure(cx),
        }
    }

    fn state(&self, cx: &App) -> SyncState {
        match &self.sync {
            Some(sync) => sync.read(cx).state().clone(),
            None => SyncState {
                status: Status::Off,
                ..SyncState::default()
            },
        }
    }

    fn view(&self, state: &SyncState, cx: &App) -> SectionView {
        let departed = self
            .sync
            .as_ref()
            .map(|sync| sync.read(cx).departed())
            .unwrap_or_default();

        let closed = self
            .sync
            .as_ref()
            .map(|sync| sync.read(cx).closed_lines())
            .unwrap_or_default();

        sync::section_view(&ViewInput {
            state,
            departed,
            closed,
            needs_keyring: self.needs_keyring,
            notices: &self.told(cx),
            now: Local::now(),
            joined: self.joined,
            starting: self.starting.map(|first| {
                if first.accepted || first.kind.is_some() {
                    Starting::GoingOn
                } else {
                    Starting::Reviewing
                }
            }),
        })
    }

    /// The stops of the cursor, in the order they are drawn.
    fn items(view: &SectionView, state: &SyncState) -> Vec<SyncItem> {
        let mut items = vec![SyncItem::TitleHelp];

        for banner in &view.banners {
            if banner.help.is_some() {
                items.push(SyncItem::OfflineHelp);
            }
            items.extend(
                banner
                    .actions
                    .iter()
                    .map(|(action, _)| SyncItem::Act(*action)),
            );
        }

        if view.turn_on {
            items.extend(
                [
                    SyncDialog::CreateAccount,
                    SyncDialog::AddThisDevice,
                    SyncDialog::Recover,
                ]
                .map(SyncItem::Open),
            );
        }

        let told = view
            .notices
            .iter()
            .flat_map(|banner| banner.actions.iter())
            .map(|(action, _)| SyncItem::Act(*action));

        if !view.account {
            if view.this_device_only {
                items.extend(told);
                items.push(SyncItem::Open(SyncDialog::TurnOff));
                return items;
            }
            let at = if view.turn_on {
                items.len() - 3
            } else {
                items.len()
            };
            items.splice(at..at, told);
            return items;
        }

        if let Some(approval) = &view.approval {
            items.extend(
                approval
                    .actions
                    .iter()
                    .map(|(action, _)| SyncItem::Act(*action)),
            );
        }
        items.extend(told);
        items.extend(
            state
                .devices
                .iter()
                .filter(|device| !device.this_device)
                .map(|device| SyncItem::Open(SyncDialog::Revoke(device.id))),
        );
        items.push(SyncItem::Open(SyncDialog::AddDevice));
        items.push(SyncItem::KindsHelp);
        items.extend(
            state
                .kinds
                .iter()
                .map(|kind| SyncItem::Open(Self::kind_dialog(kind.kind, !Self::is_on(kind.state)))),
        );
        items.push(SyncItem::Open(SyncDialog::ChangeWords));
        items.push(SyncItem::Open(SyncDialog::TurnOff));

        items
    }

    fn is_on(state: KindState) -> bool {
        matches!(state, KindState::On | KindState::FirstSync)
    }

    fn kind_dialog(kind: SyncCollection, turn_on: bool) -> SyncDialog {
        SyncDialog::Kind { kind, turn_on }
    }

    /// The one place a dialog is asked for.
    fn open_dialog(&mut self, dialog: SyncDialog, window: &mut Window, cx: &mut Context<Self>) {
        cx.notify();

        let (kind, continuing) = match dialog {
            SyncDialog::CreateAccount => (DialogKind::Create, false),
            SyncDialog::Recover => (DialogKind::Recover, false),
            SyncDialog::ChangeWords => (DialogKind::Change, false),
            SyncDialog::Continue(FlowKind::Creating) => (DialogKind::Create, true),
            SyncDialog::Continue(FlowKind::Recovering) => (DialogKind::Recover, true),
            SyncDialog::Continue(FlowKind::ChangingWords) => (DialogKind::Change, true),
            SyncDialog::AddThisDevice => (DialogKind::Join, false),
            SyncDialog::Revoke(device) => (DialogKind::Revoke(Some(device)), false),
            SyncDialog::Continue(FlowKind::Revocation) => (DialogKind::Revoke(None), true),
            SyncDialog::TurnOff => (DialogKind::TurnOff, false),
            SyncDialog::Continue(FlowKind::Joining) => (DialogKind::Join, true),
            // An approval goes on only with its code, typed again.
            SyncDialog::AddDevice | SyncDialog::Continue(FlowKind::Approval) => {
                (DialogKind::Approve, false)
            }
            SyncDialog::Kind {
                kind,
                turn_on: true,
            } => (DialogKind::FirstSync(Some(kind)), false),
            SyncDialog::Kind {
                kind,
                turn_on: false,
            } => (DialogKind::KindOff(kind), false),
            // Nothing is shown as unfinished for a rotation.
            SyncDialog::Continue(FlowKind::Rotation) => return,
        };
        self.show_dialog(kind, continuing, window, cx);
    }

    fn show_dialog(
        &mut self,
        kind: DialogKind,
        continuing: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        // What the person asks for comes before a first sync that draws
        // nothing, which must be over for the worker to take it.
        if let Some(open) = self.dialog.clone() {
            if !open.read(cx).is_silent() {
                return;
            }
            self.review_due |= open.read(cx).is_automatic();
            open.update(cx, |dialog, cx| dialog.abandon(cx));
            self.dialog = None;
            self._dialog_events.clear();
        }
        let Some(sync) = self.sync.clone() else {
            return;
        };

        // One that was accepted is still to be shown by the state.
        self.starting = match kind {
            DialogKind::FirstSync(kind) => Some(FirstSync {
                kind,
                accepted: false,
            }),
            _ => self.starting.filter(|first| first.accepted),
        };

        let dialog = cx.new(|cx| FlowDialog::new(sync, kind, continuing, window, cx));
        // One that could not send was closed as it was made, before anyone
        // listened.
        if dialog.read(cx).closed {
            self.starting = self.starting.filter(|first| first.accepted);
            return;
        }
        self._dialog_events = vec![
            cx.subscribe_in(&dialog, window, Self::dialog_event),
            cx.observe(&dialog, |_, _, cx| cx.notify()),
        ];
        self.dialog = Some(dialog);
    }

    fn dialog_event(
        &mut self,
        _dialog: &Entity<FlowDialog>,
        event: &DialogEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if matches!(event, DialogEvent::Member) {
            self.review_due = true;
            self.joined = self.state(cx).account.is_none();
            cx.notify();
            return;
        }
        if let DialogEvent::LeftPending(request, line) = event {
            self.left.insert(*request, line.clone());
            return;
        }
        if matches!(event, DialogEvent::NoKeyring) {
            self.needs_keyring = true;
            return;
        }
        if matches!(event, DialogEvent::Synced) {
            if let Some(first) = &mut self.starting {
                first.accepted = true;
            }
            self.forget_shown_start(cx);
            return;
        }
        self.dialog = None;
        self.starting = self.starting.filter(|first| first.accepted);
        cx.notify();
        // The stops may have moved while the dialog was open.
        if let Some(at) = self
            .stops
            .iter()
            .position(|stop| Some(*stop) == self.opener)
        {
            self.cursor = at;
        }

        if matches!(event, DialogEvent::TurnOff) {
            self.open_dialog(SyncDialog::TurnOff, window, cx);
        }
        self.review_if_due(window, cx);
    }

    /// Drops what was asked for once the state shows it.
    fn forget_shown_start(&mut self, cx: &mut Context<Self>) {
        let Some(first) = self.starting.filter(|first| first.accepted) else {
            return;
        };
        let state = self.state(cx);
        let still_off = state.account.is_some()
            && state.kinds.iter().any(|held| {
                first.kind.map_or(held.waiting, |kind| held.kind == kind)
                    && held.state == KindState::Off
            });
        if !still_off {
            self.starting = None;
        }
    }

    /// The dialog that covers the settings window, if one is open.
    pub(super) fn overlay(&self, cx: &App) -> Option<AnyView> {
        self.dialog
            .clone()
            .filter(|dialog| !dialog.read(cx).is_silent())
            .map(AnyView::from)
    }

    fn review_if_due(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let waits = self.state(cx).kinds.iter().any(|kind| kind.waiting);

        if self.review_due && waits && self.dialog.is_none() {
            self.review_due = false;
            self.show_dialog(DialogKind::FirstSync(None), false, window, cx);
        }
    }

    fn send(&mut self, request: Request, cx: &mut Context<Self>) -> Option<RequestId> {
        let sync = self.sync.as_ref()?;

        match sync.update(cx, |sync, _| sync.send(request)) {
            Ok(id) => {
                self.asked.insert(id);
                Some(id)
            }
            Err(error) => {
                log::warn!("sync: {error}");
                report_failure(cx);
                None
            }
        }
    }

    fn is_discarding(&self, action: SyncAction) -> bool {
        let kind = match action {
            SyncAction::Discard(kind) => kind,
            SyncAction::CloseApproval => FlowKind::Approval,
            _ => return false,
        };

        self.discarding.values().any(|held| *held == kind)
    }

    fn discard(&mut self, kind: FlowKind, cx: &mut Context<Self>) {
        if self.discarding.values().any(|held| *held == kind) {
            return;
        }
        if let Some(id) = self.send(Request::Discard(kind), cx) {
            self.discarding.insert(id, kind);
            cx.notify();
        }
    }

    fn run(&mut self, action: SyncAction, window: &mut Window, cx: &mut Context<Self>) {
        match action {
            // With no account there is nothing to sync: the next try asks the
            // keyring again.
            SyncAction::CheckAgain if self.needs_keyring => {
                self.needs_keyring = false;
                cx.notify();
            }
            SyncAction::ChangeWords(_) => self.open_dialog(SyncDialog::ChangeWords, window, cx),
            SyncAction::SyncNow | SyncAction::Retry | SyncAction::CheckAgain => {
                self.send(Request::SyncNow, cx);
            }
            SyncAction::Review => {
                self.review_due = false;
                self.show_dialog(DialogKind::FirstSync(None), false, window, cx);
            }
            SyncAction::Dismiss(banner) => {
                let told = self.told(cx);
                let view = self.view(&self.state(cx), cx);
                let line = view.notices.get(banner).map(|shown| shown.title.clone());
                let (Some(sync), Some(line), Some(closed)) =
                    (&self.sync, line, view.told.get(banner))
                else {
                    return;
                };
                sync.update(cx, |sync, cx| {
                    for at in closed {
                        let Some(notice) = told.get(*at) else {
                            continue;
                        };
                        // A notice of two devices stays until both are closed.
                        let elsewhere = view
                            .told
                            .iter()
                            .enumerate()
                            .any(|(other, places)| other != banner && places.contains(at));
                        if elsewhere {
                            sync.close_line(notice.clone(), line.clone());
                        } else {
                            sync.dismiss(notice);
                        }
                    }
                    cx.notify();
                });
            }
            SyncAction::ViewInAudit => self
                .app_state
                .update(cx, |state, cx| state.request_open_audit(None, cx)),
            SyncAction::Discard(kind) => self.discard(kind, cx),
            SyncAction::CloseApproval => self.discard(FlowKind::Approval, cx),
            SyncAction::Continue(kind) => self.open_dialog(SyncDialog::Continue(kind), window, cx),
        }
    }

    fn activate(&mut self, item: SyncItem, window: &mut Window, cx: &mut Context<Self>) {
        // A click moves the cursor too.
        if let Some(at) = self.stops.iter().position(|stop| *stop == item) {
            self.cursor = at;
        }
        self.opener = Some(item);
        let help = match item {
            SyncItem::TitleHelp => &self.title_help,
            SyncItem::OfflineHelp => &self.offline_help,
            SyncItem::KindsHelp => &self.kinds_help,
            SyncItem::Open(dialog) => return self.open_dialog(dialog, window, cx),
            SyncItem::Act(action) => {
                let state = self.state(cx);
                let view = self.view(&state, cx);
                let usable = view
                    .banners
                    .iter()
                    .chain(&view.approval)
                    .chain(&view.notices)
                    .any(|banner| banner.actions.contains(&(action, true)));
                if usable {
                    self.run(action, window, cx);
                }
                return;
            }
        };

        help.update(cx, |help, cx| help.toggle_pinned(window, cx));
    }

    fn move_cursor(&mut self, forward: bool, cx: &mut Context<Self>) {
        let state = self.state(cx);
        let count = Self::items(&self.view(&state, cx), &state).len();

        self.cursor = if forward {
            (self.cursor + 1).min(count.saturating_sub(1))
        } else {
            self.cursor.min(count).saturating_sub(1)
        };
        cx.notify();
    }
}

impl SettingsSection for SyncSection {
    fn section_id(&self) -> SettingsSectionId {
        SettingsSectionId::Sync
    }

    fn handle_key_event(
        &mut self,
        event: &KeyDownEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let chord = key_chord_from_gpui(&event.keystroke);
        let none = Modifiers::none();

        match (chord.key.as_str(), chord.modifiers) {
            ("j" | "down" | "tab", modifiers) if modifiers == none => self.move_cursor(true, cx),
            ("k" | "up", modifiers) if modifiers == none => self.move_cursor(false, cx),
            ("tab", modifiers) if modifiers == Modifiers::shift() => self.move_cursor(false, cx),
            ("enter" | "space", modifiers) if modifiers == none => {
                let state = self.state(cx);
                let items = Self::items(&self.view(&state, cx), &state);
                if let Some(item) = items.get(self.cursor.min(items.len().saturating_sub(1))) {
                    self.activate(*item, window, cx);
                }
            }
            ("escape", modifiers) if modifiers == none => {
                cx.emit(SectionFocusEvent::RequestFocusReturn);
            }
            _ => {}
        }
    }

    fn focus_in(&mut self, _window: &mut Window, cx: &mut Context<Self>) {
        self.content_focused = true;
        cx.notify();
    }

    fn focus_out(&mut self, _window: &mut Window, cx: &mut Context<Self>) {
        self.content_focused = false;
        cx.notify();
    }
}
