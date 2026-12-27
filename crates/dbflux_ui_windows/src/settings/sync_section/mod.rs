//! Settings › Sync: what the worker says, and the requests that need no dialog.

use std::collections::BTreeSet;

use dbflux_app::keymap::Modifiers;
use dbflux_app::sync::worker::{FlowKind, Request, RequestId, Status, SyncState};
use dbflux_components::composites::PopoverState;
use dbflux_core::chrono::Local;
use dbflux_storage::SyncCollection;
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::keymap::key_chord_from_gpui;
use dbflux_ui_base::sync::{
    self, DeviceId, KindState, SectionView, SyncAction, SyncDialog, SyncHandle, SyncNews, ViewInput,
};
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::prelude::*;
use gpui::*;

use super::section_trait::SectionFocusEvent;
use super::{SettingsSection, SettingsSectionId};

mod render;
#[cfg(test)]
mod tests;

/// A stop of the keyboard cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SyncItem {
    TitleHelp,
    OfflineHelp,
    KindsHelp,
    Act(SyncAction),
    Open(SyncDialog),
}

pub(super) struct SyncSection {
    app_state: Entity<AppStateEntity>,
    /// `None` if the application does not sync.
    sync: Option<Entity<SyncHandle>>,
    title_help: Entity<PopoverState>,
    offline_help: Entity<PopoverState>,
    kinds_help: Entity<PopoverState>,
    /// The dialog the person asked for, until one opens it.
    requested: Option<SyncDialog>,
    may_be_in_account: Vec<DeviceId>,
    /// Requests of this section with no answer yet.
    asked: BTreeSet<RequestId>,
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
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let sync = sync::handle(cx);
        let subscriptions = sync
            .iter()
            .flat_map(|sync| {
                [
                    cx.observe(sync, |this, _, cx| this.take_waiting(cx)),
                    cx.subscribe(sync, |this, _, news: &SyncNews, cx| this.hear(news, cx)),
                ]
            })
            .collect();

        let mut section = Self {
            app_state,
            sync,
            title_help: cx.new(PopoverState::help),
            offline_help: cx.new(PopoverState::help),
            kinds_help: cx.new(PopoverState::help),
            requested: None,
            may_be_in_account: Vec::new(),
            asked: BTreeSet::new(),
            content_focused: false,
            cursor: 0,
            stops: Vec::new(),
            _subscriptions: subscriptions,
        };
        section.take_waiting(cx);
        section
    }

    fn take_waiting(&mut self, cx: &mut Context<Self>) {
        if let Some(sync) = &self.sync {
            let devices = sync.update(cx, |sync, _| sync.take_may_be_in_account());
            self.may_be_in_account.extend(devices);
        }
        cx.notify();
    }

    fn hear(&mut self, news: &SyncNews, cx: &mut Context<Self>) {
        let SyncNews::Answer(id, answer) = news else {
            return;
        };

        if self.asked.remove(id) && *answer != dbflux_app::sync::worker::Answer::Done {
            log::warn!("sync: a request of the settings ended with {answer:?}");
            Self::report_failure(cx);
        }
    }

    fn report_failure(cx: &mut Context<Self>) {
        report_error(
            UserFacingError::new(
                ErrorKind::Network,
                dbflux_i18n::t!("sync.state.server_error"),
            ),
            cx,
        );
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
        let former_devices = self
            .sync
            .as_ref()
            .map(|sync| sync.read(cx).former_devices())
            .unwrap_or_default();

        sync::section_view(&ViewInput {
            state,
            former_devices,
            may_be_in_account: &self.may_be_in_account,
            now: Local::now(),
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

        if !view.account {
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
    fn open_dialog(&mut self, dialog: SyncDialog, cx: &mut Context<Self>) {
        self.requested = Some(dialog);
        cx.notify();
    }

    fn send(&mut self, request: Request, cx: &mut Context<Self>) {
        let Some(sync) = &self.sync else {
            return;
        };

        match sync.update(cx, |sync, _| sync.send(request)) {
            Ok(id) => {
                self.asked.insert(id);
            }
            Err(error) => {
                log::warn!("sync: {error}");
                Self::report_failure(cx);
            }
        }
    }

    fn run(&mut self, action: SyncAction, cx: &mut Context<Self>) {
        match action {
            SyncAction::SyncNow | SyncAction::Retry | SyncAction::CheckAgain => {
                self.send(Request::SyncNow, cx);
            }
            SyncAction::ViewInAudit => self
                .app_state
                .update(cx, |state, cx| state.request_open_audit(None, cx)),
            SyncAction::AddThisDevice => self.open_dialog(SyncDialog::AddThisDevice, cx),
            SyncAction::Discard(kind) => self.send(Request::Discard(kind), cx),
            SyncAction::CloseApproval => self.send(Request::Discard(FlowKind::Approval), cx),
            SyncAction::Continue(kind) => self.open_dialog(SyncDialog::Continue(kind), cx),
        }
    }

    fn activate(&mut self, item: SyncItem, window: &mut Window, cx: &mut Context<Self>) {
        let help = match item {
            SyncItem::TitleHelp => &self.title_help,
            SyncItem::OfflineHelp => &self.offline_help,
            SyncItem::KindsHelp => &self.kinds_help,
            SyncItem::Open(dialog) => return self.open_dialog(dialog, cx),
            SyncItem::Act(action) => {
                let state = self.state(cx);
                let view = self.view(&state, cx);
                let usable = view
                    .banners
                    .iter()
                    .chain(&view.approval)
                    .any(|banner| banner.actions.contains(&(action, true)));
                if usable {
                    self.run(action, cx);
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
