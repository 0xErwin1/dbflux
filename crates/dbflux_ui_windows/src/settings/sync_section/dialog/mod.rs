//! The dialogs of creating an account, recovering it and changing its words.
//!
//! One entity holds one flow of the worker. It follows the steps of the flow
//! whose request it sent and the answer of the request under way, and nothing
//! else.

use std::hash::{BuildHasher as _, RandomState};

use dbflux_app::sync::worker::{
    Answer, FlowKind, FlowStep, Reason, Refused, Request, RequestId, Secret, Status, Step,
    StoppedReason,
};
use dbflux_components::composites::PopoverState;
use dbflux_components::controls::InputState;
use dbflux_components::modals::ModalFocus;
use dbflux_storage::SyncCollection;
use dbflux_ui_base::sync::{self, DeviceId, IfItFails, KeyringError, SyncHandle, SyncNews, Words};
use gpui::prelude::*;
use gpui::{App, ClipboardItem, Context, Entity, EventEmitter, FocusHandle, Subscription, Window};
use zeroize::Zeroizing;

use super::{report_failure, report_line};
use screen::{
    AskForm, ChangeForm, CreateForm, RecoverForm, ReviewForm, RevokeForm, Screen, secret_of,
    spaced, text_of,
};

mod devices;
mod first;
mod remove;
mod render;
mod screen;
#[cfg(test)]
mod tests;

/// How long the copy button shows that it copied.
const COPIED_FOR: std::time::Duration = std::time::Duration::from_millis(1500);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DialogKind {
    Create,
    Recover,
    Change,
    Join,
    Approve,
    /// `None` for a revocation that was not finished.
    Revoke(Option<DeviceId>),
    TurnOff,
    /// The kind the person turned on, `None` right after this device became a
    /// member.
    FirstSync(Option<SyncCollection>),
    KindOff(SyncCollection),
}

impl DialogKind {
    /// What the worker calls a flow of this kind that was not finished.
    fn flow(self) -> Option<FlowKind> {
        let kind = match self {
            Self::Create => FlowKind::Creating,
            Self::Recover => FlowKind::Recovering,
            Self::Change => FlowKind::ChangingWords,
            Self::Join => FlowKind::Joining,
            Self::Approve => FlowKind::Approval,
            Self::Revoke(_) => FlowKind::Revocation,
            Self::TurnOff | Self::FirstSync(_) | Self::KindOff(_) => return None,
        };

        Some(kind)
    }
}

pub(super) enum DialogEvent {
    Closed,
    /// This device became part of the account.
    Member,
    /// Turning sync on found no keyring, or a locked one.
    NoKeyring(KeyringError),
    /// The person asked to turn sync off here.
    TurnOff,
}

pub(in crate::settings) struct FlowDialog {
    sync: Entity<SyncHandle>,
    kind: DialogKind,
    /// The kinds the person ticked for a first sync, `None` if every kind that
    /// waits was asked for. No other kind is accepted without its review.
    pub(super) ticked: Option<Vec<SyncCollection>>,
    screen: Screen,
    /// Names the flow: the request that opened it.
    flow: Option<RequestId>,
    /// The worker has told a step of it and has not closed it.
    alive: bool,
    closed_by_worker: bool,
    /// What is left of the words or the code that was copied, to know it on
    /// the clipboard without holding it.
    copied_secret: Option<u64>,
    hasher: RandomState,
    /// The dialog is over, and draws nothing any more.
    pub(super) closed: bool,
    /// The request that drops a recovery that is started over.
    dropping: Option<RequestId>,
    /// The words were edited since they were sent.
    words_changed: bool,
    /// The request under way.
    pending: Option<RequestId>,
    /// Something was made and is not finished.
    working: bool,
    /// Why the last request failed.
    reason: Option<Reason>,
    /// Why the flow ended, if no request says it.
    ended: Option<Reason>,
    /// The dialog goes on with something unfinished.
    continuing: bool,
    /// Kept to draw them again: neither is secret.
    server: String,
    name: String,
    /// "They are different" was answered.
    differed: bool,
    /// The name of the device that is revoked, if it is known.
    target: Option<String>,
    /// The decision is being taken back.
    cancelling: bool,
    /// The name of the device that asked to be added.
    compared: Option<String>,
    focus: ModalFocus,
    cancel_focus: FocusHandle,
    focus_next: bool,
    title_help: Entity<PopoverState>,
    invite_help: Entity<PopoverState>,
    seen_help: Entity<PopoverState>,
    check_help: Entity<PopoverState>,
    wipe_help: Entity<PopoverState>,
    keys_help: Entity<PopoverState>,
    delete_help: Entity<PopoverState>,
    differ_help: Entity<PopoverState>,
    fields: Vec<Subscription>,
    _subscriptions: Vec<Subscription>,
}

impl EventEmitter<DialogEvent> for FlowDialog {}

impl FlowDialog {
    /// Opens the dialog of `kind`, on its form or, `continuing`, on whatever
    /// the worker says of what was left unfinished.
    pub(super) fn new(
        sync: Entity<SyncHandle>,
        kind: DialogKind,
        continuing: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let subscriptions = vec![
            cx.subscribe_in(&sync, window, |this, _, news: &SyncNews, window, cx| {
                this.hear(news, window, cx);
            }),
            cx.observe_in(&sync, window, |this, sync, window, cx| {
                let crashed = matches!(
                    sync.read(cx).state().status,
                    Status::Stopped(StoppedReason::Crashed)
                );
                if crashed {
                    this.close(window, cx);
                }
            }),
            cx.on_release(|this, cx| {
                this.forget_copied(cx);
                this.leave_pending(cx);
                this.abandon(cx);
            }),
            cx.on_app_quit(|this, cx| {
                this.forget_copied(cx);
                async {}
            }),
        ];

        let mut dialog = Self {
            sync,
            kind,
            ticked: match kind {
                DialogKind::FirstSync(kind) => kind.map(|kind| vec![kind]),
                _ => None,
            },
            screen: Screen::Waiting,
            flow: None,
            alive: false,
            closed_by_worker: false,
            pending: None,
            closed: false,
            dropping: None,
            words_changed: false,
            copied_secret: None,
            hasher: RandomState::new(),
            working: false,
            reason: None,
            ended: None,
            continuing,
            server: String::new(),
            name: sync::default_device_name(),
            differed: false,
            compared: None,
            target: None,
            cancelling: false,
            focus: ModalFocus::new(cx),
            cancel_focus: cx.focus_handle(),
            focus_next: true,
            title_help: cx.new(PopoverState::help),
            invite_help: cx.new(PopoverState::help),
            seen_help: cx.new(PopoverState::help),
            check_help: cx.new(PopoverState::help),
            wipe_help: cx.new(PopoverState::help),
            keys_help: cx.new(PopoverState::help),
            delete_help: cx.new(PopoverState::help),
            differ_help: cx.new(PopoverState::help),
            fields: Vec::new(),
            _subscriptions: subscriptions,
        };

        if dialog.removes() {
            dialog.open_removal(window, cx);
        } else if matches!(kind, DialogKind::FirstSync(_)) {
            dialog.open_review(window, cx);
        } else if let Some(flow) = kind.flow().filter(|_| continuing) {
            dialog.open_flow(Request::Continue(flow), window, cx);
        } else {
            dialog.show_form(window, cx);
        }

        dialog
    }

    /// The text fields that exist now.
    #[cfg(test)]
    fn held(&self) -> Vec<gpui::WeakEntity<InputState>> {
        self.screen.inputs()
    }

    /// Whether the dialog takes something away, which Enter never confirms.
    fn removes(&self) -> bool {
        matches!(
            self.kind,
            DialogKind::Revoke(_) | DialogKind::TurnOff | DialogKind::KindOff(_)
        )
    }

    fn set_screen(&mut self, screen: Screen, window: &mut Window, cx: &mut Context<Self>) {
        self.screen.wipe(window, cx);
        self.screen = screen;
        self.focus_next = true;
    }

    /// The empty form of this kind of dialog.
    fn show_form(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let mut fields = Vec::new();
        let screen = match self.kind {
            DialogKind::Join => self.join_form(&mut fields, window, cx),
            DialogKind::Approve => self.code_form(&mut fields, window, cx),
            DialogKind::Revoke(_) => Screen::Revoke(RevokeForm::default()),
            DialogKind::FirstSync(_) => Screen::Review(ReviewForm::default()),
            DialogKind::KindOff(_) => Screen::KindOff { delete: false },
            DialogKind::TurnOff => Screen::TurnOff {
                delete: false,
                anyway: false,
            },
            DialogKind::Create => Screen::Create(self.create_form(true, &mut fields, window, cx)),
            DialogKind::Recover => {
                let account = [
                    screen::input(
                        "https://sync.example.com",
                        &self.server,
                        &mut fields,
                        window,
                        cx,
                    ),
                    screen::input("", "", &mut fields, window, cx),
                    screen::input("", &self.name, &mut fields, window, cx),
                ];
                Screen::Recover(RecoverForm {
                    account: Some(account),
                    words: screen::words_area(&mut fields, window, cx),
                })
            }
            DialogKind::Change => Screen::Change(ChangeForm {
                words: screen::words_area(&mut fields, window, cx),
                seen: false,
            }),
        };

        self.fields = fields;
        self.set_screen(screen, window, cx);
    }

    /// `whole` has the server and the name, which a creation that goes on keeps
    /// to itself.
    fn create_form(
        &mut self,
        whole: bool,
        fields: &mut Vec<Subscription>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> CreateForm {
        let known = whole || !self.server.is_empty();
        let server = known
            .then(|| screen::input("https://sync.example.com", &self.server, fields, window, cx));
        let email = screen::input("", "", fields, window, cx);
        let invite = screen::input("", "", fields, window, cx);
        let name = known.then(|| screen::input("", &self.name, fields, window, cx));

        CreateForm {
            server,
            email,
            invite,
            name,
            fixed: !whole,
        }
    }

    /// What was typed in a field changed: what was refused of it is not said
    /// any more.
    fn edited(&mut self, input: &Entity<InputState>, cx: &mut Context<Self>) {
        if self
            .reason
            .as_ref()
            .is_some_and(|reason| self.is_about(reason, input))
        {
            self.reason = None;
        }
        if let Screen::Ask(form) = &mut self.screen
            && let Some((position, _)) = form
                .positions
                .iter()
                .zip(&form.inputs)
                .find(|(_, field)| *field == input)
        {
            form.wrong.retain(|wrong| wrong != position);
        }
        cx.notify();
    }

    /// Whether `reason` is said of what `input` holds.
    fn is_about(&self, reason: &Reason, input: &Entity<InputState>) -> bool {
        let (server, name) = match &self.screen {
            Screen::Create(form) => (form.server.as_ref(), form.name.as_ref()),
            Screen::Recover(RecoverForm {
                account: Some([server, _, name]),
                ..
            }) => (Some(server), Some(name)),
            Screen::Join { server, name } => (Some(server), Some(name)),
            _ => (None, None),
        };

        match (reason, &self.screen) {
            (Reason::ServerAddress | Reason::Offline, _) => server == Some(input),
            (Reason::DeviceName, _) => name == Some(input),
            // A refused invite holds the button until it is another one.
            (Reason::InviteInvalid, Screen::Create(form)) => form.invite == *input,
            (
                Reason::BadCode | Reason::NoRequest | Reason::NotThisCode | Reason::Expired { .. },
                Screen::Code(code),
            ) => code == input,
            _ => false,
        }
    }

    /// What was refused of the words is not said any more once they are edited.
    fn words_edited(&mut self, cx: &mut Context<Self>) {
        let of_the_words = match self.reason {
            Some(Reason::WordCount(_) | Reason::UnknownWords(_) | Reason::WordsRefused) => true,
            // A recovery says this one in a banner, with its way to start over.
            Some(Reason::OtherWords) => matches!(self.screen, Screen::Change(_)),
            _ => false,
        };
        if of_the_words {
            self.reason = None;
        }
        self.words_changed = true;
        cx.notify();
    }

    /// Says how many words there are if a phrase has another number, and
    /// whether it did.
    fn refuses_the_count(&mut self, cx: &mut Context<Self>) -> bool {
        let words = match &self.screen {
            Screen::Recover(form) => &form.words,
            Screen::Change(form) => &form.words,
            _ => return false,
        };
        let Some(count) = screen::wrong_count(words, cx) else {
            return false;
        };
        self.reason = Some(Reason::WordCount(count));
        cx.notify();

        true
    }

    fn send(
        &mut self,
        request: Request,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<RequestId> {
        match self.sync.update(cx, |sync, _| sync.send(request)) {
            Ok(id) => Some(id),
            Err(error) => {
                log::warn!("sync: {error}");
                report_failure(cx);
                self.close(window, cx);
                None
            }
        }
    }

    fn open_flow(&mut self, request: Request, window: &mut Window, cx: &mut Context<Self>) {
        // The worker takes one flow: the one that is open ends first.
        self.abandon(cx);
        self.reason = None;
        self.ended = None;
        self.differed = false;
        self.working = false;
        self.alive = false;
        self.closed_by_worker = false;
        self.flow = self.send(request, window, cx);
        self.pending = self.flow;
        cx.notify();
    }

    fn step(&mut self, step: Step, window: &mut Window, cx: &mut Context<Self>) {
        let Some(flow) = self.flow else {
            return;
        };
        self.reason = None;
        self.pending = self.send(Request::Step(flow, step), window, cx);
        cx.notify();
    }

    fn is_busy(&self) -> bool {
        self.pending.is_some()
    }

    fn can_act(&self, cx: &gpui::App) -> bool {
        // A revocation is decided on what the worker asks.
        let unasked =
            matches!(&self.screen, Screen::Revoke(form) if !form.asked) && self.reason.is_none();

        !self.is_busy()
            && !unasked
            && self.reason != Some(Reason::InviteInvalid)
            && self.screen.is_filled(cx)
    }

    /// The main button, and Enter.
    fn act(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if !self.can_act(cx) || self.refuses_the_count(cx) {
            return;
        }

        match &self.screen {
            Screen::Create(form) => {
                let email = secret_of(&form.email, cx);
                let invite = secret_of(&form.invite, cx);
                if self.alive {
                    self.step(Step::Details { email, invite }, window, cx);
                } else if let (Some(server), Some(name)) = (&form.server, &form.name) {
                    let (server, name) = (text_of(server, cx), text_of(name, cx));
                    self.server.clone_from(&server);
                    self.name.clone_from(&name);
                    self.open_flow(
                        Request::Create {
                            server,
                            email,
                            invite,
                            name,
                        },
                        window,
                        cx,
                    );
                }
            }
            Screen::Recover(form) => {
                let words = Secret::from(spaced(&form.words.read(cx).value()));
                let changed = std::mem::take(&mut self.words_changed);
                if self.alive {
                    let again = self.working && self.is_connection_failure() && !changed;
                    let step = if again {
                        Step::TryAgain
                    } else {
                        Step::Words(words)
                    };
                    self.step(step, window, cx);
                } else if let Some([server, email, name]) = &form.account {
                    let request = Request::Recover {
                        server: text_of(server, cx),
                        email: secret_of(email, cx),
                        words,
                        name: text_of(name, cx),
                    };
                    self.open_flow(request, window, cx);
                } else {
                    self.open_flow(Request::Continue(FlowKind::Recovering), window, cx);
                }
            }
            Screen::Change(form) => {
                let request = Request::ChangeWords {
                    words: Secret::from(spaced(&form.words.read(cx).value())),
                    seen_by_others: form.seen,
                };
                self.open_flow(request, window, cx);
            }
            Screen::Words { .. } => self.step(Step::WordsWritten, window, cx),
            Screen::Ask(_) if self.working => self.step(Step::TryAgain, window, cx),
            Screen::Ask(form) => {
                let words = form.inputs.each_ref().map(|input| secret_of(input, cx));
                self.step(Step::AskedWords(words), window, cx);
            }
            Screen::Waiting if self.alive => self.step(Step::TryAgain, window, cx),
            Screen::Waiting => {
                if let Some(flow) = self.kind.flow() {
                    self.open_flow(Request::Continue(flow), window, cx);
                }
            }
            Screen::Revoke(_) | Screen::TurnOff { .. } | Screen::KindOff { .. } => {
                self.act_on_removal(window, cx)
            }
            Screen::Review(_) => self.act_on_review(window, cx),
            Screen::Unconfirmed => self.step(Step::TryAgain, window, cx),
            Screen::LoseKeys => self.step(Step::GiveUpKeys, window, cx),
            Screen::Outcome(Words::Neither) => {
                cx.emit(DialogEvent::TurnOff);
                self.close(window, cx);
            }
            Screen::Outcome(_) => self.close(window, cx),
            Screen::Join { .. } | Screen::Code(_) | Screen::Added { .. } | Screen::Ended { .. } => {
                self.act_on_devices(window, cx)
            }
            // Nothing but its own buttons answer those.
            Screen::JoinCode { .. } | Screen::Compare { .. } => {}
        }
    }

    /// Cancels the recovery that was cut, drops it, and shows an empty form.
    fn start_over(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.abandon(cx);
        self.continuing = false;
        self.alive = false;
        self.closed_by_worker = false;
        self.working = false;
        self.reason = None;
        self.show_form(window, cx);
        self.dropping = self.send(Request::Discard(FlowKind::Recovering), window, cx);
        self.pending = self.dropping;
        cx.notify();
    }

    /// Ends the flow, if it is not over.
    pub(super) fn abandon(&mut self, cx: &mut gpui::App) {
        let Some(flow) = self.flow.take() else {
            return;
        };
        self.pending = None;
        if self.closed_by_worker {
            return;
        }

        let sent = self
            .sync
            .update(cx, |sync, _| sync.send(Request::Cancel(flow)));
        if let Err(error) = sent {
            log::debug!("sync: a flow was not cancelled: {error}");
        }
    }

    /// What sync is turned off by goes on once the dialog is gone, and its
    /// failure is still to tell.
    fn leave_pending(&mut self, cx: &mut App) {
        if !matches!(self.kind, DialogKind::TurnOff | DialogKind::KindOff(_)) {
            return;
        }
        let Some(request) = self.pending.take() else {
            return;
        };
        let told = IfItFails {
            line: self.general(&Reason::TryAgain),
            no_account_is_fine: true,
            discards: None,
        };
        self.sync
            .update(cx, |sync, _| sync.tell_if_it_fails(request, told));
    }

    /// Cancel, Escape, the cross, and every end of the dialog. What was typed
    /// or shown goes with its step.
    fn close(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.leave_pending(cx);
        self.forget_copied(cx);
        self.abandon(cx);
        self.screen.wipe(window, cx);
        self.fields.clear();
        self.screen = Screen::Waiting;
        self.closed = true;
        self.focus.restore(cx);
        cx.emit(DialogEvent::Closed);
        cx.notify();
    }

    /// Copies the words or the code that is shown.
    fn copy(&mut self, cx: &mut Context<Self>) {
        let (Screen::Words {
            words: text,
            copied,
        }
        | Screen::JoinCode {
            code: text, copied, ..
        }) = &mut self.screen
        else {
            return;
        };
        // gpui cannot mark what it puts on the clipboard as sensitive.
        cx.write_to_clipboard(ClipboardItem::new_string(text.expose().to_owned()));
        *copied = true;
        if let Screen::Words { words: text, .. } | Screen::JoinCode { code: text, .. } =
            &self.screen
        {
            self.copied_secret = Some(self.hasher.hash_one(text.expose()));
        }

        let timer = cx.background_executor().timer(COPIED_FOR);
        cx.spawn(async move |this, cx| {
            timer.await;
            let shown = this.update(cx, |this, cx| {
                if let Screen::Words { copied, .. } | Screen::JoinCode { copied, .. } =
                    &mut this.screen
                {
                    *copied = false;
                    cx.notify();
                }
            });
            if shown.is_err() {
                log::debug!("sync: the dialog closed before its copy mark ended");
            }
        })
        .detach();
        cx.notify();
    }

    /// Empties the clipboard if it still holds what was copied from here.
    fn forget_copied(&mut self, cx: &mut App) {
        let Some(copied) = self.copied_secret.take() else {
            return;
        };
        let held = cx.read_from_clipboard().and_then(|item| item.text());
        let held = held.map(Zeroizing::new);
        if held.is_some_and(|text| self.hasher.hash_one(text.as_str()) == copied) {
            cx.write_to_clipboard(ClipboardItem::new_string(String::new()));
        }
    }

    fn hear(&mut self, news: &SyncNews, window: &mut Window, cx: &mut Context<Self>) {
        match news {
            SyncNews::Flow(flow, step) if Some(*flow) == self.flow => {
                self.follow(step, window, cx);
            }
            SyncNews::Answer(request, answer) if Some(*request) == self.pending => {
                self.pending = None;
                // What Cancel already dropped is not there to discard.
                let gone =
                    self.dropping == Some(*request) && *answer == Answer::Refused(Refused::NotNow);
                if !gone {
                    self.answered(answer, window, cx);
                }
            }
            _ => return,
        }
        cx.notify();
    }

    fn follow(&mut self, step: &FlowStep, window: &mut Window, cx: &mut Context<Self>) {
        self.alive = true;

        match step {
            FlowStep::Words(words) => {
                self.working = false;
                self.fields.clear();
                let words = words.clone();
                let screen = Screen::Words {
                    words,
                    copied: false,
                };
                self.set_screen(screen, window, cx);
            }
            FlowStep::AskWords(positions) => {
                self.working = false;
                let mut fields = Vec::new();
                let inputs = positions.map(|position| {
                    let placeholder = dbflux_i18n::t!("sync.dialog.type_word", n = position);
                    screen::input(placeholder, "", &mut fields, window, cx)
                });
                self.fields = fields;
                let form = AskForm {
                    positions: *positions,
                    inputs,
                    wrong: Vec::new(),
                };
                self.set_screen(Screen::Ask(form), window, cx);
            }
            FlowStep::Working => {
                self.working = true;
                let sent_change =
                    self.kind == DialogKind::Change && !matches!(self.screen, Screen::Change(_));
                if sent_change {
                    self.fields.clear();
                    self.set_screen(Screen::Unconfirmed, window, cx);
                }
            }
            FlowStep::NeedsWords => {
                let mut fields = Vec::new();
                let words = screen::words_area(&mut fields, window, cx);
                self.fields = fields;
                let form = RecoverForm {
                    account: None,
                    words,
                };
                self.set_screen(Screen::Recover(form), window, cx);
            }
            FlowStep::Revoking { added, .. } => self.ask_about(added, cx),
            FlowStep::LoseKeys(_) if matches!(self.screen, Screen::Revoke(_)) => {
                if let Screen::Revoke(form) = &mut self.screen {
                    form.keys_lost = true;
                }
            }
            FlowStep::LoseKeys(_) => {
                self.working = false;
                self.fields.clear();
                self.set_screen(Screen::LoseKeys, window, cx);
            }
            FlowStep::WordsOutcome(words) => {
                self.fields.clear();
                self.set_screen(Screen::Outcome(*words), window, cx);
            }
            FlowStep::Ended(reason) => self.ended = Some(reason.clone()),
            FlowStep::Closed => self.follow_close(window, cx),
            FlowStep::JoinCode { code, check, until } => {
                self.show_join_code(code.clone(), check.clone(), *until, window, cx);
            }
            FlowStep::JoinCompare { check } => {
                let screen = Screen::Compare {
                    check: check.clone(),
                    device: None,
                };
                self.set_screen(screen, window, cx);
            }
            FlowStep::Compare {
                name,
                system,
                check,
            } => {
                self.compared = Some(name.clone());
                let screen = Screen::Compare {
                    check: check.clone(),
                    device: Some((name.clone(), *system)),
                };
                self.set_screen(screen, window, cx);
            }
            FlowStep::Added { check, .. } => {
                let screen = Screen::Added {
                    check: check.clone(),
                };
                self.set_screen(screen, window, cx);
            }
            FlowStep::Preview(view) => self.show_preview(view, window, cx),
        }
    }

    fn follow_close(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.alive = false;
        self.closed_by_worker = true;
        // With a request under way, its answer says how it ended.
        if self.pending.is_some() {
            return;
        }
        if self.adds_a_device()
            && let Some(reason) = self.ended.take()
        {
            self.ended_screen(&reason, window, cx);
            return;
        }
        if self.ended.is_some() {
            report_failure(cx);
        }
        if !matches!(self.screen, Screen::Outcome(_)) {
            self.close(window, cx);
        }
    }

    fn answered(&mut self, answer: &Answer, window: &mut Window, cx: &mut Context<Self>) {
        if self.removes() {
            self.answered_removal(answer, window, cx);
            return;
        }
        if matches!(self.kind, DialogKind::FirstSync(_)) {
            self.answered_review(answer, window, cx);
            return;
        }

        let reason = match answer {
            Answer::Done if self.closed_by_worker && self.differed => {
                self.show_differ(window, cx);
                return;
            }
            Answer::Done => {
                let stays = matches!(self.screen, Screen::Outcome(words) if words != Words::New);
                if self.closed_by_worker && !stays {
                    if matches!(
                        self.kind,
                        DialogKind::Create | DialogKind::Recover | DialogKind::Join
                    ) {
                        cx.emit(DialogEvent::Member);
                    }
                    self.close(window, cx);
                }
                return;
            }
            Answer::Refused(refused) => {
                log::warn!("sync: a request of a dialog was refused: {refused:?}");
                Reason::TryAgain
            }
            Answer::Failed(reason) => reason.clone(),
        };

        // The section says it, and nothing was started.
        let no_keyring = match reason {
            Reason::Stopped(StoppedReason::Keyring(
                error @ (KeyringError::Unavailable | KeyringError::Locked),
            )) => Some(error),
            _ => None,
        };
        let turns_on = matches!(
            self.kind,
            DialogKind::Create | DialogKind::Recover | DialogKind::Join
        );
        if let Some(error) = no_keyring
            && turns_on
            && self.screen.is_first_form()
        {
            cx.emit(DialogEvent::NoKeyring(error));
            self.close(window, cx);
            return;
        }

        if self.adds_a_device() {
            self.failed_to_add(reason, window, cx);
            return;
        }

        // The flow is over, so the form it started from is what is left.
        if std::mem::take(&mut self.closed_by_worker) {
            self.flow = None;
            self.working = false;
            let on_a_form = match &self.screen {
                Screen::Create(form) => !form.fixed,
                Screen::Recover(form) => form.account.is_some(),
                Screen::Change(_) => true,
                _ => false,
            };
            if !on_a_form && reason != Reason::WordsChanged {
                self.show_form(window, cx);
            }
        }

        self.failed(reason, window, cx);
    }

    fn failed(&mut self, reason: Reason, window: &mut Window, cx: &mut Context<Self>) {
        let details = matches!(reason, Reason::InviteInvalid | Reason::NeedsDetails);
        if details && self.kind == DialogKind::Create && !matches!(self.screen, Screen::Create(_)) {
            let mut fields = Vec::new();
            let form = self.create_form(false, &mut fields, window, cx);
            self.fields = fields;
            self.set_screen(Screen::Create(form), window, cx);
        }

        match (&reason, &mut self.screen) {
            (Reason::WrongWords(wrong), Screen::Ask(form)) => form.wrong.clone_from(wrong),
            (Reason::WordsChanged, _) if self.kind == DialogKind::Change => {
                self.fields.clear();
                self.set_screen(Screen::Outcome(Words::Neither), window, cx);
            }
            _ => {}
        }
        self.reason = Some(reason);
    }

    /// Whether the last failure is one that running the same again can pass.
    fn is_connection_failure(&self) -> bool {
        matches!(
            self.reason,
            Some(Reason::Offline | Reason::Server(_) | Reason::TryAgain)
        )
    }
}
