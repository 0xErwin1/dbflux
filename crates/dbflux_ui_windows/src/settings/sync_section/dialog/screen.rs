//! What each step of a dialog holds. The words, the invite and what is typed
//! live only in the value of the step that shows them.

use std::time::Instant;

use dbflux_app::sync::worker::{PreviewView, Secret};
use dbflux_components::controls::{InputEvent, InputState};
use dbflux_storage::SyncCollection;
use dbflux_ui_base::sync::{DeviceId, DeviceSystem, Words};
use gpui::prelude::*;
use gpui::{App, Context, Entity, FocusHandle, Focusable as _, Subscription, Task, Window};
use gpui_component::input::TextareaState;
use zeroize::Zeroizing;

use super::FlowDialog;

/// The number of words of a phrase.
const WORD_COUNT: usize = 24;

pub(super) enum Screen {
    Create(CreateForm),
    Recover(RecoverForm),
    Change(ChangeForm),
    Words {
        words: Secret,
        copied: bool,
    },
    Ask(AskForm),
    /// Something unfinished goes on and there is nothing to type.
    Waiting,
    /// A change of the words that was sent and not answered.
    Unconfirmed,
    LoseKeys,
    Outcome(Words),
    /// The server and the name of a device that joins.
    Join {
        server: Entity<InputState>,
        name: Entity<InputState>,
    },
    /// What a device that joins shows while it waits.
    JoinCode {
        code: Secret,
        check: Secret,
        /// By the clock of the executor.
        deadline: Instant,
        copied: bool,
        /// Redraws the time left.
        _tick: Task<()>,
    },
    /// The code of a device that is to be added.
    Code(Entity<InputState>),
    /// Do the check codes match? `device` is the one that asks to be added,
    /// and `None` on the device that joins.
    Compare {
        check: Secret,
        device: Option<(String, DeviceSystem)>,
    },
    Added {
        check: Secret,
    },
    Revoke(RevokeForm),
    TurnOff {
        delete: bool,
        /// It failed once: the next time it goes without the server.
        anyway: bool,
    },
    Review(ReviewForm),
    KindOff {
        /// Also delete what the server holds of it.
        delete: bool,
    },
    /// A join or an approval that ended without adding the device, or that
    /// waits to be tried again.
    Ended {
        message: String,
        retry: Retry,
    },
}

/// A device that the one being revoked added.
pub(super) struct Added {
    pub(super) device: DeviceId,
    pub(super) label: String,
    pub(super) revoke: bool,
}

#[derive(Default)]
pub(super) struct RevokeForm {
    pub(super) wipe: bool,
    pub(super) added: Vec<Added>,
    /// The worker has said what the person is to decide on.
    pub(super) asked: bool,
    /// The decision was sent: it cannot be changed, only taken back.
    pub(super) decided: bool,
    pub(super) keys_lost: bool,
}

/// The first sync of the kinds that wait. It is drawn only if there is
/// something to decide or something failed.
#[derive(Default)]
pub(super) struct ReviewForm {
    pub(super) view: Option<Box<PreviewView>>,
    pub(super) shown: bool,
    /// The accept was sent once: it is not sent again by itself.
    pub(super) tried: bool,
    /// A kind the account has off, which is turned on before the preview.
    pub(super) turning_on: Option<SyncCollection>,
}

/// What the button of an ending does.
pub(super) enum Retry {
    None,
    /// A join that did not reach the server.
    Join,
    /// A join whose code is of no use any more.
    NewCode,
    /// An approval that did not reach the server.
    Approve(Secret),
    /// The flow is open and runs the same again.
    Step,
}

/// `server` and `name` are gone once a creation goes on: only the email and the
/// invite can be given again.
pub(super) struct CreateForm {
    pub(super) server: Option<Entity<InputState>>,
    pub(super) email: Entity<InputState>,
    pub(super) invite: Entity<InputState>,
    pub(super) name: Option<Entity<InputState>>,
    /// The server and the name of the flow cannot be changed any more.
    pub(super) fixed: bool,
}

pub(super) struct RecoverForm {
    /// Server, email and name; `None` for a recovery that goes on after a
    /// restart, which takes its words only.
    pub(super) account: Option<[Entity<InputState>; 3]>,
    pub(super) words: Entity<TextareaState>,
}

pub(super) struct ChangeForm {
    pub(super) words: Entity<TextareaState>,
    pub(super) seen: bool,
}

pub(super) struct AskForm {
    pub(super) positions: [usize; 3],
    pub(super) inputs: [Entity<InputState>; 3],
    pub(super) wrong: Vec<usize>,
}

/// The words as the worker takes them: one space between each.
pub(super) fn spaced(text: &str) -> Zeroizing<String> {
    let mut words = Zeroizing::new(String::with_capacity(text.len()));
    for word in text.split_whitespace() {
        if !words.is_empty() {
            words.push(' ');
        }
        words.push_str(word);
    }

    words
}

pub(super) fn secret_of(input: &Entity<InputState>, cx: &App) -> Secret {
    Secret::new(input.read(cx).value().trim().to_owned())
}

pub(super) fn text_of(input: &Entity<InputState>, cx: &App) -> String {
    input.read(cx).value().trim().to_owned()
}

fn filled(input: &Entity<InputState>, cx: &App) -> bool {
    !input.read(cx).value().trim().is_empty()
}

fn has_text(words: &Entity<TextareaState>, cx: &App) -> bool {
    words.read(cx).value().split_whitespace().next().is_some()
}

/// The number of words typed, if it is not the number of a phrase.
pub(super) fn wrong_count(words: &Entity<TextareaState>, cx: &App) -> Option<usize> {
    let count = words.read(cx).value().split_whitespace().count();

    (count != WORD_COUNT).then_some(count)
}

impl Screen {
    /// Empties every field, with its undo history. A field can outlive its
    /// step, as the window keeps the last one that had the keyboard.
    pub(super) fn wipe(&self, window: &mut Window, cx: &mut App) {
        let mut inputs: Vec<&Entity<InputState>> = Vec::new();
        let mut words = None;
        match self {
            Self::Create(form) => inputs.extend(
                [&form.email, &form.invite]
                    .into_iter()
                    .chain(&form.server)
                    .chain(&form.name),
            ),
            Self::Recover(form) => {
                inputs.extend(form.account.iter().flatten());
                words = Some(&form.words);
            }
            Self::Change(form) => words = Some(&form.words),
            Self::Ask(form) => inputs.extend(&form.inputs),
            Self::Join { server, name } => inputs.extend([server, name]),
            Self::Code(code) => inputs.push(code),
            _ => {}
        }

        for input in inputs {
            input.update(cx, |input, cx| input.set_value("", window, cx));
        }
        if let Some(words) = words {
            words.update(cx, |words, cx| words.set_value("", window, cx));
        }
    }

    /// A first form loses nothing when it is closed; what comes after may be
    /// shown only once.
    pub(super) fn is_first_form(&self) -> bool {
        match self {
            Self::Create(form) => !form.fixed,
            Self::Recover(form) => form.account.is_some(),
            Self::Change(_)
            | Self::Join { .. }
            | Self::Code(_)
            | Self::TurnOff { .. }
            | Self::Review(_)
            | Self::KindOff { .. } => true,
            Self::Revoke(form) => !form.decided,
            _ => false,
        }
    }

    /// Whether the main action has what it needs.
    pub(super) fn is_filled(&self, cx: &App) -> bool {
        match self {
            Self::Create(form) => [&form.email, &form.invite]
                .into_iter()
                .chain(&form.server)
                .chain(&form.name)
                .all(|input| filled(input, cx)),
            Self::Recover(form) => {
                has_text(&form.words, cx)
                    && form.account.iter().flatten().all(|input| filled(input, cx))
            }
            Self::Change(form) => has_text(&form.words, cx),
            Self::Ask(form) => form.inputs.iter().all(|input| filled(input, cx)),
            Self::Join { server, name } => filled(server, cx) && filled(name, cx),
            Self::Code(code) => filled(code, cx),
            _ => true,
        }
    }

    /// Where the keyboard goes when this step appears.
    pub(super) fn first_field(&self, cx: &App) -> Option<FocusHandle> {
        match self {
            Self::Create(form) => Some(match &form.server {
                Some(server) if !form.fixed => server.read(cx).focus_handle(cx),
                _ => form.email.read(cx).focus_handle(cx),
            }),
            Self::Recover(form) => Some(match &form.account {
                Some([server, ..]) => server.read(cx).focus_handle(cx),
                None => form.words.read(cx).focus_handle(cx),
            }),
            Self::Change(form) => Some(form.words.read(cx).focus_handle(cx)),
            Self::Ask(form) => Some(form.inputs[0].read(cx).focus_handle(cx)),
            Self::Join { server, .. } => Some(server.read(cx).focus_handle(cx)),
            Self::Code(code) => Some(code.read(cx).focus_handle(cx)),
            _ => None,
        }
    }

    /// The single-line fields that exist now.
    #[cfg(test)]
    pub(super) fn inputs(&self) -> Vec<gpui::WeakEntity<InputState>> {
        let inputs: Vec<&Entity<InputState>> = match self {
            Self::Create(form) => [&form.email, &form.invite]
                .into_iter()
                .chain(&form.server)
                .chain(&form.name)
                .collect(),
            Self::Recover(form) => form.account.iter().flatten().collect(),
            Self::Ask(form) => form.inputs.iter().collect(),
            Self::Join { server, name } => vec![server, name],
            Self::Code(code) => vec![code],
            _ => Vec::new(),
        };

        inputs.into_iter().map(Entity::downgrade).collect()
    }
}

/// A single-line field that redraws the dialog as it is typed in.
pub(super) fn input(
    placeholder: impl Into<gpui::SharedString>,
    value: &str,
    subscriptions: &mut Vec<Subscription>,
    window: &mut Window,
    cx: &mut Context<FlowDialog>,
) -> Entity<InputState> {
    let placeholder = placeholder.into();
    let value = value.to_owned();
    let input = cx.new(|cx| {
        InputState::new(window, cx)
            .placeholder(placeholder)
            .default_value(value)
    });
    subscriptions.push(cx.subscribe(&input, |this, input, event: &InputEvent, cx| {
        if matches!(event, InputEvent::Change) {
            this.edited(&input, cx);
        }
    }));

    input
}

/// The multi-line field of the 24 words.
pub(super) fn words_area(
    subscriptions: &mut Vec<Subscription>,
    window: &mut Window,
    cx: &mut Context<FlowDialog>,
) -> Entity<TextareaState> {
    let area = cx.new(|cx| TextareaState::new(window, cx));
    subscriptions.push(cx.observe(&area, |_, _, cx| cx.notify()));
    subscriptions.push(cx.subscribe(&area, |this, _, event: &InputEvent, cx| {
        if matches!(event, InputEvent::Change) {
            this.words_edited(cx);
        }
    }));

    area
}
