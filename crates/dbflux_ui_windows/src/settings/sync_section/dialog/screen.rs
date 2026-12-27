//! What each step of a dialog holds. The words, the invite and what is typed
//! live only in the value of the step that shows them.

use dbflux_app::sync::worker::Secret;
use dbflux_components::controls::{InputEvent, InputState};
use dbflux_ui_base::sync::Words;
use gpui::prelude::*;
use gpui::{App, Context, Entity, FocusHandle, Focusable as _, Subscription, Window};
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

fn has_the_words(words: &Entity<TextareaState>, cx: &App) -> bool {
    words.read(cx).value().split_whitespace().count() == WORD_COUNT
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
            _ => {}
        }

        for input in inputs {
            input.update(cx, |input, cx| input.set_value("", window, cx));
        }
        if let Some(words) = words {
            words.update(cx, |words, cx| words.set_value("", window, cx));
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
                has_the_words(&form.words, cx)
                    && form.account.iter().flatten().all(|input| filled(input, cx))
            }
            Self::Change(form) => has_the_words(&form.words, cx),
            Self::Ask(form) => form.inputs.iter().all(|input| filled(input, cx)),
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

    area
}
