//! The dialog a linked machine's confirmation is asked in.
//!
//! The machine answers a request it will not run yet with a challenge, and
//! the driver call waits (on a background thread) for the operator to type
//! the phrase. This is the dangerous-statement dialog of the environment
//! safety design, unchanged, with one line added under the field that says
//! where the phrase is checked. It serves every write, not only statements:
//! a row edit, a document edit, a key write and a root-section action are
//! asked here the same way, one at a time.

use std::collections::VecDeque;

use dbflux_app::machine_links::{PendingConfirmation, RemoteConfirmations};
use dbflux_components::controls::{Button, Input, InputState};
use dbflux_components::fonts;
use dbflux_components::icons::AppIcon;
use dbflux_components::modals::modal::{Modal, ModalVariant};
use dbflux_components::modals::{ModalFocus, modal_code, modal_field, modal_lead};
use dbflux_components::primitives::EnvTag;
use dbflux_components::tokens::{Fields, ModalMetrics};
use dbflux_core::keymap_types::{Command, ContextId};
use dbflux_core::{EnvironmentRef, EnvironmentRule};
use futures::StreamExt as _;
use gpui::prelude::*;
use gpui::{Context, Entity, Focusable as _, Subscription, Task, Window, div};
use gpui_component::ActiveTheme;
use gpui_component::input::InputEvent;
use std::sync::Arc;

use dbflux_ui_base::app_state_entity::AppStateEntity;
use dbflux_ui_base::environment_gate::{environment_name, rule_label, typed_text_matches};

/// The question on screen, with the field the phrase is typed in.
struct Shown {
    pending: PendingConfirmation,
    input: Entity<InputState>,
    _subscription: Subscription,
}

pub struct RemoteConfirmationModal {
    app_state: Entity<AppStateEntity>,
    waiting: VecDeque<PendingConfirmation>,
    shown: Option<Shown>,
    focus: ModalFocus,
    _listener: Option<Task<()>>,
}

impl RemoteConfirmationModal {
    pub fn new(app_state: Entity<AppStateEntity>, cx: &mut Context<Self>) -> Self {
        Self {
            app_state,
            waiting: VecDeque::new(),
            shown: None,
            focus: ModalFocus::new(cx),
            _listener: None,
        }
    }

    /// Starts showing the questions the machines ask. Taking them makes the
    /// desktop able to ask: until then a machine's challenge is declined.
    pub fn listen(
        &mut self,
        confirmations: &Arc<RemoteConfirmations>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(mut questions) = confirmations.take_questions() else {
            return;
        };

        self._listener = Some(cx.spawn_in(window, async move |this, cx| {
            while let Some(question) = questions.next().await {
                let kept = this.update_in(cx, |this, window, cx| {
                    this.ask(question, window, cx);
                });
                if kept.is_err() {
                    return;
                }
            }
        }));
    }

    pub fn is_visible(&self) -> bool {
        self.shown.is_some()
    }

    /// Queues a question; one is on screen at a time.
    pub fn ask(
        &mut self,
        pending: PendingConfirmation,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.waiting.push_back(pending);
        self.show_next(window, cx);
    }

    fn show_next(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.shown.is_some() {
            return;
        }
        let Some(pending) = self.waiting.pop_front() else {
            return;
        };

        let input = cx.new(|cx| {
            InputState::new(window, cx).placeholder(dbflux_i18n::t!(
                "document.code.dangerous_query.typed_placeholder"
            ))
        });
        let subscription = cx.subscribe(&input, |_, _, event: &InputEvent, cx| {
            if matches!(event, InputEvent::Change) {
                cx.notify();
            }
        });
        let field_focus = input.read(cx).focus_handle(cx);
        self.shown = Some(Shown {
            pending,
            input,
            _subscription: subscription,
        });
        self.focus.focus(Some(&field_focus), window, cx);
        cx.notify();
    }

    /// Types into the field the way the operator would, for tests that drive
    /// the dialog through the workspace.
    #[cfg(test)]
    pub(crate) fn type_for_test(
        &mut self,
        text: &str,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if let Some(shown) = &self.shown {
            shown
                .input
                .update(cx, |input, cx| input.set_value(text, window, cx));
        }
    }

    fn typed(&self, cx: &gpui::App) -> String {
        self.shown
            .as_ref()
            .map(|shown| shown.input.read(cx).value().to_string())
            .unwrap_or_default()
    }

    fn matches(&self, cx: &gpui::App) -> bool {
        self.shown
            .as_ref()
            .is_some_and(|shown| typed_text_matches(&shown.pending.request.phrase, &self.typed(cx)))
    }

    /// Answers with what was typed, when it is the phrase.
    pub fn confirm(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if !self.matches(cx) {
            return;
        }
        let typed = self.typed(cx);
        self.finish(Some(typed), window, cx);
    }

    /// Declines: nothing is sent to the machine.
    pub fn cancel(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.finish(None, window, cx);
    }

    fn finish(&mut self, typed: Option<String>, window: &mut Window, cx: &mut Context<Self>) {
        if let Some(shown) = self.shown.take() {
            shown.pending.answer(typed);
        }
        self.focus.restore(cx);
        self.show_next(window, cx);
        cx.notify();
    }
}

impl Render for RemoteConfirmationModal {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let Some(shown) = self.shown.as_ref() else {
            return div().into_any_element();
        };
        let request = &shown.pending.request;
        let matched = self.matches(cx);
        let mismatch = !matched && !self.typed(cx).is_empty();

        let (title, message) = match request.dangerous_kind() {
            Some(kind) => dbflux_ui_document::dangerous_query_dialog_text(kind),
            None => (
                dbflux_i18n::t!("document.code.dangerous_query.typed_title"),
                dbflux_i18n::t!(
                    "document.code.dangerous_query.typed_body",
                    connection = request.phrase.clone()
                ),
            ),
        };

        let environment = request.environment.and_then(|environment| {
            self.app_state
                .read(cx)
                .environment_catalog()
                .definition(EnvironmentRef::BuiltIn(environment))
                .cloned()
        });
        let rule_line = environment
            .as_ref()
            .filter(|_| request.asks_for_environment_rule())
            .map(|definition| {
                div()
                    .id("remote-confirm-rule")
                    .debug_selector(|| "remote-confirm-rule".to_string())
                    .text_size(Fields::TEXT)
                    .text_color(cx.theme().muted_foreground)
                    .child(dbflux_i18n::t!(
                        "environment_safety.environment_rule_line",
                        environment = environment_name(definition),
                        rule = rule_label(EnvironmentRule::TypedConfirmation)
                    ))
            });

        let typed_field = modal_field(
            dbflux_i18n::t!(
                "document.code.dangerous_query.typed_label",
                name = request.phrase.clone()
            ),
            div()
                .id("remote-confirm-typed")
                .debug_selector(|| "remote-confirm-typed".to_string())
                .font_family(fonts::editor_family(cx))
                .child(Input::new(&shown.input).w_full()),
            cx,
        );

        let body = div()
            .flex()
            .flex_col()
            .gap(ModalMetrics::BODY_GAP)
            .child(modal_lead(message, cx))
            .child(modal_code(request.operation.trim().to_string(), cx))
            .when_some(rule_line, |body, line| body.child(line))
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap(ModalMetrics::BODY_GAP)
                    .child(typed_field)
                    .when(mismatch, |column| {
                        column.child(
                            div()
                                .id("remote-confirm-mismatch")
                                .debug_selector(|| "remote-confirm-mismatch".to_string())
                                .text_size(Fields::TEXT)
                                .text_color(cx.theme().danger)
                                .child(dbflux_i18n::t!(
                                    "document.code.dangerous_query.typed_mismatch"
                                )),
                        )
                    }),
            )
            .child(
                div()
                    .id("remote-confirm-machine-line")
                    .debug_selector(|| "remote-confirm-machine-line".to_string())
                    .text_size(Fields::TEXT)
                    .text_color(cx.theme().muted_foreground)
                    .child(dbflux_i18n::t!(
                        "machines.confirm.confirmed_on",
                        machine = request.machine.clone()
                    )),
            );

        let entity_cancel = cx.entity().clone();
        let entity_run = cx.entity().clone();
        let entity_close = cx.entity().clone();
        let entity_confirm = cx.entity().clone();

        let footer = div()
            .flex()
            .items_center()
            .gap(ModalMetrics::FOOTER_GAP)
            .child(
                Button::new(
                    "remote-confirm-cancel",
                    dbflux_i18n::t!("document.code.dangerous_query.cancel"),
                )
                .when_some(
                    dbflux_ui_base::keymap::shortcut_label(
                        ContextId::ConfirmModal,
                        Command::Cancel,
                    ),
                    Button::kbd,
                )
                .on_click(move |_, window, cx| {
                    entity_cancel.update(cx, |modal, cx| modal.cancel(window, cx));
                }),
            )
            .child(
                Button::new(
                    "remote-confirm-run",
                    dbflux_i18n::t!("document.code.dangerous_query.run_anyway"),
                )
                .danger()
                .icon(AppIcon::Play)
                .disabled(!matched)
                .when(matched, |button| {
                    button.when_some(
                        dbflux_ui_base::keymap::shortcut_label(
                            ContextId::ConfirmModal,
                            Command::Execute,
                        ),
                        Button::kbd,
                    )
                })
                .on_click(move |_, window, cx| {
                    entity_run.update(cx, |modal, cx| modal.confirm(window, cx));
                }),
            )
            .into_any_element();

        let mut modal = Modal::new(title)
            .body(body)
            .footer(footer)
            .icon(AppIcon::TriangleAlert)
            .width(ModalMetrics::WIDTH)
            .variant(ModalVariant::Danger);
        if let Some(definition) = environment {
            modal = modal.header_extra(
                div()
                    .id("remote-confirm-environment")
                    .debug_selector(|| "remote-confirm-environment".to_string())
                    .child(EnvTag::for_definition(&definition)),
            );
        }

        modal
            .confirm_enabled(matched)
            .focus_handle(self.focus.handle())
            .on_close(move |window, cx| {
                entity_close.update(cx, |modal, cx| modal.cancel(window, cx));
            })
            .on_confirm(move |window, cx| {
                entity_confirm.update(cx, |modal, cx| modal.confirm(window, cx));
            })
            .into_any_element()
    }
}

#[cfg(test)]
mod tests;
