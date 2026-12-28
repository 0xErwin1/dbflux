//! Drawing of the unlock prompt (04): the secret prompt of SSH tunnels, with
//! what the machine adds to it.

use std::time::Instant;

use dbflux_components::controls::{Button, Input};
use dbflux_components::icons::AppIcon;
use dbflux_components::modals::{
    modal_field, secret_prompt_body, secret_prompt_confirm, secret_prompt_field,
    secret_prompt_footer, secret_prompt_modal, secret_reveal_button,
};
use dbflux_components::primitives::{BannerBlock, BannerVariant, Icon};
use dbflux_components::tokens::{Heights, Spacing};
use dbflux_machine_link::UnlockPhase;
use gpui::prelude::*;
use gpui::{AnyElement, ClickEvent, ClipboardItem, Context, Div, Focusable, Window, div};
use gpui_component::ActiveTheme;

use super::UnlockMachineDialog;
use crate::machines::model::StoreKind;

/// How a message under the passphrase field reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FieldTone {
    Danger,
    Warning,
}

/// What a machine without a store is told to run.
const STORE_INIT_COMMAND: &str = "dbflux-server store init";

impl UnlockMachineDialog {
    /// What the last attempt says under the passphrase field: the wrong
    /// passphrase in the danger color, a wait in the warning one.
    fn field_message(&self) -> Option<(FieldTone, String)> {
        let machine = self.machine_name().to_string();
        match self.prompt.phase() {
            UnlockPhase::WrongPassphrase { attempts_left } => {
                let key = match *attempts_left {
                    0 => "machines.unlock.wrong_none",
                    1 => "machines.unlock.wrong_one",
                    _ => "machines.unlock.wrong_other",
                };
                Some((
                    FieldTone::Danger,
                    dbflux_i18n::t!(key, count = attempts_left),
                ))
            }
            UnlockPhase::Throttled => {
                let seconds = self.prompt.retry_seconds(Instant::now()).unwrap_or(0);
                Some((
                    FieldTone::Warning,
                    dbflux_i18n::t!(
                        "machines.unlock.throttled",
                        machine = machine,
                        seconds = seconds
                    ),
                ))
            }
            _ => None,
        }
    }

    fn passphrase_field(&self, cx: &mut Context<Self>) -> Input {
        let toggle_label = if self.revealed {
            dbflux_i18n::t!("modals.tunnel_auth.hide_passphrase")
        } else {
            dbflux_i18n::t!("modals.tunnel_auth.show_passphrase")
        };
        let reveal = secret_reveal_button("unlock-machine-reveal", toggle_label, self.revealed)
            .on_click(
                cx.listener(|this, _: &ClickEvent, window, cx| this.toggle_reveal(window, cx)),
            );

        let input = secret_prompt_field(
            &self.passphrase,
            dbflux_i18n::t!("modals.tunnel_auth.placeholder"),
            reveal,
            cx,
        )
        .id("unlock-machine-passphrase")
        .caption_icon(AppIcon::TriangleAlert);

        match self.field_message() {
            Some((FieldTone::Danger, text)) => input.error(Some(text)),
            Some((FieldTone::Warning, text)) => input.warning(Some(text)),
            None => input,
        }
    }

    /// The banner over the field, for what is not about the passphrase
    /// itself: the audit that could not be written and the link that failed.
    fn outcome(&self, cx: &mut Context<Self>) -> Option<AnyElement> {
        let machine = self.machine_name().to_string();
        let danger = cx.theme().danger;
        let (banner, id) = match self.prompt.phase() {
            UnlockPhase::AuditUnavailable { message } => (
                BannerBlock::new(
                    BannerVariant::Danger,
                    dbflux_i18n::t!("machines.unlock.audit_title"),
                )
                .with_pre(message.clone()),
                "unlock-machine-audit",
            ),
            UnlockPhase::Failed { detail } => (
                BannerBlock::new(
                    BannerVariant::Danger,
                    dbflux_i18n::t!("machines.unlock.failed_title", machine = machine),
                )
                .with_pre(detail.clone()),
                "unlock-machine-failed",
            ),
            _ => return None,
        };
        Some(
            banner
                .id(id)
                .with_icon(
                    Icon::new(AppIcon::TriangleAlert)
                        .size(Heights::ICON_SM)
                        .color(danger),
                )
                .into_any_element(),
        )
    }

    fn unlock_body(&self, cx: &mut Context<Self>) -> Div {
        secret_prompt_body()
            .when_some(self.outcome(cx), |body, outcome| body.child(outcome))
            .child(self.passphrase_field(cx))
    }

    fn no_store_body(&self, cx: &mut Context<Self>) -> Div {
        let machine = self.machine_name().to_string();
        let theme = cx.theme();
        let (muted, warning) = (theme.muted_foreground, theme.warning);
        let copy = Button::new(
            "unlock-machine-copy-command",
            dbflux_i18n::t!("machines.unlock.copy_command"),
        )
        .inline()
        .icon(AppIcon::Copy)
        .on_click(move |_: &ClickEvent, _, cx| {
            cx.write_to_clipboard(ClipboardItem::new_string(STORE_INIT_COMMAND.to_string()));
        });

        secret_prompt_body()
            .child(
                BannerBlock::new(
                    BannerVariant::Warning,
                    dbflux_i18n::t!("machines.unlock.no_store_banner"),
                )
                .id("unlock-machine-no-store")
                .with_icon(
                    Icon::new(AppIcon::TriangleAlert)
                        .size(Heights::ICON_SM)
                        .color(warning),
                ),
            )
            .child(modal_field(
                dbflux_i18n::t!("machines.unlock.run_on", machine = machine),
                div()
                    .flex()
                    .items_center()
                    .gap(Spacing::SM)
                    .child(
                        div()
                            .flex_1()
                            .font_family(dbflux_components::fonts::editor_family(cx))
                            .text_color(muted)
                            .child(STORE_INIT_COMMAND),
                    )
                    .child(copy),
                cx,
            ))
    }

    /// Whether the machine has no store to type a passphrase for.
    fn without_store(&self) -> bool {
        self.store_kind() == Some(StoreKind::NotInitialized)
            || matches!(self.prompt.phase(), UnlockPhase::NotInitialized)
    }

    /// Puts the focus on the passphrase field, or on the dialog itself while
    /// there is no field, so the modal keys keep working.
    fn follow_focus(&mut self, without_store: bool, window: &mut Window, cx: &mut Context<Self>) {
        if self.focused_without_store == Some(without_store) {
            return;
        }
        self.focused_without_store = Some(without_store);
        let field = (!without_store).then(|| self.passphrase.read(cx).focus_handle(cx));
        self.focus.focus(field.as_ref(), window, cx);
    }

    fn footer(&self, cx: &mut Context<Self>) -> Div {
        let label = match self.prompt.retry_seconds(Instant::now()) {
            Some(seconds) => dbflux_i18n::t!("machines.unlock.confirm_wait", seconds = seconds),
            None => dbflux_i18n::t!("machines.unlock.confirm"),
        };
        secret_prompt_footer()
            .child(
                Button::new(
                    "unlock-machine-cancel",
                    dbflux_i18n::t!("modals.tunnel_auth.cancel"),
                )
                .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.cancel(cx))),
            )
            .child(
                secret_prompt_confirm("unlock-machine-confirm", label, AppIcon::Lock, cx)
                    .disabled(self.without_store() || !self.can_submit(cx))
                    .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.submit(cx))),
            )
    }
}

impl Render for UnlockMachineDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if !self.visible || self.target.is_none() {
            return div().into_any_element();
        }
        let without_store = self.without_store();
        self.follow_focus(without_store, window, cx);

        let body = if without_store {
            self.no_store_body(cx)
        } else {
            self.unlock_body(cx)
        };
        let footer = self.footer(cx);
        let title = dbflux_i18n::t!(
            "machines.unlock.title",
            machine = self.machine_name().to_string()
        );

        secret_prompt_modal(title, AppIcon::KeyRound, body, footer)
            .id("unlock-machine-dialog")
            .focus_handle(self.focus.handle())
            .on_close({
                let entity = cx.entity().downgrade();
                move |_, cx| {
                    entity.update(cx, |this, cx| this.cancel(cx)).ok();
                }
            })
            .on_confirm({
                let entity = cx.entity().downgrade();
                move |_, cx| {
                    entity.update(cx, |this, cx| this.submit(cx)).ok();
                }
            })
            .confirm_enabled(!without_store && self.can_submit(cx))
            .into_any_element()
    }
}
