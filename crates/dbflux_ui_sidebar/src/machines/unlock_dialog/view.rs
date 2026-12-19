//! Drawing of the unlock prompt (04), one function per state.

use std::time::Instant;

use dbflux_components::controls::{Button, Input};
use dbflux_components::icons::AppIcon;
use dbflux_components::modals::{Modal, ModalVariant, modal_field, modal_lead};
use dbflux_components::primitives::{BannerBlock, BannerVariant, Icon, Text};
use dbflux_components::tokens::{Heights, ModalMetrics, Spacing};
use dbflux_machine_link::{UnlockPhase, Waiting};
use gpui::prelude::*;
use gpui::{
    AnyElement, ClickEvent, ClipboardItem, Context, Div, FontWeight, Role, Window, div, px,
};
use gpui_component::ActiveTheme;

use super::{UnlockMachineDialog, join_names};
use crate::machines::model::StoreKind;
use crate::machines::{escape_hint, execute_hint};

const DIALOG_WIDTH: f32 = 600.0;

/// How a message under the passphrase field reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FieldTone {
    Danger,
    Warning,
}

/// What a machine without a store is told to run.
const STORE_INIT_COMMAND: &str = "dbflux-server store init";

fn info_line(icon: AppIcon, title: String, text: String, cx: &gpui::App) -> AnyElement {
    let theme = cx.theme();
    div()
        .flex()
        .items_start()
        .gap(Spacing::SM)
        .child(
            Icon::new(icon)
                .size(Heights::ICON_SM)
                .color(theme.muted_foreground),
        )
        .child(
            div()
                .flex_1()
                .min_w_0()
                .flex()
                .flex_col()
                .child(Text::body(title).font_weight(FontWeight::SEMIBOLD))
                .child(
                    div()
                        .text_size(ModalMetrics::FIELD_LABEL_FONT)
                        .text_color(theme.muted_foreground)
                        .child(text),
                ),
        )
        .into_any_element()
}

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

    fn passphrase_field(&self, cx: &mut Context<Self>) -> Div {
        let theme = cx.theme();
        let (warning, danger) = (theme.warning, theme.danger);
        let reveal = Button::new(
            "unlock-machine-reveal",
            if self.revealed {
                dbflux_i18n::t!("machines.unlock.hide")
            } else {
                dbflux_i18n::t!("machines.unlock.show")
            },
        )
        .ghost()
        .inline()
        .icon_only()
        .icon(if self.revealed {
            AppIcon::EyeOff
        } else {
            AppIcon::Eye
        })
        .on_click(cx.listener(|this, _: &ClickEvent, window, cx| this.toggle_reveal(window, cx)));

        let message = self.field_message();
        let input = Input::new(&self.passphrase)
            .id("unlock-machine-passphrase")
            .aria_label(dbflux_i18n::t!("machines.unlock.passphrase"))
            .secret(true)
            .w_full()
            .suffix(reveal);

        let control = match message {
            Some((tone, text)) => {
                let (color, id) = match tone {
                    FieldTone::Danger => (danger, "unlock-machine-passphrase-error"),
                    FieldTone::Warning => (warning, "unlock-machine-throttled"),
                };
                div()
                    .flex()
                    .flex_col()
                    .gap(Spacing::XS)
                    .child(
                        div()
                            .relative()
                            .child(input)
                            .child(div().absolute().inset_0().border_1().border_color(color)),
                    )
                    .child(
                        div()
                            .id(id)
                            .role(Role::Alert)
                            .aria_label(text.clone())
                            .flex()
                            .items_center()
                            .gap(Spacing::XS)
                            .text_size(ModalMetrics::FIELD_LABEL_FONT)
                            .text_color(color)
                            .child(
                                Icon::new(AppIcon::TriangleAlert)
                                    .size(Heights::ICON_SM)
                                    .color(color),
                            )
                            .child(text),
                    )
            }
            None => div().child(input),
        };

        modal_field(dbflux_i18n::t!("machines.unlock.passphrase"), control, cx)
    }

    /// The banner under the field, for what is not about the passphrase
    /// itself: the audit that could not be written and the link that failed.
    fn outcome(&self, cx: &mut Context<Self>) -> Option<AnyElement> {
        let machine = self.machine_name().to_string();
        let danger = cx.theme().danger;
        let (banner, id, icon) = match self.prompt.phase() {
            UnlockPhase::AuditUnavailable { message } => (
                BannerBlock::new(
                    BannerVariant::Danger,
                    dbflux_i18n::t!("machines.unlock.audit_title"),
                )
                .with_body(dbflux_i18n::t!(
                    "machines.unlock.audit_body",
                    machine = machine
                ))
                .with_pre(message.clone()),
                "unlock-machine-audit",
                AppIcon::TriangleAlert,
            ),
            UnlockPhase::Failed { detail } => (
                BannerBlock::new(
                    BannerVariant::Danger,
                    dbflux_i18n::t!("machines.unlock.failed_title", machine = machine),
                )
                .with_pre(detail.clone()),
                "unlock-machine-failed",
                AppIcon::TriangleAlert,
            ),
            _ => return None,
        };
        Some(
            banner
                .id(id)
                .with_icon(Icon::new(icon).size(Heights::ICON_SM).color(danger))
                .into_any_element(),
        )
    }

    fn unlock_body(&self, cx: &mut Context<Self>) -> Div {
        let machine = self.machine_name().to_string();
        let waiting = Waiting::new(
            self.store.as_ref().map(|view| view.unavailable_profiles),
            self.waiting_names(cx),
        );
        let refused = self
            .store
            .as_ref()
            .map_or(0, |view| view.agent_calls_refused);

        let lead = match self.restarted_ago() {
            Some(ago) => dbflux_i18n::t!(
                "machines.unlock.lead_restarted",
                machine = machine.clone(),
                ago = ago
            ),
            None => dbflux_i18n::t!("machines.unlock.lead", machine = machine.clone()),
        };
        let unavailable_title = match waiting.count {
            0 => dbflux_i18n::t!("machines.unlock.unavailable_none"),
            1 => dbflux_i18n::t!("machines.unlock.unavailable_one"),
            count => dbflux_i18n::t!("machines.unlock.unavailable_other", count = count),
        };
        let unavailable_body = if waiting.count == 0 {
            dbflux_i18n::t!("machines.unlock.unavailable_none_body")
        } else if waiting.names.is_empty() {
            dbflux_i18n::t!("machines.unlock.unavailable_body_plain")
        } else {
            dbflux_i18n::t!(
                "machines.unlock.unavailable_body",
                names = join_names(&waiting.names)
            )
        };

        div()
            .flex()
            .flex_col()
            .gap(ModalMetrics::BODY_GAP)
            .child(modal_lead(lead, cx))
            .child(self.passphrase_field(cx))
            .when_some(self.outcome(cx), |body, outcome| body.child(outcome))
            .child(info_line(
                AppIcon::Server,
                unavailable_title,
                unavailable_body,
                cx,
            ))
            .child(info_line(
                AppIcon::KeyRound,
                dbflux_i18n::t!("machines.unlock.agents_title"),
                dbflux_i18n::t!("machines.unlock.agents_body", count = refused),
                cx,
            ))
            .child(info_line(
                AppIcon::Shield,
                dbflux_i18n::t!("machines.unlock.memory_title"),
                dbflux_i18n::t!("machines.unlock.memory_body"),
                cx,
            ))
            .child(info_line(
                AppIcon::FingerprintPattern,
                dbflux_i18n::t!("machines.unlock.audit_note_title"),
                dbflux_i18n::t!("machines.unlock.audit_note_body"),
                cx,
            ))
    }

    fn no_store_body(&self, cx: &mut Context<Self>) -> Div {
        let machine = self.machine_name().to_string();
        let names = self.waiting_names(cx);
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

        div()
            .flex()
            .flex_col()
            .gap(ModalMetrics::BODY_GAP)
            .child(modal_lead(
                dbflux_i18n::t!("machines.unlock.no_store_lead", machine = machine.clone()),
                cx,
            ))
            .child(modal_field(
                dbflux_i18n::t!("machines.unlock.run_on", machine = machine.clone()),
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
                )
                .with_body(if names.is_empty() {
                    dbflux_i18n::t!("machines.unlock.no_store_body_plain")
                } else {
                    dbflux_i18n::t!("machines.unlock.no_store_body", names = join_names(&names))
                }),
            )
    }

    fn footer(&self, cx: &mut Context<Self>) -> Div {
        let throttled = self.prompt.retry_seconds(Instant::now());
        let label = match throttled {
            Some(seconds) => dbflux_i18n::t!("machines.unlock.confirm_wait", seconds = seconds),
            None => dbflux_i18n::t!("machines.unlock.confirm"),
        };
        let no_store = self.store_kind() == Some(StoreKind::NotInitialized)
            || matches!(self.prompt.phase(), UnlockPhase::NotInitialized);
        div()
            .flex()
            .items_center()
            .gap(ModalMetrics::FOOTER_GAP)
            .child(
                Button::new(
                    "unlock-machine-cancel",
                    dbflux_i18n::t!("machines.unlock.cancel"),
                )
                .when_some(escape_hint(cx), Button::kbd)
                .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.cancel(cx))),
            )
            .child(
                Button::new("unlock-machine-confirm", label)
                    .primary()
                    .icon(AppIcon::Lock)
                    .when_some(execute_hint(cx), Button::kbd)
                    .disabled(no_store || !self.can_submit(cx))
                    .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.submit(cx))),
            )
    }
}

impl Render for UnlockMachineDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if !self.visible || self.target.is_none() {
            return div().into_any_element();
        }
        self.focus.apply_pending(window, cx);

        let no_store = self.store_kind() == Some(StoreKind::NotInitialized)
            || matches!(self.prompt.phase(), UnlockPhase::NotInitialized);
        let body = if no_store {
            self.no_store_body(cx)
        } else {
            self.unlock_body(cx)
        };
        let footer = self.footer(cx);

        Modal::new(dbflux_i18n::t!(
            "machines.unlock.title",
            machine = self.machine_name().to_string()
        ))
        .id("unlock-machine-dialog")
        .body(body)
        .footer(footer)
        .icon(AppIcon::Lock)
        .variant(ModalVariant::Default)
        .width(px(DIALOG_WIDTH))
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
        .into_any_element()
    }
}
