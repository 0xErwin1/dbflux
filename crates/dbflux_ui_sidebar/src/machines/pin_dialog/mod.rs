//! The hard-stop dialog behind a row's Details (02, 06): why a link stopped
//! on a pin problem, what DBFlux sent before it stopped (nothing) and what to
//! do. It has no retry and no override: the only ways out are closing it and
//! unlinking the machine.
//!
//! The state carries no presented key and the record no pin date, so the
//! dialog shows only what both carry: the pinned fingerprint and the link's
//! own message.

use dbflux_components::controls::Button;
use dbflux_components::icons::AppIcon;
use dbflux_components::modals::{
    Modal, ModalFocus, ModalVariant, modal_field, modal_lead, modal_value_field,
};
use dbflux_components::primitives::{BannerBlock, BannerVariant};
use dbflux_components::tokens::ModalMetrics;
use dbflux_machine_link::{LinkState, PinProblem};
use gpui::prelude::*;
use gpui::{ClickEvent, ClipboardItem, Context, Entity, EventEmitter, Window, div, px};

use super::panel::{MachinesPanel, MachinesPanelEvent};

#[cfg(test)]
mod tests;

const DIALOG_WIDTH: f32 = 560.0;

/// Emitted when the dialog closes, whatever the way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PinProblemClosed;

/// Which texts the dialog uses: a changed host key, or a pin that was
/// altered under it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    HostKeyChanged,
    PinAltered,
}

struct Shown {
    machine_id: String,
    name: String,
    address: String,
    pinned_fingerprint: Option<String>,
    problem: String,
    kind: Kind,
}

pub struct PinProblemDialog {
    panel: Entity<MachinesPanel>,
    visible: bool,
    focus: ModalFocus,
    shown: Option<Shown>,
}

impl EventEmitter<PinProblemClosed> for PinProblemDialog {}

impl PinProblemDialog {
    pub fn new(panel: Entity<MachinesPanel>, cx: &mut Context<Self>) -> Self {
        Self {
            panel,
            visible: false,
            focus: ModalFocus::new(cx),
            shown: None,
        }
    }

    pub fn is_visible(&self) -> bool {
        self.visible
    }

    /// Opens the dialog for a machine whose link stopped on a pin problem.
    pub fn open(&mut self, machine_id: &str, cx: &mut Context<Self>) {
        let panel = self.panel.read(cx);
        let (Some(record), Some(host)) = (panel.record(machine_id), panel.host()) else {
            return;
        };
        let Some(LinkState::PinMismatch(problem)) = host.link_state(machine_id) else {
            return;
        };
        self.shown = Some(Shown {
            machine_id: record.id().to_string(),
            name: record.display_name().to_string(),
            address: format!("{}@{}:{}", record.user(), record.host(), record.port()),
            pinned_fingerprint: record.pinned_fingerprint().map(str::to_string),
            problem: problem.to_string(),
            kind: match problem {
                PinProblem::HostKeyRejected => Kind::HostKeyChanged,
                _ => Kind::PinAltered,
            },
        });
        self.visible = true;
        self.focus.focus_on_next_render();
        cx.notify();
    }

    pub(crate) fn close(&mut self, cx: &mut Context<Self>) {
        self.visible = false;
        self.shown = None;
        self.focus.restore(cx);
        cx.emit(PinProblemClosed);
        cx.notify();
    }

    /// Closes and asks for the unlink confirmation, the way out of a hard
    /// stop.
    pub(crate) fn unlink(&mut self, cx: &mut Context<Self>) {
        let Some(shown) = self.shown.as_ref() else {
            return;
        };
        let machine_id = shown.machine_id.clone();
        self.close(cx);
        self.panel.update(cx, |_, cx| {
            cx.emit(MachinesPanelEvent::UnlinkRequested { machine_id })
        });
    }

    fn details(shown: &Shown) -> String {
        format!(
            "{}\n{}\n{}\n{}",
            shown.name,
            shown.address,
            shown.pinned_fingerprint.as_deref().unwrap_or_default(),
            shown.problem
        )
    }
}

impl Render for PinProblemDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let Some(shown) = self.shown.as_ref().filter(|_| self.visible) else {
            return div().into_any_element();
        };
        self.focus.apply_pending(window, cx);

        let name = shown.name.clone();
        let (title, lead, advice) = match shown.kind {
            Kind::HostKeyChanged => (
                dbflux_i18n::t!("machines.changed.title", name = name),
                dbflux_i18n::t!("machines.changed.body", name = name),
                dbflux_i18n::t!("machines.changed.advice"),
            ),
            Kind::PinAltered => (
                dbflux_i18n::t!("machines.changed.altered_title", name = name),
                dbflux_i18n::t!("machines.changed.altered_body"),
                dbflux_i18n::t!("machines.changed.altered_advice"),
            ),
        };
        let details = Self::details(shown);

        let body = div()
            .flex()
            .flex_col()
            .gap(ModalMetrics::BODY_GAP)
            .child(modal_lead(lead, cx))
            .child(modal_field(
                dbflux_i18n::t!("machines.changed.pinned_label"),
                modal_value_field(
                    shown.pinned_fingerprint.clone().map(Into::into),
                    "",
                    None,
                    cx,
                ),
                cx,
            ))
            .child(
                BannerBlock::new(
                    BannerVariant::Danger,
                    dbflux_i18n::t!("machines.changed.hard_stop_title"),
                )
                .with_pre(shown.problem.clone())
                .with_body(dbflux_i18n::t!("machines.changed.hard_stop_body")),
            )
            .child(modal_lead(advice, cx));

        let footer = div()
            .flex()
            .items_center()
            .gap(ModalMetrics::FOOTER_GAP)
            .child(
                Button::new("pin-problem-copy", dbflux_i18n::t!("machines.changed.copy"))
                    .icon(AppIcon::Copy)
                    .on_click(move |_: &ClickEvent, _, cx| {
                        cx.write_to_clipboard(ClipboardItem::new_string(details.clone()));
                    }),
            )
            .child(
                Button::new(
                    "pin-problem-close",
                    dbflux_i18n::t!("machines.changed.close"),
                )
                .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.close(cx))),
            )
            .child(
                Button::new(
                    "pin-problem-unlink",
                    dbflux_i18n::t!("machines.changed.unlink"),
                )
                .danger()
                .icon(AppIcon::Trash2)
                .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.unlink(cx))),
            );

        Modal::new(title)
            .id("pin-problem-dialog")
            .body(body)
            .footer(footer)
            .icon(AppIcon::TriangleAlert)
            .variant(ModalVariant::Danger)
            .width(px(DIALOG_WIDTH))
            .focus_handle(self.focus.handle())
            .on_close({
                let entity = cx.entity().downgrade();
                move |_, cx| {
                    entity.update(cx, |this, cx| this.close(cx)).ok();
                }
            })
            .on_confirm({
                let entity = cx.entity().downgrade();
                move |_, cx| {
                    entity.update(cx, |this, cx| this.close(cx)).ok();
                }
            })
            .into_any_element()
    }
}
