//! Unlinking a machine (08): the delete confirmation, and the failure it can
//! end in.
//!
//! The core removes the pin file and the record together, so a failure leaves
//! both in place and the dialog says so and offers another try.

use dbflux_components::controls::Button;
use dbflux_components::modals::{ModalFocus, delete_body, delete_footer, delete_modal};
use dbflux_components::primitives::{BannerBlock, BannerVariant};
use dbflux_machine_link::LinksError;
use dbflux_ui_base::user_error::ErrorKind;
use gpui::prelude::*;
use gpui::{ClickEvent, Context, Entity, EventEmitter, Task, Window, div};

use super::failure::{Failure, links_failure, record_failure};
use super::panel::MachinesPanel;

#[cfg(test)]
mod tests;

/// Emitted when the dialog closes, whatever the way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnlinkMachineClosed;

struct Target {
    machine_id: String,
    name: String,
}

pub struct UnlinkMachineDialog {
    panel: Entity<MachinesPanel>,
    visible: bool,
    focus: ModalFocus,
    target: Option<Target>,
    failure: Option<Failure>,
    busy: bool,
    task: Option<Task<()>>,
}

impl EventEmitter<UnlinkMachineClosed> for UnlinkMachineDialog {}

impl UnlinkMachineDialog {
    pub fn new(panel: Entity<MachinesPanel>, cx: &mut Context<Self>) -> Self {
        Self {
            panel,
            visible: false,
            focus: ModalFocus::new(cx),
            target: None,
            failure: None,
            busy: false,
            task: None,
        }
    }

    pub fn is_visible(&self) -> bool {
        self.visible
    }

    pub fn open(&mut self, machine_id: &str, cx: &mut Context<Self>) {
        let Some(record) = self.panel.read(cx).record(machine_id) else {
            return;
        };
        self.target = Some(Target {
            machine_id: record.id().to_string(),
            name: record.display_name().to_string(),
        });
        self.failure = None;
        self.busy = false;
        self.visible = true;
        self.focus.focus_on_next_render();
        cx.notify();
    }

    /// Unlinks the machine. The pin and the record go together or not at all.
    pub(crate) fn confirm(&mut self, cx: &mut Context<Self>) {
        if self.busy {
            return;
        }
        let (Some(target), Some(host)) = (self.target.as_ref(), self.panel.read(cx).host()) else {
            return;
        };
        let machine_id = target.machine_id.clone();
        self.busy = true;
        self.failure = None;
        cx.notify();

        self.task = Some(cx.spawn(async move |this, cx| {
            let result = cx
                .background_executor()
                .spawn(async move { host.unlink(&machine_id) })
                .await;
            this.update(cx, |this, cx| this.finish(result, cx)).ok();
        }));
    }

    pub(crate) fn finish(&mut self, result: Result<bool, LinksError>, cx: &mut Context<Self>) {
        self.busy = false;
        match result {
            Ok(_) => {
                self.panel.update(cx, |panel, cx| panel.refresh(cx));
                self.close(cx);
            }
            Err(error) => {
                let failure = links_failure(&error);
                record_failure(&failure, ErrorKind::Storage, cx);
                // A failed unlink may have started the machine's link again,
                // on a channel the panel is not watching.
                if let Some(target) = &self.target {
                    let machine_id = target.machine_id.clone();
                    self.panel
                        .update(cx, |panel, cx| panel.watch(&machine_id, cx));
                }
                self.failure = Some(failure);
                cx.notify();
            }
        }
    }

    pub(crate) fn cancel(&mut self, cx: &mut Context<Self>) {
        if self.busy {
            return;
        }
        self.close(cx);
    }

    fn close(&mut self, cx: &mut Context<Self>) {
        self.visible = false;
        self.target = None;
        self.failure = None;
        self.task = None;
        self.focus.restore(cx);
        cx.emit(UnlinkMachineClosed);
        cx.notify();
    }
}

impl Render for UnlinkMachineDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let Some(target) = self.target.as_ref().filter(|_| self.visible) else {
            return div().into_any_element();
        };
        self.focus.apply_pending(window, cx);

        let failed = self.failure.is_some();
        let mut body = delete_body(
            dbflux_i18n::t!("machines.unlink.warning"),
            target.name.clone(),
            cx,
        );
        if let Some(failure) = &self.failure {
            body = body.child(
                BannerBlock::new(
                    BannerVariant::Danger,
                    dbflux_i18n::t!("machines.unlink.failed_banner"),
                )
                .with_pre(failure.detail.clone()),
            );
        }

        let cancel_label = if failed {
            dbflux_i18n::t!("machines.unlink.close")
        } else {
            dbflux_i18n::t!("modals.delete_connection.cancel")
        };
        let confirm_label = if failed {
            dbflux_i18n::t!("machines.unlink.retry")
        } else {
            dbflux_i18n::t!("machines.unlink.confirm")
        };
        let footer = delete_footer()
            .child(
                Button::new("unlink-machine-cancel", cancel_label)
                    .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.cancel(cx))),
            )
            .child(
                Button::new("unlink-machine-confirm", confirm_label)
                    .danger()
                    .disabled(self.busy)
                    .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.confirm(cx))),
            );

        delete_modal(dbflux_i18n::t!("machines.unlink.title"), body, footer)
            .id("unlink-machine-dialog")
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
                    entity.update(cx, |this, cx| this.confirm(cx)).ok();
                }
            })
            .into_any_element()
    }
}
