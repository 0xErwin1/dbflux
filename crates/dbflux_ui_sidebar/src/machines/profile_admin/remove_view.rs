//! Drawing of the removal dialog (11), one function per state.

use dbflux_components::controls::{Button, Input};
use dbflux_components::icons::AppIcon;
use dbflux_components::modals::{
    delete_body, delete_footer, delete_modal, delete_note, modal_field,
};
use dbflux_components::primitives::{BannerBlock, BannerVariant, Icon, Text};
use dbflux_components::tokens::{Heights, Spacing};
use dbflux_ipc::daemon_socket::ProfileImpact;
use dbflux_machine_link::AdminRefusal;
use gpui::prelude::*;
use gpui::{AnyElement, ClickEvent, Context, Div, SharedString, Window, div};
use gpui_component::ActiveTheme;

use super::remove::{Phase, RemoveRemoteProfileDialog};
use super::shared::{AdminTarget, bound_agents_text, code_banner, now_epoch_ms, waiting_text};

impl RemoveRemoteProfileDialog {
    fn typed_field(&self, cx: &mut Context<Self>) -> Div {
        let input = Input::new(&self.typed)
            .id("remove-remote-profile-name")
            .aria_label(dbflux_i18n::t!("machines.admin.remove.type_name_label"))
            .w_full()
            .caption_icon(AppIcon::TriangleAlert);
        let input = if self.name_refused {
            input.error(Some(dbflux_i18n::t!("machines.admin.remove.name_refused")))
        } else {
            input
        };

        modal_field(
            dbflux_i18n::t!("machines.admin.remove.type_name_label"),
            input,
            cx,
        )
    }

    /// Adds what the removal affects, only when there is something, and the
    /// typed name when the machine asks for it.
    fn confirmation(&self, body: Div, impact: &ProfileImpact, cx: &mut Context<Self>) -> Div {
        let body = body
            .when(!impact.pending_approvals.is_empty(), |body| {
                body.child(delete_note(
                    dbflux_i18n::t!(
                        "machines.admin.remove.pending",
                        count = impact.pending_approvals.len()
                    ),
                    cx,
                ))
            })
            .when(!impact.bound_agents.is_empty(), |body| {
                body.child(delete_note(
                    dbflux_i18n::t!(
                        "machines.admin.remove.agents",
                        agents = bound_agents_text(&impact.bound_agents)
                    ),
                    cx,
                ))
            });
        if self.needs_typed_name() {
            body.child(self.typed_field(cx))
        } else {
            body
        }
    }

    /// One row per call parked for a person: a clock, the tool and its
    /// classification, and who has waited how long.
    fn pending_lines(&self, refusal: &AdminRefusal, cx: &gpui::App) -> Vec<AnyElement> {
        let AdminRefusal::ApprovalsPending { pending } = refusal else {
            return Vec::new();
        };
        let warning = cx.theme().warning;
        let now = now_epoch_ms();
        pending
            .iter()
            .enumerate()
            .map(|(index, item)| {
                div()
                    .id(SharedString::from(format!(
                        "remove-remote-profile-pending-{index}"
                    )))
                    .flex()
                    .items_start()
                    .gap(Spacing::SM)
                    .child(
                        Icon::new(AppIcon::Clock)
                            .size(Heights::ICON_SM)
                            .color(warning),
                    )
                    .child(div().flex_1().min_w_0().child(Text::body(format!(
                        "{} · {} · {}",
                        item.tool_id,
                        item.classification,
                        dbflux_i18n::t!(
                            "machines.admin.remove.pending_line",
                            actor = item.actor_id.clone(),
                            waiting = waiting_text(item, now)
                        )
                    ))))
                    .into_any_element()
            })
            .collect()
    }

    /// Adds why the machine refused, or could not be asked.
    fn refused_body(
        &self,
        body: Div,
        target: &AdminTarget,
        refusal: &AdminRefusal,
        cx: &mut Context<Self>,
    ) -> Div {
        let machine = target.machine_name.clone();
        let reason: AnyElement = match refusal {
            AdminRefusal::ApprovalsPending { pending } => delete_note(
                dbflux_i18n::t!(
                    "machines.admin.remove.refused_pending",
                    machine = machine,
                    count = pending.len()
                ),
                cx,
            )
            .into_any_element(),
            AdminRefusal::StoreNotInitialized => code_banner(
                "remove-remote-profile-no-store",
                BannerVariant::Warning,
                dbflux_i18n::t!("machines.unlock.no_store_banner"),
                &dbflux_i18n::t!("machines.store.no_store_detail"),
                "dbflux-server store init",
                None,
            ),
            AdminRefusal::StoreLocked => code_banner(
                "remove-remote-profile-locked",
                BannerVariant::Warning,
                dbflux_i18n::t!(
                    "machines.admin.refused.store_locked_title",
                    machine = machine
                ),
                &dbflux_i18n::t!("machines.admin.remove.store_locked_body"),
                "secrets_locked",
                None,
            ),
            AdminRefusal::AuditUnavailable { message } => code_banner(
                "remove-remote-profile-audit",
                BannerVariant::Danger,
                dbflux_i18n::t!("machines.admin.remove.audit_title"),
                &dbflux_i18n::t!("machines.admin.remove.audit_body", machine = machine),
                "audit_unavailable",
                Some(message.clone()),
            ),
            AdminRefusal::Unreachable { detail } => BannerBlock::new(
                BannerVariant::Danger,
                dbflux_i18n::t!(
                    "machines.admin.refused.unreachable_title",
                    machine = machine
                ),
            )
            .id("remove-remote-profile-unreachable")
            .with_body(dbflux_i18n::t!("machines.admin.remove.unreachable_hint"))
            .with_pre(detail.clone())
            .into_any_element(),
            AdminRefusal::UnknownProfile => delete_note(
                dbflux_i18n::t!(
                    "machines.admin.remove.gone",
                    name = target.name.clone(),
                    machine = machine
                ),
                cx,
            )
            .into_any_element(),
            other => BannerBlock::new(
                BannerVariant::Danger,
                dbflux_i18n::t!("machines.admin.remove.still_there"),
            )
            .id("remove-remote-profile-other")
            .with_pre(refusal_detail(other))
            .into_any_element(),
        };

        self.pending_lines(refusal, cx)
            .into_iter()
            .fold(body.child(reason), Div::child)
    }

    /// The label and icon of the refused dialog's main button.
    pub(super) fn follow_up(&self, target: &AdminTarget) -> (String, AppIcon) {
        match &self.phase {
            Phase::Refused(AdminRefusal::ApprovalsPending { .. }) => (
                dbflux_i18n::t!(
                    "machines.admin.remove.open_approvals",
                    machine = target.machine_name.clone()
                ),
                AppIcon::ArrowRight,
            ),
            Phase::Refused(AdminRefusal::StoreLocked) => (
                dbflux_i18n::t!(
                    "machines.admin.refused.unlock",
                    machine = target.machine_name.clone()
                ),
                AppIcon::Lock,
            ),
            Phase::Refused(AdminRefusal::Unreachable { .. }) => (
                dbflux_i18n::t!("machines.admin.refused.check_again"),
                AppIcon::RefreshCcw,
            ),
            _ => (
                dbflux_i18n::t!("machines.admin.refused.try_again"),
                AppIcon::RefreshCcw,
            ),
        }
    }
}

fn refusal_detail(refusal: &AdminRefusal) -> String {
    match refusal {
        AdminRefusal::Other { code, message } => format!("{code}: {message}"),
        AdminRefusal::NotSupported => dbflux_i18n::t!("machines.admin.refused.not_supported"),
        AdminRefusal::NotCarried => dbflux_i18n::t!("machines.admin.refused.not_carried"),
        AdminRefusal::InvalidValue { message } => message.clone(),
        _ => String::new(),
    }
}

impl Render for RemoveRemoteProfileDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let Some(target) = self.target.clone().filter(|_| self.visible) else {
            return div().into_any_element();
        };
        self.focus.apply_pending(window, cx);

        let refused = matches!(self.phase, Phase::Refused(_));
        let body = delete_body(
            dbflux_i18n::t!(
                "machines.admin.remove.warning",
                machine = target.machine_name.clone()
            ),
            target.name.clone(),
            cx,
        );
        let body = match (&self.phase, &self.impact) {
            (Phase::Confirm, Some(impact)) => self.confirmation(body, impact, cx),
            (Phase::InProgress, _) => body,
            (Phase::Refused(refusal), _) => self.refused_body(body, &target, &refusal.clone(), cx),
            _ => body.child(delete_note(dbflux_i18n::t!("machines.admin.loading"), cx)),
        };

        let cancel_label = if matches!(self.phase, Phase::Confirm | Phase::Loading) {
            dbflux_i18n::t!("modals.delete_connection.cancel")
        } else {
            dbflux_i18n::t!("machines.admin.close")
        };
        let footer = delete_footer().child(
            Button::new("remove-remote-profile-cancel", cancel_label)
                .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.cancel(cx))),
        );
        let footer = if refused {
            let (label, icon) = self.follow_up(&target);
            footer.child(
                Button::new("remove-remote-profile-follow-up", label)
                    .primary()
                    .icon(icon)
                    .on_click(
                        cx.listener(|this, _: &ClickEvent, _, cx| this.retry_or_follow_up(cx)),
                    ),
            )
        } else if self.phase == Phase::InProgress {
            footer.child(
                Button::new(
                    "remove-remote-profile-confirm",
                    dbflux_i18n::t!("machines.admin.remove.removing"),
                )
                .danger()
                .disabled(true),
            )
        } else {
            footer.child(
                Button::new(
                    "remove-remote-profile-confirm",
                    dbflux_i18n::t!("modals.delete_connection.confirm"),
                )
                .danger()
                .disabled(!self.can_confirm(cx))
                .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.confirm(cx))),
            )
        };

        delete_modal(
            dbflux_i18n::t!("modals.delete_connection.title"),
            body,
            footer,
        )
        .id("remove-remote-profile-dialog")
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
