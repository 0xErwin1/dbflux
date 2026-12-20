//! Drawing of the removal dialog (11), one function per state.

use dbflux_components::controls::{Button, Input};
use dbflux_components::icons::AppIcon;
use dbflux_components::modals::{
    Modal, ModalVariant, modal_field, modal_hint, modal_lead, modal_warning_edge,
};
use dbflux_components::primitives::{BannerBlock, BannerVariant, Icon, Text};
use dbflux_components::tokens::{Heights, ModalMetrics, Spacing};
use dbflux_ipc::daemon_socket::{ProfileImpact, SecretKind};
use dbflux_machine_link::AdminRefusal;
use gpui::prelude::*;
use gpui::{AnyElement, ClickEvent, Context, Div, SharedString, Window, div, px};
use gpui_component::ActiveTheme;

use super::remove::{Phase, RemoveRemoteProfileDialog};
use super::shared::{
    AdminTarget, bound_agents_text, effect_line, list_line, names_sentence, now_epoch_ms,
    section_label, section_text, waiting_text,
};
use crate::machines::{escape_hint, execute_hint};

const DIALOG_WIDTH: f32 = 600.0;

fn kind_label(kind: SecretKind) -> String {
    dbflux_i18n::t!(match kind {
        SecretKind::DatabasePassword => "machines.admin.kind.database_password.short",
        SecretKind::TunnelPassword => "machines.admin.kind.tunnel_password.short",
        SecretKind::TunnelPrivateKey => "machines.admin.kind.tunnel_private_key.short",
        SecretKind::ProxyPassword => "machines.admin.kind.proxy_password.short",
        SecretKind::TlsClientCertificate => "machines.admin.kind.tls_client_certificate.short",
    })
}

impl RemoveRemoteProfileDialog {
    fn removed_section(&self, target: &AdminTarget, impact: &ProfileImpact, cx: &gpui::App) -> Div {
        let muted = cx.theme().muted_foreground;
        let mut section = div()
            .flex()
            .flex_col()
            .gap(Spacing::XS)
            .child(section_text(dbflux_i18n::t!(
                "machines.admin.remove.removed_title",
                machine = target.machine_name.clone()
            )))
            .child(list_line(
                dbflux_i18n::t!(
                    "machines.admin.remove.removed_connection",
                    name = target.name.clone(),
                    driver = impact.driver.clone()
                ),
                AppIcon::Server,
                muted,
            ));
        if !impact.secrets.is_empty() {
            let kinds: Vec<String> = impact
                .secrets
                .iter()
                .map(|slot| kind_label(slot.kind))
                .collect();
            section = section.child(list_line(
                dbflux_i18n::t!(
                    "machines.admin.remove.removed_secrets",
                    kinds = names_sentence(&kinds)
                ),
                AppIcon::KeyRound,
                muted,
            ));
        }
        if let Some(host) = &impact.tunnel_host {
            section = section.child(list_line(
                dbflux_i18n::t!("machines.admin.remove.removed_tunnel", host = host.clone()),
                AppIcon::Lock,
                muted,
            ));
        }
        section
    }

    fn affects_section(
        &self,
        target: &AdminTarget,
        impact: &ProfileImpact,
        cx: &mut Context<Self>,
    ) -> Div {
        let theme = cx.theme();
        let (success, muted, warning) = (theme.success, theme.muted_foreground, theme.warning);
        let name = target.name.clone();
        let pending = impact.pending_approvals.len();
        let agents = impact.bound_agents.len();

        let approvals = if pending == 0 {
            effect_line(
                AppIcon::Check,
                success,
                dbflux_i18n::t!(
                    "machines.admin.remove.no_pending_title",
                    name = name.clone()
                ),
                dbflux_i18n::t!("machines.admin.remove.no_pending_body"),
                cx,
            )
        } else {
            effect_line(
                AppIcon::TriangleAlert,
                warning,
                dbflux_i18n::t!(
                    "machines.admin.remove.pending_title",
                    count = pending,
                    name = name.clone()
                ),
                dbflux_i18n::t!("machines.admin.remove.pending_body"),
                cx,
            )
        };
        let bound = if agents == 0 {
            effect_line(
                AppIcon::KeyRound,
                muted,
                dbflux_i18n::t!("machines.admin.remove.no_agents_title", name = name.clone()),
                dbflux_i18n::t!("machines.admin.remove.no_agents_body"),
                cx,
            )
        } else {
            effect_line(
                AppIcon::KeyRound,
                muted,
                dbflux_i18n::t!(
                    "machines.admin.remove.agents_title",
                    count = agents,
                    name = name.clone()
                ),
                dbflux_i18n::t!(
                    "machines.admin.remove.agents_body",
                    agents = bound_agents_text(&impact.bound_agents)
                ),
                cx,
            )
        };

        div()
            .flex()
            .flex_col()
            .gap(Spacing::SM)
            .child(section_label("machines.admin.affects_title"))
            .child(approvals)
            .child(bound)
            .child(effect_line(
                AppIcon::FingerprintPattern,
                muted,
                dbflux_i18n::t!("machines.admin.remove.audited_title"),
                dbflux_i18n::t!("machines.admin.remove.audited_body"),
                cx,
            ))
    }

    fn typed_field(&self, target: &AdminTarget, cx: &mut Context<Self>) -> Div {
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
        div()
            .flex()
            .flex_col()
            .gap(Spacing::XS)
            .child(modal_field(
                dbflux_i18n::t!("machines.admin.remove.type_name_label"),
                input,
                cx,
            ))
            .child(modal_hint(
                dbflux_i18n::t!(
                    "machines.admin.remove.type_name_hint",
                    name = target.name.clone()
                ),
                cx,
            ))
    }

    fn confirmation(
        &self,
        target: &AdminTarget,
        impact: &ProfileImpact,
        cx: &mut Context<Self>,
    ) -> Div {
        let warning = cx.theme().warning;
        let mut body = div()
            .flex()
            .flex_col()
            .gap(ModalMetrics::BODY_GAP)
            .child(modal_lead(
                dbflux_i18n::t!(
                    "machines.admin.remove.lead",
                    name = target.name.clone(),
                    machine = target.machine_name.clone()
                ),
                cx,
            ))
            .child(self.removed_section(target, impact, cx))
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap(Spacing::XS)
                    .child(section_label("machines.admin.remove.kept_title"))
                    .child(list_line(
                        dbflux_i18n::t!("machines.admin.remove.kept_database"),
                        AppIcon::Check,
                        cx.theme().success,
                    ))
                    .child(list_line(
                        dbflux_i18n::t!(
                            "machines.admin.remove.kept_others",
                            name = target.name.clone()
                        ),
                        AppIcon::Check,
                        cx.theme().success,
                    ))
                    .child(list_line(
                        dbflux_i18n::t!(
                            "machines.admin.remove.kept_audit",
                            name = target.name.clone()
                        ),
                        AppIcon::Check,
                        cx.theme().success,
                    )),
            );
        if self.needs_typed_name() {
            body = body.child(self.typed_field(target, cx));
        }
        body.child(self.affects_section(target, impact, cx)).child(
            BannerBlock::new(
                BannerVariant::Warning,
                dbflux_i18n::t!("machines.admin.remove.undone_title"),
            )
            .id("remove-remote-profile-undone")
            .with_icon(
                Icon::new(AppIcon::TriangleAlert)
                    .size(Heights::ICON_SM)
                    .color(warning),
            )
            .with_body(dbflux_i18n::t!(
                "machines.admin.remove.undone_body",
                name = target.name.clone(),
                machine = target.machine_name.clone()
            )),
        )
    }

    fn in_progress(&self, target: &AdminTarget, cx: &mut Context<Self>) -> Div {
        div()
            .flex()
            .flex_col()
            .gap(ModalMetrics::BODY_GAP)
            .child(modal_lead(
                dbflux_i18n::t!(
                    "machines.admin.remove.progress_title",
                    name = target.name.clone(),
                    machine = target.machine_name.clone()
                ),
                cx,
            ))
            .child(modal_hint(
                dbflux_i18n::t!(
                    "machines.admin.remove.progress_body",
                    machine = target.machine_name.clone()
                ),
                cx,
            ))
            .child(modal_hint(
                dbflux_i18n::t!("machines.admin.progress_note"),
                cx,
            ))
    }

    /// One row per call parked for a person: a clock, the tool and its
    /// classification, and who has waited how long.
    fn pending_lines(&self, refusal: &AdminRefusal, cx: &gpui::App) -> Vec<AnyElement> {
        let AdminRefusal::ApprovalsPending { pending } = refusal else {
            return Vec::new();
        };
        let (warning, muted) = (cx.theme().warning, cx.theme().muted_foreground);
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
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .flex()
                            .flex_col()
                            .child(Text::body(format!(
                                "{} · {}",
                                item.tool_id, item.classification
                            )))
                            .child(
                                div()
                                    .text_size(ModalMetrics::FIELD_LABEL_FONT)
                                    .text_color(muted)
                                    .child(dbflux_i18n::t!(
                                        "machines.admin.remove.pending_line",
                                        actor = item.actor_id.clone(),
                                        waiting = waiting_text(item, now)
                                    )),
                            ),
                    )
                    .into_any_element()
            })
            .collect()
    }

    fn refused_body(
        &self,
        target: &AdminTarget,
        refusal: &AdminRefusal,
        cx: &mut Context<Self>,
    ) -> Div {
        let machine = target.machine_name.clone();
        let name = target.name.clone();
        let theme = cx.theme();
        let (danger, warning) = (theme.danger, theme.warning);
        let (lead, banner): (String, Option<AnyElement>) = match refusal {
            AdminRefusal::ApprovalsPending { pending } => (
                dbflux_i18n::t!(
                    "machines.admin.remove.refused_pending",
                    machine = machine.clone(),
                    name = name.clone(),
                    count = pending.len()
                ),
                None,
            ),
            AdminRefusal::StoreLocked | AdminRefusal::StoreNotInitialized => (
                dbflux_i18n::t!(
                    "machines.admin.remove.still_there",
                    name = name.clone(),
                    machine = machine.clone()
                ),
                Some(
                    BannerBlock::new(
                        BannerVariant::Warning,
                        dbflux_i18n::t!(
                            "machines.admin.refused.store_locked_title",
                            machine = machine.clone()
                        ),
                    )
                    .id("remove-remote-profile-locked")
                    .with_icon(
                        Icon::new(AppIcon::Lock)
                            .size(Heights::ICON_SM)
                            .color(warning),
                    )
                    .with_body(dbflux_i18n::t!("machines.admin.remove.store_locked_body"))
                    .into_any_element(),
                ),
            ),
            AdminRefusal::AuditUnavailable { message } => (
                dbflux_i18n::t!(
                    "machines.admin.remove.still_there",
                    name = name.clone(),
                    machine = machine.clone()
                ),
                Some(
                    BannerBlock::new(
                        BannerVariant::Danger,
                        dbflux_i18n::t!("machines.admin.remove.audit_title"),
                    )
                    .id("remove-remote-profile-audit")
                    .with_icon(
                        Icon::new(AppIcon::TriangleAlert)
                            .size(Heights::ICON_SM)
                            .color(danger),
                    )
                    .with_body(dbflux_i18n::t!(
                        "machines.admin.remove.audit_body",
                        machine = machine.clone()
                    ))
                    .with_pre(message.clone())
                    .into_any_element(),
                ),
            ),
            AdminRefusal::Unreachable { detail } => (
                dbflux_i18n::t!(
                    "machines.admin.remove.unreachable_lead",
                    name = name.clone()
                ),
                Some(
                    BannerBlock::new(
                        BannerVariant::Danger,
                        dbflux_i18n::t!(
                            "machines.admin.refused.unreachable_title",
                            machine = machine.clone()
                        ),
                    )
                    .id("remove-remote-profile-unreachable")
                    .with_icon(
                        Icon::new(AppIcon::TriangleAlert)
                            .size(Heights::ICON_SM)
                            .color(danger),
                    )
                    .with_body(dbflux_i18n::t!("machines.admin.remove.unreachable_body"))
                    .with_pre(detail.clone())
                    .into_any_element(),
                ),
            ),
            AdminRefusal::UnknownProfile => (
                dbflux_i18n::t!(
                    "machines.admin.remove.gone",
                    name = name.clone(),
                    machine = machine.clone()
                ),
                None,
            ),
            other => (
                dbflux_i18n::t!(
                    "machines.admin.remove.still_there",
                    name = name.clone(),
                    machine = machine.clone()
                ),
                Some(
                    BannerBlock::new(
                        BannerVariant::Danger,
                        dbflux_i18n::t!("machines.admin.refused.other_title"),
                    )
                    .id("remove-remote-profile-other")
                    .with_icon(
                        Icon::new(AppIcon::TriangleAlert)
                            .size(Heights::ICON_SM)
                            .color(danger),
                    )
                    .with_pre(refusal_detail(other))
                    .into_any_element(),
                ),
            ),
        };

        let mut body = div()
            .flex()
            .flex_col()
            .gap(ModalMetrics::BODY_GAP)
            .child(modal_lead(lead, cx));
        for line in self.pending_lines(refusal, cx) {
            body = body.child(line);
        }
        if let Some(banner) = banner {
            body = body.child(banner);
        }
        if matches!(refusal, AdminRefusal::ApprovalsPending { .. }) {
            body = body.child(modal_hint(
                dbflux_i18n::t!("machines.admin.remove.pending_hint"),
                cx,
            ));
        }
        if matches!(refusal, AdminRefusal::Unreachable { .. }) {
            body = body.child(modal_hint(
                dbflux_i18n::t!("machines.admin.remove.unreachable_hint"),
                cx,
            ));
        }
        body
    }

    /// The label and icon of the refused dialog's main button.
    fn follow_up(&self, target: &AdminTarget) -> (String, AppIcon) {
        match &self.phase {
            Phase::Refused(AdminRefusal::ApprovalsPending { .. }) => (
                dbflux_i18n::t!(
                    "machines.admin.remove.open_approvals",
                    machine = target.machine_name.clone()
                ),
                AppIcon::Shield,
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
        let body = match (&self.phase, &self.impact) {
            (Phase::Confirm, Some(impact)) => self.confirmation(&target, impact, cx),
            (Phase::InProgress, _) => self.in_progress(&target, cx),
            (Phase::Refused(refusal), _) => self.refused_body(&target, &refusal.clone(), cx),
            _ => div().child(modal_lead(dbflux_i18n::t!("machines.admin.loading"), cx)),
        };

        let cancel_label = if matches!(self.phase, Phase::Confirm | Phase::Loading) {
            dbflux_i18n::t!("machines.admin.cancel")
        } else {
            dbflux_i18n::t!("machines.admin.close")
        };
        let mut footer = div()
            .flex()
            .items_center()
            .gap(ModalMetrics::FOOTER_GAP)
            .child(
                Button::new("remove-remote-profile-cancel", cancel_label)
                    .when_some(escape_hint(cx), Button::kbd)
                    .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.cancel(cx))),
            );
        footer = if refused {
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
                    dbflux_i18n::t!("machines.admin.remove.confirm"),
                )
                .danger()
                .icon(AppIcon::Trash2)
                .when_some(execute_hint(cx), Button::kbd)
                .disabled(!self.can_confirm(cx))
                .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.confirm(cx))),
            )
        };

        let needs_a_step = matches!(
            self.phase,
            Phase::Refused(
                AdminRefusal::ApprovalsPending { .. }
                    | AdminRefusal::StoreLocked
                    | AdminRefusal::StoreNotInitialized
            )
        );
        let title = match &self.phase {
            Phase::Refused(_) => dbflux_i18n::t!(
                "machines.admin.remove.failed_title",
                name = target.name.clone()
            ),
            Phase::InProgress => dbflux_i18n::t!(
                "machines.admin.remove.progress_heading",
                name = target.name.clone()
            ),
            _ => dbflux_i18n::t!(
                "machines.admin.remove.title",
                name = target.name.clone(),
                machine = target.machine_name.clone()
            ),
        };

        Modal::new(title)
            .id("remove-remote-profile-dialog")
            .body(body)
            .footer(footer)
            .icon(if refused {
                AppIcon::TriangleAlert
            } else {
                AppIcon::Trash2
            })
            .when(needs_a_step, |modal| {
                modal
                    .icon_color(cx.theme().warning)
                    .child(modal_warning_edge(cx))
            })
            .variant(if needs_a_step {
                ModalVariant::Default
            } else {
                ModalVariant::Danger
            })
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
                    entity.update(cx, |this, cx| this.confirm(cx)).ok();
                }
            })
            .into_any_element()
    }
}
