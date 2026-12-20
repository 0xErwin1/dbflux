//! Drawing of the replacement dialog (12), one function per state.

use dbflux_components::controls::{Button, Input, is_activation_key};
use dbflux_components::icons::AppIcon;
use dbflux_components::modals::{
    Modal, ModalVariant, modal_field, modal_hint, modal_lead, modal_warning_edge,
};
use dbflux_components::primitives::{BannerBlock, BannerVariant, Icon, Text};
use dbflux_components::tokens::{ChromeColors, Heights, ModalMetrics, Spacing};
use dbflux_ipc::daemon_socket::{ProfileImpact, SecretKind};
use dbflux_machine_link::{AdminRefusal, ShapeProblem};
use gpui::prelude::*;
use gpui::{ClickEvent, Context, Div, KeyDownEvent, SharedString, Window, div, px};
use gpui_component::ActiveTheme;
use gpui_component::input::{Textarea, TextareaState};

use super::replace::{Phase, ReplaceRemoteSecretDialog};
use super::shared::{
    AdminTarget, Callout, bound_agents_text, code_callout, effect_line, names_sentence,
    replace_pending_title, section_label,
};
use crate::machines::{escape_hint, execute_hint};

const DIALOG_WIDTH: f32 = 600.0;

pub(super) fn kind_short_key(kind: SecretKind) -> &'static str {
    match kind {
        SecretKind::DatabasePassword => "machines.admin.kind.database_password.short",
        SecretKind::TunnelPassword => "machines.admin.kind.tunnel_password.short",
        SecretKind::TunnelPrivateKey => "machines.admin.kind.tunnel_private_key.short",
        SecretKind::ProxyPassword => "machines.admin.kind.proxy_password.short",
        SecretKind::TlsClientCertificate => "machines.admin.kind.tls_client_certificate.short",
    }
}

fn kind_title_key(kind: SecretKind) -> &'static str {
    match kind {
        SecretKind::DatabasePassword => "machines.admin.kind.database_password.title",
        SecretKind::TunnelPassword => "machines.admin.kind.tunnel_password.title",
        SecretKind::TunnelPrivateKey => "machines.admin.kind.tunnel_private_key.title",
        SecretKind::ProxyPassword => "machines.admin.kind.proxy_password.title",
        SecretKind::TlsClientCertificate => "machines.admin.kind.tls_client_certificate.title",
    }
}

fn kind_id(kind: SecretKind) -> String {
    format!(
        "replace-remote-secret-kind-{}",
        kind.wire_name().replace('_', "-")
    )
}

fn kind_status_id(kind: SecretKind) -> String {
    format!(
        "replace-remote-secret-status-{}",
        kind.wire_name().replace('_', "-")
    )
}

fn kind_icon(kind: SecretKind) -> AppIcon {
    match kind {
        SecretKind::DatabasePassword => AppIcon::Database,
        SecretKind::TunnelPassword => AppIcon::Terminal,
        SecretKind::TunnelPrivateKey => AppIcon::KeyRound,
        SecretKind::ProxyPassword => AppIcon::ArrowLeftRight,
        SecretKind::TlsClientCertificate => AppIcon::File,
    }
}

fn shape_message(problem: ShapeProblem) -> String {
    dbflux_i18n::t!(match problem {
        ShapeProblem::Empty => "machines.admin.replace.shape.empty",
        ShapeProblem::NotACertificate => "machines.admin.replace.shape.certificate",
        ShapeProblem::NotATlsKey => "machines.admin.replace.shape.tls_key",
        ShapeProblem::NotAPrivateKey => "machines.admin.replace.shape.private_key",
        ShapeProblem::MissingKey => "machines.admin.replace.shape.missing_key",
        ShapeProblem::EmptyPassphrase => "machines.admin.replace.shape.passphrase",
    })
}

impl ReplaceRemoteSecretDialog {
    /// One boxed row per secret a connection can carry: those it carries are
    /// picked from, the rest say they are not set. The badge on the right says
    /// whether a value is stored; a stored value is never shown.
    fn kind_rows(&self, impact: &ProfileImpact, cx: &mut Context<Self>) -> Div {
        let theme = cx.theme();
        let (success, muted, line, wash, tint) = (
            theme.success,
            theme.muted_foreground,
            theme.border,
            theme.list_active,
            ChromeColors::tint(theme),
        );
        let mut rows = div().flex().flex_col().border_1().border_color(line);
        for kind in SecretKind::ALL {
            let slot = impact.secrets.iter().find(|slot| slot.kind == kind);
            let carried = slot.is_some();
            let selected = self.selected == Some(kind);
            let (status, stored) = match slot.and_then(|slot| slot.stored) {
                Some(true) => (dbflux_i18n::t!("machines.admin.replace.stored"), true),
                Some(false) => (dbflux_i18n::t!("machines.admin.replace.not_stored"), false),
                None if carried => (
                    dbflux_i18n::t!("machines.admin.replace.unknown_stored"),
                    false,
                ),
                None => (dbflux_i18n::t!("machines.admin.replace.not_set"), false),
            };
            let detail = slot
                .and_then(|slot| slot.detail.clone())
                .unwrap_or_else(|| dbflux_i18n::t!("machines.admin.replace.absent"));
            let title = dbflux_i18n::t!(kind_title_key(kind));
            let badge = div()
                .id(SharedString::from(kind_status_id(kind)))
                .flex_shrink_0()
                .flex()
                .items_center()
                .gap(Spacing::XS)
                .text_size(ModalMetrics::FIELD_LABEL_FONT)
                .text_color(if stored { success } else { muted })
                .when(stored, |badge| {
                    badge.child(
                        Icon::new(AppIcon::Check)
                            .size(Heights::ICON_SM)
                            .color(success),
                    )
                })
                .child(status);
            let mut row = div()
                .id(SharedString::from(kind_id(kind)))
                .flex()
                .items_center()
                .gap(Spacing::SM)
                .px(Spacing::SM)
                .py(Spacing::XS)
                .border_l_2()
                .border_color(if selected {
                    tint
                } else {
                    gpui::transparent_black()
                })
                .when(selected, |row| row.bg(wash))
                .child(
                    Icon::new(kind_icon(kind))
                        .size(Heights::ICON_SM)
                        .color(if carried { muted } else { muted.opacity(0.5) }),
                )
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .flex()
                        .flex_col()
                        .child(Text::body(title).font_weight(gpui::FontWeight::SEMIBOLD))
                        .child(
                            div()
                                .text_size(ModalMetrics::FIELD_LABEL_FONT)
                                .text_color(muted)
                                .child(detail),
                        ),
                )
                .child(badge);
            row = if let Some(handle) = self.kind_focus(kind) {
                row.track_focus(handle)
                    .tab_stop(true)
                    .cursor_pointer()
                    .on_click(cx.listener(move |this, _: &ClickEvent, window, cx| {
                        this.select(kind, window, cx)
                    }))
                    .on_key_down(cx.listener(move |this, event: &KeyDownEvent, window, cx| {
                        if is_activation_key(&event.keystroke) {
                            cx.stop_propagation();
                            this.select(kind, window, cx);
                        }
                    }))
            } else {
                row.opacity(0.6)
            };
            rows = rows.child(row);
        }
        rows
    }

    /// The eye button of a hidden value: shows it, or hides it again.
    fn reveal_button(&self, id: &'static str, cx: &mut Context<Self>) -> Button {
        Button::new(
            id,
            if self.revealed {
                dbflux_i18n::t!("machines.admin.replace.hide")
            } else {
                dbflux_i18n::t!("machines.admin.replace.show")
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
        .on_click(cx.listener(|this, _: &ClickEvent, window, cx| this.toggle_reveal(window, cx)))
    }

    fn secret_input(
        &self,
        id: &'static str,
        reveal_id: &'static str,
        label_key: &str,
        state: &gpui::Entity<dbflux_components::controls::InputState>,
        cx: &mut Context<Self>,
    ) -> Div {
        let label = dbflux_i18n::t!(label_key);
        let reveal = self.reveal_button(reveal_id, cx);
        modal_field(
            label.clone(),
            Input::new(state)
                .id(id)
                .aria_label(label)
                .secret(true)
                .suffix(reveal)
                .w_full(),
            cx,
        )
    }

    /// A block of PEM text; redacted, so the element tree never holds it.
    fn secret_block(
        &self,
        id: &'static str,
        label_key: &str,
        state: &gpui::Entity<TextareaState>,
        cx: &mut Context<Self>,
    ) -> Div {
        let label = dbflux_i18n::t!(label_key);
        modal_field(
            label,
            div()
                .id(id)
                .w_full()
                .child(Textarea::new(state).redacted(true).w_full()),
            cx,
        )
    }

    /// The input of the picked kind, with the shape problem this computer
    /// found under it.
    fn value_fields(&self, kind: SecretKind, cx: &mut Context<Self>) -> Div {
        let mut fields = div().flex().flex_col().gap(ModalMetrics::BODY_GAP);
        match kind {
            SecretKind::DatabasePassword
            | SecretKind::TunnelPassword
            | SecretKind::ProxyPassword => {
                fields = fields.child(self.secret_input(
                    "replace-remote-secret-value",
                    "replace-remote-secret-reveal",
                    "machines.admin.replace.new_password",
                    &self.line,
                    cx,
                ));
            }
            SecretKind::TunnelPrivateKey => {
                fields = fields
                    .child(self.secret_block(
                        "replace-remote-secret-block",
                        "machines.admin.replace.new_key",
                        &self.block,
                        cx,
                    ))
                    .child(self.secret_input(
                        "replace-remote-secret-passphrase",
                        "replace-remote-secret-passphrase-reveal",
                        "machines.admin.replace.new_passphrase",
                        &self.passphrase,
                        cx,
                    ));
            }
            SecretKind::TlsClientCertificate => {
                fields = fields
                    .child(self.secret_block(
                        "replace-remote-secret-block",
                        "machines.admin.replace.new_certificate",
                        &self.block,
                        cx,
                    ))
                    .child(self.secret_block(
                        "replace-remote-secret-second-block",
                        "machines.admin.replace.new_tls_key",
                        &self.second_block,
                        cx,
                    ));
            }
        }
        if let Some(problem) = self.shape {
            let danger = cx.theme().danger;
            fields = fields.child(
                BannerBlock::new(
                    BannerVariant::Danger,
                    dbflux_i18n::t!("machines.admin.replace.shape.title"),
                )
                .id("replace-remote-secret-shape")
                .with_icon(
                    Icon::new(AppIcon::TriangleAlert)
                        .size(Heights::ICON_SM)
                        .color(danger),
                )
                .with_body(shape_message(problem)),
            );
        }
        fields
    }

    fn affects(&self, target: &AdminTarget, impact: &ProfileImpact, cx: &mut Context<Self>) -> Div {
        let theme = cx.theme();
        let (warning, muted) = (theme.warning, theme.muted_foreground);
        let pending = impact.pending_approvals.len();
        let agents = impact.bound_agents.len();
        let mut tools: Vec<String> = Vec::new();
        for item in &impact.pending_approvals {
            if !tools.contains(&item.tool_id) {
                tools.push(item.tool_id.clone());
            }
        }
        let mut section = div()
            .flex()
            .flex_col()
            .gap(Spacing::SM)
            .child(section_label("machines.admin.affects_title"));
        section = section.child(if pending == 0 {
            div()
                .id("replace-remote-secret-no-pending")
                .child(effect_line(
                    AppIcon::Check,
                    theme.success,
                    dbflux_i18n::t!("machines.admin.replace.no_pending_title"),
                    dbflux_i18n::t!("machines.admin.replace.no_pending_body"),
                    cx,
                ))
        } else {
            div().id("replace-remote-secret-pending").child(effect_line(
                AppIcon::Clock,
                warning,
                replace_pending_title(pending),
                dbflux_i18n::t!(
                    "machines.admin.replace.pending_body",
                    tools = names_sentence(&tools),
                    name = target.name.clone()
                ),
                cx,
            ))
        });
        if agents > 0 {
            section = section.child(effect_line(
                AppIcon::KeyRound,
                muted,
                dbflux_i18n::t!("machines.admin.replace.agents_title", count = agents),
                dbflux_i18n::t!(
                    "machines.admin.replace.agents_body",
                    agents = bound_agents_text(&impact.bound_agents)
                ),
                cx,
            ));
        }
        section.child(effect_line(
            AppIcon::FingerprintPattern,
            muted,
            dbflux_i18n::t!("machines.admin.replace.audited_title"),
            dbflux_i18n::t!("machines.admin.replace.audited_body"),
            cx,
        ))
    }

    /// What the replacement does not do: the server is not touched.
    fn not_the_server(&self, cx: &mut Context<Self>) -> BannerBlock {
        let warning = cx.theme().warning;
        BannerBlock::new(
            BannerVariant::Warning,
            dbflux_i18n::t!("machines.admin.replace.not_the_server_title"),
        )
        .id("replace-remote-secret-not-the-server")
        .with_icon(
            Icon::new(AppIcon::TriangleAlert)
                .size(Heights::ICON_SM)
                .color(warning),
        )
        .with_body(dbflux_i18n::t!(
            "machines.admin.replace.not_the_server_body"
        ))
    }

    fn pick_body(
        &self,
        target: &AdminTarget,
        impact: &ProfileImpact,
        cx: &mut Context<Self>,
    ) -> Div {
        let mut body = div()
            .flex()
            .flex_col()
            .gap(ModalMetrics::BODY_GAP)
            .child(modal_lead(
                dbflux_i18n::t!(
                    "machines.admin.replace.lead",
                    name = target.name.clone(),
                    machine = target.machine_name.clone()
                ),
                cx,
            ))
            .child(self.kind_rows(impact, cx));
        if let Some(kind) = self.selected {
            body = body.child(self.value_fields(kind, cx));
        } else {
            body = body.child(modal_hint(
                dbflux_i18n::t!("machines.admin.replace.nothing_to_replace"),
                cx,
            ));
        }
        body.child(self.affects(target, impact, cx))
            .child(self.not_the_server(cx))
    }

    fn in_progress(&self, target: &AdminTarget, masked: usize, cx: &mut Context<Self>) -> Div {
        let kind = self
            .selected
            .map_or_else(String::new, |kind| dbflux_i18n::t!(kind_short_key(kind)));
        div()
            .flex()
            .flex_col()
            .gap(ModalMetrics::BODY_GAP)
            .child(modal_lead(
                dbflux_i18n::t!(
                    "machines.admin.replace.progress_title",
                    kind = kind,
                    machine = target.machine_name.clone()
                ),
                cx,
            ))
            .child(Text::body("•".repeat(masked)))
            .child(modal_hint(
                dbflux_i18n::t!(
                    "machines.admin.replace.progress_body",
                    machine = target.machine_name.clone()
                ),
                cx,
            ))
            .child(modal_hint(
                dbflux_i18n::t!("machines.admin.replace.progress_note"),
                cx,
            ))
    }

    fn refused_body(
        &self,
        target: &AdminTarget,
        refusal: &AdminRefusal,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> Div {
        let machine = target.machine_name.clone();
        let theme = cx.theme();
        let danger = theme.danger;
        let dropped = dbflux_i18n::t!("machines.admin.replace.dropped");
        let (lead, banner) = match refusal {
            AdminRefusal::StoreLocked | AdminRefusal::StoreNotInitialized => (
                dropped,
                Some(code_callout(
                    Callout {
                        id: "replace-remote-secret-locked",
                        variant: BannerVariant::Warning,
                        title: dbflux_i18n::t!(
                            "machines.admin.refused.store_locked_title",
                            machine = machine.clone()
                        ),
                        body: dbflux_i18n::t!("machines.admin.replace.store_locked_body"),
                        code: "secrets_locked",
                        detail: None,
                    },
                    window,
                    cx,
                )),
            ),
            AdminRefusal::AuditUnavailable { message } => (
                dropped,
                Some(code_callout(
                    Callout {
                        id: "replace-remote-secret-audit",
                        variant: BannerVariant::Danger,
                        title: dbflux_i18n::t!("machines.admin.replace.audit_title"),
                        body: dbflux_i18n::t!(
                            "machines.admin.replace.audit_body",
                            machine = machine.clone()
                        ),
                        code: "audit_unavailable",
                        detail: Some(message.clone()),
                    },
                    window,
                    cx,
                )),
            ),
            AdminRefusal::Unreachable { detail } => (
                dbflux_i18n::t!("machines.admin.replace.unreachable_lead"),
                Some(
                    BannerBlock::new(
                        BannerVariant::Danger,
                        dbflux_i18n::t!(
                            "machines.admin.refused.unreachable_title",
                            machine = machine.clone()
                        ),
                    )
                    .id("replace-remote-secret-unreachable")
                    .with_icon(
                        Icon::new(AppIcon::TriangleAlert)
                            .size(Heights::ICON_SM)
                            .color(danger),
                    )
                    .with_body(dbflux_i18n::t!("machines.admin.replace.unreachable_body"))
                    .with_pre(detail.clone())
                    .into_any_element(),
                ),
            ),
            other => (
                dropped,
                Some(
                    BannerBlock::new(
                        BannerVariant::Danger,
                        dbflux_i18n::t!("machines.admin.refused.other_title"),
                    )
                    .id("replace-remote-secret-other")
                    .with_icon(
                        Icon::new(AppIcon::TriangleAlert)
                            .size(Heights::ICON_SM)
                            .color(danger),
                    )
                    .with_pre(match other {
                        AdminRefusal::Other { code, message } => format!("{code}: {message}"),
                        AdminRefusal::InvalidValue { message } => message.clone(),
                        AdminRefusal::NotCarried => {
                            dbflux_i18n::t!("machines.admin.refused.not_carried")
                        }
                        AdminRefusal::NotSupported => {
                            dbflux_i18n::t!("machines.admin.refused.not_supported")
                        }
                        AdminRefusal::UnknownProfile => {
                            dbflux_i18n::t!("machines.admin.refused.gone")
                        }
                        _ => String::new(),
                    })
                    .into_any_element(),
                ),
            ),
        };
        let mut body = div()
            .flex()
            .flex_col()
            .gap(ModalMetrics::BODY_GAP)
            .child(modal_lead(lead, cx));
        if let Some(banner) = banner {
            body = body.child(banner);
        }
        if matches!(refusal, AdminRefusal::Unreachable { .. }) {
            body = body.child(modal_hint(
                dbflux_i18n::t!("machines.admin.replace.unreachable_hint"),
                cx,
            ));
        }
        body
    }

    pub(super) fn follow_up(&self, target: &AdminTarget) -> (String, AppIcon) {
        match &self.phase {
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
                dbflux_i18n::t!("machines.admin.replace.enter_again"),
                AppIcon::KeyRound,
            ),
        }
    }
}

impl Render for ReplaceRemoteSecretDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let Some(target) = self.target.clone().filter(|_| self.visible) else {
            return div().into_any_element();
        };
        self.focus.apply_pending(window, cx);

        let refused = matches!(self.phase, Phase::Refused(_));
        let picking = self.phase == Phase::Pick;
        let body = match (&self.phase, &self.impact) {
            (Phase::Pick, Some(impact)) => self.pick_body(&target, impact, cx),
            (Phase::InProgress { masked }, _) => self.in_progress(&target, *masked, cx),
            (Phase::Refused(refusal), _) => {
                self.refused_body(&target, &refusal.clone(), window, cx)
            }
            _ => div().child(modal_lead(dbflux_i18n::t!("machines.admin.loading"), cx)),
        };

        let mut footer = div()
            .flex()
            .items_center()
            .gap(ModalMetrics::FOOTER_GAP)
            .child(
                Button::new(
                    "replace-remote-secret-cancel",
                    if picking || matches!(self.phase, Phase::Loading) {
                        dbflux_i18n::t!("machines.admin.cancel")
                    } else {
                        dbflux_i18n::t!("machines.admin.close")
                    },
                )
                .when_some(escape_hint(cx), Button::kbd)
                .on_click(cx.listener(|this, _: &ClickEvent, window, cx| this.cancel(window, cx))),
            );
        footer = if refused {
            let (label, icon) = self.follow_up(&target);
            footer.child(
                Button::new("replace-remote-secret-follow-up", label)
                    .primary()
                    .icon(icon)
                    .on_click(cx.listener(|this, _: &ClickEvent, window, cx| {
                        this.retry_or_follow_up(window, cx)
                    })),
            )
        } else if matches!(self.phase, Phase::InProgress { .. }) {
            footer.child(
                Button::new(
                    "replace-remote-secret-confirm",
                    dbflux_i18n::t!("machines.admin.replace.replacing"),
                )
                .primary()
                .disabled(true),
            )
        } else {
            footer.child(
                Button::new(
                    "replace-remote-secret-confirm",
                    dbflux_i18n::t!("machines.admin.replace.confirm"),
                )
                .primary()
                .icon(AppIcon::KeyRound)
                .when_some(execute_hint(cx), Button::kbd)
                .disabled(!self.can_submit(cx))
                .on_click(cx.listener(|this, _: &ClickEvent, window, cx| this.submit(window, cx))),
            )
        };

        let kind = self
            .selected
            .map_or_else(String::new, |kind| dbflux_i18n::t!(kind_short_key(kind)));
        let title = match &self.phase {
            Phase::Refused(_) => dbflux_i18n::t!(
                "machines.admin.replace.failed_title",
                kind = kind,
                name = target.name.clone()
            ),
            Phase::InProgress { .. } => dbflux_i18n::t!(
                "machines.admin.replace.progress_heading",
                kind = kind,
                name = target.name.clone()
            ),
            _ => dbflux_i18n::t!("machines.admin.replace.title", name = target.name.clone()),
        };

        let locked = matches!(
            self.phase,
            Phase::Refused(AdminRefusal::StoreLocked | AdminRefusal::StoreNotInitialized)
        );
        Modal::new(title)
            .id("replace-remote-secret-dialog")
            .body(body)
            .footer(footer)
            .icon(if refused {
                AppIcon::TriangleAlert
            } else {
                AppIcon::KeyRound
            })
            .when(locked, |modal| {
                modal
                    .icon_color(cx.theme().warning)
                    .child(modal_warning_edge(cx))
            })
            .variant(ModalVariant::Default)
            .width(px(DIALOG_WIDTH))
            .focus_handle(self.focus.handle())
            .on_close({
                let entity = cx.entity().downgrade();
                move |window, cx| {
                    entity.update(cx, |this, cx| this.cancel(window, cx)).ok();
                }
            })
            .on_confirm({
                let entity = cx.entity().downgrade();
                move |window, cx| {
                    entity.update(cx, |this, cx| this.submit(window, cx)).ok();
                }
            })
            .into_any_element()
    }
}
