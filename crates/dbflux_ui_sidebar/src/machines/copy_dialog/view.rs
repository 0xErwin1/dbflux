//! Drawing of the copy dialog (03): the destination list, the name, what
//! travels and what stays, and the box that says whether the copy can go.

use dbflux_components::controls::{Button, Input};
use dbflux_components::icons::AppIcon;
use dbflux_components::modals::{Modal, ModalVariant, modal_field, modal_hint};
use dbflux_components::primitives::{BannerBlock, BannerVariant, Icon, Spinner, Text};
use dbflux_components::tokens::{ChromeColors, Heights, ModalMetrics, ShellMetrics, Spacing, ui};
use dbflux_machine_link::{BastionLine, CopyPreview, DriverGap, ProfileLine, TlsLine};
use gpui::prelude::*;
use gpui::{
    AnyElement, ClickEvent, Context, Div, FocusHandle, FontWeight, Hsla, KeyDownEvent,
    ScrollHandle, SharedString, StyledText, TextRun, Window, div, px,
};
use gpui_component::ActiveTheme;
use gpui_component::scroll::ScrollableElement as _;

use super::destination::Destination;
use super::refusal_text::refusal_text;
use super::{CopyConnectionDialog, Load, Loaded, Refusal};
use crate::machines::model::RowTone;
use crate::machines::{escape_hint, execute_hint};

const DIALOG_WIDTH: f32 = 800.0;

/// `name · driver version · environment`; the version and the environment
/// are left out when unknown.
pub(super) fn profile_text(profile: &ProfileLine) -> String {
    let mut text = format!("{} · {}", profile.name, profile.driver_label);
    if let Some(version) = &profile.server_version {
        text.push(' ');
        text.push_str(version);
    }
    if let Some(environment) = profile
        .environment
        .as_deref()
        .and_then(dbflux_core::ConnectionEnvironment::from_id)
    {
        text.push_str(" · ");
        text.push_str(&dbflux_components::primitives::environment_label(
            environment,
        ));
    }
    text
}

fn tone_color(tone: RowTone, cx: &gpui::App) -> Hsla {
    let theme = cx.theme();
    match tone {
        RowTone::Connected => theme.success,
        RowTone::Warning => theme.warning,
        RowTone::Danger => theme.danger,
        RowTone::Busy | RowTone::Idle => theme.muted_foreground,
    }
}

/// One row of the travels and stays lists: a glyph, the title in a column of
/// its own, and what it says in the editor's face.
fn info_line(
    icon: AppIcon,
    color: Hsla,
    title: String,
    text: String,
    cx: &gpui::App,
) -> AnyElement {
    let theme = cx.theme();
    div()
        .flex()
        .items_start()
        .gap(Spacing::SM)
        .child(
            div()
                .flex_none()
                .mt(px(1.0))
                .child(Icon::new(icon).size(Heights::ICON_SM).color(color)),
        )
        .child(
            div()
                .flex_none()
                .w(ui(168.0))
                .child(Text::body(title).color(theme.foreground)),
        )
        .child(
            div()
                .flex_1()
                .min_w_0()
                .font_family(dbflux_components::fonts::editor_family(cx))
                .text_size(ModalMetrics::FIELD_LABEL_FONT)
                .text_color(theme.muted_foreground)
                .child(text),
        )
        .into_any_element()
}

/// A sentence whose first part is set in the strong weight, the way a
/// refusal names its subject before it says why.
pub(super) fn lead_sentence(
    lead: &str,
    rest: &str,
    family: Option<SharedString>,
    window: &Window,
    cx: &gpui::App,
) -> StyledText {
    let theme = cx.theme();
    let text = format!("{lead} {rest}");
    let mut base = window.text_style().font();
    if let Some(family) = family {
        base.family = family;
    }
    let mut strong = base.clone();
    strong.weight = FontWeight::SEMIBOLD;
    let run = |len: usize, font: &gpui::Font, color: Hsla| TextRun {
        len,
        font: font.clone(),
        color,
        background_color: None,
        underline: None,
        strikethrough: None,
    };
    let runs = vec![
        run(lead.len(), &strong, theme.foreground),
        run(text.len() - lead.len(), &base, theme.muted_foreground),
    ];
    StyledText::new(text).with_runs(runs)
}

fn section(key: &str, cx: &gpui::App) -> Div {
    div().child(
        Text::label(dbflux_i18n::t!(key))
            .font_size(ShellMetrics::SECTION_LABEL_FONT)
            .color(cx.theme().muted_foreground),
    )
}

/// What the ready box promises: the machine checks the paths it was given
/// only when the copy arrives.
fn ready_body(preview: &CopyPreview, machine: &str) -> String {
    let own_files = preview
        .files
        .iter()
        .filter(|file| file.server_path.is_some())
        .count();
    match own_files {
        0 => dbflux_i18n::t!("machines.copy.ready_body"),
        1 => dbflux_i18n::t!("machines.copy.ready_body_path", machine = machine),
        _ => dbflux_i18n::t!("machines.copy.ready_body_paths", machine = machine),
    }
}

impl CopyConnectionDialog {
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn destination_row(
        &mut self,
        destination: &Destination,
        selected: bool,
        first: bool,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let theme = cx.theme();
        let (foreground, muted, border, accent) = (
            theme.foreground,
            theme.muted_foreground,
            theme.border,
            ChromeColors::tint(theme),
        );
        let color = tone_color(destination.tone, cx);
        let id = destination.id.clone();
        let element_id = SharedString::from(format!("copy-machine-dest-{id}"));
        let focus = self.row_focus(&id, cx);
        let selectable = destination.selectable;

        let badge = div()
            .flex()
            .items_center()
            .gap(Spacing::XS)
            .text_size(ModalMetrics::FIELD_LABEL_FONT)
            .text_color(color)
            .when(destination.ready, |badge| {
                badge.child(div().size(ui(6.0)).rounded_full().bg(color))
            })
            .when_some(destination.icon, |badge, icon| {
                badge.child(Icon::new(icon).size(Heights::ICON_SM).color(color))
            })
            .child(destination.badge.clone());

        let action = destination.action.map(|action| {
            let machine_id = id.clone();
            Button::new(
                SharedString::from(format!("copy-machine-dest-{}-{}", action.id(), id)),
                dbflux_i18n::t!(action.label_key()),
            )
            .inline()
            .icon(action.machine_action().icon())
            .on_click(cx.listener(move |this, _: &ClickEvent, _, cx| {
                this.run_destination_action(&machine_id, action, cx);
            }))
        });

        let select_id = id.clone();
        let key_id = id.clone();
        let head = div()
            .flex()
            .items_center()
            .gap(Spacing::SM)
            .child(
                Icon::new(AppIcon::Server)
                    .size(Heights::ICON_SM)
                    .color(muted),
            )
            .child(
                Text::body(destination.name.clone())
                    .font_weight(FontWeight::MEDIUM)
                    .color(foreground),
            )
            .child(
                div()
                    .font_family(dbflux_components::fonts::editor_family(cx))
                    .text_size(ModalMetrics::FIELD_LABEL_FONT)
                    .text_color(muted)
                    .child(destination.address.clone()),
            )
            .child(div().flex_1())
            .child(badge)
            .when(selected, |head| {
                head.child(
                    Icon::new(AppIcon::Check)
                        .size(Heights::ICON_SM)
                        .color(accent),
                )
            });
        let detail = (destination.reason.is_some() || action.is_some()).then(|| {
            div()
                .flex()
                .items_center()
                .gap(Spacing::SM)
                .pl(Spacing::LG)
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .font_family(dbflux_components::fonts::editor_family(cx))
                        .text_size(ModalMetrics::FIELD_LABEL_FONT)
                        .text_color(muted)
                        .children(destination.reason.clone()),
                )
                .children(action)
        });

        div()
            .id(element_id)
            .flex()
            .flex_col()
            .gap(Spacing::XS)
            .px(Spacing::SM)
            .py(Spacing::XS)
            .when(!first, |row| row.border_t_1().border_color(border))
            .border_l_2()
            .border_color(if selected {
                accent
            } else {
                gpui::transparent_black()
            })
            .when(selected, |row| row.bg(accent.opacity(0.12)))
            .when(!selectable, |row| row.opacity(0.9))
            .when(selectable, |row| {
                row.cursor_pointer()
                    .track_focus(&focus.tab_index(0).tab_stop(true))
                    .on_click(cx.listener(move |this, _: &ClickEvent, _, cx| {
                        this.select(&select_id, cx);
                    }))
                    .on_key_down(cx.listener(
                        move |this, event: &KeyDownEvent, _: &mut Window, cx| {
                            if event.keystroke.key == "space" {
                                this.select(&key_id, cx);
                                cx.stop_propagation();
                            }
                        },
                    ))
            })
            .child(head)
            .children(detail)
            .into_any_element()
    }

    /// The focus handle of a destination row, kept across renders so the row
    /// is a stop of the dialog's tab order.
    fn row_focus(&mut self, machine_id: &str, cx: &mut Context<Self>) -> FocusHandle {
        self.row_focus
            .entry(machine_id.to_string())
            .or_insert_with(|| cx.focus_handle())
            .clone()
    }

    fn destination_list(&mut self, cx: &mut Context<Self>) -> Div {
        let destinations = self.destinations(cx);
        let selected = self.selected.clone();
        let rows: Vec<AnyElement> = destinations
            .iter()
            .enumerate()
            .map(|(index, destination)| {
                let is_selected = selected.as_deref() == Some(destination.id.as_str());
                self.destination_row(destination, is_selected, index == 0, cx)
            })
            .collect();
        let border = cx.theme().border;
        div()
            .flex()
            .flex_col()
            .gap(Spacing::XS)
            .child(section("machines.copy.destination", cx))
            .when(rows.is_empty(), |list| {
                list.child(modal_hint(dbflux_i18n::t!("machines.copy.no_machines"), cx))
            })
            .when(!rows.is_empty(), |list| {
                list.child(
                    div()
                        .id("copy-machine-destinations")
                        .flex()
                        .flex_col()
                        .border_1()
                        .border_color(border)
                        .children(rows),
                )
            })
    }

    fn name_field(&self, cx: &mut Context<Self>) -> Div {
        div()
            .flex()
            .flex_col()
            .gap(Spacing::XS)
            .child(modal_field(
                dbflux_i18n::t!("machines.copy.name_label"),
                Input::new(&self.name)
                    .id("copy-machine-name")
                    .aria_label(dbflux_i18n::t!("machines.copy.name_label"))
                    .w_full(),
                cx,
            ))
            .child(modal_hint(dbflux_i18n::t!("machines.copy.name_hint"), cx))
    }

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn travels(
        &self,
        preview: &CopyPreview,
        would: bool,
        machine: &str,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> Div {
        let theme = cx.theme();
        let (success, warning) = (theme.success, theme.warning);
        let mut lines: Vec<AnyElement> = Vec::new();

        lines.push(info_line(
            AppIcon::Check,
            success,
            dbflux_i18n::t!("machines.copy.profile_title"),
            profile_text(&preview.profile),
            cx,
        ));

        if !would && let Some(tls) = &preview.tls {
            lines.push(Self::tls_line(tls, &preview.profile.driver_label, cx));
        }
        if preview.password {
            lines.push(info_line(
                AppIcon::Check,
                success,
                dbflux_i18n::t!("machines.copy.password_title"),
                dbflux_i18n::t!("machines.copy.password_line"),
                cx,
            ));
        }
        if !would {
            for file in &preview.files {
                lines.push(self.file_row(file, machine, window, cx));
            }
        }
        if !would && let Some(tunnel) = &preview.tunnel {
            let text = if tunnel.has_secret {
                dbflux_i18n::t!(
                    "machines.copy.tunnel_line_secret",
                    name = tunnel.name.clone(),
                    endpoint = tunnel.endpoint.clone()
                )
            } else {
                dbflux_i18n::t!(
                    "machines.copy.tunnel_line",
                    name = tunnel.name.clone(),
                    endpoint = tunnel.endpoint.clone()
                )
            };
            lines.push(info_line(
                AppIcon::Check,
                success,
                dbflux_i18n::t!("machines.copy.tunnel_title"),
                text,
                cx,
            ));
        }
        if !would && let Some(proxy) = &preview.proxy {
            let text = if proxy.has_credentials {
                dbflux_i18n::t!(
                    "machines.copy.proxy_line_credentials",
                    name = proxy.name.clone()
                )
            } else {
                dbflux_i18n::t!("machines.copy.proxy_line", name = proxy.name.clone())
            };
            lines.push(info_line(
                AppIcon::Check,
                success,
                dbflux_i18n::t!("machines.copy.proxy_title"),
                text,
                cx,
            ));
        }
        if !would && let Some(bastion) = &preview.bastion {
            let (text, icon, color) = match bastion {
                BastionLine::Pinned { fingerprint } => (
                    dbflux_i18n::t!(
                        "machines.copy.bastion_pinned",
                        fingerprint = fingerprint.clone()
                    ),
                    AppIcon::Check,
                    success,
                ),
                BastionLine::NotRecorded => (
                    dbflux_i18n::t!("machines.copy.bastion_missing"),
                    AppIcon::TriangleAlert,
                    warning,
                ),
            };
            lines.push(info_line(
                icon,
                color,
                dbflux_i18n::t!("machines.copy.bastion_title"),
                text,
                cx,
            ));
        }

        div()
            .flex()
            .flex_col()
            .gap(Spacing::SM)
            .child(section(
                if would {
                    "machines.copy.would_travel"
                } else {
                    "machines.copy.travels"
                },
                cx,
            ))
            .children(lines)
    }

    fn tls_line(tls: &TlsLine, driver: &str, cx: &gpui::App) -> AnyElement {
        let theme = cx.theme();
        if tls.verified {
            info_line(
                AppIcon::Check,
                theme.success,
                dbflux_i18n::t!("machines.copy.tls_title"),
                dbflux_i18n::t!(
                    "machines.copy.tls_verified",
                    mode = tls.mode.clone(),
                    driver = driver
                ),
                cx,
            )
        } else {
            info_line(
                AppIcon::TriangleAlert,
                theme.warning,
                dbflux_i18n::t!("machines.copy.tls_title"),
                dbflux_i18n::t!("machines.copy.tls_unverified", mode = tls.mode.clone()),
                cx,
            )
        }
    }

    fn stays(preview: &CopyPreview, cx: &gpui::App) -> Option<Div> {
        if preview.hooks == 0 && preview.lua == 0 {
            return None;
        }
        let warning = cx.theme().warning;
        let mut lines = Vec::new();
        let hooks = preview.hooks.saturating_sub(preview.lua);
        if hooks > 0 {
            let key = if hooks == 1 {
                "machines.copy.hooks_one"
            } else {
                "machines.copy.hooks_other"
            };
            lines.push(info_line(
                AppIcon::CircleSlash,
                warning,
                dbflux_i18n::t!("machines.copy.hooks_title"),
                dbflux_i18n::t!(key, count = hooks),
                cx,
            ));
        }
        if preview.lua > 0 {
            let key = if preview.lua == 1 {
                "machines.copy.lua_one"
            } else {
                "machines.copy.lua_other"
            };
            lines.push(info_line(
                AppIcon::CircleSlash,
                warning,
                dbflux_i18n::t!("machines.copy.lua_title"),
                dbflux_i18n::t!(key, count = preview.lua),
                cx,
            ));
        }
        Some(
            div()
                .flex()
                .flex_col()
                .gap(Spacing::SM)
                .child(section("machines.copy.stays", cx))
                .children(lines),
        )
    }

    /// The values that cannot cross the link, each with what it reads from,
    /// and the way to fix them.
    fn blocked(
        &self,
        preview: &CopyPreview,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let theme = cx.theme();
        let danger = theme.danger;
        let title = if preview.refusals.len() == 1 {
            dbflux_i18n::t!("machines.copy.blocked_one")
        } else {
            dbflux_i18n::t!(
                "machines.copy.blocked_other",
                count = preview.refusals.len()
            )
        };
        let reasons: Vec<AnyElement> = preview
            .refusals
            .iter()
            .map(|refusal| {
                let (lead, rest) = refusal_text(refusal);
                div()
                    .text_size(ModalMetrics::FIELD_LABEL_FONT)
                    .child(lead_sentence(&lead, &rest, None, window, cx))
                    .into_any_element()
            })
            .collect();
        div()
            .id("copy-machine-blocked")
            .flex()
            .items_start()
            .gap(Spacing::SM)
            .p(Spacing::MD)
            .bg(danger.opacity(ShellMetrics::FAILURE_ALPHA))
            .border_l(ShellMetrics::FAILURE_EDGE)
            .border_color(danger)
            .child(
                div().mt(px(1.0)).child(
                    Icon::new(AppIcon::CircleSlash)
                        .size(Heights::ICON_SM)
                        .color(danger),
                ),
            )
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .flex()
                    .flex_col()
                    .gap(Spacing::SM)
                    .child(
                        Text::body(title)
                            .font_weight(FontWeight::SEMIBOLD)
                            .color(danger),
                    )
                    .children(reasons)
                    .child(
                        div().flex().child(
                            Button::new(
                                "copy-machine-open-settings",
                                dbflux_i18n::t!("machines.copy.open_settings"),
                            )
                            .icon(AppIcon::Pencil)
                            .on_click(
                                cx.listener(|this, _: &ClickEvent, _, cx| this.open_settings(cx)),
                            ),
                        ),
                    ),
            )
            .into_any_element()
    }

    /// The machine cannot serve the connection's driver: the copy is refused
    /// at connect, so it is not offered.
    fn driver_gap(
        &self,
        gap: &DriverGap,
        destination: Option<&Destination>,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let danger = cx.theme().danger;
        let machine = destination.map_or_else(
            || dbflux_i18n::t!("machines.copy.any_machine"),
            |destination| destination.name.clone(),
        );
        let mut body = dbflux_i18n::t!(
            "machines.copy.driver_body",
            driver = gap.driver_label.clone()
        );
        if !gap.served.is_empty() {
            body.push('\n');
            body.push_str(&dbflux_i18n::t!(
                "machines.copy.driver_served",
                drivers = gap.served.join(", ")
            ));
        }
        BannerBlock::new(
            BannerVariant::Danger,
            dbflux_i18n::t!(
                "machines.copy.driver_title",
                machine = machine,
                driver = gap.driver_label.clone()
            ),
        )
        .id("copy-machine-driver-gap")
        .with_icon(
            Icon::new(AppIcon::CircleSlash)
                .size(Heights::ICON_SM)
                .color(danger),
        )
        .with_body(body)
        .with_actions(
            Button::new(
                "copy-machine-driver-gap-settings",
                dbflux_i18n::t!("machines.copy.open_settings"),
            )
            .icon(AppIcon::Pencil)
            .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.open_settings(cx))),
        )
        .into_any_element()
    }

    /// The boxes under the lists: whether the copy can go, and if not why.
    fn verdict(
        &self,
        loaded: &Loaded,
        destination: Option<&Destination>,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> Vec<AnyElement> {
        let mut boxes = Vec::new();
        if let Some(gap) = &loaded.preview.driver_gap {
            boxes.push(self.driver_gap(gap, destination, cx));
        }
        if !loaded.preview.refusals.is_empty() {
            boxes.push(self.blocked(&loaded.preview, window, cx));
        }
        if !boxes.is_empty() {
            return boxes;
        }
        let Some(destination) = destination else {
            return boxes;
        };
        let theme = cx.theme();
        let (danger, success) = (theme.danger, theme.success);
        match self.refusal_for_selection() {
            Some(Refusal::DriverUnavailable { message }) => {
                boxes.push(
                    BannerBlock::new(
                        BannerVariant::Danger,
                        dbflux_i18n::t!(
                            "machines.copy.driver_title",
                            machine = destination.name.clone(),
                            driver = loaded.preview.profile.driver_label.clone()
                        ),
                    )
                    .id("copy-machine-driver-unavailable")
                    .with_icon(
                        Icon::new(AppIcon::CircleX)
                            .size(Heights::ICON_SM)
                            .color(danger),
                    )
                    .with_body(dbflux_i18n::t!(
                        "machines.copy.driver_body",
                        driver = loaded.preview.profile.driver_label.clone()
                    ))
                    .with_pre(message.clone())
                    .into_any_element(),
                );
                return boxes;
            }
            Some(Refusal::File {
                kind,
                code,
                message,
            }) => {
                boxes.push(self.refused_file_box(*kind, code, message, &destination.name, cx));
                return boxes;
            }
            Some(Refusal::ProxyCaUnsupported) => {
                boxes.push(self.proxy_ca_unsupported_box(&destination.name, cx));
                return boxes;
            }
            Some(Refusal::SecretsLocked) => {
                boxes.push(self.locked_box(destination, cx));
                return boxes;
            }
            None => {}
        }
        if destination.action == Some(super::destination::DestinationAction::Unlock)
            && destination.selectable
        {
            boxes.push(self.locked_box(destination, cx));
            return boxes;
        }
        // A copy whose TLS mode the machine refuses at connect is not a copy
        // that is ready: the row above carries the warning, and no green
        // banner contradicts it.
        // The same goes for a file on the machine whose path is missing or not
        // absolute: its row says what to fix.
        if !destination.ready || !loaded.preview.can_copy() || loaded.preview.refused_at_connect() {
            return boxes;
        }
        boxes.push(
            BannerBlock::new(
                BannerVariant::Success,
                dbflux_i18n::t!("machines.copy.ready_title"),
            )
            .id("copy-machine-ready")
            .with_icon(
                Icon::new(AppIcon::CircleCheck)
                    .size(Heights::ICON_SM)
                    .color(success),
            )
            .with_body(ready_body(&loaded.preview, &destination.name))
            .into_any_element(),
        );
        boxes
    }

    fn locked_box(&self, destination: &Destination, cx: &mut Context<Self>) -> AnyElement {
        let warning = cx.theme().warning;
        let machine_id = destination.id.clone();
        BannerBlock::new(
            BannerVariant::Warning,
            dbflux_i18n::t!(
                "machines.copy.locked_title",
                machine = destination.name.clone()
            ),
        )
        .id("copy-machine-store-locked")
        .with_icon(
            Icon::new(AppIcon::Lock)
                .size(Heights::ICON_SM)
                .color(warning),
        )
        .with_body(dbflux_i18n::t!("machines.copy.locked_body"))
        .with_actions(
            Button::new(
                "copy-machine-unlock",
                dbflux_i18n::t!("machines.copy.unlock", machine = destination.name.clone()),
            )
            .icon(AppIcon::Lock)
            .on_click(cx.listener(move |this, _: &ClickEvent, _, cx| {
                this.run_destination_action(
                    &machine_id,
                    super::destination::DestinationAction::Unlock,
                    cx,
                );
            })),
        )
        .into_any_element()
    }

    fn body(&mut self, window: &mut Window, cx: &mut Context<Self>) -> Div {
        let list = self.destination_list(cx);
        let name = self.name_field(cx);
        let destination = self.selected_destination(cx);
        let body = div()
            .flex()
            .flex_col()
            .gap(ModalMetrics::BODY_GAP)
            .child(list)
            .child(name);

        match &self.load {
            Load::Loading => body.child(
                div()
                    .flex()
                    .items_center()
                    .gap(Spacing::SM)
                    .child(Spinner::live())
                    .child(Text::body(dbflux_i18n::t!("machines.copy.loading")).muted_foreground()),
            ),
            Load::Missing => body.child(
                BannerBlock::new(
                    BannerVariant::Danger,
                    dbflux_i18n::t!("machines.copy.missing"),
                )
                .id("copy-machine-missing"),
            ),
            Load::Ready(loaded) => {
                let would = loaded.preview.driver_gap.is_some()
                    || matches!(
                        self.refusal_for_selection(),
                        Some(Refusal::DriverUnavailable { .. })
                    );
                let machine = destination.as_ref().map_or_else(
                    || dbflux_i18n::t!("machines.copy.any_machine"),
                    |destination| destination.name.clone(),
                );
                self.files.name_machine(&machine, window, cx);
                let travels = self.travels(&loaded.preview, would, &machine, window, cx);
                let stays = Self::stays(&loaded.preview, cx);
                let verdict = self.verdict(loaded, destination.as_ref(), window, cx);
                body.child(travels)
                    .when_some(stays, |body, stays| body.child(stays))
                    .children(verdict)
            }
        }
    }

    fn footer(&mut self, cx: &mut Context<Self>) -> Div {
        div()
            .flex()
            .items_center()
            .gap(ModalMetrics::FOOTER_GAP)
            .child(
                Button::new(
                    "copy-machine-cancel",
                    dbflux_i18n::t!("machines.copy.cancel"),
                )
                .when_some(escape_hint(cx), Button::kbd)
                .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.cancel(cx))),
            )
            .child(
                Button::new(
                    "copy-machine-confirm",
                    dbflux_i18n::t!("machines.copy.confirm"),
                )
                .primary()
                .icon(AppIcon::Copy)
                .when_some(execute_hint(cx), Button::kbd)
                .disabled(!self.can_copy(cx))
                .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.copy(cx))),
            )
    }
}

fn scrolling_body(content: Div, scroll: &ScrollHandle) -> Div {
    div()
        .relative()
        .flex_1()
        .min_h_0()
        .flex()
        .flex_col()
        .child(
            div()
                .id("copy-machine-body")
                .flex_1()
                .min_h_0()
                .overflow_y_scroll()
                .track_scroll(scroll)
                .p(ModalMetrics::PADDING)
                .child(content),
        )
        .vertical_scrollbar(scroll)
}

impl Render for CopyConnectionDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if !self.visible {
            return div().into_any_element();
        }
        self.focus.apply_pending(window, cx);
        self.apply_pending_scroll(window, cx);

        let name = match &self.load {
            Load::Ready(loaded) => loaded.preview.profile.name.clone(),
            _ => String::new(),
        };
        let body = self.body(window, cx);
        let note = div()
            .flex()
            .items_start()
            .gap(Spacing::SM)
            .child(
                div().mt(px(1.0)).child(
                    Icon::new(AppIcon::Info)
                        .size(Heights::ICON_SM)
                        .color(cx.theme().muted_foreground),
                ),
            )
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .child(modal_hint(dbflux_i18n::t!("machines.copy.footer_note"), cx)),
            );
        let footer = self.footer(cx);

        let content = div()
            .flex()
            .flex_col()
            .gap(ModalMetrics::BODY_GAP)
            .child(body)
            .child(note);
        let modal = Modal::new(dbflux_i18n::t!("machines.copy.title", name = name))
            .id("copy-machine-dialog");
        // The file rows make the body tall enough to need scrolling by keys
        // and to a row, which the modal's own body does not offer.
        let has_files =
            matches!(&self.load, Load::Ready(loaded) if !loaded.preview.files.is_empty());
        let modal = if has_files {
            modal
                .child(scrolling_body(content, &self.files.scroll))
                .scroll_with_keys(&self.files.scroll)
        } else {
            modal.body(content)
        };

        modal
            .footer(footer)
            .icon(AppIcon::Link)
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
                    entity.update(cx, |this, cx| this.copy(cx)).ok();
                }
            })
            .into_any_element()
    }
}
